use std::collections::{HashMap, VecDeque, hash_map::Entry};
use std::default::Default;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use crc::{CRC_32_ISO_HDLC, Crc, Table};
use prost::Message;
use socket2::SockRef;
use std::io::{ErrorKind, IoSlice};
use tokio::net::TcpStream;
use tokio::runtime::Handle;
use tokio::sync::{Notify, oneshot};
use tokio::time::Instant;
use uuid::Uuid;

use crate::config::Configuration;
use crate::datanode::sasl::{SaslDatanodeConnection, SaslDatanodeReader, SaslDatanodeWriter};
use crate::proto::common::TokenProto;
use crate::proto::hdfs::{DataEncryptionKeyProto, DatanodeIdProto};
use crate::proto::{common, hdfs};
use crate::{HdfsError, Result};

const DATA_TRANSFER_VERSION: u16 = 28;
const MAX_PACKET_HEADER_SIZE: usize = 33;
const DATANODE_CACHE_EXPIRY: Duration = Duration::from_secs(3);

const CRC32: Crc<u32, Table<16>> = Crc::<u32, Table<16>>::new(&CRC_32_ISO_HDLC);

fn datanode_url(datanode_id: &DatanodeIdProto, config: &Configuration) -> String {
    let host = if config.use_datanode_hostname() {
        &datanode_id.host_name
    } else {
        &datanode_id.ip_addr
    };
    format!("{}:{}", host, datanode_id.xfer_port)
}

// Connect to a remote host and return a TcpStream with standard options we want
async fn connect(addr: &str, handle: &Handle) -> Result<TcpStream> {
    let addr = addr.to_string();
    // Spawn a task to create the TcpStream so it captures the tokio runtime in case we
    // are not called from one
    let stream = handle.spawn(TcpStream::connect(addr)).await.unwrap()?;
    stream.set_nodelay(true)?;

    let sf = SockRef::from(&stream);
    sf.set_keepalive(true)?;

    Ok(stream)
}

#[allow(clippy::enum_variant_names)]
pub(crate) enum Op {
    WriteBlock,
    ReadBlock,
    TransferBlock,
}

impl Op {
    fn value(&self) -> u8 {
        match self {
            Self::WriteBlock => 80,
            Self::ReadBlock => 81,
            Self::TransferBlock => 86,
        }
    }
}

const CHECKSUM_BYTES: usize = 4;

pub(crate) struct ReadPacket {
    pub header: hdfs::PacketHeaderProto,
    checksum: Bytes,
    data: Bytes,
}

impl ReadPacket {
    fn new(header: hdfs::PacketHeaderProto, checksum: Bytes, data: Bytes) -> Self {
        Self {
            header,
            checksum,
            data,
        }
    }

    pub(crate) fn get_data(
        mut self,
        checksum_info: &Option<hdfs::ReadOpChecksumInfoProto>,
    ) -> Result<Bytes> {
        // Verify the checksums if they were requested
        if let Some(info) = checksum_info {
            let checksum_type = info.checksum.r#type();
            if checksum_type != hdfs::ChecksumTypeProto::ChecksumNull {
                let bytes_per_checksum = info.checksum.bytes_per_checksum as usize;
                for chunk in self.data.chunks(bytes_per_checksum) {
                    let chunk_checksum = match checksum_type {
                        hdfs::ChecksumTypeProto::ChecksumCrc32 => CRC32.checksum(chunk),
                        hdfs::ChecksumTypeProto::ChecksumCrc32c => crc32c::crc32c(chunk),
                        hdfs::ChecksumTypeProto::ChecksumNull => unreachable!(),
                    };
                    if chunk_checksum != self.checksum.get_u32() {
                        return Err(HdfsError::ChecksumError);
                    }
                }
            }
        }
        Ok(self.data)
    }
}

pub(crate) struct WritePacket {
    pub header: hdfs::PacketHeaderProto,
    pub data: PacketData,
    bytes_per_checksum: usize,
    max_data_size: usize,
    acknowledgement: Option<oneshot::Sender<()>>,
}

/// Payload retained by a write packet until the DataNode acknowledges it.
///
/// Keeping the caller's reference-counted `Bytes` slices avoids copying every
/// write into an intermediate packet buffer. The slices also remain available
/// unchanged if the pipeline has to replay an unacknowledged packet.
pub(crate) struct PacketData {
    segments: Vec<Bytes>,
    len: usize,
}

impl PacketData {
    fn new() -> Self {
        Self {
            // Most packets are a slice of one application write. Reserve a
            // little room for packets completed by a subsequent small write.
            segments: Vec::with_capacity(2),
            len: 0,
        }
    }

    fn push(&mut self, data: Bytes) {
        if !data.is_empty() {
            self.len += data.len();
            self.segments.push(data);
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn iter(&self) -> impl Iterator<Item = &Bytes> {
        self.segments.iter()
    }
}

impl WritePacket {
    pub(crate) fn empty(
        offset: i64,
        seqno: i64,
        bytes_per_checksum: u32,
        max_packet_size: u32,
    ) -> Self {
        let header = hdfs::PacketHeaderProto {
            offset_in_block: offset,
            seqno,
            ..Default::default()
        };

        let num_chunks = Self::max_packet_chunks(bytes_per_checksum, max_packet_size);

        Self {
            header,
            data: PacketData::new(),
            bytes_per_checksum: bytes_per_checksum as usize,
            max_data_size: num_chunks * bytes_per_checksum as usize,
            acknowledgement: None,
        }
    }

    pub(crate) fn request_acknowledgement(&mut self) -> oneshot::Receiver<()> {
        let (sender, receiver) = oneshot::channel();
        self.acknowledgement = Some(sender);
        receiver
    }

    pub(crate) fn acknowledge(&mut self) {
        if let Some(sender) = self.acknowledgement.take() {
            let _ = sender.send(());
        }
    }

    pub(crate) fn set_sync_block(&mut self) {
        self.header.sync_block = Some(true);
    }

    pub(crate) fn set_last_packet(&mut self) {
        self.header.last_packet_in_block = true;
        // Match Hadoop's default close behavior. Callers that need a durable
        // sync can mark a packet with set_sync_block() explicitly.
        self.header.sync_block = Some(false);
    }

    fn max_packet_chunks(bytes_per_checksum: u32, max_packet_size: u32) -> usize {
        if max_packet_size > 0 {
            let data_size = max_packet_size as usize - MAX_PACKET_HEADER_SIZE;
            let chunk_size = bytes_per_checksum as usize + CHECKSUM_BYTES;
            data_size / chunk_size
        } else {
            // Create a packet with a single chunk for appending to a file
            1
        }
    }

    pub(crate) fn write(&mut self, buf: &mut Bytes) {
        self.data
            .push(buf.split_to(usize::min(self.max_data_size - self.data.len(), buf.len())));
        self.header.data_len = self.data.len() as i32;
    }

    pub(crate) fn is_full(&self) -> bool {
        self.data.len() == self.max_data_size
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    fn calculate_checksum(&self) -> Bytes {
        if self.data.is_empty() || self.bytes_per_checksum == 0 {
            return Bytes::new();
        }

        let checksum_count = self.data.len().div_ceil(self.bytes_per_checksum);
        let mut checksum = BytesMut::with_capacity(checksum_count * CHECKSUM_BYTES);
        let mut chunk_checksum = 0;
        let mut bytes_in_checksum_chunk = 0;

        for segment in self.data.iter() {
            let mut remaining = segment.as_ref();
            while !remaining.is_empty() {
                let bytes_to_hash = usize::min(
                    self.bytes_per_checksum - bytes_in_checksum_chunk,
                    remaining.len(),
                );
                chunk_checksum = crc32c::crc32c_append(chunk_checksum, &remaining[..bytes_to_hash]);
                remaining = &remaining[bytes_to_hash..];
                bytes_in_checksum_chunk += bytes_to_hash;

                if bytes_in_checksum_chunk == self.bytes_per_checksum {
                    checksum.put_u32(chunk_checksum);
                    chunk_checksum = 0;
                    bytes_in_checksum_chunk = 0;
                }
            }
        }

        if bytes_in_checksum_chunk != 0 {
            checksum.put_u32(chunk_checksum);
        }

        checksum.freeze()
    }
}

pub(crate) struct DatanodeConnection {
    client_name: String,
    reader: SaslDatanodeReader,
    writer: SaslDatanodeWriter,
    url: String,
}

impl DatanodeConnection {
    pub(crate) async fn connect(
        datanode_id: &DatanodeIdProto,
        token: &TokenProto,
        encryption_key: Option<DataEncryptionKeyProto>,
        config: &Configuration,
        handle: &Handle,
    ) -> Result<Self> {
        let url = datanode_url(datanode_id, config);
        let stream = Self::connect_tcp(&url, config, handle).await?;

        let timeout = config
            .socket_timeout()
            .map(|timeout| (timeout, handle.clone()));
        let sasl_connection = SaslDatanodeConnection::create(stream, timeout);
        let (reader, writer) = sasl_connection
            .negotiate(datanode_id, token, encryption_key.as_ref(), config)
            .await?;

        let conn = DatanodeConnection {
            client_name: Uuid::new_v4().to_string(),
            reader,
            writer,
            url,
        };
        Ok(conn)
    }

    async fn connect_tcp(url: &str, config: &Configuration, handle: &Handle) -> Result<TcpStream> {
        let Some(timeout) = config.socket_timeout() else {
            return connect(url, handle).await;
        };

        let connecting = {
            let _runtime = handle.enter();
            tokio::time::timeout(timeout, connect(url, handle))
        };
        match connecting.await {
            Ok(result) => result,
            Err(_) => Err(HdfsError::IOError(std::io::Error::new(
                ErrorKind::TimedOut,
                format!(
                    "Timed out connecting to DataNode {url} after {}ms",
                    timeout.as_millis()
                ),
            ))),
        }
    }

    pub(crate) fn apply_socket_timeout(&mut self, config: &Configuration, handle: &Handle) {
        self.reader.set_idle_timeout(
            config
                .socket_timeout()
                .map(|timeout| (timeout, handle.clone())),
        );
    }

    pub(crate) async fn send(
        &mut self,
        op: Op,
        message: &impl Message,
    ) -> Result<hdfs::BlockOpResponseProto> {
        self.writer
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .await?;
        self.writer.write_all(&[op.value()]).await?;
        self.writer
            .write_all(&message.encode_length_delimited_to_vec())
            .await?;
        self.writer.flush().await?;

        let message = self.reader.read_proto().await?;

        let response = hdfs::BlockOpResponseProto::decode(message)?;
        Ok(response)
    }

    pub(crate) fn build_header(
        &self,
        block: &hdfs::ExtendedBlockProto,
        token: Option<common::TokenProto>,
    ) -> hdfs::ClientOperationHeaderProto {
        let base_header = hdfs::BaseHeaderProto {
            block: block.clone(),
            token,
            ..Default::default()
        };

        hdfs::ClientOperationHeaderProto {
            base_header,
            client_name: self.client_name.clone(),
        }
    }

    pub(crate) async fn read_packet(&mut self) -> Result<ReadPacket> {
        let mut payload_len_buf = [0u8; 4];
        let mut header_len_buf = [0u8; 2];
        self.reader.read_exact(&mut payload_len_buf).await?;
        self.reader.read_exact(&mut header_len_buf).await?;

        let payload_length = u32::from_be_bytes(payload_len_buf) as usize;
        let header_length = u16::from_be_bytes(header_len_buf) as usize;

        let mut remaining_buf = BytesMut::zeroed(payload_length - 4 + header_length);
        self.reader.read_exact(&mut remaining_buf).await?;

        let header =
            hdfs::PacketHeaderProto::decode(remaining_buf.split_to(header_length).freeze())?;

        let checksum_length = payload_length - 4 - header.data_len as usize;
        let checksum = remaining_buf.split_to(checksum_length).freeze();
        let data = remaining_buf.freeze();

        Ok(ReadPacket::new(header, checksum, data))
    }

    pub(crate) async fn send_read_success(&mut self) -> Result<()> {
        let client_read_status = hdfs::ClientReadStatusProto {
            status: hdfs::Status::ChecksumOk as i32,
        };

        self.writer
            .write_all(&client_read_status.encode_length_delimited_to_vec())
            .await?;
        self.writer.flush().await?;

        Ok(())
    }

    pub(crate) fn split(mut self) -> (DatanodeReader, DatanodeWriter) {
        self.reader.set_idle_timeout(None);
        let reader = DatanodeReader {
            reader: self.reader,
        };
        let writer = DatanodeWriter {
            writer: self.writer,
        };
        (reader, writer)
    }
}

/// A reader half of a Datanode connection used for reading acks during
/// write operations.
pub(crate) struct DatanodeReader {
    reader: SaslDatanodeReader,
}

impl DatanodeReader {
    pub(crate) async fn read_ack(&mut self) -> Result<hdfs::PipelineAckProto> {
        let message = self.reader.read_proto().await?;

        let response = hdfs::PipelineAckProto::decode(message)?;
        Ok(response)
    }
}

/// A write half of a Datanode connection used for writing packets.
pub(crate) struct DatanodeWriter {
    writer: SaslDatanodeWriter,
}

impl DatanodeWriter {
    /// Create a buffer to send to the datanode
    pub(crate) async fn write_packet(&mut self, packet: &mut WritePacket) -> Result<()> {
        let checksum = packet.calculate_checksum();

        let payload_len = ((checksum.len() + packet.data.len() + 4) as u32).to_be_bytes();
        let header_encoded = packet.header.encode_to_vec();
        let header_len = (header_encoded.len() as u16).to_be_bytes();

        // Keep the packet's existing payload slices and send the framing,
        // checksum, and payload together with scatter/gather I/O.
        let mut slices = Vec::with_capacity(4 + packet.data.segments.len());
        slices.push(IoSlice::new(&payload_len));
        slices.push(IoSlice::new(&header_len));
        slices.push(IoSlice::new(&header_encoded));
        slices.push(IoSlice::new(&checksum));
        slices.extend(
            packet
                .data
                .segments
                .iter()
                .map(|segment| IoSlice::new(segment.as_ref())),
        );

        self.writer.write_all_vectored(&mut slices).await?;
        self.writer.flush().await?;

        Ok(())
    }
}

/// Idle DataNode read connections, keyed by DataNode address, kept for reuse by later reads.
///
/// A connection keeps the data transfer session it was negotiated with, including SASL and the
/// data encryption key. Each [`Client`](crate::Client) therefore owns its own cache, which its
/// clones and mount links share, so clients never reuse each other's connections.
///
/// While the cache holds idle connections, one background task closes each connection when it
/// expires, so expiry does not depend on later reads. The task runs on the runtime of the read
/// that starts it.
#[derive(Default)]
pub(crate) struct DatanodeConnectionCache {
    state: Mutex<IdleConnections>,
    emptied: Arc<Notify>,
}

#[derive(Default)]
struct IdleConnections {
    by_url: HashMap<String, VecDeque<(Instant, DatanodeConnection)>>,
    expiry_task_running: bool,
}

impl IdleConnections {
    fn remove_expired(&mut self, now: Instant) {
        self.by_url.retain(|_, conns| {
            conns.retain(|(expire_at, _)| *expire_at > now);
            !conns.is_empty()
        });
    }
}

impl Drop for DatanodeConnectionCache {
    fn drop(&mut self) {
        self.emptied.notify_one();
    }
}

impl fmt::Debug for DatanodeConnectionCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DatanodeConnectionCache")
            .finish_non_exhaustive()
    }
}

impl DatanodeConnectionCache {
    pub(crate) fn get(
        &self,
        datanode_id: &hdfs::DatanodeIdProto,
        config: &Configuration,
    ) -> Option<DatanodeConnection> {
        let url = datanode_url(datanode_id, config);
        let mut state = self.state.lock().unwrap();
        let Entry::Occupied(mut entry) = state.by_url.entry(url) else {
            return None;
        };

        let now = Instant::now();
        let conns = entry.get_mut();
        // Connections are queued in expiry order.
        while conns
            .front()
            .is_some_and(|(expire_at, _)| *expire_at <= now)
        {
            conns.pop_front();
        }
        let conn = conns.pop_front().map(|(_, conn)| conn);
        if conns.is_empty() {
            entry.remove();
            if state.by_url.is_empty() {
                self.emptied.notify_one();
            }
        }
        conn
    }

    /// Returns `conn` to the cache, and starts the expiry task on `handle` if none is running.
    pub(crate) fn release(self: &Arc<Self>, conn: DatanodeConnection, handle: &Handle) {
        let mut state = self.state.lock().unwrap();
        let expire_at = Instant::now() + DATANODE_CACHE_EXPIRY;
        state
            .by_url
            .entry(conn.url.clone())
            .or_default()
            .push_back((expire_at, conn));
        if std::mem::replace(&mut state.expiry_task_running, true) {
            return;
        }
        // A runtime that is shut down drops the task in `spawn`, and that drop takes the lock.
        drop(state);
        let mut task = ExpiryTask::new(self);
        handle.spawn(async move { task.run().await });
    }

    /// Closes expired connections and returns when the next one expires. Returns `None`, and
    /// marks the expiry task stopped, once no idle connections are left.
    fn close_expired(&self) -> Option<Instant> {
        let mut state = self.state.lock().unwrap();
        state.remove_expired(Instant::now());
        let next_expiry = state
            .by_url
            .values()
            .flatten()
            .map(|(expire_at, _)| *expire_at)
            .min();
        if next_expiry.is_none() {
            state.expiry_task_running = false;
        }
        next_expiry
    }
}

/// Closes a cache's idle connections as they expire, until the cache is empty or dropped.
struct ExpiryTask {
    cache: Weak<DatanodeConnectionCache>,
    emptied: Arc<Notify>,
    stopped: bool,
}

impl ExpiryTask {
    fn new(cache: &Arc<DatanodeConnectionCache>) -> Self {
        Self {
            cache: Arc::downgrade(cache),
            emptied: Arc::clone(&cache.emptied),
            stopped: false,
        }
    }

    async fn run(&mut self) {
        loop {
            let Some(next_expiry) = self.cache.upgrade().and_then(|cache| cache.close_expired())
            else {
                self.stopped = true;
                return;
            };
            tokio::select! {
                _ = tokio::time::sleep_until(next_expiry) => {}
                _ = self.emptied.notified() => {}
            }
        }
    }
}

impl Drop for ExpiryTask {
    /// Closes all idle connections if the task ends early, for example because its runtime shuts
    /// down, since no task would expire them.
    fn drop(&mut self) {
        if self.stopped {
            return;
        }
        if let Some(cache) = self.cache.upgrade() {
            let mut state = cache.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.by_url.clear();
            state.expiry_task_running = false;
        }
    }
}

#[cfg(test)]
mod test {
    use std::io::ErrorKind;
    use std::sync::Arc;
    use std::time::Duration;

    use prost::Message;

    use crate::{config::Configuration, proto::hdfs};

    use super::{
        CRC32, DATANODE_CACHE_EXPIRY, DatanodeConnection, DatanodeConnectionCache, ExpiryTask,
        MAX_PACKET_HEADER_SIZE, Op, ReadPacket, WritePacket, datanode_url,
    };
    use crate::HdfsError;
    use crate::datanode::fake_datanode::{
        Connections, connect, counting_datanode, encode_packet, fake_datanode, handshake_datanode,
        open_read, socket_timeout_config, test_config,
    };
    use crate::proto::common::TokenProto;
    use bytes::{BufMut, Bytes, BytesMut};
    use tokio::runtime::Handle;

    #[test]
    fn test_max_packet_header_size() {
        // Create a dummy header to get its size
        let header = hdfs::PacketHeaderProto {
            sync_block: Some(false),
            ..Default::default()
        };
        // Add 4 bytes for size of whole packet and 2 bytes for size of header
        assert_eq!(MAX_PACKET_HEADER_SIZE, header.encoded_len() + 4 + 2);
    }

    #[tokio::test]
    async fn sync_packet_is_acknowledged_without_ending_the_block() {
        let mut packet = WritePacket::empty(512, 7, 512, 64 * 1024);
        packet.set_sync_block();
        let acknowledgement = packet.request_acknowledgement();

        assert_eq!(packet.header.sync_block, Some(true));
        assert!(!packet.header.last_packet_in_block);
        packet.acknowledge();
        assert!(acknowledgement.await.is_ok());
    }

    #[test]
    fn write_packet_retains_shared_payload_slices() {
        let original = Bytes::from_static(b"abcdefgh");
        let original_ptr = original.as_ptr();
        let mut input = original.clone();
        let mut packet = WritePacket::empty(0, 0, 4, 49);

        packet.write(&mut input);

        assert!(input.is_empty());
        assert_eq!(packet.data.len(), original.len());
        assert_eq!(packet.data.segments.len(), 1);
        assert_eq!(packet.data.segments[0].as_ptr(), original_ptr);
    }

    #[test]
    fn write_packet_checksums_span_payload_segments() {
        let mut packet = WritePacket::empty(0, 0, 4, 49);
        let mut first = Bytes::from_static(b"abc");
        let mut second = Bytes::from_static(b"defgh");
        packet.write(&mut first);
        packet.write(&mut second);

        let mut expected = BytesMut::new();
        expected.put_u32(crc32c::crc32c(b"abcd"));
        expected.put_u32(crc32c::crc32c(b"efgh"));

        assert_eq!(packet.calculate_checksum(), expected.freeze());
    }

    #[test]
    fn test_datanode_url_uses_ip_address_by_default() {
        let datanode_id = hdfs::DatanodeIdProto {
            ip_addr: "127.0.0.1".to_string(),
            host_name: "hdfs-datanode".to_string(),
            xfer_port: 9866,
            ..Default::default()
        };
        let config =
            Configuration::new(Some("/tmp/hdfs-native-missing-conf".to_string()), None).unwrap();

        assert_eq!(datanode_url(&datanode_id, &config), "127.0.0.1:9866");
    }

    #[test]
    fn test_datanode_url_uses_hostname_when_configured() {
        let datanode_id = hdfs::DatanodeIdProto {
            ip_addr: "127.0.0.1".to_string(),
            host_name: "hdfs-datanode".to_string(),
            xfer_port: 9866,
            ..Default::default()
        };
        let config = Configuration::new(
            Some("/tmp/hdfs-native-missing-conf".to_string()),
            Some(
                [(
                    "dfs.client.use.datanode.hostname".to_string(),
                    "true".to_string(),
                )]
                .into_iter()
                .collect(),
            ),
        )
        .unwrap();

        assert_eq!(datanode_url(&datanode_id, &config), "hdfs-datanode:9866");
    }
    fn read_packet(data: &'static [u8], checksums: &[u32]) -> ReadPacket {
        let mut checksum_bytes = BytesMut::new();
        for checksum in checksums {
            checksum_bytes.put_u32(*checksum);
        }
        ReadPacket::new(
            hdfs::PacketHeaderProto::default(),
            checksum_bytes.freeze(),
            Bytes::from_static(data),
        )
    }

    fn checksum_info(
        checksum_type: hdfs::ChecksumTypeProto,
        bytes_per_checksum: u32,
    ) -> Option<hdfs::ReadOpChecksumInfoProto> {
        Some(hdfs::ReadOpChecksumInfoProto {
            checksum: hdfs::ChecksumProto {
                r#type: checksum_type as i32,
                bytes_per_checksum,
            },
            chunk_offset: 0,
        })
    }

    #[test]
    fn test_crc32_verification() {
        // 0xCBF43926 is the java.util.zip.CRC32 value Hadoop stores for "123456789"
        let info = checksum_info(hdfs::ChecksumTypeProto::ChecksumCrc32, 512);
        let data = read_packet(b"123456789", &[0xCBF43926])
            .get_data(&info)
            .unwrap();
        assert_eq!(data, Bytes::from_static(b"123456789"));
    }

    #[test]
    fn test_crc32c_verification() {
        let info = checksum_info(hdfs::ChecksumTypeProto::ChecksumCrc32c, 512);
        let data = read_packet(b"123456789", &[0xE3069283])
            .get_data(&info)
            .unwrap();
        assert_eq!(data, Bytes::from_static(b"123456789"));
    }

    #[test]
    fn test_crc32_multiple_chunks() {
        let info = checksum_info(hdfs::ChecksumTypeProto::ChecksumCrc32, 4);
        let checksums = [
            CRC32.checksum(b"1234"),
            CRC32.checksum(b"5678"),
            CRC32.checksum(b"9"),
        ];
        let data = read_packet(b"123456789", &checksums)
            .get_data(&info)
            .unwrap();
        assert_eq!(data, Bytes::from_static(b"123456789"));
    }

    #[test]
    fn test_checksum_mismatch() {
        let info = checksum_info(hdfs::ChecksumTypeProto::ChecksumCrc32c, 512);
        let err = read_packet(b"123456789", &[0xE3069284])
            .get_data(&info)
            .unwrap_err();
        assert!(matches!(err, HdfsError::ChecksumError));
    }

    #[tokio::test]
    async fn stalled_datanode_read_times_out() {
        let datanode = fake_datanode(vec![], Duration::ZERO).await;
        let config = socket_timeout_config(200);
        let mut conn = open_read(&datanode, &config).await;

        let result = tokio::time::timeout(Duration::from_secs(5), conn.read_packet())
            .await
            .expect("stalled read was not timed out");

        assert!(matches!(result, Err(HdfsError::IOError(e)) if e.kind() == ErrorKind::TimedOut));
    }

    #[test]
    fn stalled_read_times_out_outside_tokio() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let datanode = runtime.block_on(fake_datanode(vec![], Duration::ZERO));
        let config = socket_timeout_config(200);

        let result = futures::executor::block_on(async {
            let mut conn = DatanodeConnection::connect(
                &datanode,
                &TokenProto::default(),
                None,
                &config,
                runtime.handle(),
            )
            .await
            .unwrap();
            conn.send(Op::ReadBlock, &hdfs::OpReadBlockProto::default())
                .await
                .unwrap();
            conn.read_packet().await
        });

        assert!(matches!(result, Err(HdfsError::IOError(e)) if e.kind() == ErrorKind::TimedOut));
    }

    #[tokio::test]
    async fn slow_datanode_read_does_not_time_out() {
        let data = b"slow".to_vec();
        let bytes = encode_packet(&data, 0)
            .into_iter()
            .map(|b| vec![b])
            .collect();
        let datanode = fake_datanode(bytes, Duration::from_millis(50)).await;
        let config = socket_timeout_config(200);
        let mut conn = open_read(&datanode, &config).await;

        let packet = conn.read_packet().await.unwrap();

        assert_eq!(packet.data, Bytes::from(data));
    }

    #[tokio::test]
    async fn slow_handshake_uses_idle_timeout() {
        let challenge = hdfs::DataTransferEncryptorMessageProto {
            status:
                hdfs::data_transfer_encryptor_message_proto::DataTransferEncryptorStatus::Success
                    as i32,
            payload: Some(
                br#"realm="0",nonce="abc",qop="auth",charset=utf-8,algorithm=md5-sess"#.to_vec(),
            ),
            ..Default::default()
        }
        .encode_length_delimited_to_vec();
        let writes = challenge
            .chunks(challenge.len() / 5 + 1)
            .map(<[u8]>::to_vec)
            .collect();
        let datanode = handshake_datanode(writes, Duration::from_millis(100)).await;
        let config = test_config(&[
            ("dfs.client.socket-timeout", "200"),
            ("hadoop.security.authentication", "kerberos"),
            ("dfs.data.transfer.protection", "authentication"),
        ]);
        let token = TokenProto {
            identifier: hdfs::BlockTokenSecretProto {
                user_id: Some("hdfs".to_string()),
                ..Default::default()
            }
            .encode_to_vec(),
            password: b"password".to_vec(),
            ..Default::default()
        };

        let result =
            DatanodeConnection::connect(&datanode, &token, None, &config, &Handle::current()).await;

        let Err(HdfsError::IOError(e)) = result else {
            panic!("expected handshake to stall");
        };
        assert!(e.to_string().starts_with("No data received"), "{e}");
    }

    /// Yields until `condition` holds, for up to 5 seconds, without advancing a paused clock.
    async fn eventually(condition: impl Fn() -> bool) -> bool {
        let started = std::time::Instant::now();
        while !condition() {
            if started.elapsed() > Duration::from_secs(5) {
                return false;
            }
            tokio::task::yield_now().await;
        }
        true
    }

    fn alive_tasks() -> usize {
        Handle::current().metrics().num_alive_tasks()
    }

    /// Connects to `datanode` and waits until it has accepted the connection.
    async fn connect_counted(
        datanode: &hdfs::DatanodeIdProto,
        connections: &Connections,
        config: &Configuration,
    ) -> DatanodeConnection {
        let accepted = connections.accepted();
        let conn = connect(datanode, config).await;
        assert!(eventually(|| connections.accepted() > accepted).await);
        conn
    }

    #[tokio::test(start_paused = true)]
    async fn idle_connections_close_when_they_expire() {
        let config = socket_timeout_config(0);
        let (first_datanode, first_connections) = counting_datanode(vec![], Duration::ZERO).await;
        let (second_datanode, second_connections) = counting_datanode(vec![], Duration::ZERO).await;
        let (third_datanode, third_connections) = counting_datanode(vec![], Duration::ZERO).await;
        let first = connect_counted(&first_datanode, &first_connections, &config).await;
        let second = connect_counted(&second_datanode, &second_connections, &config).await;
        let third = connect_counted(&third_datanode, &third_connections, &config).await;
        let cache = Arc::new(DatanodeConnectionCache::default());
        let step = DATANODE_CACHE_EXPIRY / 3;

        cache.release(first, &Handle::current());
        tokio::time::sleep(step).await;
        cache.release(second, &Handle::current());
        tokio::time::sleep(step).await;
        cache.release(third, &Handle::current());
        tokio::time::sleep(step + Duration::from_millis(1)).await;

        assert!(
            eventually(|| first_connections.open() == 0).await,
            "first connection stayed open after it expired"
        );
        assert_eq!(second_connections.open(), 1);

        tokio::time::sleep(step).await;

        assert!(
            eventually(|| second_connections.open() == 0).await,
            "second connection stayed open after it expired"
        );
        assert_eq!(third_connections.open(), 1);

        tokio::time::sleep(step).await;

        assert!(
            eventually(|| third_connections.open() == 0).await,
            "third connection stayed open after it expired"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn expiry_task_runs_only_while_connections_are_idle() {
        let config = socket_timeout_config(0);
        let (datanode, connections) = counting_datanode(vec![], Duration::ZERO).await;
        let first = connect_counted(&datanode, &connections, &config).await;
        let second = connect_counted(&datanode, &connections, &config).await;
        let cache = Arc::new(DatanodeConnectionCache::default());
        let tasks_without_expiry = alive_tasks();

        assert!(cache.get(&datanode, &config).is_none());
        cache.release(first, &Handle::current());
        cache.release(second, &Handle::current());
        assert_eq!(alive_tasks(), tasks_without_expiry + 1);
        // Let the expiry task start waiting for the next expiry.
        tokio::task::yield_now().await;

        let _first = cache.get(&datanode, &config).unwrap();
        let _second = cache.get(&datanode, &config).unwrap();

        assert!(
            eventually(|| alive_tasks() == tasks_without_expiry).await,
            "expiry task kept running after the cache emptied"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn connection_returned_after_checkout_empties_cache_expires() {
        let config = socket_timeout_config(0);
        let (datanode, connections) = counting_datanode(vec![], Duration::ZERO).await;
        let first = connect_counted(&datanode, &connections, &config).await;
        let second = connect_counted(&datanode, &connections, &config).await;
        let cache = Arc::new(DatanodeConnectionCache::default());

        cache.release(first, &Handle::current());
        let _first = cache.get(&datanode, &config).unwrap();
        cache.release(second, &Handle::current());
        tokio::time::sleep(DATANODE_CACHE_EXPIRY + Duration::from_millis(1)).await;

        assert!(
            eventually(|| connections.open() == 1).await,
            "connection returned after a checkout emptied the cache stayed open after it expired"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn connection_returned_while_expiry_task_stops_gets_new_task() {
        let config = socket_timeout_config(0);
        let datanode = fake_datanode(vec![], Duration::ZERO).await;
        let conn = connect(&datanode, &config).await;
        let cache = Arc::new(DatanodeConnectionCache::default());
        cache.state.lock().unwrap().expiry_task_running = true;
        let mut stopping_task = ExpiryTask::new(&cache);
        let tasks_before_return = alive_tasks();

        // The task finds the cache empty and stops, and is dropped only after the return.
        tokio::time::timeout(Duration::from_millis(1), stopping_task.run())
            .await
            .expect("expiry task kept running with no idle connections");
        cache.release(conn, &Handle::current());
        drop(stopping_task);

        assert_eq!(alive_tasks(), tasks_before_return + 1);
        assert!(
            cache.get(&datanode, &config).is_some(),
            "stopped expiry task closed a connection returned after it stopped"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn idle_connections_close_when_expiry_task_runtime_shuts_down() {
        let config = socket_timeout_config(0);
        let (datanode, connections) = counting_datanode(vec![], Duration::ZERO).await;
        let first = connect_counted(&datanode, &connections, &config).await;
        let second = connect_counted(&datanode, &connections, &config).await;
        let third = connect_counted(&datanode, &connections, &config).await;
        let cache = Arc::new(DatanodeConnectionCache::default());
        let expiry_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        cache.release(first, expiry_runtime.handle());
        cache.release(second, &Handle::current());
        expiry_runtime.shutdown_background();

        assert!(
            eventually(|| connections.open() == 1).await,
            "idle connections stayed open after the expiry task's runtime shut down"
        );

        cache.release(third, &Handle::current());
        tokio::time::sleep(DATANODE_CACHE_EXPIRY + Duration::from_millis(1)).await;

        assert!(
            eventually(|| connections.open() == 0).await,
            "connection returned after the expiry task's runtime shut down stayed open after it expired"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn connection_returned_with_shut_down_runtime_closes() {
        let config = socket_timeout_config(0);
        let (datanode, connections) = counting_datanode(vec![], Duration::ZERO).await;
        let conn = connect_counted(&datanode, &connections, &config).await;
        let cache = Arc::new(DatanodeConnectionCache::default());
        let shut_down_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let shut_down_handle = shut_down_runtime.handle().clone();
        shut_down_runtime.shutdown_background();

        let (released, release_done) = std::sync::mpsc::channel();
        let releasing_cache = Arc::clone(&cache);
        std::thread::spawn(move || {
            releasing_cache.release(conn, &shut_down_handle);
            released.send(()).unwrap();
        });

        assert!(
            release_done.recv_timeout(Duration::from_secs(5)).is_ok(),
            "returning a connection with a shut-down runtime deadlocked"
        );
        assert!(
            eventually(|| connections.open() == 0).await,
            "connection returned with a shut-down runtime stayed open"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn checkout_removes_expired_connections_only_for_requested_datanode() {
        let config = socket_timeout_config(0);
        let datanode = fake_datanode(vec![], Duration::ZERO).await;
        let other_datanode = fake_datanode(vec![], Duration::ZERO).await;
        let cache = Arc::new(DatanodeConnectionCache::default());
        // Nothing drives this runtime, so the expiry task never runs.
        let idle_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        cache.release(connect(&datanode, &config).await, idle_runtime.handle());
        cache.release(
            connect(&other_datanode, &config).await,
            idle_runtime.handle(),
        );
        tokio::time::sleep(DATANODE_CACHE_EXPIRY).await;

        assert!(cache.get(&datanode, &config).is_none());
        let other_url = datanode_url(&other_datanode, &config);
        {
            let state = cache.state.lock().unwrap();
            assert_eq!(state.by_url.len(), 1);
            assert!(state.by_url.contains_key(&other_url));
        }
        idle_runtime.shutdown_background();
    }

    #[tokio::test(start_paused = true)]
    async fn dropped_cache_closes_idle_connections_and_ends_expiry_task() {
        let config = socket_timeout_config(0);
        let (datanode, connections) = counting_datanode(vec![], Duration::ZERO).await;
        let tasks_without_connections = alive_tasks();
        let cache = Arc::new(DatanodeConnectionCache::default());
        let conn = connect_counted(&datanode, &connections, &config).await;
        cache.release(conn, &Handle::current());
        // Let the expiry task start waiting for the next expiry.
        tokio::task::yield_now().await;

        drop(cache);

        assert!(
            eventually(|| connections.open() == 0).await,
            "dropped cache kept its idle connection open"
        );
        assert!(
            eventually(|| alive_tasks() == tasks_without_connections).await,
            "expiry task outlived its cache"
        );
    }
}
