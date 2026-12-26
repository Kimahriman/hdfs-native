use std::io::{self, SeekFrom};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use futures::stream::BoxStream;
use futures::{Stream, StreamExt, stream};
use log::warn;
use tokio::io::{AsyncRead, AsyncSeek, ReadBuf};
use tokio::runtime::Handle;

use crate::config::Configuration;
use crate::datanode::connection::DatanodeConnectionCache;
use crate::datanode::reader::{DeadNodes, get_block_stream};
use crate::datanode::writer::BlockWriter;
use crate::ec::{EcSchema, resolve_ec_policy};
use crate::encryption::codec::FileCryptoCodec;
use crate::namenode::protocol::{LeaseTracker, NamenodeProtocol};
use crate::proto::hdfs;
use crate::{HdfsError, Result};

// The last block usually reaches the NameNode a few milliseconds after the first try. The delay
// doubles for each retry, 16 seconds in total.
const COMPLETE_RETRY_DELAY_MS: u64 = 4;
const COMPLETE_RETRIES: u32 = 12;

fn io_error(error: HdfsError) -> io::Error {
    io::Error::other(error)
}

struct PendingRead {
    stream: BoxStream<'static, Result<Bytes>>,
    end_position: usize,
    buffered: Bytes,
}

#[cfg(test)]
type TestBlockStream = fn(usize, usize) -> BoxStream<'static, Result<Bytes>>;

// The hook is globally accessible to the reader code but scoped to the test task,
// so concurrent tests cannot replace one another's block stream.
#[cfg(test)]
tokio::task_local! {
    static FILE_READER_FAULT_INJECTOR: TestBlockStream;
}

pub struct FileReader {
    protocol: Arc<NamenodeProtocol>,
    datanode_connections: Arc<DatanodeConnectionCache>,
    located_blocks: hdfs::LocatedBlocksProto,
    ec_schema: Option<EcSchema>,
    position: usize,
    config: Arc<Configuration>,
    handle: Handle,
    pending_read: Option<std::sync::Mutex<PendingRead>>,
    crypto: Option<Arc<FileCryptoCodec>>,
    dead_nodes: Arc<DeadNodes>,
}

impl FileReader {
    pub(crate) fn new(
        protocol: Arc<NamenodeProtocol>,
        datanode_connections: Arc<DatanodeConnectionCache>,
        located_blocks: hdfs::LocatedBlocksProto,
        ec_schema: Option<EcSchema>,
        config: Arc<Configuration>,
        handle: Handle,
        crypto: Option<Arc<FileCryptoCodec>>,
    ) -> Self {
        Self {
            protocol,
            datanode_connections,
            located_blocks,
            ec_schema,
            position: 0,
            config,
            handle,
            pending_read: None,
            crypto,
            dead_nodes: Arc::default(),
        }
    }

    /// Returns the total size of the file
    pub fn file_length(&self) -> usize {
        self.located_blocks.file_length as usize
    }

    /// Returns the remaining bytes left based on the current cursor position.
    pub fn remaining(&self) -> usize {
        if self.position > self.file_length() {
            0
        } else {
            self.file_length() - self.position
        }
    }

    /// Sets the cursor to the position. Panics if the position is beyond the end of the file
    pub fn set_position(&mut self, pos: usize) {
        if pos > self.file_length() {
            panic!("Cannot seek beyond the end of a file");
        }
        self.pending_read = None;
        self.position = pos;
    }

    /// Returns the current cursor position in the file
    pub fn tell(&self) -> usize {
        self.position
    }

    /// Read up to `len` bytes into a new [Bytes] object, advancing the internal position in the file.
    /// An empty [Bytes] object will be returned if the end of the file has been reached.
    /// Errors and cancellation leave the cursor unchanged.
    pub async fn read_bytes(&mut self, len: usize) -> Result<Bytes> {
        self.pending_read = None;
        let len = len.min(self.remaining());
        if len == 0 {
            return Ok(Bytes::new());
        }

        let bytes = self.read_range(self.position, len).await?;
        self.position += bytes.len();
        Ok(bytes)
    }

    /// Read up to `buf.len()` bytes into the provided slice, advancing the internal position in the file.
    /// Returns the number of bytes that were read, or 0 if the end of the file has been reached.
    /// On error or cancellation the cursor stays put, but the buffer may be partially filled.
    pub async fn read_into(&mut self, buf: &mut [u8]) -> Result<usize> {
        self.pending_read = None;
        let len = buf.len().min(self.remaining());
        if len == 0 {
            return Ok(0);
        }

        self.read_range_buf(&mut buf[..len], self.position).await?;
        self.position += len;
        Ok(len)
    }

    /// Read up to `len` bytes starting at `offset` into a new [Bytes] object. The returned buffer
    /// could be smaller than `len` if `offset + len` extends beyond the end of the file.
    ///
    /// Panics if the requested range is outside of the file
    pub async fn read_range(&self, offset: usize, len: usize) -> Result<Bytes> {
        let mut stream = self.read_range_stream(offset, len);
        let mut buf = BytesMut::with_capacity(len);
        while let Some(bytes) = stream.next().await.transpose()? {
            buf.put(bytes);
        }
        Ok(buf.freeze())
    }

    /// Fill the buffer, returning an unexpected EOF error if the stream ends early.
    ///
    /// Panics if the requested range is outside of the file
    pub async fn read_range_buf(&self, mut buf: &mut [u8], offset: usize) -> Result<()> {
        let mut stream = self.read_range_stream(offset, buf.len());
        while let Some(bytes) = stream.next().await.transpose()? {
            buf.put(bytes);
        }

        if !buf.is_empty() {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
        }
        Ok(())
    }

    /// Return a stream of `Bytes` objects containing the content of the file
    ///
    /// Panics if the requested range is outside of the file
    pub fn read_range_stream(
        &self,
        offset: usize,
        len: usize,
    ) -> impl Stream<Item = Result<Bytes>> + use<> {
        if offset + len > self.file_length() {
            panic!("Cannot read past end of the file");
        }

        let block_streams: Vec<BoxStream<Result<Bytes>>> = self
            .located_blocks
            .blocks
            .iter()
            .flat_map(move |block| {
                let block_file_start = block.offset as usize;
                let block_file_end = block_file_start + block.b.num_bytes() as usize;

                if block_file_start < (offset + len) && block_file_end > offset {
                    // We need to read this block
                    let block_start = offset - usize::min(offset, block_file_start);
                    let block_end = usize::min(offset + len, block_file_end) - block_file_start;
                    #[cfg(test)]
                    if let Ok(stream) = FILE_READER_FAULT_INJECTOR
                        .try_with(|open| open(block_start, block_end - block_start))
                    {
                        return Some(stream);
                    }
                    Some(get_block_stream(
                        Arc::clone(&self.protocol),
                        Arc::clone(&self.datanode_connections),
                        block.clone(),
                        block_start,
                        block_end - block_start,
                        self.ec_schema.clone(),
                        Arc::clone(&self.config),
                        self.handle.clone(),
                        self.crypto.clone(),
                        Arc::clone(&self.dead_nodes),
                    ))
                } else {
                    // No data is needed from this block
                    None
                }
            })
            .collect();

        stream::iter(block_streams).flatten()
    }
}

impl AsyncRead for FileReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        if self.pending_read.is_none() {
            let len = buf.remaining().min(self.remaining());
            if len == 0 {
                return Poll::Ready(Ok(()));
            }

            let stream = self.read_range_stream(self.position, len).boxed();
            self.pending_read = Some(std::sync::Mutex::new(PendingRead {
                stream,
                end_position: self.position + len,
                buffered: Bytes::new(),
            }));
        }

        let pending = self.pending_read.as_mut().unwrap().get_mut().unwrap();
        while pending.buffered.is_empty() {
            match std::task::ready!(pending.stream.as_mut().poll_next(cx)) {
                Some(Ok(bytes)) => pending.buffered = bytes,
                Some(Err(error)) => {
                    self.pending_read = None;
                    return Poll::Ready(Err(io_error(error)));
                }
                None => {
                    self.pending_read = None;
                    return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()));
                }
            }
        }

        // A resumed read can have a smaller buffer. Report progress before
        // polling another packet so a later error cannot hide delivered bytes.
        let len = buf.remaining().min(pending.buffered.len());
        let end_position = pending.end_position;
        buf.put_slice(&pending.buffered.split_to(len));
        self.position += len;
        if self.position >= end_position {
            self.pending_read = None;
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncSeek for FileReader {
    fn start_seek(mut self: Pin<&mut Self>, position: SeekFrom) -> io::Result<()> {
        let file_length = self.file_length() as i128;
        let current = self.tell() as i128;
        let new_pos = match position {
            SeekFrom::Start(pos) => i128::from(pos),
            SeekFrom::End(offset) => file_length + i128::from(offset),
            SeekFrom::Current(offset) => current + i128::from(offset),
        };

        if new_pos < 0 || new_pos > file_length {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot seek outside of file bounds",
            ));
        }

        self.set_position(new_pos as usize);
        Ok(())
    }

    fn poll_complete(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        Poll::Ready(Ok(self.tell() as u64))
    }
}

pub struct FileWriter {
    src: String,
    protocol: Arc<NamenodeProtocol>,
    status: hdfs::HdfsFileStatusProto,
    config: Arc<Configuration>,
    handle: Handle,
    block_writer: Option<BlockWriter>,
    last_block: Option<hdfs::LocatedBlockProto>,
    closed: bool,
    bytes_written: usize,
    crypto: Option<Arc<FileCryptoCodec>>,
}

impl FileWriter {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        protocol: Arc<NamenodeProtocol>,
        src: String,
        status: hdfs::HdfsFileStatusProto,
        config: Arc<Configuration>,
        handle: Handle,
        // Some for append, None for create
        last_block: Option<hdfs::LocatedBlockProto>,
        crypto: Option<Arc<FileCryptoCodec>>,
    ) -> Self {
        protocol.add_file_lease(status.file_id(), status.namespace.clone());
        Self {
            protocol,
            src,
            status,
            config,
            handle,
            block_writer: None,
            last_block,
            closed: false,
            bytes_written: 0,
            crypto,
        }
    }

    async fn create_block_writer(&mut self) -> Result<()> {
        let new_block = if let Some(last_block) = self.last_block.take() {
            // Append operation on first write. Erasure code appends always just create a new block.
            if last_block.b.num_bytes() < self.status.blocksize() && self.status.ec_policy.is_none()
            {
                // The last block isn't full, just write data to it
                last_block
            } else {
                // The last block is full, so create a new block to write to
                self.protocol
                    .add_block(&self.src, Some(last_block.b), self.status.file_id)
                    .await?
                    .block
            }
        } else {
            // Not appending to an existing block, just create a new one
            // If there's an existing block writer, close it first
            let extended_block = if let Some(block_writer) = self.block_writer.take() {
                Some(block_writer.close().await?)
            } else {
                None
            };

            self.protocol
                .add_block(&self.src, extended_block, self.status.file_id)
                .await?
                .block
        };

        let block_writer = BlockWriter::new(
            Arc::clone(&self.protocol),
            new_block,
            self.protocol.get_cached_server_defaults().await?,
            Arc::clone(&self.config),
            self.handle.clone(),
            self.status
                .ec_policy
                .as_ref()
                .map(resolve_ec_policy)
                .transpose()?
                .as_ref(),
            &self.src,
            &self.status,
            self.crypto.clone(),
        )
        .await?;

        self.block_writer = Some(block_writer);
        Ok(())
    }

    async fn get_block_writer(&mut self) -> Result<&mut BlockWriter> {
        // If the current writer is full, or hasn't been created, create one
        if self.block_writer.as_ref().is_some_and(|b| b.is_full()) || self.block_writer.is_none() {
            self.create_block_writer().await?;
        }

        Ok(self.block_writer.as_mut().unwrap())
    }

    pub async fn write_bytes(&mut self, mut buf: Bytes) -> Result<usize> {
        let bytes_to_write = buf.len();
        while !buf.is_empty() {
            let block_writer = self.get_block_writer().await?;

            block_writer.write(&mut buf).await?;
        }

        self.bytes_written += bytes_to_write;

        Ok(bytes_to_write)
    }

    /// Persist all data written so far while keeping the writer open.
    ///
    /// On success, new readers can observe the synchronized length and the
    /// current replicated block has been synchronized by every DataNode in
    /// its pipeline. Erasure-coded files do not currently support this call.
    pub async fn hsync(&mut self) -> Result<()> {
        if self.closed {
            return Err(HdfsError::OperationFailed(
                "Cannot sync a closed file writer".to_string(),
            ));
        }
        let last_block_length = if let Some(block_writer) = self.block_writer.as_mut() {
            Some(block_writer.hsync().await?.num_bytes())
        } else {
            self.last_block.as_ref().map(|block| block.b.num_bytes())
        };
        self.protocol
            .fsync(&self.src, last_block_length, self.status.file_id)
            .await?;
        Ok(())
    }

    pub async fn close(&mut self) -> Result<()> {
        if !self.closed {
            let extended_block = if let Some(block_writer) = self.block_writer.take() {
                Some(block_writer.close().await?)
            } else {
                self.last_block.as_ref().map(|block| block.b.clone())
            };

            let mut retry_delay = COMPLETE_RETRY_DELAY_MS;
            let mut retries = 0;
            while retries < COMPLETE_RETRIES {
                let successful = self
                    .protocol
                    .complete(&self.src, extended_block.clone(), self.status.file_id)
                    .await?
                    .result;

                if successful {
                    self.closed = true;
                    return Ok(());
                }

                // Sleep in the provided runtime in case we are not called from a tokio runtime
                let sleep = {
                    let _guard = self.handle.enter();
                    tokio::time::sleep(Duration::from_millis(retry_delay))
                };
                sleep.await;

                retry_delay *= 2;
                retries += 1;
            }
            Err(HdfsError::OperationFailed(
                "Failed to complete file in time".to_string(),
            ))
        } else {
            Ok(())
        }
    }
}

impl Drop for FileWriter {
    fn drop(&mut self) {
        if !self.closed {
            warn!(
                "FileWriter dropped without being closed. File content may not have saved or may not be complete"
            );
        }

        self.protocol
            .remove_file_lease(self.status.file_id(), self.status.namespace.clone());
    }
}

#[cfg(test)]
mod reader_tests {
    use super::*;
    use crate::namenode::proxy::NameServiceProxy;
    use tokio::io::AsyncReadExt;

    fn reader() -> FileReader {
        let dir = tempfile::tempdir().unwrap();
        let config =
            Arc::new(Configuration::new(Some(dir.path().display().to_string()), None).unwrap());
        let handle = Handle::current();
        let proxy = NameServiceProxy::new(
            &"hdfs://localhost:8020".parse().unwrap(),
            config.clone(),
            handle.clone(),
            None,
            None,
        )
        .unwrap();
        let mut reader = FileReader::new(
            Arc::new(NamenodeProtocol::new(proxy, handle.clone())),
            Arc::default(),
            hdfs::LocatedBlocksProto {
                file_length: 5,
                blocks: vec![hdfs::LocatedBlockProto {
                    b: hdfs::ExtendedBlockProto {
                        num_bytes: Some(5),
                        ..Default::default()
                    },
                    ..Default::default()
                }],
                ..Default::default()
            },
            None,
            config,
            handle,
            None,
        );
        reader.set_position(1);
        reader
    }

    fn packet(offset: usize, len: usize) -> Result<Bytes> {
        Ok(Bytes::from_static(b"abcde").slice(offset..offset + len))
    }

    fn interrupted(offset: usize, len: usize) -> BoxStream<'static, Result<Bytes>> {
        let first = stream::iter([packet(offset, len.min(2))]);
        if len <= 2 {
            first.boxed()
        } else {
            first
                .chain(stream::iter([Err(io::Error::from(
                    io::ErrorKind::ConnectionReset,
                )
                .into())]))
                .boxed()
        }
    }

    #[tokio::test]
    async fn failed_reads_retry_from_the_original_position() {
        FILE_READER_FAULT_INJECTOR
            .scope(interrupted, async {
                let mut file = reader();
                assert!(
                    matches!(file.read_bytes(4).await, Err(HdfsError::IOError(e)) if e.kind() == io::ErrorKind::ConnectionReset)
                );
                assert_eq!(file.tell(), 1);
                let mut buf = [0; 4];
                assert!(
                    matches!(file.read_into(&mut buf).await, Err(HdfsError::IOError(e)) if e.kind() == io::ErrorKind::ConnectionReset)
                );
                assert_eq!(file.tell(), 1);
                assert_eq!(file.read_bytes(2).await.unwrap(), "bc");
                assert_eq!(file.tell(), 3);
            })
            .await;
    }

    #[tokio::test]
    async fn cancelled_reads_retry_from_the_original_position() {
        FILE_READER_FAULT_INJECTOR
            .scope(
                |offset, len| {
                    let first = stream::iter([packet(offset, len.min(2))]);
                    if len <= 2 {
                        first.boxed()
                    } else {
                        first.chain(stream::pending()).boxed()
                    }
                },
                async {
                    let mut file = reader();
                    assert!(futures::poll!(Box::pin(file.read_bytes(4))).is_pending());
                    assert_eq!(file.tell(), 1);
                    let mut buf = [0; 4];
                    assert!(futures::poll!(Box::pin(file.read_into(&mut buf))).is_pending());
                    assert_eq!(&buf[..2], b"bc");
                    assert_eq!(file.tell(), 1);
                    buf.fill(0);
                    assert_eq!(file.read_into(&mut buf[..2]).await.unwrap(), 2);
                    assert_eq!(&buf[..2], b"bc");
                    assert_eq!(file.tell(), 3);
                },
            )
            .await;
    }

    #[tokio::test]
    async fn short_stream_only_advances_by_bytes_returned() {
        FILE_READER_FAULT_INJECTOR
            .scope(|offset, len| stream::iter([packet(offset, len.min(2))]).boxed(), async {
                let mut file = reader();
                assert!(
                    matches!(file.read_into(&mut [0; 4]).await, Err(HdfsError::IOError(e)) if e.kind() == io::ErrorKind::UnexpectedEof)
                );
                assert_eq!(file.tell(), 1);
                assert_eq!(file.read_bytes(4).await.unwrap(), "bc");
                assert_eq!(file.tell(), 3);
                assert_eq!(file.read_bytes(4).await.unwrap(), "de");
                assert_eq!(file.tell(), 5);
            })
            .await;
    }

    #[tokio::test]
    async fn resumed_read_keeps_the_remainder_when_buffer_shrinks() {
        FILE_READER_FAULT_INJECTOR
            .scope(
                |offset, len| {
                    stream::once(async move {
                        tokio::task::yield_now().await;
                        packet(offset, len)
                    })
                    .boxed()
                },
                async {
                    let mut file = reader();
                    assert!(futures::poll!(Box::pin(file.read(&mut [0; 4]))).is_pending());
                    assert_eq!(file.tell(), 1);
                    let mut buf = [0; 3];
                    assert_eq!(file.read(&mut buf[..1]).await.unwrap(), 1);
                    assert_eq!(buf[0], b'b');
                    assert_eq!(file.tell(), 2);
                    assert_eq!(file.read(&mut buf).await.unwrap(), 3);
                    assert_eq!(&buf, b"cde");
                    assert_eq!(file.tell(), 5);
                },
            )
            .await;
    }

    #[tokio::test]
    async fn async_read_returns_progress_before_reporting_a_later_error() {
        FILE_READER_FAULT_INJECTOR
            .scope(interrupted, async {
                let mut file = reader();
                let mut buf = [0; 4];
                assert_eq!(file.read(&mut buf).await.unwrap(), 2);
                assert_eq!(&buf[..2], b"bc");
                assert_eq!(file.tell(), 3);
                let error = file.read(&mut buf).await.unwrap_err();
                assert!(
                    matches!(error.get_ref().unwrap().downcast_ref::<HdfsError>(), Some(HdfsError::IOError(e)) if e.kind() == io::ErrorKind::ConnectionReset)
                );
                assert_eq!(file.tell(), 3);
                assert_eq!(file.read(&mut buf).await.unwrap(), 2);
                assert_eq!(&buf[..2], b"de");
            })
            .await;
    }
}
