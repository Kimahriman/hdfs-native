use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use ::hdfs_native::WriteOptions;
use ::hdfs_native::file::{FileReader, FileWriter};
use ::hdfs_native::{
    Client,
    client::{FileStatus, ListStatusIterator},
    sync::{
        Client as SyncClient, ClientBuilder as SyncClientBuilder,
        FileReadStream as SyncFileReadStream, FileReader as SyncFileReader,
        FileWriter as SyncFileWriter, ListStatusIterator as SyncListStatusIterator,
    },
};
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use hdfs_native::acl::{AclEntry, AclStatus, FsAction};
use hdfs_native::client::{ClientBuilder, ContentSummary};
use pyo3::exceptions::PyStopAsyncIteration;
use pyo3::prelude::*;

mod error;
mod token;

use crate::error::{
    BlocksNotFound, ChecksumError, DataTransferError, ErasureCodingError, FatalRPCError,
    GSSAPIError, HdfsError, InternalError, InvalidArgument, InvalidPath, InvalidRPCResponse,
    NoSASLMechanism, OperationFailed, PythonHdfsError, RPCError, SASLError, TrashNotEnabled,
    UnsupportedErasureCodingPolicy, UrlParseError, XmlParseError,
};
use crate::token::PyToken;

type PyHdfsResult<T> = Result<T, PythonHdfsError>;

#[pyclass(get_all, frozen, name = "FileStatus")]
/// Metadata describing an HDFS file or directory.
struct PyFileStatus {
    /// HDFS path.
    path: String,
    /// File length in bytes.
    length: usize,
    /// Whether the path is a directory.
    isdir: bool,
    /// Unix permission bits.
    permission: u16,
    /// File or directory owner.
    owner: String,
    /// File or directory group.
    group: String,
    /// Modification time in milliseconds since the Unix epoch.
    modification_time: u64,
    /// Access time in milliseconds since the Unix epoch.
    access_time: u64,
    /// Replication factor, or `None` when not applicable.
    replication: Option<u32>,
    /// Block size in bytes, or `None` when not applicable.
    blocksize: Option<u64>,
}

impl From<FileStatus> for PyFileStatus {
    fn from(value: FileStatus) -> Self {
        Self {
            path: value.path,
            length: value.length,
            isdir: value.isdir,
            permission: value.permission,
            owner: value.owner,
            group: value.group,
            modification_time: value.modification_time,
            access_time: value.access_time,
            replication: value.replication,
            blocksize: value.blocksize,
        }
    }
}

#[pymethods]
impl PyFileStatus {
    /// Return a dataclass-esque format for the repr
    fn __repr__(&self) -> String {
        format!(
            "FileStatus(path='{}', length={}, isdir={}, permission={}, owner={}, group={}, modification_time={}, access_time={}, replication={}, blocksize={})",
            self.path,
            self.length,
            self.isdir,
            self.permission,
            self.owner,
            self.group,
            self.modification_time,
            self.access_time,
            self.replication
                .map(|r| r.to_string())
                .unwrap_or("None".to_string()),
            self.blocksize
                .map(|r| r.to_string())
                .unwrap_or("None".to_string())
        )
    }
}

#[pyclass(name = "FileStatusIter")]
struct PyFileStatusIter {
    inner: Arc<Mutex<SyncListStatusIterator>>,
}

#[pymethods]
impl PyFileStatusIter {
    pub fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(slf: PyRefMut<'_, Self>) -> PyHdfsResult<Option<PyFileStatus>> {
        let inner = Arc::clone(&slf.inner);
        if let Some(result) = slf.py().detach(|| inner.lock().unwrap().next()) {
            Ok(Some(PyFileStatus::from(result?)))
        } else {
            Ok(None)
        }
    }
}

#[pyclass(get_all, frozen, name = "ContentSummary")]
/// Aggregate counts, lengths, and quotas for an HDFS path.
struct PyContentSummary {
    /// Total file length in bytes.
    length: u64,
    /// Number of files.
    file_count: u64,
    /// Number of directories.
    directory_count: u64,
    /// Namespace quota, or `-1` when unset.
    quota: i128,
    /// Total space consumed in bytes.
    space_consumed: u64,
    /// Space quota in bytes, or `-1` when unset.
    space_quota: i128,
}

// Hadoop encodes an unset quota (-1) as uint64. Preserve every other value.
fn python_quota(quota: u64) -> i128 {
    match quota {
        u64::MAX => -1,
        value => i128::from(value),
    }
}

impl From<ContentSummary> for PyContentSummary {
    fn from(value: ContentSummary) -> Self {
        Self {
            length: value.length,
            file_count: value.file_count,
            directory_count: value.directory_count,
            quota: python_quota(value.quota),
            space_consumed: value.space_consumed,
            space_quota: python_quota(value.space_quota),
        }
    }
}

#[pymethods]
impl PyContentSummary {
    /// Return a dataclass-esque format for the repr
    fn __repr__(&self) -> String {
        format!(
            "ContentSummary(length={}, file_count={}, directory_count={}, quota={}, space_consumed={}, space_quota={})",
            self.length,
            self.file_count,
            self.directory_count,
            self.quota,
            self.space_consumed,
            self.space_quota,
        )
    }
}

#[pyclass(get_all, frozen, name = "AclStatus")]
/// ACL owner, permissions, and entries for an HDFS path.
struct PyAclStatus {
    /// Path owner.
    owner: String,
    /// Path group.
    group: String,
    /// Whether the sticky bit is set.
    sticky: bool,
    /// ACL entries attached to the path.
    entries: Vec<PyAclEntry>,
    /// Unix permission bits.
    permission: u16,
}

impl From<AclStatus> for PyAclStatus {
    fn from(value: AclStatus) -> Self {
        Self {
            owner: value.owner,
            group: value.group,
            sticky: value.sticky,
            entries: value.entries.into_iter().map(PyAclEntry::from).collect(),
            permission: value.permission,
        }
    }
}

#[pymethods]
impl PyAclStatus {
    /// Return a dataclass-esque format for the repr
    fn __repr__(&self) -> String {
        format!("AclStatus(owner='{}')", self.owner)
    }
}

#[pyclass(get_all, set_all, name = "AclEntry", from_py_object)]
#[derive(Clone, Default)]
/// One access-control-list entry for a file or directory.
struct PyAclEntry {
    /// Entry type, such as `user` or `group`.
    r#type: String,
    /// Whether the entry applies to the current path or as a default.
    scope: String,
    /// Permissions expressed as a three-character mode such as `rwx`.
    permissions: String,
    /// User or group name for named entries, or `None` for unnamed entries.
    name: Option<String>,
}

impl From<AclEntry> for PyAclEntry {
    fn from(value: AclEntry) -> Self {
        Self {
            r#type: value.r#type.to_string(),
            scope: value.scope.to_string(),
            permissions: value.permissions.to_string(),
            name: value.name,
        }
    }
}

impl From<PyAclEntry> for AclEntry {
    fn from(value: PyAclEntry) -> Self {
        Self {
            r#type: value.r#type.into(),
            scope: value.scope.into(),
            permissions: value.permissions.into(),
            name: value.name,
        }
    }
}

impl FromIterator<PyAclEntry> for Vec<AclEntry> {
    fn from_iter<T: IntoIterator<Item = PyAclEntry>>(iter: T) -> Self {
        iter.into_iter().map(AclEntry::from).collect()
    }
}

#[pymethods]
impl PyAclEntry {
    #[new]
    #[pyo3(signature = (r#type, scope, permissions, name=None))]
    pub fn new(r#type: String, scope: String, permissions: String, name: Option<String>) -> Self {
        Self {
            r#type,
            scope,
            permissions,
            name,
        }
    }

    /// Return a dataclass-esque format for the repr
    fn __repr__(&self) -> String {
        format!(
            "AclEntry(type='{}', scope='{}', permissions='{}', name='{:?}')",
            self.r#type, self.scope, self.permissions, self.name
        )
    }
}

#[pyclass(name = "FileReadStream")]
struct PyFileReadStream {
    inner: Arc<Mutex<SyncFileReadStream>>,
}

#[pymethods]
impl PyFileReadStream {
    pub fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(slf: PyRefMut<'_, Self>) -> PyHdfsResult<Option<Cow<'_, [u8]>>> {
        let inner = Arc::clone(&slf.inner);
        if let Some(result) = slf.py().detach(|| inner.lock().unwrap().next()) {
            Ok(Some(Cow::from(result?.to_vec())))
        } else {
            Ok(None)
        }
    }
}

#[pyclass]
struct RawFileReader {
    inner: SyncFileReader,
}

#[pymethods]
impl RawFileReader {
    pub fn file_length(&self) -> usize {
        self.inner.file_length()
    }

    pub fn seek(&mut self, pos: usize) {
        self.inner.set_position(pos);
    }

    pub fn tell(&self) -> usize {
        self.inner.tell()
    }

    pub fn read(&mut self, len: i64, py: Python) -> PyHdfsResult<Cow<'_, [u8]>> {
        let read_len = if len < 0 {
            self.inner.remaining()
        } else {
            len as usize
        };
        Ok(Cow::from(
            py.detach(|| self.inner.read_bytes(read_len))?.to_vec(),
        ))
    }

    pub fn read_range(&self, offset: usize, len: usize, py: Python) -> PyHdfsResult<Cow<'_, [u8]>> {
        Ok(Cow::from(
            py.detach(|| self.inner.read_range(offset, len))?.to_vec(),
        ))
    }

    pub fn read_range_stream(&self, offset: usize, len: usize) -> PyFileReadStream {
        PyFileReadStream {
            inner: Arc::new(Mutex::new(self.inner.read_range_stream(offset, len))),
        }
    }
}

#[pyclass(get_all, set_all, name = "WriteOptions", from_py_object)]
#[derive(Clone)]
/// Options controlling how a new HDFS file is created.
struct PyWriteOptions {
    /// Requested block size in bytes, or `None` for `dfs.blocksize` from the client config,
    /// else the NameNode's default.
    block_size: Option<u64>,
    /// Requested replication factor, or `None` for `dfs.replication` from the client config,
    /// else the NameNode's default.
    replication: Option<u32>,
    /// Unix permission bits for the new file.
    permission: u32,
    /// Whether to replace an existing file.
    overwrite: bool,
    /// Whether to create missing parent directories.
    create_parent: bool,
}

impl From<PyWriteOptions> for WriteOptions {
    fn from(value: PyWriteOptions) -> Self {
        Self {
            block_size: value.block_size,
            replication: value.replication,
            permission: value.permission,
            overwrite: value.overwrite,
            create_parent: value.create_parent,
        }
    }
}

impl From<WriteOptions> for PyWriteOptions {
    fn from(value: WriteOptions) -> Self {
        Self {
            block_size: value.block_size,
            replication: value.replication,
            permission: value.permission,
            overwrite: value.overwrite,
            create_parent: value.create_parent,
        }
    }
}

#[pymethods]
impl PyWriteOptions {
    #[new]
    #[pyo3(signature = (block_size=None, replication=None, permission=None, overwrite=None, create_parent=None))]
    pub fn new(
        block_size: Option<u64>,
        replication: Option<u32>,
        permission: Option<u32>,
        overwrite: Option<bool>,
        create_parent: Option<bool>,
    ) -> Self {
        let mut write_options = WriteOptions::default();
        if let Some(block_size) = block_size {
            write_options = write_options.block_size(block_size);
        }
        if let Some(replication) = replication {
            write_options = write_options.replication(replication);
        }
        if let Some(permission) = permission {
            write_options = write_options.permission(permission);
        }
        if let Some(overwrite) = overwrite {
            write_options = write_options.overwrite(overwrite);
        }
        if let Some(create_parent) = create_parent {
            write_options = write_options.create_parent(create_parent);
        }

        PyWriteOptions::from(write_options)
    }

    /// Return a dataclass-esque format for the repr
    fn __repr__(&self) -> String {
        format!(
            "WriteOptions(block_size={}, replication={}, permission={}, overwrite={}, create_parent={})",
            self.block_size
                .map(|x| x.to_string())
                .unwrap_or("None".to_string()),
            self.replication
                .map(|x| x.to_string())
                .unwrap_or("None".to_string()),
            self.permission,
            self.overwrite,
            self.create_parent
        )
    }
}

#[pyclass]
struct RawFileWriter {
    inner: SyncFileWriter,
}

#[pymethods]
impl RawFileWriter {
    pub fn write(&mut self, buf: Vec<u8>, py: Python) -> PyHdfsResult<usize> {
        Ok(py.detach(|| self.inner.write_bytes(Bytes::from(buf)))?)
    }

    pub fn hsync(&mut self, py: Python) -> PyHdfsResult<()> {
        Ok(py.detach(|| self.inner.hsync())?)
    }

    pub fn close(&mut self, py: Python) -> PyHdfsResult<()> {
        Ok(py.detach(|| self.inner.close())?)
    }
}

#[pyclass(name = "RawClient", subclass)]
struct RawClient {
    inner: SyncClient,
}

#[pymethods]
impl RawClient {
    #[new]
    #[pyo3(signature = (url, config, config_dir, kerberos_principal=None, kerberos_keytab=None, kerberos_cache=None, user=None))]
    pub fn new(
        url: Option<&str>,
        config: Option<HashMap<String, String>>,
        config_dir: Option<&str>,
        kerberos_principal: Option<&str>,
        kerberos_keytab: Option<&str>,
        kerberos_cache: Option<&str>,
        user: Option<&str>,
    ) -> PyResult<Self> {
        // Initialize logging, ignore errors if this is called multiple times
        let _ = env_logger::try_init();

        let config = config.unwrap_or_default();

        let mut builder = SyncClientBuilder::new().with_config(config);

        if let Some(url) = url {
            builder = builder.with_url(url);
        }

        if let Some(config_dir) = config_dir {
            builder = builder.with_config_dir(config_dir);
        }

        if let Some(user) = user {
            builder = builder.with_user(user);
        }

        if let Some(principal) = kerberos_principal {
            builder = builder.with_kerberos_principal(principal);
        }

        if let Some(keytab) = kerberos_keytab {
            builder = builder.with_kerberos_keytab(keytab);
        }

        if let Some(cache) = kerberos_cache {
            builder = builder.with_kerberos_cache(cache);
        }

        let inner = builder.build().map_err(PythonHdfsError::from)?;

        Ok(RawClient { inner })
    }

    pub fn get_file_info(&self, path: &str, py: Python) -> PyHdfsResult<PyFileStatus> {
        Ok(py.detach(|| self.inner.get_file_info(path).map(PyFileStatus::from))?)
    }

    pub fn list_status(&self, path: &str, recursive: bool) -> PyFileStatusIter {
        let inner = self.inner.list_status_iter(path, recursive);
        PyFileStatusIter {
            inner: Arc::new(Mutex::new(inner)),
        }
    }

    pub fn glob_status(&self, pattern: String, py: Python) -> PyHdfsResult<Vec<PyFileStatus>> {
        py.detach(|| {
            self.inner
                .glob_status(pattern.as_ref())
                .map_err(PythonHdfsError::from)
                .map(|statuses| statuses.into_iter().map(PyFileStatus::from).collect())
        })
    }

    pub fn read(&self, path: &str, py: Python) -> PyHdfsResult<RawFileReader> {
        let file_reader = py.detach(|| self.inner.read(path))?;

        Ok(RawFileReader { inner: file_reader })
    }

    pub fn create(
        &self,
        src: &str,
        write_options: PyWriteOptions,
        py: Python,
    ) -> PyHdfsResult<RawFileWriter> {
        let file_writer =
            py.detach(|| self.inner.create(src, WriteOptions::from(write_options)))?;

        Ok(RawFileWriter { inner: file_writer })
    }

    pub fn append(&self, src: &str, py: Python) -> PyHdfsResult<RawFileWriter> {
        let file_writer = py.detach(|| self.inner.append(src))?;

        Ok(RawFileWriter { inner: file_writer })
    }

    pub fn recover_lease(&self, src: &str, py: Python) -> PyHdfsResult<bool> {
        Ok(py.detach(|| self.inner.recover_lease(src))?)
    }

    pub fn mkdirs(
        &self,
        path: &str,
        permission: u32,
        create_parent: bool,
        py: Python,
    ) -> PyHdfsResult<()> {
        Ok(py.detach(|| self.inner.mkdirs(path, permission, create_parent))?)
    }

    pub fn rename(&self, src: &str, dst: &str, overwrite: bool, py: Python) -> PyHdfsResult<()> {
        Ok(py.detach(|| self.inner.rename(src, dst, overwrite))?)
    }

    pub fn delete(&self, path: &str, recursive: bool, py: Python) -> PyHdfsResult<bool> {
        Ok(py.detach(|| self.inner.delete(path, recursive))?)
    }

    pub fn trash(&self, path: &str, py: Python) -> PyHdfsResult<Option<String>> {
        Ok(py.detach(|| self.inner.trash(path))?)
    }

    pub fn set_times(&self, path: &str, mtime: u64, atime: u64, py: Python) -> PyHdfsResult<()> {
        Ok(py.detach(|| self.inner.set_times(path, mtime, atime))?)
    }

    #[pyo3(signature = (path, owner=None, group=None))]
    pub fn set_owner(
        &self,
        path: &str,
        owner: Option<&str>,
        group: Option<&str>,
        py: Python,
    ) -> PyHdfsResult<()> {
        Ok(py.detach(|| self.inner.set_owner(path, owner, group))?)
    }

    pub fn set_permission(&self, path: &str, permission: u32, py: Python) -> PyHdfsResult<()> {
        Ok(py.detach(|| self.inner.set_permission(path, permission))?)
    }

    pub fn set_replication(&self, path: &str, replication: u32, py: Python) -> PyHdfsResult<bool> {
        Ok(py.detach(|| self.inner.set_replication(path, replication))?)
    }

    pub fn get_content_summary(&self, path: &str, py: Python) -> PyHdfsResult<PyContentSummary> {
        Ok(py.detach(|| self.inner.get_content_summary(path))?.into())
    }

    pub fn modify_acl_entries(
        &self,
        path: &str,
        acl_spec: Vec<PyAclEntry>,
        py: Python,
    ) -> PyHdfsResult<()> {
        Ok(py.detach(|| {
            self.inner
                .modify_acl_entries(path, acl_spec.into_iter().collect())
        })?)
    }

    pub fn remove_acl_entries(
        &self,
        path: &str,
        acl_spec: Vec<PyAclEntry>,
        py: Python,
    ) -> PyHdfsResult<()> {
        Ok(py.detach(|| {
            self.inner
                .remove_acl_entries(path, acl_spec.into_iter().collect())
        })?)
    }

    pub fn remove_default_acl(&self, path: &str, py: Python) -> PyHdfsResult<()> {
        Ok(py.detach(|| self.inner.remove_default_acl(path))?)
    }

    pub fn remove_acl(&self, path: &str, py: Python) -> PyHdfsResult<()> {
        Ok(py.detach(|| self.inner.remove_acl(path))?)
    }

    pub fn set_acl(&self, path: &str, acl_spec: Vec<PyAclEntry>, py: Python) -> PyHdfsResult<()> {
        Ok(py.detach(|| self.inner.set_acl(path, acl_spec.into_iter().collect()))?)
    }

    pub fn get_acl_status(&self, path: &str, py: Python) -> PyHdfsResult<PyAclStatus> {
        Ok(py.detach(|| self.inner.get_acl_status(path))?.into())
    }

    pub fn get_delegation_tokens(&self, renewer: &str, py: Python) -> PyHdfsResult<Vec<PyToken>> {
        let tokens = py.detach(|| self.inner.get_delegation_tokens(renewer))?;
        Ok(tokens.into_iter().map(PyToken).collect())
    }

    pub fn renew_delegation_token(&self, token: &PyToken, py: Python) -> PyHdfsResult<u64> {
        Ok(py.detach(|| self.inner.renew_delegation_token(&token.0))?)
    }

    pub fn cancel_delegation_token(&self, token: &PyToken, py: Python) -> PyHdfsResult<()> {
        Ok(py.detach(|| self.inner.cancel_delegation_token(&token.0))?)
    }

    pub fn check_access(&self, path: &str, mode: &str, py: Python) -> PyHdfsResult<()> {
        let mode = FsAction::from(mode);
        Ok(py.detach(|| self.inner.check_access(path, mode))?)
    }
}

#[pyclass(name = "FileStatusIter")]
struct PyAsyncFileStatusIter {
    inner: Arc<tokio::sync::Mutex<ListStatusIterator>>,
}

#[pymethods]
impl PyAsyncFileStatusIter {
    pub fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    pub fn __anext__<'py>(slf: PyRefMut<'_, Self>, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = slf.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            inner
                .lock()
                .await
                .next()
                .await
                .transpose()
                .map_err(PythonHdfsError::from)?
                .map(PyFileStatus::from)
                .ok_or(PyStopAsyncIteration::new_err(()))
        })
    }
}

#[pyclass(name = "AsyncFileReadStream")]
struct PyAsyncFileReadStream {
    inner: Arc<tokio::sync::Mutex<BoxStream<'static, hdfs_native::Result<Bytes>>>>,
}

#[pymethods]
impl PyAsyncFileReadStream {
    pub fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __anext__<'py>(slf: PyRefMut<'_, Self>, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = slf.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            inner
                .lock()
                .await
                .next()
                .await
                .transpose()
                .map_err(PythonHdfsError::from)?
                .map(|b| Cow::from(b.to_vec()))
                .ok_or(PyStopAsyncIteration::new_err(()))
        })
    }
}

#[pyclass]
struct AsyncRawFileReader {
    inner: FileReader,
}

#[pymethods]
impl AsyncRawFileReader {
    pub fn file_length(&self) -> usize {
        self.inner.file_length()
    }

    pub fn seek(&mut self, pos: usize) {
        self.inner.set_position(pos);
    }

    pub fn tell(&self) -> usize {
        self.inner.tell()
    }

    pub async fn read(&mut self, len: i64) -> PyHdfsResult<Cow<'static, [u8]>> {
        let read_len = if len < 0 {
            self.inner.remaining()
        } else {
            len as usize
        };
        Ok(Cow::from(self.inner.read_bytes(read_len).await?.to_vec()))
    }

    pub async fn read_range(&self, offset: usize, len: usize) -> PyHdfsResult<Cow<'static, [u8]>> {
        let bytes = self.inner.read_range(offset, len).await?.to_vec();
        Ok(Cow::from(bytes))
    }

    pub fn read_range_stream(&self, offset: usize, len: usize) -> PyAsyncFileReadStream {
        let stream = Arc::new(tokio::sync::Mutex::new(
            self.inner.read_range_stream(offset, len).boxed(),
        ));
        PyAsyncFileReadStream { inner: stream }
    }
}

#[pyclass]
struct AsyncRawFileWriter {
    inner: FileWriter,
}

#[pymethods]
impl AsyncRawFileWriter {
    pub async fn write(&mut self, buf: Vec<u8>) -> PyHdfsResult<usize> {
        Ok(self.inner.write_bytes(Bytes::from(buf)).await?)
    }

    pub async fn hsync(&mut self) -> PyHdfsResult<()> {
        Ok(self.inner.hsync().await?)
    }

    pub async fn close(&mut self) -> PyHdfsResult<()> {
        Ok(self.inner.close().await?)
    }
}

#[pyclass(name = "AsyncRawClient", subclass)]
struct AsyncRawClient {
    inner: Client,
}

#[pymethods]
impl AsyncRawClient {
    #[new]
    #[pyo3(signature = (url, config, config_dir, kerberos_principal=None, kerberos_keytab=None, kerberos_cache=None, user=None))]
    pub fn new(
        url: Option<&str>,
        config: Option<HashMap<String, String>>,
        config_dir: Option<&str>,
        kerberos_principal: Option<&str>,
        kerberos_keytab: Option<&str>,
        kerberos_cache: Option<&str>,
        user: Option<&str>,
    ) -> PyResult<Self> {
        // Initialize logging, ignore errors if this is called multiple times
        let _ = env_logger::try_init();

        let config = config.unwrap_or_default();

        let mut builder = ClientBuilder::new().with_config(config);

        if let Some(url) = url {
            builder = builder.with_url(url);
        }

        if let Some(config_dir) = config_dir {
            builder = builder.with_config_dir(config_dir);
        }

        if let Some(user) = user {
            builder = builder.with_user(user);
        }

        if let Some(principal) = kerberos_principal {
            builder = builder.with_kerberos_principal(principal);
        }

        if let Some(keytab) = kerberos_keytab {
            builder = builder.with_kerberos_keytab(keytab);
        }

        if let Some(cache) = kerberos_cache {
            builder = builder.with_kerberos_cache(cache);
        }

        let inner = builder.build().map_err(PythonHdfsError::from)?;

        Ok(Self { inner })
    }

    pub async fn get_file_info(&self, path: String) -> PyHdfsResult<PyFileStatus> {
        Ok(self
            .inner
            .get_file_info(&path)
            .await
            .map(PyFileStatus::from)?)
    }

    pub fn list_status(&self, path: &str, recursive: bool) -> PyAsyncFileStatusIter {
        let inner = self.inner.list_status_iter(path, recursive);
        PyAsyncFileStatusIter {
            inner: Arc::new(tokio::sync::Mutex::new(inner)),
        }
    }

    pub async fn glob_status(&self, pattern: String) -> PyHdfsResult<Vec<PyFileStatus>> {
        let statuses = self
            .inner
            .glob_status(pattern.as_ref())
            .await
            .map_err(PythonHdfsError::from)?;

        Ok(statuses.into_iter().map(PyFileStatus::from).collect())
    }

    pub async fn read(&self, path: String) -> PyHdfsResult<AsyncRawFileReader> {
        let file_reader = self.inner.read(&path).await?;

        Ok(AsyncRawFileReader { inner: file_reader })
    }

    pub async fn create(
        &self,
        src: String,
        write_options: PyWriteOptions,
    ) -> PyHdfsResult<AsyncRawFileWriter> {
        let file_writer = self
            .inner
            .create(&src, WriteOptions::from(write_options))
            .await?;

        Ok(AsyncRawFileWriter { inner: file_writer })
    }

    pub async fn append(&self, src: String) -> PyHdfsResult<AsyncRawFileWriter> {
        let file_writer = self.inner.append(&src).await?;

        Ok(AsyncRawFileWriter { inner: file_writer })
    }

    pub async fn recover_lease(&self, src: String) -> PyHdfsResult<bool> {
        Ok(self.inner.recover_lease(&src).await?)
    }

    pub async fn mkdirs(
        &self,
        path: String,
        permission: u32,
        create_parent: bool,
    ) -> PyHdfsResult<()> {
        Ok(self.inner.mkdirs(&path, permission, create_parent).await?)
    }

    pub async fn rename(&self, src: String, dst: String, overwrite: bool) -> PyHdfsResult<()> {
        Ok(self.inner.rename(&src, &dst, overwrite).await?)
    }

    pub async fn delete(&self, path: String, recursive: bool) -> PyHdfsResult<bool> {
        Ok(self.inner.delete(&path, recursive).await?)
    }

    pub async fn trash(&self, path: String) -> PyHdfsResult<Option<String>> {
        Ok(self.inner.trash(&path).await?)
    }

    pub async fn set_times(&self, path: String, mtime: u64, atime: u64) -> PyHdfsResult<()> {
        Ok(self.inner.set_times(&path, mtime, atime).await?)
    }

    #[pyo3(signature = (path, owner=None, group=None))]
    pub async fn set_owner(
        &self,
        path: String,
        owner: Option<String>,
        group: Option<String>,
    ) -> PyHdfsResult<()> {
        Ok(self
            .inner
            .set_owner(
                &path,
                owner.as_ref().map(String::as_ref),
                group.as_ref().map(String::as_ref),
            )
            .await?)
    }

    pub async fn set_permission(&self, path: String, permission: u32) -> PyHdfsResult<()> {
        Ok(self.inner.set_permission(&path, permission).await?)
    }

    pub async fn set_replication(&self, path: String, replication: u32) -> PyHdfsResult<bool> {
        Ok(self.inner.set_replication(&path, replication).await?)
    }

    pub async fn get_content_summary(&self, path: String) -> PyHdfsResult<PyContentSummary> {
        Ok(self.inner.get_content_summary(&path).await?.into())
    }

    pub async fn modify_acl_entries(
        &self,
        path: String,
        acl_spec: Vec<PyAclEntry>,
    ) -> PyHdfsResult<()> {
        Ok(self
            .inner
            .modify_acl_entries(&path, acl_spec.into_iter().collect())
            .await?)
    }

    pub async fn remove_acl_entries(
        &self,
        path: String,
        acl_spec: Vec<PyAclEntry>,
    ) -> PyHdfsResult<()> {
        Ok(self
            .inner
            .remove_acl_entries(&path, acl_spec.into_iter().collect())
            .await?)
    }

    pub async fn remove_default_acl(&self, path: String) -> PyHdfsResult<()> {
        Ok(self.inner.remove_default_acl(&path).await?)
    }

    pub async fn remove_acl(&self, path: String) -> PyHdfsResult<()> {
        Ok(self.inner.remove_acl(&path).await?)
    }

    pub async fn set_acl(&self, path: String, acl_spec: Vec<PyAclEntry>) -> PyHdfsResult<()> {
        Ok(self
            .inner
            .set_acl(&path, acl_spec.into_iter().collect())
            .await?)
    }

    pub async fn get_acl_status(&self, path: String) -> PyHdfsResult<PyAclStatus> {
        Ok(self.inner.get_acl_status(&path).await?.into())
    }

    pub async fn get_delegation_tokens(&self, renewer: String) -> PyHdfsResult<Vec<PyToken>> {
        let tokens = self.inner.get_delegation_tokens(&renewer).await?;
        Ok(tokens.into_iter().map(PyToken).collect())
    }

    pub async fn renew_delegation_token(&self, token: PyToken) -> PyHdfsResult<u64> {
        Ok(self.inner.renew_delegation_token(&token.0).await?)
    }

    pub async fn cancel_delegation_token(&self, token: PyToken) -> PyHdfsResult<()> {
        Ok(self.inner.cancel_delegation_token(&token.0).await?)
    }

    pub async fn check_access(&self, path: String, mode: String) -> PyHdfsResult<()> {
        let mode = FsAction::from(mode);
        Ok(self.inner.check_access(&path, mode).await?)
    }
}

/// A Python module implemented in Rust.
#[pymodule]
fn _internal(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<RawClient>()?;
    m.add_class::<PyFileStatus>()?;
    m.add_class::<PyContentSummary>()?;
    m.add_class::<PyWriteOptions>()?;
    m.add_class::<PyAclEntry>()?;
    m.add_class::<PyAclStatus>()?;
    m.add_class::<PyToken>()?;

    m.add_class::<AsyncRawClient>()?;

    m.add("HdfsError", m.py().get_type::<HdfsError>())?;
    m.add("DataTransferError", m.py().get_type::<DataTransferError>())?;
    m.add("ChecksumError", m.py().get_type::<ChecksumError>())?;
    m.add("InvalidPath", m.py().get_type::<InvalidPath>())?;
    m.add("InvalidArgument", m.py().get_type::<InvalidArgument>())?;
    m.add("UrlParseError", m.py().get_type::<UrlParseError>())?;
    m.add("OperationFailed", m.py().get_type::<OperationFailed>())?;
    m.add("BlocksNotFound", m.py().get_type::<BlocksNotFound>())?;
    m.add("TrashNotEnabled", m.py().get_type::<TrashNotEnabled>())?;
    m.add(
        "UnsupportedErasureCodingPolicy",
        m.py().get_type::<UnsupportedErasureCodingPolicy>(),
    )?;
    m.add(
        "ErasureCodingError",
        m.py().get_type::<ErasureCodingError>(),
    )?;
    m.add("InternalError", m.py().get_type::<InternalError>())?;
    m.add(
        "InvalidRPCResponse",
        m.py().get_type::<InvalidRPCResponse>(),
    )?;
    m.add("RPCError", m.py().get_type::<RPCError>())?;
    m.add("FatalRPCError", m.py().get_type::<FatalRPCError>())?;
    m.add("SASLError", m.py().get_type::<SASLError>())?;
    m.add("GSSAPIError", m.py().get_type::<GSSAPIError>())?;
    m.add("NoSASLMechanism", m.py().get_type::<NoSASLMechanism>())?;
    m.add("XmlParseError", m.py().get_type::<XmlParseError>())?;
    Ok(())
}

#[test]
fn content_summary_converts_only_unset_quotas() {
    let large = u64::MAX - 1;
    for (quota, space_quota, expected) in [
        (u64::MAX, 0, (-1, 0)),
        (128, u64::MAX, (128, -1)),
        (large, large, (i128::from(large), i128::from(large))),
    ] {
        let summary = PyContentSummary::from(ContentSummary {
            length: 37,
            file_count: 2,
            directory_count: 1,
            quota,
            space_consumed: 111,
            space_quota,
        });
        assert_eq!((summary.quota, summary.space_quota), expected);
    }
}
