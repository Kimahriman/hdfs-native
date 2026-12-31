use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use futures::stream::BoxStream;
use futures::{StreamExt, stream};
use tokio::runtime::{Handle, Runtime, RuntimeFlavor};
use url::Url;

use crate::acl::{AclEntry, AclStatus, FsAction};
use crate::config::{self, Configuration};
use crate::datanode::connection::DatanodeConnectionCache;
use crate::ec::resolve_ec_policy;
use crate::encryption::codec::FileCryptoCodec;
#[cfg(feature = "kms")]
use crate::encryption::kms::KmsClient;
use crate::error::{HdfsError, Result};
use crate::file::{FileReader, FileWriter};
use crate::namenode::protocol::NamenodeProtocol;
use crate::namenode::proxy::NameServiceProxy;
use crate::proto::hdfs::hdfs_file_status_proto::FileType;
use hadoop_native::security::user::{Token, User};
use hadoop_native::security::{ClientAuth, KerberosCredentials};

use crate::glob::{GlobPattern, expand_glob, get_path_components, unescape_component};
use crate::proto::hdfs::{ContentSummaryProto, FileEncryptionInfoProto, HdfsFileStatusProto};

const TRASH_ROOT_DIR: &str = ".Trash";
const TRASH_CURRENT_DIR: &str = "Current";
const TRASH_DIR_PERMISSION: u32 = 0o700;

#[derive(Clone)]
pub struct WriteOptions {
    /// Block size. `None` uses `dfs.blocksize` from the client config, as in the Java client,
    /// or the NameNode's default when the config does not set it.
    pub block_size: Option<u64>,
    /// Replication factor. `None` uses `dfs.replication` from the client config, as in the Java
    /// client, or the NameNode's default when the config does not set it.
    pub replication: Option<u32>,
    /// Unix file permission before the client umask (`fs.permissions.umask-mode`) is applied.
    /// Defaults to 0o666, as in the Java client, so the default umask `022` gives 0o644
    /// ("rw-r--r--"). This is the raw octal value represented in base 10.
    pub permission: u32,
    /// Whether to overwrite the file, defaults to false. If true and the
    /// file does not exist, it will result in an error.
    pub overwrite: bool,
    /// Whether to create any missing parent directories, defaults to true. If false
    /// and the parent directory does not exist, an error will be returned.
    pub create_parent: bool,
}

impl Default for WriteOptions {
    fn default() -> Self {
        Self {
            block_size: None,
            replication: None,
            permission: 0o666,
            overwrite: false,
            create_parent: true,
        }
    }
}

impl AsRef<WriteOptions> for WriteOptions {
    fn as_ref(&self) -> &WriteOptions {
        self
    }
}

impl WriteOptions {
    /// Set the block_size for the new file
    pub fn block_size(mut self, block_size: u64) -> Self {
        self.block_size = Some(block_size);
        self
    }

    /// Set the replication for the new file
    pub fn replication(mut self, replication: u32) -> Self {
        self.replication = Some(replication);
        self
    }

    /// Set the raw octal permission value for the new file
    pub fn permission(mut self, permission: u32) -> Self {
        self.permission = permission;
        self
    }

    /// Set whether to overwrite an existing file
    pub fn overwrite(mut self, overwrite: bool) -> Self {
        self.overwrite = overwrite;
        self
    }

    /// Set whether to create all missing parent directories
    pub fn create_parent(mut self, create_parent: bool) -> Self {
        self.create_parent = create_parent;
        self
    }
}

#[derive(Debug, Clone)]
struct MountLink {
    viewfs_path: String,
    hdfs_path: String,
    protocol: Arc<NamenodeProtocol>,
}

impl MountLink {
    fn new(viewfs_path: &str, hdfs_path: &str, protocol: Arc<NamenodeProtocol>) -> Self {
        Self {
            viewfs_path: viewfs_path.trim_end_matches('/').to_string(),
            hdfs_path: hdfs_path.trim_end_matches('/').to_string(),
            protocol,
        }
    }

    fn target_path(&self) -> &str {
        if self.hdfs_path.is_empty() {
            "/"
        } else {
            &self.hdfs_path
        }
    }

    /// Convert a viewfs path into a name service path if it matches this link
    fn resolve(&self, path: &str) -> Option<String> {
        // Make sure we don't partially match the last component. It either needs to be an exact
        // match to a viewfs path, or needs to match with a trailing slash
        if path == self.viewfs_path {
            Some(self.target_path().to_owned())
        } else {
            path.strip_prefix(&format!("{}/", self.viewfs_path))
                .map(|relative_path| format!("{}/{}", self.hdfs_path, relative_path))
        }
    }
}

#[derive(Debug)]
struct MountTable {
    mounts: Vec<MountLink>,
    fallback: MountLink,
    home_dir: String,
}

impl MountTable {
    fn absolute_path<'a>(&self, path: &'a str) -> Cow<'a, str> {
        if path.starts_with('/') {
            Cow::Borrowed(path)
        } else {
            Cow::Owned(format!("{}/{path}", self.home_dir))
        }
    }

    fn resolve(&self, src: &str) -> (&MountLink, String) {
        let path = self.absolute_path(src);
        for link in self.mounts.iter() {
            if let Some(resolved) = link.resolve(&path) {
                return (link, resolved);
            }
        }
        (&self.fallback, self.fallback.resolve(&path).unwrap())
    }

    fn children_at(&self, absolute_path: &str) -> BTreeMap<String, Option<MountLink>> {
        let prefix = format!("{}/", absolute_path.trim_end_matches('/'));
        let mut children = BTreeMap::new();
        for mount in &self.mounts {
            let Some(relative_path) = mount.viewfs_path.strip_prefix(&prefix) else {
                continue;
            };
            if let Some((name, _)) = relative_path.split_once('/') {
                // A deeper mount implies a virtual directory unless a direct mount already exists.
                children.entry(name.to_owned()).or_insert(None);
            } else {
                children.insert(relative_path.to_owned(), Some(mount.clone()));
            }
        }
        children
    }
}

fn build_home_dir(
    scheme: &str,
    host: Option<&str>,
    config: &Configuration,
    username: &str,
) -> String {
    let prefix = match scheme {
        "hdfs" => config.get("dfs.user.home.dir.prefix"),
        "viewfs" => {
            host.and_then(|host| config.get(&format!("fs.viewfs.mounttable.{host}.homedir")))
        }
        _ => None,
    }
    .unwrap_or("/user");

    let prefix = prefix.trim_end_matches('/');
    if prefix.is_empty() {
        format!("/{username}")
    } else {
        format!("{prefix}/{username}")
    }
}

/// Holds either a [Runtime] or a [Handle] to an existing runtime for IO tasks
#[derive(Debug)]
pub enum IORuntime {
    Runtime(Runtime),
    Handle(Handle),
}

impl From<Runtime> for IORuntime {
    fn from(value: Runtime) -> Self {
        Self::Runtime(value)
    }
}

impl From<Handle> for IORuntime {
    fn from(value: Handle) -> Self {
        Self::Handle(value)
    }
}

impl IORuntime {
    fn handle(&self) -> Handle {
        match self {
            Self::Runtime(runtime) => runtime.handle().clone(),
            Self::Handle(handle) => handle.clone(),
        }
    }
}

/// Builds a new [Client] instance. Configs will be loaded with the following precedence:
///
/// - If method `ClientBuilder::with_config_dir` is invoked, configs will be loaded from `${config_dir}/{core,hdfs}-site.xml`
/// - If the `HADOOP_CONF_DIR` environment variable is defined, configs will be loaded from `${HADOOP_CONF_DIR}/{core,hdfs}-site.xml`
/// - If the `HADOOP_HOME` environment variable is defined, configs will be loaded from `${HADOOP_HOME}/etc/hadoop/{core,hdfs}-site.xml`
/// - Otherwise no configs are defined
///
/// Finally, configs set by `with_config` will override the configs loaded above.
///
/// If no URL is defined, the `fs.defaultFS` config must be defined and is used as the URL.
///
/// # Examples
///
/// Create a new client with given config directory
///
/// ```rust,no_run
/// # use hdfs_native::ClientBuilder;
/// let client = ClientBuilder::new()
///     .with_config_dir("/opt/hadoop/etc/hadoop")
///     .build()
///     .unwrap();
/// ```
///
/// Create a client that acquires credentials directly from a keytab:
///
/// An explicit principal is required. A keytab without a supplied cache uses
/// a native `MEMORY:` credential cache.
///
/// ```rust,no_run
/// # use hdfs_native::ClientBuilder;
/// let client = ClientBuilder::new()
///     .with_url("hdfs://namenode.example.com:9000")
///     .with_kerberos_principal("client@EXAMPLE.COM")
///     .with_kerberos_keytab("/run/secrets/client.keytab")
///     .build()
///     .unwrap();
/// ```
///
/// Create a new client with the environment variable
///
/// ```rust,no_run
/// # use hdfs_native::ClientBuilder;
/// unsafe { std::env::set_var("HADOOP_CONF_DIR", "/opt/hadoop/etc/hadoop") };
/// let client = ClientBuilder::new()
///     .build()
///     .unwrap();
/// ```
///
/// Create a new client using the fs.defaultFS config
///
/// ```rust
/// # use hdfs_native::ClientBuilder;
/// let client = ClientBuilder::new()
///     .with_config(vec![("fs.defaultFS", "hdfs://127.0.0.1:9000")])
///     .build()
///     .unwrap();
/// ```
///
/// Create a new client connecting to a specific URL:
///
/// ```rust
/// # use hdfs_native::ClientBuilder;
/// let client = ClientBuilder::new()
///     .with_url("hdfs://127.0.0.1:9000")
///     .build()
///     .unwrap();
/// ```
///
/// Create a new client using a dedicated tokio runtime for spawned tasks and IO operations
///
/// ```rust
/// # use hdfs_native::ClientBuilder;
/// let client = ClientBuilder::new()
///     .with_url("hdfs://127.0.0.1:9000")
///     .with_io_runtime(tokio::runtime::Runtime::new().unwrap())
///     .build()
///     .unwrap();
/// ```
///
/// Create a client with an explicit Kerberos credential cache:
///
/// ```rust,no_run
/// # use hdfs_native::ClientBuilder;
/// let client = ClientBuilder::new()
///     .with_url("hdfs://namenode.example.com:9000")
///     .with_kerberos_principal("client@EXAMPLE.COM")
///     .with_kerberos_cache("FILE:/run/krb5/client.ccache")
///     .build()
///     .unwrap();
/// ```
#[derive(Default)]
pub struct ClientBuilder {
    url: Option<String>,
    config: Option<HashMap<String, String>>,
    config_dir: Option<String>,
    runtime: Option<IORuntime>,
    user: Option<String>,
    kerberos_principal: Option<String>,
    kerberos_keytab: Option<String>,
    kerberos_cache: Option<String>,
}

impl ClientBuilder {
    /// Create a new [ClientBuilder]
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the URL to connect to. Can be the address of a single NameNode, or a logical NameService
    pub fn with_url(mut self, url: impl Into<String>) -> Self {
        self.url = Some(url.into());
        self
    }

    /// Set configs to use for the client. The provided configs will override any found in the config files loaded
    pub fn with_config(
        mut self,
        config: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        self.config = Some(
            config
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
        );
        self
    }

    /// Set the configration directory path to read from. The provided path will override the one provided by environment variable.
    pub fn with_config_dir(mut self, config_dir: impl Into<String>) -> Self {
        self.config_dir = Some(config_dir.into());
        self
    }

    /// Use a dedicated Tokio runtime for spawned tasks and I/O. Enable its I/O and time drivers.
    ///
    /// Pass an owned multi-thread [Runtime] or a [Handle] to a runtime you own. The builder
    /// rejects owned current-thread runtimes. For a current-thread handle, keep driving its
    /// runtime with [`Runtime::block_on`] while an RPC is pending, even if you await the RPC
    /// on another runtime.
    pub fn with_io_runtime(mut self, runtime: impl Into<IORuntime>) -> Self {
        self.runtime = Some(runtime.into());
        self
    }

    /// Set the effective user for the client. If not set, the client will detect user from environment variables `HADOOP_USER_NAME` or `HADOOP_PROXY_USER`.
    pub fn with_user(mut self, user: impl Into<String>) -> Self {
        self.user = Some(user.into());
        self
    }

    /// Set the Kerberos principal used by this client.
    pub fn with_kerberos_principal(mut self, principal: impl Into<String>) -> Self {
        self.kerberos_principal = Some(principal.into());
        self
    }

    /// Set the Kerberos keytab used by this client.
    pub fn with_kerberos_keytab(mut self, keytab: impl Into<String>) -> Self {
        self.kerberos_keytab = Some(keytab.into());
        self
    }

    /// Set the Kerberos credential cache used by this client.
    pub fn with_kerberos_cache(mut self, cache: impl Into<String>) -> Self {
        self.kerberos_cache = Some(cache.into());
        self
    }

    /// Synchronously create the [Client] instance from the provided settings.
    ///
    /// Use [`Self::build_async`] from async code when Hadoop XML config files may be loaded from
    /// disk.
    pub fn build(self) -> Result<Client> {
        let mut builder = self.validate_io_runtime()?;
        let config = Configuration::new(builder.config_dir.take(), builder.config.take())?;
        builder.build_with_config(config)
    }

    /// Asynchronously create a [Client] instance, loading XML config files without blocking a
    /// Tokio worker thread.
    ///
    /// Use this method when building from async code and Hadoop XML configs may be loaded from
    /// disk.
    pub async fn build_async(self) -> Result<Client> {
        let mut builder = self.validate_io_runtime()?;
        let config =
            Configuration::new_async(builder.config_dir.take(), builder.config.take()).await?;
        builder.build_with_config(config)
    }

    fn validate_io_runtime(self) -> Result<Self> {
        match self.runtime {
            Some(IORuntime::Runtime(rt))
                if rt.handle().runtime_flavor() == RuntimeFlavor::CurrentThread =>
            {
                // Dropping a runtime can block or panic inside another runtime.
                rt.shutdown_background();
                Err(HdfsError::InvalidArgument(
                    "Cannot drive an owned current-thread Tokio runtime. \
                     Pass a Handle or a multi-thread runtime instead."
                        .to_string(),
                ))
            }
            _ => Ok(self),
        }
    }

    fn build_with_config(self, config: Configuration) -> Result<Client> {
        let url = if let Some(url) = self.url {
            Url::parse(&url)?
        } else {
            Client::default_fs(&config)?
        };

        let kerberos_credentials = KerberosCredentials::new(
            self.kerberos_principal,
            self.kerberos_keytab,
            self.kerberos_cache,
        )?
        .map(ClientAuth::new);

        Client::build(&url, config, self.runtime, self.user, kerberos_credentials)
    }
}

#[derive(Clone, Debug)]
enum RuntimeHolder {
    Custom(Arc<IORuntime>),
    Default(Arc<OnceLock<Runtime>>),
}

impl RuntimeHolder {
    fn new(rt: Option<IORuntime>) -> Self {
        if let Some(rt) = rt {
            Self::Custom(Arc::new(rt))
        } else {
            Self::Default(Arc::new(OnceLock::new()))
        }
    }

    fn get_handle(&self) -> Handle {
        match self {
            Self::Custom(rt) => rt.handle().clone(),
            Self::Default(rt) => match Handle::try_current() {
                Ok(handle) => handle,
                Err(_) => rt
                    .get_or_init(|| Runtime::new().expect("Failed to create tokio runtime"))
                    .handle()
                    .clone(),
            },
        }
    }
}

/// A client to a speicific NameNode, NameService, or Viewfs mount table
///
/// A client keeps the DataNode connections its reads open for a few seconds and reuses them for
/// later reads. Clones of a client share these connections. Separately built clients never share
/// them, even with the same settings, so reuse one client, or clones of it, instead of building one
/// per operation.
#[derive(Clone, Debug)]
pub struct Client {
    mount_table: Arc<MountTable>,
    datanode_connections: Arc<DatanodeConnectionCache>,
    config: Arc<Configuration>,
    umask: u32,
    block_size: Option<u64>,
    replication: Option<u32>,
    // Store the runtime used for spawning all internal tasks. If we are not created
    // inside a tokio runtime, we will create our own to use.
    rt_holder: RuntimeHolder,
    // Built once at client construction from `hadoop.security.key.provider.path`.
    // `None` means the config does not set it; see `server_kms_clients`.
    #[cfg(feature = "kms")]
    kms_client: Option<Arc<KmsClient>>,
    // Built on demand from the `keyProviderUri` that a NameNode reports, keyed by that URI,
    // when `kms_client` is `None`. A ViewFS client can span NameNodes with different KMSs.
    #[cfg(feature = "kms")]
    server_kms_clients: Arc<tokio::sync::Mutex<HashMap<String, Arc<KmsClient>>>>,
    #[cfg(feature = "kms")]
    kms_user: String,
    #[cfg(feature = "kms")]
    kms_auth: Option<Arc<ClientAuth>>,
}

impl Client {
    fn default_fs(config: &Configuration) -> Result<Url> {
        let url = config
            .get(config::DEFAULT_FS)
            .ok_or(HdfsError::InvalidArgument(format!(
                "No {} setting found",
                config::DEFAULT_FS
            )))?;
        Ok(Url::parse(url)?)
    }

    fn build(
        url: &Url,
        config: Configuration,
        rt: Option<IORuntime>,
        user: Option<String>,
        auth: Option<Arc<ClientAuth>>,
    ) -> Result<Self> {
        let resolved_url = if !url.has_host() {
            let default_url = Self::default_fs(&config)?;
            if url.scheme() != default_url.scheme() || !default_url.has_host() {
                return Err(HdfsError::InvalidArgument(
                    "URL must contain a host".to_string(),
                ));
            }
            default_url
        } else {
            url.clone()
        };

        let umask = config.umask()?;
        let block_size = config.block_size()?;
        let replication = config.replication()?;
        let config = Arc::new(config);

        let rt_holder = RuntimeHolder::new(rt);

        let user_info = if config.security_enabled()
            && let Some(principal) = auth
                .as_deref()
                .and_then(|auth| auth.credentials())
                .and_then(|credentials| credentials.principal.as_deref())
        {
            User::get_user_info_from_principal(principal, user.clone())
        } else {
            User::get_user_info(user.clone(), config.security_enabled())
        };
        let username = user_info
            .effective_user
            .as_deref()
            .or(user_info.real_user.as_deref())
            .expect("User info must include a username");
        let home_dir = build_home_dir(
            resolved_url.scheme(),
            resolved_url.host_str(),
            config.as_ref(),
            username,
        );

        let mount_table = match url.scheme() {
            "hdfs" => {
                let proxy = NameServiceProxy::new(
                    &resolved_url,
                    Arc::clone(&config),
                    rt_holder.get_handle(),
                    user.clone(),
                    auth.clone(),
                )?;
                let protocol = Arc::new(NamenodeProtocol::new(proxy, rt_holder.get_handle()));

                MountTable {
                    mounts: Vec::new(),
                    fallback: MountLink::new("/", "/", protocol),
                    home_dir,
                }
            }
            "viewfs" => Self::build_mount_table(
                // Host is guaranteed to be present.
                resolved_url.host_str().expect("URL must have a host"),
                Arc::clone(&config),
                rt_holder.get_handle(),
                user.clone(),
                auth.clone(),
                home_dir,
            )?,
            _ => {
                return Err(HdfsError::InvalidArgument(
                    "Only `hdfs` and `viewfs` schemes are supported".to_string(),
                ));
            }
        };

        #[cfg(feature = "kms")]
        let kms_client =
            KmsClient::from_config(config.as_ref(), None, username.to_string(), auth.clone())?;

        Ok(Self {
            mount_table: Arc::new(mount_table),
            datanode_connections: Arc::default(),
            config,
            umask,
            block_size,
            replication,
            rt_holder,
            #[cfg(feature = "kms")]
            kms_client,
            #[cfg(feature = "kms")]
            server_kms_clients: Arc::default(),
            #[cfg(feature = "kms")]
            kms_user: username.to_string(),
            #[cfg(feature = "kms")]
            kms_auth: auth,
        })
    }

    fn build_mount_table(
        host: &str,
        config: Arc<Configuration>,
        handle: Handle,
        effective_user: Option<String>,
        auth: Option<Arc<ClientAuth>>,
        home_dir: String,
    ) -> Result<MountTable> {
        let mut mounts: Vec<MountLink> = Vec::new();
        let mut fallback: Option<MountLink> = None;

        for (viewfs_path, hdfs_url) in config.get_mount_table(host).iter() {
            let url = Url::parse(hdfs_url)?;
            if !url.has_host() {
                return Err(HdfsError::InvalidArgument(
                    "URL must contain a host".to_string(),
                ));
            }
            if url.scheme() != "hdfs" {
                return Err(HdfsError::InvalidArgument(
                    "Only hdfs mounts are supported for viewfs".to_string(),
                ));
            }
            let proxy = NameServiceProxy::new(
                &url,
                Arc::clone(&config),
                handle.clone(),
                effective_user.clone(),
                auth.clone(),
            )?;
            let protocol = Arc::new(NamenodeProtocol::new(proxy, handle.clone()));

            if let Some(prefix) = viewfs_path {
                mounts.push(MountLink::new(prefix, url.path(), protocol));
            } else {
                if fallback.is_some() {
                    return Err(HdfsError::InvalidArgument(
                        "Multiple viewfs fallback links found".to_string(),
                    ));
                }
                fallback = Some(MountLink::new("/", url.path(), protocol));
            }
        }

        if let Some(fallback) = fallback {
            // Sort the mount table from longest viewfs path to shortest. This makes sure more specific paths are considered first.
            mounts.sort_by_key(|m| m.viewfs_path.chars().filter(|c| *c == '/').count());
            mounts.reverse();

            Ok(MountTable {
                mounts,
                fallback,
                home_dir,
            })
        } else {
            Err(HdfsError::InvalidArgument(
                "No viewfs fallback mount found".to_string(),
            ))
        }
    }

    fn normalize_path(path: &str) -> String {
        let mut normalized = if path.is_empty() {
            "/".to_string()
        } else {
            path.to_string()
        };
        if !normalized.starts_with('/') {
            normalized.insert(0, '/');
        }
        while normalized.len() > 1 && normalized.ends_with('/') {
            normalized.pop();
        }
        normalized
    }

    fn join_paths(base: &str, suffix: &str) -> String {
        if suffix.is_empty() {
            return base.to_string();
        }
        let trimmed_base = if base.is_empty() { "/" } else { base };
        let suffix = suffix.trim_start_matches('/');
        if trimmed_base == "/" {
            format!("/{suffix}")
        } else {
            format!("{}/{}", trimmed_base.trim_end_matches('/'), suffix)
        }
    }

    fn is_prefix_path(parent: &str, child: &str) -> bool {
        if parent == "/" {
            return true;
        }
        child == parent || child.starts_with(&format!("{parent}/"))
    }

    fn current_time_millis() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }

    fn absolute_path(&self, path: &str) -> String {
        if path.starts_with('/') {
            Self::normalize_path(path)
        } else {
            let home = self.mount_table.home_dir.trim_end_matches('/');
            Self::normalize_path(&format!("{home}/{path}"))
        }
    }

    fn trash_root_path(&self) -> String {
        let home = Self::normalize_path(&self.mount_table.home_dir);
        Self::join_paths(&home, TRASH_ROOT_DIR)
    }

    async fn trash_enabled(&self, path: &str) -> Result<bool> {
        let (link, _) = self.mount_table.resolve(path);
        let server_defaults = link.protocol.get_cached_server_defaults().await?;
        Ok(server_defaults.trash_interval.unwrap_or_default() > 0)
    }

    fn split_parent_name(path: &str) -> Result<(String, String)> {
        let normalized = Self::normalize_path(path);
        if normalized == "/" {
            return Err(HdfsError::InvalidArgument(
                "Cannot move the root directory to trash".to_string(),
            ));
        }
        let (parent, name) = normalized
            .rsplit_once('/')
            .expect("Normalized path always contains '/'");
        let parent = if parent.is_empty() {
            "/".to_string()
        } else {
            parent.to_string()
        };
        Ok((parent, name.to_string()))
    }

    async fn non_dir_ancestor(&self, path: &str) -> Result<Option<String>> {
        let normalized = Self::normalize_path(path);
        let mut current = "/".to_string();
        for component in normalized.trim_start_matches('/').split('/') {
            if component.is_empty() {
                continue;
            }
            current = Self::join_paths(&current, component);
            match self.get_file_info(&current).await {
                Ok(status) => {
                    if !status.isdir {
                        return Ok(Some(current));
                    }
                }
                Err(HdfsError::FileNotFound(_)) => return Ok(None),
                Err(err) => return Err(err),
            }
        }
        Ok(None)
    }

    async fn ensure_unique_trash_path(&self, path: String) -> Result<String> {
        let base = path.clone();
        let mut candidate = path;
        loop {
            match self.get_file_info(&candidate).await {
                Ok(_) => {
                    candidate = format!("{}{}", base, Self::current_time_millis());
                }
                Err(HdfsError::FileNotFound(_)) => return Ok(candidate),
                Err(err) => return Err(err),
            }
        }
    }

    /// Retrieve the file status for the file at `path`.
    pub async fn get_file_info(&self, path: &str) -> Result<FileStatus> {
        let (link, resolved_path) = self.mount_table.resolve(path);
        match link.protocol.get_file_info(&resolved_path).await?.fs {
            Some(status) => Ok(FileStatus::from(status, path)),
            None => Err(HdfsError::FileNotFound(path.to_string())),
        }
    }

    /// Lists entries at `path`, including ViewFS mounts and their virtual parent directories.
    /// Returns an error if any result from `list_status_iter` fails.
    pub async fn list_status(&self, path: &str, recursive: bool) -> Result<Vec<FileStatus>> {
        let iter = self.list_status_iter(path, recursive);
        let statuses = iter
            .into_stream()
            .collect::<Vec<Result<FileStatus>>>()
            .await;

        let mut resolved_statues = Vec::<FileStatus>::with_capacity(statuses.len());
        for status in statuses.into_iter() {
            resolved_statues.push(status?);
        }

        Ok(resolved_statues)
    }

    /// Iterates over entries at `path`. If `recursive` is true, descends into directories,
    /// including directories reached through ViewFS mounts.
    pub fn list_status_iter(&self, path: &str, recursive: bool) -> ListStatusIterator {
        ListStatusIterator::new(path.to_string(), Arc::clone(&self.mount_table), recursive)
    }

    /// Opens a file reader for the file at `path`. Path should not include a scheme.
    pub async fn read(&self, path: &str) -> Result<FileReader> {
        let (link, resolved_path) = self.mount_table.resolve(path);
        // Get all block locations. Length is actually a signed value, but the proto uses an unsigned value
        let located_info = link
            .protocol
            .get_block_locations(&resolved_path, 0, i64::MAX as u64)
            .await?;

        if let Some(locations) = located_info.locations {
            let ec_schema = if let Some(ec_policy) = locations.ec_policy.as_ref() {
                Some(resolve_ec_policy(ec_policy)?)
            } else {
                None
            };

            let crypto = self
                .build_crypto_codec(&link.protocol, locations.file_encryption_info.as_ref())
                .await?;

            Ok(FileReader::new(
                Arc::clone(&link.protocol),
                Arc::clone(&self.datanode_connections),
                locations,
                ec_schema,
                Arc::clone(&self.config),
                self.rt_holder.get_handle(),
                crypto,
            ))
        } else {
            Err(HdfsError::FileNotFound(path.to_string()))
        }
    }

    /// Build a [`FileCryptoCodec`] for a file in an HDFS encryption zone.
    /// Returns `None` for files outside any zone. Returns an error if the file
    /// is encrypted but no KMS is configured for this client.
    async fn build_crypto_codec(
        &self,
        protocol: &NamenodeProtocol,
        info: Option<&FileEncryptionInfoProto>,
    ) -> Result<Option<Arc<FileCryptoCodec>>> {
        let Some(info) = info else {
            return Ok(None);
        };
        #[cfg(feature = "kms")]
        {
            let kms = self.kms_client(protocol).await?.ok_or_else(|| {
                HdfsError::OperationFailed(
                    "File is in an HDFS encryption zone but no KMS provider is configured \
                     (set `hadoop.security.key.provider.path` in core-site.xml, or on the \
                     NameNode)"
                        .to_string(),
                )
            })?;
            let dek = kms.decrypt_edek(info).await?;
            Ok(Some(Arc::new(FileCryptoCodec::new(info, dek)?)))
        }
        #[cfg(not(feature = "kms"))]
        {
            let _ = (protocol, info);
            Err(HdfsError::UnsupportedFeature(
                "file is in an HDFS encryption zone; reading or writing it requires \
                 building hdfs-native with the `kms` cargo feature"
                    .to_string(),
            ))
        }
    }

    /// The KMS client for a file served by `protocol`. Uses `hadoop.security.key.provider.path`
    /// when the config sets it. Otherwise uses the `keyProviderUri` in the NameNode's server
    /// defaults, like the Java client.
    #[cfg(feature = "kms")]
    async fn kms_client(&self, protocol: &NamenodeProtocol) -> Result<Option<Arc<KmsClient>>> {
        if let Some(kms) = &self.kms_client {
            return Ok(Some(Arc::clone(kms)));
        }
        let Some(uri) = protocol
            .get_cached_server_defaults()
            .await?
            .key_provider_uri
            .filter(|uri| !uri.trim().is_empty())
        else {
            return Ok(None);
        };
        let mut clients = self.server_kms_clients.lock().await;
        if let Some(kms) = clients.get(&uri) {
            return Ok(Some(Arc::clone(kms)));
        }
        let kms = KmsClient::from_config(
            self.config.as_ref(),
            Some(&uri),
            self.kms_user.clone(),
            self.kms_auth.clone(),
        )?;
        if let Some(kms) = &kms {
            clients.insert(uri, Arc::clone(kms));
        }
        Ok(kms)
    }

    /// Opens a new file for writing. See [WriteOptions] for options and behavior for different
    /// scenarios.
    pub async fn create(
        &self,
        src: &str,
        write_options: impl AsRef<WriteOptions>,
    ) -> Result<FileWriter> {
        let write_options = write_options.as_ref();

        let (link, resolved_path) = self.mount_table.resolve(src);

        let create_response = link
            .protocol
            .create(
                &resolved_path,
                write_options.permission,
                self.umask,
                write_options.overwrite,
                write_options.create_parent,
                write_options.replication.or(self.replication),
                write_options.block_size.or(self.block_size),
            )
            .await?;

        match create_response.fs {
            Some(status) => {
                let crypto = match self
                    .build_crypto_codec(&link.protocol, status.file_encryption_info.as_ref())
                    .await
                {
                    Ok(c) => c,
                    Err(e) => {
                        // The file already exists on the namenode but we can't
                        // build a codec to write to it. Clean it up so the
                        // caller doesn't see a zero-byte stub.
                        let _ = self.delete(src, false).await;
                        return Err(e);
                    }
                };

                Ok(FileWriter::new(
                    Arc::clone(&link.protocol),
                    resolved_path,
                    status,
                    Arc::clone(&self.config),
                    self.rt_holder.get_handle(),
                    None,
                    crypto,
                ))
            }
            None => Err(HdfsError::FileNotFound(src.to_string())),
        }
    }

    fn needs_new_block(class: &str, msg: &str) -> bool {
        class == "java.lang.UnsupportedOperationException" && msg.contains("NEW_BLOCK")
    }

    /// Opens an existing file for appending. An Err will be returned if the file does not exist. If the
    /// file is replicated, the current block will be appended to until it is full. If the file is erasure
    /// coded, a new block will be created.
    pub async fn append(&self, src: &str) -> Result<FileWriter> {
        let (link, resolved_path) = self.mount_table.resolve(src);

        // Assume the file is replicated and try to append to the current block. If the file is
        // erasure coded, then try again by appending to a new block.
        let append_response = match link.protocol.append(&resolved_path, false).await {
            Err(HdfsError::RPCError(class, msg)) if Self::needs_new_block(&class, &msg) => {
                link.protocol.append(&resolved_path, true).await?
            }
            resp => resp?,
        };

        match append_response.stat {
            Some(status) => {
                let crypto = match self
                    .build_crypto_codec(&link.protocol, status.file_encryption_info.as_ref())
                    .await
                {
                    Ok(c) => c,
                    Err(e) => {
                        // Release the open lease the namenode granted for the
                        // append we can no longer fulfill.
                        let _ = link
                            .protocol
                            .complete(
                                src,
                                append_response.block.as_ref().map(|b| b.b.clone()),
                                status.file_id,
                            )
                            .await;
                        return Err(e);
                    }
                };

                Ok(FileWriter::new(
                    Arc::clone(&link.protocol),
                    resolved_path,
                    status,
                    Arc::clone(&self.config),
                    self.rt_holder.get_handle(),
                    append_response.block,
                    crypto,
                ))
            }
            None => Err(HdfsError::FileNotFound(src.to_string())),
        }
    }

    /// Force lease recovery for an under-construction file.
    ///
    /// Returns `true` when the file is closed and stable. A `false` result
    /// means recovery has started but has not completed yet; callers may poll
    /// this method until it returns `true`.
    ///
    /// This operation fences the current writer for `src`. Callers must hold
    /// exclusive recovery authority for the path before invoking it.
    pub async fn recover_lease(&self, src: &str) -> Result<bool> {
        let (link, resolved_path) = self.mount_table.resolve(src);
        link.protocol
            .recover_lease(&resolved_path)
            .await
            .map(|response| response.result)
    }

    /// Create a new directory at `path` with the given `permission`.
    ///
    /// `permission` is the raw octal value representing the Unix style permission. For example, to
    /// set 755 (`rwxr-xr-x`) permissions, use 0o755. The client umask
    /// (`fs.permissions.umask-mode`, default `022`) is applied to it, as in the Java client.
    ///
    /// If `create_parent` is true, any missing parent directories will be created as well,
    /// otherwise an error will be returned if the parent directory doesn't already exist.
    pub async fn mkdirs(&self, path: &str, permission: u32, create_parent: bool) -> Result<()> {
        let (link, resolved_path) = self.mount_table.resolve(path);
        link.protocol
            .mkdirs(&resolved_path, permission, self.umask, create_parent)
            .await
            .map(|_| ())
    }

    async fn rename_internal(
        &self,
        src: &str,
        dst: &str,
        overwrite: bool,
        move_to_trash: bool,
    ) -> Result<()> {
        let (src_link, src_resolved_path) = self.mount_table.resolve(src);
        let (dst_link, dst_resolved_path) = self.mount_table.resolve(dst);
        if src_link.viewfs_path == dst_link.viewfs_path {
            src_link
                .protocol
                .rename(
                    &src_resolved_path,
                    &dst_resolved_path,
                    overwrite,
                    move_to_trash,
                )
                .await
                .map(|_| ())
        } else {
            Err(HdfsError::InvalidArgument(
                "Cannot rename across different name services".to_string(),
            ))
        }
    }

    /// Renames `src` to `dst`. Returns Ok(()) on success, and Err otherwise.
    pub async fn rename(&self, src: &str, dst: &str, overwrite: bool) -> Result<()> {
        self.rename_internal(src, dst, overwrite, false).await
    }

    /// Deletes the file or directory at `path`. If `recursive` is false and `path` is a non-empty
    /// directory, this will fail. Returns `Ok(true)` if it was successfully deleted.
    pub async fn delete(&self, path: &str, recursive: bool) -> Result<bool> {
        let (link, resolved_path) = self.mount_table.resolve(path);
        link.protocol
            .delete(&resolved_path, recursive)
            .await
            .map(|r| r.result)
    }

    /// Moves a file or directory at `path` into the user's trash. Returns `Ok(Some(path))` if
    /// moved, where `path` is the new location in the trash, or `Ok(None)` if the path is already
    /// under trash.
    pub async fn trash(&self, path: &str) -> Result<Option<String>> {
        if path.is_empty() {
            return Err(HdfsError::InvalidPath("Empty path".to_string()));
        }

        let src_abs = self.absolute_path(path);
        if !self.trash_enabled(&src_abs).await? {
            return Err(HdfsError::TrashNotEnabled);
        }

        let trash_root = self.trash_root_path();

        if Self::is_prefix_path(&trash_root, &src_abs) {
            return Ok(None);
        }
        if Self::is_prefix_path(&src_abs, &trash_root) {
            return Err(HdfsError::InvalidArgument(
                "Cannot move to trash because it contains the trash".to_string(),
            ));
        }

        let _ = self.get_file_info(&src_abs).await?;

        let (src_parent, src_name) = Self::split_parent_name(&src_abs)?;
        let trash_current = Self::join_paths(&trash_root, TRASH_CURRENT_DIR);
        let src_parent_rel = src_parent.trim_start_matches('/');
        let mut base_trash_path = if src_parent_rel.is_empty() {
            trash_current.clone()
        } else {
            Self::join_paths(&trash_current, src_parent_rel)
        };
        let mut trash_path = Self::join_paths(&base_trash_path, &src_name);

        for attempt in 0..2 {
            let mut mkdirs_error: Option<HdfsError> = None;
            loop {
                match self
                    .mkdirs(&base_trash_path, TRASH_DIR_PERMISSION, true)
                    .await
                {
                    Ok(()) => break,
                    Err(err) => {
                        if let Some(ancestor) = self.non_dir_ancestor(&base_trash_path).await? {
                            let timestamp = Self::current_time_millis();
                            base_trash_path = base_trash_path.replacen(
                                &ancestor,
                                &format!("{ancestor}{timestamp}"),
                                1,
                            );
                            trash_path = Self::join_paths(&base_trash_path, &src_name);
                            continue;
                        }
                        mkdirs_error = Some(err);
                        break;
                    }
                }
            }

            if let Some(err) = mkdirs_error {
                if attempt == 0 {
                    continue;
                }
                return Err(err);
            }

            let unique_trash_path = self.ensure_unique_trash_path(trash_path.clone()).await?;
            match self
                .rename_internal(&src_abs, &unique_trash_path, false, true)
                .await
            {
                Ok(()) => return Ok(Some(unique_trash_path)),
                Err(_) if attempt == 0 => continue,
                Err(err) => return Err(err),
            }
        }

        Err(HdfsError::OperationFailed(
            "Failed to move to trash after retry".to_string(),
        ))
    }

    /// Sets the modified and access times for a file. Times should be in milliseconds from the epoch.
    pub async fn set_times(&self, path: &str, mtime: u64, atime: u64) -> Result<()> {
        let (link, resolved_path) = self.mount_table.resolve(path);
        link.protocol
            .set_times(&resolved_path, mtime, atime)
            .await?;
        Ok(())
    }

    /// Optionally sets the owner and group for a file.
    pub async fn set_owner(
        &self,
        path: &str,
        owner: Option<&str>,
        group: Option<&str>,
    ) -> Result<()> {
        let (link, resolved_path) = self.mount_table.resolve(path);
        link.protocol
            .set_owner(&resolved_path, owner, group)
            .await?;
        Ok(())
    }

    /// Sets permissions for a file. Permission should be an octal number reprenting the Unix style
    /// permission.
    ///
    /// For example, to set permissions to rwxr-xr-x, use 0o755.
    pub async fn set_permission(&self, path: &str, permission: u32) -> Result<()> {
        let (link, resolved_path) = self.mount_table.resolve(path);
        link.protocol
            .set_permission(&resolved_path, permission)
            .await?;
        Ok(())
    }

    /// Sets the replication for a file.
    pub async fn set_replication(&self, path: &str, replication: u32) -> Result<bool> {
        let (link, resolved_path) = self.mount_table.resolve(path);
        let result = link
            .protocol
            .set_replication(&resolved_path, replication)
            .await?
            .result;

        Ok(result)
    }

    /// Gets a content summary for a file or directory rooted at `path`.
    pub async fn get_content_summary(&self, path: &str) -> Result<ContentSummary> {
        let (link, resolved_path) = self.mount_table.resolve(path);
        let result = link
            .protocol
            .get_content_summary(&resolved_path)
            .await?
            .summary;

        Ok(result.into())
    }

    /// Update ACL entries for file or directory at `path`. Existing entries will remain.
    pub async fn modify_acl_entries(&self, path: &str, acl_spec: Vec<AclEntry>) -> Result<()> {
        let (link, resolved_path) = self.mount_table.resolve(path);
        link.protocol
            .modify_acl_entries(&resolved_path, acl_spec)
            .await?;

        Ok(())
    }

    /// Remove specific ACL entries for file or directory at `path`.
    pub async fn remove_acl_entries(&self, path: &str, acl_spec: Vec<AclEntry>) -> Result<()> {
        let (link, resolved_path) = self.mount_table.resolve(path);
        link.protocol
            .remove_acl_entries(&resolved_path, acl_spec)
            .await?;

        Ok(())
    }

    /// Remove all default ACLs for file or directory at `path`.
    pub async fn remove_default_acl(&self, path: &str) -> Result<()> {
        let (link, resolved_path) = self.mount_table.resolve(path);
        link.protocol.remove_default_acl(&resolved_path).await?;

        Ok(())
    }

    /// Remove all ACL entries for file or directory at `path`.
    pub async fn remove_acl(&self, path: &str) -> Result<()> {
        let (link, resolved_path) = self.mount_table.resolve(path);
        link.protocol.remove_acl(&resolved_path).await?;

        Ok(())
    }

    /// Override all ACL entries for file or directory at `path`. If only access ACLs are provided,
    /// default ACLs are maintained. Likewise if only default ACLs are provided, access ACLs are
    /// maintained.
    pub async fn set_acl(&self, path: &str, acl_spec: Vec<AclEntry>) -> Result<()> {
        let (link, resolved_path) = self.mount_table.resolve(path);
        link.protocol.set_acl(&resolved_path, acl_spec).await?;

        Ok(())
    }

    /// Get the ACL status for the file or directory at `path`.
    pub async fn get_acl_status(&self, path: &str) -> Result<AclStatus> {
        let (link, resolved_path) = self.mount_table.resolve(path);
        Ok(link
            .protocol
            .get_acl_status(&resolved_path)
            .await?
            .result
            .into())
    }

    /// Check that the client's user is allowed to access `path` with every permission in `mode`.
    ///
    /// Returns [`HdfsError::PermissionDenied`] if access is denied and
    /// [`HdfsError::FileNotFound`] if `path` doesn't exist. Permissions can change after the
    /// check, so later operations on `path` can still be denied.
    pub async fn check_access(&self, path: &str, mode: FsAction) -> Result<()> {
        let (link, resolved_path) = self.mount_table.resolve(path);
        link.protocol.check_access(&resolved_path, mode).await?;

        Ok(())
    }

    /// The NameNode protocols this client uses, one per name service. A viewfs mount table can
    /// link several paths to the same name service.
    fn namenode_protocols(&self) -> Vec<&Arc<NamenodeProtocol>> {
        let mut protocols: Vec<&Arc<NamenodeProtocol>> = Vec::new();
        for link in self
            .mount_table
            .mounts
            .iter()
            .chain(std::iter::once(&self.mount_table.fallback))
        {
            if !protocols
                .iter()
                .any(|protocol| protocol.service_key() == link.protocol.service_key())
            {
                protocols.push(&link.protocol);
            }
        }
        protocols
    }

    /// The protocol of the name service that issued `token`.
    async fn namenode_protocol_for_token(&self, token: &Token) -> Result<&Arc<NamenodeProtocol>> {
        const TOKEN_KIND: &str = "HDFS_DELEGATION_TOKEN";
        if token.kind() != TOKEN_KIND {
            return Err(HdfsError::InvalidArgument(format!(
                "Expected an {TOKEN_KIND} token, got {}",
                token.kind()
            )));
        }
        for protocol in self.namenode_protocols() {
            if protocol.matches_token_service(token.service()).await? {
                return Ok(protocol);
            }
        }
        Err(HdfsError::InvalidArgument(format!(
            "Token for service {} was not issued by a NameNode this client uses",
            token.service()
        )))
    }

    /// Get a delegation token from each name service this client uses that `renewer` may renew,
    /// like Hadoop's `FileSystem.addDelegationTokens`. A client for an `hdfs://` URL requests
    /// one token. A ViewFS client requests one per name service in its mount table. Name services
    /// that issue no token are skipped, so the result can be empty.
    ///
    /// Secure NameNodes require clients to authenticate with Kerberos to issue delegation tokens.
    /// Each token's service is set so that clients find it in a token file named by
    /// `HADOOP_TOKEN_FILE_LOCATION`: `ha-hdfs:<nameservice>` for a logical name service, or
    /// the NameNode's address and port. Direct NameNode addresses use IPs by default and can
    /// use hostnames with `hadoop.security.token.service.use_ip=false`.
    pub async fn get_delegation_tokens(&self, renewer: &str) -> Result<Vec<Token>> {
        let mut tokens = Vec::new();
        for protocol in self.namenode_protocols() {
            let Some(token) = protocol.get_delegation_token(renewer).await?.token else {
                continue;
            };
            let mut token = Token::from(token);
            token.set_service(protocol.token_service().await?);
            tokens.push(token);
        }
        Ok(tokens)
    }

    /// Extend the lifetime of a delegation token issued by one of this client's name services,
    /// returning its new expiry time in milliseconds since the epoch. Only the token's renewer
    /// may renew it, and never beyond its maximum lifetime.
    pub async fn renew_delegation_token(&self, token: &Token) -> Result<u64> {
        let response = self
            .namenode_protocol_for_token(token)
            .await?
            .renew_delegation_token(token)
            .await?;
        Ok(response.new_expiry_time)
    }

    /// Cancel a delegation token issued by one of this client's name services, so it can no
    /// longer be used.
    pub async fn cancel_delegation_token(&self, token: &Token) -> Result<()> {
        self.namenode_protocol_for_token(token)
            .await?
            .cancel_delegation_token(token)
            .await?;
        Ok(())
    }

    /// Get all file statuses matching the glob `pattern`, sorted by full path.
    /// Hadoop-style globbing only applies to individual components of a path.
    pub async fn glob_status(&self, pattern: &str) -> Result<Vec<FileStatus>> {
        // Expand any brace groups first
        let flattened = expand_glob(pattern.to_string())?;

        let mut results: Vec<FileStatus> = Vec::new();

        for flat in flattened.into_iter() {
            // Make the pattern absolute-ish. We keep the pattern as-is; components
            // will be split on '/'. An empty pattern yields no results.
            if flat.is_empty() {
                continue;
            }

            let components = get_path_components(&flat);

            // Candidate holds a path (fully built so far) and optionally a resolved FileStatus
            #[derive(Clone, Debug)]
            struct Candidate {
                path: String,
                status: Option<FileStatus>,
            }

            // Start from the root placeholder
            let mut candidates: Vec<Candidate> = vec![Candidate {
                path: "/".to_string(),
                status: None,
            }];

            for (idx, comp) in components.iter().enumerate() {
                if candidates.is_empty() {
                    break;
                }

                let is_last = idx == components.len() - 1;

                let unescaped = unescape_component(comp);
                let glob_pat = GlobPattern::new(comp)?;

                if !is_last && !glob_pat.has_wildcard() {
                    // Optimization: just append the literal component to each candidate
                    for cand in candidates.iter_mut() {
                        if !cand.path.ends_with('/') {
                            cand.path.push('/');
                        }
                        cand.path.push_str(&unescaped);
                        // keep status as None (we'll resolve later if needed)
                    }
                    continue;
                }

                let mut new_candidates: Vec<Candidate> = Vec::new();

                for cand in candidates.into_iter() {
                    if glob_pat.has_wildcard() {
                        // List the directory represented by cand.path
                        let listing = match self.list_status(&cand.path, false).await {
                            Ok(listing) => listing,
                            Err(HdfsError::FileNotFound(_)) => continue,
                            Err(e) => return Err(e),
                        };
                        if listing.len() == 1 && listing[0].path == cand.path {
                            // listing corresponds to the candidate itself (file), skip
                            continue;
                        }

                        for child in listing.into_iter() {
                            // If this is not the terminal component, only recurse into directories
                            if !is_last && !child.isdir {
                                continue;
                            }

                            // child.path already contains the full path
                            // Extract the name portion to match against the glob pattern
                            let name = child
                                .path
                                .rsplit_once('/')
                                .map(|(_, n)| n)
                                .unwrap_or(child.path.as_str());

                            if glob_pat.matches(name) {
                                new_candidates.push(Candidate {
                                    path: child.path.clone(),
                                    status: Some(child),
                                });
                            }
                        }
                    } else {
                        // Non-glob component: use get_file_info for exact path
                        let mut next_path = cand.path.clone();
                        if !next_path.ends_with('/') {
                            next_path.push('/');
                        }
                        next_path.push_str(&unescaped);

                        match self.get_file_info(&next_path).await {
                            Ok(status) => {
                                if is_last || status.isdir {
                                    new_candidates.push(Candidate {
                                        path: status.path.clone(),
                                        status: Some(status),
                                    });
                                }
                            }
                            Err(HdfsError::FileNotFound(_)) => continue,
                            Err(e) => return Err(e),
                        }
                    }
                }

                candidates = new_candidates;
            }

            // Resolve any placeholder candidates (including root) and collect results
            for cand in candidates.into_iter() {
                let status = if let Some(s) = cand.status {
                    s
                } else {
                    // Try to resolve the path to a real FileStatus
                    match self.get_file_info(&cand.path).await {
                        Ok(s) => s,
                        Err(HdfsError::FileNotFound(_)) => continue,
                        Err(e) => return Err(e),
                    }
                };

                results.push(status);
            }
        }

        results.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        Ok(results)
    }
}

impl Default for Client {
    /// Creates a new HDFS Client based on the fs.defaultFS setting. Panics if the config files fail to load,
    /// no defaultFS is defined, or a setting such as the defaultFS is invalid.
    fn default() -> Self {
        ClientBuilder::new()
            .build()
            .expect("Failed to create default client")
    }
}

struct DirListingIterator {
    path: String,
    resolved_path: String,
    link: MountLink,
    // A child with no direct mount is a virtual directory containing deeper mounts.
    mount_children: BTreeMap<String, Option<MountLink>>,
    backing_entries: VecDeque<HdfsFileStatusProto>,
    backing_has_more: bool,
    start_after: Vec<u8>,
}

impl DirListingIterator {
    fn new(path: String, mount_table: &MountTable) -> Self {
        let (link, resolved_path) = mount_table.resolve(&path);
        let absolute_path = mount_table.absolute_path(&path);
        let mount_children = mount_table.children_at(&absolute_path);
        // An empty path means the home directory. Use its absolute path for mount children
        // so recursive listing resolves them under the home directory.
        let path = if path.is_empty() && !mount_children.is_empty() {
            absolute_path.trim_end_matches('/').to_owned()
        } else {
            path
        };

        DirListingIterator {
            path,
            resolved_path,
            link: link.clone(),
            mount_children,
            backing_entries: VecDeque::new(),
            backing_has_more: true,
            start_after: Vec::new(),
        }
    }

    async fn fetch_backing_batch(&mut self) -> Result<()> {
        let batch = match self
            .link
            .protocol
            .get_listing(&self.resolved_path, self.start_after.clone(), false)
            .await
        {
            Ok(listing) => listing.dir_list,
            // HDFS also reports file ancestors as access-control errors. Skip the backing
            // listing only after confirming that a file blocks this virtual directory.
            Err(HdfsError::PermissionDenied(_))
                if !self.mount_children.is_empty() && self.has_backing_file_ancestor().await =>
            {
                None
            }
            Err(error) => return Err(error),
        };
        let Some(batch) = batch else {
            // A directory with mount-table children can exist entirely in ViewFS.
            self.backing_has_more = false;
            return if self.mount_children.is_empty() {
                Err(HdfsError::FileNotFound(self.path.clone()))
            } else {
                Ok(())
            };
        };

        let mut entries = batch.partial_listing;
        self.backing_has_more = batch.remaining_entries > 0;
        // Advance past the last entry the NameNode sent, even if ViewFS hides it.
        self.start_after = entries
            .last()
            .map(|status| status.path.clone())
            .unwrap_or_default();

        if !self.mount_children.is_empty() {
            entries.retain(|status| {
                let name = std::str::from_utf8(&status.path).unwrap();
                // An empty name is the backing file itself. ViewFS makes this path a directory.
                !name.is_empty() && !self.mount_children.contains_key(name)
            });
        }
        self.backing_entries = entries.into();
        Ok(())
    }

    async fn has_backing_file_ancestor(&self) -> bool {
        let mut path = self.resolved_path.trim_end_matches('/');
        while let Some((parent, _)) = path.rsplit_once('/') {
            if parent.is_empty() {
                break;
            }
            match self.link.protocol.get_file_info(parent).await {
                Ok(response) => {
                    return response
                        .fs
                        .is_some_and(|status| status.file_type() == FileType::IsFile);
                }
                // This lookup may have hit the same file farther up the path.
                Err(HdfsError::PermissionDenied(_)) => path = parent,
                Err(_) => break,
            }
        }
        false
    }

    async fn next(&mut self) -> Option<Result<FileStatus>> {
        // Keep the mount names available for filtering until all backing batches are read.
        while self.backing_entries.is_empty() && self.backing_has_more {
            if let Err(error) = self.fetch_backing_batch().await {
                self.backing_has_more = false;
                self.mount_children.clear();
                return Some(Err(error));
            }
        }
        if let Some(status) = self.backing_entries.pop_front() {
            return Some(Ok(FileStatus::from(status, &self.path)));
        }
        self.next_mount_child().await
    }

    async fn next_mount_child(&mut self) -> Option<Result<FileStatus>> {
        let (name, mount) = self.mount_children.first_key_value()?;
        let path = Client::join_paths(&self.path, name);
        let target = if let Some(mount) = mount {
            mount
                .protocol
                .get_file_info(mount.target_path())
                .await
                .map(|response| response.fs)
        } else {
            Ok(None)
        };
        // Leave the entry queued if the caller cancels while the metadata request is in flight.
        self.mount_children.pop_first();
        Some(target.map(|status| match status {
            Some(status) => FileStatus::from(status, &path),
            None => FileStatus {
                path,
                length: 0,
                isdir: true,
                permission: 0o555,
                owner: String::new(),
                group: String::new(),
                modification_time: 0,
                access_time: 0,
                replication: None,
                blocksize: None,
            },
        }))
    }
}

pub struct ListStatusIterator {
    mount_table: Arc<MountTable>,
    recursive: bool,
    iters: Arc<tokio::sync::Mutex<Vec<DirListingIterator>>>,
}

impl ListStatusIterator {
    fn new(path: String, mount_table: Arc<MountTable>, recursive: bool) -> Self {
        let initial = DirListingIterator::new(path, &mount_table);

        ListStatusIterator {
            mount_table,
            recursive,
            iters: Arc::new(tokio::sync::Mutex::new(vec![initial])),
        }
    }

    pub async fn next(&self) -> Option<Result<FileStatus>> {
        let mut next_file: Option<Result<FileStatus>> = None;
        let mut iters = self.iters.lock().await;
        while next_file.is_none() {
            if let Some(iter) = iters.last_mut() {
                if let Some(file_result) = iter.next().await {
                    if let Ok(file) = file_result {
                        // Return the directory as the next result, but start traversing into that directory
                        // next if we're doing a recursive listing
                        if file.isdir && self.recursive {
                            iters.push(DirListingIterator::new(
                                file.path.clone(),
                                &self.mount_table,
                            ))
                        }
                        next_file = Some(Ok(file));
                    } else {
                        // Error, return that as the next element
                        next_file = Some(file_result)
                    }
                } else {
                    // We've exhausted this directory
                    iters.pop();
                }
            } else {
                // There's nothing left, just return None
                break;
            }
        }

        next_file
    }

    pub fn into_stream(self) -> BoxStream<'static, Result<FileStatus>> {
        let listing = stream::unfold(self, |state| async move {
            let next = state.next().await;
            next.map(|n| (n, state))
        });
        Box::pin(listing)
    }
}

#[derive(Debug, Clone)]
pub struct FileStatus {
    pub path: String,
    pub length: usize,
    pub isdir: bool,
    pub permission: u16,
    pub owner: String,
    pub group: String,
    pub modification_time: u64,
    pub access_time: u64,
    pub replication: Option<u32>,
    pub blocksize: Option<u64>,
}

impl FileStatus {
    fn from(value: HdfsFileStatusProto, base_path: &str) -> Self {
        let mut path = base_path.trim_end_matches("/").to_string();
        let relative_path = std::str::from_utf8(&value.path).unwrap();
        if !relative_path.is_empty() {
            path.push('/');
            path.push_str(relative_path);
        }

        // Root path should be a slash
        if path.is_empty() {
            path.push('/');
        }

        FileStatus {
            isdir: value.file_type() == FileType::IsDir,
            path,
            length: value.length as usize,
            permission: value.permission.perm as u16,
            owner: value.owner,
            group: value.group,
            modification_time: value.modification_time,
            access_time: value.access_time,
            replication: value.block_replication,
            blocksize: value.blocksize,
        }
    }
}

#[derive(Debug)]
pub struct ContentSummary {
    pub length: u64,
    pub file_count: u64,
    pub directory_count: u64,
    pub quota: u64,
    pub space_consumed: u64,
    pub space_quota: u64,
}

impl From<ContentSummaryProto> for ContentSummary {
    fn from(value: ContentSummaryProto) -> Self {
        ContentSummary {
            length: value.length,
            file_count: value.file_count,
            directory_count: value.directory_count,
            quota: value.quota,
            space_consumed: value.space_consumed,
            space_quota: value.space_quota,
        }
    }
}

#[cfg(test)]
mod test {
    use std::sync::{Arc, LazyLock};
    use std::time::Duration;

    use tokio::runtime::Runtime;
    use url::Url;

    use crate::{
        client::ClientBuilder,
        config::Configuration,
        datanode::fake_datanode::{block_packets, counting_datanode, fake_namenode, serve_rpc},
        namenode::{protocol::NamenodeProtocol, proxy::NameServiceProxy},
        proto::hdfs,
    };

    use super::{Client, MountLink, MountTable};

    static RT: LazyLock<Runtime> = LazyLock::new(|| Runtime::new().unwrap());

    fn create_protocol(url: &str) -> Arc<NamenodeProtocol> {
        let proxy = NameServiceProxy::new(
            &Url::parse(url).unwrap(),
            Arc::new(Configuration::new(None, None).unwrap()),
            RT.handle().clone(),
            None,
            None,
        )
        .unwrap();
        Arc::new(NamenodeProtocol::new(proxy, RT.handle().clone()))
    }

    #[test]
    fn test_default_fs() {
        assert!(
            ClientBuilder::new()
                .with_config(vec![("fs.defaultFS", "hdfs://test:9000")])
                .build()
                .is_ok()
        );

        assert!(
            ClientBuilder::new()
                .with_config(vec![("fs.defaultFS", "hdfs://")])
                .build()
                .is_err()
        );

        assert!(
            ClientBuilder::new()
                .with_url("hdfs://")
                .with_config(vec![("fs.defaultFS", "hdfs://test:9000")])
                .build()
                .is_ok()
        );

        assert!(
            ClientBuilder::new()
                .with_url("hdfs://")
                .with_config(vec![("fs.defaultFS", "hdfs://")])
                .build()
                .is_err()
        );

        assert!(
            ClientBuilder::new()
                .with_url("hdfs://")
                .with_config(vec![("fs.defaultFS", "viewfs://test")])
                .build()
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_build_async_loads_xml_config() {
        let temp_dir = tempfile::tempdir().unwrap();
        std::fs::write(
            temp_dir.path().join("core-site.xml"),
            r#"<configuration>
                <property>
                    <name>fs.defaultFS</name>
                    <value>hdfs://localhost:9000</value>
                </property>
            </configuration>"#,
        )
        .unwrap();

        let client = ClientBuilder::new()
            .with_config_dir(temp_dir.path().to_string_lossy().into_owned())
            .build_async()
            .await
            .unwrap();

        assert!(matches!(
            &client.rt_holder,
            super::RuntimeHolder::Default(runtime) if runtime.get().is_none()
        ));
    }

    #[test]
    fn test_mount_link_resolve() {
        let protocol = create_protocol("hdfs://127.0.0.1:9000");
        let link = MountLink::new("/view", "/hdfs", protocol);

        assert_eq!(link.resolve("/view/dir/file").unwrap(), "/hdfs/dir/file");
        assert_eq!(link.resolve("/view").unwrap(), "/hdfs");
        assert!(link.resolve("/hdfs/path").is_none());
    }

    #[test]
    fn test_fallback_link() {
        let protocol = create_protocol("hdfs://127.0.0.1:9000");
        let link = MountLink::new("", "/hdfs", Arc::clone(&protocol));

        assert_eq!(link.resolve("/path/to/file").unwrap(), "/hdfs/path/to/file");
        assert_eq!(link.resolve("/").unwrap(), "/hdfs/");
        assert_eq!(link.resolve("/hdfs/path").unwrap(), "/hdfs/hdfs/path");

        let link = MountLink::new("", "", protocol);
        assert_eq!(link.resolve("/").unwrap(), "/");
    }

    #[tokio::test]
    async fn delegation_tokens_target_unique_viewfs_name_services() {
        let client = ClientBuilder::new()
            .with_url("viewfs://cluster")
            .with_config([
                (
                    "fs.viewfs.mounttable.cluster.link./one",
                    "hdfs://127.0.0.1:9000/one",
                ),
                (
                    "fs.viewfs.mounttable.cluster.link./two",
                    "hdfs://127.0.0.1:9000/two",
                ),
                (
                    "fs.viewfs.mounttable.cluster.linkFallback",
                    "hdfs://127.0.0.1:9001",
                ),
            ])
            .build()
            .unwrap();

        let mut services = Vec::new();
        for protocol in client.namenode_protocols() {
            services.push(protocol.token_service().await.unwrap());
        }
        services.sort_unstable();
        assert_eq!(services, ["127.0.0.1:9000", "127.0.0.1:9001"]);
    }

    #[tokio::test]
    async fn delegation_token_routing_accepts_hostname_and_ha_endpoint_aliases() {
        let direct = ClientBuilder::new()
            .with_url("hdfs://localhost:8020")
            .with_config([("hadoop.security.token.service.use_ip", "true")])
            .build()
            .unwrap();
        let legacy_token =
            super::Token::new(vec![], vec![], "HDFS_DELEGATION_TOKEN", "localhost:8020");
        let protocol = direct
            .namenode_protocol_for_token(&legacy_token)
            .await
            .unwrap();
        assert_ne!(
            protocol.token_service().await.unwrap(),
            legacy_token.service()
        );

        let ha = ClientBuilder::new()
            .with_url("hdfs://cluster")
            .with_config([
                ("dfs.ha.namenodes.cluster", "nn1,nn2"),
                ("dfs.namenode.rpc-address.cluster.nn1", "127.0.0.1:8020"),
                ("dfs.namenode.rpc-address.cluster.nn2", "localhost:8021"),
                ("hadoop.security.token.service.use_ip", "true"),
            ])
            .build()
            .unwrap();
        for service in ["127.0.0.1:8020", "127.0.0.1:8021", "localhost:8021"] {
            let mut endpoint_token = legacy_token.clone();
            endpoint_token.set_service(service);
            let protocol = ha
                .namenode_protocol_for_token(&endpoint_token)
                .await
                .unwrap();
            assert_eq!(protocol.token_service().await.unwrap(), "ha-hdfs:cluster");
        }
    }

    #[test]
    fn building_a_client_does_not_resolve_namenode_addresses() {
        // A host under the reserved .invalid TLD never resolves, so a lookup would only fall
        // back to the hostname. The service key must be the unresolved address either way, and
        // building must not need DNS at all.
        let client = ClientBuilder::new()
            .with_url("hdfs://namenode.invalid:8020")
            .build()
            .unwrap();
        let keys: Vec<_> = client
            .namenode_protocols()
            .into_iter()
            .map(|protocol| protocol.service_key().to_owned())
            .collect();
        assert_eq!(keys, ["namenode.invalid:8020"]);
    }

    #[tokio::test]
    async fn delegation_token_operations_reject_non_hdfs_tokens() {
        let client = ClientBuilder::new()
            .with_url("hdfs://127.0.0.1:8020")
            .build()
            .unwrap();
        let token = super::Token::new(vec![], vec![], "KMS_DT", "127.0.0.1:8020");
        assert!(matches!(
            client.renew_delegation_token(&token).await,
            Err(super::HdfsError::InvalidArgument(message)) if message.contains("KMS_DT")
        ));
        assert!(matches!(
            client.cancel_delegation_token(&token).await,
            Err(super::HdfsError::InvalidArgument(message)) if message.contains("KMS_DT")
        ));
    }

    #[test]
    fn test_mount_table_resolve() {
        let link1 = MountLink::new(
            "/mount1",
            "/path1/nested",
            create_protocol("hdfs://127.0.0.1:9000"),
        );
        let link2 = MountLink::new(
            "/mount2",
            "/path2",
            create_protocol("hdfs://127.0.0.1:9001"),
        );
        let link3 = MountLink::new(
            "/mount3/nested",
            "/path3",
            create_protocol("hdfs://127.0.0.1:9002"),
        );
        let fallback = MountLink::new("/", "/path4", create_protocol("hdfs://127.0.0.1:9003"));

        let mount_table = MountTable {
            mounts: vec![link1, link2, link3],
            fallback,
            home_dir: "/user/test".to_string(),
        };

        // Exact mount path resolves to the exact HDFS path
        let (link, resolved) = mount_table.resolve("/mount1");
        assert_eq!(link.viewfs_path, "/mount1");
        assert_eq!(resolved, "/path1/nested");

        // Trailing slash is treated the same
        let (link, resolved) = mount_table.resolve("/mount1/");
        assert_eq!(link.viewfs_path, "/mount1");
        assert_eq!(resolved, "/path1/nested/");

        // Doesn't do partial matches on a directory name
        let (link, resolved) = mount_table.resolve("/mount12");
        assert_eq!(link.viewfs_path, "");
        assert_eq!(resolved, "/path4/mount12");

        let (link, resolved) = mount_table.resolve("/mount3/file");
        assert_eq!(link.viewfs_path, "");
        assert_eq!(resolved, "/path4/mount3/file");

        let (link, resolved) = mount_table.resolve("/mount3/nested/file");
        assert_eq!(link.viewfs_path, "/mount3/nested");
        assert_eq!(resolved, "/path3/file");

        let (link, resolved) = mount_table.resolve("file");
        assert_eq!(link.viewfs_path, "");
        assert_eq!(resolved, "/path4/user/test/file");

        let (link, resolved) = mount_table.resolve("dir/subdir");
        assert_eq!(link.viewfs_path, "");
        assert_eq!(resolved, "/path4/user/test/dir/subdir");

        let mount_table = MountTable {
            mounts: vec![
                MountLink::new(
                    "/mount1",
                    "/path1/nested",
                    create_protocol("hdfs://127.0.0.1:9000"),
                ),
                MountLink::new(
                    "/mount2",
                    "/path2",
                    create_protocol("hdfs://127.0.0.1:9001"),
                ),
            ],
            fallback: MountLink::new("/", "/path4", create_protocol("hdfs://127.0.0.1:9003")),
            home_dir: "/mount1/user".to_string(),
        };

        let (link, resolved) = mount_table.resolve("file");
        assert_eq!(link.viewfs_path, "/mount1");
        assert_eq!(resolved, "/path1/nested/user/file");

        let (link, resolved) = mount_table.resolve("dir/subdir");
        assert_eq!(link.viewfs_path, "/mount1");
        assert_eq!(resolved, "/path1/nested/user/dir/subdir");
    }

    #[test]
    fn test_io_runtime() {
        assert!(
            ClientBuilder::new()
                .with_url("hdfs://127.0.0.1:9000")
                .with_io_runtime(Runtime::new().unwrap())
                .build()
                .is_ok()
        );

        let rt = Runtime::new().unwrap();
        assert!(
            ClientBuilder::new()
                .with_url("hdfs://127.0.0.1:9000")
                .with_io_runtime(rt.handle().clone())
                .build()
                .is_ok()
        );
    }

    fn current_thread_runtime() -> Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn test_reject_owned_current_thread_runtime() {
        let error = ClientBuilder::new()
            .with_url("hdfs://127.0.0.1:9000")
            .with_io_runtime(current_thread_runtime())
            .build()
            .unwrap_err();
        assert!(matches!(
            error,
            super::HdfsError::InvalidArgument(message) if message.contains("current-thread")
        ));
    }

    #[test]
    fn test_reject_owned_current_thread_runtime_async() {
        let runtime = current_thread_runtime();
        let task = runtime.spawn(std::future::pending::<()>());
        let builder = ClientBuilder::new()
            .with_url("hdfs://127.0.0.1:9000")
            .with_io_runtime(runtime);
        let error = RT.block_on(builder.build_async()).unwrap_err();
        assert!(matches!(
            error,
            super::HdfsError::InvalidArgument(message) if message.contains("current-thread")
        ));
        assert!(task.is_finished());
    }

    #[test]
    fn test_borrowed_current_thread_runtime() {
        let runtime = current_thread_runtime();
        let builder = ClientBuilder::new()
            .with_url("hdfs://127.0.0.1:9000")
            .with_io_runtime(runtime.handle().clone());
        let client = RT.block_on(builder.build_async()).unwrap();
        assert_eq!(client.rt_holder.get_handle().id(), runtime.handle().id());
        drop(client);
        assert_eq!(runtime.block_on(runtime.spawn(async { 42 })).unwrap(), 42);
    }

    #[test]
    fn test_with_user_sets_relative_path_home_dir() {
        let client = ClientBuilder::new()
            .with_url("hdfs://127.0.0.1:9000")
            .with_user("alice")
            .build()
            .unwrap();

        let (_, resolved) = client.mount_table.resolve("file");
        assert_eq!(resolved, "/user/alice/file");
    }

    #[test]
    fn test_kerberos_credentials_set_principal_home_dir() {
        let client = ClientBuilder::new()
            .with_url("hdfs://127.0.0.1:9000")
            .with_config([("hadoop.security.authentication", "kerberos")])
            .with_kerberos_principal("alice@EXAMPLE.COM")
            .with_kerberos_cache("FILE:/run/krb5/alice.ccache")
            .build()
            .unwrap();

        let (_, resolved) = client.mount_table.resolve("file");
        assert_eq!(resolved, "/user/alice/file");
    }

    #[test]
    fn test_explicit_kerberos_credentials_require_principal() {
        let error = ClientBuilder::new()
            .with_url("hdfs://127.0.0.1:9000")
            .with_kerberos_keytab("client.keytab")
            .build()
            .unwrap_err();

        assert!(error.to_string().contains("principal is required"));
    }

    #[test]
    fn test_set_conf_dir() {
        assert!(
            ClientBuilder::new()
                .with_url("hdfs://127.0.0.1:9000")
                .with_config_dir("target/test")
                .build()
                .is_ok()
        )
    }

    const MISSING_CONF_DIR: &str = "/tmp/hdfs-native-missing-conf";

    /// Block locations for a 12 byte file with one block on `datanode`.
    fn one_block_file(datanode: hdfs::DatanodeIdProto) -> hdfs::LocatedBlocksProto {
        hdfs::LocatedBlocksProto {
            file_length: 12,
            blocks: vec![hdfs::LocatedBlockProto {
                b: hdfs::ExtendedBlockProto {
                    num_bytes: Some(12),
                    ..Default::default()
                },
                locs: vec![hdfs::DatanodeInfoProto {
                    id: datanode,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    async fn read_all(client: &Client, path: &str) -> Vec<u8> {
        let reader = client.read(path).await.unwrap();
        reader
            .read_range(0, reader.file_length())
            .await
            .unwrap()
            .to_vec()
    }

    #[tokio::test]
    async fn lease_renewal_stops_after_last_writer_drops() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("hdfs://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            serve_rpc(socket, Default::default(), Default::default()).await;
        });
        let client = ClientBuilder::new()
            .with_url(&url)
            .with_config_dir(MISSING_CONF_DIR)
            .build()
            .unwrap();
        let protocol = Arc::downgrade(&client.mount_table.fallback.protocol);
        let mut writer = client
            .create("/file", super::WriteOptions::default())
            .await
            .unwrap();
        drop(client);

        // The writer still needs the protocol, even after the client is gone.
        writer.close().await.unwrap();
        drop(writer);
        assert!(protocol.upgrade().is_none());
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("lease renewal kept the NameNode connection open")
            .unwrap();
    }

    #[tokio::test]
    async fn clients_do_not_share_datanode_connections() {
        let (datanode, connections) = counting_datanode(block_packets(), Duration::ZERO).await;
        let (url, _) = fake_namenode(one_block_file(datanode)).await;
        let client = |user: &str| {
            ClientBuilder::new()
                .with_url(&url)
                .with_config_dir(MISSING_CONF_DIR)
                .with_user(user)
                .build()
                .unwrap()
        };
        let alice = client("alice");
        let bob = client("bob");

        assert_eq!(read_all(&alice, "/file").await, b"abcdefghijkl");
        read_all(&alice, "/file").await;
        assert_eq!(connections.accepted(), 1);

        // Bob does not get Alice's idle connection, and a clone of Bob reuses his.
        read_all(&bob, "/file").await;
        read_all(&bob.clone(), "/file").await;
        assert_eq!(connections.accepted(), 2);

        // Dropping the client must close idle DataNode connections even after starting lease renewal.
        alice.mount_table.fallback.protocol.add_file_lease(1, None);
        drop(alice);
        tokio::time::timeout(Duration::from_secs(5), async {
            while connections.open() > 1 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("dropped client kept its DataNode connection open");
    }

    #[tokio::test]
    async fn viewfs_mount_links_share_datanode_connections() {
        let (datanode, connections) = counting_datanode(block_packets(), Duration::ZERO).await;
        let (url, _) = fake_namenode(one_block_file(datanode)).await;
        let client = ClientBuilder::new()
            .with_url("viewfs://cluster")
            .with_config_dir(MISSING_CONF_DIR)
            .with_config([
                (
                    "fs.viewfs.mounttable.cluster.link./a".to_string(),
                    format!("{url}/a"),
                ),
                (
                    "fs.viewfs.mounttable.cluster.linkFallback".to_string(),
                    format!("{url}/"),
                ),
            ])
            .build()
            .unwrap();

        read_all(&client, "/a/file").await;
        read_all(&client, "/b/file").await;

        assert_eq!(connections.accepted(), 1);
    }
}
