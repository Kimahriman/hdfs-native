use std::collections::HashMap;
use std::net::ToSocketAddrs;
use std::ops::Deref;
use std::time::Duration;

use dns_lookup::lookup_addr;
use hadoop_native::config::Configuration as HadoopConfiguration;
use log::debug;
use rand::rng;
use rand::seq::SliceRandom;
use regex::Regex;

use crate::{HdfsError, Result};

pub(crate) const DEFAULT_FS: &str = "fs.defaultFS";

const HA_NAMENODES_PREFIX: &str = "dfs.ha.namenodes";
const HA_NAMENODE_RPC_ADDRESS_PREFIX: &str = "dfs.namenode.rpc-address";
const DFS_CLIENT_FAILOVER_RESOLVE_NEEDED: &str = "dfs.client.failover.resolve-needed";
const DFS_CLIENT_FAILOVER_RESOLVER_USE_FQDN: &str = "dfs.client.failover.resolver.useFQDN";
const DFS_CLIENT_FAILOVER_RANDOM_ORDER: &str = "dfs.client.failover.random.order";
const DFS_CLIENT_FAILOVER_MAX_ATTEMPTS: &str = "dfs.client.failover.max.attempts";
const DFS_CLIENT_FAILOVER_SLEEP_BASE_MILLIS: &str = "dfs.client.failover.sleep.base.millis";
const DFS_CLIENT_FAILOVER_SLEEP_MAX_MILLIS: &str = "dfs.client.failover.sleep.max.millis";
const DFS_CLIENT_FAILOVER_PROXY_PROVIDER: &str = "dfs.client.failover.proxy.provider";
const DFS_DATA_TRANSFER_PROTECTION: &str = "dfs.data.transfer.protection";
const DFS_CLIENT_USE_DATANODE_HOSTNAME: &str = "dfs.client.use.datanode.hostname";
const DFS_CLIENT_SOCKET_TIMEOUT: &str = "dfs.client.socket-timeout";
const DEFAULT_SOCKET_TIMEOUT_MILLIS: u64 = 60_000;
const VIEWFS_MOUNTTABLE_PREFIX: &str = "fs.viewfs.mounttable";
const FS_PERMISSIONS_UMASK_MODE: &str = "fs.permissions.umask-mode";
const DFS_UMASKMODE: &str = "dfs.umaskmode";
const DEFAULT_UMASK: u32 = 0o022;
const DFS_BLOCK_SIZE: &str = "dfs.blocksize";
const DFS_BLOCK_SIZE_DEPRECATED: &str = "dfs.block.size";
const DFS_REPLICATION: &str = "dfs.replication";
const SIZE_SUFFIXES: &str = "kmgtpe";

#[cfg(feature = "kms")]
pub(crate) const HADOOP_SECURITY_KEY_PROVIDER_PATH: &str = "hadoop.security.key.provider.path";

const DFS_CLIENT_WRITE_REPLACE_DATANODE_ON_FAILURE_ENABLE_KEY: &str =
    "dfs.client.block.write.replace-datanode-on-failure.enable";
const DFS_CLIENT_WRITE_REPLACE_DATANODE_ON_FAILURE_POLICY_KEY: &str =
    "dfs.client.block.write.replace-datanode-on-failure.policy";
const DFS_CLIENT_WRITE_REPLACE_DATANODE_ON_FAILURE_BEST_EFFORT_KEY: &str =
    "dfs.client.block.write.replace-datanode-on-failure.best-effort";

#[derive(Debug, Clone)]
pub(crate) struct Configuration(HadoopConfiguration);

impl Configuration {
    pub(crate) fn new(
        conf_dir: Option<String>,
        conf_map: Option<HashMap<String, String>>,
    ) -> Result<Self> {
        Ok(Self(HadoopConfiguration::new(conf_dir, conf_map)?))
    }

    pub(crate) async fn new_async(
        conf_dir: Option<String>,
        conf_map: Option<HashMap<String, String>>,
    ) -> Result<Self> {
        Ok(Self(
            HadoopConfiguration::new_async(conf_dir, conf_map).await?,
        ))
    }

    pub(crate) fn namespace_guard(&self) -> Result<Option<(&str, &str)>> {
        let (anchor, pool) = match (
            self.get("hdfs-native.namespace.anchor"),
            self.get("hdfs-native.namespace.block-pool-id"),
        ) {
            (None, None) => return Ok(None),
            (Some(anchor), Some(pool)) => (anchor, pool),
            _ => {
                return Err(HdfsError::NamespaceIdentity(
                    "incomplete guard configuration",
                ));
            }
        };
        if self.get("hadoop.security.authentication") != Some("kerberos") {
            return Err(HdfsError::NamespaceIdentity("Kerberos is required"));
        }
        let valid_path = anchor.strip_prefix('/').is_some_and(|path| {
            path.split('/').all(|part| {
                !matches!(part, "" | "." | ".." | ".reserved" | ".snapshot")
                    && part
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
            })
        });
        if !valid_path
            || !pool.starts_with("BP-")
            || !(4..=256).contains(&pool.len())
            || !pool
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
        {
            return Err(HdfsError::NamespaceIdentity("invalid guard configuration"));
        }
        Ok(Some((anchor, pool)))
    }

    pub(crate) fn data_transfer_protection_enabled(&self) -> bool {
        self.get(DFS_DATA_TRANSFER_PROTECTION).is_some()
    }

    pub(crate) fn use_datanode_hostname(&self) -> bool {
        self.get_boolean(DFS_CLIENT_USE_DATANODE_HOSTNAME, false)
    }

    fn get_u64(&self, key: &str, default: u64) -> u64 {
        self.get(key)
            .and_then(|value| value.parse().ok())
            .unwrap_or(default)
    }

    pub(crate) fn socket_timeout(&self) -> Option<Duration> {
        match self.get_u64(DFS_CLIENT_SOCKET_TIMEOUT, DEFAULT_SOCKET_TIMEOUT_MILLIS) {
            0 => None,
            millis => Some(Duration::from_millis(millis)),
        }
    }

    /// The umask that `mkdirs` and `create` apply, read like Hadoop's `FsPermission.getUMask`.
    pub(crate) fn umask(&self) -> Result<u32> {
        let Some(value) = self
            .get(FS_PERMISSIONS_UMASK_MODE)
            .or_else(|| self.get(DFS_UMASKMODE))
        else {
            return Ok(DEFAULT_UMASK);
        };
        parse_umask(value).ok_or_else(|| {
            HdfsError::InvalidArgument(format!(
                "Unable to parse configuration {FS_PERMISSIONS_UMASK_MODE} with value {value} as octal or symbolic umask"
            ))
        })
    }

    /// The block size for new files, read like Hadoop's `DfsClientConf`. `None` when the
    /// config does not set it.
    pub(crate) fn block_size(&self) -> Result<Option<u64>> {
        [DFS_BLOCK_SIZE, DFS_BLOCK_SIZE_DEPRECATED]
            .into_iter()
            .find_map(|key| Some((key, self.get(key)?)))
            .map(|(key, value)| {
                parse_bytes(value).ok_or_else(|| {
                    HdfsError::InvalidArgument(format!(
                        "Unable to parse configuration {key} with value {value} as a size in bytes"
                    ))
                })
            })
            .transpose()
    }

    /// The replication for new files. `None` when the config does not set it.
    pub(crate) fn replication(&self) -> Result<Option<u32>> {
        self.get(DFS_REPLICATION)
            .map(|value| {
                value.trim_ascii().parse().map_err(|_| {
                    HdfsError::InvalidArgument(format!(
                        "Unable to parse configuration {DFS_REPLICATION} with value {value} as an integer"
                    ))
                })
            })
            .transpose()
    }

    pub(crate) fn failover_max_attempts(&self) -> u32 {
        self.get_u64(DFS_CLIENT_FAILOVER_MAX_ATTEMPTS, 15) as u32
    }

    pub(crate) fn failover_sleep_base_millis(&self) -> u64 {
        self.get_u64(DFS_CLIENT_FAILOVER_SLEEP_BASE_MILLIS, 500)
    }

    pub(crate) fn failover_sleep_max_millis(&self) -> u64 {
        self.get_u64(DFS_CLIENT_FAILOVER_SLEEP_MAX_MILLIS, 15000)
    }

    pub(crate) fn get_urls_for_nameservice(&self, nameservice: &str) -> Result<Vec<String>> {
        let urls: Vec<String> = self
            .get(&format!("{HA_NAMENODES_PREFIX}.{nameservice}"))
            .into_iter()
            .flat_map(|namenodes| {
                namenodes.split(',').filter_map(|namenode_id| {
                    self.get(&format!(
                        "{HA_NAMENODE_RPC_ADDRESS_PREFIX}.{nameservice}.{namenode_id}"
                    ))
                    .map(str::to_owned)
                })
            })
            .collect();

        let mut urls = if self.get_boolean(
            &format!("{DFS_CLIENT_FAILOVER_RESOLVE_NEEDED}.{nameservice}"),
            false,
        ) {
            let use_fqdn = self.get_boolean(
                &format!("{DFS_CLIENT_FAILOVER_RESOLVER_USE_FQDN}.{nameservice}"),
                true,
            );
            let mut resolved = Vec::new();
            for url in urls {
                for socket_addr in url.to_socket_addrs()? {
                    if socket_addr.is_ipv4() {
                        if use_fqdn {
                            resolved.push(format!(
                                "{}:{}",
                                lookup_addr(&socket_addr.ip())?,
                                socket_addr.port()
                            ));
                        } else {
                            resolved.push(socket_addr.to_string());
                        }
                    }
                }
            }
            debug!("Namenodes for {nameservice} resolved to {resolved:?}");
            resolved
        } else {
            debug!("Namenodes for {nameservice} without resolving {urls:?}");
            urls
        };

        if self.get_boolean(
            &format!("{DFS_CLIENT_FAILOVER_RANDOM_ORDER}.{nameservice}"),
            false,
        ) {
            urls.shuffle(&mut rng());
        }
        Ok(urls)
    }

    pub(crate) fn get_proxy_for_nameservice(&self, nameservice: &str) -> Option<&str> {
        self.get(&format!(
            "{DFS_CLIENT_FAILOVER_PROXY_PROVIDER}.{nameservice}"
        ))
    }

    pub(crate) fn get_mount_table(&self, cluster: &str) -> Vec<(Option<String>, String)> {
        self.iter()
            .filter_map(|(key, value)| {
                key.strip_prefix(&format!("{VIEWFS_MOUNTTABLE_PREFIX}.{cluster}.link."))
                    .map(|path| (Some(path.to_owned()), value.to_owned()))
                    .or_else(|| {
                        (key == format!("{VIEWFS_MOUNTTABLE_PREFIX}.{cluster}.linkFallback"))
                            .then(|| (None, value.to_owned()))
                    })
            })
            .collect()
    }

    pub fn get_replace_datanode_on_failure_policy(
        &self,
    ) -> crate::datanode::replacement::ReplaceDatanodeOnFailure {
        use crate::datanode::replacement::{Policy, ReplaceDatanodeOnFailure};

        if !self.get_boolean(
            DFS_CLIENT_WRITE_REPLACE_DATANODE_ON_FAILURE_ENABLE_KEY,
            true,
        ) {
            return ReplaceDatanodeOnFailure::new(Policy::Disable, false);
        }
        let best_effort = self.get_boolean(
            DFS_CLIENT_WRITE_REPLACE_DATANODE_ON_FAILURE_BEST_EFFORT_KEY,
            false,
        );
        let policy = match self
            .get(DFS_CLIENT_WRITE_REPLACE_DATANODE_ON_FAILURE_POLICY_KEY)
            .unwrap_or("DEFAULT")
            .to_uppercase()
            .as_str()
        {
            "NEVER" => Policy::Never,
            "ALWAYS" => Policy::Always,
            _ => Policy::Default,
        };
        ReplaceDatanodeOnFailure::new(policy, best_effort)
    }
}

/// Parses a umask like Hadoop's `UmaskParser`: three octal digits such as `022`, or a
/// symbolic mode that lists the bits to keep, such as `u=rwx,g=rx,o=` for `027`.
fn parse_umask(value: &str) -> Option<u32> {
    // Hadoop matches only ASCII whitespace.
    let clause = Regex::new(r"(?-u)^\s*([ugoa]*)([+=-]+)([rwx]*)([,\s]*)\s*").unwrap();
    if !clause.is_match(value) {
        let octal = Regex::new(r"(?-u)^\s*\+?0*([0-7]{3})\s*$").unwrap();
        return u32::from_str_radix(&octal.captures(value)?[1], 8).ok();
    }

    // Hadoop keeps no bits for a class that no clause names.
    let mut keep = [0u32; 3];
    let mut rest = value;
    loop {
        let clause = clause.captures(rest)?;
        let who = &clause[1];
        let bits = if clause[2].ends_with('-') {
            0
        } else {
            clause[3].chars().fold(0, |bits, c| {
                bits | match c {
                    'r' => 4,
                    'w' => 2,
                    _ => 1,
                }
            })
        };
        let all = !who.contains(['u', 'g', 'o']);
        for (class, keep) in ['u', 'g', 'o'].into_iter().zip(&mut keep) {
            if all || who.contains(class) {
                *keep = bits;
            }
        }
        rest = &rest[clause[0].len()..];
        if rest.is_empty() {
            break;
        }
        if !clause[4].contains(',') {
            return None;
        }
    }
    Some(!(keep[0] << 6 | keep[1] << 3 | keep[2]) & 0o777)
}

/// Parses a size like Hadoop's `TraditionalBinaryPrefix.string2long`: an integer with an
/// optional suffix `k`, `m`, `g`, `t`, `p` or `e` in either case, such as `128m`.
fn parse_bytes(value: &str) -> Option<u64> {
    let value = value.trim_ascii();
    let suffix = value.chars().last()?;
    let (number, power) = if suffix.is_ascii_digit() {
        (value, 0)
    } else {
        let power = SIZE_SUFFIXES.find(suffix.to_ascii_lowercase())? + 1;
        (&value[..value.len() - suffix.len_utf8()], power)
    };
    let bytes = number.parse::<i64>().ok()?.checked_mul(1 << (10 * power))?;
    u64::try_from(bytes).ok()
}

impl Deref for Configuration {
    type Target = HadoopConfiguration;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::{
        Configuration, DFS_BLOCK_SIZE, DFS_BLOCK_SIZE_DEPRECATED,
        DFS_CLIENT_WRITE_REPLACE_DATANODE_ON_FAILURE_BEST_EFFORT_KEY, DFS_REPLICATION,
        DFS_UMASKMODE, FS_PERMISSIONS_UMASK_MODE, VIEWFS_MOUNTTABLE_PREFIX,
    };

    #[test]
    fn namespace_guard_requires_complete_valid_kerberos_configuration() {
        let conf_dir = tempfile::tempdir().unwrap();
        let config = |entries: &[(&str, &str)]| {
            Configuration::new(
                Some(conf_dir.path().to_str().unwrap().to_owned()),
                Some(
                    entries
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect(),
                ),
            )
            .unwrap()
        };
        let anchor = "hdfs-native.namespace.anchor";
        let pool = "hdfs-native.namespace.block-pool-id";
        let auth = "hadoop.security.authentication";
        assert_eq!(config(&[]).namespace_guard().unwrap(), None);
        assert!(config(&[(anchor, "/anchor")]).namespace_guard().is_err());
        assert!(
            config(&[(anchor, "/anchor"), (pool, "BP-test")])
                .namespace_guard()
                .is_err()
        );
        for path in ["/", "relative", "/a/../b", "/.reserved/a", "/a/.snapshot/b"] {
            assert!(
                config(&[(anchor, path), (pool, "BP-test"), (auth, "kerberos")])
                    .namespace_guard()
                    .is_err()
            );
        }
        assert!(
            config(&[(anchor, "/anchor"), (pool, "invalid"), (auth, "kerberos")])
                .namespace_guard()
                .is_err()
        );
        assert_eq!(
            config(&[(anchor, "/anchor"), (pool, "BP-test"), (auth, "kerberos")])
                .namespace_guard()
                .unwrap(),
            Some(("/anchor", "BP-test"))
        );
    }

    #[test]
    fn reads_hdfs_mount_and_write_policy_settings() {
        let config = Configuration::new(
            None,
            Some(HashMap::from([
                (
                    format!("{VIEWFS_MOUNTTABLE_PREFIX}.cluster.link./data"),
                    "hdfs://nameservice/data".to_owned(),
                ),
                (
                    DFS_CLIENT_WRITE_REPLACE_DATANODE_ON_FAILURE_BEST_EFFORT_KEY.to_owned(),
                    "true".to_owned(),
                ),
            ])),
        )
        .unwrap();

        assert_eq!(
            config.get_mount_table("cluster"),
            vec![(
                Some("/data".to_owned()),
                "hdfs://nameservice/data".to_owned()
            )]
        );
        assert!(
            config
                .get_replace_datanode_on_failure_policy()
                .is_best_effort()
        );
    }

    #[test]
    fn reads_umask_like_hadoop() {
        let empty_conf_dir = tempfile::tempdir().unwrap();
        let umask = |key: &str, value: &str| {
            Configuration::new(
                Some(empty_conf_dir.path().to_str().unwrap().to_owned()),
                Some(HashMap::from([(key.to_owned(), value.to_owned())])),
            )
            .unwrap()
            .umask()
            .ok()
        };

        // Expected values come from Hadoop 3.4.2 `FsPermission.getUMask`.
        for (value, expected) in [
            ("022", Some(0o022)),
            (" 0027 ", Some(0o027)),
            ("000", Some(0o000)),
            ("u=rwx,g=rx,o=", Some(0o027)),
            ("u=rwx,g=rwx,o=", Some(0o007)),
            ("a=rx", Some(0o222)),
            ("u=rwx", Some(0o077)),
            ("go-rwx", Some(0o777)),
            ("u+rwx,g+rx", Some(0o027)),
            ("ua=rwx", Some(0o077)),
            ("u=rwx,u-w", Some(0o777)),
            ("u=rwx,", Some(0o077)),
            ("22", None),
            ("1022", None),
            ("+022", None),
            ("u=rwx o=", None),
            ("abc", None),
            ("", None),
            ("\u{a0}022", None),
        ] {
            assert_eq!(
                umask(FS_PERMISSIONS_UMASK_MODE, value),
                expected,
                "{value:?}"
            );
        }
        assert_eq!(umask(DFS_UMASKMODE, "077"), Some(0o077));
        assert_eq!(umask("unrelated", "077"), Some(0o022));
    }

    #[test]
    fn reads_block_size_and_replication_like_hadoop() {
        let empty_conf_dir = tempfile::tempdir().unwrap();
        let config = |key: &str, value: &str| {
            Configuration::new(
                Some(empty_conf_dir.path().to_str().unwrap().to_owned()),
                Some(HashMap::from([(key.to_owned(), value.to_owned())])),
            )
            .unwrap()
        };

        // Expected values come from Hadoop 3.4.2 `DfsClientConf`. `None` marks a value that it rejects.
        for (value, expected) in [
            ("134217728", Some(134217728)),
            (" 32m ", Some(32 << 20)),
            ("32M", Some(32 << 20)),
            ("1k", Some(1 << 10)),
            ("2g", Some(2 << 30)),
            ("1e", Some(1 << 60)),
            ("+1024", Some(1024)),
            ("8e", None),
            ("9223372036854775808", None),
            ("1.5m", None),
            ("128 m", None),
            ("10x", None),
            ("m", None),
            ("", None),
            ("1\u{a0}", None),
        ] {
            assert_eq!(
                config(DFS_BLOCK_SIZE, value).block_size().ok(),
                expected.map(Some),
                "{value:?}"
            );
        }
        assert_eq!(
            config(DFS_BLOCK_SIZE_DEPRECATED, "64m").block_size().ok(),
            Some(Some(64 << 20))
        );

        for (value, expected) in [(" 2 ", Some(2)), ("+2", Some(2)), ("abc", None), ("", None)] {
            assert_eq!(
                config(DFS_REPLICATION, value).replication().ok(),
                expected.map(Some),
                "{value:?}"
            );
        }

        let unset = config("unrelated", "1");
        assert_eq!(unset.block_size().ok(), Some(None));
        assert_eq!(unset.replication().ok(), Some(None));
    }
}
