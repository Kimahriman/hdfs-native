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
        Configuration, DFS_CLIENT_WRITE_REPLACE_DATANODE_ON_FAILURE_BEST_EFFORT_KEY, DFS_UMASKMODE,
        FS_PERMISSIONS_UMASK_MODE, VIEWFS_MOUNTTABLE_PREFIX,
    };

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
}
