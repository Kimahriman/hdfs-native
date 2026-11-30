use std::collections::HashMap;
use std::net::Ipv6Addr;
use std::ops::Deref;
use std::time::Duration;

use hadoop_native::config::Configuration as HadoopConfiguration;

use crate::{Result, YarnError};

pub const RM_ADDRESS: &str = "yarn.resourcemanager.address";
pub const RM_HOSTNAME: &str = "yarn.resourcemanager.hostname";
pub const RM_HA_ENABLED: &str = "yarn.resourcemanager.ha.enabled";
pub const RM_HA_IDS: &str = "yarn.resourcemanager.ha.rm-ids";
const RM_PRINCIPAL: &str = "yarn.resourcemanager.principal";
const RM_CONNECT_MAX_WAIT_MS: &str = "yarn.resourcemanager.connect.max-wait.ms";
const RM_CONNECT_RETRY_INTERVAL_MS: &str = "yarn.resourcemanager.connect.retry-interval.ms";
pub const CLIENT_FAILOVER_MAX_ATTEMPTS: &str = "yarn.client.failover-max-attempts";
pub const CLIENT_FAILOVER_SLEEP_BASE_MS: &str = "yarn.client.failover-sleep-base-ms";
pub const CLIENT_FAILOVER_SLEEP_MAX_MS: &str = "yarn.client.failover-sleep-max-ms";

const POLL_INTERVAL_MS: &str = "yarn.client.application-client-protocol.poll-interval-ms";
const LEGACY_POLL_INTERVAL_MS: &str = "yarn.client.app-submission.poll-interval";
const DEFAULT_POLL_INTERVAL_MS: u64 = 200;
const POLL_TIMEOUT_MS: &str = "yarn.client.application-client-protocol.poll-timeout-ms";

const DEFAULT_RM_ADDRESS: &str = "0.0.0.0:8032";
const DEFAULT_RM_PORT: u16 = 8032;
const DEFAULT_RM_CONNECT_MAX_WAIT_MS: u64 = 15 * 60 * 1_000;
const DEFAULT_RM_CONNECT_RETRY_INTERVAL_MS: u64 = 30 * 1_000;

/// Hadoop configuration with YARN ResourceManager and failover accessors.
#[derive(Debug, Clone)]
pub struct Configuration(HadoopConfiguration);

impl Configuration {
    /// Load Hadoop XML configuration and apply explicit overrides.
    pub fn new(
        conf_dir: Option<String>,
        conf_map: Option<HashMap<String, String>>,
    ) -> Result<Self> {
        Ok(Self(HadoopConfiguration::new(conf_dir, conf_map)?))
    }

    /// Asynchronously load Hadoop XML configuration and apply explicit overrides.
    pub async fn new_async(
        conf_dir: Option<String>,
        conf_map: Option<HashMap<String, String>>,
    ) -> Result<Self> {
        Ok(Self(
            HadoopConfiguration::new_async(conf_dir, conf_map).await?,
        ))
    }

    /// Return configured ResourceManager RPC addresses in failover order.
    pub fn resource_manager_addresses(&self) -> Result<Vec<String>> {
        if !self.get_boolean(RM_HA_ENABLED, false) {
            let address = self
                .get(RM_ADDRESS)
                .or_else(|| self.get(RM_HOSTNAME))
                .unwrap_or(DEFAULT_RM_ADDRESS);
            return Ok(vec![normalize_address(address, DEFAULT_RM_PORT)?]);
        }

        let rm_ids = self
            .get(RM_HA_IDS)
            .into_iter()
            .flat_map(|value| value.split(','))
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .collect::<Vec<_>>();

        if rm_ids.is_empty() {
            return Err(YarnError::InvalidArgument(format!(
                "{RM_HA_ENABLED} is true but {RM_HA_IDS} is empty"
            )));
        }

        rm_ids
            .into_iter()
            .map(|rm_id| {
                let address_key = format!("{RM_ADDRESS}.{rm_id}");
                if let Some(address) = self.get(&address_key) {
                    return normalize_address(address, DEFAULT_RM_PORT);
                }

                let hostname_key = format!("{RM_HOSTNAME}.{rm_id}");
                let hostname = self.get(&hostname_key).ok_or_else(|| {
                    YarnError::InvalidArgument(format!(
                        "missing {address_key} and {hostname_key} for YARN HA"
                    ))
                })?;
                hostname_with_port(hostname, DEFAULT_RM_PORT)
            })
            .collect()
    }

    /// The Kerberos principal a ResourceManager at `address` must prove it holds, with `_HOST`
    /// replaced by the address's host.
    pub(crate) fn server_principal_for(&self, address: &str) -> Option<String> {
        let pattern = self
            .get(RM_PRINCIPAL)
            .map(str::trim)
            .filter(|pattern| !pattern.is_empty())?;
        let host = address.rsplit_once(':').map_or(address, |(host, _)| host);
        Some(hadoop_native::security::server_principal(pattern, host))
    }

    pub(crate) fn failover_max_attempts(&self) -> Result<u32> {
        if let Some(value) = self
            .get(CLIENT_FAILOVER_MAX_ATTEMPTS)
            .and_then(|value| value.trim().parse::<i64>().ok())
        {
            // -1 means not set, so the attempts follow from the connect max-wait, as in Hadoop
            if value == -1 {
                // fall through
            } else if value < -1 {
                return Err(YarnError::InvalidArgument(format!(
                    "{CLIENT_FAILOVER_MAX_ATTEMPTS} must be -1 or a non-negative number"
                )));
            } else {
                return Ok((value as u64).min(u64::from(u32::MAX)) as u32);
            }
        }

        let max_wait = self
            .get(RM_CONNECT_MAX_WAIT_MS)
            .and_then(|value| value.trim().parse::<i64>().ok())
            .unwrap_or(DEFAULT_RM_CONNECT_MAX_WAIT_MS as i64);
        // As in Hadoop's RMProxy, -1 means wait forever and other negative values are invalid
        if max_wait == -1 {
            return Ok(u32::MAX);
        }
        if max_wait < 0 {
            return Err(YarnError::InvalidArgument(format!(
                "{RM_CONNECT_MAX_WAIT_MS} must be -1 or a non-negative number of milliseconds"
            )));
        }

        let retry_interval = if self.get_boolean(RM_HA_ENABLED, false) {
            self.failover_sleep_base_ms()
        } else {
            self.rm_connect_retry_interval_ms()
        }
        .max(1);
        Ok((max_wait as u64 / retry_interval).min(u64::from(u32::MAX)) as u32)
    }

    pub(crate) fn failover_sleep_base_ms(&self) -> u64 {
        self.get_u64_option(CLIENT_FAILOVER_SLEEP_BASE_MS)
            .unwrap_or_else(|| self.rm_connect_retry_interval_ms())
    }

    pub(crate) fn failover_sleep_max_ms(&self) -> u64 {
        // An explicit cap is the cap. Only the default is raised to the base delay for HA.
        match self.get_u64_option(CLIENT_FAILOVER_SLEEP_MAX_MS) {
            Some(max) => max,
            None if self.get_boolean(RM_HA_ENABLED, false) => self
                .rm_connect_retry_interval_ms()
                .max(self.failover_sleep_base_ms()),
            None => self.rm_connect_retry_interval_ms(),
        }
    }

    /// How often to poll the ResourceManager while waiting for an application to be submitted
    /// or killed.
    pub(crate) fn poll_interval(&self) -> Duration {
        let legacy = self.get_u64(LEGACY_POLL_INTERVAL_MS, DEFAULT_POLL_INTERVAL_MS);
        // Zero would poll in a tight loop, so, as in Hadoop, it means the default
        match self.get_u64(POLL_INTERVAL_MS, legacy) {
            0 => Duration::from_millis(DEFAULT_POLL_INTERVAL_MS),
            millis => Duration::from_millis(millis),
        }
    }

    /// How long to wait for an application to be submitted or killed. Negative or unset means
    /// waiting forever, as in Hadoop.
    pub(crate) fn poll_timeout(&self) -> Option<Duration> {
        self.get(POLL_TIMEOUT_MS)
            .and_then(|value| value.trim().parse::<i64>().ok())
            .filter(|millis| *millis >= 0)
            .map(|millis| Duration::from_millis(millis as u64))
    }

    fn get_u64(&self, key: &str, default: u64) -> u64 {
        self.get_u64_option(key).unwrap_or(default)
    }

    fn rm_connect_retry_interval_ms(&self) -> u64 {
        self.get_u64(
            RM_CONNECT_RETRY_INTERVAL_MS,
            DEFAULT_RM_CONNECT_RETRY_INTERVAL_MS,
        )
    }

    fn get_u64_option(&self, key: &str) -> Option<u64> {
        self.get(key).and_then(|value| value.trim().parse().ok())
    }
}

impl Deref for Configuration {
    type Target = HadoopConfiguration;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

fn normalize_address(address: &str, default_port: u16) -> Result<String> {
    let address = address.trim();
    if address.is_empty() {
        return Err(YarnError::InvalidArgument(
            "YARN ResourceManager address cannot be empty".to_owned(),
        ));
    }

    if address.starts_with('[') {
        if address.rsplit_once(']').is_some_and(|(_, suffix)| {
            suffix.starts_with(':') && suffix[1..].parse::<u16>().is_ok()
        }) {
            return Ok(address.to_owned());
        }
        if address.ends_with(']') {
            return Ok(format!("{address}:{default_port}"));
        }
        return Err(YarnError::InvalidArgument(format!(
            "invalid YARN ResourceManager address {address:?}"
        )));
    }

    if let Ok(ipv6) = address.parse::<Ipv6Addr>() {
        return Ok(format!("[{ipv6}]:{default_port}"));
    }

    if let Some((host, port)) = address.rsplit_once(':') {
        if port.parse::<u16>().is_ok() && !host.is_empty() {
            return if host.contains(':') {
                Ok(format!("[{host}]:{port}"))
            } else {
                Ok(address.to_owned())
            };
        }
        return Err(YarnError::InvalidArgument(format!(
            "invalid YARN ResourceManager address {address:?}"
        )));
    }

    hostname_with_port(address, default_port)
}

fn hostname_with_port(hostname: &str, port: u16) -> Result<String> {
    let hostname = hostname.trim();
    if hostname.is_empty() {
        return Err(YarnError::InvalidArgument(
            "YARN ResourceManager hostname cannot be empty".to_owned(),
        ));
    }

    Ok(if hostname.starts_with('[') && hostname.ends_with(']') {
        format!("{hostname}:{port}")
    } else if hostname.matches(':').count() > 1 {
        format!("[{hostname}]:{port}")
    } else {
        format!("{hostname}:{port}")
    })
}

#[cfg(test)]
mod tests {
    use super::{
        CLIENT_FAILOVER_MAX_ATTEMPTS, CLIENT_FAILOVER_SLEEP_BASE_MS, CLIENT_FAILOVER_SLEEP_MAX_MS,
        Configuration, RM_ADDRESS, RM_CONNECT_MAX_WAIT_MS, RM_CONNECT_RETRY_INTERVAL_MS,
        RM_HA_ENABLED, RM_HA_IDS, RM_HOSTNAME, normalize_address,
    };

    const TOKEN_SERVICE_USE_IP: &str = "hadoop.security.token.service.use_ip";

    fn config(settings: &[(&str, &str)]) -> Configuration {
        Configuration::new(
            Some("/tmp/yarn-native-missing-conf".to_owned()),
            Some(
                settings
                    .iter()
                    .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
                    .collect(),
            ),
        )
        .unwrap()
    }

    #[test]
    fn resource_manager_address_uses_default_and_configured_address() {
        assert_eq!(
            config(&[]).resource_manager_addresses().unwrap(),
            vec!["0.0.0.0:8032"]
        );
        assert_eq!(
            config(&[(RM_ADDRESS, "rm.example:8042")])
                .resource_manager_addresses()
                .unwrap(),
            vec!["rm.example:8042"]
        );
        assert_eq!(
            config(&[(RM_HOSTNAME, "rm-host.example")])
                .resource_manager_addresses()
                .unwrap(),
            vec!["rm-host.example:8032"]
        );
        assert_eq!(
            config(&[
                (RM_ADDRESS, "rm-address.example:8042"),
                (RM_HOSTNAME, "ignored")
            ])
            .resource_manager_addresses()
            .unwrap(),
            vec!["rm-address.example:8042"]
        );
    }

    #[test]
    fn resource_manager_addresses_follow_ha_ids() {
        let config = config(&[
            (RM_HA_ENABLED, "true"),
            (RM_HA_IDS, "rm1, rm2"),
            ("yarn.resourcemanager.address.rm1", "rm1.example:8032"),
            ("yarn.resourcemanager.hostname.rm2", "rm2.example"),
        ]);

        assert_eq!(
            config.resource_manager_addresses().unwrap(),
            vec!["rm1.example:8032", "rm2.example:8032"]
        );
    }

    #[test]
    fn resource_manager_addresses_reject_incomplete_ha_configuration() {
        let missing_address = config(&[(RM_HA_ENABLED, "true"), (RM_HA_IDS, "rm1")]);
        assert!(missing_address.resource_manager_addresses().is_err());

        let missing_ids = config(&[(RM_HA_ENABLED, "true")]);
        assert!(missing_ids.resource_manager_addresses().is_err());
    }

    #[test]
    fn resource_manager_hostname_accepts_ipv6() {
        assert_eq!(
            config(&[
                (RM_HA_ENABLED, "true"),
                (RM_HA_IDS, "rm1"),
                ("yarn.resourcemanager.hostname.rm1", "::1"),
            ])
            .resource_manager_addresses()
            .unwrap(),
            vec!["[::1]:8032"]
        );
    }

    #[test]
    fn failover_settings_use_yarn_defaults_and_overrides() {
        let defaults = config(&[]);
        assert_eq!(defaults.failover_max_attempts().unwrap(), 30);
        assert_eq!(defaults.failover_sleep_base_ms(), 30_000);
        assert_eq!(defaults.failover_sleep_max_ms(), 30_000);

        let ha_defaults = config(&[(RM_HA_ENABLED, "true"), (RM_HA_IDS, "rm1")]);
        assert_eq!(ha_defaults.failover_max_attempts().unwrap(), 30);
        assert_eq!(ha_defaults.failover_sleep_base_ms(), 30_000);
        assert_eq!(ha_defaults.failover_sleep_max_ms(), 30_000);

        let bounded = config(&[
            (RM_CONNECT_MAX_WAIT_MS, "90000"),
            (RM_CONNECT_RETRY_INTERVAL_MS, "30000"),
        ]);
        assert_eq!(bounded.failover_max_attempts().unwrap(), 3);
        assert_eq!(bounded.failover_sleep_base_ms(), 30_000);
        assert_eq!(
            config(&[(RM_CONNECT_MAX_WAIT_MS, "-1")])
                .failover_max_attempts()
                .unwrap(),
            u32::MAX
        );
        assert_eq!(
            config(&[
                (RM_HA_ENABLED, "true"),
                (RM_HA_IDS, "rm1"),
                (CLIENT_FAILOVER_MAX_ATTEMPTS, "-1"),
            ])
            .failover_max_attempts()
            .unwrap(),
            // -1 means not set, so the default max-wait of 15 minutes at 30s intervals applies
            30
        );
        assert!(
            config(&[(CLIENT_FAILOVER_MAX_ATTEMPTS, "-2")])
                .failover_max_attempts()
                .is_err()
        );

        let overrides = config(&[
            (CLIENT_FAILOVER_MAX_ATTEMPTS, "3"),
            (CLIENT_FAILOVER_SLEEP_BASE_MS, "25"),
            (CLIENT_FAILOVER_SLEEP_MAX_MS, "100"),
        ]);
        assert_eq!(overrides.failover_max_attempts().unwrap(), 3);
        assert_eq!(overrides.failover_sleep_base_ms(), 25);
        assert_eq!(overrides.failover_sleep_max_ms(), 100);
    }

    #[test]
    fn resource_manager_token_services_follow_hadoop_ip_setting() {
        trait TokenServiceFor {
            fn token_service_for(&self, addresses: &[String]) -> String;
        }
        impl TokenServiceFor for Configuration {
            fn token_service_for(&self, addresses: &[String]) -> String {
                addresses
                    .iter()
                    .map(|address| self.token_service(address))
                    .collect::<Vec<_>>()
                    .join(",")
            }
        }

        let addresses = vec!["127.0.0.1:8032".to_owned(), "127.0.0.2:8032".to_owned()];
        assert_eq!(
            config(&[]).token_service_for(&addresses),
            "127.0.0.1:8032,127.0.0.2:8032"
        );
        assert_eq!(
            config(&[(TOKEN_SERVICE_USE_IP, "false")]).token_service_for(&addresses),
            "127.0.0.1:8032,127.0.0.2:8032"
        );
        let hostnames = vec!["rm1.example:8032".to_owned(), "rm2.example:8032".to_owned()];
        assert_eq!(
            config(&[(TOKEN_SERVICE_USE_IP, "false")]).token_service_for(&hostnames),
            "rm1.example:8032,rm2.example:8032"
        );
        assert_eq!(
            config(&[]).token_service_for(&["localhost:8032".to_owned()]),
            "127.0.0.1:8032"
        );
        assert_eq!(
            config(&[(TOKEN_SERVICE_USE_IP, "false")])
                .token_service_for(&["localhost:8032".to_owned()]),
            "localhost:8032"
        );
    }

    #[test]
    fn normalize_address_adds_default_port_and_preserves_explicit_port() {
        assert_eq!(
            normalize_address("rm.example", 8032).unwrap(),
            "rm.example:8032"
        );
        assert_eq!(
            normalize_address("  rm.example:8042  ", 8032).unwrap(),
            "rm.example:8042"
        );
        assert_eq!(
            normalize_address("127.0.0.1", 8032).unwrap(),
            "127.0.0.1:8032"
        );
    }

    #[test]
    fn normalize_address_handles_bracketed_and_unbracketed_ipv6() {
        assert_eq!(normalize_address("::1", 8032).unwrap(), "[::1]:8032");
        assert_eq!(normalize_address("[::1]", 8032).unwrap(), "[::1]:8032");
        assert_eq!(
            normalize_address("[2001:db8::1]:8042", 8032).unwrap(),
            "[2001:db8::1]:8042"
        );
    }

    #[test]
    fn normalize_address_rejects_empty_and_malformed_addresses() {
        for address in ["", "   ", "[::1", "[::1]:bad", "rm.example:", ":8032"] {
            assert!(
                normalize_address(address, 8032).is_err(),
                "expected {address:?} to be rejected"
            );
        }
    }
}
