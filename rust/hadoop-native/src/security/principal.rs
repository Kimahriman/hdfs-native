use std::net::{IpAddr, ToSocketAddrs};

use crate::{HadoopError, Result};

use super::gssapi::GssapiSession;

/// How the expected Kerberos identity of an RPC server is determined.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum KerberosServerPrincipal {
    /// An exact principal or one with `_HOST` as its hostname component.
    Configured(String),
    /// Authenticate the server as its advertised Kerberos principal if it matches this Hadoop
    /// glob pattern. Credential delegation is disabled for this policy.
    Pattern(String),
}

#[derive(Clone)]
pub(crate) struct KerberosEndpoint {
    pub(crate) principal: KerberosServerPrincipal,
    pub(crate) address: String,
    pub(crate) peer: IpAddr,
}

impl KerberosEndpoint {
    pub(crate) fn resolve(&self, service: &str, host: &str) -> Result<(String, bool)> {
        match &self.principal {
            KerberosServerPrincipal::Configured(principal) => {
                let principal =
                    expand_host(principal, || canonical_host(&self.address, self.peer))?;
                Ok((principal, true))
            }
            KerberosServerPrincipal::Pattern(pattern) => {
                if service.is_empty() || host.is_empty() {
                    return Err(HadoopError::SASLError(
                        "The server did not advertise a Kerberos service and hostname".into(),
                    ));
                }
                let principal = GssapiSession::canonical_principal(&format!("{service}/{host}"))?;
                check_pattern(pattern, &principal)?;
                Ok((principal, false))
            }
        }
    }
}

fn check_pattern(pattern: &str, principal: &str) -> Result<()> {
    let glob = crate::glob::GlobPattern::new(pattern).map_err(|error| {
        HadoopError::InvalidArgument(format!("Invalid Kerberos principal pattern: {error}"))
    })?;
    if !glob.matches(principal) {
        return Err(HadoopError::SASLError(
            "The advertised server principal does not match the configured Kerberos pattern".into(),
        ));
    }
    Ok(())
}

fn expand_host(principal: &str, canonical_host: impl FnOnce() -> Result<String>) -> Result<String> {
    let Some((service, host_and_realm)) = principal.split_once('/') else {
        return Ok(principal.to_owned());
    };
    let (host, realm) = host_and_realm
        .split_once('@')
        .map_or((host_and_realm, ""), |(host, realm)| (host, realm));
    if host != "_HOST" {
        return Ok(principal.to_owned());
    }
    let host = canonical_host()?;
    if realm.is_empty() {
        Ok(format!("{service}/{host}"))
    } else {
        Ok(format!("{service}/{host}@{realm}"))
    }
}

fn canonical_host(address: &str, peer: IpAddr) -> Result<String> {
    let reverse = dns_lookup::lookup_addr(&peer).ok();
    let configured = address.rsplit_once(':').map_or(address, |(host, _)| host);
    pick_hostname(configured, reverse.as_deref(), |host| {
        (host, 0).to_socket_addrs().is_ok_and(|mut addresses| {
            addresses.any(|address| address.ip().to_canonical() == peer.to_canonical())
        })
    })
    .ok_or_else(|| {
        HadoopError::SASLError(format!("Cannot determine the canonical Kerberos hostname for {address}. Configure the RPC server's principal explicitly"))
    })
}

fn pick_hostname(
    configured: &str,
    reverse: Option<&str>,
    confirms_peer: impl FnOnce(&str) -> bool,
) -> Option<String> {
    fn hostname(value: &str) -> Option<&str> {
        let value = value.trim_end_matches('.');
        (!value.is_empty()
            && value.parse::<IpAddr>().is_err()
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.')))
        .then_some(value)
    }

    reverse
        .and_then(hostname)
        .filter(|name| confirms_peer(name))
        .or_else(|| hostname(configured))
        .map(str::to_ascii_lowercase)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expands_only_the_host_component() {
        assert_eq!(
            expand_host("nn/_HOST@EXAMPLE.COM", || Ok("nn1.example.com".into())).unwrap(),
            "nn/nn1.example.com@EXAMPLE.COM"
        );
        assert_eq!(
            expand_host("nn/explicit@_HOST", || panic!(
                "exact principal should not use DNS"
            ))
            .unwrap(),
            "nn/explicit@_HOST"
        );
    }

    #[test]
    fn aliases_and_ip_literals_use_only_a_confirmed_reverse_name() {
        for configured in ["nn-alias.example.com", "192.0.2.1", "[2001:db8::1]"] {
            assert_eq!(
                pick_hostname(configured, Some("NN.example.com."), |_| true).as_deref(),
                Some("nn.example.com")
            );
        }
        assert_eq!(
            pick_hostname("[2001:db8::1]", Some("nn.example.com"), |_| false),
            None
        );
        assert_eq!(
            pick_hostname("nn-alias.example.com", None, |_| false).as_deref(),
            Some("nn-alias.example.com")
        );
    }

    #[test]
    fn principal_patterns_match_custom_services_and_realms() {
        let principal = "storage/nn2.example.com@STORAGE.EXAMPLE.COM";
        let pattern = "storage/{nn1,nn2}.example.com@STORAGE.EXAMPLE.COM";
        assert!(check_pattern("*", principal).is_ok());
        assert!(check_pattern(pattern, principal).is_ok());
        assert!(check_pattern(pattern, "storage/nn2.example.com@OTHER.EXAMPLE.COM").is_err());
    }
}
