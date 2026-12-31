//! Validated client network identity for Angel One SmartAPI.
//!
//! SmartAPI requires `X-ClientLocalIP`, `X-ClientPublicIP` and `X-MACAddress`
//! headers describing the machine that is placing orders (SEBI static-IP
//! rules). Placeholder values (loopback, unspecified, all-zero MAC) are
//! rejected by the broker (AB1010 / AB1050), so they are rejected here too.

use std::net::IpAddr;

/// Environment variable naming the local (LAN) IP.
pub const ENV_LOCAL_IP: &str = "TANTRA_ANGELONE_LOCAL_IP";
/// Environment variable naming the registered public (egress) IP.
pub const ENV_PUBLIC_IP: &str = "TANTRA_ANGELONE_PUBLIC_IP";
/// Environment variable naming the MAC address.
pub const ENV_MAC: &str = "TANTRA_ANGELONE_MAC";

/// Why a network identity could not be built.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NetworkIdentityError {
    /// A required environment variable is not set.
    #[error("missing environment variable {0}")]
    MissingEnv(&'static str),
    /// A field failed validation (the reason never echoes secrets; these
    /// values are not secrets but are kept terse).
    #[error("invalid {field}: {reason}")]
    Invalid {
        /// Field name (`local_ip`, `public_ip`, `mac`).
        field: &'static str,
        /// Human-readable reason.
        reason: String,
    },
}

/// Validated `(local IP, public IP, MAC)` triple sent on every SmartAPI call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AngelOneNetworkIdentity {
    local_ip: IpAddr,
    public_ip: IpAddr,
    mac: String,
}

fn check_ip(field: &'static str, ip: IpAddr) -> Result<IpAddr, NetworkIdentityError> {
    if ip.is_loopback() || ip.is_unspecified() || ip.is_multicast() {
        return Err(NetworkIdentityError::Invalid {
            field,
            reason: format!("{ip} is a loopback, unspecified or multicast address"),
        });
    }
    Ok(ip)
}

fn normalize_mac(raw: &str) -> Result<String, NetworkIdentityError> {
    let invalid = |reason: &str| NetworkIdentityError::Invalid {
        field: "mac",
        reason: reason.to_string(),
    };
    let parts: Vec<&str> = raw.trim().split([':', '-']).collect();
    if parts.len() != 6
        || parts
            .iter()
            .any(|p| p.len() != 2 || !p.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Err(invalid("expected six hex octets such as 02:00:00:00:00:01"));
    }
    let mac = parts.join(":").to_ascii_uppercase();
    if parts.iter().all(|p| p.bytes().all(|b| b == b'0')) {
        return Err(invalid("all-zero MAC address is not accepted"));
    }
    Ok(mac)
}

impl AngelOneNetworkIdentity {
    /// Validated constructor. Loopback / unspecified / multicast IPs and the
    /// all-zero MAC are rejected.
    pub fn new(
        local_ip: IpAddr,
        public_ip: IpAddr,
        mac: &str,
    ) -> Result<Self, NetworkIdentityError> {
        Ok(Self {
            local_ip: check_ip("local_ip", local_ip)?,
            public_ip: check_ip("public_ip", public_ip)?,
            mac: normalize_mac(mac)?,
        })
    }

    /// Parse from strings (IPs in textual form).
    pub fn parse(local_ip: &str, public_ip: &str, mac: &str) -> Result<Self, NetworkIdentityError> {
        let ip = |field: &'static str, raw: &str| {
            raw.trim()
                .parse::<IpAddr>()
                .map_err(|e| NetworkIdentityError::Invalid {
                    field,
                    reason: e.to_string(),
                })
        };
        Self::new(ip("local_ip", local_ip)?, ip("public_ip", public_ip)?, mac)
    }

    /// Read `TANTRA_ANGELONE_LOCAL_IP`, `TANTRA_ANGELONE_PUBLIC_IP` and
    /// `TANTRA_ANGELONE_MAC` from the process environment.
    pub fn from_env() -> Result<Self, NetworkIdentityError> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// As [`Self::from_env`] with an injectable lookup (tests).
    pub fn from_lookup(
        lookup: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, NetworkIdentityError> {
        let get = |name: &'static str| {
            lookup(name)
                .filter(|v| !v.trim().is_empty())
                .ok_or(NetworkIdentityError::MissingEnv(name))
        };
        Self::parse(&get(ENV_LOCAL_IP)?, &get(ENV_PUBLIC_IP)?, &get(ENV_MAC)?)
    }

    /// `X-ClientLocalIP` value.
    pub fn local_ip(&self) -> IpAddr {
        self.local_ip
    }

    /// `X-ClientPublicIP` value.
    pub fn public_ip(&self) -> IpAddr {
        self.public_ip
    }

    /// `X-MACAddress` value (uppercase, colon separated).
    pub fn mac(&self) -> &str {
        &self.mac
    }

    /// The three SmartAPI identity headers as `(name, value)` pairs.
    pub fn headers(&self) -> [(&'static str, String); 3] {
        [
            ("X-ClientLocalIP", self.local_ip.to_string()),
            ("X-ClientPublicIP", self.public_ip.to_string()),
            ("X-MACAddress", self.mac.clone()),
        ]
    }
}
