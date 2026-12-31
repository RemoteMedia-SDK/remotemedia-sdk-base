//! Who may signal to this transport, and how often.

use crate::{
    Encryption, Error, Result, SipAccessMode, SipRateLimitConfig, TelephonyTransportConfig,
};
use dashmap::DashMap;
use ipnet::IpNet;
use std::net::{IpAddr, SocketAddr};
use std::time::{Duration, Instant};

/// The configured peer lists and the request rate of each peer.
pub(crate) struct AccessControl {
    mode: SipAccessMode,
    allowed: Vec<String>,
    blocked: Vec<String>,
    rate_limit: SipRateLimitConfig,
    peers: DashMap<IpAddr, PeerRate>,
}

/// Recent requests of one peer.
#[derive(Default)]
struct PeerRate {
    /// Requests within the current sliding window.
    requests: Vec<Instant>,
    banned_until: Option<Instant>,
}

impl AccessControl {
    pub fn new(config: &TelephonyTransportConfig) -> Self {
        Self {
            mode: config.access_mode,
            allowed: config.allowed_peers.clone(),
            blocked: config.blocked_peers.clone(),
            rate_limit: config.rate_limit.clone(),
            peers: DashMap::new(),
        }
    }

    /// The peer may signal at all. An empty allow-list allows nobody.
    pub fn allows(&self, peer: SocketAddr) -> bool {
        match self.mode {
            SipAccessMode::AllowList => self.allowed.iter().any(|entry| matches(entry, peer)),
            SipAccessMode::DenyList => !self.blocked.iter().any(|entry| matches(entry, peer)),
        }
    }

    /// Count one request of the peer; true if it made too many.
    pub fn over_rate(&self, peer: IpAddr) -> bool {
        if !self.rate_limit.enabled {
            return false;
        }
        let now = Instant::now();
        let mut rate = self.peers.entry(peer).or_default();
        if let Some(banned_until) = rate.banned_until {
            if now < banned_until {
                return true;
            }
            *rate = PeerRate::default();
        }
        let window = Duration::from_secs(self.rate_limit.window_seconds);
        rate.requests
            .retain(|&request| now.duration_since(request) < window);
        if rate.requests.len() >= self.rate_limit.max_requests_per_window as usize {
            rate.banned_until =
                Some(now + Duration::from_secs(self.rate_limit.ban_duration_seconds));
            return true;
        }
        rate.requests.push(now);
        false
    }

    /// Forget peers without recent requests. Call from time to time.
    pub fn forget_idle_peers(&self) {
        let now = Instant::now();
        let window = Duration::from_secs(self.rate_limit.window_seconds);
        self.peers.retain(|_, rate| match rate.banned_until {
            Some(banned_until) => now < banned_until,
            None => rate
                .requests
                .iter()
                .any(|&request| now.duration_since(request) < window),
        });
    }
}

/// Who must encrypt.
pub(crate) struct EncryptionRules {
    trunks: Vec<(Vec<IpNet>, Encryption)>,
    otherwise: Encryption,
}

impl EncryptionRules {
    pub fn new(config: &TelephonyTransportConfig) -> Result<Self> {
        let trunks: Result<_> = config
            .trunks
            .iter()
            .map(|trunk| Ok((parse_ranges(&trunk.peers)?, trunk.encryption)))
            .collect();
        Ok(Self {
            trunks: trunks?,
            otherwise: config.encryption,
        })
    }

    pub fn required(&self, peer: IpAddr) -> bool {
        let trunk = self
            .trunks
            .iter()
            .find(|(peers, _)| peers.iter().any(|range| range.contains(&peer)));
        trunk.map_or(self.otherwise, |(_, encryption)| *encryption) == Encryption::Required
    }
}

/// An entry is an address, an address and port, a CIDR range, or `*`.
fn matches(entry: &str, peer: SocketAddr) -> bool {
    let entry = entry.trim();
    entry == "*"
        || entry
            .parse::<IpNet>()
            .is_ok_and(|range| range.contains(&peer.ip()))
        || entry.parse::<SocketAddr>().is_ok_and(|addr| addr == peer)
        || entry.parse::<IpAddr>().is_ok_and(|ip| ip == peer.ip())
}

/// Address ranges from configuration, where single addresses are allowed too.
pub(crate) fn parse_ranges(entries: &[String]) -> Result<Vec<IpNet>> {
    entries
        .iter()
        .map(|entry| {
            let entry = entry.trim();
            entry
                .parse::<IpNet>()
                .or_else(|_| entry.parse::<IpAddr>().map(IpNet::from))
                .map_err(|_| {
                    Error::InvalidConfig(format!("{entry:?} is not an address or a range"))
                })
        })
        .collect()
}
