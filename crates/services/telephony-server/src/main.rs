//! Telephony Server Binary
//!
//! Exposes a turnkey telephony server that loads a RemoteMedia manifest,
//! binds a SIP listener socket, and bridges inbound calls to streaming pipeline sessions.

use clap::Parser;
use remotemedia_core::manifest;
use remotemedia_core::transport::PipelineExecutor;
use remotemedia_telephony::{SipAccessMode, SipServer, TelephonyTransportConfig};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::Arc;

use std::time::Duration;
use tracing::{info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

/// How long callers' phones may take to confirm the goodbye at shutdown.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(3);

/// RemoteMedia Telephony Server
///
/// Run a SIP/RTP telephony gateway linked to a streaming RemoteMedia pipeline.
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// Path to TOML configuration file
    #[arg(short, long)]
    config: Option<PathBuf>,

    /// Path to pipeline manifest JSON
    #[arg(short, long)]
    manifest: Option<PathBuf>,

    /// SIP bind address (e.g. 0.0.0.0:5060)
    #[arg(long)]
    sip_bind_address: Option<String>,

    /// Advertised media address for SDP answers (e.g. public VM IP)
    #[arg(long)]
    advertised_media_address: Option<String>,

    /// RTP port range (e.g. 16384-32767)
    #[arg(long)]
    rtp_port_range: Option<String>,

    /// Allowed SIP peers (comma-separated IP addresses or domains)
    #[arg(long, value_delimiter = ',')]
    allowed_peers: Option<Vec<String>>,

    /// Access mode: allowlist (deny by default) or denylist (allow by default)
    #[arg(long)]
    access_mode: Option<String>,

    /// Blocked SIP peers (comma-separated IP addresses or domains)
    #[arg(long, value_delimiter = ',')]
    blocked_peers: Option<Vec<String>>,

    /// Rate limit: max requests per window
    #[arg(long)]
    rate_limit_max: Option<u32>,

    /// Rate limit: window duration in seconds
    #[arg(long)]
    rate_limit_window: Option<u32>,

    /// Rate limit: ban duration in seconds
    #[arg(long)]
    rate_limit_ban_duration: Option<u32>,

    /// Enable SIPREC mirrored-call ingestion
    #[arg(long)]
    enable_siprec: Option<bool>,

    /// Maximum concurrent active calls
    #[arg(long)]
    max_active_calls: Option<u32>,

    /// Future TLS/SRTP placeholder: certificate path
    #[arg(long)]
    tls_cert_path: Option<String>,

    /// Future TLS/SRTP placeholder: private key path
    #[arg(long)]
    tls_key_path: Option<String>,

    /// Future TLS/SRTP placeholder: enable SRTP
    #[arg(long)]
    enable_srtp: Option<bool>,
}

/// Server configuration structure including future-compatible TLS/SRTP placeholders.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ServerConfig {
    /// Optional path to pipeline manifest file
    pub manifest_path: Option<String>,

    /// Nested telephony transport configuration
    #[serde(default)]
    pub telephony: TelephonyTransportConfig,

    /// Future TLS/SRTP certificate path
    pub tls_cert_path: Option<String>,

    /// Future TLS/SRTP private key path
    pub tls_key_path: Option<String>,

    /// Future SRTP enable flag
    pub enable_srtp: Option<bool>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            manifest_path: None,
            telephony: TelephonyTransportConfig::default(),
            tls_cert_path: None,
            tls_key_path: None,
            enable_srtp: None,
        }
    }
}

fn parse_port_range(s: &str) -> Result<(u16, u16), String> {
    let parts: Vec<&str> = s.split('-').collect();
    if parts.len() != 2 {
        return Err("RTP port range must be in start-end format, e.g. 16384-32767".to_string());
    }
    let start = parts[0]
        .parse::<u16>()
        .map_err(|e| format!("Invalid start port: {e}"))?;
    let end = parts[1]
        .parse::<u16>()
        .map_err(|e| format!("Invalid end port: {e}"))?;
    if start > end {
        return Err(format!("Start port ({start}) must be <= end port ({end})"));
    }
    Ok((start, end))
}

fn validate_config(config: &ServerConfig) -> Result<(), String> {
    // 1. Built-in telephony validation
    config
        .telephony
        .validate()
        .map_err(|e| format!("Invalid telephony config: {e}"))?;

    // 2. Validate NAT advertised media settings
    if let Some(addr) = &config.telephony.advertised_media_address {
        if addr.trim().is_empty() {
            return Err("advertised_media_address must not be empty when set".to_string());
        }
    }

    // 3. Validate future TLS/SRTP placeholders
    if (config.tls_cert_path.is_some() && config.tls_key_path.is_none())
        || (config.tls_cert_path.is_none() && config.tls_key_path.is_some())
    {
        return Err(
            "Both tls_cert_path and tls_key_path must be provided if one is set".to_string(),
        );
    }

    if config.enable_srtp.unwrap_or(false) && config.tls_cert_path.is_none() {
        return Err("SRTP is enabled but no TLS cert/key is provided".to_string());
    }

    Ok(())
}

#[cfg(unix)]
async fn wait_for_shutdown() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut sigint = signal(SignalKind::interrupt()).expect("failed to listen for SIGINT");
    let mut sigterm = signal(SignalKind::terminate()).expect("failed to listen for SIGTERM");

    tokio::select! {
        _ = sigint.recv() => {
            info!("Received SIGINT signal, initiating graceful shutdown...");
        }
        _ = sigterm.recv() => {
            info!("Received SIGTERM signal, initiating graceful shutdown...");
        }
    }
}

#[cfg(not(unix))]
async fn wait_for_shutdown() {
    tokio::signal::ctrl_c()
        .await
        .expect("failed to listen for ctrl-c");
    info!("Received shutdown signal, initiating graceful shutdown...");
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();

    // Initialize structured logging
    let env_filter = EnvFilter::try_from_default_env()
        .or_else(|_| EnvFilter::try_new("info"))
        .unwrap();
    tracing_subscriber::registry()
        .with(env_filter)
        .with(tracing_subscriber::fmt::layer())
        .init();

    info!(
        version = env!("CARGO_PKG_VERSION"),
        "RemoteMedia Telephony Server starting"
    );

    // Build tokio runtime
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(num_cpus::get())
        .thread_name("telephony-worker")
        .enable_all()
        .build()?;

    runtime.block_on(async move {
        // Load config file if specified, otherwise start with defaults
        let mut config = if let Some(config_path) = args.config {
            info!("Loading configuration from {:?}", config_path);
            let content = std::fs::read_to_string(&config_path)
                .map_err(|e| format!("Failed to read config file: {e}"))?;
            toml::from_str::<ServerConfig>(&content)
                .map_err(|e| format!("Failed to parse TOML config: {e}"))?
        } else {
            ServerConfig::default()
        };

        // Override with CLI flags
        if let Some(m) = args.manifest {
            config.manifest_path = Some(m.to_string_lossy().to_string());
        }
        if let Some(addr) = args.sip_bind_address {
            config.telephony.sip_bind_address = addr;
        }
        if let Some(addr) = args.advertised_media_address {
            config.telephony.advertised_media_address = Some(addr);
        }
        if let Some(range) = args.rtp_port_range {
            let (start, end) = parse_port_range(&range)?;
            config.telephony.rtp_port_start = start;
            config.telephony.rtp_port_end = end;
        }
        if let Some(peers) = args.allowed_peers {
            config.telephony.allowed_peers = peers;
        }
        if let Some(mode) = args.access_mode {
            config.telephony.access_mode = match mode.as_str() {
                "denylist" | "deny_list" => SipAccessMode::DenyList,
                "allowlist" | "allow_list" => SipAccessMode::AllowList,
                other => return Err(format!("Unknown access mode {other:?}").into()),
            };
        }
        if let Some(peers) = args.blocked_peers {
            config.telephony.blocked_peers = peers;
        }
        if args.rate_limit_max.is_some()
            || args.rate_limit_window.is_some()
            || args.rate_limit_ban_duration.is_some()
        {
            config.telephony.rate_limit.enabled = true;
            if let Some(max) = args.rate_limit_max {
                config.telephony.rate_limit.max_requests_per_window = max;
            }
            if let Some(window) = args.rate_limit_window {
                config.telephony.rate_limit.window_seconds = window as u64;
            }
            if let Some(ban) = args.rate_limit_ban_duration {
                config.telephony.rate_limit.ban_duration_seconds = ban as u64;
            }
        }
        if let Some(siprec) = args.enable_siprec {
            config.telephony.enable_siprec = siprec;
        }
        if let Some(max_calls) = args.max_active_calls {
            config.telephony.max_active_calls = max_calls;
            if config.telephony.max_rtp_sessions < max_calls {
                config.telephony.max_rtp_sessions = max_calls;
            }
        }
        if let Some(cert) = args.tls_cert_path {
            config.tls_cert_path = Some(cert);
        }
        if let Some(key) = args.tls_key_path {
            config.tls_key_path = Some(key);
        }
        if let Some(srtp) = args.enable_srtp {
            config.enable_srtp = Some(srtp);
        }

        // Validate final merged configuration
        validate_config(&config)?;

        // Load RemoteMedia pipeline manifest JSON
        let manifest_path_str = config
            .manifest_path
            .as_deref()
            .ok_or("Pipeline manifest path is required (--manifest or manifest_path in config)")?;
        info!("Loading RemoteMedia pipeline manifest from {}", manifest_path_str);
        let manifest_content = std::fs::read_to_string(manifest_path_str)
            .map_err(|e| format!("Failed to read manifest file: {e}"))?;
        let manifest = Arc::new(manifest::parse(&manifest_content)?);
        manifest::validate(&manifest)?;

        // Warn if allowlist is empty (deny all)
        if matches!(config.telephony.access_mode, SipAccessMode::AllowList)
            && config.telephony.allowed_peers.is_empty()
        {
            warn!("SIP access control is in AllowList mode with empty allow-list — all peers will be rejected. Use --allowed-peers or set allowed_peers in config to allow specific peers.");
        }

        let executor = Arc::new(
            PipelineExecutor::new()
                .map_err(|e| format!("Failed to construct PipelineExecutor: {e}"))?,
        );
        let server = SipServer::bind(config.telephony, executor)
            .await
            .map_err(|e| format!("Failed to start the SIP server: {e}"))?;
        info!(
            "Ready to accept telephony calls on UDP address {}",
            server.local_addr()
        );

        tokio::select! {
            _ = wait_for_shutdown() => {}
            _ = server.answer_all(manifest) => {}
        }
        info!("Hanging up {} active calls...", server.active_calls());
        server.shutdown(SHUTDOWN_GRACE).await;
        info!("Shutdown complete. Exiting.");
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use remotemedia_telephony::rtp::RtpPacket;
    use tokio::net::UdpSocket;
    use tokio::time::timeout;

    const SECOND: Duration = Duration::from_secs(1);

    fn fixture() -> String {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/telephony_passthrough.json");
        std::fs::read_to_string(path).expect("failed to read test manifest")
    }

    #[test]
    fn test_parse_port_range() {
        assert_eq!(parse_port_range("16384-32767").unwrap(), (16384, 32767));
        assert!(parse_port_range("invalid").is_err());
        assert!(parse_port_range("100-50").is_err());
    }

    #[test]
    fn test_validate_config() {
        let mut config = ServerConfig::default();
        config.telephony.sip_bind_address = "127.0.0.1:5060".to_string();
        assert!(validate_config(&config).is_ok());

        // Validate TLS placeholders
        config.tls_cert_path = Some("/path/to/cert".to_string());
        assert!(validate_config(&config).is_err()); // Key is missing

        config.tls_key_path = Some("/path/to/key".to_string());
        assert!(validate_config(&config).is_ok()); // Both set

        config.enable_srtp = Some(true);
        assert!(validate_config(&config).is_ok());
    }

    #[test]
    fn test_manifest_loading() {
        let parsed = manifest::parse(&fixture()).unwrap();
        assert_eq!(parsed.version, "v1");
        assert_eq!(parsed.metadata.name, "telephony-passthrough");
    }

    /// The server as `main` runs it answers a call and lets it go.
    #[tokio::test]
    async fn answers_a_call_and_its_goodbye() {
        let config = TelephonyTransportConfig {
            sip_bind_address: "127.0.0.1:0".to_string(),
            allowed_peers: vec!["127.0.0.1".into()],
            rtp_port_start: 25000,
            rtp_port_end: 25010,
            ..Default::default()
        };
        let executor = Arc::new(PipelineExecutor::new().unwrap());
        let server = SipServer::bind(config, executor).await.unwrap();
        let answering = server.clone();
        let manifest = Arc::new(manifest::parse(&fixture()).unwrap());
        tokio::spawn(async move { answering.answer_all(manifest).await });

        let phone = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let rtp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let sdp = format!(
            "v=0\r\no=a 1 1 IN IP4 127.0.0.1\r\ns=-\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\n\
             m=audio {} RTP/AVP 0\r\n",
            rtp.local_addr().unwrap().port()
        );
        let request = |method: &str, cseq: u32, to_tag: &str, body: &str| {
            format!(
                "{method} sip:bot@example.com SIP/2.0\r\n\
                 Via: SIP/2.0/UDP 127.0.0.1:5060;branch=z9hG4bK{method};rport\r\n\
                 From: <sip:a@example.com>;tag=1\r\n\
                 To: <sip:bot@example.com>{to_tag}\r\n\
                 Call-ID: smoke\r\nCSeq: {cseq} {method}\r\n\
                 Content-Length: {}\r\n\r\n{body}",
                body.len()
            )
        };
        let to = server.local_addr();
        let mut buf = [0_u8; 2048];
        phone
            .send_to(request("INVITE", 1, "", &sdp).as_bytes(), to)
            .await
            .unwrap();
        let answer = loop {
            let (len, _) = timeout(SECOND, phone.recv_from(&mut buf))
                .await
                .unwrap()
                .unwrap();
            let response = String::from_utf8(buf[..len].to_vec()).unwrap();
            if !response.starts_with("SIP/2.0 100") {
                break response;
            }
        };
        assert!(answer.starts_with("SIP/2.0 200"), "{answer}");
        let tag = answer
            .lines()
            .find_map(|line| line.strip_prefix("To: "))
            .and_then(|to| to.split_once(";tag="))
            .map(|(_, tag)| format!(";tag={tag}"))
            .unwrap();
        phone
            .send_to(request("ACK", 1, &tag, "").as_bytes(), to)
            .await
            .unwrap();
        let (len, _) = timeout(SECOND, rtp.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let packet = RtpPacket::parse(&buf[..len]).unwrap();
        assert_eq!((packet.info.payload_type, packet.payload.len()), (0, 160));
        assert_eq!(server.active_calls(), 1);

        phone
            .send_to(request("BYE", 2, &tag, "").as_bytes(), to)
            .await
            .unwrap();
        let (len, _) = timeout(SECOND, phone.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert!(buf[..len].starts_with(b"SIP/2.0 200"));
        timeout(SECOND, async {
            while server.active_calls() > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        server.shutdown(SECOND).await;
    }
}
