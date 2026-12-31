//! A phone line that says back what it hears, for trying the transport with
//! real phones: `cargo run --example echo_line -- [key=value ...]`.
//!
//! | key | meaning |
//! |---|---|
//! | `bind=127.0.0.1:5060` | SIP address |
//! | `rtp=16384-32767` | RTP ports |
//! | `calls=100` | calls at a time |
//! | `decide_ms=0` | time taken to decide on a call, ringing meanwhile |
//! | `reject=486` | refuse every call with this status |
//! | `hangup_ms=5000` | hang up this long after the answer |
//! | `media_timeout_ms=30000` | when a silent caller is given up |
//! | `record=DIR` | write both directions of each call, mu-law mono (`sox -t ul -r 8000`) |
//! | `transfer=sip:...` | where `*` sends the caller |
//! | `tls=127.0.0.1:5061 cert=PEM key=PEM ca=PEM` | also SIP over TLS |
//! | `encryption=required` | refuse what is not encrypted |
//!
//! `#` hangs up. Events and the final report go to the standard output.

use remotemedia_core::manifest::{Manifest, NodeManifest};
use remotemedia_core::transport::PipelineExecutor;
use remotemedia_telephony::*;
use std::collections::HashMap;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

type AnyResult<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

struct Line {
    manifest: Arc<Manifest>,
    decide: Duration,
    reject: Option<u16>,
    hangup: Option<Duration>,
    record: Option<String>,
    transfer: Option<String>,
}

#[tokio::main]
async fn main() -> AnyResult<()> {
    let args: HashMap<String, String> = std::env::args()
        .skip(1)
        .filter_map(|arg| arg.split_once('=').map(|(k, v)| (k.into(), v.into())))
        .collect();
    let number = |key: &str| args.get(key).map(|value| value.parse::<u32>()).transpose();
    let millis = |key: &str| -> AnyResult<Option<Duration>> {
        Ok(number(key)?.map(|ms| Duration::from_millis(ms.into())))
    };
    let defaults = TelephonyTransportConfig::default();
    let (first, last) = match args.get("rtp").and_then(|range| range.split_once('-')) {
        Some((first, last)) => (first.parse()?, last.parse()?),
        None => (defaults.rtp_port_start, defaults.rtp_port_end),
    };
    let calls = number("calls")?.unwrap_or(100);
    let tls = match (args.get("cert"), args.get("key")) {
        (Some(cert), Some(key)) => {
            let mut tls = SipTlsConfig::new(cert, key);
            if let Some(address) = args.get("tls") {
                tls.bind_address.clone_from(address);
            }
            tls.ca_path = args.get("ca").cloned();
            Some(tls)
        }
        _ => None,
    };
    let config = TelephonyTransportConfig {
        tls,
        encryption: match args.get("encryption").map(String::as_str) {
            Some("required") => Encryption::Required,
            _ => Encryption::Optional,
        },
        sip_bind_address: args
            .get("bind")
            .map_or("127.0.0.1:5060", String::as_str)
            .into(),
        allowed_peers: vec!["*".into()],
        rtp_port_start: first,
        rtp_port_end: last,
        max_active_calls: calls,
        max_rtp_sessions: calls,
        media_timeout_ms: number("media_timeout_ms")?.unwrap_or(defaults.media_timeout_ms),
        ..defaults
    };
    let echo = NodeManifest {
        id: "echo".into(),
        node_type: "PassThrough".into(),
        ..Default::default()
    };
    let line = Arc::new(Line {
        manifest: Arc::new(Manifest {
            version: "v1".into(),
            nodes: vec![echo],
            ..Default::default()
        }),
        decide: millis("decide_ms")?.unwrap_or_default(),
        reject: number("reject")?.map(u16::try_from).transpose()?,
        hangup: millis("hangup_ms")?,
        record: args.get("record").cloned(),
        transfer: args.get("transfer").cloned(),
    });

    let server = SipServer::bind(config, Arc::new(PipelineExecutor::new()?)).await?;
    println!("listening on {}", server.local_addr());
    loop {
        tokio::select! {
            incoming = server.next_call() => {
                let Some(incoming) = incoming else { break };
                let line = Arc::clone(&line);
                tokio::spawn(async move {
                    let id = incoming.info().sip_call_id.clone();
                    if let Err(error) = line.take(incoming).await {
                        println!("{id} failed: {error}");
                    }
                });
            }
            _ = tokio::signal::ctrl_c() => {
                server.shutdown(Duration::from_secs(5)).await;
                break;
            }
        }
    }
    Ok(())
}

impl Line {
    async fn take(&self, incoming: IncomingCall) -> AnyResult<()> {
        let id = incoming.info().sip_call_id.clone();
        println!(
            "{id} from {} to {}, {:?}",
            incoming.info().from,
            incoming.info().to,
            incoming.info().encryption
        );
        if !self.decide.is_zero() {
            incoming.ringing().await;
            tokio::time::sleep(self.decide).await;
        }
        if let Some(status) = self.reject {
            incoming.reject(status).await;
            return Ok(());
        }
        let mut call = incoming
            .accept(AcceptOptions {
                tap: self.record.is_some(),
                ..AcceptOptions::new(Arc::clone(&self.manifest))
            })
            .await?;
        if let (Some(tap), Some(dir)) = (call.take_tap(), &self.record) {
            tokio::spawn(record(tap, Path::new(dir).join(&id)));
        }
        let handle = call.handle();
        while let Some(event) = call.next_event().await {
            println!("{id} {event:?}");
            let handle = handle.clone();
            match (event, self.hangup) {
                (CallEvent::Answered { .. }, Some(after)) => {
                    tokio::spawn(async move {
                        tokio::time::sleep(after).await;
                        handle.hangup("time_is_up").await;
                    });
                }
                (CallEvent::Digit { digit: '#', .. }, _) => {
                    tokio::spawn(async move { handle.hangup("hash_key").await });
                }
                (CallEvent::Digit { digit: '*', .. }, _) => {
                    if let Some(target) = self.transfer.clone() {
                        let id = id.clone();
                        tokio::spawn(async move {
                            println!("{id} transfer: {:?}", handle.transfer(&target).await);
                        });
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
}

/// Write a call's audio to `PATH.sent` and `PATH.received`, without gaps.
async fn record(mut tap: CallTap, path: std::path::PathBuf) -> std::io::Result<()> {
    let mut sent = std::io::BufWriter::new(std::fs::File::create(path.with_extension("sent"))?);
    let mut received =
        std::io::BufWriter::new(std::fs::File::create(path.with_extension("received"))?);
    let mut next = 0;
    while let Some(frame) = tap.recv().await {
        // Frames dropped because the disk was slow.
        let missing = (frame.index - next) as usize;
        next = frame.index + 1;
        for (file, samples) in [(&mut sent, &frame.sent), (&mut received, &frame.received)] {
            let silence = std::iter::repeat_n(&0, missing * samples.len());
            let bytes: Vec<u8> = silence.chain(samples.iter()).map(|x| mulaw(*x)).collect();
            file.write_all(&bytes)?;
        }
    }
    sent.flush()?;
    received.flush()
}

/// One sample as G.711 mu-law.
fn mulaw(sample: i16) -> u8 {
    let level = (u32::from(sample.unsigned_abs()) + 132).min(32_767);
    let exponent = level.ilog2() - 7;
    let mantissa = (level >> (exponent + 3)) & 15;
    let sign = if sample < 0 { 0x80 } else { 0 };
    !(sign | (exponent << 4) as u8 | mantissa as u8)
}
