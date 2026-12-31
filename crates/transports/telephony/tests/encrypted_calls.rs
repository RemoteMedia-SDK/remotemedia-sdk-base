//! Calls over TLS with SRTP, and what happens to those that should be and
//! are not.

// See `provider` in `src/tls.rs`.
#![allow(deprecated)]

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use remotemedia_core::manifest::{Manifest, NodeManifest};
use remotemedia_core::transport::PipelineExecutor;
use remotemedia_telephony::rtp::{RtpOutboundMediaSession, RtpPacket};
use remotemedia_telephony::*;
use rustls::crypto::ring::default_provider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::time::{timeout, Instant};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use webrtc_srtp::context::Context;
use webrtc_srtp::protection_profile::ProtectionProfile;

const SECOND: Duration = Duration::from_secs(1);

/// Everything any test logs, at every level.
static LOG: Mutex<Vec<u8>> = Mutex::new(Vec::new());

struct Log;

impl Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        LOG.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Certificate and key for `127.0.0.1` and `127.0.0.2`, in files.
fn certificate() -> &'static (PathBuf, PathBuf) {
    static FILES: OnceLock<(PathBuf, PathBuf)> = OnceLock::new();
    FILES.get_or_init(|| {
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_ansi(false)
            .with_writer(|| Log)
            .init();
        let names = vec!["127.0.0.1".to_string(), "127.0.0.2".to_string()];
        let made = rcgen::generate_simple_self_signed(names).unwrap();
        let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"));
        let files = (dir.join("phone.pem"), dir.join("phone.key"));
        std::fs::write(&files.0, made.cert.pem()).unwrap();
        std::fs::write(&files.1, made.key_pair.serialize_pem()).unwrap();
        files
    })
}

fn config() -> TelephonyTransportConfig {
    static NEXT: AtomicU16 = AtomicU16::new(25_000);
    let start = NEXT.fetch_add(40, Ordering::Relaxed);
    let (cert, key) = certificate();
    TelephonyTransportConfig {
        sip_bind_address: "127.0.0.1:0".into(),
        allowed_peers: vec!["127.0.0.0/8".into()],
        rtp_port_start: start,
        rtp_port_end: start + 38,
        tls: Some(SipTlsConfig {
            bind_address: "127.0.0.1:0".into(),
            ca_path: Some(cert.to_str().unwrap().into()),
            ..SipTlsConfig::new(cert.to_str().unwrap(), key.to_str().unwrap())
        }),
        ..Default::default()
    }
}

async fn server(config: TelephonyTransportConfig) -> SipServer {
    let executor = Arc::new(PipelineExecutor::new().unwrap());
    SipServer::bind(config, executor).await.unwrap()
}

/// Says back what it hears.
fn echo() -> AcceptOptions {
    let node = NodeManifest {
        id: "echo".into(),
        node_type: "PassThrough".into(),
        ..Default::default()
    };
    AcceptOptions::new(Arc::new(Manifest {
        version: "v1".into(),
        nodes: vec![node],
        ..Default::default()
    }))
}

trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

async fn connect(to: SocketAddr, from: &str) -> Box<dyn Stream> {
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_file(&certificate().0).unwrap())
        .unwrap();
    let config = ClientConfig::builder_with_provider(Arc::new(default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind(format!("{from}:0").parse().unwrap()).unwrap();
    let stream = socket.connect(to).await.unwrap();
    let name = ServerName::try_from("127.0.0.1").unwrap();
    let connected = TlsConnector::from(Arc::new(config)).connect(name, stream);
    Box::new(connected.await.unwrap())
}

/// A phone that connects over TLS. Its audio is SRTP once it has both keys.
struct Phone {
    sip: Box<dyn Stream>,
    /// Where it says that it can be reached.
    contact: String,
    rtp: UdpSocket,
    to_tag: String,
    media: Option<SocketAddr>,
    key: String,
    their_key: String,
    send: Option<Context>,
    receive: Option<Context>,
    packetizer: RtpOutboundMediaSession,
}

fn new_key() -> String {
    let bytes: Vec<u8> = (0..30).map(|_| rand::random()).collect();
    STANDARD.encode(bytes)
}

fn context(key: &str) -> Context {
    let bytes = STANDARD.decode(key).unwrap();
    let profile = ProtectionProfile::Aes128CmHmacSha1_80;
    Context::new(&bytes[..16], &bytes[16..], profile, None, None).unwrap()
}

const SUITE: &str = "AES_CM_128_HMAC_SHA1_80";

impl Phone {
    async fn new(server: &SipServer) -> Self {
        Self::at(server, "127.0.0.1").await
    }

    async fn at(server: &SipServer, ip: &str) -> Self {
        Self {
            sip: connect(server.tls_addr().unwrap(), ip).await,
            contact: format!("{ip}:9;transport=tls"),
            rtp: UdpSocket::bind(format!("{ip}:0")).await.unwrap(),
            to_tag: String::new(),
            media: None,
            key: new_key(),
            their_key: String::new(),
            send: None,
            receive: None,
            packetizer: RtpOutboundMediaSession::new(AudioCodec::Pcmu, 0, 7, 1, 0, 20).unwrap(),
        }
    }

    fn sdp(&self, media: &str) -> String {
        format!("v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\n{media}")
    }

    fn plain(&self) -> String {
        let port = self.rtp.local_addr().unwrap().port();
        format!("m=audio {port} RTP/AVP 0\r\n")
    }

    fn secure(&self) -> String {
        let port = self.rtp.local_addr().unwrap().port();
        format!(
            "m=audio {port} RTP/SAVP 0\r\na=crypto:1 AES_256_CM_HMAC_SHA1_80 inline:xx\r\n\
             a=crypto:2 {SUITE} inline:{}|2^31\r\n",
            self.key
        )
    }

    fn message(&self, method: &str, cseq: u32, media: &str) -> String {
        let tag = match self.to_tag.as_str() {
            "" => String::new(),
            tag => format!(";tag={tag}"),
        };
        let body = match media {
            "" => String::new(),
            media => self.sdp(media),
        };
        format!(
            "{method} sip:+15550100@127.0.0.1 SIP/2.0\r\n\
             Via: SIP/2.0/TLS 127.0.0.1:9;branch=z9hG4bK{method}{cseq}{};rport\r\n\
             From: <sip:+15550199@127.0.0.1>;tag=phone\r\nTo: <sip:+15550100@127.0.0.1>{tag}\r\n\
             Call-ID: {}\r\nCSeq: {cseq} {method}\r\nContact: <sip:a@{}>\r\n\
             Content-Length: {}\r\n\r\n{body}",
            self.rtp.local_addr().unwrap().port(),
            self.rtp.local_addr().unwrap().port(),
            self.contact,
            body.len(),
        )
    }

    async fn send(&mut self, message: &str) {
        self.sip.write_all(message.as_bytes()).await.unwrap();
        self.sip.flush().await.unwrap();
    }

    async fn expect(&mut self, start: &str) -> String {
        let mut message = Vec::new();
        let whole = |message: &[u8]| {
            let text = String::from_utf8_lossy(message);
            let Some((head, body)) = text.split_once("\r\n\r\n") else {
                return false;
            };
            header(head, "Content-Length").parse() == Ok(body.len())
        };
        while !whole(&message) {
            let read = timeout(3 * SECOND, self.sip.read_u8()).await;
            message.push(read.expect("a message").unwrap());
        }
        let message = String::from_utf8(message).unwrap();
        assert!(message.starts_with(start), "wanted {start}, got {message}");
        message
    }

    /// Read an answer or offer of the server, and use its key with ours.
    fn take(&mut self, message: &str) {
        self.to_tag = header(message, "To")
            .split("tag=")
            .nth(1)
            .unwrap_or_default()
            .into();
        let media = message.split("m=audio ").nth(1).unwrap();
        let port = media.split(' ').next().unwrap();
        self.media = Some(format!("127.0.0.1:{port}").parse().unwrap());
        assert!(media.starts_with(&format!("{port} RTP/SAVP 0")), "{media}");
        let crypto = media.split("a=crypto:").nth(1).unwrap();
        assert!(crypto[2..].starts_with(SUITE), "{crypto}");
        let key = crypto.split("inline:").nth(1).unwrap();
        let key = key.split("\r\n").next().unwrap();
        if self.their_key != key {
            self.their_key = key.into();
            self.receive = Some(context(key));
        }
        if self.send.is_none() {
            self.send = Some(context(&self.key));
        }
    }

    async fn call(&mut self, server: &SipServer) -> ActiveCall {
        self.send(&self.message("INVITE", 1, &self.secure())).await;
        self.expect("SIP/2.0 100").await;
        let incoming = timeout(SECOND, server.next_call()).await.unwrap().unwrap();
        let call = incoming.accept(echo()).await.unwrap();
        let answer = self.expect("SIP/2.0 200").await;
        assert!(answer.contains("a=crypto:2 "), "{answer}");
        self.take(&answer);
        self.send(&self.message("ACK", 1, "")).await;
        call
    }

    /// Speak, and return how much of what comes back is that.
    async fn echoes(&mut self, level: f32) -> usize {
        let mut heard = 0;
        let mut buf = [0; 1500];
        while self.rtp.try_recv_from(&mut buf).is_ok() {}
        let mut pace = tokio::time::interval(Duration::from_millis(20));
        for index in 0..50 {
            pace.tick().await;
            if index < 25 {
                let packet = self.packetizer.packetize_audio_datagram(&[level; 160]);
                let sent = self.send.as_mut().unwrap().encrypt_rtp(&packet.unwrap());
                let to = self.media.unwrap();
                self.rtp.send_to(&sent.unwrap(), to).await.unwrap();
            }
            while let Ok((len, _)) = self.rtp.try_recv_from(&mut buf) {
                // Under a key given before, right after a change.
                let Ok(plain) = self.receive.as_mut().unwrap().decrypt_rtp(&buf[..len]) else {
                    continue;
                };
                let packet = RtpPacket::parse(&plain).unwrap();
                let same = |byte: &u8| (codec::decode_pcmu_byte(*byte) - level).abs() < 0.03;
                heard += usize::from(packet.payload.iter().all(same));
            }
        }
        heard
    }

    /// RTP packets that arrive within `time`.
    async fn count(&self, time: Duration) -> usize {
        let until = Instant::now() + time;
        let mut buf = [0; 1500];
        let mut count = 0;
        while let Ok(Ok(_)) = tokio::time::timeout_at(until, self.rtp.recv_from(&mut buf)).await {
            count += 1;
        }
        count
    }

    async fn answer(&mut self, request: &str) {
        let copied: String = ["Via", "From", "To", "Call-ID", "CSeq"]
            .iter()
            .map(|name| format!("{name}: {}\r\n", header(request, name)))
            .collect();
        self.send(&format!(
            "SIP/2.0 200 OK\r\n{copied}Content-Length: 0\r\n\r\n"
        ))
        .await;
    }
}

fn header<'a>(message: &'a str, name: &str) -> &'a str {
    message
        .lines()
        .find_map(|line| line.strip_prefix(&format!("{name}: ")))
        .unwrap_or_else(|| panic!("{name} in {message}"))
}

async fn end_of(call: &mut ActiveCall) -> CallReport {
    loop {
        match timeout(5 * SECOND, call.next_event()).await.unwrap() {
            Some(CallEvent::Ended(report)) => return report,
            Some(_) => {}
            None => panic!("no end"),
        }
    }
}

/// Send one message over UDP and return the first line of the answer.
async fn ask_over_udp(server: &SipServer, from: &str, message: &str) -> String {
    let socket = UdpSocket::bind(format!("{from}:0")).await.unwrap();
    let message = message.replace("SIP/2.0/TLS", "SIP/2.0/UDP");
    socket
        .send_to(message.as_bytes(), server.local_addr())
        .await
        .unwrap();
    let mut buf = [0; 4096];
    let received = timeout(SECOND, socket.recv_from(&mut buf)).await;
    let (len, _) = received.expect("an answer").unwrap();
    let answer = String::from_utf8_lossy(&buf[..len]);
    assert!(!answer.contains("a=crypto"), "{answer}");
    answer.lines().next().unwrap().into()
}

#[tokio::test]
async fn an_encrypted_call_from_end_to_end() {
    let server = server(config()).await;
    let mut phone = Phone::new(&server).await;
    phone
        .send(&phone.message("INVITE", 1, &phone.secure()))
        .await;
    phone.expect("SIP/2.0 100").await;
    let incoming = server.next_call().await.unwrap();
    assert_eq!(
        incoming.info().encryption,
        CallEncryption {
            signalling: true,
            media: true
        }
    );
    let mut call = incoming.accept(echo()).await.unwrap();
    let answer = phone.expect("SIP/2.0 200").await;
    let port = server.tls_addr().unwrap().port();
    let contact = header(&answer, "Contact");
    assert!(
        contact.ends_with(&format!("@127.0.0.1:{port};transport=tls>")),
        "{contact}"
    );
    phone.take(&answer);
    phone.send(&phone.message("ACK", 1, "")).await;
    assert!(phone.echoes(0.25).await >= 20);

    // Plain audio, though it comes from the phone itself.
    let before = call.handle().stats();
    let plain = phone.packetizer.packetize_audio_datagram(&[0.5; 160]);
    let plain = plain.unwrap();
    phone
        .rtp
        .send_to(&plain, phone.media.unwrap())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let stats = call.handle().stats();
    assert_eq!(stats.rejected, before.rejected + 1);
    assert_eq!(stats.packets_in, before.packets_in);

    let handle = call.handle();
    tokio::spawn(async move { handle.hangup("done").await });
    let bye = phone.expect("BYE sip:a@").await;
    assert!(header(&bye, "Via").starts_with("SIP/2.0/TLS "), "{bye}");
    phone.answer(&bye).await;
    let report = end_of(&mut call).await;
    assert_eq!(report.answer_proof, Some(AnswerProof::Ack));

    let log = String::from_utf8(LOG.lock().unwrap().clone()).unwrap();
    assert!(log.contains(" answered, Pcmu encrypted"));
    for key in [&phone.key, &phone.their_key] {
        assert!(!log.contains(&key[..12]), "a key in the log");
        let bytes = format!("{:?}", &STANDARD.decode(key).unwrap()[..6]);
        assert!(!log.contains(bytes.trim_end_matches(']')), "a key in bytes");
    }
}

/// SIP over TLS may be bound to another address than SIP over UDP.
#[tokio::test]
async fn a_caller_over_tls_is_told_the_address_of_tls() {
    let mut config = config();
    config.tls.as_mut().unwrap().bind_address = "127.0.0.2:0".into();
    let server = server(config).await;
    let mut phone = Phone::new(&server).await;
    phone
        .send(&phone.message("INVITE", 1, &phone.secure()))
        .await;
    phone.expect("SIP/2.0 100").await;
    let incoming = server.next_call().await.unwrap();
    let mut call = incoming.accept(echo()).await.unwrap();
    let answer = phone.expect("SIP/2.0 200").await;
    let tls = server.tls_addr().unwrap();
    let contact = header(&answer, "Contact");
    assert!(
        contact.ends_with(&format!("@{tls};transport=tls>")),
        "{contact}"
    );
    // The audio stays where its ports are bound.
    assert!(answer.contains("c=IN IP4 127.0.0.1\r\n"), "{answer}");
    phone.take(&answer);
    phone.send(&phone.message("ACK", 1, "")).await;
    assert!(phone.echoes(0.25).await >= 20);

    let handle = call.handle();
    tokio::spawn(async move { handle.hangup("done").await });
    let bye = phone.expect("BYE sip:a@").await;
    let via = header(&bye, "Via");
    assert!(via.starts_with(&format!("SIP/2.0/TLS {tls};")), "{via}");
    phone.answer(&bye).await;
    end_of(&mut call).await;
}

#[tokio::test]
async fn a_required_trunk_gets_no_plain_call() {
    let server = server(TelephonyTransportConfig {
        trunks: vec![TrunkConfig {
            peers: vec!["127.0.0.2".into()],
            encryption: Encryption::Required,
        }],
        ..config()
    })
    .await;
    // The other trunk may do as it likes.
    let free = Phone::new(&server).await;
    let invite = free.message("INVITE", 1, &free.plain());
    let answer = ask_over_udp(&server, "127.0.0.1", &invite).await;
    assert_eq!(answer, "SIP/2.0 100 Trying");
    let incoming = server.next_call().await.unwrap();
    assert!(!incoming.info().encryption.signalling);
    drop(incoming);

    let mut phone = Phone::at(&server, "127.0.0.2").await;
    // Not over UDP, with whatever audio.
    for media in [phone.plain(), phone.secure(), String::new()] {
        let invite = phone.message("INVITE", 1, &media);
        let answer = ask_over_udp(&server, "127.0.0.2", &invite).await;
        assert_eq!(answer, "SIP/2.0 403 Forbidden");
        phone.key = new_key();
        phone.rtp = UdpSocket::bind("127.0.0.2:0").await.unwrap();
    }
    // Over TLS, but with plain audio, or a cipher that nobody has.
    let secure = phone.secure();
    let unknown = secure.replace(SUITE, "F8_128_HMAC_SHA1_80");
    for media in [phone.plain(), unknown] {
        phone.send(&phone.message("INVITE", 1, &media)).await;
        let answer = phone.expect("SIP/2.0 488").await;
        assert!(!answer.contains("m=audio"));
        phone.rtp = UdpSocket::bind("127.0.0.2:0").await.unwrap();
    }
    assert!(timeout(Duration::from_millis(50), server.next_call())
        .await
        .is_err());

    // Both to choose from.
    let both = format!("{}{}", phone.plain(), phone.secure());
    phone.send(&phone.message("INVITE", 1, &both)).await;
    phone.expect("SIP/2.0 100").await;
    let incoming = server.next_call().await.unwrap();
    let _call = incoming.accept(echo()).await.unwrap();
    let answer = phone.expect("SIP/2.0 200").await;
    assert!(answer.contains("m=audio 0 RTP/AVP 0\r\n"), "{answer}");
    let secure = answer.replace("m=audio 0 RTP/AVP 0\r\n", "");
    phone.take(&secure);
    phone.send(&phone.message("ACK", 1, "")).await;
    // The SDP says 127.0.0.1, the phone sends from its other address.
    assert!(phone.echoes(0.25).await >= 15);
}

#[tokio::test]
async fn our_offer_is_encrypted_where_it_must_be() {
    let server = server(TelephonyTransportConfig {
        encryption: Encryption::Required,
        ..config()
    })
    .await;
    for plain_answer in [false, true] {
        let mut phone = Phone::new(&server).await;
        phone.send(&phone.message("INVITE", 1, "")).await;
        phone.expect("SIP/2.0 100").await;
        let incoming = server.next_call().await.unwrap();
        let mut call = incoming.accept(echo()).await.unwrap();
        let offer = phone.expect("SIP/2.0 200").await;
        assert_eq!(offer.matches("a=crypto:").count(), 2, "{offer}");
        phone.take(&offer);
        // Not a packet before it has the key, though the caller is heard.
        let packet = phone.packetizer.packetize_audio_datagram(&[0.1; 160]);
        let packet = packet.unwrap();
        for _ in 0..5 {
            let to = phone.media.unwrap();
            phone.rtp.send_to(&packet, to).await.unwrap();
        }
        assert_eq!(phone.count(Duration::from_millis(200)).await, 0);
        if plain_answer {
            phone.send(&phone.message("ACK", 1, &phone.plain())).await;
            let bye = phone.expect("BYE ").await;
            phone.answer(&bye).await;
            let report = end_of(&mut call).await;
            assert!(matches!(report.cause, EndCause::Failed(_)), "{report:?}");
            assert_eq!(report.stats.packets_out, 0);
        } else {
            let answer = phone.secure().replace("crypto:2", "crypto:1");
            phone.send(&phone.message("ACK", 1, &answer)).await;
            assert!(phone.echoes(0.25).await >= 20);
        }
    }
}

#[tokio::test]
async fn an_encrypted_call_never_becomes_plain() {
    let server = server(config()).await;
    let mut phone = Phone::new(&server).await;
    let _call = phone.call(&server).await;
    assert!(phone.echoes(0.25).await >= 20);
    let their_first_key = phone.their_key.clone();

    // Somebody who knows the call, on the open line.
    let change = phone.message("INVITE", 2, &phone.secure());
    let answer = ask_over_udp(&server, "127.0.0.1", &change).await;
    assert_eq!(answer, "SIP/2.0 403 Forbidden");

    phone
        .send(&phone.message("INVITE", 3, &phone.plain()))
        .await;
    phone.expect("SIP/2.0 488").await;
    assert!(phone.echoes(0.25).await >= 20);

    // The same key again: everything stays, as for a hold or a sign of life.
    let change = phone.message("INVITE", 4, &phone.secure());
    phone.send(&change).await;
    let answer = phone.expect("SIP/2.0 200").await;
    phone.take(&answer);
    assert_eq!(phone.their_key, their_first_key);
    phone.send(&phone.message("ACK", 4, "")).await;
    assert!(phone.echoes(0.25).await >= 20);

    // Another key: ours is new, too.
    phone.key = new_key();
    phone.send = None;
    let change = phone.message("INVITE", 5, &phone.secure());
    phone.send(&change).await;
    let answer = phone.expect("SIP/2.0 200").await;
    phone.take(&answer);
    assert_ne!(phone.their_key, their_first_key);
    phone.send(&phone.message("ACK", 5, "")).await;
    assert!(phone.echoes(0.25).await >= 20);

    // And without an offer, ours has the key that is in use.
    let key = phone.their_key.clone();
    phone.send(&phone.message("INVITE", 6, "")).await;
    let offer = phone.expect("SIP/2.0 200").await;
    phone.take(&offer);
    assert_eq!(phone.their_key, key);
    phone.send(&phone.message("ACK", 6, &phone.secure())).await;
    assert!(phone.echoes(0.25).await >= 20);
}

#[tokio::test]
async fn a_host_can_ask_for_encryption_itself() {
    let server = server(config()).await;
    let options = || AcceptOptions {
        require_encryption: true,
        ..echo()
    };
    let mut phone = Phone::new(&server).await;
    phone
        .send(&phone.message("INVITE", 1, &phone.plain()))
        .await;
    phone.expect("SIP/2.0 100").await;
    let refused = server.next_call().await.unwrap().accept(options()).await;
    assert!(matches!(refused, Err(Error::EncryptionRequired)));
    phone.expect("SIP/2.0 488").await;

    // No offer: ours is encrypted then.
    let mut phone = Phone::new(&server).await;
    phone.send(&phone.message("INVITE", 1, "")).await;
    phone.expect("SIP/2.0 100").await;
    let incoming = server.next_call().await.unwrap();
    let _call = incoming.accept(options()).await.unwrap();
    let offer = phone.expect("SIP/2.0 200").await;
    phone.take(&offer);
}

/// The other side of a phone's Contact.
async fn listener() -> (TcpListener, TlsAcceptor) {
    let (cert, key) = certificate();
    let config = ServerConfig::builder_with_provider(Arc::new(default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from_pem_file(cert).unwrap()],
            PrivateKeyDer::from_pem_file(key).unwrap(),
        )
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    (listener, TlsAcceptor::from(Arc::new(config)))
}

#[tokio::test]
async fn a_caller_that_closed_its_connection_is_called_on() {
    let (listener, acceptor) = listener().await;
    let port = listener.local_addr().unwrap().port();
    // Named as in its certificate, and as not.
    for (host, trusted) in [("127.0.0.1", true), ("localhost", false)] {
        let server = server(config()).await;
        let mut phone = Phone::new(&server).await;
        phone.contact = format!("{host}:{port};transport=tls");
        let mut call = phone.call(&server).await;
        assert!(phone.echoes(0.25).await >= 20);
        phone.sip.shutdown().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        let handle = call.handle();
        tokio::spawn(async move { handle.hangup("done").await });
        let (stream, _): (TcpStream, _) = timeout(3 * SECOND, listener.accept())
            .await
            .expect("a connection")
            .unwrap();
        let accepted = acceptor.accept(stream).await;
        if trusted {
            phone.sip = Box::new(accepted.unwrap());
            let bye = phone.expect("BYE sip:a@").await;
            phone.answer(&bye).await;
        } else if let Ok(mut stream) = accepted {
            // Whoever this is learns nothing.
            let mut buf = [0; 100];
            let read = timeout(3 * SECOND, stream.read(&mut buf)).await.unwrap();
            assert!(!matches!(read, Ok(1..)));
        }
        end_of(&mut call).await;
    }
}

#[tokio::test]
async fn tls_is_for_peers_that_are_allowed() {
    let server = server(TelephonyTransportConfig {
        allowed_peers: vec!["127.0.0.2".into()],
        ..config()
    })
    .await;
    let mut stream = TcpStream::connect(server.tls_addr().unwrap())
        .await
        .unwrap();
    let _ = stream.write_all(&[0x16, 3, 1, 0, 5, 1, 0, 0, 1, 0]).await;
    let mut buf = [0; 100];
    let read = timeout(SECOND, stream.read(&mut buf)).await.unwrap();
    assert!(!matches!(read, Ok(1..)), "{read:?}");

    // A connection that is kept alive, and one that talks nonsense.
    let mut phone = Phone::at(&server, "127.0.0.2").await;
    phone.sip.write_all(b"\r\n\r\n").await.unwrap();
    let mut pong = [0; 2];
    timeout(SECOND, phone.sip.read_exact(&mut pong))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&pong, b"\r\n");
    phone.send("x\r\nContent-Length: -1\r\n\r\n").await;
    let read = timeout(SECOND, phone.sip.read(&mut buf)).await.unwrap();
    assert!(!matches!(read, Ok(1..)));
}

#[test]
fn encryption_cannot_be_required_without_tls() {
    let config = |encryption, trunks| TelephonyTransportConfig {
        encryption,
        trunks,
        ..Default::default()
    };
    let trunk = |peers: &[&str]| TrunkConfig {
        peers: peers.iter().map(|peer| peer.to_string()).collect(),
        encryption: Encryption::Required,
    };
    assert!(config(Encryption::Required, vec![]).validate().is_err());
    let trunks = vec![trunk(&["192.0.2.1"])];
    assert!(config(Encryption::Optional, trunks).validate().is_err());
    let tls = Some(SipTlsConfig::new("a.pem", "a.key"));
    for (trunks, valid) in [
        (vec![trunk(&["192.0.2.1", "198.51.100.0/24"])], true),
        (vec![trunk(&[])], false),
        (vec![trunk(&["carrier"])], false),
    ] {
        let config = TelephonyTransportConfig {
            tls: tls.clone(),
            ..config(Encryption::Optional, trunks)
        };
        assert_eq!(config.validate().is_ok(), valid);
    }
}
