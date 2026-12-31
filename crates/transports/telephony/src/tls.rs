//! SIP over TLS (RFC 3261, section 18; RFC 5630): the listener, the
//! connections, and where one message ends and the next begins.

use crate::{Error, Result, SipTlsConfig};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch, Semaphore};
use tokio::time::Instant;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tracing::{debug, info, warn};

/// Port of `sips:` and `transport=tls` addresses that name none.
pub(crate) const DEFAULT_PORT: u16 = 5061;
const MAX_CONNECTIONS: usize = 1_000;
/// For the handshake, and for connecting.
const SETUP_TIME: Duration = Duration::from_secs(10);
/// A new connection is for sending something.
const FIRST_MESSAGE_TIME: Duration = Duration::from_secs(30);
/// How long the other side may take to accept what we write.
const WRITE_TIME: Duration = Duration::from_secs(10);
/// Messages waiting to be written; beyond it they are dropped, as a lost
/// datagram would be.
const MAX_OUTGOING: usize = 256;
const MAX_MESSAGE: usize = 65_536;
/// How often the certificate files are looked at.
const RELOAD_TIME: Duration = Duration::from_secs(60);
/// Calls can be silent for an hour, and what is between us and the caller
/// forgets connections sooner.
const KEEPALIVE_TIME: Duration = Duration::from_secs(30);

/// A connection of a caller, or to one. It closes with its other end, or
/// with the server.
pub(crate) struct Connection {
    pub peer: SocketAddr,
    outgoing: mpsc::Sender<Arc<str>>,
}

impl Connection {
    fn new(peer: SocketAddr) -> (Arc<Self>, mpsc::Receiver<Arc<str>>) {
        let (outgoing, queue) = mpsc::channel(MAX_OUTGOING);
        (Arc::new(Self { peer, outgoing }), queue)
    }

    /// Hand a message to the connection. False if it is closed or stuck.
    pub fn send(&self, message: &str) -> bool {
        self.outgoing.try_send(message.into()).is_ok()
    }

    /// Resolves when it has closed.
    pub async fn closed(&self) {
        self.outgoing.closed().await;
    }
}

/// A message and the connection it came on.
pub(crate) type Received = (Vec<u8>, Arc<Connection>);

pub(crate) struct TlsEndpoint {
    config: SipTlsConfig,
    /// The certificate at the start.
    files: Files,
    server: Arc<ServerConfig>,
    listener: TcpListener,
    pub local_addr: SocketAddr,
    client: TlsConnector,
    received: mpsc::Sender<Received>,
    stopped: watch::Receiver<bool>,
}

impl TlsEndpoint {
    pub async fn bind(
        config: &SipTlsConfig,
        received: mpsc::Sender<Received>,
        stopped: watch::Receiver<bool>,
    ) -> Result<Self> {
        let files = Files::read(config)?;
        let server = files.server_config()?;
        let listener = TcpListener::bind(&config.bind_address).await?;
        Ok(Self {
            local_addr: listener.local_addr()?,
            listener,
            client: client(config)?,
            config: config.clone(),
            files,
            server,
            received,
            stopped,
        })
    }

    /// Take connections of the peers `allowed` until the server stops.
    pub async fn accept_loop(
        self: Arc<Self>,
        allowed: impl Fn(SocketAddr) -> bool + Send + 'static,
    ) {
        let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
        let mut files = self.files.clone();
        let mut acceptor = TlsAcceptor::from(Arc::clone(&self.server));
        let mut reload = tokio::time::interval(RELOAD_TIME);
        reload.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut stopped = self.stopped.clone();
        loop {
            tokio::select! {
                biased;
                _ = until_stopped(&mut stopped) => return,
                _ = reload.tick() => match self.reload(&files) {
                    Ok(Some((new, config))) => {
                        info!("SIP TLS certificate renewed");
                        files = new;
                        acceptor = TlsAcceptor::from(config);
                    }
                    Ok(None) => {}
                    Err(error) => warn!("the old TLS certificate stays: {error}"),
                },
                accepted = self.listener.accept() => {
                    let (stream, peer) = match accepted {
                        Ok(accepted) => accepted,
                        Err(error) => {
                            // Out of file handles, most likely: let some go.
                            warn!("SIP TLS accept: {error}");
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            continue;
                        }
                    };
                    if !allowed(peer) {
                        debug!("TLS connection of {peer} refused");
                        continue;
                    }
                    let Ok(slot) = Arc::clone(&slots).try_acquire_owned() else {
                        warn!("too many TLS connections, {peer} refused");
                        continue;
                    };
                    let (endpoint, acceptor) = (Arc::clone(&self), acceptor.clone());
                    tokio::spawn(async move {
                        let _slot = slot;
                        endpoint.serve(acceptor, stream, peer).await;
                    });
                }
            }
        }
    }

    fn reload(&self, current: &Files) -> Result<Option<(Files, Arc<ServerConfig>)>> {
        let files = Files::read(&self.config)?;
        if *current == files {
            return Ok(None);
        }
        let config = files.server_config()?;
        Ok(Some((files, config)))
    }

    async fn serve(&self, acceptor: TlsAcceptor, stream: TcpStream, peer: SocketAddr) {
        keep_alive(&stream);
        let stream = match tokio::time::timeout(SETUP_TIME, acceptor.accept(stream)).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(error)) => return debug!("TLS handshake with {peer}: {error}"),
            Err(_) => return debug!("TLS handshake with {peer} took too long"),
        };
        let (connection, outgoing) = Connection::new(peer);
        let first = Some(Instant::now() + FIRST_MESSAGE_TIME);
        self.run(stream, connection, outgoing, first).await;
    }

    /// Connect to a caller whose connection is gone. Its certificate must be
    /// for `host`.
    pub async fn connect(self: &Arc<Self>, to: SocketAddr, host: &str) -> Result<Arc<Connection>> {
        let name = ServerName::try_from(host.to_string())
            .map_err(|_| Error::Sip(format!("{host:?} is no name for TLS")))?;
        let connecting = async {
            let stream = TcpStream::connect(to).await?;
            keep_alive(&stream);
            self.client.connect(name, stream).await
        };
        let stream = tokio::time::timeout(SETUP_TIME, connecting)
            .await
            .map_err(|_| Error::Sip(format!("no TLS connection to {to} in time")))??;
        let (connection, outgoing) = Connection::new(to);
        let (endpoint, running) = (Arc::clone(self), Arc::clone(&connection));
        tokio::spawn(async move { endpoint.run(stream, running, outgoing, None).await });
        Ok(connection)
    }

    /// Carry messages both ways until either side closes. Without a message
    /// by `first` the connection is closed.
    async fn run<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        mut stream: S,
        connection: Arc<Connection>,
        mut outgoing: mpsc::Receiver<Arc<str>>,
        mut first: Option<Instant>,
    ) {
        let peer = connection.peer;
        let mut stopped = self.stopped.clone();
        let mut splitter = Splitter::default();
        let mut chunk = vec![0; 8_192];
        loop {
            let too_late = async {
                match first {
                    Some(first) => tokio::time::sleep_until(first).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = until_stopped(&mut stopped) => {
                    while let Ok(message) = outgoing.try_recv() {
                        if !write(&mut stream, &message).await {
                            return;
                        }
                    }
                    break;
                }
                _ = too_late => break,
                Some(message) = outgoing.recv() => {
                    if !write(&mut stream, &message).await {
                        return debug!("TLS connection of {peer}: write failed");
                    }
                }
                read = stream.read(&mut chunk) => {
                    match read {
                        Ok(1..) => {}
                        Ok(_) => break,
                        Err(error) => return debug!("TLS connection of {peer}: {error}"),
                    }
                    splitter.push(&chunk[..read.unwrap_or_default()]);
                    loop {
                        match splitter.next() {
                            Ok(Some(message)) => {
                                first = None;
                                let message = (message, Arc::clone(&connection));
                                if self.received.send(message).await.is_err() {
                                    return;
                                }
                            }
                            Ok(None) => break,
                            // The next message cannot be found any more.
                            Err(error) => return warn!("TLS connection of {peer}: {error}"),
                        }
                    }
                }
            }
        }
        let _ = tokio::time::timeout(Duration::from_secs(1), stream.shutdown()).await;
    }
}

async fn write<S: AsyncWrite + Unpin>(stream: &mut S, message: &str) -> bool {
    let writing = async {
        stream.write_all(message.as_bytes()).await?;
        stream.flush().await
    };
    matches!(tokio::time::timeout(WRITE_TIME, writing).await, Ok(Ok(())))
}

async fn until_stopped(stopped: &mut watch::Receiver<bool>) {
    let _ = stopped.wait_for(|stopped| *stopped).await;
}

fn keep_alive(stream: &TcpStream) {
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(KEEPALIVE_TIME)
        .with_interval(KEEPALIVE_TIME);
    let kept = socket2::SockRef::from(stream).set_tcp_keepalive(&keepalive);
    if let Err(error) = kept.and_then(|()| stream.set_nodelay(true)) {
        debug!("TCP options: {error}");
    }
}

/// The certificate and its key as they are on disk.
#[derive(Clone, PartialEq, Eq)]
struct Files {
    cert: Vec<u8>,
    key: Vec<u8>,
}

impl Files {
    fn read(config: &SipTlsConfig) -> Result<Self> {
        Ok(Self {
            cert: read(&config.cert_path)?,
            key: read(&config.key_path)?,
        })
    }

    fn server_config(&self) -> Result<Arc<ServerConfig>> {
        let certs = certificates(&self.cert)?;
        // Without the parser's words, which may quote the file.
        let key = PrivateKeyDer::from_pem_slice(&self.key)
            .map_err(|_| Error::InvalidConfig("no private key in the TLS key file".into()))?;
        let config = ServerConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .and_then(|builder| builder.with_no_client_auth().with_single_cert(certs, key))
            .map_err(|error| Error::InvalidConfig(format!("TLS certificate: {error}")))?;
        Ok(Arc::new(config))
    }
}

fn read(path: &str) -> Result<Vec<u8>> {
    std::fs::read(path).map_err(|error| Error::InvalidConfig(format!("TLS file {path}: {error}")))
}

fn certificates(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>> {
    let certs: std::result::Result<Vec<_>, _> = CertificateDer::pem_slice_iter(pem).collect();
    certs
        .ok()
        .filter(|certs| !certs.is_empty())
        .ok_or_else(|| Error::InvalidConfig("no certificate in the TLS certificate file".into()))
}

/// The cryptography the rest of the workspace is built with.
fn provider() -> Arc<CryptoProvider> {
    // Deprecated for want of post-quantum key exchange, which phone carriers
    // do not offer; the alternative is another native library to build.
    #[allow(deprecated)]
    Arc::new(rustls::crypto::ring::default_provider())
}

fn client(config: &SipTlsConfig) -> Result<TlsConnector> {
    let mut roots = RootCertStore::empty();
    match &config.ca_path {
        Some(path) => {
            for cert in certificates(&read(path)?)? {
                roots
                    .add(cert)
                    .map_err(|error| Error::InvalidConfig(format!("TLS CA {path}: {error}")))?;
            }
        }
        None => roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
    }
    let config = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(|error| Error::InvalidConfig(format!("TLS: {error}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(config)))
}

/// Finds the messages in what comes from a connection.
#[derive(Default)]
struct Splitter {
    buffer: Vec<u8>,
    /// No header ends before here.
    searched: usize,
}

impl Splitter {
    fn push(&mut self, bytes: &[u8]) {
        self.buffer.extend_from_slice(bytes);
    }

    /// The next whole message, or a double line end by itself, which is a
    /// keep-alive (RFC 5626).
    fn next(&mut self) -> Result<Option<Vec<u8>>> {
        if self.buffer.starts_with(b"\r\n\r\n") {
            return Ok(Some(self.take(4)));
        }
        if self.buffer.starts_with(b"\r\n") {
            // Half a keep-alive, or a stray line end before a message.
            if self.buffer.len() < 4 && b"\r\n\r\n".starts_with(&self.buffer) {
                return Ok(None);
            }
            self.take(2);
        }
        let end = self.buffer[self.searched..]
            .windows(4)
            .position(|bytes| bytes == b"\r\n\r\n")
            .map(|at| self.searched + at + 4);
        let Some(end) = end else {
            self.searched = self.buffer.len().saturating_sub(3);
            return match self.buffer.len() {
                0..=MAX_MESSAGE => Ok(None),
                _ => Err(Error::Sip("message too long".into())),
            };
        };
        let length = content_length(&self.buffer[..end])?;
        if length > MAX_MESSAGE {
            return Err(Error::Sip("message too long".into()));
        }
        Ok((self.buffer.len() >= end + length).then(|| self.take(end + length)))
    }

    fn take(&mut self, length: usize) -> Vec<u8> {
        self.searched = 0;
        let rest = self.buffer.split_off(length);
        std::mem::replace(&mut self.buffer, rest)
    }
}

/// A connection needs the header; a message without it is taken to have no
/// body.
fn content_length(head: &[u8]) -> Result<usize> {
    let head = String::from_utf8_lossy(head);
    let length = head.lines().skip(1).find_map(|line| {
        let (name, value) = line.split_once(':')?;
        let name = name.trim();
        (name.eq_ignore_ascii_case("content-length") || name.eq_ignore_ascii_case("l"))
            .then(|| value.trim().parse())
    });
    length
        .unwrap_or(Ok(0))
        .map_err(|_| Error::Sip("invalid Content-Length".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_messages_however_they_arrive() {
        let invite = b"INVITE sip:a SIP/2.0\r\nVia: x\r\nContent-Length: 6\r\n\r\nv=0\r\n\r";
        let ack = b"ACK sip:a SIP/2.0\r\nl : 0\r\n\r\n";
        let bare = b"BYE sip:a SIP/2.0\r\nVia: x\r\n\r\n";
        let keep_alive = b"\r\n\r\n";
        let messages: [&[u8]; 6] = [invite, keep_alive, ack, bare, keep_alive, invite];
        let all = messages.concat();
        for size in [1, 2, 3, 5, 7, 64, all.len()] {
            let mut splitter = Splitter::default();
            let mut found = Vec::new();
            for chunk in all.chunks(size) {
                splitter.push(chunk);
                while let Some(message) = splitter.next().unwrap() {
                    found.push(message);
                }
            }
            assert_eq!(found, messages, "in pieces of {size}");
        }
        // A stray line end between messages.
        let mut splitter = Splitter::default();
        splitter.push(b"\r\nACK sip:a SIP/2.0\r\nl : 0\r\n\r\n");
        assert_eq!(splitter.next().unwrap().unwrap(), ack);
    }

    #[test]
    fn a_stream_without_end_is_given_up() {
        for head in [
            "x".repeat(70_000),
            "a\r\nContent-Length: 70000\r\n\r\n".into(),
        ] {
            let mut splitter = Splitter::default();
            splitter.push(head.as_bytes());
            assert!(splitter.next().is_err());
        }
        for length in ["-1", "x", "99999999999999999999999"] {
            let mut splitter = Splitter::default();
            splitter.push(format!("a\r\nContent-Length: {length}\r\n\r\n").as_bytes());
            assert!(splitter.next().is_err(), "{length}");
        }
    }

    #[tokio::test]
    async fn a_renewed_certificate_is_taken_and_a_broken_one_is_not() {
        let dir = std::env::temp_dir().join(format!("sip-tls-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = |name: &str| dir.join(name).to_str().unwrap().to_string();
        let renew = || {
            let made = rcgen::generate_simple_self_signed(vec!["sip.example".into()]).unwrap();
            std::fs::write(path("cert"), made.cert.pem()).unwrap();
            std::fs::write(path("key"), made.key_pair.serialize_pem()).unwrap();
        };
        renew();
        let config = SipTlsConfig {
            bind_address: "127.0.0.1:0".into(),
            ..SipTlsConfig::new(path("cert"), path("key"))
        };
        let (received, _messages) = mpsc::channel(1);
        let (_stop, stopped) = watch::channel(false);
        let endpoint = TlsEndpoint::bind(&config, received.clone(), stopped.clone())
            .await
            .unwrap();
        let files = endpoint.files.clone();
        assert!(endpoint.reload(&files).unwrap().is_none());
        renew();
        assert!(endpoint.reload(&files).unwrap().is_some());

        let secret = std::fs::read_to_string(path("key")).unwrap();
        for broken in ["", &secret.replace('A', "!"), &secret[..80]] {
            std::fs::write(path("key"), broken).unwrap();
            let error = endpoint.reload(&files).err().unwrap().to_string();
            assert!(error.contains("private key"), "{error}");
            assert!(!error.contains(&secret[40..60]));
            let bound = TlsEndpoint::bind(&config, received.clone(), stopped.clone()).await;
            assert!(bound.is_err());
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
