//! A client that offers what the server refuses costs the server nothing that
//! lasts, however often it does, and neither does one that visits it. Of a connection that is dropped but not
//! closed no file and no thread is left, but the tasks that webrtc-rs runs for
//! it are, with the memory they hold. So the tests count the tasks of their
//! runtime, on which the server runs too.

use std::sync::Arc;
use std::time::{Duration, Instant};

use remotemedia_core::manifest::Manifest;
use remotemedia_core::transport::{ExecutorConfig, PipelineExecutor};
use remotemedia_types::CopyPolicy;
use serde_json::json;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;

use crate::config::WebRtcTransportConfig;
use crate::generated::webrtc::{
    signaling_request::Request, signaling_response::Response,
    web_rtc_signaling_client::WebRtcSignalingClient,
    web_rtc_signaling_server::WebRtcSignalingServer, AnnounceRequest, AnswerRequest,
    GetPeersRequest, HealthCheckRequest, OfferRequest, SignalingRequest, SignalingResponse,
};
use crate::signaling::grpc::WebRtcSignalingService;

/// Passes for an SDP until the connection reads it: no ICE credentials and no
/// fingerprint.
const REFUSED: &str = "v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n\
                       m=audio 9 UDP/TLS/RTP/SAVPF 111\r\n";
const REFUSALS: usize = 20;

/// What a browser offers for a data channel. No client is behind it.
const OFFER: &str = "v=0\r\no=- 1 1 IN IP4 0.0.0.0\r\ns=-\r\nt=0 0\r\na=group:BUNDLE 0\r\n\
                     m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\nc=IN IP4 0.0.0.0\r\n\
                     a=ice-ufrag:absent\r\na=ice-pwd:absentabsentabsentabsent\r\n\
                     a=fingerprint:sha-256 00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:\
                     00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00\r\n\
                     a=setup:actpass\r\na=mid:0\r\na=sctp-port:5000\r\n";

fn echo() -> (Arc<PipelineExecutor>, Arc<Manifest>) {
    let manifest = serde_json::from_value(json!({
        "version": "v1",
        "metadata": { "name": "echo" },
        "nodes": [{ "id": "echo", "node_type": "PassThrough" }],
        "connections": []
    }))
    .unwrap();
    let executor = PipelineExecutor::with_config(ExecutorConfig {
        transport_materialization_policy: CopyPolicy::AllowCopies,
        ..Default::default()
    })
    .unwrap();
    (Arc::new(executor), Arc::new(manifest))
}

fn config(room: Option<&str>) -> Arc<WebRtcTransportConfig> {
    Arc::new(WebRtcTransportConfig {
        stun_servers: Vec::new(),
        turn_servers: Vec::new(),
        shared_session_key: room.map(str::to_string),
        ..Default::default()
    })
}

fn tasks() -> usize {
    tokio::runtime::Handle::current()
        .metrics()
        .num_alive_tasks()
}

/// The tasks that are left after a first refusal: what the server keeps.
async fn tasks_at_rest() -> usize {
    tokio::time::sleep(Duration::from_secs(1)).await;
    tasks()
}

/// Not one task is left.
async fn returns_to(before: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while tasks() > before {
        assert!(
            Instant::now() < deadline,
            "{before} tasks ran before, {} run 10 s after",
            tasks()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// One client on one socket, which a refusal does not end.
#[cfg(feature = "ws-signaling")]
struct Guest {
    socket: tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    served: tokio::task::JoinHandle<()>,
    asked: usize,
}

#[cfg(feature = "ws-signaling")]
impl Guest {
    /// Connect to a server with `state` and announce the peer `guest`.
    async fn announced(state: Arc<crate::signaling::websocket::SharedState>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let served = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            crate::signaling::websocket::handle_connection(stream, state)
                .await
                .unwrap();
        });
        let (socket, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        let mut guest = Self {
            socket,
            served,
            asked: 0,
        };
        let announce = json!({"peer_id": "guest", "capabilities": ["audio"]});
        let id = guest.ask("peer.announce", announce).await;
        let announced = guest.reply(id).await;
        assert!(announced["error"].is_null(), "{announced}");
        guest
    }

    async fn ask(&mut self, method: &str, params: serde_json::Value) -> usize {
        use futures::SinkExt;
        self.asked += 1;
        let request =
            json!({"jsonrpc": "2.0", "id": self.asked, "method": method, "params": params});
        let message = tokio_tungstenite::tungstenite::Message::Text(request.to_string());
        self.socket.send(message).await.unwrap();
        self.asked
    }

    async fn ask_with(&mut self, sdp: &str) -> usize {
        let offer = json!({"from": "guest", "to": "remotemedia-server", "sdp": sdp});
        self.ask("peer.offer", offer).await
    }

    async fn reply(&mut self, id: usize) -> serde_json::Value {
        use futures::StreamExt;
        loop {
            let message = tokio::time::timeout(Duration::from_secs(10), self.socket.next());
            let message = message.await.unwrap().unwrap().unwrap();
            if let tokio_tungstenite::tungstenite::Message::Text(text) = message {
                let reply: serde_json::Value = serde_json::from_str(&text).unwrap();
                if reply["id"] == json!(id) {
                    return reply;
                }
            }
        }
    }

    async fn is_refused(&mut self) {
        let id = self.ask_with(REFUSED).await;
        let refused = self.reply(id).await;
        let reason = refused["error"]["message"].as_str().unwrap();
        assert!(reason.contains("remote description"), "{refused}");
    }

    async fn leave(self) {
        drop(self.socket);
        self.served.await.unwrap();
    }
}

#[cfg(feature = "ws-signaling")]
async fn refused_on_one_websocket(room: Option<&str>) {
    let (executor, manifest) = echo();
    let state = crate::signaling::websocket::SharedState::new(config(room), executor, manifest);
    let mut guest = Guest::announced(Arc::new(state)).await;
    guest.is_refused().await;
    let before = tasks_at_rest().await;
    for _ in 0..REFUSALS {
        guest.is_refused().await;
    }
    returns_to(before).await;
    guest.leave().await;
}

/// A client that offers again does not wait for its earlier peer to leave. So
/// the second offer is sent before the first is answered: the server reads it
/// as soon as it is done with the first. Whether the earlier peer is gone by
/// then is up to the scheduler, so one round proves little.
#[cfg(feature = "ws-signaling")]
async fn offered_again_at_once(first: &str, room: Option<&str>) {
    use crate::signaling::websocket::{SharedState, WebRtcEventBridge};
    use remotemedia_core::transport::data::{participant::role, Participant, TransportData};
    use remotemedia_types::RuntimeData;

    let (executor, manifest) = echo();
    let (events_tx, mut events) = tokio::sync::mpsc::channel(64);
    let host = Arc::clone(&executor);
    let state = Arc::new(SharedState::new_with_events(
        config(room),
        host,
        manifest,
        Some(events_tx),
    ));
    let mut guest = Guest::announced(Arc::clone(&state)).await;
    let first = guest.ask_with(first).await;
    let again = guest.ask_with(OFFER).await;
    guest.reply(first).await;
    let answered = guest.reply(again).await;
    assert!(answered["error"].is_null(), "{answered}");

    // Whatever the first peer still had to do is done.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let peer = state.server_peers.read().await["guest"].clone();
    let session = peer.session_id().await.unwrap();
    let other = Participant::new("other", role::CLIENT);
    let other = executor
        .join_session(&session, other)
        .await
        .expect("the session of the answered offer is open");
    let hello = TransportData::new(RuntimeData::Text("hello".into()));
    other.send(hello).await.unwrap();
    let output = async {
        loop {
            if let WebRtcEventBridge::PipelineOutput { peer_id, data, .. } =
                events.recv().await.unwrap()
            {
                return (peer_id, data);
            }
        }
    };
    let (peer_id, data) = tokio::time::timeout(Duration::from_secs(5), output)
        .await
        .expect("the peer is sent what its session puts out");
    assert_eq!(peer_id, "guest");
    assert!(matches!(data, RuntimeData::Text(text) if text == "hello"));
    guest.leave().await;
}

/// Clients that each come once, under an id of their own, and to a room of
/// their own when `rooms`: they join, are answered and hang up.
#[cfg(feature = "ws-signaling")]
async fn visitors(rooms: bool) {
    use crate::peer_client::{PeerClient, PeerClientOptions, PeerEvent};
    use crate::signaling::websocket::{handle_connection, SharedState};
    use remotemedia_types::RuntimeData;

    let (executor, manifest) = echo();
    let state = Arc::new(SharedState::new(config(None), executor, manifest));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::spawn(handle_connection(stream, Arc::clone(&state)));
        }
    });
    let visit = async |room: usize| {
        let url = if rooms {
            format!("{url}?room={room}")
        } else {
            url.clone()
        };
        let mut client = PeerClient::connect(&url, PeerClientOptions::default())
            .await
            .unwrap();
        let answered = async {
            loop {
                match client.next_event().await.expect("the client is connected") {
                    PeerEvent::DataChannelOpen => {
                        let hello = RuntimeData::Text("hello".into());
                        client.send_data(&hello).await.unwrap();
                    }
                    PeerEvent::Data { .. } => break,
                    _ => {}
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(20), answered)
            .await
            .expect("the client is answered");
        client.close().await.unwrap();
    };
    visit(0).await;
    // A closed connection's own tasks take a second or two.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let before = tasks();
    for room in 1..=4 {
        visit(room).await;
    }
    returns_to(before).await;
    server.abort();
}

#[cfg(feature = "ws-signaling")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn visitors_leave_nothing_running() {
    visitors(false).await;
}

#[cfg(feature = "ws-signaling")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn visitors_of_rooms_that_ended_leave_nothing_running() {
    visitors(true).await;
}

#[cfg(feature = "ws-signaling")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_refused_and_offering_again_at_once_is_served() {
    offered_again_at_once(REFUSED, None).await;
}

#[cfg(feature = "ws-signaling")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_refused_in_a_room_and_offering_again_at_once_is_served() {
    offered_again_at_once(REFUSED, Some("room")).await;
}

#[cfg(feature = "ws-signaling")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_answered_and_offering_again_at_once_is_served() {
    offered_again_at_once(OFFER, None).await;
}

#[cfg(feature = "ws-signaling")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_answered_in_a_room_and_offering_again_at_once_is_served() {
    offered_again_at_once(OFFER, Some("room")).await;
}

#[cfg(feature = "ws-signaling")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offers_refused_over_websocket_leave_nothing_running() {
    refused_on_one_websocket(None).await;
}

#[cfg(feature = "ws-signaling")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offers_refused_in_a_room_leave_nothing_running() {
    refused_on_one_websocket(Some("room")).await;
}

type GrpcClient = WebRtcSignalingClient<tonic::transport::Channel>;

async fn grpc_server() -> (GrpcClient, tokio::task::JoinHandle<()>) {
    let (executor, manifest) = echo();
    let service = WebRtcSignalingService::new(config(None), executor, manifest);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tonic::transport::Server::builder()
        .add_service(WebRtcSignalingServer::new(service))
        .serve_with_incoming(TcpListenerStream::new(listener));
    let server = tokio::spawn(async move { server.await.unwrap() });
    let client = WebRtcSignalingClient::connect(url).await.unwrap();
    (client, server)
}

/// The client gets the first refusal as the status of its stream, but the
/// server goes on to read what the client sends on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offers_refused_over_grpc_leave_nothing_running() {
    let (client, server) = grpc_server().await;

    let refused = async |offers: usize| {
        let mut client = client.clone();
        let mut requests = vec![Request::Announce(AnnounceRequest {
            peer_id: "guest".into(),
            ..Default::default()
        })];
        requests.extend((0..offers).map(|_| {
            Request::Offer(OfferRequest {
                to_peer_id: "remotemedia-server".into(),
                sdp: REFUSED.into(),
                r#type: "offer".into(),
            })
        }));
        let requests = requests.into_iter().map(|request| SignalingRequest {
            request_id: "request".into(),
            request: Some(request),
        });
        let stream = client.signal(futures::stream::iter(requests.collect::<Vec<_>>()));
        let mut replies = stream.await.unwrap().into_inner();
        let work = async {
            let status = loop {
                match replies.message().await {
                    Ok(reply) => assert!(reply.is_some(), "ended without a refusal"),
                    Err(status) => break status,
                }
            };
            assert!(status.message().contains("remote description"), "{status}");
            // The peer is gone once the server has read all its requests.
            while client
                .get_peers(GetPeersRequest::default())
                .await
                .unwrap()
                .into_inner()
                .peers
                .iter()
                .any(|peer| peer.peer_id == "guest")
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(20), work)
            .await
            .expect("the offers are refused");
    };
    refused(1).await;
    let before = tasks_at_rest().await;
    refused(REFUSALS).await;
    returns_to(before).await;
    server.abort();
}

/// What the server reports of the offers it holds.
async fn pending_offers(client: &GrpcClient) -> u64 {
    let mut client = client.clone();
    let health = client.health_check(HealthCheckRequest::default());
    let metrics = health.await.unwrap().into_inner().metrics;
    let metrics: serde_json::Value = serde_json::from_str(&metrics).unwrap();
    metrics["pending_offers"].as_u64().unwrap()
}

/// A peer on its own signalling stream.
struct GrpcPeer {
    requests: tokio::sync::mpsc::Sender<SignalingRequest>,
    replies: tonic::Streaming<SignalingResponse>,
}

impl GrpcPeer {
    async fn announced(client: &GrpcClient, id: &str) -> Self {
        let (requests, rx) = tokio::sync::mpsc::channel(8);
        let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        let announce = SignalingRequest {
            request_id: "request".into(),
            request: Some(Request::Announce(AnnounceRequest {
                peer_id: id.into(),
                ..Default::default()
            })),
        };
        requests.send(announce).await.unwrap();
        let replies = client.clone().signal(stream).await.unwrap().into_inner();
        let mut peer = Self { requests, replies };
        peer.acknowledged().await;
        peer
    }

    async fn ask(&self, request: Request) {
        let request = SignalingRequest {
            request_id: "request".into(),
            request: Some(request),
        };
        self.requests.send(request).await.unwrap();
    }

    async fn offer(&self, to: &str, sdp: &str) {
        self.ask(Request::Offer(OfferRequest {
            to_peer_id: to.into(),
            sdp: sdp.into(),
            r#type: "offer".into(),
        }))
        .await;
    }

    async fn acknowledged(&mut self) {
        let acknowledged = async {
            loop {
                let reply = self.replies.message().await.unwrap().unwrap();
                if let Some(Response::Ack(_)) = reply.response {
                    return;
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(10), acknowledged)
            .await
            .expect("the request is acknowledged");
    }

    /// A refusal is the last a client reads on its stream.
    async fn refused(mut self) {
        let refused = async { while self.replies.message().await.is_ok() {} };
        tokio::time::timeout(Duration::from_secs(10), refused)
            .await
            .expect("the request is refused");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_offer_over_grpc_is_held_no_longer_than_it_can_be_answered() {
    let (client, server) = grpc_server().await;
    let mut guest = GrpcPeer::announced(&client, "guest").await;
    guest.offer("remotemedia-server", OFFER).await;
    guest.acknowledged().await;
    assert_eq!(pending_offers(&client).await, 0, "answered by the server");
    guest.offer("remotemedia-server", REFUSED).await;
    guest.refused().await;
    assert_eq!(pending_offers(&client).await, 0, "refused by the server");

    let nobody = GrpcPeer::announced(&client, "lost").await;
    nobody.offer("nobody", OFFER).await;
    nobody.refused().await;
    assert_eq!(pending_offers(&client).await, 0, "offered to nobody");

    let mut alice = GrpcPeer::announced(&client, "alice").await;
    let mut bob = GrpcPeer::announced(&client, "bob").await;
    alice.offer("bob", OFFER).await;
    alice.acknowledged().await;
    assert_eq!(pending_offers(&client).await, 1, "bob has yet to answer");
    // Offers are told apart by the second.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    alice.offer("bob", OFFER).await;
    alice.acknowledged().await;
    assert_eq!(pending_offers(&client).await, 1, "replaced by a later one");
    bob.ask(Request::Answer(AnswerRequest {
        to_peer_id: "alice".into(),
        sdp: "v=0".into(),
        r#type: "answer".into(),
    }))
    .await;
    bob.acknowledged().await;
    assert_eq!(pending_offers(&client).await, 0, "answered by bob");

    // Either side can go without an answer.
    for alice_goes in [true, false] {
        alice.offer("bob", OFFER).await;
        alice.acknowledged().await;
        assert_eq!(pending_offers(&client).await, 1);
        let gone = if alice_goes { &mut alice } else { &mut bob };
        let id = if alice_goes { "alice" } else { "bob" };
        // Dropping the stream ends it.
        let (closed, _) = tokio::sync::mpsc::channel(1);
        gone.requests = closed;
        let deadline = Instant::now() + Duration::from_secs(10);
        while pending_offers(&client).await != 0 {
            assert!(Instant::now() < deadline, "{id} left, its offer did not");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        if alice_goes {
            alice = GrpcPeer::announced(&client, "alice").await;
        }
    }
    server.abort();
}
