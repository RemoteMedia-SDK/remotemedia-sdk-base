//! A client that offers what the server refuses costs the server nothing that
//! lasts, however often it does. Of a connection that is dropped but not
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

use crate::config::WebRtcTransportConfig;

/// Passes for an SDP until the connection reads it: no ICE credentials and no
/// fingerprint.
const REFUSED: &str = "v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n\
                       m=audio 9 UDP/TLS/RTP/SAVPF 111\r\n";
const REFUSALS: usize = 20;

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

/// Not one task is left per refusal. A few may be in all: a peer that offers
/// again at once can get the session its refused peer is just closing, whose
/// last tasks end when another session replaces it.
async fn returns_to(before: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while tasks() >= before + REFUSALS {
        assert!(
            Instant::now() < deadline,
            "{before} tasks ran before {REFUSALS} refused offers, {} run 10 s after",
            tasks()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// One client on one socket, which a refusal does not end.
#[cfg(feature = "ws-signaling")]
async fn refused_on_one_websocket(room: Option<&str>) {
    use crate::signaling::websocket::{handle_connection, SharedState};
    use futures::{SinkExt, StreamExt};
    use serde_json::Value;
    use tokio_tungstenite::tungstenite::Message;

    let (executor, manifest) = echo();
    let state = Arc::new(SharedState::new(config(room), executor, manifest));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let served = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        handle_connection(stream, state).await.unwrap();
    });
    let (mut socket, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    let mut next_id = 0;
    let mut request = async |method: &str, params: Value| -> Value {
        next_id += 1;
        let request = json!({"jsonrpc": "2.0", "id": next_id, "method": method, "params": params});
        socket
            .send(Message::Text(request.to_string()))
            .await
            .unwrap();
        loop {
            let message = tokio::time::timeout(Duration::from_secs(10), socket.next());
            if let Message::Text(text) = message.await.unwrap().unwrap().unwrap() {
                let reply: Value = serde_json::from_str(&text).unwrap();
                if reply["id"] == json!(next_id) {
                    return reply;
                }
            }
        }
    };
    let offer = json!({"from": "guest", "to": "remotemedia-server", "sdp": REFUSED});
    let announce = json!({"peer_id": "guest", "capabilities": ["audio"]});
    let announced = request("peer.announce", announce).await;
    assert!(announced["error"].is_null(), "{announced}");

    let refused = request("peer.offer", offer.clone()).await;
    let reason = refused["error"]["message"].as_str().unwrap();
    assert!(reason.contains("remote description"), "{refused}");
    let before = tasks_at_rest().await;
    for _ in 0..REFUSALS {
        let refused = request("peer.offer", offer.clone()).await;
        assert!(refused["error"].is_object(), "{refused}");
    }
    returns_to(before).await;
    drop(socket);
    served.await.unwrap();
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

/// The client gets the first refusal as the status of its stream, but the
/// server goes on to read what the client sends on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offers_refused_over_grpc_leave_nothing_running() {
    use crate::generated::webrtc::{
        signaling_request::Request, web_rtc_signaling_client::WebRtcSignalingClient,
        web_rtc_signaling_server::WebRtcSignalingServer, AnnounceRequest, GetPeersRequest,
        OfferRequest, SignalingRequest,
    };
    use crate::signaling::grpc::WebRtcSignalingService;
    use tokio_stream::wrappers::TcpListenerStream;

    let (executor, manifest) = echo();
    let service = WebRtcSignalingService::new(config(None), executor, manifest);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(WebRtcSignalingServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let client = WebRtcSignalingClient::connect(url).await.unwrap();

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
