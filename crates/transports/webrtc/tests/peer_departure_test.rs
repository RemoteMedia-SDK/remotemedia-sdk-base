//! What visits cost a process that stays: nothing that lasts. Real clients,
//! each a process of its own, join a room over WebSocket signalling with a
//! microphone and a data channel and leave in every way a client can. The
//! server's open files and threads are then what they were, and so are those
//! of a process whose own clients were not let in.

use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::{SinkExt, StreamExt};
use remotemedia_core::manifest::Manifest;
use remotemedia_core::transport::{ExecutorConfig, PipelineExecutor};
use remotemedia_types::{CopyPolicy, RuntimeData};
use remotemedia_webrtc::member::{MemberPeer, MemberPeerConfig};
use remotemedia_webrtc::peer_client::{PeerClient, PeerClientOptions, PeerEvent};
use remotemedia_webrtc::signaling::websocket::WebSocketSignalingServer;
use remotemedia_webrtc::WebRtcTransportConfig;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio_tungstenite::tungstenite::Message;

/// `<how> <url>`: makes this test binary a client.
const CLIENT: &str = "PEER_DEPARTURE_CLIENT";
const JOINED: &str = "the client has joined";

/// How a client leaves.
#[derive(Clone, Copy, Debug)]
enum Leave {
    /// It hangs up.
    Goodbye,
    /// Its process is killed in the middle of the call.
    Vanish,
    /// It has the server's answer but never connects, and is killed.
    NeverConnect,
    /// The server refuses its offer, and it is killed.
    Refused,
}

/// Not a test: the client process of the test below.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_process() {
    let Ok(what) = std::env::var(CLIENT) else {
        return;
    };
    let (how, url) = what.split_once(' ').unwrap();
    if how == "NeverConnect" || how == "Refused" {
        offer_only(url, how == "Refused").await;
        println!("\n{JOINED}");
        std::future::pending::<()>().await;
    }
    let mut client = PeerClient::connect(url, PeerClientOptions::default())
        .await
        .unwrap();
    let (mut answered, mut heard) = (false, false);
    while !(answered && heard) {
        client.send_audio(&[0.1; 4_800], true).await.unwrap();
        while let Ok(Some(event)) =
            tokio::time::timeout(Duration::from_millis(1), client.next_event()).await
        {
            match event {
                PeerEvent::DataChannelOpen => {
                    let hello = RuntimeData::Text("hello".into());
                    client.send_data(&hello).await.unwrap();
                }
                PeerEvent::Data { .. } => answered = true,
                PeerEvent::Audio { .. } => heard = true,
                _ => {}
            }
        }
    }
    println!("\n{JOINED}");
    if how == "Vanish" {
        std::future::pending::<()>().await;
    }
    client.close().await.unwrap();
    // Let the last messages out before the process ends.
    tokio::time::sleep(Duration::from_millis(200)).await;
}

/// Announce, offer and take the answer, but do nothing with it.
async fn offer_only(url: &str, refused: bool) {
    let rtc = webrtc::api::APIBuilder::new()
        .build()
        .new_peer_connection(Default::default())
        .await
        .unwrap();
    rtc.create_data_channel("data", None).await.unwrap();
    let mut sdp = rtc.create_offer(None).await.unwrap().sdp;
    if refused {
        sdp = sdp.replace("a=ice-ufrag", "a=no-ufrag");
    }
    let (mut socket, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    let requests = [
        json!({"jsonrpc": "2.0", "id": 1, "method": "peer.announce",
               "params": {"peer_id": "absent", "capabilities": ["data"]}}),
        json!({"jsonrpc": "2.0", "id": 2, "method": "peer.offer",
               "params": {"from": "absent", "to": "remotemedia-server", "sdp": sdp}}),
    ];
    for request in requests {
        socket
            .send(Message::Text(request.to_string()))
            .await
            .unwrap();
        loop {
            let Message::Text(text) = socket.next().await.unwrap().unwrap() else {
                continue;
            };
            let reply: Value = serde_json::from_str(&text).unwrap();
            if reply["id"] == request["id"] {
                let error = refused && request["method"] == "peer.offer";
                assert_eq!(reply["error"].is_object(), error, "{reply}");
                break;
            }
        }
    }
    // Stay connected to the signalling server until the process is killed.
    std::mem::forget((socket, rtc));
}

async fn visit(url: &str, how: Leave) {
    let mut client = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "client_process", "--nocapture"])
        .env(CLIENT, format!("{how:?} {url}"))
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(client.stdout.take().unwrap()).lines();
    let joined = async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if line == JOINED {
                return;
            }
        }
        panic!("the client ended before it joined");
    };
    tokio::time::timeout(Duration::from_secs(60), joined)
        .await
        .expect("the client joins");
    if matches!(how, Leave::Goodbye) {
        while lines.next_line().await.unwrap().is_some() {}
        assert!(client.wait().await.unwrap().success());
    } else {
        client.kill().await.unwrap();
    }
}

/// A signalling server that announces every peer and refuses every offer.
async fn refusing_server() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            while let Some(Ok(message)) = socket.next().await {
                let Message::Text(text) = message else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                let reply = if request["method"] == "peer.offer" {
                    json!({"jsonrpc": "2.0", "id": request["id"],
                           "error": {"code": -32000, "message": "the room is full"}})
                } else {
                    json!({"jsonrpc": "2.0", "id": request["id"], "result": {}})
                };
                let _ = socket.send(Message::Text(reply.to_string())).await;
            }
        }
    });
    url
}

/// Wait until this process holds what it held `before`.
async fn settles_to(before: (usize, usize), what: &str) {
    // A closed connection's tasks end within a second or two.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let (files, threads) = held().unwrap();
        // One of either is noise: a pool thread, a file being read.
        if files <= before.0 + 1 && threads <= before.1 + 1 {
            println!("{what}: {before:?} -> {:?}", (files, threads));
            return;
        }
        assert!(
            Instant::now() < deadline,
            "open files and threads were {before:?} and are {:?} after {what}",
            (files, threads),
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Open files and threads of this process.
fn held() -> Option<(usize, usize)> {
    let count = |path: &str| Some(std::fs::read_dir(path).ok()?.count());
    Some((count("/proc/self/fd")?, count("/proc/self/task")?))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_process_keeps_nothing_of_the_peers_that_left() {
    let Some(_) = held() else {
        eprintln!("not checked: this system does not list open files in /proc");
        return;
    };
    let manifest: Manifest = serde_json::from_value(json!({
        "version": "v1",
        "metadata": {"name": "echo and tone"},
        "nodes": [
            {"id": "words", "node_type": "MediaKindFilterNode", "params": {"allow": ["text"]}},
            {"id": "echo", "node_type": "PassThrough"},
            {"id": "tone", "node_type": "TestToneTtsNode",
             "params": {"sample_rate": 48000, "ms_per_char": 50, "frequency": 440.0}}
        ],
        "connections": [{"from": "words", "to": "echo"}, {"from": "words", "to": "tone"}]
    }))
    .unwrap();
    let executor = PipelineExecutor::with_config(ExecutorConfig {
        transport_materialization_policy: CopyPolicy::AllowCopies,
        ..Default::default()
    });
    let config = WebRtcTransportConfig {
        stun_servers: Vec::new(),
        turn_servers: Vec::new(),
        shared_session_key: Some("room".into()),
        ..Default::default()
    };
    let server = WebSocketSignalingServer::new(
        0,
        Arc::new(config),
        Arc::new(executor.unwrap()),
        Arc::new(manifest),
    )
    .start()
    .await
    .unwrap();
    let url = format!("ws://127.0.0.1:{}/ws", server.local_addr().port());

    let ways = [
        Leave::Goodbye,
        Leave::Vanish,
        Leave::NeverConnect,
        Leave::Refused,
    ];
    // The room, and what the runtime keeps from its first use.
    for how in ways {
        visit(&url, how).await;
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    let before = held().unwrap();

    const ROUNDS: usize = 4;
    for how in ways {
        for _ in 0..ROUNDS {
            visit(&url, how).await;
        }
        println!("{:?} x {ROUNDS}: {before:?} -> {:?}", how, held().unwrap());
    }
    settles_to(before, "visits").await;
    server.shutdown().await;

    let url = refusing_server().await;
    let before = held().unwrap();
    for _ in 0..ROUNDS {
        let client = PeerClient::connect(&url, PeerClientOptions::default()).await;
        assert!(client.err().unwrap().to_string().contains("room is full"));
        let member = MemberPeer::connect(MemberPeerConfig::new(url.clone(), "ticket")).await;
        assert!(member.err().unwrap().to_string().contains("room is full"));
    }
    settles_to(before, "refused joins").await;
}
