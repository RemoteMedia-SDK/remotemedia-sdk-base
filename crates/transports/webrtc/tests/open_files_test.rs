//! Joining and leaving costs a process nothing that lasts. No client can see
//! this, and a dropped connection does not show it either: one that was not
//! closed is dropped and still keeps its sockets. So this counts the open
//! files of its own process, which is why it is a test binary of its own.

use std::sync::Arc;
use std::time::{Duration, Instant};

use remotemedia_core::manifest::Manifest;
use remotemedia_core::transport::{ExecutorConfig, PipelineExecutor};
use remotemedia_types::{CopyPolicy, RuntimeData};
use remotemedia_webrtc::member::{MemberPeer, MemberPeerConfig};
use remotemedia_webrtc::peer_client::{PeerClient, PeerClientOptions, PeerEvent};
use remotemedia_webrtc::signaling::websocket::WebSocketSignalingServer;
use remotemedia_webrtc::WebRtcTransportConfig;

const ROUNDS: usize = 4;

/// Join, be answered on the data channel, and hang up.
async fn visit(url: &str) {
    let mut client = PeerClient::connect(url, PeerClientOptions::default())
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
}

/// Open files and threads of this process.
fn held() -> Option<(usize, usize)> {
    let count = |path: &str| Some(std::fs::read_dir(path).ok()?.count());
    Some((count("/proc/self/fd")?, count("/proc/self/task")?))
}

/// Wait until this process holds what it held `before`.
async fn settles_to(before: (usize, usize), what: &str) {
    // A closed connection's tasks end within a second or two, an idle
    // blocking thread of the runtime after ten.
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
            "open files and threads were {before:?} and are {:?} after {ROUNDS} {what}",
            (files, threads),
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_process_keeps_nothing_open_of_peers_that_left_or_were_refused() {
    if held().is_none() {
        eprintln!("not checked: this system does not list open files in /proc");
        return;
    }
    let manifest: Manifest = serde_json::from_value(serde_json::json!({
        "version": "v1",
        "metadata": {"name": "echo"},
        "nodes": [{"id": "echo", "node_type": "PassThrough"}],
        "connections": []
    }))
    .unwrap();
    let executor = PipelineExecutor::with_config(ExecutorConfig {
        transport_materialization_policy: CopyPolicy::AllowCopies,
        ..Default::default()
    });
    let config = WebRtcTransportConfig {
        stun_servers: Vec::new(),
        turn_servers: Vec::new(),
        ..Default::default()
    };
    let server = WebSocketSignalingServer::new(
        0,
        Arc::new(config),
        Arc::new(executor.unwrap()),
        Arc::new(manifest),
    );
    let state = server.state();
    let server = server.start().await.unwrap();
    let url = format!("ws://127.0.0.1:{}/ws", server.local_addr().port());

    // What the runtime keeps from its first use.
    visit(&url).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let before = held().unwrap();
    for _ in 0..ROUNDS {
        visit(&url).await;
    }
    settles_to(before, "visits").await;

    // The server announces a peer of a hosted room that has ended, and then
    // refuses its offer: by then the client has gathered its candidates.
    let ended = state.room("ended").await.unwrap();
    state.host_room("ended", Arc::clone(&ended)).await;
    ended.close().await.unwrap();
    let url = format!("{url}?room=ended");
    tokio::time::sleep(Duration::from_secs(1)).await;
    let before = held().unwrap();
    for _ in 0..ROUNDS {
        let client = PeerClient::connect(&url, PeerClientOptions::default()).await;
        let refusal = client.err().unwrap().to_string();
        assert!(refusal.contains("has ended"), "{refusal}");
    }
    settles_to(before, "refused clients").await;
    for _ in 0..ROUNDS {
        let member = MemberPeer::connect(MemberPeerConfig::new(url.clone(), "")).await;
        let refusal = member.err().unwrap().to_string();
        assert!(refusal.contains("has ended"), "{refusal}");
    }
    settles_to(before, "refused members").await;
    server.shutdown().await;
}
