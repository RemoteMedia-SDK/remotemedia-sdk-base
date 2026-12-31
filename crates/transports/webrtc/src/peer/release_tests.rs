//! A peer that is gone leaves nothing behind: its connection, and with it the
//! audio sender's thread, is dropped, however the peer went, and so is its
//! control channel, while the room it was in goes on.
use super::*;
use crate::control::{
    attach_bound_control_channel, ControlAccess, ControlBinding, CONTROL_CHANNEL_LABEL,
};
use crate::generated::{
    control_event::Event, control_frame::Op, ControlEvent, ControlFrame, Hello,
};
use crate::peer_client::{PeerClient, PeerClientOptions, PeerEvent, AUDIO_SAMPLE_RATE};
use crate::signaling::websocket::{SharedState, WebSocketServerHandle, WebSocketSignalingServer};
use prost::Message as _;
use remotemedia_core::transport::session_control::SessionControl;
use remotemedia_types::CopyPolicy;
use std::future::Future;
use std::sync::Weak;
use std::time::Duration;
use webrtc::peer_connection::RTCPeerConnection;

const ROOM: &str = "room";

/// What a browser offers for a data channel. No client is behind it.
const OFFER: &str = "v=0\r
o=- 1 1 IN IP4 0.0.0.0\r
s=-\r
t=0 0\r
a=group:BUNDLE 0\r
m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r
c=IN IP4 0.0.0.0\r
a=ice-ufrag:absent\r
a=ice-pwd:absentabsentabsentabsent\r
a=fingerprint:sha-256 00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00\r
a=setup:actpass\r
a=mid:0\r
a=sctp-port:5000\r
";

async fn in_time<T>(what: &str, work: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), work)
        .await
        .unwrap_or_else(|_| panic!("timed out: {what}"))
}

/// A signalling server with one room that echoes, and outlives its peers.
struct Server {
    handle: WebSocketServerHandle,
    state: Arc<SharedState>,
    room: Arc<SharedPipelineSession>,
    control: Arc<SessionControl>,
}

impl Server {
    async fn start() -> Self {
        let manifest: Manifest = serde_json::from_value(serde_json::json!({
            "version": "v1",
            "metadata": { "name": "echo" },
            "nodes": [{ "id": "echo", "node_type": "PassThrough" }],
            "connections": []
        }))
        .unwrap();
        let manifest = Arc::new(manifest);
        let (executor, session, control) = crate::test_support::core_session_with_manifest(
            CopyPolicy::AllowCopies,
            Arc::clone(&manifest),
        )
        .await;
        let config = WebRtcTransportConfig {
            stun_servers: Vec::new(),
            turn_servers: Vec::new(),
            shared_session_key: Some(ROOM.into()),
            ..Default::default()
        };
        let server =
            WebSocketSignalingServer::new(0, Arc::new(config), Arc::new(executor), manifest);
        let state = server.state();
        let handle = server.start().await.unwrap();
        // Hosted, so it does not end with its last member.
        let core = CoreSharedPipelineSession::new(ROOM, session).unwrap();
        let room = SharedPipelineSession::new(core, Some(Arc::clone(&control)), false)
            .await
            .unwrap();
        state.host_room(ROOM, Arc::clone(&room)).await;
        Self {
            handle,
            state,
            room,
            control,
        }
    }

    /// A member that has been heard on its audio track and answered on its
    /// data channel, and what the server holds for it.
    async fn join(&self) -> (PeerClient, Remains) {
        let url = format!("ws://127.0.0.1:{}/ws", self.handle.local_addr().port());
        let mut client = PeerClient::connect(&url, PeerClientOptions::default())
            .await
            .unwrap();
        let (mut audio, _video, _data) = self.room.subscribe_outputs().split();
        // 200 ms of 440 Hz at a time, until the room has had two seconds: the
        // track is read for as long as the peer is there, not only at first.
        let tone: Vec<f32> = (0..AUDIO_SAMPLE_RATE / 5)
            .map(|i| (i as f32 * 440.0 * std::f32::consts::TAU / AUDIO_SAMPLE_RATE as f32).sin())
            .map(|sample| sample * 0.5)
            .collect();
        in_time("the peer is heard", async {
            let mut loud = 0;
            while loud < 2 * AUDIO_SAMPLE_RATE as usize {
                client.send_audio(&tone, true).await.unwrap();
                while let Ok(output) = audio.try_recv() {
                    if let RuntimeData::Audio { samples, .. } = output.data {
                        loud += samples.iter().filter(|s| s.abs() > 0.01).count();
                    }
                }
            }
        })
        .await;
        in_time("the data channel opens", async {
            while !matches!(client.next_event().await, Some(PeerEvent::DataChannelOpen)) {}
        })
        .await;
        let hello = RuntimeData::Text("hello".into());
        client.send_data(&hello).await.unwrap();
        in_time("the peer is answered", async {
            while !matches!(client.next_event().await, Some(PeerEvent::Data { .. })) {}
        })
        .await;
        let peers = self.state.server_peers.read().await;
        let remains = Remains::of(&peers[client.peer_id()]).await;
        assert_eq!(remains.audio.len(), 1);
        (client, remains)
    }

    /// The server's side of a peer whose client is only an SDP.
    async fn peer(&self, id: &str) -> ServerPeer {
        ServerPeer::new(
            id.into(),
            &self.state.config,
            Arc::clone(&self.state.runner),
            Arc::clone(&self.state.manifest),
        )
        .await
        .unwrap()
    }

    /// The peer is freed and out of the room, and the room is still there.
    async fn outlives(self, remains: Remains) {
        let held = || {
            (
                remains.connection.strong_count(),
                remains.rtc.strong_count(),
                remains.audio.iter().map(Weak::strong_count).sum::<usize>(),
                remains.control.strong_count(),
            )
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while held() != (0, 0, 0, 0) || !self.room.output_targets.read().await.is_empty() {
            assert!(
                std::time::Instant::now() < deadline,
                "still held 10 s after the peer left \
                 (connection, rtc, audio tracks, control channel): {:?}",
                held()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(self.room.is_active().await);
        self.handle.shutdown().await;
        self.room.close().await.unwrap();
    }
}

/// What has to go with a peer.
struct Remains {
    connection: Weak<PeerConnection>,
    rtc: Weak<RTCPeerConnection>,
    audio: Vec<Weak<AudioTrack>>,
    /// Its control channel, once [`open_control`] has opened one.
    control: Weak<RTCDataChannel>,
}

impl Remains {
    async fn of(peer: &ServerPeer) -> Self {
        let connection = peer.peer_connection();
        let mut audio = Vec::new();
        for id in peer.audio_stream_ids().await {
            let track = peer.track_registry().get_audio_track(&id).await.unwrap();
            audio.push(Arc::downgrade(&track));
        }
        Self {
            connection: Arc::downgrade(connection),
            rtc: Arc::downgrade(connection.peer_connection()),
            audio,
            control: Weak::new(),
        }
    }
}

/// Open a control channel on `client`'s connection, and attach it to the
/// room's session when `attach`.
async fn open_control(server: &Server, client: &PeerClient, remains: &mut Remains, attach: bool) {
    // The server's own handler would attach the channel in the same way, but
    // not tell the test which channel it is.
    let (arrived_tx, mut arrived) = mpsc::unbounded_channel();
    let session = Arc::clone(&server.control);
    let binding = ControlBinding {
        member: client.peer_id().into(),
        access: ControlAccess::Full,
    };
    remains
        .rtc
        .upgrade()
        .unwrap()
        .on_data_channel(Box::new(move |channel| {
            let _ = arrived_tx.send(Arc::downgrade(&channel));
            Box::pin(attach_bound_control_channel(
                channel,
                Arc::clone(&session),
                binding.clone(),
            ))
        }));

    let channel = client
        .connection()
        .create_data_channel(CONTROL_CHANNEL_LABEL, None)
        .await
        .unwrap();
    let (events_tx, mut events) = mpsc::unbounded_channel();
    channel.on_message(Box::new(move |message| {
        let _ = events_tx.send(ControlEvent::decode(message.data).unwrap());
        Box::pin(async {})
    }));
    let (open_tx, mut opened) = mpsc::unbounded_channel();
    channel.on_open(Box::new(move || {
        let _ = open_tx.send(());
        Box::pin(async {})
    }));
    in_time("the control channel opens", opened.recv()).await;
    remains.control = in_time("the server has it", arrived.recv()).await.unwrap();
    if attach {
        let hello = Op::Hello(Hello {
            session_id: server.room.session_id().into(),
            attach_id: "release".into(),
            participant: None,
        });
        let frame = ControlFrame { op: Some(hello) }.encode_to_vec();
        channel.send(&frame.into()).await.unwrap();
        let event = in_time("the control channel attaches", events.recv()).await;
        assert!(matches!(event.unwrap().event, Some(Event::Attached(_))));
    }
    assert_ne!(remains.control.strong_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_says_goodbye_is_freed() {
    let server = Server::start().await;
    let (client, remains) = server.join().await;
    client.close().await.unwrap();
    server.outlives(remains).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_vanishes_is_freed() {
    let server = Server::start().await;
    let (client, remains) = server.join().await;
    // Its signalling socket ends; nothing says that it is leaving.
    let connection = Arc::clone(client.connection());
    drop(client);
    server.outlives(remains).await;
    crate::test_support::closed_second(connection.close().await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_attached_control_channel_is_freed_with_its_peer() {
    let server = Server::start().await;
    let (client, mut remains) = server.join().await;
    open_control(&server, &client, &mut remains, true).await;
    client.close().await.unwrap();
    server.outlives(remains).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_control_channel_that_never_attached_is_freed_with_its_peer() {
    let server = Server::start().await;
    let (client, mut remains) = server.join().await;
    open_control(&server, &client, &mut remains, false).await;
    client.close().await.unwrap();
    server.outlives(remains).await;
}

// The next two peers have no `PeerClient`: it always goes on to connect, and
// always sends an offer the server takes. Here an SDP is all there is.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_never_connects_is_freed() {
    let server = Server::start().await;
    let peer = server.peer("absent").await;
    peer.handle_offer_with_shared_session(OFFER.into(), server.room.clone())
        .await
        .unwrap();
    let remains = Remains::of(&peer).await;
    peer.shutdown().await.unwrap();
    drop(peer);
    server.outlives(remains).await;
}

/// The signalling server drops a peer whose offer it refuses, and does not
/// shut it down.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_whose_offer_is_refused_is_freed() {
    let server = Server::start().await;
    let peer = server.peer("refused").await;
    peer.handle_offer_with_shared_session(refused_offer(), server.room.clone())
        .await
        .unwrap_err();
    let remains = Remains::of(&peer).await;
    drop(peer);
    server.outlives(remains).await;
}

// A client that is refused can offer again at once, as the same peer, while
// its refused one still leaves. On one thread that one's own tasks have not
// run yet when it does, if the next peer is there already.

fn refused_offer() -> String {
    OFFER.replace("a=ice-ufrag:absent\r\n", "")
}

/// Whatever a refused peer still had to do is done.
async fn refused_peer_has_left() {
    tokio::time::sleep(Duration::from_millis(500)).await;
}

/// Without a room a peer has a session to itself.
#[tokio::test]
async fn a_refused_peer_does_not_close_the_session_of_its_successor() {
    let server = Server::start().await;
    let refused = server.peer("guest").await;
    let peer = server.peer("guest").await;
    refused.handle_offer(refused_offer()).await.unwrap_err();
    drop(refused);
    peer.handle_offer(OFFER.into()).await.unwrap();
    refused_peer_has_left().await;
    let session = peer.session_id().await.unwrap();
    let sessions = server.state.runner.control_bus();
    assert!(sessions.get(&session).is_some(), "the session has ended");
    peer.shutdown().await.unwrap();
    drop(peer);
    in_time("the session ends with its peer", async {
        while sessions.get(&session).is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    server.handle.shutdown().await;
}

/// Over gRPC, and in a room, both peers are in one session.
#[tokio::test]
async fn a_refused_peer_does_not_take_its_successor_out_of_the_room() {
    let server = Server::start().await;
    let refused = server.peer("guest").await;
    refused
        .handle_offer_with_shared_session(refused_offer(), server.room.clone())
        .await
        .unwrap_err();
    drop(refused);
    let peer = server.peer("guest").await;
    peer.handle_offer_with_shared_session(OFFER.into(), server.room.clone())
        .await
        .unwrap();
    refused_peer_has_left().await;
    let members = server.room.output_targets.read().await;
    assert!(members.contains_key("guest"));
    drop(members);
    let remains = Remains::of(&peer).await;
    peer.shutdown().await.unwrap();
    drop(peer);
    server.outlives(remains).await;
}
