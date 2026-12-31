//! A peer that is gone leaves nothing behind: its connection, and with it the
//! sockets, the ICE agent and the audio sender's thread, is dropped, however
//! the peer went, while the session it was in goes on.
use super::*;
use remotemedia_core::manifest::NodeManifest;
use remotemedia_types::CopyPolicy;
use std::sync::Weak;
use std::time::Duration;
use webrtc::api::media_engine::{MediaEngine, MIME_TYPE_OPUS};
use webrtc::api::APIBuilder;
use webrtc::media::Sample;
use webrtc::peer_connection::RTCPeerConnection;
use webrtc::rtp_transceiver::rtp_codec::RTCRtpCodecCapability;
use webrtc::track::track_local::track_local_static_sample::TrackLocalStaticSample;
use webrtc::track::track_local::TrackLocal;

/// A session that outlives its peers, as a room does.
struct Room {
    executor: Arc<remotemedia_core::transport::PipelineExecutor>,
    manifest: Arc<Manifest>,
    shared: Arc<SharedPipelineSession>,
    config: WebRtcTransportConfig,
}

impl Room {
    async fn open() -> Self {
        let manifest = Arc::new(Manifest {
            nodes: vec![NodeManifest {
                id: "echo".into(),
                node_type: "PassThrough".into(),
                params: serde_json::json!({}),
                ..Default::default()
            }],
            ..Default::default()
        });
        let (executor, handle, control) = crate::test_support::core_session_with_manifest(
            CopyPolicy::AllowCopies,
            manifest.clone(),
        )
        .await;
        let core = CoreSharedPipelineSession::new("release", handle).unwrap();
        let shared = SharedPipelineSession::new(core, Some(control), false)
            .await
            .unwrap();
        Self {
            executor: Arc::new(executor),
            manifest,
            shared,
            config: WebRtcTransportConfig {
                stun_servers: Vec::new(),
                turn_servers: Vec::new(),
                ..Default::default()
            },
        }
    }

    async fn peer(&self, id: &str) -> ServerPeer {
        ServerPeer::new(
            id.into(),
            &self.config,
            self.executor.clone(),
            self.manifest.clone(),
        )
        .await
        .unwrap()
    }

    /// The room still works, and nothing of a peer that left is in it.
    async fn close(self) {
        assert!(self.shared.is_active().await);
        let empty = async {
            while !self.shared.output_targets.read().await.is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), empty)
            .await
            .expect("the peer left the session");
        self.shared.close().await.unwrap();
    }
}

/// A browser-like client with a microphone and a data channel.
struct Client {
    rtc: RTCPeerConnection,
    microphone: Arc<TrackLocalStaticSample>,
    channel: Arc<RTCDataChannel>,
}

impl Client {
    async fn new() -> Self {
        let mut media = MediaEngine::default();
        media.register_default_codecs().unwrap();
        let rtc = APIBuilder::new()
            .with_media_engine(media)
            .build()
            .new_peer_connection(Default::default())
            .await
            .unwrap();
        let microphone = Arc::new(TrackLocalStaticSample::new(
            RTCRtpCodecCapability {
                mime_type: MIME_TYPE_OPUS.to_string(),
                clock_rate: 48_000,
                channels: 2,
                ..Default::default()
            },
            "audio".into(),
            "microphone".into(),
        ));
        rtc.add_track(Arc::clone(&microphone) as Arc<dyn TrackLocal + Send + Sync>)
            .await
            .unwrap();
        let channel = rtc.create_data_channel("data", None).await.unwrap();
        Self {
            rtc,
            microphone,
            channel,
        }
    }

    async fn offer(&self) -> String {
        let mut gathered = self.rtc.gathering_complete_promise().await;
        self.rtc
            .set_local_description(self.rtc.create_offer(None).await.unwrap())
            .await
            .unwrap();
        gathered.recv().await;
        self.rtc.local_description().await.unwrap().sdp
    }

    /// Take the server's answer with all its candidates.
    async fn answered_by(&self, peer: &ServerPeer) {
        let server = peer.peer_connection().peer_connection();
        let mut gathered = server.gathering_complete_promise().await;
        gathered.recv().await;
        self.rtc
            .set_remote_description(server.local_description().await.unwrap())
            .await
            .unwrap();
    }

    /// One 20 ms Opus frame of silence.
    async fn speak(&self) {
        self.microphone
            .write_sample(&Sample {
                data: bytes::Bytes::from_static(&[0xf8, 0xff, 0xfe]),
                duration: Duration::from_millis(20),
                ..Default::default()
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    async fn say(&self, text: &str) {
        let wire = crate::adapters::encode_runtime_data_with_context(
            &RuntimeData::Text(text.into()),
            &remotemedia_types::CopyContext::new(CopyPolicy::AllowCopies, "release-test"),
        )
        .unwrap();
        self.channel.send(&wire).await.unwrap();
    }
}

/// What has to go with a peer.
struct Remains {
    connection: Weak<PeerConnection>,
    rtc: Weak<RTCPeerConnection>,
    audio: Vec<Weak<AudioTrack>>,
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
        }
    }

    async fn are_gone(&self) {
        let held = || {
            (
                self.connection.strong_count(),
                self.rtc.strong_count(),
                self.audio.iter().map(Weak::strong_count).sum::<usize>(),
            )
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while held() != (0, 0, 0) {
            assert!(
                std::time::Instant::now() < deadline,
                "still held 10 s after the peer left (connection, rtc, audio tracks): {:?}",
                held()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// Join, and be heard on the audio track and on the data channel.
async fn join(room: &Room, id: &str) -> (ServerPeer, Client) {
    let peer = room.peer(id).await;
    let client = Client::new().await;
    peer.handle_offer_with_shared_session(client.offer().await, room.shared.clone())
        .await
        .unwrap();
    client.answered_by(&peer).await;

    let (mut audio, _video, mut data) = room.shared.subscribe_outputs().split();
    let heard = async {
        // A second and a half of speech: the track is read for as long as
        // the peer is there, not only at its start.
        let mut frames = 0;
        while frames < 75 {
            client.speak().await;
            while audio.try_recv().is_ok() {
                frames += 1;
            }
        }
        client.say("hello").await;
        loop {
            if let RuntimeData::Text(text) = data.recv().await.unwrap().data {
                assert_eq!(&*text, "hello");
                break;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(30), heard)
        .await
        .expect("the peer is heard");
    (peer, client)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_says_goodbye_is_freed() {
    let room = Room::open().await;
    let (peer, client) = join(&room, "polite").await;
    let remains = Remains::of(&peer).await;
    assert_eq!(remains.audio.len(), 1);
    client.rtc.close().await.unwrap();
    peer.shutdown().await.unwrap();
    drop(peer);
    remains.are_gone().await;
    room.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_vanishes_is_freed() {
    let room = Room::open().await;
    let (peer, client) = join(&room, "vanished").await;
    let remains = Remains::of(&peer).await;
    // Nothing more comes from the client, not even that it is leaving.
    peer.shutdown().await.unwrap();
    drop(peer);
    remains.are_gone().await;
    client.rtc.close().await.unwrap();
    room.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_never_connects_is_freed() {
    let room = Room::open().await;
    let peer = room.peer("absent").await;
    let client = Client::new().await;
    peer.handle_offer_with_shared_session(client.offer().await, room.shared.clone())
        .await
        .unwrap();
    let remains = Remains::of(&peer).await;
    // The client never uses the answer.
    peer.shutdown().await.unwrap();
    drop(peer);
    remains.are_gone().await;
    client.rtc.close().await.unwrap();
    room.close().await;
}

/// A refused offer ends the peer without a shutdown: its host has nothing to
/// shut down yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_whose_offer_is_refused_is_freed() {
    let room = Room::open().await;
    let peer = room.peer("refused").await;
    let offer = "v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n\
                 m=audio 9 UDP/TLS/RTP/SAVPF 111\r\n";
    peer.handle_offer_with_shared_session(offer.into(), room.shared.clone())
        .await
        .unwrap_err();
    let remains = Remains::of(&peer).await;
    drop(peer);
    remains.are_gone().await;
    room.close().await;
}
