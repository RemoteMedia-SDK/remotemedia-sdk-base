use super::*;
use crate::config::WebRtcTransportConfig;
use crate::generated::{data_buffer::DataType, DataBuffer};
use crate::peer::{ServerPeer, SharedPipelineSession};
use prost::Message as _;
use remotemedia_core::data::RuntimeData;
use remotemedia_core::manifest::{Manifest, NodeManifest};
use remotemedia_core::transport::{
    data::participant, Participant, SharedPipelineSession as CoreSharedPipelineSession,
    TransportData,
};
use remotemedia_types::CopyPolicy;
use std::time::Duration;
use tokio::sync::mpsc;
use webrtc::peer_connection::RTCPeerConnection;

fn text(s: &'static str) -> impl FnOnce() -> Result<Bytes> {
    move || Ok(Bytes::from_static(s.as_bytes()))
}

/// Two connected peers: the near side's open channel, and what arrives at the
/// far side's.
async fn channel() -> (
    Arc<RTCDataChannel>,
    mpsc::UnboundedReceiver<Bytes>,
    [RTCPeerConnection; 2],
) {
    let near = crate::test_support::peer().await;
    let far = crate::test_support::peer().await;
    let (tx, received) = mpsc::unbounded_channel();
    far.on_data_channel(Box::new(move |channel| {
        let tx = tx.clone();
        Box::pin(async move {
            channel.on_message(Box::new(move |message| {
                let _ = tx.send(message.data);
                Box::pin(async {})
            }));
        })
    }));
    let channel = near.create_data_channel("data", None).await.unwrap();
    let (opened_tx, mut opened) = mpsc::channel(1);
    channel.on_open(Box::new(move || {
        Box::pin(async move {
            let _ = opened_tx.send(()).await;
        })
    }));
    crate::test_support::negotiate(&near, &far).await;
    tokio::time::timeout(Duration::from_secs(20), opened.recv())
        .await
        .expect("the channel opens");
    (channel, received, [near, far])
}

async fn next(received: &mut mpsc::UnboundedReceiver<Bytes>) -> Bytes {
    tokio::time::timeout(Duration::from_secs(10), received.recv())
        .await
        .expect("a message in time")
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn output_from_before_the_channel_opened_arrives_first_and_in_order() {
    let outlet = DataOutlet::awaiting_channel();
    outlet.send(text("one")).await.unwrap();
    outlet.send(text("two")).await.unwrap();
    let (channel, mut received, [near, far]) = channel().await;
    outlet.opened(channel).await;
    outlet.send(text("three")).await.unwrap();
    for expected in ["one", "two", "three"] {
        assert_eq!(next(&mut received).await, expected);
    }
    near.close().await.unwrap();
    crate::test_support::closed_second(far.close().await);
}

#[tokio::test]
async fn without_a_channel_to_come_output_is_dropped_unencoded() {
    let outlet = DataOutlet::new(Default::default());
    outlet
        .send(|| panic!("dropped output is not encoded"))
        .await
        .unwrap();
    assert!(outlet.held.read().await.is_none());
}

#[test]
fn past_the_limit_the_oldest_output_goes() {
    let mut held = Held::new(10);
    for frame in ["aaaa", "bbbb", "cccc"] {
        held.push(Bytes::from_static(frame.as_bytes()));
    }
    assert_eq!(held.frames, ["bbbb", "cccc"]);
    assert_eq!((held.bytes, held.dropped), (8, 1));
    // One that is too large by itself is not kept either.
    held.push(Bytes::from_static(&[0; 11]));
    assert!(held.frames.is_empty());
    assert_eq!((held.bytes, held.dropped), (0, 4));
}

#[test]
fn an_offer_tells_whether_a_data_channel_will_come() {
    let audio = "v=0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=mid:0\r\n";
    assert!(!offers_data_channel(audio));
    assert!(offers_data_channel(&format!(
        "{audio}m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\na=mid:1\r\n"
    )));
}

/// A member is attached while its offer is answered. What the room says from
/// then on reaches it, however long its connection takes: here it starts only
/// after the room has spoken.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_hears_what_the_room_said_while_it_was_connecting() {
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
        Arc::clone(&manifest),
    )
    .await;
    let core = CoreSharedPipelineSession::new("joining", handle).unwrap();
    let room = SharedPipelineSession::new(core, Some(control), false)
        .await
        .unwrap();
    let config = WebRtcTransportConfig {
        stun_servers: Vec::new(),
        turn_servers: Vec::new(),
        ..Default::default()
    };
    let server = ServerPeer::new("bob".into(), &config, Arc::new(executor), manifest)
        .await
        .unwrap();

    let bob = webrtc::api::APIBuilder::new()
        .build()
        .new_peer_connection(Default::default())
        .await
        .unwrap();
    let channel = bob.create_data_channel("data", None).await.unwrap();
    let (tx, mut received) = mpsc::unbounded_channel();
    channel.on_message(Box::new(move |message| {
        let _ = tx.send(message.data);
        Box::pin(async {})
    }));
    let mut gathered = bob.gathering_complete_promise().await;
    bob.set_local_description(bob.create_offer(None).await.unwrap())
        .await
        .unwrap();
    gathered.recv().await;
    let offer = bob.local_description().await.unwrap().sdp;
    server
        .handle_offer_with_shared_session(offer, Arc::clone(&room))
        .await
        .unwrap();

    // Bob has no answer yet, so there is no connection.
    let alice = room.participant_handle(Participant::new("alice", participant::role::CLIENT));
    let (_audio, _video, mut said) = room.subscribe_outputs().split();
    for text in ["one", "two"] {
        alice
            .send(TransportData::new(RuntimeData::Text(text.into())))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), said.recv())
            .await
            .expect("the room says it")
            .unwrap();
    }

    let rtc = server.peer_connection().peer_connection();
    let mut gathered = rtc.gathering_complete_promise().await;
    gathered.recv().await;
    bob.set_remote_description(rtc.local_description().await.unwrap())
        .await
        .unwrap();
    for expected in ["one", "two"] {
        let heard = DataBuffer::decode(next(&mut received).await).unwrap();
        let Some(DataType::Text(text)) = heard.data_type else {
            panic!("not a text: {heard:?}");
        };
        assert_eq!(text.text_data, expected.as_bytes());
    }
    bob.close().await.unwrap();
    server.shutdown().await.unwrap();
    room.close().await.unwrap();
}
