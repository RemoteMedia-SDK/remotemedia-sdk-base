//! A control channel goes with its peer, while the session it reached goes on.
use super::*;
use crate::generated::{Hello, Subscribe};
use crate::test_support::{core_session, negotiate, peer};
use remotemedia_types::CopyPolicy;
use tokio::time::timeout;

/// Connect a control channel, send `ops`, wait for `replies` events, and
/// leave. The server's side of the channel must then be dropped.
async fn channel_is_freed(ops: impl FnOnce(&str) -> Vec<PbOp>, replies: usize) {
    let (executor, mut session, control) = core_session(CopyPolicy::AllowCopies).await;
    let (client, server) = (peer().await, peer().await);
    let sender = client
        .create_data_channel(CONTROL_CHANNEL_LABEL, None)
        .await
        .unwrap();
    let (events_tx, mut events) = mpsc::unbounded_channel();
    sender.on_message(Box::new(move |message| {
        let _ = events_tx.send(ControlEvent::decode(message.data).unwrap());
        Box::pin(async {})
    }));
    let (open_tx, mut opened) = mpsc::unbounded_channel();
    sender.on_open(Box::new(move || {
        let _ = open_tx.send(());
        Box::pin(async {})
    }));
    let (channel_tx, mut channels) = mpsc::unbounded_channel::<Weak<RTCDataChannel>>();
    let bus = executor.control_bus();
    server.on_data_channel(Box::new(move |dc| {
        let _ = channel_tx.send(Arc::downgrade(&dc));
        Box::pin(attach_control_channel(dc, bus.clone()))
    }));

    let channel = timeout(Duration::from_secs(20), async {
        negotiate(&client, &server).await;
        opened.recv().await.unwrap();
        let channel = channels.recv().await.unwrap();
        for op in ops(&session.session_id) {
            let frame = ControlFrame { op: Some(op) }.encode_to_vec();
            sender.send(&frame.into()).await.unwrap();
        }
        for _ in 0..replies {
            events.recv().await.unwrap();
        }
        channel
    })
    .await
    .expect("the control channel connects");
    assert!(channel.upgrade().is_some(), "held while the peer is there");

    client.close().await.unwrap();
    server.close().await.unwrap();
    drop(server);
    let freed = timeout(Duration::from_secs(10), async {
        while channel.strong_count() != 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        freed.is_ok(),
        "still held 10 s after the peer left: {}",
        channel.strong_count()
    );

    assert_eq!(control.tap_receiver_count("calc", None), 0);
    session.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_attached_control_channel_is_freed_with_its_peer() {
    let ops = |session: &str| {
        vec![
            PbOp::Hello(Hello {
                session_id: session.into(),
                attach_id: "release".into(),
                participant: None,
            }),
            PbOp::Subscribe(Subscribe {
                addr: Some(core_addr_to_pb(&CoreAddress::node_out("calc"))),
            }),
        ]
    };
    channel_is_freed(ops, 1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_control_channel_that_never_attached_is_freed_with_its_peer() {
    channel_is_freed(|_| Vec::new(), 0).await;
}
