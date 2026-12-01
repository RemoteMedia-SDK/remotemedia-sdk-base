//! Playout pacing in a running session (openspec: add-speech-playout-pacing,
//! tasks 1.4 and 4.2): the coordinator's tagged chunks reach TTS, the TTS's
//! audio keeps the tag through further hops, and the session's speech ledger
//! counts the audio once, at the speech source.
use super::{tests::create_test_manifest, *};
use crate::nodes::conversation_coordinator::ConversationCoordinatorNodeFactory;
use crate::nodes::test_tone_tts::TestToneTtsNodeFactory;
use crate::nodes::{AsyncNodeWrapper, AsyncStreamingNode, StreamingNodeFactory};
use crate::transport::turn_audio::TurnTag;
use serde_json::json;
use std::time::Duration;

struct Passthrough;

#[async_trait::async_trait]
impl AsyncStreamingNode for Passthrough {
    fn node_type(&self) -> &str {
        "Passthrough"
    }
    async fn process(&self, data: RuntimeData) -> Result<RuntimeData> {
        Ok(data)
    }
}

fn alice() -> HashMap<String, String> {
    HashMap::from([("participant.id".to_string(), "alice".to_string())])
}

#[tokio::test]
async fn tagged_speech_is_counted_once_at_its_source() {
    let mut manifest = create_test_manifest(
        vec![
            ("coordinator", "ConversationCoordinatorNode"),
            ("tts", "TestToneTtsNode"),
            ("hop1", "Passthrough"),
            ("hop2", "Passthrough"),
        ],
        vec![("coordinator", "tts"), ("tts", "hop1"), ("hop1", "hop2")],
    );
    manifest.nodes[0].params = json!({
        "pacing": "playout",
        "split_pattern": "[.!?\\n]+",
        "barge_in_targets": [],
    });
    // 10 ms of tone per character, in 100 ms frames.
    manifest.nodes[1].params = json!({ "ms_per_char": 10, "frame_ms": 100 });
    let mut registry = StreamingNodeRegistry::new();
    registry.register(Arc::new(ConversationCoordinatorNodeFactory));
    registry.register(Arc::new(TestToneTtsNodeFactory));
    let (output, mut receivers) = ClientOutputRouter::new(1024);
    let (mut router, _shutdown) = SessionRouter::new(
        "speech-pacing".to_string(),
        Arc::new(manifest),
        Arc::new(registry),
        output,
    )
    .unwrap();
    let control = SessionControl::new(router.session_id.clone());
    router.attach_control(control.clone()).await;
    for (at, factory) in [
        (
            0,
            &ConversationCoordinatorNodeFactory as &dyn StreamingNodeFactory,
        ),
        (1, &TestToneTtsNodeFactory),
    ] {
        let spec = &router.manifest.nodes[at];
        let node = factory.create(spec.id.clone(), &spec.params, None).unwrap();
        router.cached_nodes.insert(spec.id.clone(), node);
    }
    for hop in ["hop1", "hop2"] {
        router.cached_nodes.insert(
            hop.into(),
            Box::new(AsyncNodeWrapper(Arc::new(Passthrough))),
        );
    }
    let input = router.get_input_sender();
    let _running = tokio::spawn(router.run_after_init());
    let send = |data: RuntimeData| {
        let input = input.clone();
        let session = control.session_id().to_string();
        async move {
            input
                .send(DataPacket {
                    data,
                    from_node: "client".into(),
                    to_node: None,
                    session_id: session,
                    sequence: 0,
                    sub_sequence: 0,
                    metadata: alice(),
                })
                .await
                .unwrap();
        }
    };
    send(RuntimeData::Json(json!({ "is_speech_start": true }))).await;
    send(RuntimeData::Json(json!({ "is_speech_end": true }))).await;
    // 20 spoken characters plus a space: 210 ms of tone.
    send(RuntimeData::Text("Hi there. Good to see you".into())).await;

    // The tone reaches the client through both hops, tagged.
    let turn = "coordinator:1";
    let mut tagged_ms = 0.0;
    tokio::time::timeout(Duration::from_secs(5), async {
        while tagged_ms < 90.0 {
            let out = receivers.audio_rx.recv().await.expect("session output");
            if let RuntimeData::Audio {
                samples,
                sample_rate,
                ..
            } = &out.data
            {
                assert_eq!(
                    TurnTag::from_metadata(&out.metadata),
                    Some(TurnTag::new(turn, 0)),
                    "{:?}",
                    out.metadata
                );
                assert_eq!(
                    out.metadata.get("participant.id").map(String::as_str),
                    Some("alice")
                );
                tagged_ms += samples.len() as f64 * 1000.0 / f64::from(*sample_rate);
            }
        }
    })
    .await
    .expect("tagged audio reaches the client");

    // "Hi there." went out alone (nothing was queued); its 90 ms of tone
    // passed three nodes and counts once.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let view = control
        .speech_ledger()
        .view(turn, std::time::Instant::now());
    assert_eq!(view.produced_ms.round(), 90.0, "{view:?}");
    assert_eq!(view.in_flight, 0);
    // "Good to see you" is held: no sentence end yet, and the grace has not
    // passed with speech still queued.
    assert!(
        control.speech_ledger().predict(9).samples.0 >= 1,
        "synthesis was measured"
    );
}
