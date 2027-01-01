//! A stop that arrives just as a node takes up work. Between taking an input
//! from its queue and running the call, the router delivers device tensors:
//! it asks the node whether it accepts the device. These nodes wait there, so
//! the stop arrives at exactly that moment.

use super::{tests::create_test_manifest, *};
use crate::transport::session_control::barge_in_envelope;
use remotemedia_traits::{CancelReason, CancelStrategy, Cancellable, Cancellation, GeneratorRole};
use remotemedia_types::{Device, DeviceAllocation, DeviceBuffer, DlDtype};
use std::sync::{mpsc as std_mpsc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc::UnboundedSender, Notify};

const LONG: Duration = Duration::from_secs(5);

struct Nothing;
impl DeviceAllocation for Nothing {
    fn device(&self) -> Device {
        Device::cuda(0)
    }
    fn ptr(&self) -> u64 {
        0
    }
    fn len(&self) -> usize {
        0
    }
    fn copy_to_host(&self, _: usize, _: &mut [u8]) -> std::result::Result<(), String> {
        Ok(())
    }
}

/// Work that runs until it is stopped.
fn endless() -> RuntimeData {
    RuntimeData::DeviceTensor {
        buffer: DeviceBuffer::new(Nothing),
        dtype: DlDtype::F32,
        shape: vec![0],
        strides: None,
        byte_offset: 0,
        ready: None,
        metadata: None,
    }
}

fn text(text: &str) -> RuntimeData {
    RuntimeData::Text(text.into())
}

#[derive(Debug, PartialEq)]
enum Did {
    /// The node is about to run `endless()`; it waits for a release.
    TookUp,
    Started,
    Cancelled(CancelReason),
}

#[derive(Clone, Copy, Default)]
struct Kind {
    /// A generator keeps its queued inputs when it is interrupted.
    generator: bool,
    /// Newer input stops the call in flight.
    supersede: bool,
}

struct Held {
    kind: Kind,
    did: UnboundedSender<Did>,
    release: Mutex<std_mpsc::Receiver<()>>,
    finish: Arc<Notify>,
}

#[async_trait::async_trait]
impl Cancellable for Held {
    fn cancel_strategy(&self) -> CancelStrategy {
        CancelStrategy::OnCancel
    }
    async fn on_cancel(
        &self,
        _call: &remotemedia_traits::rpc::CallContext,
        cancellation: &Cancellation,
    ) {
        let _ = self.did.send(Did::Cancelled(cancellation.reason));
    }
}
impl remotemedia_traits::TextGenerator for Held {}

#[async_trait::async_trait]
impl crate::nodes::AsyncStreamingNode for Held {
    fn node_type(&self) -> &str {
        "Held"
    }
    fn generator(&self) -> Option<GeneratorRole<'_>> {
        self.kind
            .generator
            .then(|| GeneratorRole::text(self))
            .flatten()
    }
    fn supersede_on_new_input(&self) -> bool {
        self.kind.supersede
    }
    fn accepts_device(&self, _device: Device) -> bool {
        let _ = self.did.send(Did::TookUp);
        // The tasks queued behind this one go on elsewhere.
        tokio::task::block_in_place(|| {
            let _ = self.release.lock().unwrap().recv_timeout(LONG);
        });
        true
    }
    async fn process(&self, data: RuntimeData) -> Result<RuntimeData> {
        Ok(data)
    }
    async fn process_streaming_with_ctx<F>(
        &self,
        data: RuntimeData,
        ctx: &dyn crate::nodes::NodeRuntimeContextRead,
        mut callback: F,
    ) -> Result<usize>
    where
        F: FnMut(RuntimeData) -> Result<()> + Send,
    {
        if data.device().is_some() {
            let _ = self.did.send(Did::Started);
            return std::future::pending().await;
        }
        if matches!(&data, RuntimeData::Text(t) if t == "protected") {
            let _guard = crate::nodes::NodeRuntimeContext::of(ctx)
                .expect("host context")
                .cancel_gate
                .protect();
            let _ = self.did.send(Did::Started);
            self.finish.notified().await;
        }
        callback(data)?;
        Ok(1)
    }
}

/// Turns the text "stop" into a barge on its connection.
struct Relay;
#[async_trait::async_trait]
impl crate::nodes::AsyncStreamingNode for Relay {
    fn node_type(&self) -> &str {
        "Relay"
    }
    async fn process(&self, data: RuntimeData) -> Result<RuntimeData> {
        Ok(match data {
            RuntimeData::Text(t) if t == "stop" => barge_in_envelope(None),
            other => other,
        })
    }
    fn accepts_device(&self, _device: Device) -> bool {
        true
    }
}

struct Run {
    pipeline: PipelineTasks,
    received: ClientOutputReceivers,
    did: mpsc::UnboundedReceiver<Did>,
    release: std_mpsc::Sender<()>,
    finish: Arc<Notify>,
}

fn start(kind: Kind) -> Run {
    let manifest = create_test_manifest(vec![("S", "Relay"), ("A", "Held")], vec![("S", "A")]);
    let (output, received) = ClientOutputRouter::new(64);
    let (mut router, _) = SessionRouter::new(
        "stop-race".into(),
        Arc::new(manifest),
        Arc::new(StreamingNodeRegistry::new()),
        output,
    )
    .unwrap();
    let (did_tx, did) = mpsc::unbounded_channel();
    let (release, release_rx) = std_mpsc::channel();
    let finish = Arc::new(Notify::new());
    let held = Held {
        kind,
        did: did_tx,
        release: Mutex::new(release_rx),
        finish: finish.clone(),
    };
    router.cached_nodes.insert(
        "S".into(),
        Box::new(crate::nodes::AsyncNodeWrapper(Arc::new(Relay))),
    );
    router.cached_nodes.insert(
        "A".into(),
        Box::new(crate::nodes::AsyncNodeWrapper(Arc::new(held))),
    );
    Run {
        pipeline: router.spawn_pipeline_tasks().unwrap(),
        received,
        did,
        release,
        finish,
    }
}

impl Run {
    async fn send(&self, node: &str, data: RuntimeData) {
        assert!(self.pipeline.input_txs[node].send(data).await.unwrap());
    }

    async fn expect(&mut self, did: Did) {
        let next = tokio::time::timeout(LONG, self.did.recv()).await;
        assert_eq!(next.expect("nothing happened").unwrap(), did);
    }

    /// Like `expect`, past the reports of earlier stops.
    async fn until(&mut self, did: Did) {
        loop {
            let next = tokio::time::timeout(LONG, self.did.recv()).await;
            match next.expect("nothing happened").unwrap() {
                Did::Cancelled(_) => {}
                next => return assert_eq!(next, did),
            }
        }
    }

    async fn expect_output(&mut self, expected: &str) {
        let next = tokio::time::timeout(LONG, self.received.data_rx.recv()).await;
        let data = next.unwrap_or_else(|_| panic!("'{expected}' did not arrive"));
        assert_eq!(data.unwrap().data, text(expected));
    }

    /// The router handles what was sent while the node is still held.
    async fn handled(&self) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    async fn finish(self) {
        SessionRouter::teardown_pipeline_tasks(self.pipeline, true)
            .await
            .unwrap();
    }
}

const PLAIN: Kind = Kind {
    generator: false,
    supersede: false,
};
const GENERATOR: Kind = Kind {
    generator: true,
    ..PLAIN
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_barge_as_the_node_takes_up_work_stops_it() {
    for (kind, along_a_connection) in [
        (PLAIN, false),
        (PLAIN, true),
        (GENERATOR, false),
        (GENERATOR, true),
    ] {
        let mut run = start(kind);
        run.send("A", endless()).await;
        run.expect(Did::TookUp).await;
        if along_a_connection {
            run.send("S", text("stop")).await;
        } else {
            run.send("A", barge_in_envelope(None)).await;
        }
        run.handled().await;
        run.release.send(()).unwrap();
        run.send("A", text("after")).await;
        run.expect_output("after").await;
        if kind.generator {
            run.expect(Did::Cancelled(CancelReason::BargeIn)).await;
        }
        assert!(run.did.try_recv().is_err(), "the stopped work never ran");
        run.finish().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn newer_input_as_the_node_takes_up_work_replaces_it() {
    let mut run = start(Kind {
        supersede: true,
        ..GENERATOR
    });
    run.send("A", endless()).await;
    run.expect(Did::TookUp).await;
    run.send("A", text("newer")).await;
    run.handled().await;
    run.release.send(()).unwrap();
    run.expect_output("newer").await;
    run.expect(Did::Cancelled(CancelReason::Superseded)).await;
    run.finish().await;
}

/// The stop belongs to the work it met, also when the next work is taken up
/// at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_never_hits_the_next_work() {
    for kind in [PLAIN, GENERATOR] {
        let mut run = start(kind);
        for _ in 0..200 {
            run.send("A", endless()).await;
            run.until(Did::TookUp).await;
            run.release.send(()).unwrap();
            run.until(Did::Started).await;
            run.send("A", barge_in_envelope(None)).await;
        }
        run.finish().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_refused_by_protected_work_is_not_kept_for_later() {
    let mut run = start(GENERATOR);
    run.send("A", text("protected")).await;
    run.expect(Did::Started).await;
    run.send("A", endless()).await;
    run.send("A", barge_in_envelope(None)).await;
    run.handled().await;
    run.finish.notify_one();
    run.expect_output("protected").await;
    run.expect(Did::TookUp).await;
    run.release.send(()).unwrap();
    run.expect(Did::Started).await;
    run.handled().await;
    assert!(run.did.try_recv().is_err(), "the later work keeps running");
    run.finish().await;
}
