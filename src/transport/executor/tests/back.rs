//! Back connections (openspec: add-back-connections): a node hands results
//! back to a node that comes earlier, such as a worker to the node that asked.
use super::*;
use crate::nodes::{ports::PortKind, InstanceScope, StreamingNode, StreamingNodeFactory};
use crate::transport::session_control::{barge_in_envelope, wrap_aux_port};
use crate::transport::{Participant, SessionHandle};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const LONG: Duration = Duration::from_secs(20);

fn text(value: impl Into<String>) -> RuntimeData {
    RuntimeData::Text(value.into())
}

#[derive(Default)]
struct Shared {
    /// Lets `Talk` go on after "hold:x".
    go: tokio::sync::Notify,
    /// Frames `Double` has passed on.
    doubled: AtomicUsize,
}

enum Role {
    /// "ask:x" orders work on the port `work`; an answer goes to the client.
    /// "hold:x" orders it too, and then waits before it takes the next input.
    Talk,
    /// Answers an order with `pieces` results, `ms` apart.
    Think,
    /// Sends everything on twice, `budget` frames in all.
    Double,
    Pass,
}

struct Node {
    role: Role,
    params: Value,
    shared: Arc<Shared>,
}

#[async_trait::async_trait]
impl crate::nodes::AsyncStreamingNode for Node {
    fn node_type(&self) -> &str {
        "Node"
    }
    async fn process(&self, data: RuntimeData) -> Result<RuntimeData> {
        Ok(data)
    }
    async fn process_streaming_with_ctx<F>(
        &self,
        data: RuntimeData,
        _ctx: &dyn crate::nodes::NodeRuntimeContextRead,
        mut callback: F,
    ) -> Result<usize>
    where
        F: FnMut(RuntimeData) -> Result<()> + Send,
    {
        match (&self.role, &data) {
            (Role::Pass, _) => callback(data)?,
            (Role::Talk, RuntimeData::Text(t)) if t == "stop" => {
                let RuntimeData::Json(barge) = barge_in_envelope(None) else {
                    unreachable!()
                };
                callback(wrap_aux_port("work", RuntimeData::Json(barge)))?;
            }
            (Role::Talk, RuntimeData::Text(t)) => {
                let (how, ask) = t.split_once(':').unwrap();
                let order = RuntimeData::Json(json!({"ask": ask}));
                callback(wrap_aux_port("work", order))?;
                if how == "hold" {
                    self.shared.go.notified().await;
                }
            }
            (Role::Talk, RuntimeData::Json(answer)) => {
                let answer = answer["answer"].as_str().unwrap_or("?");
                callback(text(answer))?;
            }
            (Role::Think, RuntimeData::Json(order)) => {
                let ask = order["ask"].as_str().unwrap_or("?");
                if self.params["fails_on"] == ask {
                    return Err(Error::InvalidData("no idea".into()));
                }
                for n in 0..self.params["pieces"].as_u64().unwrap_or(1) {
                    if let Some(ms) = self.params["ms"].as_u64() {
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                    }
                    let answer = RuntimeData::Json(json!({"answer": format!("{ask}.{n}")}));
                    callback(match self.params["port"].as_str() {
                        Some(port) => wrap_aux_port(port, answer),
                        None => answer,
                    })?;
                }
                if self.params["port"].is_string() {
                    callback(text(format!("log:{ask}")))?;
                }
            }
            (Role::Double, _) => {
                let budget = self.params["budget"].as_u64().unwrap() as usize;
                for _ in 0..2 {
                    if self.shared.doubled.fetch_add(1, Ordering::SeqCst) < budget {
                        callback(data.clone())?;
                    }
                }
            }
            _ => {}
        }
        Ok(0)
    }
}

struct Factory(&'static str, Arc<Shared>);

impl StreamingNodeFactory for Factory {
    fn create(
        &self,
        _: String,
        params: &Value,
        _: Option<String>,
    ) -> Result<Box<dyn StreamingNode>> {
        let role = match self.0 {
            "Talk" => Role::Talk,
            "Think" => Role::Think,
            "Double" => Role::Double,
            _ => Role::Pass,
        };
        Ok(Box::new(crate::nodes::AsyncNodeWrapper(Arc::new(Node {
            role,
            params: params.clone(),
            shared: self.1.clone(),
        }))))
    }
    fn node_type(&self) -> &str {
        self.0
    }
    fn output_port_kinds(&self) -> HashMap<String, PortKind> {
        let port = match self.0 {
            "Talk" => "work",
            "Think" => "done",
            _ => return HashMap::new(),
        };
        HashMap::from([(port.to_string(), PortKind::Stream)])
    }
}

async fn executor() -> (Arc<PipelineExecutor>, Arc<Shared>) {
    let executor = Arc::new(PipelineExecutor::new().unwrap());
    let shared = Arc::new(Shared::default());
    for node_type in ["Talk", "Think", "Double", "Pass"] {
        let factory = Factory(node_type, shared.clone());
        executor.register_factory(Arc::new(factory)).await;
    }
    (executor, shared)
}

fn manifest(nodes: Value, connections: Value) -> Arc<Manifest> {
    let manifest = json!({"version": "v1", "metadata": {"name": "back"},
        "nodes": nodes, "connections": connections});
    Arc::new(serde_json::from_value(manifest).unwrap())
}

/// A node that talks, a worker it asks, and the way to the client.
fn worker(think: Value) -> Arc<Manifest> {
    manifest(
        json!([
            {"id": "talk", "node_type": "Talk"},
            {"id": "think", "node_type": "Think", "params": think},
            {"id": "out", "node_type": "Pass"},
        ]),
        json!([
            {"from": "talk", "from_port": "work", "to": "think"},
            {"from": "think", "to": "talk", "back": true},
            {"from": "talk", "to": "out"},
        ]),
    )
}

async fn ask(session: &SessionHandle, input: &str) {
    session
        .send_input(TransportData::new(text(input)))
        .await
        .unwrap();
}

async fn next(session: &mut SessionHandle) -> Option<String> {
    let output = tokio::time::timeout(LONG, session.recv_output()).await;
    match output.expect("the session stands still").unwrap()?.data {
        RuntimeData::Text(t) => Some(t),
        RuntimeData::Json(j) => Some(j["answer"].as_str()?.to_string()),
        other => panic!("unexpected output {other:?}"),
    }
}

/// Everything the session still delivers until it has ended by itself.
async fn rest(mut session: SessionHandle) -> Vec<String> {
    session.signal_input_complete();
    let mut all = Vec::new();
    while let Some(output) = next(&mut session).await {
        all.push(output);
    }
    tokio::time::timeout(LONG, session.wait())
        .await
        .expect("the session did not end")
        .unwrap();
    all
}

fn answers(asks: std::ops::Range<u32>, pieces: u32) -> Vec<String> {
    asks.flat_map(|ask| (0..pieces).map(move |n| format!("{ask}.{n}")))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn results_come_back_in_order() {
    let (executor, _) = executor().await;
    let mut session = executor
        .create_session(worker(json!({"pieces": 3})))
        .await
        .unwrap();
    for round in 0..50 {
        ask(&session, &format!("ask:{round}")).await;
        for expected in answers(round..round + 1, 3) {
            assert_eq!(next(&mut session).await.as_deref(), Some(&*expected));
        }
    }
    session.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_that_ends_by_itself_waits_for_results_on_their_way() {
    let (executor, _) = executor().await;
    // At every stage: waiting, in work, on the way back, long delivered.
    for (asks, pieces, ms) in [(0, 1, 0), (1, 1, 0), (5, 3, 10), (200, 5, 0), (1, 1, 300)] {
        let session = executor
            .create_session(worker(json!({"pieces": pieces, "ms": ms})))
            .await
            .unwrap();
        for n in 0..asks {
            ask(&session, &format!("ask:{n}")).await;
        }
        assert_eq!(rest(session).await, answers(0..asks, pieces));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_back_connection_works_without_a_circle_and_among_several() {
    let (executor, _) = executor().await;
    let manifest = manifest(
        json!([
            {"id": "talk", "node_type": "Talk"},
            {"id": "one", "node_type": "Think", "params": {"port": "done"}},
            {"id": "two", "node_type": "Think", "params": {"pieces": 2}},
            {"id": "notes", "node_type": "Pass"},
            {"id": "side", "node_type": "Pass"},
            {"id": "out", "node_type": "Pass"},
        ]),
        json!([
            // Fan-out: both workers get every order.
            {"from": "talk", "from_port": "work", "to": "one"},
            {"from": "talk", "from_port": "work", "to": "two"},
            // Only what the worker emits on that port comes back.
            {"from": "one", "from_port": "done", "to": "talk", "back": true},
            {"from": "one", "to": "notes"},
            // One output goes back to two nodes; `side` is in no circle.
            {"from": "two", "to": "talk", "back": true},
            {"from": "two", "to": "side", "back": true},
            {"from": "notes", "to": "out"},
            {"from": "talk", "to": "out"},
            {"from": "side", "to": "out"},
        ]),
    );
    let session = executor.create_session(manifest).await.unwrap();
    ask(&session, "ask:x").await;
    let mut all = rest(session).await;
    all.sort();
    // `one` and `two` by way of `talk`, `two` by way of `side`, and the input
    // itself: only back connections feed `side`, so it is a source too.
    let expected = ["ask:x", "log:x", "x.0", "x.0", "x.0", "x.1", "x.1"];
    assert_eq!(all, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_error_or_a_stop_in_the_worker_leaves_the_circle_working() {
    let (executor, _) = executor().await;
    let params = json!({"fails_on": "bad", "pieces": 1, "ms": 20});
    let mut session = executor.create_session(worker(params)).await.unwrap();
    let errors = executor.control_bus().get(&session.session_id).unwrap();
    for input in ["ask:bad", "ask:good"] {
        ask(&session, input).await;
    }
    assert_eq!(next(&mut session).await.as_deref(), Some("good.0"));
    let errors = errors.telemetry().unwrap().node_errors();
    assert!(errors.iter().any(|(node, _)| node == "think"), "{errors:?}");

    for input in ["ask:stopped", "stop", "ask:again"] {
        ask(&session, input).await;
    }
    assert_eq!(rest(session).await, ["again.0"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_queue_refuses_what_comes_back_and_the_worker_goes_on() {
    let (executor, shared) = executor().await;
    let session = executor
        .create_session(worker(json!({"pieces": 5000})))
        .await
        .unwrap();
    let bus = executor.control_bus().get(&session.session_id).unwrap();
    let edge = || {
        let telemetry = bus.telemetry().unwrap();
        let edge = telemetry.edge(1).unwrap();
        let read = |n: &std::sync::atomic::AtomicU64| n.load(Ordering::Relaxed);
        (read(&edge.frames), read(&edge.drops))
    };
    ask(&session, "hold:many").await;
    // Well before `talk` goes on, the worker has got rid of every result.
    let started = Instant::now();
    while edge().0 + edge().1 < 5000 {
        assert!(started.elapsed() < LONG, "the worker waits: {:?}", edge());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    shared.go.notify_one();
    let (delivered, refused) = edge();
    let errors = bus.telemetry().unwrap().node_errors();
    assert!(refused > 0);
    let told = |(node, error): &(String, crate::telemetry::ErrorInfo)| {
        node == "talk" && error.message.contains("does not wait")
    };
    assert!(errors.iter().any(told), "{errors:?}");
    assert_eq!(rest(session).await.len() as u64, delivered);
    assert_eq!(delivered + refused, 5000);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_circle_that_makes_more_and_more_does_not_block() {
    let (executor, shared) = executor().await;
    let budget = 200_000;
    let params = json!({"budget": budget});
    let manifest = manifest(
        json!([
            {"id": "a", "node_type": "Double", "params": params},
            {"id": "b", "node_type": "Double", "params": params},
        ]),
        json!([{"from": "a", "to": "b"}, {"from": "b", "to": "a", "back": true}]),
    );
    let mut session = executor.create_session(manifest.clone()).await.unwrap();
    ask(&session, "x").await;
    let started = Instant::now();
    while shared.doubled.load(Ordering::SeqCst) < budget {
        assert!(started.elapsed() < 3 * LONG, "the circle stands still");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    session.signal_input_complete();
    tokio::time::timeout(LONG, session.wait())
        .await
        .unwrap()
        .unwrap();

    // And one that never comes to rest still closes when it is told to.
    shared.doubled.store(0, Ordering::SeqCst);
    let endless = json!({"budget": u32::MAX});
    let mut manifest = (*manifest).clone();
    for node in &mut manifest.nodes {
        node.params = endless.clone();
    }
    let mut session = executor.create_session(Arc::new(manifest)).await.unwrap();
    ask(&session, "x").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    session.signal_input_complete();
    tokio::time::sleep(Duration::from_millis(50)).await;
    tokio::time::timeout(LONG, session.close())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_result_comes_back_to_the_participant_who_asked() {
    let (executor, _) = executor().await;
    let mut manifest = (*worker(json!({"pieces": 2, "ms": 5}))).clone();
    for node in &mut manifest.nodes {
        node.instance_scope = Some(InstanceScope::PerParticipant);
    }
    let mut session = executor.create_session(Arc::new(manifest)).await.unwrap();
    let who = |name: &str| {
        let role = crate::transport::data::participant::role::USER;
        session
            .join_participant(Participant::new(name, role))
            .unwrap()
    };
    let (alice, bob) = (who("alice"), who("bob"));
    for n in 0..5 {
        for (handle, name) in [(&alice, "alice"), (&bob, "bob")] {
            let order = text(format!("ask:{name}-{n}"));
            handle.send(TransportData::new(order)).await.unwrap();
        }
    }
    drop((alice, bob));
    session.signal_input_complete();
    let mut count = 0;
    while let Some(output) = tokio::time::timeout(LONG, session.recv_output())
        .await
        .expect("the session stands still")
        .unwrap()
    {
        let id = &output.metadata[crate::transport::data::participant::ID];
        let RuntimeData::Text(answer) = &output.data else {
            panic!()
        };
        assert!(answer.starts_with(&format!("{id}-")), "{id} got {answer}");
        count += 1;
    }
    assert_eq!(count, 20);
}

#[tokio::test]
async fn a_circle_without_the_mark_is_refused_and_told_about_it() {
    let (executor, _) = executor().await;
    let mut manifest = (*worker(json!({}))).clone();
    manifest.connections[1].back = false;
    let error = executor
        .create_session(Arc::new(manifest.clone()))
        .await
        .err()
        .expect("refused")
        .to_string();
    for part in ["cycle", "talk -> think -> talk", "\"back\": true"] {
        assert!(error.contains(part), "{error}");
    }
    let report = executor.validate_manifest_report(&manifest, &[]).await;
    assert!(!report.valid);
    let errors = serde_json::to_string(&report.errors).unwrap();
    assert!(errors.contains(r#"\"back\": true"#), "{errors}");
}

#[tokio::test]
async fn the_mark_is_shown_and_old_manifests_stay_as_they_are() {
    let (executor, _) = executor().await;
    let manifest = worker(json!({}));
    let report = executor.validate_manifest_report(&manifest, &[]).await;
    assert!(report.valid, "{:?}", report.errors);
    assert_eq!(
        report
            .connections
            .iter()
            .map(|c| c.back)
            .collect::<Vec<_>>(),
        [false, true, false]
    );

    let mut session = executor.create_session(manifest.clone()).await.unwrap();
    let bus = executor.control_bus().get(&session.session_id).unwrap();
    let descriptor = serde_json::to_value(&*bus.descriptor().unwrap()).unwrap();
    session.close().await.unwrap();
    let edges: Vec<(&str, &str, bool)> = descriptor["edges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| {
            let name = |end: &str| e[end].as_str().unwrap();
            (
                name("from"),
                name("to"),
                e.get("back") == Some(&json!(true)),
            )
        })
        .collect();
    let client = crate::telemetry::descriptor::CLIENT_NODE_ID;
    assert_eq!(
        edges,
        [
            ("talk", "think", false),
            ("think", "talk", true),
            ("talk", "out", false),
            (client, "talk", false),
            ("out", client, false),
        ]
    );
    assert!(descriptor["edges"][0].get("back").is_none());

    let json = serde_json::to_value(&*manifest).unwrap();
    assert_eq!(json["connections"][1]["back"], true);
    assert!(json["connections"][0].get("back").is_none());
}

#[tokio::test]
async fn an_executor_that_runs_every_node_once_refuses_it() {
    let manifest = worker(json!({}));
    let error = crate::executor::Executor::new()
        .execute(&manifest)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("'think' -> 'talk'"), "{error}");
    assert!(error.contains("streaming session"), "{error}");
}
