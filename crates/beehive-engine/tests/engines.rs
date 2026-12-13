use async_trait::async_trait;
use axum::{Json, Router, extract::State, http::HeaderMap, routing::post};
use beehive_core::{
    Action, BlobRef, BlobStore, Decision, Disposition, Engine, EngineError, EngineIo, Event,
    EventKind, Session, StoreResult, Task, Turn, Wakeup, WakeupState,
};
use beehive_engine::{OpenAi, OpenAiConfig, Pi, PiConfig};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    os::unix::fs::PermissionsExt,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

#[derive(Default)]
struct Durable {
    events: Mutex<Vec<Event>>,
    blobs: Mutex<HashMap<String, Vec<u8>>>,
}

impl Durable {
    fn event(&self, kind: EventKind) -> Event {
        let mut events = self.events.lock().unwrap();
        let sequence = events.len() as i64 + 1;
        let event = Event {
            id: sequence.to_string(),
            session_id: "session".into(),
            sequence,
            timestamp: 0,
            kind,
        };
        events.push(event.clone());
        event
    }

    fn input(&self, id: &str, text: &str) -> i64 {
        self.event(EventKind::Input {
            task_id: id.into(),
            source: "test".into(),
            message: text.into(),
        })
        .sequence
    }

    fn turn(&self, id: &str, trigger_sequence: i64, attempts: u32) -> Turn {
        let events = self.events.lock().unwrap().clone();
        Turn {
            session: Session {
                id: "session".into(),
                parent_id: None,
                fork_at: None,
                created_at: 0,
                revision: events.len() as i64,
                config: Value::Null,
                metadata: Value::Null,
            },
            wakeup: Wakeup {
                id: id.into(),
                session_id: "session".into(),
                trigger_sequence,
                task_id: Some(id.into()),
                due_at: 0,
                attempts,
                state: WakeupState::Running,
            },
            events,
        }
    }

    fn commit(&self, id: &str, decision: Decision) {
        for event in decision.events {
            self.event(event);
        }
        if let Disposition::Done {
            reply: Some(message),
        } = decision.disposition
        {
            self.event(EventKind::Output {
                task_id: Some(id.into()),
                message,
            });
        }
    }
}

#[async_trait]
impl EngineIo for Durable {
    async fn emit(&self, event: EventKind) -> StoreResult<Event> {
        Ok(self.event(event))
    }

    async fn get_session(&self, id: &str) -> StoreResult<Option<Session>> {
        Ok((id == "session").then(|| self.turn("task", 1, 0).session))
    }

    async fn list_children(&self, _: &str) -> StoreResult<Vec<Session>> {
        Ok(Vec::new())
    }

    async fn list_events(&self, _: &str, after: i64, limit: u32) -> StoreResult<Vec<Event>> {
        Ok(self
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.sequence > after)
            .take(limit as usize)
            .cloned()
            .collect())
    }

    async fn get_task(&self, _: &str) -> StoreResult<Option<Task>> {
        Ok(None)
    }

    fn blobs(&self) -> &dyn BlobStore {
        self
    }
}

#[async_trait]
impl BlobStore for Durable {
    async fn put(&self, media_type: &str, bytes: Vec<u8>) -> StoreResult<BlobRef> {
        let mut blobs = self.blobs.lock().unwrap();
        let blob = BlobRef {
            key: blobs.len().to_string(),
            size: bytes.len() as u64,
            media_type: media_type.into(),
        };
        blobs.insert(blob.key.clone(), bytes);
        Ok(blob)
    }

    async fn get(&self, blob: &BlobRef) -> StoreResult<Option<Vec<u8>>> {
        Ok(self.blobs.lock().unwrap().get(&blob.key).cloned())
    }
}

fn peer(dir: &Path) -> PiConfig {
    let path = dir.join("pi-peer");
    std::fs::write(&path, include_str!("support/pi_peer.py")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
    PiConfig::new(path, dir.to_path_buf())
}

fn assert_reply(decision: &Decision, expected: &str) {
    assert_eq!(
        decision.disposition,
        Disposition::Done {
            reply: Some(expected.into())
        }
    );
}

#[tokio::test]
async fn pi_restores_interrupted_work_and_commits_delegation() {
    let temp = tempfile::tempdir().unwrap();
    let config = peer(temp.path());
    let store = Durable::default();
    let trigger = store.input("recover", "interrupt");
    let engine = Pi::new(config.clone()).unwrap();
    let first = engine.run(store.turn("recover", trigger, 1), &store).await;
    assert!(matches!(first, Err(EngineError::Transient(_))), "{first:?}");
    drop(engine);
    assert!(store.events.lock().unwrap().iter().any(|e| matches!(
        &e.kind,
        EventKind::Custom { name, data } if name == "pi_activity" && data["event"]["result"] == "success"
    )));

    let engine = Pi::new(config.clone()).unwrap();
    let recovered = engine
        .run(store.turn("recover", trigger, 2), &store)
        .await
        .unwrap();
    assert_reply(&recovered, "recovered from prior checkpoint");
    store.commit("recover", recovered);
    drop(engine);

    let trigger = store.input("delegate", "delegate");
    let engine = Pi::new(config).unwrap();
    let delegation = engine
        .run(store.turn("delegate", trigger, 1), &store)
        .await
        .unwrap();
    assert_eq!(delegation.disposition, Disposition::Wait { until: None });
    let [
        Action::Create { session },
        Action::Send {
            session_id,
            message,
        },
    ] = &delegation.actions[..]
    else {
        panic!("expected a child creation and message");
    };
    assert_eq!(session.parent_id.as_deref(), Some("session"));
    assert_eq!(session_id, &session.id);
    assert_eq!(message.text, "child work");
    assert_eq!(session.metadata["parent_task_id"], "delegate");
}

#[tokio::test]
async fn pi_controls_use_native_rpc_without_prompting() {
    let temp = tempfile::tempdir().unwrap();
    let store = Durable::default();
    let engine = Pi::new(peer(temp.path())).unwrap();
    for (id, command, expected) in [
        ("list", "/model", "local/test"),
        ("set", "/model local/test", "已切换模型：local/test"),
        ("compact", "/compact keep this", "400 → 约 100"),
    ] {
        let trigger = store.input(id, command);
        let decision = engine
            .run(store.turn(id, trigger, 1), &store)
            .await
            .unwrap();
        assert!(
            matches!(&decision.disposition, Disposition::Done {reply: Some(message)} if message.text.contains(expected))
        );
        store.commit(id, decision);
    }
    assert!(
        !store.events.lock().unwrap().iter().any(
            |event| matches!(&event.kind, EventKind::Custom {name, ..} if name == "pi_started")
        )
    );
}

#[tokio::test]
async fn pi_new_resets_the_saved_native_session() {
    let temp = tempfile::tempdir().unwrap();
    let config = peer(temp.path());
    let store = Durable::default();
    let engine = Pi::new(config).unwrap();
    let trigger = store.input("first", "hello");
    let first = engine
        .run(store.turn("first", trigger, 1), &store)
        .await
        .unwrap();
    assert_reply(&first, "0:hello");
    store.commit("first", first);

    let trigger = store.input("new", "/new");
    let reset = engine
        .run(store.turn("new", trigger, 1), &store)
        .await
        .unwrap();
    assert!(
        reset
            .events
            .iter()
            .any(|event| matches!(event, EventKind::Checkpoint { .. }))
    );
    store.commit("new", reset);

    let trigger = store.input("after", "again");
    let after = engine
        .run(store.turn("after", trigger, 1), &store)
        .await
        .unwrap();
    assert_reply(&after, "0:again");
}

#[tokio::test]
async fn openai_runs_tools_and_excludes_future_input() {
    async fn completion(
        State(calls): State<Arc<AtomicUsize>>,
        headers: HeaderMap,
        Json(request): Json<Value>,
    ) -> Json<Value> {
        assert_eq!(headers["authorization"], "Bearer test-key");
        assert_eq!(request["model"], "mock");
        assert_eq!(request["tools"][0]["function"]["name"], "beehive_session");
        assert!(!request.to_string().contains("queued elsewhere"));
        let number = calls.fetch_add(1, Ordering::Relaxed);
        let choice = if number == 0 {
            assert_eq!(request["messages"][1]["content"], "start");
            json!({
                "finish_reason":"tool_calls",
                "message":{"content":null,"tool_calls":[{
                    "id":"call", "type":"function",
                    "function":{"name":"beehive_session","arguments":"{\"operation\":\"create\"}"}
                }]}
            })
        } else {
            let result = request["messages"][3]["content"].as_str().unwrap();
            assert!(result.contains("staged") && result.contains("session_id"));
            json!({"finish_reason":"stop","message":{"content":"created"}})
        };
        Json(json!({"choices":[choice]}))
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route("/v1/chat/completions", post(completion))
        .with_state(calls.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let engine = OpenAi::new(OpenAiConfig {
        endpoint,
        api_key: Some("test-key".into()),
        model: "mock".into(),
    })
    .unwrap();
    let store = Durable::default();
    store.input("earlier", "queued elsewhere");
    let trigger = store.input("current", "start");
    store.input("future", "queued elsewhere");
    let decision = engine
        .run(store.turn("current", trigger, 1), &store)
        .await
        .unwrap();
    assert_reply(&decision, "created");
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert!(matches!(&decision.actions[..], [Action::Create { .. }]));
    server.abort();
}
