use std::{
    collections::HashMap, fs, os::unix::fs::PermissionsExt, process::Stdio, sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
};
use beehive_core::{Event, EventKind, Store, TaskState};
use beehive_sqlite::SqliteStore;
use beehive_worker::MEMORY_SESSION_ID;
use pi_channel_core::secrets::private_write;
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    process::{Child, Command},
    sync::{Mutex, Notify, mpsc},
    time,
};

const KEY: &str = "0123456789abcdef0123456789abcdef";
const USER: &str = "beehive-memory-test";
const FACT: &str = "My travel mug is purple.";
const QUESTION: &str = "What color is my travel mug?";
const TIMEOUT: Duration = Duration::from_secs(8);

#[tokio::test]
async fn writes_and_recalls_memory_after_a_worker_restart() -> Result<()> {
    let (writes, mut requests) = mpsc::unbounded_channel();
    let mem0 = Arc::new(MockMem0 {
        writes,
        memories: Mutex::new(HashMap::new()),
        release_failure: Notify::new(),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let app = Router::new()
        .route("/memories", post(write_memory))
        .route("/search", post(search_memory))
        .with_state(mem0.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await });

    let test = Runtime::new(endpoint).await?;
    let mut worker = test.worker(false)?;
    let source_task = test.send("source", FACT, "source-message").await?;
    let write = next_write(&mut requests).await?;
    assert_eq!(write.key, source_task);
    assert_eq!(
        write.body["messages"],
        json!([
            {"role": "user", "content": FACT},
            {"role": "assistant", "content": format!("0:{FACT}")},
        ])
    );
    assert_eq!(write.body["user_id"], USER);
    assert_eq!(write.body["metadata"]["session_id"], "source");
    assert_eq!(write.body["metadata"]["task_id"], source_task);
    // The accepted memory request is still waiting on a response.
    assert_eq!(test.reply(&source_task).await?, format!("0:{FACT}"));

    mem0.release_failure.notify_one();
    let retried = test
        .wait_for_memory(|events| {
            events
                .iter()
                .any(|event| matches!(event.kind, EventKind::Retry { .. }))
        })
        .await?;
    assert_eq!(memory_jobs(&retried), 1);
    assert_eq!(test.reply(&source_task).await?, format!("0:{FACT}"));
    worker.kill().await?;

    let mut worker = test.worker(false)?;
    assert_eq!(next_write(&mut requests).await?, write);
    test.wait_for_memory(|events| memory_completions(events) == 1)
        .await?;
    assert_eq!(mem0.memories.lock().await.len(), 1);
    assert_eq!(
        test.send("source", FACT, "source-message").await?,
        source_task
    );

    let reader_task = test.send("reader", QUESTION, "reader-message").await?;
    let reader_reply = test.reply(&reader_task).await?;
    assert!(
        reader_reply.starts_with(&format!("0:{QUESTION}")),
        "{reader_reply}"
    );
    assert!(
        reader_reply.contains("Optional recalled memories:"),
        "{reader_reply}"
    );
    assert!(reader_reply.contains(FACT), "{reader_reply}");
    let reader_write = next_write(&mut requests).await?;
    assert_eq!(reader_write.key, reader_task);
    assert_eq!(reader_write.body["messages"][0]["content"], QUESTION);
    test.wait_for_memory(|events| memory_completions(events) == 2)
        .await?;

    let control = test.send("reader", "/new", "reset-reader").await?;
    assert_eq!(test.reply(&control).await?, "已新建会话。");
    worker.kill().await?;
    let mut worker = test.worker(true)?;
    let disabled = test.send("disabled", QUESTION, "disabled-message").await?;
    assert!(test.reply(&disabled).await?.contains(FACT));
    worker.kill().await?;

    let events = test.store.list_events(MEMORY_SESSION_ID, 0, 100).await?;
    assert_eq!(memory_jobs(&events), 2);
    assert_eq!(memory_completions(&events), 2);
    assert!(requests.try_recv().is_err());
    assert!(
        test.store
            .claim(chrono::Utc::now().timestamp_millis() + 60_000, 30_000)
            .await?
            .is_none()
    );
    server.abort();
    Ok(())
}

struct Runtime {
    home: tempfile::TempDir,
    store: SqliteStore,
    endpoint: String,
}

impl Runtime {
    async fn new(endpoint: String) -> Result<Self> {
        let home = tempfile::tempdir()?;
        let peer = home.path().join("pi-peer");
        fs::write(
            &peer,
            include_str!("../../beehive-engine/tests/support/pi_peer.py"),
        )?;
        fs::set_permissions(&peer, fs::Permissions::from_mode(0o700))?;
        private_write(&home.path().join("mem0-key"), KEY.as_bytes())?;
        let store = SqliteStore::open(home.path().join("beehive.sqlite3"))?;
        let test = Self {
            home,
            store,
            endpoint,
        };
        test.cli(&["init", "--engine", "pi"]).await?;
        Ok(test)
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_beehive"));
        command
            .arg("--home")
            .arg(self.home.path())
            .env_remove("BEEHIVE_CLOUD_URL")
            .env_remove("BEEHIVE_CLOUD_TOKEN_FILE")
            .env_remove("BEEHIVE_OPENAI_ENDPOINT")
            .env("BEEHIVE_PI_EXECUTABLE", self.home.path().join("pi-peer"))
            .env("BEEHIVE_PI_CWD", self.home.path())
            .env("PI_RUNTIME_MEM0_URL", &self.endpoint)
            .env("PI_RUNTIME_MEM0_USER", USER)
            .env(
                "PI_RUNTIME_MEM0_KEY_FILE",
                self.home.path().join("mem0-key"),
            )
            .env_remove("BEEHIVE_MEM0_WRITEBACK")
            .kill_on_drop(true);
        command
    }

    async fn cli(&self, args: &[&str]) -> Result<String> {
        let output = self.command().args(args).output().await?;
        ensure!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(String::from_utf8(output.stdout)?.trim().into())
    }

    fn worker(&self, disable_writeback: bool) -> Result<Child> {
        let mut command = self.command();
        if disable_writeback {
            command.env("BEEHIVE_MEM0_WRITEBACK", "off");
        }
        Ok(command.arg("worker").stdout(Stdio::null()).spawn()?)
    }

    async fn send(&self, session: &str, message: &str, key: &str) -> Result<String> {
        self.cli(&["send", session, message, "--key", key]).await
    }

    async fn reply(&self, id: &str) -> Result<String> {
        time::timeout(TIMEOUT, async {
            loop {
                let task = self.store.get_task(id).await?.context("No task")?;
                match task.state {
                    TaskState::Completed => return Ok(task.result.context("No reply")?.text),
                    TaskState::Failed | TaskState::Cancelled => {
                        anyhow::bail!("Task {id} ended in {:?}: {:?}", task.state, task.error)
                    }
                    _ => time::sleep(Duration::from_millis(15)).await,
                }
            }
        })
        .await
        .with_context(|| format!("Task {id} did not finish"))?
    }

    async fn wait_for_memory(&self, ready: impl Fn(&[Event]) -> bool) -> Result<Vec<Event>> {
        time::timeout(TIMEOUT, async {
            loop {
                let events = self.store.list_events(MEMORY_SESSION_ID, 0, 100).await?;
                if ready(&events) {
                    return Ok(events);
                }
                time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .context("Expected memory queue events did not appear")?
    }
}

fn memory_jobs(events: &[Event]) -> usize {
    events
        .iter()
        .filter(|event| matches!(event.kind, EventKind::Message { .. }))
        .count()
}

fn memory_completions(events: &[Event]) -> usize {
    events
        .iter()
        .filter(|event| matches!(event.kind, EventKind::Completed { .. }))
        .count()
}

#[derive(Debug, PartialEq, Eq)]
struct WriteRequest {
    key: String,
    body: Value,
}

struct MockMem0 {
    writes: mpsc::UnboundedSender<WriteRequest>,
    memories: Mutex<HashMap<String, Value>>,
    release_failure: Notify,
}

async fn next_write(requests: &mut mpsc::UnboundedReceiver<WriteRequest>) -> Result<WriteRequest> {
    time::timeout(TIMEOUT, requests.recv())
        .await
        .context("Mem0 did not receive a write")?
        .context("Mem0 mock stopped")
}

async fn write_memory(
    State(mem0): State<Arc<MockMem0>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> StatusCode {
    assert_eq!(headers["x-api-key"], KEY);
    let key = headers["idempotency-key"].to_str().unwrap().to_owned();
    let first = {
        let mut memories = mem0.memories.lock().await;
        let first = memories.is_empty();
        memories.entry(key.clone()).or_insert_with(|| body.clone());
        first
    };
    mem0.writes.send(WriteRequest { key, body }).unwrap();
    if first {
        // Simulate a backend that committed the write but failed to acknowledge it.
        mem0.release_failure.notified().await;
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::NO_CONTENT
    }
}

async fn search_memory(
    State(mem0): State<Arc<MockMem0>>,
    headers: HeaderMap,
    Json(query): Json<Value>,
) -> Json<Value> {
    assert_eq!(headers["x-api-key"], KEY);
    assert_eq!(query["filters"]["user_id"], USER);
    let mut results = Vec::new();
    if query["query"] == QUESTION {
        let memories = mem0.memories.lock().await;
        results.extend(memories.values().filter(|record| record["metadata"]["session_id"] == "source").map(|record| {
            json!({"memory": record["messages"][0]["content"], "metadata": record["metadata"]})
        }));
    }
    Json(json!({"results": results}))
}
