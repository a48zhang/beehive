use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use beehive_core::{
    Action, Decision, Disposition, Engine, EngineError, EngineIo, EventKind, Message, NewSession,
    Store, Submission, Task, TaskState, Turn,
};
use beehive_sqlite::{FileBlobStore, SqliteStore};
use beehive_worker::{EngineRegistry, MemoryWriter, Worker, WorkerConfig};
use serde_json::Value;
use tempfile::TempDir;
use tokio::{
    sync::{Semaphore, mpsc},
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;

struct TestStore {
    data: TempDir,
    store: Arc<SqliteStore>,
}

impl TestStore {
    fn new() -> Self {
        let data = tempfile::tempdir().unwrap();
        let store = Arc::new(SqliteStore::open(data.path().join("sessions.db")).unwrap());
        Self { data, store }
    }

    fn worker(&self, engine: impl Engine + 'static, config: WorkerConfig) -> Worker {
        let mut engines = EngineRegistry::new();
        engines.register("default", engine);
        let blobs = FileBlobStore::open(self.data.path().join("blobs")).unwrap();
        Worker::new(self.store.clone(), Arc::new(blobs), engines, config).unwrap()
    }

    async fn submit(&self, session: &str, task: &str, at: i64) {
        self.store
            .submit(
                Submission {
                    session_id: session.into(),
                    task_id: task.into(),
                    source: "test".into(),
                    message: "do work".into(),
                    idempotency_key: None,
                    due_at: None,
                    config: Value::Null,
                },
                at,
            )
            .await
            .unwrap();
    }
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

struct Recover;

#[async_trait]
impl Engine for Recover {
    async fn run(&self, context: Turn, io: &dyn EngineIo) -> Result<Decision, EngineError> {
        assert!(context.events.iter().any(|event| matches!(
            &event.kind,
            EventKind::Progress { text } if text == "written before lease expiry"
        )));
        if context.wakeup.attempts == 2 {
            let blob = io
                .blobs()
                .put("text/plain", b"agent checkpoint".to_vec())
                .await?;
            io.emit(EventKind::Checkpoint {
                engine: "test".into(),
                blob,
            })
            .await?;
            return Err(EngineError::Transient("interrupted".into()));
        }
        assert_eq!(context.wakeup.attempts, 3);
        assert!(context.events.iter().any(|event| matches!(
            &event.kind,
            EventKind::Retry { error } if error == "interrupted"
        )));
        let blob = context
            .events
            .iter()
            .find_map(|event| match &event.kind {
                EventKind::Checkpoint { blob, .. } => Some(blob),
                _ => None,
            })
            .unwrap();
        assert_eq!(io.blobs().get(blob).await?.unwrap(), b"agent checkpoint");
        Ok(Decision::reply("recovered"))
    }
}

#[tokio::test]
async fn recovers_old_leases_and_retries_with_persisted_context() {
    let test = TestStore::new();
    let past = now() - 30_000;
    test.submit("session", "task", past).await;
    let old_claim = test.store.claim(past, 500).await.unwrap().unwrap();
    test.store
        .append(
            &old_claim,
            past,
            EventKind::Progress {
                text: "written before lease expiry".into(),
            },
        )
        .await
        .unwrap()
        .unwrap();

    let config = WorkerConfig {
        retry_base: Duration::from_millis(1),
        ..WorkerConfig::default()
    };
    assert!(
        test.worker(Recover, config.clone())
            .run_once()
            .await
            .unwrap()
    );

    // Recreate the worker before the retry to prove its recovery state lives in the store.
    let worker = test.worker(Recover, config);
    timeout(Duration::from_secs(2), async {
        while !worker.run_once().await.unwrap() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let task = test.store.get_task("task").await.unwrap().unwrap();
    assert_eq!(task.state, TaskState::Completed);
    assert_eq!(task.result.unwrap().text, "recovered");
    assert!(!worker.run_once().await.unwrap());
}

struct BlockedEngine {
    entered: mpsc::UnboundedSender<String>,
    release: Arc<Semaphore>,
}

#[async_trait]
impl Engine for BlockedEngine {
    async fn run(&self, context: Turn, _: &dyn EngineIo) -> Result<Decision, EngineError> {
        self.entered.send(context.session.id).unwrap();
        self.release.acquire().await.unwrap().forget();
        Ok(Decision::reply("finished"))
    }
}

#[tokio::test]
async fn runs_forks_concurrently_and_renews_running_turns() {
    let test = TestStore::new();
    test.submit("parent", "parent-first", now()).await;
    let (entered, mut starts) = mpsc::unbounded_channel();
    let release = Arc::new(Semaphore::new(0));
    let worker = test.worker(
        BlockedEngine {
            entered,
            release: release.clone(),
        },
        WorkerConfig {
            max_concurrency: 2,
            lease_duration: Duration::from_millis(300),
            poll_interval: Duration::from_millis(5),
            ..WorkerConfig::default()
        },
    );
    let shutdown = CancellationToken::new();
    let running = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { worker.run(shutdown).await }
    });

    assert_eq!(
        timeout(Duration::from_secs(2), starts.recv())
            .await
            .unwrap()
            .unwrap(),
        "parent"
    );
    test.store
        .create_session(
            NewSession {
                id: "fork".into(),
                parent_id: Some("parent".into()),
                fork_at: Some(1),
                config: Value::Null,
                metadata: Value::Null,
            },
            now(),
        )
        .await
        .unwrap();
    test.submit("parent", "parent-second", now()).await;
    test.submit("fork", "fork-task", now()).await;
    assert_eq!(
        timeout(Duration::from_secs(2), starts.recv())
            .await
            .unwrap()
            .unwrap(),
        "fork"
    );
    test.submit("independent", "independent-task", now()).await;
    assert!(
        timeout(Duration::from_millis(450), starts.recv())
            .await
            .is_err()
    );
    // Independent work is due, so any other returned claim would be an expired lease.
    let claim = test.store.claim(now(), 30_000).await.unwrap().unwrap();
    assert_eq!(claim.wakeup.session_id, "independent");
    release.add_permits(3);
    assert_eq!(
        timeout(Duration::from_secs(2), starts.recv())
            .await
            .unwrap()
            .unwrap(),
        "parent"
    );
    test.store
        .cancel_task("independent-task", now())
        .await
        .unwrap();
    shutdown.cancel();
    running.await.unwrap().unwrap();
}

#[derive(Clone, Copy)]
enum ChildOutcome {
    Reply,
    Complete,
    Fail,
}

struct Delegate(ChildOutcome);

#[async_trait]
impl Engine for Delegate {
    async fn run(&self, context: Turn, io: &dyn EngineIo) -> Result<Decision, EngineError> {
        let trigger = context
            .events
            .iter()
            .find(|event| event.sequence == context.wakeup.trigger_sequence)
            .unwrap();
        match &trigger.kind {
            EventKind::Input { .. } => Ok(Decision {
                disposition: Disposition::Wait { until: None },
                reply_to: None,
                events: Vec::new(),
                actions: vec![
                    Action::Create {
                        session: NewSession {
                            id: "child".into(),
                            parent_id: Some(context.session.id),
                            fork_at: Some(trigger.sequence),
                            config: Value::Null,
                            metadata: Value::Null,
                        },
                    },
                    Action::Send {
                        session_id: "child".into(),
                        message: "work for child".into(),
                    },
                ],
            }),
            EventKind::Message {
                from_session_id,
                message,
            } if context.session.id == "child" => {
                assert_eq!(from_session_id, "parent");
                assert_eq!(message.text, "work for child");
                assert!(matches!(context.events[0].kind, EventKind::Input { .. }));
                match self.0 {
                    ChildOutcome::Reply => Ok(Decision::reply("child completed")),
                    ChildOutcome::Complete => Ok(Decision {
                        disposition: Disposition::Done { reply: None },
                        reply_to: None,
                        events: Vec::new(),
                        actions: Vec::new(),
                    }),
                    ChildOutcome::Fail => {
                        Err(EngineError::Permanent("child could not finish".into()))
                    }
                }
            }
            EventKind::Message {
                from_session_id,
                message,
            } => {
                let children = io.list_children(&context.session.id).await?;
                assert_eq!(children.len(), 1);
                assert_eq!(&children[0].id, from_session_id);
                assert_eq!(message.text, "child completed");
                let child_history = io.list_events(from_session_id, 0, 10).await?;
                assert!(
                    child_history
                        .iter()
                        .any(|event| matches!(&event.kind, EventKind::Output { .. }))
                );
                let mut decision = Decision::reply("parent received child result");
                decision.reply_to = Some("task".into());
                Ok(decision)
            }
            EventKind::Wake {
                from_session_id: Some(child),
                reason,
            } => {
                assert_eq!(child, "child");
                let history = io.list_events(child, 0, 10).await?;
                let outcome = &history.last().unwrap().kind;
                match self.0 {
                    ChildOutcome::Reply => panic!("child replies arrive as messages"),
                    ChildOutcome::Complete => {
                        assert_eq!(reason, "child_completed");
                        assert!(matches!(outcome, EventKind::Completed { task_id: None }));
                    }
                    ChildOutcome::Fail => {
                        assert_eq!(reason, "child_failed");
                        assert!(
                            matches!(outcome, EventKind::Failed { error, .. } if error == "child could not finish")
                        );
                    }
                }
                let task = io.get_task("task").await?.unwrap();
                assert_eq!(task.state, TaskState::Waiting);
                let mut decision = Decision::reply("parent handled terminal child outcome");
                decision.reply_to = Some(task.id);
                Ok(decision)
            }
            event => panic!("unexpected trigger: {event:?}"),
        }
    }
}

#[tokio::test]
async fn child_result_resumes_a_waiting_parent_with_one_worker_slot() {
    let test = TestStore::new();
    test.submit("parent", "task", now()).await;
    let worker = test.worker(
        Delegate(ChildOutcome::Reply),
        WorkerConfig {
            max_concurrency: 1,
            poll_interval: Duration::from_millis(5),
            ..WorkerConfig::default()
        },
    );
    let shutdown = CancellationToken::new();
    let running = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { worker.run(shutdown).await }
    });

    let task = timeout(Duration::from_secs(2), async {
        loop {
            let task = test.store.get_task("task").await.unwrap().unwrap();
            if matches!(task.state, TaskState::Completed | TaskState::Failed) {
                break task;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    shutdown.cancel();
    running.await.unwrap().unwrap();
    assert_eq!(task.state, TaskState::Completed, "{:?}", task.error);
    assert_eq!(task.result.unwrap().text, "parent received child result");
}

struct CheckMemory(mpsc::UnboundedSender<(Task, Message)>);

#[async_trait]
impl MemoryWriter for CheckMemory {
    fn scope(&self) -> &str {
        "test-scope"
    }

    async fn write_turn(&self, task: &Task, reply: &Message) -> Result<(), EngineError> {
        self.0.send((task.clone(), reply.clone())).unwrap();
        Ok(())
    }
}

#[tokio::test]
async fn writes_the_resumed_parent_reply_once_without_the_child_reply() {
    let test = TestStore::new();
    test.submit("parent", "task", now()).await;
    let (send, mut written) = mpsc::unbounded_channel();
    let worker = test
        .worker(Delegate(ChildOutcome::Reply), WorkerConfig::default())
        .with_memory_writer(Arc::new(CheckMemory(send)))
        .await
        .unwrap();

    assert!(worker.run_once().await.unwrap()); // Parent waits.
    assert!(worker.run_once().await.unwrap()); // Child replies.
    assert!(worker.run_once().await.unwrap()); // Parent completes its task.
    let task = test.store.get_task("task").await.unwrap().unwrap();
    assert_eq!(task.state, TaskState::Completed);
    assert!(written.try_recv().is_err());

    assert!(worker.run_once().await.unwrap()); // Memory write runs separately.
    let (input, reply) = written.try_recv().unwrap();
    assert_eq!(input.id, task.id);
    assert_eq!(input.message.text, "do work");
    assert_eq!(reply.text, "parent received child result");
    assert!(!worker.run_once().await.unwrap());
}

#[tokio::test]
async fn parent_handles_replyless_child_completion_and_failure_after_worker_restart() {
    for outcome in [ChildOutcome::Complete, ChildOutcome::Fail] {
        let test = TestStore::new();
        test.submit("parent", "task", now()).await;
        let config = WorkerConfig {
            max_concurrency: 1,
            ..WorkerConfig::default()
        };
        let worker = test.worker(Delegate(outcome), config.clone());
        assert!(worker.run_once().await.unwrap());
        assert!(worker.run_once().await.unwrap());
        drop(worker);

        let restarted = test.worker(Delegate(outcome), config);
        assert!(restarted.run_once().await.unwrap());
        let task = test.store.get_task("task").await.unwrap().unwrap();
        assert_eq!(task.state, TaskState::Completed, "{:?}", task.error);
        assert_eq!(
            task.result.unwrap().text,
            "parent handled terminal child outcome"
        );
        assert!(!restarted.run_once().await.unwrap());
    }
}
