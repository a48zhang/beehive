use std::{path::Path, process::Stdio, time::Duration};

use beehive_cloud::CloudStore;
use beehive_core::*;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    time::timeout,
};

fn new_session(id: &str, fork_at: Option<i64>) -> NewSession {
    NewSession {
        id: id.into(),
        parent_id: None,
        fork_at,
        config: json!({"engine":"example"}),
        metadata: Value::Null,
    }
}

async fn verify(store: &dyn Store, blobs: &dyn BlobStore) -> StoreResult<()> {
    let attachment = blobs.put("text/plain", b"hello".to_vec()).await?;
    assert_eq!(blobs.get(&attachment).await?, Some(b"hello".to_vec()));
    store
        .import_session(new_session("old-pi", None), attachment.clone(), 10)
        .await?;
    let imported = store.list_events("old-pi", 0, 5).await?;
    assert_eq!(imported.len(), 1);
    assert_eq!(
        imported[0].kind,
        EventKind::Checkpoint {
            engine: "pi".into(),
            blob: attachment
        }
    );
    assert!(store.claim(10, 10).await?.is_none());

    let original = Submission {
        task_id: "task".into(),
        session_id: "parent".into(),
        source: "test".into(),
        idempotency_key: Some("same".into()),
        message: "please delegate".into(),
        due_at: Some(100),
        config: json!({"engine":"example"}),
    };
    assert_eq!(store.submit(original.clone(), 10).await?, "task");
    assert_eq!(
        store
            .submit(
                Submission {
                    task_id: "duplicate".into(),
                    ..original.clone()
                },
                20
            )
            .await?,
        "task"
    );
    assert!(matches!(
        store
            .submit(
                Submission {
                    task_id: "conflict".into(),
                    session_id: "elsewhere".into(),
                    ..original.clone()
                },
                20,
            )
            .await,
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(
        store.get_session("parent").await?.unwrap().config,
        original.config
    );
    assert!(store.claim(99, 10).await?.is_none());

    let expired = store.claim(100, 10).await?.unwrap();
    assert!(store.claim(109, 10).await?.is_none());
    assert!(!store.cancel_task("task", 109).await?);
    let recovered = store.claim(110, 10).await?.unwrap();
    assert_eq!(recovered.wakeup.id, expired.wakeup.id);
    assert_eq!(recovered.wakeup.attempts, 2);
    assert_ne!(recovered.lease_token, expired.lease_token);
    assert!(
        store
            .append(
                &expired,
                110,
                EventKind::Progress {
                    text: "late".into()
                }
            )
            .await?
            .is_none()
    );
    assert!(
        !store
            .complete(
                &expired,
                110,
                Completion::Decision {
                    decision: Decision::reply("late")
                }
            )
            .await?
    );

    let parent_wait = Decision {
        disposition: Disposition::Wait { until: Some(200) },
        reply_to: None,
        events: vec![EventKind::Progress {
            text: "sent".into(),
        }],
        actions: vec![
            Action::Create {
                session: NewSession {
                    config: json!({"engine":"other"}),
                    ..new_session("child", Some(1))
                },
            },
            Action::Send {
                session_id: "child".into(),
                message: "run".into(),
            },
        ],
    };
    assert!(
        store
            .complete(
                &recovered,
                111,
                Completion::Decision {
                    decision: parent_wait
                }
            )
            .await?
    );
    assert_eq!(
        store.get_task("task").await?.unwrap().state,
        TaskState::Waiting
    );
    let child = store.list_children("parent").await?.pop().unwrap();
    assert_eq!(child.id, "child");
    assert_eq!(child.fork_at, Some(1));
    assert_eq!(child.config, original.config);
    assert!(!store.cancel_task("task", 111).await?);
    let history = store.list_events("child", 0, 10).await?;
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].session_id, "parent");
    assert_eq!(history[1].session_id, "child");
    let child_claim = store.claim(111, 10).await?.unwrap();
    assert_eq!(child_claim.wakeup.session_id, "child");
    assert!(
        store
            .complete(
                &child_claim,
                112,
                Completion::Decision {
                    decision: Decision::reply("child reply")
                }
            )
            .await?
    );

    let parent_claim = store.claim(112, 10).await?.unwrap();
    assert_eq!(parent_claim.wakeup.session_id, "parent");
    assert!(parent_claim.wakeup.task_id.is_none());
    let history = store.list_events("parent", 0, 20).await?;
    let notification = history
        .iter()
        .find(|event| event.sequence == parent_claim.wakeup.trigger_sequence)
        .unwrap();
    assert!(
        matches!(&notification.kind, EventKind::Message { from_session_id, message } if from_session_id == "child" && message.text == "child reply")
    );
    let parent_done = Decision {
        reply_to: Some("task".into()),
        ..Decision::reply("done")
    };
    assert!(
        store
            .complete(
                &parent_claim,
                113,
                Completion::Decision {
                    decision: parent_done
                }
            )
            .await?
    );
    let task = store.get_task("task").await?.unwrap();
    assert_eq!(task.state, TaskState::Completed);
    assert_eq!(task.progress.as_deref(), Some("sent"));
    assert_eq!(task.result.unwrap().text, "done");
    assert!(store.claim(200, 10).await?.is_none());
    assert_eq!(
        store
            .list_sessions(Some("child"), 10)
            .await?
            .into_iter()
            .map(|s| s.id)
            .collect::<Vec<_>>(),
        ["old-pi", "parent"]
    );

    let retry = Submission {
        task_id: "retried".into(),
        idempotency_key: None,
        due_at: None,
        ..original
    };
    store.submit(retry, 201).await?;
    let claim = store.claim(201, 10).await?.unwrap();
    assert!(
        store
            .complete(
                &claim,
                202,
                Completion::Retry {
                    due_at: 210,
                    error: "retry".into()
                }
            )
            .await?
    );
    assert_eq!(
        store.get_task("retried").await?.unwrap().state,
        TaskState::Queued
    );
    assert!(store.claim(209, 10).await?.is_none());
    let claim = store.claim(210, 10).await?.unwrap();
    let decision = Decision {
        disposition: Disposition::Done { reply: None },
        reply_to: None,
        events: vec![],
        actions: vec![],
    };
    assert!(
        store
            .complete(&claim, 211, Completion::Decision { decision })
            .await?
    );
    let task = store.get_task("retried").await?.unwrap();
    assert_eq!(task.state, TaskState::Completed);
    assert!(task.result.is_none());
    Ok(())
}

#[tokio::test]
#[ignore = "requires Node.js with node:sqlite"]
async fn rust_client_round_trips_through_worker() -> StoreResult<()> {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../cloudflare/test-support/http-fixture.mjs");
    let mut worker = Command::new("node")
        .arg(fixture)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("start Node Worker fixture");
    let mut listening = BufReader::new(worker.stdout.take().unwrap());
    let mut port = String::new();
    timeout(Duration::from_secs(5), listening.read_line(&mut port))
        .await
        .expect("Worker fixture timed out")
        .expect("read Worker fixture address");
    let port: u16 = port.trim().parse().expect("Worker fixture listener port");
    let store = CloudStore::new(format!("http://127.0.0.1:{port}"), "test-token")?;
    verify(&store, &store).await
}
