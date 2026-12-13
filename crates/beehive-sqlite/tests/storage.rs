use beehive_core::{
    Action, BlobRef, BlobStore, Completion, Decision, Disposition, EventKind, NewSession, Store,
    StoreError, Submission, TaskState,
};
use beehive_sqlite::{FileBlobStore, SqliteStore};
use serde_json::{Value, json};

fn submission(task_id: &str, session_id: &str) -> Submission {
    Submission {
        task_id: task_id.into(),
        session_id: session_id.into(),
        source: "test".into(),
        idempotency_key: Some(task_id.into()),
        message: task_id.into(),
        due_at: None,
        config: json!({"engine": "test"}),
    }
}

fn child(id: &str, parent_id: Option<&str>, fork_at: Option<i64>) -> NewSession {
    NewSession {
        id: id.into(),
        parent_id: parent_id.map(str::to_owned),
        fork_at,
        config: Value::Null,
        metadata: Value::Null,
    }
}

fn complete(decision: Decision) -> Completion {
    Completion::Decision { decision }
}

#[tokio::test]
async fn separate_connections_race_then_fence_expired_holder() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.sqlite3");
    let first = SqliteStore::open(&path).unwrap();
    let second = SqliteStore::open(&path).unwrap();
    let (first_submit, duplicate) = tokio::join!(
        first.submit(submission("original", "shared"), 10),
        second.submit(submission("original", "shared"), 10),
    );
    assert_eq!(first_submit.unwrap(), duplicate.unwrap());
    let mut duplicate = submission("ignored", "shared");
    duplicate.idempotency_key = Some("original".into());
    assert!(matches!(
        second.submit(duplicate.clone(), 11).await,
        Err(StoreError::Conflict(_))
    ));
    duplicate.message = "original".into();
    assert_eq!(
        second.submit(duplicate.clone(), 11).await.unwrap(),
        "original"
    );
    duplicate.session_id = "ignored".into();
    assert!(matches!(
        second.submit(duplicate, 11).await,
        Err(StoreError::Conflict(_))
    ));
    assert!(second.get_session("ignored").await.unwrap().is_none());
    assert_eq!(first.list_events("shared", 0, 10).await.unwrap().len(), 1);

    let (first_claim, second_claim) = tokio::join!(first.claim(10, 10), second.claim(10, 10));
    let stale = match (first_claim.unwrap(), second_claim.unwrap()) {
        (Some(claim), None) | (None, Some(claim)) => claim,
        claims => panic!("expected one winning lease, got {claims:?}"),
    };
    assert!(first.renew(&stale, 15, 10).await.unwrap());
    assert!(second.claim(20, 10).await.unwrap().is_none());
    let mut competing = submission("second", "shared");
    competing.due_at = Some(1);
    second.submit(competing, 20).await.unwrap();
    assert!(second.claim(24, 10).await.unwrap().is_none());
    let current = second.claim(25, 10).await.unwrap().unwrap();
    assert_eq!(current.wakeup.id, stale.wakeup.id);
    assert_eq!(current.wakeup.attempts, 2);
    assert_ne!(current.lease_token, stale.lease_token);
    assert!(!first.renew(&stale, 25, 10).await.unwrap());
    assert!(
        first
            .append(
                &stale,
                25,
                EventKind::Progress {
                    text: "stale".into()
                }
            )
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        !first
            .complete(&stale, 25, complete(Decision::reply("stale")))
            .await
            .unwrap()
    );
    second
        .append(
            &current,
            26,
            EventKind::Progress {
                text: "working".into(),
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        second
            .complete(&current, 27, complete(Decision::reply("done")))
            .await
            .unwrap()
    );
    drop(first);
    drop(second);

    let reopened = SqliteStore::open(&path).unwrap();
    let task = reopened.get_task("original").await.unwrap().unwrap();
    assert_eq!(task.state, TaskState::Completed);
    assert_eq!(task.result.unwrap().text, "done");
    assert_eq!(task.progress.as_deref(), Some("working"));
    assert_eq!(
        reopened
            .claim(27, 10)
            .await
            .unwrap()
            .unwrap()
            .wakeup
            .task_id
            .as_deref(),
        Some("second")
    );
}

#[tokio::test]
async fn forks_pin_effective_history_and_import_is_atomic() {
    let store = SqliteStore::open(":memory:").unwrap();
    store.submit(submission("first", "root"), 1).await.unwrap();
    let fork = store
        .create_session(child("fork", Some("root"), Some(1)), 2)
        .await
        .unwrap();
    assert_eq!(fork.revision, 1);
    assert!(matches!(
        store
            .create_session(child("bad", Some("root"), Some(2)), 2)
            .await,
        Err(StoreError::Invalid(_))
    ));
    store.submit(submission("second", "root"), 3).await.unwrap();
    store
        .submit(submission("fork-work", "fork"), 3)
        .await
        .unwrap();
    let checkpoint = BlobRef {
        key: "opaque".into(),
        media_type: "application/json".into(),
        size: 12,
    };
    let imported = store
        .import_session(
            child("nested", Some("fork"), Some(2)),
            checkpoint.clone(),
            4,
        )
        .await
        .unwrap();
    assert_eq!(imported.revision, 3);
    let history = store.list_events("nested", 0, 10).await.unwrap();
    let locations: Vec<_> = history
        .iter()
        .map(|event| (event.session_id.as_str(), event.sequence))
        .collect();
    assert_eq!(locations, [("root", 1), ("fork", 2), ("nested", 3)]);
    assert_eq!(
        history[2].kind,
        EventKind::Checkpoint {
            engine: "pi".into(),
            blob: checkpoint
        }
    );
    assert_eq!(
        store.list_events("nested", 1, 1).await.unwrap(),
        history[1..2]
    );
    assert_eq!(store.list_children("root").await.unwrap()[0].id, "fork");
    assert_eq!(
        store.list_sessions(Some("fork"), 1).await.unwrap()[0].id,
        "nested"
    );
}

#[tokio::test]
async fn child_reply_resumes_waiting_parent_and_cancels_timer() {
    let store = SqliteStore::open(":memory:").unwrap();
    store
        .submit(submission("parent-task", "parent"), 1)
        .await
        .unwrap();
    let claim = store.claim(1, 100).await.unwrap().unwrap();
    let decision = Decision {
        disposition: Disposition::Wait { until: Some(80) },
        reply_to: None,
        events: vec![],
        actions: vec![
            Action::Create {
                session: child("child", None, Some(1)),
            },
            Action::Send {
                session_id: "child".into(),
                message: "work".into(),
            },
        ],
    };
    store.complete(&claim, 2, complete(decision)).await.unwrap();
    assert_eq!(
        store.get_task("parent-task").await.unwrap().unwrap().state,
        TaskState::Waiting
    );
    assert!(!store.cancel_task("parent-task", 2).await.unwrap());
    assert_eq!(
        store.get_session("child").await.unwrap().unwrap().config,
        store.get_session("parent").await.unwrap().unwrap().config
    );
    let claim = store.claim(2, 100).await.unwrap().unwrap();
    assert_eq!(claim.wakeup.session_id, "child");
    assert!(claim.wakeup.task_id.is_none());
    store
        .complete(&claim, 3, complete(Decision::reply("child result")))
        .await
        .unwrap();
    let claim = store.claim(3, 100).await.unwrap().unwrap();
    assert_eq!(claim.wakeup.session_id, "parent");
    assert!(claim.wakeup.task_id.is_none());
    let notification = store
        .list_events("parent", claim.wakeup.trigger_sequence - 1, 1)
        .await
        .unwrap();
    assert_eq!(
        notification[0].kind,
        EventKind::Message {
            from_session_id: "child".into(),
            message: "child result".into()
        }
    );
    let mut decision = Decision::reply("parent result");
    decision.reply_to = Some("parent-task".into());
    store.complete(&claim, 4, complete(decision)).await.unwrap();
    assert_eq!(
        store
            .get_task("parent-task")
            .await
            .unwrap()
            .unwrap()
            .result
            .unwrap()
            .text,
        "parent result"
    );
    assert!(store.claim(80, 10).await.unwrap().is_none());
}

#[tokio::test]
async fn invalid_completion_rolls_back_and_cancellation_requires_queued_task() {
    let store = SqliteStore::open(":memory:").unwrap();
    store.submit(submission("task", "root"), 1).await.unwrap();
    let claim = store.claim(1, 10).await.unwrap().unwrap();
    let mut invalid = Decision::reply("invalid");
    invalid.actions = vec![
        Action::Create {
            session: child("uncommitted", None, Some(1)),
        },
        Action::Send {
            session_id: "missing".into(),
            message: "invalid".into(),
        },
    ];
    assert!(matches!(
        store.complete(&claim, 2, complete(invalid)).await,
        Err(StoreError::Invalid(_))
    ));
    assert!(store.get_session("uncommitted").await.unwrap().is_none());
    assert_eq!(store.list_events("root", 0, 10).await.unwrap().len(), 1);
    assert!(!store.cancel_task("task", 2).await.unwrap());
    assert!(
        store
            .complete(
                &claim,
                3,
                Completion::Retry {
                    due_at: 10,
                    error: "temporary".into()
                }
            )
            .await
            .unwrap()
    );
    assert!(store.cancel_task("task", 4).await.unwrap());
    assert!(!store.cancel_task("task", 5).await.unwrap());
    assert!(store.claim(10, 10).await.unwrap().is_none());
    assert_eq!(
        store.get_task("task").await.unwrap().unwrap().state,
        TaskState::Cancelled
    );
}

#[tokio::test]
async fn blobs_survive_reopen_and_verify_content() {
    let directory = tempfile::tempdir().unwrap();
    let first = FileBlobStore::open(directory.path()).unwrap();
    let second = FileBlobStore::open(directory.path()).unwrap();
    let (first_result, second_result) = tokio::join!(
        first.put("text/plain", b"body".to_vec()),
        second.put("application/octet-stream", b"body".to_vec()),
    );
    let blob = first_result.unwrap();
    assert_eq!(blob.key, second_result.unwrap().key);
    assert_eq!(
        second.get(&blob).await.unwrap().as_deref(),
        Some(b"body".as_slice())
    );
    let missing = BlobRef {
        key: "0".repeat(64),
        ..blob.clone()
    };
    assert!(second.get(&missing).await.unwrap().is_none());
    let traversal = BlobRef {
        key: "../outside".into(),
        ..blob.clone()
    };
    assert!(matches!(
        second.get(&traversal).await,
        Err(StoreError::Invalid(_))
    ));
    std::fs::write(directory.path().join(&blob.key), b"tampered").unwrap();
    assert!(matches!(
        second.get(&blob).await,
        Err(StoreError::Backend(_))
    ));
}

#[tokio::test]
async fn retries_keep_one_trigger_and_child_failure_wakes_parent() {
    let store = SqliteStore::open(":memory:").unwrap();
    store
        .create_session(child("parent", None, None), 1)
        .await
        .unwrap();
    store
        .create_session(child("child", Some("parent"), None), 1)
        .await
        .unwrap();
    let wakeup = store.schedule_wake("child", "start", 10, 1).await.unwrap();
    assert!(store.claim(9, 100).await.unwrap().is_none());
    let claim = store.claim(10, 100).await.unwrap().unwrap();
    assert_eq!(claim.wakeup.id, wakeup.id);
    assert!(
        store
            .complete(
                &claim,
                11,
                Completion::Retry {
                    due_at: 20,
                    error: "temporary".into()
                }
            )
            .await
            .unwrap()
    );
    assert!(store.claim(19, 100).await.unwrap().is_none());
    let retry = store.claim(20, 100).await.unwrap().unwrap();
    assert_eq!(retry.wakeup.id, wakeup.id);
    assert_eq!(retry.wakeup.trigger_sequence, wakeup.trigger_sequence);
    assert_eq!(retry.wakeup.attempts, 2);
    assert!(
        store
            .complete(
                &retry,
                21,
                Completion::Failed {
                    error: "permanent".into()
                }
            )
            .await
            .unwrap()
    );
    let parent = store.claim(21, 100).await.unwrap().unwrap();
    assert_eq!(parent.wakeup.session_id, "parent");
    assert_eq!(
        store.list_events("parent", 0, 10).await.unwrap()[0].kind,
        EventKind::Wake {
            from_session_id: Some("child".into()),
            reason: "child_failed".into(),
        }
    );
}
