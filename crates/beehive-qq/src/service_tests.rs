use super::*;
use crate::{config::Credentials, protocol::Inbound};
use beehive_channel::secrets::private_write;

#[path = "error_service_tests.rs"]
mod upstream_errors;

#[cfg(feature = "test-peer")]
#[path = "media_service_tests.rs"]
mod media_delivery;

#[cfg(feature = "test-peer")]
#[path = "progress_service_tests.rs"]
mod progress_delivery;

fn fixture() -> Result<(tempfile::TempDir, State, Delivery)> {
    let dir = tempfile::tempdir()?;
    let config = Config {
        runtime_rpc_url: "http://127.0.0.1:1/rpc".into(),
        runtime_token_file: dir.path().join("token"),
        credentials_file: dir.path().join("credentials.json"),
        health_port: 8788,
        allowed_users: vec!["allowed".into()],
        allowed_groups: vec![],
        poll_interval_ms: 1000,
        markdown_support: false,
        hermes_home: None,
    };
    private_write(
        &config.runtime_token_file,
        b"test-token-at-least-32-characters-long",
    )?;
    let store = Store::open(&dir.path().join("qq.db"))?;
    store.insert(Inbound {
        key: "qq:old-event".into(),
        session_id: "qq:channel".into(),
        kind: "c2c".into(),
        target: "allowed".into(),
        user: "allowed".into(),
        message_id: "old-message".into(),
        text: "long running task".into(),
        timestamp: Utc::now().timestamp() - 86400,
    })?;
    let mut delivery = store.due(1)?.remove(0);
    delivery.phase = "submitted".into();
    delivery.task_id = Some("a".repeat(32));
    store.save(&delivery)?;
    let runtime = MessageClient::new(config.runtime_rpc_url.clone(), &config.runtime_token_file)?;
    let state = State {
        config,
        store,
        api: Api::new(Credentials {
            app_id: "123".into(),
            client_secret: "fake-secret".into(),
        })?,
        runtime,
        stop: CancellationToken::new(),
        notify: Notify::new(),
        status: Mutex::default(),
        health_token: "unused-test-health-token".into(),
        media_dir: dir.path().join("outbox"),
    };
    Ok((dir, state, delivery))
}

#[test]
fn repeated_errors_never_discard_a_delivery() -> Result<()> {
    let (_dir, _state, template) = fixture()?;
    for phase in ["pending", "submitted", "reply"] {
        let mut delivery = template.clone();
        delivery.phase = phase.into();
        for _ in 0..30 {
            defer(&mut delivery, "explicit rejection or unavailable service");
            assert_eq!(delivery.phase, phase);
            assert!(delivery.next_attempt <= Utc::now().timestamp() + 60);
        }
        assert_eq!(delivery.attempts, 30);
        assert_eq!(delivery.task_id, template.task_id);
    }
    Ok(())
}

#[tokio::test]
async fn old_submitted_messages_keep_polling_and_receive_completed_results() -> Result<()> {
    for task_status in ["running", "waiting", "completed"] {
        let (_dir, mut state, delivery) = fixture()?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        state.runtime = MessageClient::new(
            format!("http://{}/rpc", listener.local_addr()?),
            &state.config.runtime_token_file,
        )?;
        let status = task_status.to_string();
        let app = Router::new().route(
            "/rpc",
            axum::routing::post(move |Json(request): Json<serde_json::Value>| {
                let status = status.clone();
                async move {
                    assert_eq!(request["method"], "message.get"); // Never resubmit an existing task.
                    Json(json!({"jsonrpc":"2.0","id":request["id"],"result":{
                        "id":"a".repeat(32),"session_id":"qq:channel","source":"message",
                        "message":{"text":"long running task"},"state":status,"result":{"text":"completed result"},
                        "error":null,"created_at":1,"updated_at":2
                    }}))
                }
            }),
        );
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        process(&state, delivery.clone()).await?;
        let updated = state.store.summaries()?.remove(0);
        assert_eq!(updated["task_id"], delivery.task_id.unwrap());
        if task_status != "completed" {
            assert_eq!(updated["phase"], "submitted");
        } else {
            assert_eq!(updated["phase"], "reply");
            assert_eq!(updated["total_chunks"], 1);
        }
        server.abort();
    }
    Ok(())
}
