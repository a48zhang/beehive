use std::{path::Path, process::Stdio, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use axum::{Json, Router, extract::State, routing::post};
use beehive_channel::{
    message_client::{ClientError, MessageClient},
    paths::runtime_rpc_url,
    protocol::{CANCEL, METHODS},
    secrets::private_write,
};
use beehive_core::TaskState;
use serde_json::{Value, json};
use tokio::{net::TcpListener, process::Command, sync::Notify, time};

#[tokio::test]
async fn qq_message_client_can_submit_and_poll_a_session_turn() -> Result<()> {
    let gate = Arc::new(ModelGate::default());
    let model = TcpListener::bind("127.0.0.1:0").await?;
    let model_url = format!("http://{}/v1/chat/completions", model.local_addr()?);
    let model_app = Router::new()
        .route("/v1/chat/completions", post(mock_model))
        .with_state(gate.clone());
    let model_job = tokio::spawn(async move { axum::serve(model, model_app).await });

    let home = tempfile::tempdir()?;
    let reserve = std::net::TcpListener::bind("127.0.0.1:0")?;
    let port = reserve.local_addr()?.port();
    let output = beehive(home.path())
        .args(["init", "--port", &port.to_string(), "--engine", "openai"])
        .output()
        .await?;
    ensure!(
        output.status.success(),
        "Init failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let url = runtime_rpc_url(home.path())?;
    let client = MessageClient::new(url.clone(), &home.path().join("token"))?;
    let bad_token = home.path().join("bad-token");
    private_write(&bad_token, b"00000000000000000000000000000000")?;
    let unauthorized = MessageClient::new(url, &bad_token)?;
    drop(reserve);
    let mut server = beehive(home.path())
        .arg("serve")
        .env("BEEHIVE_OPENAI_ENDPOINT", model_url)
        .env("BEEHIVE_OPENAI_MODEL", "mock-model")
        .env("NO_PROXY", "127.0.0.1")
        .env_remove("BEEHIVE_PI_EXECUTABLE")
        .env_remove("BEEHIVE_OPENAI_KEY_FILE")
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;

    time::timeout(Duration::from_secs(8), async {
        loop {
            ensure!(
                server.try_wait()?.is_none(),
                "Beehive server exited during startup"
            );
            if let Ok(status) = client.status().await {
                assert_eq!(status.engine, "openai");
                assert_eq!(status.methods, METHODS);
                break;
            }
            time::sleep(Duration::from_millis(25)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await
    .context("Beehive did not become ready")??;
    assert!(matches!(
        unauthorized.status().await,
        Err(ClientError::Http(401))
    ));

    let task_id = client
        .submit("qq:alice", "Hello from QQ", "event-1")
        .await?;
    assert_eq!(
        client
            .submit("qq:alice", "Hello from QQ", "event-1")
            .await?,
        task_id
    );
    assert!(matches!(
        client
            .submit("qq:alice", "Different message", "event-1")
            .await,
        Err(ClientError::Rpc(-32000))
    ));
    time::timeout(Duration::from_secs(8), gate.entered.notified())
        .await
        .context("Model did not receive the turn")?;
    assert_eq!(client.get(&task_id).await?.state, TaskState::Running);
    assert!(matches!(
        client.call(CANCEL, json!({"task_id": task_id})).await,
        Err(ClientError::Rpc(-32009))
    ));
    let queued = client
        .submit("qq:alice", "Cancel this turn", "event-2")
        .await?;
    assert_eq!(
        client.call(CANCEL, json!({"task_id": queued})).await?,
        json!({"cancelled": true})
    );
    assert_eq!(client.get(&queued).await?.state, TaskState::Cancelled);

    gate.release.notify_one();
    let task = time::timeout(Duration::from_secs(8), async {
        loop {
            let task = client.get(&task_id).await?;
            if task.state.is_terminal() {
                return Ok::<_, ClientError>(task);
            }
            time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .context("QQ task did not finish")??;
    assert_eq!(task.state, TaskState::Completed, "{:?}", task.error);
    assert_eq!(
        task.result.as_ref().map(|message| message.text.as_str()),
        Some("Reply for QQ")
    );
    assert_eq!(task.session_id, "qq:alice");

    let output = beehive(home.path())
        .args(["history", "qq:alice"])
        .output()
        .await?;
    ensure!(
        output.status.success(),
        "History failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let history: Vec<beehive_core::Event> = serde_json::from_slice(&output.stdout)?;
    assert!(history.iter().any(|event| matches!(&event.kind, beehive_core::EventKind::Output { task_id: Some(id), .. } if id == &task_id)));
    server.kill().await?;
    model_job.abort();
    Ok(())
}

fn beehive(home: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_beehive"));
    command
        .arg("--home")
        .arg(home)
        .env_remove("BEEHIVE_MEM0_URL")
        .env_remove("BEEHIVE_CLOUD_URL")
        .env_remove("BEEHIVE_CLOUD_TOKEN_FILE");
    command
}

#[derive(Default)]
struct ModelGate {
    entered: Notify,
    release: Notify,
}

async fn mock_model(State(gate): State<Arc<ModelGate>>, Json(request): Json<Value>) -> Json<Value> {
    assert_eq!(request["model"], "mock-model");
    assert!(
        request["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["content"]
                .as_str()
                .is_some_and(|text| text.contains("Hello from QQ")))
    );
    gate.entered.notify_one();
    gate.release.notified().await;
    Json(json!({"choices": [{"message": {"role": "assistant", "content": "Reply for QQ"}}]}))
}
