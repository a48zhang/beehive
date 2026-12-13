#![cfg(feature = "test-peer")]
use anyhow::Result;
use pi_runtime::{config::Config, rpc::Rpc, store::Store};
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};

const BLOCK: &str = "Codex error: This request was blocked by our safety systems. Reason: Potentially unintended activity.";

fn setup(dir: &std::path::Path) -> Result<(Config, Store)> {
    std::fs::create_dir_all(dir.join("sessions"))?;
    Ok((
        Config {
            pi: PathBuf::from(env!("CARGO_BIN_EXE_pi-runtime-test-peer")),
            cwd: dir.to_owned(),
            port: 8787,
            heartbeat_seconds: 60,
            task_timeout_seconds: 30,
            provider: None,
            model: None,
            thinking: "off".into(),
            tools: "read".into(),
        },
        Store::open(&dir.join("db"))?,
    ))
}

async fn run(rpc: &mut Rpc, store: &Store, channel: &str, text: &str) -> Result<String> {
    store.enqueue(channel, "message", text, None, false)?;
    let task = store.claim()?.unwrap();
    let result = rpc.run(&task, store).await;
    match &result {
        Ok(text) => store.finish(&task.id, "succeeded", Some(text), None)?,
        Err(error) => store.finish(&task.id, "failed", None, Some(&error.to_string()))?,
    }
    result
}

#[tokio::test]
async fn native_controls_work_when_chat_is_blocked_and_preserve_channel_isolation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (config, store) = setup(dir.path())?;
    let mut rpc = Rpc::start(&config, dir.path()).await?;
    assert_eq!(run(&mut rpc, &store, "a", "hello").await?, "1:hello");
    assert_eq!(run(&mut rpc, &store, "b", "other").await?, "1:other");
    let old_a = store.session("a")?.unwrap();
    let pid = rpc.pid();
    assert!(
        run(&mut rpc, &store, "a", "/model")
            .await?
            .contains("mock/working")
    );
    assert!(
        run(&mut rpc, &store, "a", "/model mock/blocked")
            .await?
            .contains("mock/blocked")
    );
    assert_eq!(
        run(&mut rpc, &store, "a", "ordinary request")
            .await
            .unwrap_err()
            .to_string(),
        BLOCK
    );
    assert!(rpc.is_healthy());
    // A provider error cannot prevent local commands. /new affects only channel a.
    assert_eq!(run(&mut rpc, &store, "a", "/new").await?, "已新建会话。");
    assert_ne!(store.session("a")?.unwrap(), old_a);
    assert!(std::path::Path::new(&old_a).is_file());
    assert!(
        run(&mut rpc, &store, "a", "/model")
            .await?
            .contains("mock/blocked")
    );
    // Native compaction reaches compact RPC; its own provider failure is verbatim.
    assert_eq!(
        run(&mut rpc, &store, "a", "/compact")
            .await
            .unwrap_err()
            .to_string(),
        BLOCK
    );
    assert_eq!(
        run(&mut rpc, &store, "a", "/model mock/refused")
            .await
            .unwrap_err()
            .to_string(),
        BLOCK
    );
    assert!(rpc.is_healthy());
    for invalid in [
        "/new unexpected",
        "/model missing",
        "/model default",
        "/model a b c",
    ] {
        assert!(run(&mut rpc, &store, "a", invalid).await.is_err());
        assert!(rpc.is_healthy());
    }
    assert!(
        run(&mut rpc, &store, "a", "/model working")
            .await?
            .contains("mock/working")
    );
    assert_eq!(
        run(&mut rpc, &store, "a", "/compact 保留关键决策").await?,
        "会话已压缩：100 → 约 40 tokens。"
    );
    assert!(
        run(&mut rpc, &store, "a", "/model mock family/model")
            .await?
            .contains("mock/family/model")
    );
    assert_eq!(
        run(&mut rpc, &store, "a", "after reset").await?,
        "1:after reset"
    );
    assert_eq!(
        run(&mut rpc, &store, "b", "still same session").await?,
        "2:still same session"
    );
    assert_eq!(rpc.pid(), pid);
    rpc.stop().await;
    Ok(())
}

#[tokio::test]
async fn upstream_prompt_message_and_retry_errors_are_verbatim() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (config, store) = setup(dir.path())?;
    let mut rpc = Rpc::start(&config, dir.path()).await?;
    for (message, expected) in [
        ("provider-block", BLOCK),
        ("retry-error", BLOCK),
        ("error-no-detail", BLOCK),
        ("reject", "mock rejection"),
    ] {
        assert_eq!(
            run(&mut rpc, &store, "a", message)
                .await
                .unwrap_err()
                .to_string(),
            expected
        );
        assert!(rpc.is_healthy());
    }
    rpc.stop().await;
    Ok(())
}

#[tokio::test]
async fn managed_new_persists_reset_and_does_not_recall_memory_or_save_a_fake_turn() -> Result<()> {
    use axum::{
        Json, Router,
        extract::{Query, State},
        http::StatusCode,
        response::IntoResponse,
        routing::{get, post},
    };
    use std::{
        collections::HashMap,
        sync::atomic::{AtomicUsize, Ordering},
    };
    type Sessions = Arc<Mutex<HashMap<String, String>>>;
    let sessions = Sessions::default();
    let turns = Arc::new(AtomicUsize::new(0));
    let recalls = Arc::new(AtomicUsize::new(0));
    async fn load(
        State(sessions): State<Sessions>,
        Query(params): Query<HashMap<String, String>>,
    ) -> impl IntoResponse {
        sessions
            .lock()
            .unwrap()
            .get(&params["channel"])
            .cloned()
            .ok_or(StatusCode::NOT_FOUND)
    }
    let saved_turns = turns.clone();
    let searches = recalls.clone();
    let app = Router::new()
        .route(
            "/pi/sessions",
            get(load).put(
                move |State(sessions): State<Sessions>,
                      Query(params): Query<HashMap<String, String>>,
                      Json(body): Json<serde_json::Value>| {
                    let turns = saved_turns.clone();
                    async move {
                        if !body["turn"].is_null() {
                            turns.fetch_add(1, Ordering::SeqCst);
                        } else {
                            let text = body["transcript"].as_str().unwrap();
                            let header: serde_json::Value =
                                serde_json::from_str(text.lines().next().unwrap()).unwrap();
                            assert_eq!(header["type"], "session");
                            assert_eq!(header["version"], 3);
                            assert!(!header["id"].as_str().unwrap().is_empty());
                        }
                        sessions.lock().unwrap().insert(
                            params["channel"].clone(),
                            body["transcript"].as_str().unwrap().into(),
                        );
                        StatusCode::NO_CONTENT
                    }
                },
            ),
        )
        .route(
            "/search",
            post(move || {
                let searches = searches.clone();
                async move {
                    searches.fetch_add(1, Ordering::SeqCst);
                    Json(serde_json::json!({"results":[]}))
                }
            }),
        )
        .with_state(sessions.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let dir = tempfile::tempdir()?;
    let (config, store) = setup(dir.path())?;
    let backend = || {
        pi_runtime::mem0::Mem0::new(
            &url,
            "key",
            "user",
            dir.path(),
            dir.path().join("recall.mjs"),
        )
    };
    let mut rpc = Rpc::start_managed(&config, dir.path(), backend()?).await?;
    assert_eq!(
        run(&mut rpc, &store, "a", "old context").await?,
        "1:old context"
    );
    let recalled = recalls.load(Ordering::SeqCst);
    assert_eq!(run(&mut rpc, &store, "a", "/new").await?, "已新建会话。");
    assert!(
        run(&mut rpc, &store, "a", "/model")
            .await?
            .contains("mock/default")
    );
    assert!(
        run(&mut rpc, &store, "a", "/model mock/working")
            .await?
            .contains("mock/working")
    );
    assert_eq!(recalls.load(Ordering::SeqCst), recalled);
    assert_eq!(turns.load(Ordering::SeqCst), 1);
    // Do not pre-create Pi's lazily written file; doing so would break its first prompt.
    let scratch = std::fs::read_dir(dir.path())?
        .filter_map(|entry| entry.ok())
        .find(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with("pi-sessions-")
        })
        .unwrap();
    assert!(
        !std::fs::read_dir(scratch.path())?
            .filter_map(|entry| entry.ok())
            .any(|entry| entry.path().extension().is_some_and(|ext| ext == "jsonl"))
    );
    rpc.stop().await;
    let mut rpc = Rpc::start_managed(&config, dir.path(), backend()?).await?;
    assert!(
        run(&mut rpc, &store, "a", "/model")
            .await?
            .starts_with("当前模型：mock/working")
    );
    assert_eq!(
        run(&mut rpc, &store, "a", "after restart").await?,
        "1:after restart"
    );
    rpc.stop().await;
    assert!(store.session("a")?.is_none());
    server.abort();
    Ok(())
}

#[tokio::test]
async fn failed_memory_checkpoint_cannot_hide_the_original_provider_error() -> Result<()> {
    use axum::{
        Json, Router,
        http::StatusCode,
        routing::{get, post},
    };
    let app = Router::new()
        .route(
            "/pi/sessions",
            get(|| async { StatusCode::NOT_FOUND })
                .put(|| async { StatusCode::SERVICE_UNAVAILABLE }),
        )
        .route(
            "/search",
            post(|| async { Json(serde_json::json!({"results":[]})) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let dir = tempfile::tempdir()?;
    let (config, store) = setup(dir.path())?;
    let backend = pi_runtime::mem0::Mem0::new(
        &url,
        "key",
        "user",
        dir.path(),
        dir.path().join("recall.mjs"),
    )?;
    let mut rpc = Rpc::start_managed(&config, dir.path(), backend).await?;
    assert_eq!(
        run(&mut rpc, &store, "a", "provider-block")
            .await
            .unwrap_err()
            .to_string(),
        BLOCK
    );
    assert!(rpc.is_healthy());
    assert!(
        run(&mut rpc, &store, "a", "/model")
            .await?
            .contains("mock/working")
    );
    rpc.stop().await;
    server.abort();
    Ok(())
}
