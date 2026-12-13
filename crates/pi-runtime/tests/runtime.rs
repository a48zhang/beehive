#![cfg(feature = "test-peer")]
use anyhow::{Result, bail, ensure};
use chrono::Utc;
use pi_runtime::{
    config::{Config, private_write},
    rpc::Rpc,
    store::Store,
};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::process::{Child, Command};

fn setup(home: &Path, port: u16) -> Result<Config> {
    std::fs::create_dir_all(home.join("sessions"))?;
    let config = Config {
        pi: PathBuf::from(env!("CARGO_BIN_EXE_pi-runtime-test-peer")),
        cwd: home.to_path_buf(),
        port,
        heartbeat_seconds: 10,
        task_timeout_seconds: 10,
        provider: None,
        model: None,
        thinking: "off".into(),
        tools: "read".into(),
    };
    private_write(&home.join("config.json"), &serde_json::to_vec(&config)?)?;
    private_write(
        &home.join("token"),
        b"test-token-at-least-32-characters-long",
    )?;
    private_write(
        &home.join("HEARTBEAT.md"),
        b"# Empty heartbeat\n<!-- no model call -->",
    )?;
    Ok(config)
}
async fn spawn(home: &Path) -> Result<Child> {
    Ok(Command::new(env!("CARGO_BIN_EXE_pi-runtime"))
        .arg("--home")
        .arg(home)
        .arg("serve")
        .env("RUST_LOG", "error")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()?)
}
async fn stop(child: &mut Child) -> Result<()> {
    if let Some(pid) = child.id() {
        unsafe {
            libc::kill(pid as i32, libc::SIGTERM);
        }
    }
    let status = tokio::time::timeout(Duration::from_secs(12), child.wait()).await??;
    ensure!(status.success(), "Daemon shutdown failed: {status}");
    Ok(())
}
struct Http {
    client: reqwest::Client,
    base: String,
}
impl Http {
    async fn call(&self, method: &str, path: &str, data: Option<Value>) -> Result<Value> {
        let mut request = self
            .client
            .request(method.parse()?, format!("{}{path}", self.base))
            .bearer_auth("test-token-at-least-32-characters-long");
        if let Some(data) = data {
            request = request.json(&data);
        }
        let response = request.send().await?;
        let status = response.status();
        let body = response.text().await?;
        ensure!(status.is_success(), "{status}: {body}");
        Ok(serde_json::from_str(&body)?)
    }
    async fn ready(&self) -> Result<()> {
        for _ in 0..100 {
            if self.call("GET", "/ready", None).await.is_ok() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        bail!("Daemon not ready")
    }
    async fn send(&self, message: &str, channel: &str) -> Result<String> {
        Ok(self
            .call(
                "POST",
                "/v1/messages",
                Some(json!({"message":message,"channel":channel})),
            )
            .await?["task_id"]
            .as_str()
            .unwrap()
            .to_owned())
    }
    async fn wait(&self, id: &str) -> Result<Value> {
        for _ in 0..150 {
            let task = self.call("GET", &format!("/v1/tasks/{id}"), None).await?;
            if !matches!(task["status"].as_str(), Some("queued" | "running")) {
                return Ok(task);
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        bail!("Task did not settle: {id}")
    }
}

async fn startup_arguments(observer: bool) -> Result<Vec<String>> {
    let dir = tempfile::tempdir()?;
    let config = setup(dir.path(), 8787)?;
    let mut rpc = if observer {
        Rpc::start_observer(&config, dir.path()).await?
    } else {
        Rpc::start(&config, dir.path()).await?
    };
    let reply = rpc.inspect_prompt("startup-arguments").await;
    rpc.stop().await;
    Ok(serde_json::from_str(&reply?)?)
}

#[tokio::test]
async fn startup_policy_normal_worker_has_no_hardcoded_addendum() -> Result<()> {
    let args = startup_arguments(false).await?;
    assert!(!args.iter().any(|arg| arg == "--append-system-prompt"));
    assert!(!args.iter().any(|arg| arg == "--system-prompt"));
    assert!(args.iter().any(|arg| arg == "--no-context-files"));
    assert!(args.iter().any(|arg| arg == "builtin:codemode"));
    Ok(())
}

#[tokio::test]
async fn startup_policy_observer_is_scoped_without_blanket_disclosure_rules() -> Result<()> {
    let args = startup_arguments(true).await?;
    assert!(!args.iter().any(|arg| arg == "--append-system-prompt"));
    assert!(args.iter().any(|arg| arg == "--no-tools"));
    assert!(args.iter().any(|arg| arg == "--no-session"));
    assert!(args.iter().any(|arg| arg == "--no-mcp"));
    let position = args
        .iter()
        .position(|arg| arg == "--system-prompt")
        .unwrap();
    let prompt = &args[position + 1];
    assert!(prompt.contains("RUNTIME_PROGRESS_OBSERVER"));
    assert!(prompt.contains("read-only progress observer"));
    assert!(!prompt.contains("credentials"));
    assert!(!prompt.contains("URLs"));
    assert!(!prompt.contains("private data"));
    Ok(())
}

#[tokio::test]
async fn rpc_handles_early_events_errors_and_session_isolation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = setup(dir.path(), 8787)?;
    let store = Store::open(&dir.path().join("db"))?;
    let mut rpc = Rpc::start(&config, dir.path()).await?;
    for (message, channel, expected) in [
        ("你好\u{2028}world", "a", "1:你好\u{2028}world"),
        ("other", "b", "1:other"),
        ("again", "a", "2:again"),
        (
            "/handled",
            "a",
            "Prompt handled without starting an agent run.",
        ),
    ] {
        store.enqueue(channel, "message", message, None, false)?;
        let task = store.claim()?.unwrap();
        assert_eq!(rpc.run(&task, &store).await?, expected);
        store.finish(&task.id, "succeeded", Some(expected), None)?;
    }
    for message in ["error", "reject", "dialog"] {
        store.enqueue("a", "message", message, None, false)?;
        let task = store.claim()?.unwrap();
        assert!(rpc.run(&task, &store).await.is_err());
        store.finish(&task.id, "failed", None, Some("expected"))?;
    }
    rpc.stop().await;
    Ok(())
}

#[tokio::test]
async fn http_scheduling_heartbeat_and_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let socket = std::net::TcpListener::bind("127.0.0.1:0")?;
    let port = socket.local_addr()?.port();
    drop(socket);
    setup(dir.path(), port)?;
    let http = Http {
        client: reqwest::Client::builder()
            .timeout(Duration::from_secs(3))
            .build()?,
        base: format!("http://127.0.0.1:{port}"),
    };
    let mut daemon = spawn(dir.path()).await?;
    http.ready().await?;
    assert_eq!(
        http.client
            .get(format!("{}/v1/status", http.base))
            .send()
            .await?
            .status(),
        401
    );
    assert_eq!(
        http.client
            .get(format!("{}/v1/status", http.base))
            .bearer_auth("test-token-at-least-32-characters-long")
            .header("origin", "http://evil.example")
            .send()
            .await?
            .status(),
        403
    );
    assert!(
        http.call("POST", "/v1/messages", Some(json!({"message":""})))
            .await
            .is_err()
    );
    assert!(
        http.call(
            "POST",
            "/v1/jobs",
            Some(json!({"name":"bad", "message":"x", "timing":{"kind":"every", "seconds":1}}))
        )
        .await
        .is_err()
    );
    let payload = json!({"message":"hello", "idempotency_key":"same"});
    let a = http
        .call("POST", "/v1/messages", Some(payload.clone()))
        .await?;
    let b = http.call("POST", "/v1/messages", Some(payload)).await?;
    assert_eq!(a, b);
    let task = http.wait(a["task_id"].as_str().unwrap()).await?;
    assert_eq!(task["status"], "succeeded");
    assert_eq!(task["result"], "1:hello");
    let error = http.send("error", "errors").await?;
    let failed = http.wait(&error).await?;
    assert_eq!(failed["status"], "failed");
    assert_eq!(failed["error"], "mock provider failure");
    let model = http.send("/model mock/working", "controls").await?;
    assert!(
        http.wait(&model).await?["result"]
            .as_str()
            .unwrap()
            .contains("mock/working")
    );
    let compact = http.send("/compact provider-block", "controls").await?;
    let failed = http.wait(&compact).await?;
    assert_eq!(failed["status"], "failed");
    assert_eq!(
        failed["error"],
        "Codex error: This request was blocked by our safety systems. Reason: Potentially unintended activity."
    );
    let reset = http.send("/new", "controls").await?;
    assert_eq!(http.wait(&reset).await?["result"], "已新建会话。");
    let job = http.call("POST", "/v1/jobs", Some(json!({"name":"once", "message":"scheduled", "timing":{"kind":"at", "at":(Utc::now()+chrono::Duration::seconds(2)).to_rfc3339()}}))).await?;
    let mut found = false;
    for _ in 0..60 {
        let tasks = http.call("GET", "/v1/tasks", None).await?;
        if tasks.as_array().unwrap().iter().any(|task| {
            task["source"] == format!("job:{}", job["id"].as_str().unwrap())
                && task["status"] == "succeeded"
        }) {
            found = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    ensure!(found, "One-shot job did not execute");
    assert_eq!(
        http.call("GET", "/v1/jobs", None).await?[0]["enabled"],
        false
    );
    let all = http.call("GET", "/v1/tasks", None).await?;
    assert!(
        !all.as_array()
            .unwrap()
            .iter()
            .any(|task| task["source"] == "heartbeat")
    );
    std::fs::write(
        dir.path().join("HEARTBEAT.md"),
        "# Heartbeat\n- [ ] report test status",
    )?;
    let mut heartbeat = false;
    for _ in 0..90 {
        let tasks = http.call("GET", "/v1/tasks", None).await?;
        if tasks
            .as_array()
            .unwrap()
            .iter()
            .any(|task| task["source"] == "heartbeat" && task["status"] == "succeeded")
        {
            heartbeat = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    ensure!(heartbeat, "Heartbeat did not execute");
    std::fs::write(dir.path().join("HEARTBEAT.md"), "# Empty")?;
    let slow = http.send("slow", "slow").await?;
    for _ in 0..50 {
        if http.call("GET", &format!("/v1/tasks/{slow}"), None).await?["status"] == "running" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let pending = http.send("after restart", "main").await?;
    stop(&mut daemon).await?;
    daemon = spawn(dir.path()).await?;
    http.ready().await?;
    assert_eq!(http.wait(&slow).await?["status"], "interrupted");
    let recovered = http.wait(&pending).await?;
    assert_eq!(recovered["status"], "succeeded");
    assert_eq!(recovered["result"], "2:after restart");
    // A soft deadline launches a separate observer without killing the main run.
    let timed_out = http.send("long", "timeout").await?;
    let mut progress_seen = false;
    for _ in 0..115 {
        let observed = http
            .call("GET", &format!("/v1/tasks/{timed_out}"), None)
            .await?;
        if observed["progress"]
            .as_str()
            .is_some_and(|s| s.contains("主任务继续运行"))
        {
            assert_eq!(observed["status"], "running");
            assert!(observed["error"].is_null());
            progress_seen = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(progress_seen, "Observer progress was not persisted");
    let completed = http.wait(&timed_out).await?;
    assert_eq!(completed["status"], "succeeded");
    assert_eq!(completed["result"], "1:long");
    let after_timeout = http.send("healthy again", "after-timeout").await?;
    assert_eq!(
        http.wait(&after_timeout).await?["result"],
        "1:healthy again"
    );
    // Exclusive daemon lock prevents duplicate schedulers.
    let mut duplicate = spawn(dir.path()).await?;
    assert!(
        !tokio::time::timeout(Duration::from_secs(3), duplicate.wait())
            .await??
            .success()
    );
    stop(&mut daemon).await?;
    Ok(())
}

#[tokio::test]
async fn managed_sessions_restore_across_child_restarts() -> Result<()> {
    use axum::{
        Json, Router,
        extract::{Query, State},
        http::StatusCode,
        response::IntoResponse,
        routing::{get, post},
    };
    use std::{
        collections::HashMap,
        sync::{Arc, Mutex},
    };
    type Sessions = Arc<Mutex<HashMap<String, String>>>;

    async fn load(
        State(db): State<Sessions>,
        Query(params): Query<HashMap<String, String>>,
    ) -> impl IntoResponse {
        db.lock()
            .unwrap()
            .get(&params["channel"])
            .cloned()
            .ok_or(StatusCode::NOT_FOUND)
    }
    async fn save(
        State(db): State<Sessions>,
        Query(params): Query<HashMap<String, String>>,
        Json(body): Json<Value>,
    ) -> StatusCode {
        db.lock().unwrap().insert(
            params["channel"].clone(),
            body["transcript"].as_str().unwrap().to_owned(),
        );
        StatusCode::NO_CONTENT
    }
    let sessions = Sessions::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let backend = Router::new()
        .route("/pi/sessions", get(load).put(save))
        .route("/search", post(|| async { Json(json!({"results": []})) }))
        .with_state(sessions.clone());
    let server = tokio::spawn(async move { axum::serve(listener, backend).await });
    let dir = tempfile::tempdir()?;
    let config = setup(dir.path(), 8787)?;
    let store = Store::open(&dir.path().join("db"))?;
    for (prompt, expected) in [("first", "1:first"), ("second", "2:second")] {
        let mem0 = pi_runtime::mem0::Mem0::new(
            &url,
            "key",
            "vlad",
            dir.path(),
            dir.path().join("recall.mjs"),
        )?;
        let mut rpc = Rpc::start_managed(&config, dir.path(), mem0).await?;
        store.enqueue("managed", "message", prompt, None, false)?;
        let task = store.claim()?.unwrap();
        assert_eq!(rpc.run(&task, &store).await?, expected);
        store.finish(&task.id, "succeeded", Some(expected), None)?;
        rpc.stop().await;
    }
    assert!(store.session("managed")?.is_none());
    assert!(
        std::fs::read_dir(dir.path().join("sessions"))?
            .next()
            .is_none()
    );
    assert_eq!(sessions.lock().unwrap()["managed"], "2");
    server.abort();
    Ok(())
}
