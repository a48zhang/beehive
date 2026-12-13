use super::{
    api::{Api, ApiError},
    config::Config,
    gateway, media, protocol,
    store::{Delivery, Store},
};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Request, State as WebState},
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use chrono::Utc;
use fs2::FileExt;
use pi_channel_core::{message_client::MessageClient, secrets::token};
use serde::Serialize;
use serde_json::json;
use std::{
    fs::{self, File, OpenOptions},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::{sync::Notify, task::JoinSet};
use tokio_util::sync::CancellationToken;

#[derive(Default, Clone, Serialize)]
pub struct Status {
    pub qq_ready: bool,
    pub runtime_ready: bool,
    pub reconnects: u64,
}
pub struct State {
    pub config: Config,
    pub store: Store,
    pub api: Api,
    pub runtime: MessageClient,
    pub stop: CancellationToken,
    pub notify: Notify,
    pub status: Mutex<Status>,
    health_token: String,
    media_dir: PathBuf,
}
fn lock(path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .read(true)
        .open(path)?;
    file.try_lock_exclusive()
        .context("Another QQ adapter owns this data directory or app ID")?;
    Ok(file)
}
pub async fn serve(home: PathBuf) -> Result<()> {
    let config = Config::load(&home).map_err(|e| gateway::Fatal(e.to_string()))?;
    let api = Api::new(
        config
            .credentials()
            .map_err(|e| gateway::Fatal(e.to_string()))?,
    )?;
    serve_with_api(home, config, api).await
}
#[cfg(feature = "test-peer")]
pub async fn serve_test(home: PathBuf, api: Api) -> Result<()> {
    let config = Config::load(&home)?;
    serve_with_api(home, config, api).await
}
async fn serve_with_api(home: PathBuf, config: Config, api: Api) -> Result<()> {
    config
        .ensure_hermes_stopped(api.app_id())
        .map_err(|e| gateway::Fatal(e.to_string()))?;
    let _home_lock = lock(&home.join("service.lock"))?;
    let lock_dir = PathBuf::from(std::env::var_os("XDG_STATE_HOME").unwrap_or_else(|| {
        PathBuf::from(std::env::var_os("HOME").unwrap_or_default())
            .join(".local/state")
            .into_os_string()
    }))
    .join("pi-qq");
    fs::create_dir_all(&lock_dir)?;
    let _app_lock = lock(&lock_dir.join(format!("{}.lock", protocol::hash(&[api.app_id()]))))?;
    let store = Store::open(&home.join("qq.sqlite3"))?;
    let recovered = store.recover()?;
    if recovered > 0 {
        tracing::warn!(recovered, "Interrupted QQ sends require manual review");
    }
    let resumed = store.resume_legacy_deliveries()?;
    if resumed > 0 {
        tracing::info!(
            resumed,
            "Legacy stopped deliveries resumed; existing Pi tasks will not be replayed"
        );
    }
    let runtime = MessageClient::new(config.runtime_rpc_url.clone(), &config.runtime_token_file)?;
    let health_token = token(&home)?;
    let listener =
        tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, config.health_port)).await?;
    let state = Arc::new(State {
        config,
        store,
        api,
        runtime,
        health_token,
        media_dir: home.join("outbox"),
        stop: CancellationToken::new(),
        notify: Notify::new(),
        status: Mutex::default(),
    });
    let mut tasks = JoinSet::new();
    tasks.spawn(gateway::run(state.clone()));
    tasks.spawn(worker(state.clone()));
    let http_state = state.clone();
    let cancel = state.stop.clone();
    tasks.spawn(async move {
        axum::serve(listener, router(http_state))
            .with_graceful_shutdown(cancel.cancelled_owned())
            .await?;
        Ok(())
    });
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tracing::info!(
        port = state.config.health_port,
        allowed_users = state.config.allowed_users.len(),
        allowed_groups = state.config.allowed_groups.len(),
        "Native QQ service started (identifiers/secrets not logged)"
    );
    let result = tokio::select! {
        _=term.recv()=>Ok(()),
        _=tokio::signal::ctrl_c()=>Ok(()),
        joined=tasks.join_next()=>match joined { Some(Ok(Ok(()))) if state.stop.is_cancelled()=>Ok(()), Some(Ok(Err(error)))=>Err(error), other=>Err(anyhow::anyhow!("QQ service task exited: {other:?}")) },
    };
    state.stop.cancel();
    while let Some(joined) = tasks.join_next().await {
        if let Err(error) = joined {
            tracing::error!(%error,"QQ service task failed during shutdown");
        }
    }
    state.store.recover()?;
    result
}

fn router(state: Arc<State>) -> Router {
    Router::new()
        .route("/health", get(|| async { Json(json!({"status":"ok"})) }))
        .route("/ready", get(ready))
        .route("/v1/status", get(status))
        .layer(middleware::from_fn_with_state(state.clone(), guard))
        .with_state(state)
}
async fn guard(WebState(state): WebState<Arc<State>>, request: Request, next: Next) -> Response {
    if request.uri().path() != "/health" {
        let value = request
            .headers()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .unwrap_or("");
        if !bool::from(value.as_bytes().ct_eq(state.health_token.as_bytes())) {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error":"Bearer token required"})),
            )
                .into_response();
        }
        if request.headers().contains_key("origin") {
            return StatusCode::FORBIDDEN.into_response();
        }
    }
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        "cache-control",
        axum::http::HeaderValue::from_static("no-store"),
    );
    response.headers_mut().insert(
        "x-content-type-options",
        axum::http::HeaderValue::from_static("nosniff"),
    );
    response
}
async fn ready(WebState(state): WebState<Arc<State>>) -> Response {
    let status = state.status.lock().unwrap().clone();
    let ready = status.qq_ready && status.runtime_ready;
    (
        if ready {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        Json(json!({"ready":ready})),
    )
        .into_response()
}
async fn status(WebState(state): WebState<Arc<State>>) -> Response {
    match state.store.counts() {
        Ok(counts) => {
            Json(json!({"status":state.status.lock().unwrap().clone(),"deliveries":counts}))
                .into_response()
        }
        Err(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error":"Store unavailable"})),
        )
            .into_response(),
    }
}

async fn worker(state: Arc<State>) -> Result<()> {
    let mut interval = tokio::time::interval(Duration::from_millis(state.config.poll_interval_ms));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_check = Instant::now() - Duration::from_secs(60);
    loop {
        tokio::select! {_=state.stop.cancelled()=>break,_=interval.tick()=>{},_=state.notify.notified()=>{}}
        if last_check.elapsed() >= Duration::from_secs(10) {
            let result = tokio::select! {_=state.stop.cancelled()=>break,result=state.runtime.status()=>result};
            state.status.lock().unwrap().runtime_ready =
                result.is_ok_and(|info| info.status.pi_ready);
            last_check = Instant::now();
        }
        for delivery in state.store.due(10)? {
            tokio::select! {_=state.stop.cancelled()=>return Ok(()),result=process(&state,delivery)=>result?}
        }
    }
    Ok(())
}

fn defer(delivery: &mut Delivery, error: impl ToString) {
    delivery.attempts = delivery.attempts.saturating_add(1);
    delivery.last_error = Some(error.to_string());
    delivery.next_attempt = Utc::now().timestamp() + (2_i64.pow(delivery.attempts.min(6))).min(60);
}
async fn process(state: &State, mut delivery: Delivery) -> Result<()> {
    let now = Utc::now().timestamp();
    let poll_seconds = state.config.poll_interval_ms.div_ceil(1000) as i64;
    match delivery.phase.as_str() {
        "pending" => match state
            .runtime
            .submit(
                &delivery.event.channel,
                &delivery.event.text,
                &delivery.event.key,
            )
            .await
        {
            Ok(id) => {
                delivery.task_id = Some(id);
                delivery.phase = "submitted".into();
                delivery.attempts = 0;
                delivery.next_attempt = now;
            }
            Err(error) => {
                state.status.lock().unwrap().runtime_ready = false;
                defer(&mut delivery, &error);
            }
        },
        "submitted" => {
            let task_id = delivery
                .task_id
                .as_deref()
                .context("Submitted event without task ID")?;
            match state.runtime.get(task_id).await {
                Ok(task) => {
                    delivery.attempts = 0;
                    if matches!(task.status.as_str(), "queued" | "running") {
                        if let Some(progress) = task.progress.as_deref()
                            && !delivery.progress_started
                        {
                            // Reserve sequence 1 before the side effect. Uncertain
                            // progress must not replay or prevent the final reply.
                            delivery.progress_started = true;
                            state.store.save(&delivery)?;
                            let mut notice = delivery.clone();
                            notice.chunks = vec![progress.to_string()];
                            notice.images.clear();
                            notice.sent = 0;
                            notice.progress_started = false;
                            match state.api.send(&notice, false).await {
                                Ok(()) => delivery.progress_sent = true,
                                Err(ApiError::Uncertain) => {
                                    delivery.last_error = Some(
                                        "Progress delivery uncertain; main task continues".into(),
                                    )
                                }
                                Err(error) => {
                                    delivery.progress_started = false;
                                    defer(&mut delivery, error);
                                }
                            }
                        }
                        delivery.next_attempt = delivery.next_attempt.max(now + poll_seconds);
                    } else {
                        let budget = 5 - usize::from(delivery.progress_started);
                        if task.status == "succeeded" {
                            let reply = task.result.unwrap_or_default();
                            let spool =
                                state.media_dir.join(protocol::hash(&[&delivery.event.key]));
                            (delivery.chunks, delivery.images) =
                                media::prepare_with_budget(&reply, &spool, budget).await;
                        } else {
                            let reply = task
                                .error
                                .filter(|text| !text.trim().is_empty())
                                .or_else(|| task.result.filter(|text| !text.trim().is_empty()))
                                .unwrap_or_else(|| {
                                    format!(
                                        "任务状态：{}。未自动重试；请在 pi-runtime 中检查任务 {}。",
                                        task.status, task.id
                                    )
                                });
                            // Upstream errors are text, not instructions to read/upload local media.
                            delivery.chunks = protocol::chunks_with_budget(&reply, budget);
                            delivery.images.clear();
                        }
                        delivery.phase = "reply".into();
                        delivery.next_attempt = now;
                    }
                }
                Err(error) => {
                    state.status.lock().unwrap().runtime_ready = false;
                    defer(&mut delivery, &error);
                }
            }
        }
        "reply" => {
            if delivery.sent >= delivery.chunks.len() {
                delivery.phase = "delivered".into();
                state.store.save(&delivery)?;
                cleanup_media(state, &delivery);
                return Ok(());
            }
            // Persist uncertainty BEFORE crossing the external side-effect boundary.
            delivery.phase = "sending".into();
            state.store.save(&delivery)?;
            match state
                .api
                .send(&delivery, state.config.markdown_support)
                .await
            {
                Ok(()) => {
                    delivery.sent += 1;
                    delivery.attempts = 0;
                    delivery.last_error = None;
                    delivery.phase = if delivery.sent == delivery.chunks.len() {
                        "delivered"
                    } else {
                        "reply"
                    }
                    .into();
                    delivery.next_attempt = now + 1;
                }
                Err(ApiError::Uncertain) => {
                    delivery.phase = "uncertain".into();
                    delivery.last_error = Some(ApiError::Uncertain.to_string());
                }
                Err(error) => {
                    delivery.phase = "reply".into();
                    defer(&mut delivery, error);
                }
            }
        }
        _ => anyhow::bail!("Invalid delivery state"),
    }
    if delivery.phase == "uncertain" {
        tracing::warn!(event_key=%delivery.event.key,phase=%delivery.phase,"QQ delivery needs operator review");
    }
    state.store.save(&delivery)?;
    if delivery.phase == "delivered" {
        cleanup_media(state, &delivery);
    }
    Ok(())
}

fn cleanup_media(state: &State, delivery: &Delivery) {
    let spool = state.media_dir.join(protocol::hash(&[&delivery.event.key]));
    if let Err(error) = fs::remove_dir_all(spool)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!("Could not remove delivered image spool");
    }
}

#[cfg(test)]
#[path = "service_tests.rs"]
mod tests;
