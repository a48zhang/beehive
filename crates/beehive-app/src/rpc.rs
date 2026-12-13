//! The channel-facing JSON-RPC v1 contract consumed by pi-qq.

use std::sync::Arc;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Request, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::post,
};
use beehive_core::{Store, StoreError, Submission, TaskState};
use pi_channel_core::{
    id,
    protocol::{self, RuntimeStatus, Submit, TaskId},
};
use serde_json::{Value, json};
use subtle::ConstantTimeEq;

#[derive(Clone)]
struct RpcState {
    store: Arc<dyn Store>,
    token: Arc<str>,
    engine: &'static str,
}

pub fn router(store: Arc<dyn Store>, token: String, engine: &'static str) -> Router {
    let state = RpcState {
        store,
        token: token.into(),
        engine,
    };
    Router::new()
        .route("/rpc", post(handle))
        .layer(DefaultBodyLimit::max(128 * 1024))
        .layer(middleware::from_fn_with_state(state.clone(), authenticate))
        .with_state(state)
}

async fn authenticate(State(state): State<RpcState>, request: Request, next: Next) -> Response {
    let credential = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|header| header.to_str().ok())
        .and_then(|header| header.strip_prefix("Bearer "))
        .unwrap_or_default();
    if !bool::from(credential.as_bytes().ct_eq(state.token.as_bytes())) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if request.headers().contains_key(header::ORIGIN) {
        return StatusCode::FORBIDDEN.into_response();
    }
    next.run(request).await
}

async fn handle(State(state): State<RpcState>, body: Bytes) -> Response {
    let request: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => return error(Value::Null, -32700, "Parse error").into_response(),
    };
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    if !request.is_object()
        || request["jsonrpc"] != protocol::JSON_RPC_VERSION
        || !request["method"].is_string()
        || (!id.is_null() && !id.is_string() && !id.is_number())
        || request
            .get("params")
            .is_some_and(|p| !p.is_object() && !p.is_array())
    {
        return error(
            Value::Null,
            -32600,
            "Invalid Request (single requests only)",
        )
        .into_response();
    }
    let method = request["method"].as_str().expect("validated method");
    let params = request.get("params").cloned().unwrap_or_else(|| json!({}));
    let result = dispatch(&state, method, params).await;
    if request.get("id").is_none() {
        return StatusCode::NO_CONTENT.into_response();
    }
    match result {
        Ok(result) => {
            Json(json!({"jsonrpc": protocol::JSON_RPC_VERSION, "id": id, "result": result}))
        }
        Err((code, message)) => error(id, code, &message),
    }
    .into_response()
}

fn error(id: Value, code: i32, message: &str) -> Json<Value> {
    Json(
        json!({"jsonrpc": protocol::JSON_RPC_VERSION, "id": id, "error": {"code": code, "message": message}}),
    )
}

type Fault = (i32, String);

fn invalid(error: impl ToString) -> Fault {
    (-32602, error.to_string())
}

fn storage_fault(error: StoreError) -> Fault {
    match error {
        StoreError::Invalid(message) => invalid(message),
        StoreError::Conflict(message) => (-32000, message),
        error => {
            tracing::error!(%error, "Message RPC storage failure");
            (-32603, "Internal error".into())
        }
    }
}

fn parse_task_id(params: Value) -> Result<String, Fault> {
    let input: TaskId = serde_json::from_value(params).map_err(invalid)?;
    input.validate().map_err(invalid)?;
    Ok(input.task_id)
}

pub async fn submit(store: &dyn Store, input: Submit, engine: &str) -> Result<String, StoreError> {
    input
        .validate()
        .map_err(|error| StoreError::Invalid(error.to_string()))?;
    store
        .submit(
            Submission {
                task_id: id(),
                session_id: input.channel,
                source: "message".into(),
                idempotency_key: input.idempotency_key,
                message: input.message.into(),
                due_at: None,
                config: json!({"engine": engine}),
            },
            super::now(),
        )
        .await
}

async fn dispatch(state: &RpcState, method: &str, params: Value) -> Result<Value, Fault> {
    match method {
        protocol::SUBMIT => {
            let input: Submit = serde_json::from_value(params).map_err(invalid)?;
            let task_id = submit(state.store.as_ref(), input, state.engine)
                .await
                .map_err(storage_fault)?;
            Ok(json!({"task_id": task_id}))
        }
        protocol::GET => {
            let id = parse_task_id(params)?;
            let task = state
                .store
                .get_task(&id)
                .await
                .map_err(storage_fault)?
                .ok_or_else(|| (-32004, "Task not found".into()))?;
            let status = match task.state {
                TaskState::Queued => "queued",
                TaskState::Running | TaskState::Waiting => "running",
                TaskState::Completed => "succeeded",
                TaskState::Failed => "failed",
                TaskState::Cancelled => "cancelled",
            };
            Ok(json!(protocol::Task {
                id: task.id,
                channel: format!("message:{}", task.session_id),
                source: task.source,
                message: task.message.text,
                status: status.into(),
                result: task.result.map(|message| message.text),
                progress: task.progress,
                error: task.error,
                created_at: task.created_at.div_euclid(1000),
                updated_at: task.updated_at.div_euclid(1000),
            }))
        }
        protocol::CANCEL => {
            let id = parse_task_id(params)?;
            if !state
                .store
                .cancel_task(&id, super::now())
                .await
                .map_err(storage_fault)?
            {
                return Err((-32009, "Only queued tasks can be cancelled".into()));
            }
            Ok(json!({"cancelled": true}))
        }
        protocol::STATUS => {
            if params != json!({}) {
                return Err(invalid("runtime.status takes no params"));
            }
            Ok(json!({
                "protocol_version": protocol::PROTOCOL_VERSION,
                "status": RuntimeStatus { pi_ready: true, ..RuntimeStatus::default() },
                "methods": protocol::METHODS,
            }))
        }
        _ => Err((-32601, "Method not found".into())),
    }
}
