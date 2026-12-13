//! Beehive storage client for the Cloudflare Worker.

use std::time::Duration;

use async_trait::async_trait;
use beehive_core::{
    BlobRef, BlobStore, Claim, Completion, Event, EventKind, NewSession, Session, Store,
    StoreError, StoreResult, Submission, Task, Timestamp, Wakeup,
};
use reqwest::{Client, Response, StatusCode, Url, header, redirect};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const MAX_BLOB_BYTES: usize = 16 * 1024 * 1024;

/// Event storage and blobs served by one authenticated deployment.
#[derive(Clone)]
pub struct CloudStore {
    client: Client,
    base_url: Url,
}

impl CloudStore {
    pub fn new(base_url: impl AsRef<str>, token: impl AsRef<str>) -> StoreResult<Self> {
        let mut base_url = Url::parse(base_url.as_ref())
            .map_err(|error| StoreError::Invalid(format!("invalid cloud store URL: {error}")))?;
        if !matches!(base_url.scheme(), "http" | "https")
            || base_url.host_str().is_none()
            || !base_url.username().is_empty()
            || base_url.password().is_some()
            || base_url.query().is_some()
            || base_url.fragment().is_some()
        {
            return Err(StoreError::Invalid("invalid cloud store URL".into()));
        }
        if !base_url.path().ends_with('/') {
            base_url
                .path_segments_mut()
                .expect("hierarchical HTTP URL")
                .push("");
        }
        let token = token.as_ref();
        if token.is_empty() || token.bytes().any(|byte| !byte.is_ascii_graphic()) {
            return Err(StoreError::Invalid("invalid cloud store token".into()));
        }
        let mut authorization = header::HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| StoreError::Invalid("invalid cloud store token".into()))?;
        authorization.set_sensitive(true);
        let mut headers = header::HeaderMap::new();
        headers.insert(header::AUTHORIZATION, authorization);
        let client = Client::builder()
            .default_headers(headers)
            .redirect(redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(backend_error)?;
        Ok(Self { client, base_url })
    }

    async fn rpc<T: DeserializeOwned>(&self, operation: &str, args: Value) -> StoreResult<T> {
        #[derive(Deserialize)]
        struct Reply<T> {
            ok: T,
        }

        let url = self.endpoint("v1/store");
        let response = self
            .client
            .post(url)
            .json(&json!({ "operation": operation, "args": args }))
            .send()
            .await
            .map_err(backend_error)?;
        let reply: Reply<T> = check_status(response)
            .await?
            .json()
            .await
            .map_err(backend_error)?;
        Ok(reply.ok)
    }

    fn endpoint(&self, path: &str) -> Url {
        self.base_url.join(path).expect("relative HTTP endpoint")
    }
}

#[async_trait]
impl Store for CloudStore {
    async fn submit(&self, submission: Submission, now: Timestamp) -> StoreResult<String> {
        self.rpc("submit", json!({ "submission": submission, "now": now }))
            .await
    }

    async fn create_session(&self, session: NewSession, now: Timestamp) -> StoreResult<Session> {
        self.rpc("create_session", json!({ "session": session, "now": now }))
            .await
    }

    async fn get_session(&self, id: &str) -> StoreResult<Option<Session>> {
        self.rpc("get_session", json!({ "id": id })).await
    }

    async fn list_sessions(&self, after: Option<&str>, limit: u32) -> StoreResult<Vec<Session>> {
        self.rpc("list_sessions", json!({ "after": after, "limit": limit }))
            .await
    }

    async fn list_children(&self, id: &str) -> StoreResult<Vec<Session>> {
        self.rpc("list_children", json!({ "id": id })).await
    }

    async fn schedule_wake(
        &self,
        session_id: &str,
        reason: &str,
        due_at: Timestamp,
        now: Timestamp,
    ) -> StoreResult<Wakeup> {
        self.rpc(
            "schedule_wake",
            json!({ "session_id": session_id, "reason": reason, "due_at": due_at, "now": now }),
        )
        .await
    }

    async fn import_session(
        &self,
        session: NewSession,
        checkpoint: BlobRef,
        now: Timestamp,
    ) -> StoreResult<Session> {
        self.rpc(
            "import_session",
            json!({ "session": session, "checkpoint": checkpoint, "now": now }),
        )
        .await
    }

    async fn list_events(&self, id: &str, after: i64, limit: u32) -> StoreResult<Vec<Event>> {
        self.rpc(
            "list_events",
            json!({ "id": id, "after": after, "limit": limit }),
        )
        .await
    }

    async fn get_task(&self, id: &str) -> StoreResult<Option<Task>> {
        self.rpc("get_task", json!({ "id": id })).await
    }

    async fn cancel_task(&self, id: &str, now: Timestamp) -> StoreResult<bool> {
        self.rpc("cancel_task", json!({ "id": id, "now": now }))
            .await
    }

    async fn claim(&self, now: Timestamp, lease_for_ms: i64) -> StoreResult<Option<Claim>> {
        self.rpc("claim", json!({ "now": now, "lease_for_ms": lease_for_ms }))
            .await
    }

    async fn renew(&self, claim: &Claim, now: Timestamp, lease_for_ms: i64) -> StoreResult<bool> {
        self.rpc(
            "renew",
            json!({ "claim": claim, "now": now, "lease_for_ms": lease_for_ms }),
        )
        .await
    }

    async fn append(
        &self,
        claim: &Claim,
        now: Timestamp,
        kind: EventKind,
    ) -> StoreResult<Option<Event>> {
        self.rpc(
            "append",
            json!({ "claim": claim, "now": now, "kind": kind }),
        )
        .await
    }

    async fn complete(
        &self,
        claim: &Claim,
        now: Timestamp,
        outcome: Completion,
    ) -> StoreResult<bool> {
        self.rpc(
            "complete",
            json!({ "claim": claim, "now": now, "outcome": outcome }),
        )
        .await
    }
}

#[async_trait]
impl BlobStore for CloudStore {
    async fn put(&self, media_type: &str, bytes: Vec<u8>) -> StoreResult<BlobRef> {
        if bytes.len() > MAX_BLOB_BYTES {
            return Err(StoreError::Invalid(
                "cloud blobs are limited to 16 MiB".into(),
            ));
        }
        let blob = BlobRef {
            key: format!("{:x}", Sha256::digest(&bytes)),
            media_type: media_type.to_owned(),
            size: bytes.len() as u64,
        };
        let response = self
            .client
            .put(self.endpoint(&format!("v1/blobs/{}", blob.key)))
            .body(bytes)
            .send()
            .await
            .map_err(backend_error)?;
        check_status(response).await?;
        Ok(blob)
    }

    async fn get(&self, blob: &BlobRef) -> StoreResult<Option<Vec<u8>>> {
        if blob.key.len() != 64
            || !blob
                .key
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(StoreError::Invalid("invalid blob key".into()));
        }
        let response = self
            .client
            .get(self.endpoint(&format!("v1/blobs/{}", blob.key)))
            .send()
            .await
            .map_err(backend_error)?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let mut response = check_status(response).await?;
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(backend_error)? {
            if bytes.len() + chunk.len() > MAX_BLOB_BYTES {
                return Err(StoreError::Backend("cloud blob exceeds size limit".into()));
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.len() as u64 != blob.size || format!("{:x}", Sha256::digest(&bytes)) != blob.key {
            return Err(StoreError::Backend(
                "cloud blob integrity check failed".into(),
            ));
        }
        Ok(Some(bytes))
    }
}

async fn check_status(response: Response) -> StoreResult<Response> {
    #[derive(Deserialize)]
    struct ErrorReply {
        error: String,
        message: Option<String>,
    }

    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    if let Ok(error) = response.json::<ErrorReply>().await {
        let message = error
            .message
            .unwrap_or_else(|| format!("cloud store HTTP {status}"));
        return Err(match error.error.as_str() {
            "invalid" => StoreError::Invalid(message),
            "conflict" => StoreError::Conflict(message),
            "lease_lost" => StoreError::LeaseLost,
            _ => StoreError::Backend(message),
        });
    }
    Err(StoreError::Backend(format!("cloud store HTTP {status}")))
}

fn backend_error(error: reqwest::Error) -> StoreError {
    StoreError::Backend(format!("cloud store request failed: {error}"))
}
