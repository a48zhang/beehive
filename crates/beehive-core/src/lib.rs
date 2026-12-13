//! Durable session contracts shared by the API, storage and execution workers.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Milliseconds since the Unix epoch.
pub type Timestamp = i64;
/// Portable SQLite and Cloudflare D1 schema.
pub const SCHEMA: &str = include_str!("schema.sql");

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobRef {
    pub key: String,
    pub media_type: String,
    pub size: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    pub text: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<BlobRef>,
}

impl From<String> for Message {
    fn from(text: String) -> Self {
        Self {
            text,
            attachments: Vec::new(),
        }
    }
}

impl From<&str> for Message {
    fn from(text: &str) -> Self {
        text.to_owned().into()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Session {
    pub id: String,
    pub parent_id: Option<String>,
    /// Inclusive sequence of inherited parent history, if any.
    pub fork_at: Option<i64>,
    pub created_at: Timestamp,
    /// Last committed event sequence, including inherited events.
    pub revision: i64,
    #[serde(default)]
    pub config: Value,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewSession {
    pub id: String,
    #[serde(default)]
    pub parent_id: Option<String>,
    /// Pin the parent's history at this sequence. An omitted revision starts
    /// the session with empty history, even if a parent is set.
    #[serde(default)]
    pub fork_at: Option<i64>,
    #[serde(default)]
    pub config: Value,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    pub id: String,
    pub session_id: String,
    pub sequence: i64,
    pub timestamp: Timestamp,
    pub kind: EventKind,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EventKind {
    Input {
        task_id: String,
        source: String,
        message: Message,
    },
    Message {
        from_session_id: String,
        message: Message,
    },
    Wake {
        from_session_id: Option<String>,
        reason: String,
    },
    Progress {
        text: String,
    },
    Output {
        task_id: Option<String>,
        message: Message,
    },
    Completed {
        task_id: Option<String>,
    },
    Waiting {
        task_id: Option<String>,
        until: Option<Timestamp>,
    },
    Checkpoint {
        engine: String,
        blob: BlobRef,
    },
    Retry {
        error: String,
    },
    Failed {
        task_id: Option<String>,
        error: String,
    },
    Cancelled {
        task_id: String,
    },
    Custom {
        name: String,
        data: Value,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WakeupState {
    Pending,
    Running,
    Done,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Wakeup {
    pub id: String,
    pub session_id: String,
    pub trigger_sequence: i64,
    pub task_id: Option<String>,
    pub due_at: Timestamp,
    /// Number of times a worker has claimed this wakeup, including the current claim.
    pub attempts: u32,
    pub state: WakeupState,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Claim {
    pub wakeup: Wakeup,
    pub lease_token: String,
    pub expires_at: Timestamp,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Submission {
    pub task_id: String,
    pub session_id: String,
    pub source: String,
    pub idempotency_key: Option<String>,
    pub message: Message,
    /// Earliest time at which the task can be claimed, in Unix milliseconds.
    #[serde(default)]
    pub due_at: Option<Timestamp>,
    /// Configuration used when this submission creates a session.
    #[serde(default)]
    pub config: Value,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
    Queued,
    Running,
    Waiting,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Task {
    pub id: String,
    pub session_id: String,
    pub source: String,
    pub message: Message,
    pub state: TaskState,
    pub result: Option<Message>,
    pub progress: Option<String>,
    pub error: Option<String>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Action {
    /// Create a direct child using the acting session's configuration.
    /// Omit `parent_id` to use the acting session as parent.
    Create { session: NewSession },
    /// Append a message and enqueue a taskless wakeup in its recipient.
    Send {
        session_id: String,
        message: Message,
    },
    Wake {
        session_id: String,
        reason: String,
        due_at: Timestamp,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Disposition {
    Done {
        reply: Option<Message>,
    },
    /// Release the execution slot. A time schedules a continuation for the
    /// task. With no time, a later message or wakeup can resume it.
    Wait {
        until: Option<Timestamp>,
    },
    Failed {
        error: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Decision {
    pub disposition: Disposition,
    /// Defaults to the task associated with the triggering wakeup. A wakeup
    /// without a task may name a waiting task in the same session to resume it.
    #[serde(default)]
    pub reply_to: Option<String>,
    #[serde(default)]
    pub events: Vec<EventKind>,
    #[serde(default)]
    pub actions: Vec<Action>,
}

impl Decision {
    pub fn reply(message: impl Into<Message>) -> Self {
        Self {
            disposition: Disposition::Done {
                reply: Some(message.into()),
            },
            reply_to: None,
            events: Vec::new(),
            actions: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Completion {
    Decision {
        decision: Decision,
    },
    /// Requeue the same wakeup after an execution infrastructure failure.
    Retry {
        due_at: Timestamp,
        error: String,
    },
    Failed {
        error: String,
    },
}

#[derive(Clone, Debug)]
pub struct Turn {
    pub session: Session,
    pub wakeup: Wakeup,
    pub events: Vec<Event>,
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("{0}")]
    Backend(String),
    #[error("{0}")]
    Invalid(String),
    #[error("{0}")]
    Conflict(String),
    #[error("lease lost")]
    LeaseLost,
}

#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    #[error("{0}")]
    Transient(String),
    #[error("{0}")]
    Permanent(String),
    #[error(transparent)]
    Store(#[from] StoreError),
}

pub type StoreResult<T> = Result<T, StoreError>;

#[async_trait]
pub trait Store: Send + Sync {
    /// Atomically create the session if absent, append input and enqueue its wakeup.
    /// A replay with the same source and idempotency key returns the original
    /// task if the session and message match. A different session or message
    /// for that source and key results in a conflict.
    async fn submit(&self, submission: Submission, now: Timestamp) -> StoreResult<String>;

    async fn create_session(&self, session: NewSession, now: Timestamp) -> StoreResult<Session>;
    /// Atomically create a session with its initial Pi checkpoint.
    async fn import_session(
        &self,
        session: NewSession,
        checkpoint: BlobRef,
        now: Timestamp,
    ) -> StoreResult<Session>;
    async fn get_session(&self, id: &str) -> StoreResult<Option<Session>>;
    /// Return sessions by ID, starting strictly after the supplied cursor.
    async fn list_sessions(&self, after: Option<&str>, limit: u32) -> StoreResult<Vec<Session>>;
    async fn list_children(&self, id: &str) -> StoreResult<Vec<Session>>;
    /// Return effective history, including a fork's pinned parent prefix.
    async fn list_events(&self, id: &str, after: i64, limit: u32) -> StoreResult<Vec<Event>>;
    async fn get_task(&self, id: &str) -> StoreResult<Option<Task>>;
    /// Cancel a queued task. Returns false for an absent or non-queued task.
    async fn cancel_task(&self, id: &str, now: Timestamp) -> StoreResult<bool>;
    /// Append a wake event and schedule a run without creating a task.
    async fn schedule_wake(
        &self,
        session_id: &str,
        reason: &str,
        due_at: Timestamp,
        now: Timestamp,
    ) -> StoreResult<Wakeup>;

    /// Claim one eligible due wakeup, including work whose lease expired.
    /// Recover an expired claim before starting new work in the same session.
    async fn claim(&self, now: Timestamp, lease_for_ms: i64) -> StoreResult<Option<Claim>>;
    async fn renew(&self, claim: &Claim, now: Timestamp, lease_for_ms: i64) -> StoreResult<bool>;

    /// Append an event only if the claim is still current and unexpired.
    async fn append(
        &self,
        claim: &Claim,
        now: Timestamp,
        kind: EventKind,
    ) -> StoreResult<Option<Event>>;

    /// Apply an outcome, events and actions atomically under the claim's fence.
    /// A child's terminal outcome wakes its parent, with a message for replies.
    async fn complete(
        &self,
        claim: &Claim,
        now: Timestamp,
        outcome: Completion,
    ) -> StoreResult<bool>;
}

#[async_trait]
pub trait BlobStore: Send + Sync {
    async fn put(&self, media_type: &str, bytes: Vec<u8>) -> StoreResult<BlobRef>;
    async fn get(&self, blob: &BlobRef) -> StoreResult<Option<Vec<u8>>>;
}

#[async_trait]
pub trait EngineIo: Send + Sync {
    async fn emit(&self, event: EventKind) -> StoreResult<Event>;
    async fn get_session(&self, id: &str) -> StoreResult<Option<Session>>;
    async fn list_children(&self, id: &str) -> StoreResult<Vec<Session>>;
    async fn list_events(&self, id: &str, after: i64, limit: u32) -> StoreResult<Vec<Event>>;
    async fn get_task(&self, id: &str) -> StoreResult<Option<Task>>;
    fn blobs(&self) -> &dyn BlobStore;
}

#[async_trait]
pub trait Engine: Send + Sync {
    async fn run(&self, context: Turn, io: &dyn EngineIo) -> Result<Decision, EngineError>;
}
