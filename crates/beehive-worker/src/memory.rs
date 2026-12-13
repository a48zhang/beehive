use std::collections::HashSet;

use async_trait::async_trait;
use beehive_core::{
    Action, Decision, Disposition, EngineError, Event, EventKind, Message, NewSession, Store,
    StoreError, StoreResult, Task, TaskState, Timestamp, Wakeup,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub const MEMORY_SESSION_ID: &str = "@beehive/memory";

#[async_trait]
pub trait MemoryWriter: Send + Sync {
    /// Identifies the destination and account. Must stay stable across retries and contain no secrets.
    fn scope(&self) -> &str;

    /// Implementations should use the task ID as the destination's idempotency key.
    async fn write_turn(&self, task: &Task, reply: &Message) -> Result<(), EngineError>;
}

#[derive(Deserialize, Serialize)]
struct MemoryJob {
    task_id: String,
    scope: String,
}

pub(crate) async fn initialize(store: &dyn Store, now: Timestamp) -> StoreResult<()> {
    let metadata = json!({"internal": "memory_writeback"});
    let session = match store
        .create_session(
            NewSession {
                id: MEMORY_SESSION_ID.into(),
                parent_id: None,
                fork_at: None,
                config: Value::Null,
                metadata: metadata.clone(),
            },
            now,
        )
        .await
    {
        Ok(session) => Some(session),
        Err(StoreError::Conflict(_)) => store.get_session(MEMORY_SESSION_ID).await?,
        Err(error) => return Err(error),
    };
    if session.is_some_and(|session| session.parent_id.is_none() && session.metadata == metadata) {
        Ok(())
    } else {
        Err(StoreError::Conflict(
            "Reserved memory session ID already in use".into(),
        ))
    }
}

pub(crate) fn eligible_tasks(session_id: &str, events: &[Event]) -> HashSet<String> {
    events
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::Input {
                task_id, message, ..
            } if event.session_id == session_id && eligible_input(&message.text) => {
                Some(task_id.clone())
            }
            _ => None,
        })
        .collect()
}

pub(crate) fn stage(
    writer: &dyn MemoryWriter,
    eligible: &HashSet<String>,
    wakeup: &Wakeup,
    decision: &mut Decision,
) {
    let Disposition::Done { reply: Some(reply) } = &decision.disposition else {
        return;
    };
    if reply.text.trim().is_empty() {
        return;
    }
    let Some(task_id) = decision.reply_to.as_deref().or(wakeup.task_id.as_deref()) else {
        return;
    };
    if eligible.contains(task_id) {
        let job = MemoryJob {
            task_id: task_id.into(),
            scope: writer.scope().into(),
        };
        // Store completion commits the send and the user output together.
        decision.actions.push(Action::Send {
            session_id: MEMORY_SESSION_ID.into(),
            message: serde_json::to_string(&job)
                .expect("memory job holds only strings")
                .into(),
        });
    }
}

pub(crate) async fn run(
    store: &dyn Store,
    writer: Option<&dyn MemoryWriter>,
    wakeup: &Wakeup,
) -> Result<Decision, EngineError> {
    let invalid_job = || EngineError::Permanent("Invalid memory writeback job".into());
    if wakeup.task_id.is_some() {
        return Err(invalid_job());
    }
    let events = store
        .list_events(MEMORY_SESSION_ID, wakeup.trigger_sequence - 1, 1)
        .await?;
    let event = events
        .first()
        .filter(|event| event.sequence == wakeup.trigger_sequence)
        .ok_or_else(invalid_job)?;
    let EventKind::Message {
        from_session_id,
        message,
    } = &event.kind
    else {
        return Err(invalid_job());
    };
    let job: MemoryJob = serde_json::from_str(&message.text).map_err(|_| invalid_job())?;
    let writer = writer
        .filter(|writer| writer.scope() == job.scope)
        .ok_or_else(|| {
            EngineError::Transient("Worker has no matching memory writeback configuration".into())
        })?;
    let task = store
        .get_task(&job.task_id)
        .await?
        .filter(|task| {
            task.state == TaskState::Completed
                && task.session_id == *from_session_id
                && eligible_input(&task.message.text)
        })
        .ok_or_else(invalid_job)?;
    let reply = task
        .result
        .as_ref()
        .filter(|reply| !reply.text.trim().is_empty())
        .ok_or_else(invalid_job)?;
    let session = store
        .get_session(from_session_id)
        .await?
        .ok_or_else(invalid_job)?;
    if session.parent_id.is_some() || session.id == MEMORY_SESSION_ID {
        return Err(invalid_job());
    }
    writer.write_turn(&task, reply).await?;
    Ok(Decision {
        disposition: Disposition::Done { reply: None },
        reply_to: None,
        events: Vec::new(),
        actions: Vec::new(),
    })
}

fn eligible_input(text: &str) -> bool {
    // These built-in Pi controls produce administrative responses.
    !matches!(
        text.split_whitespace().next(),
        None | Some("/new" | "/model" | "/compact")
    )
}
