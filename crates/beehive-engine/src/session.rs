use beehive_core::{
    Action, Decision, Disposition, EngineError, EngineIo, Event, EventKind, NewSession, StoreError,
    Turn,
};
use serde::Deserialize;
use serde_json::{Value, json};

pub const TOOL_NAME: &str = "beehive_session";
pub const TOOL_DESCRIPTION: &str = "Create a child session, send a message, read session events, list children, schedule a wake, wait, or reply to a task. Changes take effect atomically when this turn finishes.";
pub const INSTRUCTIONS: &str = "You are running inside a durable Beehive session. Use beehive_session to delegate work or coordinate with other sessions. Child replies arrive as messages in the parent. To yield until another turn, call wait. A child session stores the invoking parent task ID in its metadata. To finish a waiting task after a child reply or terminal notification, call reply using that task ID. Tool calls that stage session changes commit at the end of the turn. Use the durable recovery context to decide whether incomplete business work should resume, be verified, or be abandoned.";
pub const PI_ACTIVITY: &str = "pi_activity";
pub const PI_STARTED: &str = "pi_started";

pub fn trigger(turn: &Turn) -> Result<&Event, EngineError> {
    turn.events
        .iter()
        .find(|event| event.sequence == turn.wakeup.trigger_sequence)
        .ok_or_else(|| EngineError::Permanent("Wakeup trigger missing from session history".into()))
}

pub async fn trigger_text(turn: &Turn, io: &dyn EngineIo) -> Result<String, EngineError> {
    let kind = &trigger(turn)?.kind;
    let mut text = event_text(kind)
        .ok_or_else(|| EngineError::Permanent("This event cannot trigger an engine turn".into()))?;
    let sender = match kind {
        EventKind::Message {
            from_session_id, ..
        } => Some(from_session_id),
        EventKind::Wake {
            from_session_id, ..
        } => from_session_id.as_ref(),
        _ => None,
    };
    if let Some(sender) = sender
        && let Some(child) = io.get_session(sender).await?
        && child.parent_id.as_ref() == Some(&turn.session.id)
        && let Some(task_id) = child.metadata["parent_task_id"].as_str()
    {
        text.push_str(&format!(
            "\nThis child was created by parent task {task_id}."
        ));
    }
    Ok(text)
}

/// A submission can precede a turn in the event log while still awaiting execution.
pub fn previous_tasks(turn: &Turn) -> std::collections::HashSet<&str> {
    use std::collections::HashSet;
    let processed: HashSet<_> = turn
        .events
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::Output { task_id, .. }
            | EventKind::Waiting { task_id, .. }
            | EventKind::Completed { task_id }
            | EventKind::Failed { task_id, .. } => task_id.as_deref(),
            _ => None,
        })
        .collect();
    turn.events
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::Input { task_id, .. }
                if event.sequence < turn.wakeup.trigger_sequence
                    && processed.contains(task_id.as_str()) =>
            {
                Some(task_id.as_str())
            }
            _ => None,
        })
        .collect()
}

pub fn event_text(kind: &EventKind) -> Option<String> {
    match kind {
        EventKind::Input { message, .. } | EventKind::Output { message, .. } => {
            Some(message_text(message))
        }
        EventKind::Message {
            from_session_id,
            message,
        } => Some(format!(
            "Message from session {from_session_id}:\n{}",
            message_text(message)
        )),
        EventKind::Wake {
            from_session_id,
            reason,
        } => Some(format!(
            "Wakeup from {}: {reason}",
            from_session_id.as_deref().unwrap_or("scheduler")
        )),
        EventKind::Waiting { task_id, until } => Some(format!(
            "Scheduled continuation for waiting task {} at {}.",
            task_id.as_deref().unwrap_or("(session wake)"),
            until.map(|time| time.to_string()).unwrap_or_default()
        )),
        EventKind::Failed { error, .. } | EventKind::Retry { error } => {
            Some(format!("Previous execution error: {error}"))
        }
        _ => None,
    }
}

fn message_text(message: &beehive_core::Message) -> String {
    if message.attachments.is_empty() {
        return message.text.clone();
    }
    format!(
        "{}\nAttachment references: {}",
        message.text,
        json!(message.attachments)
    )
}

pub fn turn_metadata(turn: &Turn) -> Value {
    json!({
        "session_id":turn.session.id,
        "parent_id":turn.session.parent_id,
        "revision":turn.session.revision,
        "task_id":turn.wakeup.task_id,
        "wakeup_id":turn.wakeup.id,
        "trigger_sequence":turn.wakeup.trigger_sequence,
        "attempt":turn.wakeup.attempts,
        "now_ms":chrono::Utc::now().timestamp_millis(),
    })
}

pub struct SessionTools<'a> {
    pub turn: &'a Turn,
    io: &'a dyn EngineIo,
    staged: Vec<Action>,
    disposition: Option<Disposition>,
    reply_to: Option<String>,
}

#[derive(Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case")]
enum Request {
    Create {
        fork_at: Option<i64>,
    },
    Send {
        session_id: String,
        text: String,
    },
    Read {
        session_id: Option<String>,
        after: Option<i64>,
    },
    List {
        session_id: Option<String>,
    },
    Wake {
        session_id: String,
        text: String,
        due_at: Option<i64>,
    },
    Wait {
        due_at: Option<i64>,
    },
    Reply {
        task_id: Option<String>,
        text: String,
    },
}

impl<'a> SessionTools<'a> {
    pub fn new(turn: &'a Turn, io: &'a dyn EngineIo) -> Self {
        Self {
            turn,
            io,
            staged: Vec::new(),
            disposition: None,
            reply_to: None,
        }
    }

    pub fn has_disposition(&self) -> bool {
        self.disposition.is_some()
    }

    pub fn finish(self, reply: String) -> Decision {
        let mut decision = Decision::reply(reply);
        if let Some(disposition) = self.disposition {
            decision.disposition = disposition;
        }
        decision.reply_to = self.reply_to;
        decision.actions = self.staged;
        decision
    }

    pub async fn call(&mut self, arguments: Value) -> Result<Value, StoreError> {
        let request = match serde_json::from_value(arguments) {
            Ok(request) => request,
            Err(error) => return Ok(json!({"error": error.to_string()})),
        };
        let current = &self.turn.session.id;
        match request {
            Request::Create { fork_at } => {
                if fork_at.is_some_and(|at| !(0..=self.turn.session.revision).contains(&at)) {
                    return Ok(
                        json!({"error":"fork_at must be from 0 through the current revision"}),
                    );
                }
                let pending = NewSession {
                    id: pi_runtime::store::id(),
                    parent_id: Some(current.clone()),
                    fork_at,
                    config: self.turn.session.config.clone(),
                    metadata: json!({"parent_task_id": self.turn.wakeup.task_id}),
                };
                let result = json!({"staged":true,"session_id":pending.id});
                self.staged.push(Action::Create { session: pending });
                Ok(result)
            }
            Request::Send { session_id, text } => {
                if !self.exists(&session_id).await? {
                    return Ok(json!({"error":"Session not found"}));
                }
                self.staged.push(Action::Send {
                    session_id,
                    message: text.into(),
                });
                Ok(json!({"staged":true}))
            }
            Request::Wake {
                session_id,
                text,
                due_at,
            } => {
                if !self.exists(&session_id).await? {
                    return Ok(json!({"error":"Session not found"}));
                }
                let due_at = due_at.unwrap_or_else(|| chrono::Utc::now().timestamp_millis());
                self.staged.push(Action::Wake {
                    session_id,
                    reason: text,
                    due_at,
                });
                Ok(json!({"staged":true,"due_at":due_at}))
            }
            Request::Wait { due_at } => {
                self.disposition = Some(Disposition::Wait { until: due_at });
                self.reply_to = None;
                Ok(json!({"staged":true,"until":due_at}))
            }
            Request::Reply { task_id, text } => {
                if let Some(id) = &task_id {
                    match &self.turn.wakeup.task_id {
                        Some(trigger) if trigger == id => {}
                        Some(_) => {
                            return Ok(json!({"error":"Reply must address the triggering task"}));
                        }
                        None => {
                            let task = self.io.get_task(id).await?;
                            if !task.is_some_and(|task| {
                                task.session_id == *current
                                    && task.state == beehive_core::TaskState::Waiting
                            }) {
                                return Ok(
                                    json!({"error":"Task is not waiting in the current session"}),
                                );
                            }
                        }
                    }
                }
                self.disposition = Some(Disposition::Done {
                    reply: Some(text.into()),
                });
                self.reply_to = task_id;
                Ok(json!({"staged":true}))
            }
            Request::Read { session_id, after } => {
                let id = session_id.as_deref().unwrap_or(current);
                let session = self.io.get_session(id).await?;
                if session.is_none() {
                    return Ok(json!({"error":"Session not found or creation is still staged"}));
                }
                let events = self
                    .io
                    .list_events(id, after.unwrap_or(0).max(0), 32)
                    .await?;
                Ok(json!({"session":session,"events":events}))
            }
            Request::List { session_id } => {
                let id = session_id.as_deref().unwrap_or(current);
                let children = self.io.list_children(id).await?;
                let pending: Vec<_> = self
                    .staged
                    .iter()
                    .filter_map(|action| match action {
                        Action::Create { session } if session.parent_id.as_deref() == Some(id) => {
                            Some(session)
                        }
                        _ => None,
                    })
                    .collect();
                Ok(json!({"children":children,"staged_children":pending}))
            }
        }
    }

    async fn exists(&self, id: &str) -> Result<bool, StoreError> {
        Ok(self
            .staged
            .iter()
            .any(|action| matches!(action, Action::Create { session } if session.id == id))
            || self.io.get_session(id).await?.is_some())
    }
}
