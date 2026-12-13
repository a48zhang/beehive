//! Local SQLite event storage and filesystem blob storage for Beehive.

mod blobs;
mod outcome;
mod rows;

pub use blobs::FileBlobStore;

use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use beehive_core::{
    BlobRef, Claim, Completion, Event, EventKind, NewSession, SCHEMA, Session, Store, StoreError,
    StoreResult, Submission, Task, TaskState, Timestamp, Wakeup, WakeupState,
};
use outcome::{append_lease_event, cancel_wakeups, complete, get_task, validate_engine_event};
use rows::{event_row, session_row, wakeup_row};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

#[derive(Clone)]
pub struct SqliteStore {
    connection: Arc<Mutex<Connection>>,
}

impl SqliteStore {
    pub fn open(path: impl AsRef<Path>) -> StoreResult<Self> {
        let connection = Connection::open(path).map_err(backend)?;
        connection
            .busy_timeout(Duration::from_secs(5))
            .map_err(backend)?;
        connection
            .execute_batch("PRAGMA foreign_keys = ON; PRAGMA journal_mode = WAL;")
            .map_err(backend)?;
        connection.execute_batch(SCHEMA).map_err(backend)?;
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
        })
    }

    async fn read<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Connection) -> StoreResult<T> + Send + 'static,
    ) -> StoreResult<T> {
        self.run(move |connection| operation(connection)).await
    }

    async fn write<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Transaction<'_>) -> StoreResult<T> + Send + 'static,
    ) -> StoreResult<T> {
        self.run(move |connection| {
            let transaction = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(backend)?;
            let result = operation(&transaction)?;
            transaction.commit().map_err(backend)?;
            Ok(result)
        })
        .await
    }

    async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Connection) -> StoreResult<T> + Send + 'static,
    ) -> StoreResult<T> {
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut connection = connection.lock().map_err(backend)?;
            operation(&mut connection)
        })
        .await
        .map_err(backend)?
    }
}

#[async_trait]
impl Store for SqliteStore {
    async fn submit(&self, submission: Submission, now: Timestamp) -> StoreResult<String> {
        self.write(move |transaction| submit(transaction, submission, now))
            .await
    }

    async fn create_session(&self, session: NewSession, now: Timestamp) -> StoreResult<Session> {
        self.write(move |transaction| create_session(transaction, session, now))
            .await
    }

    async fn import_session(
        &self,
        session: NewSession,
        checkpoint: BlobRef,
        now: Timestamp,
    ) -> StoreResult<Session> {
        self.write(move |transaction| {
            let mut session = create_session(transaction, session, now)?;
            let event = append_event(
                transaction,
                &session.id,
                now,
                EventKind::Checkpoint {
                    engine: "pi".into(),
                    blob: checkpoint,
                },
                EventContext::default(),
            )?;
            session.revision = event.sequence;
            Ok(session)
        })
        .await
    }

    async fn get_session(&self, id: &str) -> StoreResult<Option<Session>> {
        let id = id.to_owned();
        self.read(move |connection| get_session(connection, &id))
            .await
    }

    async fn list_sessions(&self, after: Option<&str>, limit: u32) -> StoreResult<Vec<Session>> {
        let after = after.map(str::to_owned);
        self.read(move |connection| {
            let mut statement = connection
                .prepare(
                    "SELECT * FROM sessions WHERE (?1 IS NULL OR id > ?1) ORDER BY id LIMIT ?2",
                )
                .map_err(backend)?;
            statement
                .query_map(params![after, limit], session_row)
                .map_err(backend)?
                .collect::<Result<_, _>>()
                .map_err(backend)
        })
        .await
    }

    async fn list_children(&self, id: &str) -> StoreResult<Vec<Session>> {
        let id = id.to_owned();
        self.read(move |connection| {
            let mut statement = connection
                .prepare("SELECT * FROM sessions WHERE parent_id = ? ORDER BY id")
                .map_err(backend)?;
            statement
                .query_map([id], session_row)
                .map_err(backend)?
                .collect::<Result<_, _>>()
                .map_err(backend)
        })
        .await
    }

    async fn list_events(&self, id: &str, after: i64, limit: u32) -> StoreResult<Vec<Event>> {
        let id = id.to_owned();
        self.read(move |connection| {
            let mut statement = connection
                .prepare(
                    "WITH RECURSIVE history(id, parent_id, fork_at, through) AS (
                        SELECT id, parent_id, fork_at, revision FROM sessions WHERE id = ?1
                        UNION ALL
                        SELECT parent.id, parent.parent_id, parent.fork_at,
                               min(history.through, history.fork_at)
                        FROM history JOIN sessions parent ON parent.id = history.parent_id
                        WHERE history.fork_at > ?2 AND history.through > ?2
                    )
                    SELECT events.* FROM history JOIN events ON events.session_id = history.id
                    WHERE events.sequence > ?2 AND events.sequence <= history.through
                    ORDER BY events.sequence LIMIT ?3",
                )
                .map_err(backend)?;
            statement
                .query_map(params![id, after, limit], event_row)
                .map_err(backend)?
                .collect::<Result<_, _>>()
                .map_err(backend)
        })
        .await
    }

    async fn get_task(&self, id: &str) -> StoreResult<Option<Task>> {
        let id = id.to_owned();
        self.run(move |connection| {
            let transaction = connection.transaction().map_err(backend)?;
            get_task(&transaction, &id)
        })
        .await
    }

    async fn cancel_task(&self, id: &str, now: Timestamp) -> StoreResult<bool> {
        let id = id.to_owned();
        self.write(move |transaction| {
            let Some(task) = get_task(transaction, &id)? else {
                return Ok(false);
            };
            if task.state != TaskState::Queued {
                return Ok(false);
            }
            append_event(
                transaction,
                &task.session_id,
                now,
                EventKind::Cancelled {
                    task_id: id.clone(),
                },
                EventContext {
                    task_id: Some(&id),
                    ..Default::default()
                },
            )?;
            cancel_wakeups(transaction, &id)?;
            Ok(true)
        })
        .await
    }

    async fn schedule_wake(
        &self,
        session_id: &str,
        reason: &str,
        due_at: Timestamp,
        now: Timestamp,
    ) -> StoreResult<Wakeup> {
        let session_id = session_id.to_owned();
        let reason = reason.to_owned();
        self.write(move |transaction| {
            wake(
                transaction,
                &session_id,
                now,
                due_at,
                EventKind::Wake {
                    from_session_id: None,
                    reason,
                },
                None,
            )
        })
        .await
    }

    async fn claim(&self, now: Timestamp, lease_for_ms: i64) -> StoreResult<Option<Claim>> {
        let expires_at = lease_expiry(now, lease_for_ms)?;
        self.write(move |transaction| {
            let lease_token = new_id(transaction)?;
            let wakeup = transaction
                .query_row(
                    "UPDATE wakeups
                     SET state = 'running', attempts = attempts + 1, lease_token = ?2, expires_at = ?3
                     WHERE id = (
                         SELECT candidate.id FROM wakeups candidate
                         WHERE ((candidate.state = 'pending' AND candidate.due_at <= ?1)
                             OR (candidate.state = 'running' AND candidate.expires_at <= ?1))
                           AND NOT EXISTS (
                               SELECT 1 FROM wakeups active
                               WHERE active.session_id = candidate.session_id
                                 AND active.state = 'running'
                                 AND (active.expires_at > ?1 OR candidate.state = 'pending')
                           )
                         ORDER BY candidate.due_at, candidate.trigger_sequence, candidate.id LIMIT 1
                     ) RETURNING *",
                    params![now, lease_token, expires_at],
                    wakeup_row,
                )
                .optional()
                .map_err(backend)?;
            Ok(wakeup.map(|wakeup| Claim { wakeup, lease_token, expires_at }))
        })
        .await
    }

    async fn renew(&self, claim: &Claim, now: Timestamp, lease_for_ms: i64) -> StoreResult<bool> {
        let expires_at = lease_expiry(now, lease_for_ms)?;
        let claim = claim.clone();
        self.write(move |transaction| {
            let affected = transaction
                .execute(
                    "UPDATE wakeups SET expires_at = max(expires_at, ?1)
                     WHERE id = ?2 AND session_id = ?3 AND state = 'running'
                       AND lease_token = ?4 AND expires_at > ?5",
                    params![
                        expires_at,
                        claim.wakeup.id,
                        claim.wakeup.session_id,
                        claim.lease_token,
                        now
                    ],
                )
                .map_err(backend)?;
            Ok(affected == 1)
        })
        .await
    }

    async fn append(
        &self,
        claim: &Claim,
        now: Timestamp,
        kind: EventKind,
    ) -> StoreResult<Option<Event>> {
        let claim = claim.clone();
        self.write(move |transaction| {
            let Some(wakeup) = get_claim(transaction, &claim, now)? else {
                return Ok(None);
            };
            validate_engine_event(&kind)?;
            append_lease_event(transaction, &wakeup, now, kind).map(Some)
        })
        .await
    }

    async fn complete(
        &self,
        claim: &Claim,
        now: Timestamp,
        outcome: Completion,
    ) -> StoreResult<bool> {
        let claim = claim.clone();
        self.write(move |transaction| {
            let Some(wakeup) = get_claim(transaction, &claim, now)? else {
                return Ok(false);
            };
            complete(transaction, &wakeup, now, outcome)?;
            Ok(true)
        })
        .await
    }
}

pub(crate) fn backend(error: impl std::fmt::Display) -> StoreError {
    StoreError::Backend(error.to_string())
}

fn lease_expiry(now: Timestamp, lease_for_ms: i64) -> StoreResult<Timestamp> {
    if lease_for_ms <= 0 {
        return Err(StoreError::Invalid(
            "lease duration must be positive".into(),
        ));
    }
    now.checked_add(lease_for_ms)
        .ok_or_else(|| StoreError::Invalid("lease expiration exceeds timestamp range".into()))
}

fn new_id(connection: &Connection) -> StoreResult<String> {
    connection
        .query_row("SELECT lower(hex(randomblob(16)))", [], |row| row.get(0))
        .map_err(backend)
}

fn get_session(connection: &Connection, id: &str) -> StoreResult<Option<Session>> {
    connection
        .query_row("SELECT * FROM sessions WHERE id = ?", [id], session_row)
        .optional()
        .map_err(backend)
}

fn create_session(
    connection: &Connection,
    new: NewSession,
    now: Timestamp,
) -> StoreResult<Session> {
    if new.id.is_empty() {
        return Err(StoreError::Invalid("session ID cannot be empty".into()));
    }
    if get_session(connection, &new.id)?.is_some() {
        return Err(StoreError::Conflict(format!(
            "session '{}' already exists",
            new.id
        )));
    }
    let fork_at = match new.parent_id.as_deref() {
        Some(parent_id) => {
            let parent = get_session(connection, parent_id)?.ok_or_else(|| {
                StoreError::Invalid(format!("unknown parent session '{parent_id}'"))
            })?;
            if new
                .fork_at
                .is_some_and(|sequence| !(0..=parent.revision).contains(&sequence))
            {
                return Err(StoreError::Invalid(
                    "fork sequence is outside the parent history".into(),
                ));
            }
            new.fork_at
        }
        None if new.fork_at.is_some() => {
            return Err(StoreError::Invalid(
                "a fork sequence requires a parent session".into(),
            ));
        }
        None => None,
    };
    let session = Session {
        id: new.id,
        parent_id: new.parent_id,
        fork_at,
        created_at: now,
        revision: fork_at.unwrap_or_default(),
        config: new.config,
        metadata: new.metadata,
    };
    connection
        .execute(
            "INSERT INTO sessions (id, parent_id, fork_at, created_at, revision, config, metadata)
             VALUES (?, ?, ?, ?, ?, ?, ?)",
            params![
                session.id,
                session.parent_id,
                session.fork_at,
                session.created_at,
                session.revision,
                session.config.to_string(),
                session.metadata.to_string(),
            ],
        )
        .map_err(backend)?;
    Ok(session)
}

#[derive(Default)]
struct EventContext<'a> {
    task_id: Option<&'a str>,
    source: Option<&'a str>,
    idempotency_key: Option<&'a str>,
    wakeup_id: Option<&'a str>,
}

fn append_event(
    connection: &Connection,
    session_id: &str,
    now: Timestamp,
    kind: EventKind,
    context: EventContext<'_>,
) -> StoreResult<Event> {
    let sequence = connection
        .query_row(
            "UPDATE sessions SET revision = revision + 1 WHERE id = ? RETURNING revision",
            [session_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(backend)?
        .ok_or_else(|| StoreError::Invalid(format!("unknown session '{session_id}'")))?;
    let event = Event {
        id: new_id(connection)?,
        session_id: session_id.to_owned(),
        sequence,
        timestamp: now,
        kind,
    };
    connection
        .execute(
            "INSERT INTO events
             (id, session_id, sequence, timestamp, kind, task_id, source, idempotency_key, wakeup_id)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            params![
                event.id,
                event.session_id,
                event.sequence,
                event.timestamp,
                serde_json::to_string(&event.kind).map_err(backend)?,
                context.task_id,
                context.source,
                context.idempotency_key,
                context.wakeup_id,
            ],
        )
        .map_err(backend)?;
    Ok(event)
}

fn enqueue(
    connection: &Connection,
    event: &Event,
    due_at: Timestamp,
    task_id: Option<&str>,
) -> StoreResult<Wakeup> {
    let wakeup = Wakeup {
        id: new_id(connection)?,
        session_id: event.session_id.clone(),
        trigger_sequence: event.sequence,
        task_id: task_id.map(str::to_owned),
        due_at,
        attempts: 0,
        state: WakeupState::Pending,
    };
    connection
        .execute(
            "INSERT INTO wakeups (id, session_id, trigger_sequence, task_id, due_at, state)
             VALUES (?, ?, ?, ?, ?, 'pending')",
            params![
                wakeup.id,
                wakeup.session_id,
                wakeup.trigger_sequence,
                wakeup.task_id,
                wakeup.due_at
            ],
        )
        .map_err(backend)?;
    Ok(wakeup)
}

fn wake(
    connection: &Connection,
    session_id: &str,
    now: Timestamp,
    due_at: Timestamp,
    kind: EventKind,
    task_id: Option<&str>,
) -> StoreResult<Wakeup> {
    let event = append_event(
        connection,
        session_id,
        now,
        kind,
        EventContext {
            task_id,
            ..Default::default()
        },
    )?;
    enqueue(connection, &event, due_at, task_id)
}

fn submit(connection: &Connection, submission: Submission, now: Timestamp) -> StoreResult<String> {
    if submission.task_id.is_empty()
        || submission.session_id.is_empty()
        || submission.source.is_empty()
    {
        return Err(StoreError::Invalid(
            "task ID, session ID and source must be nonempty".into(),
        ));
    }
    if let Some(key) = &submission.idempotency_key {
        let original = connection
            .query_row(
                "SELECT * FROM events WHERE source = ? AND idempotency_key = ?",
                params![submission.source, key],
                event_row,
            )
            .optional()
            .map_err(backend)?;
        if let Some(original) = original {
            let EventKind::Input {
                task_id, message, ..
            } = original.kind
            else {
                return Err(backend("idempotency index references a non-input event"));
            };
            if original.session_id == submission.session_id && message == submission.message {
                return Ok(task_id);
            }
            return Err(StoreError::Conflict(
                "idempotency key already used for another submission".into(),
            ));
        }
    }
    let existing = connection
        .query_row(
            "SELECT * FROM events WHERE task_id = ? AND source IS NOT NULL",
            [&submission.task_id],
            |row| {
                Ok((
                    event_row(row)?,
                    row.get::<_, Option<String>>("idempotency_key")?,
                ))
            },
        )
        .optional()
        .map_err(backend)?;
    let kind = EventKind::Input {
        task_id: submission.task_id.clone(),
        source: submission.source.clone(),
        message: submission.message,
    };
    if let Some((event, key)) = existing {
        if event.session_id == submission.session_id
            && event.kind == kind
            && key == submission.idempotency_key
        {
            return Ok(submission.task_id);
        }
        return Err(StoreError::Conflict(format!(
            "task '{}' already exists",
            submission.task_id
        )));
    }
    if get_session(connection, &submission.session_id)?.is_none() {
        create_session(
            connection,
            NewSession {
                id: submission.session_id.clone(),
                parent_id: None,
                fork_at: None,
                config: submission.config,
                metadata: serde_json::Value::Null,
            },
            now,
        )?;
    }
    let event = append_event(
        connection,
        &submission.session_id,
        now,
        kind,
        EventContext {
            task_id: Some(&submission.task_id),
            source: Some(&submission.source),
            idempotency_key: submission.idempotency_key.as_deref(),
            wakeup_id: None,
        },
    )?;
    enqueue(
        connection,
        &event,
        submission.due_at.unwrap_or(now),
        Some(&submission.task_id),
    )?;
    Ok(submission.task_id)
}

fn get_claim(
    connection: &Connection,
    claim: &Claim,
    now: Timestamp,
) -> StoreResult<Option<Wakeup>> {
    connection
        .query_row(
            "SELECT * FROM wakeups
             WHERE id = ? AND session_id = ? AND state = 'running' AND lease_token = ? AND expires_at > ?",
            params![claim.wakeup.id, claim.wakeup.session_id, claim.lease_token, now],
            wakeup_row,
        )
        .optional()
        .map_err(backend)
}
