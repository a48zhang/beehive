use beehive_core::{
    Action, Completion, Decision, Disposition, Event, EventKind, StoreError, StoreResult, Task,
    TaskState, Timestamp, Wakeup,
};
use rusqlite::{Connection, OptionalExtension, params};

use crate::{
    EventContext, append_event, backend, create_session, enqueue, event_row, get_session, wake,
};

pub(super) fn append_lease_event(
    connection: &Connection,
    wakeup: &Wakeup,
    now: Timestamp,
    kind: EventKind,
) -> StoreResult<Event> {
    append_event(
        connection,
        &wakeup.session_id,
        now,
        kind,
        EventContext {
            task_id: wakeup.task_id.as_deref(),
            wakeup_id: Some(&wakeup.id),
            ..Default::default()
        },
    )
}

pub(super) fn validate_engine_event(kind: &EventKind) -> StoreResult<()> {
    match kind {
        EventKind::Input { .. }
        | EventKind::Output { .. }
        | EventKind::Failed { .. }
        | EventKind::Cancelled { .. }
        | EventKind::Retry { .. }
        | EventKind::Waiting { .. }
        | EventKind::Completed { .. } => Err(StoreError::Invalid(
            "engines must use a store operation to record a task transition".into(),
        )),
        _ => Ok(()),
    }
}

pub(super) fn complete(
    connection: &Connection,
    wakeup: &Wakeup,
    now: Timestamp,
    outcome: Completion,
) -> StoreResult<()> {
    let decision = match outcome {
        Completion::Decision { decision } => decision,
        Completion::Failed { error } => Decision {
            disposition: Disposition::Failed { error },
            reply_to: None,
            events: Vec::new(),
            actions: Vec::new(),
        },
        Completion::Retry { due_at, error } => {
            append_lease_event(connection, wakeup, now, EventKind::Retry { error })?;
            connection
                .execute(
                    "UPDATE wakeups SET state = 'pending', lease_token = NULL, expires_at = NULL,
                         due_at = ? WHERE id = ?",
                    params![due_at, wakeup.id],
                )
                .map_err(backend)?;
            return Ok(());
        }
    };
    let session_id = &wakeup.session_id;
    let task_id = decision.reply_to.or_else(|| wakeup.task_id.clone());
    if let Some(id) = &task_id {
        if wakeup
            .task_id
            .as_ref()
            .is_some_and(|trigger_task| trigger_task != id)
        {
            return Err(StoreError::Invalid(
                "reply must address the triggering task".into(),
            ));
        }
        let task = get_task(connection, id)?
            .ok_or_else(|| StoreError::Invalid(format!("unknown task '{id}'")))?;
        if task.session_id != *session_id
            || is_terminal(task.state)
            || (wakeup.task_id.is_none() && task.state != TaskState::Waiting)
        {
            return Err(StoreError::Invalid(format!(
                "task '{id}' is unavailable in session '{session_id}'"
            )));
        }
    }
    let context = || EventContext {
        task_id: task_id.as_deref(),
        wakeup_id: Some(&wakeup.id),
        ..Default::default()
    };
    for kind in decision.events {
        validate_engine_event(&kind)?;
        append_event(connection, session_id, now, kind, context())?;
    }
    for action in decision.actions {
        match action {
            Action::Create { mut session } => {
                if session
                    .parent_id
                    .as_ref()
                    .is_some_and(|parent| parent != session_id)
                {
                    return Err(StoreError::Invalid(
                        "a child created by a decision must belong to the acting session".into(),
                    ));
                }
                session.parent_id = Some(session_id.clone());
                session.config = get_session(connection, session_id)?
                    .ok_or_else(|| backend("leased session disappeared"))?
                    .config;
                create_session(connection, session, now)?;
            }
            Action::Send {
                session_id: target,
                message,
            } => {
                wake(
                    connection,
                    &target,
                    now,
                    now,
                    EventKind::Message {
                        from_session_id: session_id.clone(),
                        message,
                    },
                    None,
                )?;
            }
            Action::Wake {
                session_id: target,
                reason,
                due_at,
            } => {
                wake(
                    connection,
                    &target,
                    now,
                    due_at,
                    EventKind::Wake {
                        from_session_id: Some(session_id.clone()),
                        reason,
                    },
                    None,
                )?;
            }
        }
    }
    connection
        .execute(
            "UPDATE wakeups SET state = 'done', lease_token = NULL, expires_at = NULL WHERE id = ?",
            [&wakeup.id],
        )
        .map_err(backend)?;
    match decision.disposition {
        Disposition::Done { reply } => {
            let event = match reply.clone() {
                Some(message) => EventKind::Output {
                    task_id: task_id.clone(),
                    message,
                },
                None => EventKind::Completed {
                    task_id: task_id.clone(),
                },
            };
            append_event(connection, session_id, now, event, context())?;
            let notification = match reply {
                Some(message) => EventKind::Message {
                    from_session_id: session_id.clone(),
                    message,
                },
                None => parent_wake(session_id, "child_completed"),
            };
            notify_parent(connection, session_id, now, notification)?;
        }
        Disposition::Failed { error } => {
            append_event(
                connection,
                session_id,
                now,
                EventKind::Failed {
                    task_id: task_id.clone(),
                    error,
                },
                context(),
            )?;
            notify_parent(
                connection,
                session_id,
                now,
                parent_wake(session_id, "child_failed"),
            )?;
        }
        Disposition::Wait { until } => {
            let event = append_event(
                connection,
                session_id,
                now,
                EventKind::Waiting {
                    task_id: task_id.clone(),
                    until,
                },
                context(),
            )?;
            if let Some(task_id) = &task_id {
                cancel_wakeups(connection, task_id)?;
            }
            if let Some(due_at) = until {
                enqueue(connection, &event, due_at, task_id.as_deref())?;
            }
            return Ok(());
        }
    }
    if let Some(task_id) = &task_id {
        cancel_wakeups(connection, task_id)?;
    }
    Ok(())
}

fn parent_wake(session_id: &str, reason: &str) -> EventKind {
    EventKind::Wake {
        from_session_id: Some(session_id.to_owned()),
        reason: reason.into(),
    }
}

fn notify_parent(
    connection: &Connection,
    session_id: &str,
    now: Timestamp,
    notification: EventKind,
) -> StoreResult<()> {
    let parent_id: Option<String> = connection
        .query_row(
            "SELECT parent_id FROM sessions WHERE id = ?",
            [session_id],
            |row| row.get(0),
        )
        .map_err(backend)?;
    if let Some(parent_id) = parent_id {
        wake(connection, &parent_id, now, now, notification, None)?;
    }
    Ok(())
}

pub(super) fn cancel_wakeups(connection: &Connection, task_id: &str) -> StoreResult<()> {
    connection
        .execute(
            "UPDATE wakeups SET state = 'cancelled', lease_token = NULL, expires_at = NULL
             WHERE task_id = ? AND state IN ('pending', 'running')",
            [task_id],
        )
        .map_err(backend)?;
    Ok(())
}

fn is_terminal(state: TaskState) -> bool {
    matches!(
        state,
        TaskState::Completed | TaskState::Failed | TaskState::Cancelled
    )
}

pub(super) fn get_task(connection: &Connection, id: &str) -> StoreResult<Option<Task>> {
    let Some(input) = connection
        .query_row(
            "SELECT * FROM events WHERE task_id = ? AND source IS NOT NULL",
            [id],
            event_row,
        )
        .optional()
        .map_err(backend)?
    else {
        return Ok(None);
    };
    let EventKind::Input {
        task_id,
        source,
        message,
    } = input.kind
    else {
        return Err(backend("task index references a non-input event"));
    };
    let mut task = Task {
        id: task_id,
        session_id: input.session_id,
        source,
        message,
        state: TaskState::Queued,
        result: None,
        progress: None,
        error: None,
        created_at: input.timestamp,
        updated_at: input.timestamp,
    };
    let mut events = connection
        .prepare("SELECT * FROM events WHERE task_id = ? AND sequence > ? ORDER BY sequence")
        .map_err(backend)?;
    let events = events
        .query_map(params![id, input.sequence], event_row)
        .map_err(backend)?;
    for event in events {
        let event = event.map_err(backend)?;
        task.updated_at = event.timestamp;
        match event.kind {
            EventKind::Progress { text } => task.progress = Some(text),
            EventKind::Waiting { .. } => task.state = TaskState::Waiting,
            EventKind::Output { message, .. } => {
                task.state = TaskState::Completed;
                task.result = Some(message);
                task.error = None;
            }
            EventKind::Completed { .. } => {
                task.state = TaskState::Completed;
                task.error = None;
            }
            EventKind::Failed { error, .. } => {
                task.state = TaskState::Failed;
                task.error = Some(error);
            }
            EventKind::Cancelled { .. } => task.state = TaskState::Cancelled,
            EventKind::Retry { error } => {
                task.state = TaskState::Queued;
                task.error = Some(error);
            }
            _ => {}
        }
    }
    if !is_terminal(task.state) {
        let running = connection
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM wakeups WHERE task_id = ? AND state = 'running')",
                [id],
                |row| row.get(0),
            )
            .map_err(backend)?;
        if running {
            task.state = TaskState::Running;
        }
    }
    Ok(Some(task))
}
