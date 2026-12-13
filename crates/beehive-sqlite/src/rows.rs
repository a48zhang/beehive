use beehive_core::{Event, Session, Wakeup, WakeupState};
use rusqlite::{Row, types::Type};
use serde::de::DeserializeOwned;

fn json<T: DeserializeOwned>(row: &Row<'_>, column: &str) -> rusqlite::Result<T> {
    let index = row.as_ref().column_index(column)?;
    let value = row.get::<_, String>(index)?;
    serde_json::from_str(&value).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(index, Type::Text, Box::new(error))
    })
}

pub(super) fn event_row(row: &Row<'_>) -> rusqlite::Result<Event> {
    Ok(Event {
        id: row.get("id")?,
        session_id: row.get("session_id")?,
        sequence: row.get("sequence")?,
        timestamp: row.get("timestamp")?,
        kind: json(row, "kind")?,
    })
}

pub(super) fn session_row(row: &Row<'_>) -> rusqlite::Result<Session> {
    Ok(Session {
        id: row.get("id")?,
        parent_id: row.get("parent_id")?,
        fork_at: row.get("fork_at")?,
        created_at: row.get("created_at")?,
        revision: row.get("revision")?,
        config: json(row, "config")?,
        metadata: json(row, "metadata")?,
    })
}

pub(super) fn wakeup_row(row: &Row<'_>) -> rusqlite::Result<Wakeup> {
    let state = match row.get_ref("state")?.as_str()? {
        "pending" => WakeupState::Pending,
        "running" => WakeupState::Running,
        "done" => WakeupState::Done,
        "cancelled" => WakeupState::Cancelled,
        _ => return Err(rusqlite::Error::InvalidQuery),
    };
    Ok(Wakeup {
        id: row.get("id")?,
        session_id: row.get("session_id")?,
        trigger_sequence: row.get("trigger_sequence")?,
        task_id: row.get("task_id")?,
        due_at: row.get("due_at")?,
        attempts: row.get("attempts")?,
        state,
    })
}
