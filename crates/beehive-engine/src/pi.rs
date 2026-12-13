use crate::session::{self, SessionTools};
use anyhow::{Context, Result as AnyResult, ensure};
use async_trait::async_trait;
use beehive_core::{BlobRef, Decision, Engine, EngineError, EngineIo, EventKind, Turn};
use pi_runtime::{
    config::Config,
    mem0::{Mem0, Mem0Recall},
    rpc::{EphemeralOptions, Rpc},
};
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::{
    fs,
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixListener,
};

pub const PI_CHECKPOINT_MEDIA_TYPE: &str = "application/x-ndjson";
const EXTENSION: &str = include_str!("pi_session_tool.ts");

#[derive(Clone, Debug)]
pub struct PiConfig {
    pub executable: PathBuf,
    pub cwd: PathBuf,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub thinking: String,
    pub tools: String,
    pub extensions: Vec<PathBuf>,
}

impl PiConfig {
    pub fn new(executable: PathBuf, cwd: PathBuf) -> Self {
        Self {
            executable,
            cwd,
            provider: None,
            model: None,
            thinking: "medium".into(),
            tools: "read,bash,edit,write".into(),
            extensions: Vec::new(),
        }
    }
}

pub struct Pi {
    config: Config,
    extensions: Vec<PathBuf>,
    mem0: Option<Arc<Mem0Recall>>,
}

impl Pi {
    pub const NAME: &str = "pi";

    pub fn new(config: PiConfig) -> Result<Self, EngineError> {
        let mut tools: Vec<_> = config
            .tools
            .split(',')
            .map(str::trim)
            .filter(|tool| !tool.is_empty())
            .collect();
        if !tools.contains(&session::TOOL_NAME) {
            tools.push(session::TOOL_NAME);
        }
        let runtime = Config {
            pi: config.executable,
            cwd: config.cwd,
            provider: config.provider,
            model: config.model,
            thinking: config.thinking,
            tools: tools.join(","),
            port: 1,
            heartbeat_seconds: 10,
            task_timeout_seconds: 10,
        };
        runtime.validate().map_err(permanent)?;
        Ok(Self {
            config: runtime,
            extensions: config.extensions,
            mem0: None,
        })
    }

    /// Add best-effort memory retrieval without delegating session storage.
    pub fn with_mem0(self, mem0: Mem0) -> Self {
        self.with_mem0_client(Some(Arc::new(mem0.into_recall())))
    }

    pub fn with_mem0_from_env(self) -> Result<Self, EngineError> {
        let client = Mem0Recall::from_env().map_err(permanent)?.map(Arc::new);
        Ok(self.with_mem0_client(client))
    }

    pub fn with_mem0_client(mut self, client: Option<Arc<Mem0Recall>>) -> Self {
        self.mem0 = client;
        self
    }
}

fn permanent(error: impl std::fmt::Display) -> EngineError {
    EngineError::Permanent(error.to_string())
}

fn transient(error: impl std::fmt::Display) -> EngineError {
    EngineError::Transient(error.to_string())
}

#[async_trait]
impl Engine for Pi {
    async fn run(&self, turn: Turn, io: &dyn EngineIo) -> Result<Decision, EngineError> {
        let trigger = session::trigger(&turn)?;
        let control = match &trigger.kind {
            EventKind::Input { message, .. } => Some(message.text.as_str()),
            _ => None,
        };
        let scratch = tempfile::Builder::new()
            .prefix("bh-pi-")
            .tempdir()
            .map_err(transient)?;
        let directory = fs::canonicalize(scratch.path()).await.map_err(transient)?;
        let session_dir = directory.join("sessions");
        fs::create_dir(&session_dir).await.map_err(transient)?;
        let extension = directory.join("session.ts");
        let extension_source = EXTENSION
            .replace("__BEEHIVE_TOOL_SCHEMA__", include_str!("session_tool.json"))
            .replace(
                "__BEEHIVE_TOOL_DESCRIPTION__",
                &json!(session::TOOL_DESCRIPTION).to_string(),
            );
        fs::write(&extension, extension_source)
            .await
            .map_err(transient)?;
        let socket = directory.join("session.sock");
        let listener = UnixListener::bind(&socket).map_err(transient)?;
        let mut extensions = self.extensions.clone();
        extensions.push(extension);

        let mut last_checkpoint = None;
        let restore_path = session_dir.join("restored.jsonl");
        let reset = control.is_some_and(|text| text.split_whitespace().next() == Some("/new"));
        if !reset
            && let Some(checkpoint) = turn
                .events
                .iter()
                .rev()
                .find_map(|event| match &event.kind {
                    EventKind::Checkpoint { engine, blob } if engine == Self::NAME => {
                        Some((event.sequence, blob))
                    }
                    _ => None,
                })
        {
            let bytes =
                io.blobs().get(checkpoint.1).await?.ok_or_else(|| {
                    transient(format!("Pi checkpoint missing: {}", checkpoint.1.key))
                })?;
            let bytes = checkout_checkpoint(bytes, &self.config.cwd)?;
            fs::write(&restore_path, &bytes).await.map_err(transient)?;
            last_checkpoint = Some((checkpoint.0, bytes));
        }

        let options = EphemeralOptions {
            session_dir: session_dir.clone(),
            extensions,
            environment: vec![(
                OsString::from("BEEHIVE_SESSION_SOCKET"),
                socket.into_os_string(),
            )],
            append_system_prompt: format!(
                "{}\nCurrent Beehive turn: {}",
                session::INSTRUCTIONS,
                session::turn_metadata(&turn)
            ),
        };
        let mut rpc = Rpc::start_ephemeral(&self.config, &options)
            .await
            .map_err(transient)?;
        if last_checkpoint.is_some() {
            let result = rpc
                .command("switch_session", json!({"sessionPath":restore_path}))
                .await
                .map_err(transient)?;
            if result["cancelled"] == true {
                return Err(transient("Pi cancelled checkpoint restore"));
            }
        }

        if let Some(text) = control
            && let Some(result) = rpc.execute_control(text).await
        {
            let reply = result.map_err(|error| {
                if rpc.is_healthy() {
                    permanent(error)
                } else {
                    transient(error)
                }
            })?;
            let bytes = rpc
                .native_checkpoint(&session_dir)
                .await
                .map_err(transient)?;
            let mut decision = Decision::reply(reply);
            if last_checkpoint
                .as_ref()
                .is_none_or(|(_, previous)| *previous != bytes)
            {
                decision.events.push(save_checkpoint(io, bytes).await?);
            }
            rpc.stop().await;
            return Ok(decision);
        }

        let mut prompt = prompt(
            &turn,
            last_checkpoint.as_ref().map(|(sequence, _)| *sequence),
            io,
        )
        .await?;
        if let (Some(mem0), Some(query)) = (&self.mem0, control) {
            match mem0.recall(query).await {
                Ok(memory) if !memory.is_empty() => {
                    prompt.push_str(&format!("\n\nOptional recalled memories:\n{memory}"))
                }
                Ok(_) => {}
                Err(error) => tracing::warn!(%error, "Mem0 recall unavailable"),
            }
        }

        let running_path = rpc
            .native_session_file(&session_dir)
            .await
            .map_err(transient)?;
        let previous = Mutex::new(last_checkpoint.map(|(_, bytes)| bytes));
        io.emit(EventKind::Custom {
            name: session::PI_STARTED.into(),
            data: session::turn_metadata(&turn),
        })
        .await?;
        let mut session_tools = SessionTools::new(&turn, io);
        let result = tokio::select! {
            result = rpc.execute_prompt(&prompt, |event| record_progress(io, &turn, &running_path, &previous, event)) => result,
            Err(error) = bridge(&listener, &mut session_tools, io) => return Err(error),
        };
        let reply = result.map_err(|error| match error.downcast::<beehive_core::StoreError>() {
            Ok(error) => EngineError::Store(error),
            Err(error) if rpc.is_healthy() => permanent(error),
            Err(error) => transient(error),
        })?;
        let bytes = rpc
            .native_checkpoint(&session_dir)
            .await
            .map_err(transient)?;
        let mut decision = session_tools.finish(reply);
        if previous.into_inner().unwrap().as_ref() != Some(&bytes) {
            decision.events.push(save_checkpoint(io, bytes).await?);
        }
        rpc.stop().await;
        Ok(decision)
    }
}

async fn prompt(
    turn: &Turn,
    checkpoint_sequence: Option<i64>,
    io: &dyn EngineIo,
) -> Result<String, EngineError> {
    let current = session::trigger(turn)?;
    let message = session::trigger_text(turn, io).await?;
    let activity: Vec<_> = turn
        .events
        .iter()
        .rev()
        .filter_map(|event| match &event.kind {
            EventKind::Custom { name, data }
                if name == session::PI_ACTIVITY && data["wakeup_id"] == turn.wakeup.id =>
            {
                Some(data)
            }
            _ => None,
        })
        .take(20)
        .collect();
    let interrupted = turn.events.iter().any(|event| matches!(
        &event.kind,
        EventKind::Custom { name, data } if name == session::PI_STARTED && data["wakeup_id"] == turn.wakeup.id
    ));
    let previous_tasks = session::previous_tasks(turn);
    let context: Vec<_> = turn
        .events
        .iter()
        .filter(|event| {
            event.sequence < current.sequence
                && (checkpoint_sequence.is_none_or(|sequence| event.sequence > sequence)
                    || matches!(event.kind, EventKind::Waiting { .. }))
        })
        .filter_map(|event| match &event.kind {
            EventKind::Input { task_id, .. } if !previous_tasks.contains(task_id.as_str()) => None,
            // Completion records follow the native snapshot. The snapshot already
            // has the model's reply or reflects a native control result.
            EventKind::Output { .. } if checkpoint_sequence.is_some() => None,
            EventKind::Waiting { .. } => {
                Some(json!({"sequence":event.sequence,"event":event.kind}))
            }
            _ => session::event_text(&event.kind)
                .map(|text| json!({"sequence":event.sequence,"text":text})),
        })
        .collect();
    let mut sections = Vec::new();
    if !context.is_empty() {
        sections.push(format!("Earlier Beehive context:\n{}", json!(context)));
    }
    if interrupted {
        sections.push(format!(
            "A previous execution of this wakeup was interrupted. It may have already performed external work. Staged Beehive session actions from the interrupted execution were discarded. Review the restored transcript and recent recorded activity before deciding what to do next. For any started tool with no result, verify its state before repeating work. Most recent activity first:\n{}",
            json!(activity)
        ));
        sections.push(format!("Original wakeup input:\n{message}"));
    } else {
        sections.push(message);
    }
    Ok(sections.join("\n\n"))
}

async fn save_checkpoint(io: &dyn EngineIo, bytes: Vec<u8>) -> Result<EventKind, EngineError> {
    let blob: BlobRef = io.blobs().put(PI_CHECKPOINT_MEDIA_TYPE, bytes).await?;
    Ok(EventKind::Checkpoint {
        engine: Pi::NAME.into(),
        blob,
    })
}

fn checkout_checkpoint(bytes: Vec<u8>, cwd: &Path) -> Result<Vec<u8>, EngineError> {
    let end = bytes
        .iter()
        .position(|byte| *byte == b'\n')
        .unwrap_or(bytes.len());
    let mut header: Value = serde_json::from_slice(&bytes[..end])
        .map_err(|error| permanent(format!("Invalid Pi checkpoint header: {error}")))?;
    if header["type"] != "session" {
        return Err(permanent("Pi checkpoint has no session header"));
    }
    if header["cwd"].as_str() == cwd.to_str() {
        return Ok(bytes);
    }
    // Pi resumes in the directory in its header. Rebind the temporary copy to
    // this worker's workspace so imported snapshots can resume on another host.
    header["cwd"] = json!(cwd);
    let mut restored = serde_json::to_vec(&header).map_err(permanent)?;
    restored.extend_from_slice(&bytes[end..]);
    Ok(restored)
}

async fn record_progress(
    io: &dyn EngineIo,
    turn: &Turn,
    path: &Path,
    previous: &Mutex<Option<Vec<u8>>>,
    event: Value,
) -> AnyResult<()> {
    if matches!(
        event["type"].as_str(),
        Some("tool_execution_start" | "tool_execution_end")
    ) {
        record_activity(io, turn, event).await?;
    }
    let metadata = match fs::symlink_metadata(path).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    ensure!(metadata.is_file(), "Pi session path must be a regular file");
    let bytes = fs::read(path).await?;
    // A synchronous append in Pi can overlap this read. Persist complete JSONL records only.
    if !bytes.ends_with(b"\n") || previous.lock().unwrap().as_ref() == Some(&bytes) {
        return Ok(());
    }
    let blob = io
        .blobs()
        .put(PI_CHECKPOINT_MEDIA_TYPE, bytes.clone())
        .await?;
    io.emit(EventKind::Checkpoint {
        engine: Pi::NAME.into(),
        blob,
    })
    .await?;
    *previous.lock().unwrap() = Some(bytes);
    Ok(())
}

async fn record_activity(
    io: &dyn EngineIo,
    turn: &Turn,
    event: Value,
) -> Result<(), beehive_core::StoreError> {
    let contents = event.to_string();
    let detail = if contents.len() <= 16 * 1024 {
        event
    } else {
        let blob = io
            .blobs()
            .put("application/json", contents.into_bytes())
            .await?;
        json!({
            "type":event["type"],
            "toolName":event["toolName"],
            "toolCallId":event["toolCallId"],
            "isError":event["isError"],
            "trace":blob,
        })
    };
    io.emit(EventKind::Custom {
        name: session::PI_ACTIVITY.into(),
        data: json!({"wakeup_id":turn.wakeup.id,"attempt":turn.wakeup.attempts,"event":detail}),
    })
    .await?;
    Ok(())
}

async fn bridge(
    listener: &UnixListener,
    tools: &mut SessionTools<'_>,
    io: &dyn EngineIo,
) -> Result<(), EngineError> {
    loop {
        let (mut stream, _) = listener.accept().await.map_err(transient)?;
        let mut line = Vec::new();
        BufReader::new((&mut stream).take(64 * 1024 + 1))
            .read_until(b'\n', &mut line)
            .await
            .map_err(transient)?;
        let result = match serde_json::from_slice::<Value>(&line) {
            Ok(params) if line.len() <= 64 * 1024 => {
                if let Some(mut intent) = params.get("tool_intent").cloned() {
                    intent["type"] = json!("tool_intent");
                    record_activity(io, tools.turn, intent).await?;
                    json!({"recorded":true})
                } else {
                    tools.call(params).await?
                }
            }
            _ => json!({"error":"Invalid Beehive tool request"}),
        };
        let mut response = serde_json::to_vec(&result)
            .context("Encode session tool response")
            .map_err(permanent)?;
        response.push(b'\n');
        if let Err(error) = stream.write_all(&response).await {
            tracing::debug!(%error, "Pi tool client disconnected");
        }
    }
}
