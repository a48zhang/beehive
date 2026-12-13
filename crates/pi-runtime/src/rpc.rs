use crate::{
    config::Config,
    mem0::Mem0,
    store::{Store, Task, id},
    watchdog::{Observation, Snapshot, observe},
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    future::Future,
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, Command},
    sync::mpsc,
    task::JoinHandle,
};

#[path = "rpc_commands.rs"]
mod commands;

fn assistant_text(message: &Value) -> String {
    message["content"]
        .as_array()
        .map(|blocks| {
            blocks
                .iter()
                .filter(|block| block["type"] == "text")
                .filter_map(|block| block["text"].as_str())
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default()
}

fn upstream_error(value: &Value, fallback: &str) -> String {
    match value.as_str() {
        Some(text) if !text.trim().is_empty() => text.to_owned(),
        _ if value.is_null() || value.as_str().is_some() => fallback.to_owned(),
        _ => value.to_string(),
    }
}

pub struct Rpc {
    child: Child,
    stdin: Option<ChildStdin>,
    events: mpsc::Receiver<Result<Value>>,
    reader: JoinHandle<()>,
    channel: Option<String>,
    cwd: PathBuf,
    healthy: bool,
    managed: Option<ManagedSessions>,
    observation: Observation,
    ephemeral: bool,
}

/// Extra resources for a single execution, owned by its caller.
pub struct EphemeralOptions {
    pub session_dir: PathBuf,
    pub extensions: Vec<PathBuf>,
    pub environment: Vec<(OsString, OsString)>,
    pub append_system_prompt: String,
}

struct ManagedSessions {
    backend: Mem0,
    scratch: tempfile::TempDir,
    active: Option<PathBuf>,
    dirty: bool,
}

impl Rpc {
    pub async fn start(config: &Config, home: &Path) -> Result<Self> {
        match Mem0::from_env()? {
            Some(backend) => Self::start_managed(config, home, backend).await,
            None => Self::start_inner(config, home, None, false, None).await,
        }
    }

    pub async fn start_managed(config: &Config, home: &Path, backend: Mem0) -> Result<Self> {
        let scratch = tempfile::Builder::new()
            .prefix("pi-sessions-")
            .tempdir_in(&backend.scratch_root)?;
        let managed = ManagedSessions {
            backend,
            scratch,
            active: None,
            dirty: false,
        };
        Self::start_inner(config, home, Some(managed), false, None).await
    }

    /// Start an isolated Pi process without enabling legacy session storage.
    pub async fn start_ephemeral(config: &Config, options: &EphemeralOptions) -> Result<Self> {
        Self::start_inner(config, &options.session_dir, None, false, Some(options)).await
    }

    async fn start_inner(
        config: &Config,
        home: &Path,
        managed: Option<ManagedSessions>,
        observer: bool,
        ephemeral: Option<&EphemeralOptions>,
    ) -> Result<Self> {
        let mut session_dir = managed.as_ref().map_or_else(
            || home.join("sessions"),
            |value| value.scratch.path().to_owned(),
        );
        if let Some(options) = ephemeral {
            session_dir.clone_from(&options.session_dir);
        }
        let mut command = Command::new(&config.pi);
        command
            .args([
                "--mode",
                "rpc",
                "--no-approve",
                "--no-extensions",
                "--extension",
                "builtin:mcp",
                "--extension",
                "builtin:codemode",
                "--no-prompt-templates",
                "--no-context-files",
            ])
            .arg("--session-dir")
            .arg(&session_dir)
            .arg("--tools")
            .arg(&config.tools)
            .arg("--thinking")
            .arg(&config.thinking)
            .current_dir(&config.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        if observer {
            // Override the regular runner's tool/resource selection. No MCP,
            // extensions, project context, or Mem0 session writes in the observer.
            command = Command::new(&config.pi);
            command
                .args([
                    "--mode",
                    "rpc",
                    "--no-session",
                    "--no-tools",
                    "--no-approve",
                    "--no-extensions",
                    "--no-mcp",
                    "--no-skills",
                    "--no-context-files",
                    "--no-prompt-templates",
                    "--thinking",
                    "off",
                ])
                .arg("--session-dir")
                .arg(&session_dir)
                .arg("--system-prompt")
                .arg(crate::watchdog::OBSERVER_PROMPT)
                .current_dir(&config.cwd)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .kill_on_drop(true);
        }
        if let (Some(provider), Some(model)) = (&config.provider, &config.model) {
            command
                .arg("--provider")
                .arg(provider)
                .arg("--model")
                .arg(model);
        }
        if let Some(managed) = &managed {
            command
                .arg("--extension")
                .arg(&managed.backend.extension)
                .env(
                    "PI_RUNTIME_MEM0_RECALL_FILE",
                    managed.scratch.path().join("recall.json"),
                );
        }
        if let Some(options) = ephemeral {
            for extension in &options.extensions {
                command.arg("--extension").arg(extension);
            }
            command
                .arg("--append-system-prompt")
                .arg(&options.append_system_prompt);
            command.envs(options.environment.iter().cloned());
        }
        // A separate process group permits terminating tool subprocesses on timeout.
        command.as_std_mut().process_group(0);
        // Do not confuse the new child with this interactive Pi session.
        for name in [
            "PI_SESSION_FILE",
            "PI_SESSION_ID",
            "PI_CODING_AGENT_SESSION_DIR",
        ] {
            command.env_remove(name);
        }
        let mut child = command.spawn().context("Spawn Pi RPC")?;
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().context("Pi stdout")?;
        let (tx, events) = mpsc::channel(128);
        let observation = Observation::default();
        let observed = observation.clone();
        let ephemeral = ephemeral.is_some();
        let reader = tokio::spawn(async move {
            let mut input = BufReader::new(stdout);
            loop {
                let mut bytes = Vec::new();
                match input.read_until(b'\n', &mut bytes).await {
                    Ok(0) => {
                        let _ = tx.send(Err(anyhow::anyhow!("Pi RPC stdout closed"))).await;
                        break;
                    }
                    Ok(_) => {
                        if bytes.len() > 16 * 1024 * 1024 {
                            let _ = tx
                                .send(Err(anyhow::anyhow!("Pi RPC record exceeds 16 MiB")))
                                .await;
                            break;
                        }
                        let event = serde_json::from_slice::<Value>(&bytes);
                        match event {
                            Ok(event) => {
                                observe(&observed, &event);
                                let kind = event["type"].as_str().unwrap_or("");
                                let relevant = matches!(
                                    kind,
                                    "response"
                                        | "agent_settled"
                                        | "extension_ui_request"
                                        | "auto_retry_end"
                                ) || (kind == "message_end"
                                    && event["message"]["role"] == "assistant")
                                    || (ephemeral
                                        && matches!(
                                            kind,
                                            "message_end"
                                                | "tool_execution_start"
                                                | "tool_execution_end"
                                        ));
                                if relevant && tx.send(Ok(event)).await.is_err() {
                                    break;
                                }
                            }
                            Err(error) => {
                                let _ = tx.send(Err(error.into())).await;
                                break;
                            }
                        }
                    }
                    Err(error) => {
                        let _ = tx.send(Err(error.into())).await;
                        break;
                    }
                }
            }
        });
        let mut rpc = Self {
            child,
            stdin,
            events,
            reader,
            channel: None,
            cwd: config.cwd.clone(),
            healthy: true,
            managed,
            observation,
            ephemeral,
        };
        if let Err(error) =
            tokio::time::timeout(Duration::from_secs(30), rpc.request("get_state", json!({})))
                .await
                .context("Pi startup timeout")
                .and_then(|r| r)
        {
            rpc.stop().await;
            return Err(error);
        }
        Ok(rpc)
    }

    pub async fn start_observer(config: &Config, home: &Path) -> Result<Self> {
        Self::start_inner(config, home, None, true, None).await
    }

    pub async fn inspect_prompt(&mut self, prompt: &str) -> Result<String> {
        self.run_prompt(prompt).await.map(|(text, _)| text)
    }

    /// Send a native RPC command and await its correlated response.
    pub async fn command(&mut self, command: &str, fields: Value) -> Result<Value> {
        self.request(command, fields).await
    }

    /// Run a prompt and await durable handling of each completed message and tool event.
    pub async fn execute_prompt<F, Fut>(&mut self, prompt: &str, progress: F) -> Result<String>
    where
        F: FnMut(Value) -> Fut + Send,
        Fut: Future<Output = Result<()>> + Send,
    {
        self.run_prompt_with_progress(prompt, progress)
            .await
            .map(|(text, _)| text)
    }

    pub fn pid(&self) -> Option<u32> {
        self.child.id()
    }

    pub fn observation(&self) -> Observation {
        *self.observation.lock().unwrap() = Snapshot::default();
        self.observation.clone()
    }

    pub fn is_healthy(&self) -> bool {
        self.healthy
    }

    async fn send(&mut self, record: &Value) -> Result<()> {
        let mut bytes = serde_json::to_vec(record)?;
        bytes.push(b'\n');
        let stdin = self.stdin.as_mut().context("Pi stdin closed")?;
        stdin.write_all(&bytes).await?;
        stdin.flush().await?;
        Ok(())
    }

    async fn receive(&mut self) -> Result<Value> {
        self.events
            .recv()
            .await
            .context("Pi RPC event reader stopped")?
    }

    async fn deny_dialog(&mut self, event: &Value) -> Result<bool> {
        if event["type"] == "extension_ui_request"
            && matches!(
                event["method"].as_str(),
                Some("select" | "confirm" | "input" | "editor")
            )
        {
            self.send(&json!({"type":"extension_ui_response", "id":event["id"], "cancelled":true}))
                .await?;
            tracing::warn!(method = ?event["method"], "Unattended UI dialog cancelled");
            return Ok(true);
        }
        Ok(false)
    }

    async fn request(&mut self, kind: &str, fields: Value) -> Result<Value> {
        self.healthy = false;
        let request_id = id();
        let mut record = fields;
        record["type"] = json!(kind);
        record["id"] = json!(request_id);
        self.send(&record).await?;
        loop {
            let event = self.receive().await?;
            self.deny_dialog(&event).await?;
            if event["type"] == "response" && event["id"] == request_id {
                // A rejected command is still a completed RPC, not a dead child.
                self.healthy = true;
                ensure!(
                    event["success"] == true,
                    "{}",
                    upstream_error(&event["error"], "Pi command failed")
                );
                return Ok(event["data"].clone());
            }
        }
    }

    pub async fn ping(&mut self) -> Result<()> {
        tokio::time::timeout(
            Duration::from_secs(10),
            self.request("get_state", json!({})),
        )
        .await
        .context("Pi health timeout")??;
        Ok(())
    }

    async fn select_channel(&mut self, channel: &str, store: &Store) -> Result<()> {
        if self.channel.as_deref() == Some(channel) {
            return Ok(());
        }
        if let Some(managed) = &self.managed {
            let restored = managed
                .backend
                .load(channel)
                .await
                .context("Load session from Mem0")?;
            if let Some(transcript) = restored.filter(|bytes| !bytes.is_empty()) {
                let path = managed.scratch.path().join(format!("{}.jsonl", id()));
                tokio::fs::write(&path, transcript).await?;
                let response = self
                    .request("switch_session", json!({"sessionPath": path}))
                    .await?;
                ensure!(response["cancelled"] != true, "Session switch cancelled");
            } else {
                let response = self.request("new_session", json!({})).await?;
                ensure!(response["cancelled"] != true, "New session cancelled");
            }
            self.refresh_managed_path().await?;
            self.channel = Some(channel.to_owned());
            return Ok(());
        }
        if let Some(path) = store.session(channel)? {
            let response = self
                .request("switch_session", json!({"sessionPath": path}))
                .await?;
            ensure!(response["cancelled"] != true, "Session switch cancelled");
        } else {
            let response = self.request("new_session", json!({})).await?;
            ensure!(response["cancelled"] != true, "New session cancelled");
            let state = self.request("get_state", json!({})).await?;
            store.save_session(
                channel,
                state["sessionFile"]
                    .as_str()
                    .context("Pi returned no session file")?,
            )?;
        }
        self.channel = Some(channel.to_string());
        Ok(())
    }

    async fn refresh_managed_path(&mut self) -> Result<()> {
        let state = self.request("get_state", json!({})).await?;
        let path = PathBuf::from(
            state["sessionFile"]
                .as_str()
                .context("Pi returned no session file")?,
        );
        let managed = self
            .managed
            .as_mut()
            .context("Mem0 session storage not configured")?;
        ensure!(
            path.parent() == Some(managed.scratch.path()),
            "Pi session path outside runtime directory"
        );
        if managed.active.as_ref() != Some(&path)
            && let Some(previous) = managed.active.replace(path)
        {
            let _ = tokio::fs::remove_file(previous).await;
        }
        Ok(())
    }

    async fn checkpoint(&mut self, turn: Option<(&Task, &str)>) -> Result<()> {
        let (Some(channel), Some(managed)) = (&self.channel, &mut self.managed) else {
            return Ok(());
        };
        if !managed.dirty {
            return Ok(());
        }
        let path = managed
            .active
            .as_ref()
            .context("Missing active Pi session")?;
        match tokio::fs::read_to_string(path).await {
            Ok(transcript) => managed
                .backend
                .save(channel, &transcript, turn)
                .await
                .context("Save session to Mem0")?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound && turn.is_none() => {}
            Err(error) => return Err(error).context("Read temporary Pi session"),
        }
        managed.dirty = false;
        Ok(())
    }

    pub async fn run(&mut self, task: &Task, store: &Store) -> Result<String> {
        if task.source == "message"
            && let Some(command) = commands::ControlCommand::parse(&task.message)
        {
            return self.run_control(command, task, store).await;
        }
        self.healthy = false;
        self.select_channel(&task.channel, store).await?;
        if let Some(managed) = &mut self.managed {
            let recall = if task.source == "message" {
                match managed.backend.recall(&task.message).await {
                    Ok(contents) => contents,
                    Err(error) => {
                        tracing::warn!(%error, "Mem0 recall unavailable for this turn");
                        String::new()
                    }
                }
            } else {
                String::new()
            };
            tokio::fs::write(managed.scratch.path().join("recall.json"), recall).await?;
            managed.dirty = true;
        }

        let result = self.run_prompt(&task.message).await;
        if self.managed.is_some() && self.healthy {
            let turn = match &result {
                Ok((reply, true)) if task.source == "message" => Some((task, reply.as_str())),
                _ => None,
            };
            let saved = async {
                self.refresh_managed_path().await?;
                self.checkpoint(turn).await
            }
            .await;
            if let Err(error) = saved {
                if result.is_ok() {
                    return Err(error);
                }
                tracing::warn!(%error, "Could not checkpoint failed turn; preserving original upstream error");
            }
        }
        result.map(|(output, _)| output)
    }

    async fn run_prompt(&mut self, message: &str) -> Result<(String, bool)> {
        self.run_prompt_with_progress(message, |_| async { Ok(()) })
            .await
    }

    async fn run_prompt_with_progress<F, Fut>(
        &mut self,
        message: &str,
        mut progress: F,
    ) -> Result<(String, bool)>
    where
        F: FnMut(Value) -> Fut + Send,
        Fut: Future<Output = Result<()>> + Send,
    {
        self.healthy = false;
        let request_id = id();
        self.send(&json!({"type":"prompt", "id":request_id, "message":message}))
            .await?;
        let mut accepted = false;
        let mut settled = false;
        let mut aborted = false;
        let mut last_message = Value::Null;
        let mut blocked = false;
        let mut retry_error = None;
        loop {
            let event = self.receive().await?;
            blocked |= self.deny_dialog(&event).await?;
            if matches!(
                event["type"].as_str(),
                Some("tool_execution_start" | "tool_execution_end" | "message_end")
            ) {
                progress(event.clone()).await?;
            }
            match event["type"].as_str() {
                Some("response") if event["id"] == request_id => {
                    if event["success"] != true {
                        self.healthy = true;
                        bail!("{}", upstream_error(&event["error"], "Prompt rejected"));
                    }
                    if event["data"]["disposition"] == "handled" {
                        self.healthy = true;
                        return Ok((
                            "Prompt handled without starting an agent run.".into(),
                            false,
                        ));
                    }
                    accepted = true;
                }
                Some("message_end") if event["message"]["role"] == "assistant" => {
                    last_message = event["message"].clone();
                }
                Some("agent_settled") => {
                    settled = true;
                    aborted = event["aborted"] == true;
                }
                Some("auto_retry_end") if event["success"] == false => {
                    retry_error =
                        Some(upstream_error(&event["finalError"], "Pi retries exhausted"));
                }
                _ => {}
            }
            if accepted && settled {
                ensure!(!aborted, "Agent run aborted");
                self.healthy = true;
                ensure!(
                    !blocked,
                    "Agent requested interactive approval; denied in unattended mode"
                );
                if let Some(error) = retry_error {
                    bail!("{error}");
                }
                let result = assistant_text(&last_message);
                ensure!(
                    !matches!(
                        last_message["stopReason"].as_str(),
                        Some("error" | "aborted" | "length")
                    ),
                    "{}",
                    upstream_error(
                        &last_message["errorMessage"],
                        if result.is_empty() {
                            "Pi incomplete or failed"
                        } else {
                            &result
                        }
                    )
                );
                // Bound SQLite result size while preserving valid UTF-8.
                let mut result = result;
                if result.len() > 256 * 1024 {
                    let mut end = 256 * 1024;
                    while !result.is_char_boundary(end) {
                        end -= 1;
                    }
                    result.truncate(end);
                    result.push_str("\n[Result truncated; full transcript in Pi session]");
                }
                return Ok((result, true));
            }
        }
    }

    pub async fn stop(&mut self) {
        self.stdin.take(); // EOF requests graceful Pi shutdown.
        let pid = self.child.id();
        if tokio::time::timeout(Duration::from_secs(5), self.child.wait())
            .await
            .is_err()
        {
            if let Some(pid) = pid {
                unsafe {
                    libc::kill(-(pid as i32), libc::SIGTERM);
                }
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        // Also remove orphaned tool children in this process group.
        if let Some(pid) = pid {
            unsafe {
                libc::kill(-(pid as i32), libc::SIGKILL);
            }
        }
        let _ = self.child.wait().await;
        self.reader.abort();
        if let Err(error) = self.checkpoint(None).await {
            tracing::error!(%error, "Cannot save partial Pi session during shutdown");
        }
    }
}

impl Drop for Rpc {
    fn drop(&mut self) {
        if self.ephemeral {
            if let Some(pid) = self.child.id() {
                // Cancellation can drop the run before async shutdown gets a turn.
                unsafe { libc::kill(-(pid as i32), libc::SIGKILL) };
            }
            self.reader.abort();
        }
    }
}
