use crate::PiConfig;
use anyhow::{Context, Result, bail, ensure};
use beehive_core::id;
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
    cwd: PathBuf,
    healthy: bool,
}

/// Extra resources for a single execution, owned by its caller.
pub struct LaunchOptions {
    pub session_dir: PathBuf,
    pub extensions: Vec<PathBuf>,
    pub environment: Vec<(OsString, OsString)>,
    pub append_system_prompt: String,
}

impl Rpc {
    pub async fn start(config: &PiConfig, options: &LaunchOptions) -> Result<Self> {
        let mut command = Command::new(&config.executable);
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
            .arg(&options.session_dir)
            .arg("--tools")
            .arg(&config.tools)
            .arg("--thinking")
            .arg(&config.thinking)
            .current_dir(&config.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        if let (Some(provider), Some(model)) = (&config.provider, &config.model) {
            command
                .arg("--provider")
                .arg(provider)
                .arg("--model")
                .arg(model);
        }
        for extension in &options.extensions {
            command.arg("--extension").arg(extension);
        }
        command
            .arg("--append-system-prompt")
            .arg(&options.append_system_prompt);
        command.envs(options.environment.iter().cloned());
        // Stop tool subprocesses together with Pi.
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
                                let relevant = matches!(
                                    event["type"].as_str(),
                                    Some(
                                        "response"
                                            | "agent_settled"
                                            | "extension_ui_request"
                                            | "auto_retry_end"
                                            | "message_end"
                                            | "tool_execution_start"
                                            | "tool_execution_end"
                                    )
                                );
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
            cwd: config.cwd.clone(),
            healthy: true,
        };
        if let Err(error) =
            tokio::time::timeout(Duration::from_secs(30), rpc.command("get_state", json!({})))
                .await
                .context("Pi startup timeout")
                .and_then(|r| r)
        {
            rpc.stop().await;
            return Err(error);
        }
        Ok(rpc)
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

    pub async fn command(&mut self, kind: &str, fields: Value) -> Result<Value> {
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

    pub async fn execute_prompt<F, Fut>(&mut self, message: &str, mut progress: F) -> Result<String>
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
                        return Ok("Prompt handled without starting an agent run.".into());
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
                return Ok(result);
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
    }
}

impl Drop for Rpc {
    fn drop(&mut self) {
        if let Some(pid) = self.child.id() {
            // Cancellation can drop the run before async shutdown gets a turn.
            unsafe { libc::kill(-(pid as i32), libc::SIGKILL) };
        }
        self.reader.abort();
    }
}
