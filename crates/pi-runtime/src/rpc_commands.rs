//! Channel control commands are RPC operations, never model prompts.
use super::*;

pub(super) enum ControlCommand<'a> {
    New(&'a str),
    Model(&'a str),
    Compact(&'a str),
}

impl<'a> ControlCommand<'a> {
    pub(super) fn parse(message: &'a str) -> Option<Self> {
        let text = message.trim();
        let (name, arguments) = text.split_once(char::is_whitespace).unwrap_or((text, ""));
        let arguments = arguments.trim();
        match name {
            "/new" => Some(Self::New(arguments)),
            "/model" => Some(Self::Model(arguments)),
            "/compact" => Some(Self::Compact(arguments)),
            _ => None,
        }
    }
}

impl Rpc {
    /// Invoke a Pi control command without routing it through the agent.
    pub async fn execute_control(&mut self, message: &str) -> Option<Result<String>> {
        let command = ControlCommand::parse(message)?;
        Some(self.apply_control(command).await)
    }

    pub(super) async fn run_control(
        &mut self,
        command: ControlCommand<'_>,
        task: &Task,
        store: &Store,
    ) -> Result<String> {
        if matches!(command, ControlCommand::New(_)) {
            // Do not load the old session just to discard it: it may be broken.
            let reply = self.apply_control(command).await?;
            self.channel = None;
            if self.managed.is_some() {
                self.checkpoint_control(&task.channel).await?;
            } else {
                let state = self.request("get_state", json!({})).await?;
                store.save_session(
                    &task.channel,
                    state["sessionFile"]
                        .as_str()
                        .context("Pi returned no session file")?,
                )?;
            }
            self.channel = Some(task.channel.clone());
            return Ok(reply);
        }

        self.select_channel(&task.channel, store).await?;
        let should_checkpoint = !matches!(command, ControlCommand::Model(""));
        let reply = self.apply_control(command).await?;
        if should_checkpoint {
            self.checkpoint_control(&task.channel).await?;
        }
        Ok(reply)
    }

    async fn apply_control(&mut self, command: ControlCommand<'_>) -> Result<String> {
        match command {
            ControlCommand::Model(arguments) => {
                let state = self.request("get_state", json!({})).await?;
                let available = self.request("get_available_models", json!({})).await?;
                let models = available["models"]
                    .as_array()
                    .context("Pi returned no model list")?;
                if arguments.is_empty() {
                    let model = &state["model"];
                    let mut reply = format!(
                        "当前模型：{}/{}\n用法：/model <provider>/<modelId>\n可用模型：",
                        model["provider"].as_str().unwrap_or("?"),
                        model["id"].as_str().unwrap_or("?")
                    );
                    for model in models {
                        if let (Some(provider), Some(id)) =
                            (model["provider"].as_str(), model["id"].as_str())
                        {
                            reply.push_str(&format!("\n{provider}/{id}"));
                        }
                    }
                    return Ok(reply);
                }
                let fields: Vec<_> = arguments.split_whitespace().collect();
                ensure!(
                    fields.len() <= 2,
                    "用法：/model <provider>/<modelId> 或 /model <provider> <modelId>"
                );
                let matches: Vec<_> = models
                    .iter()
                    .filter(|model| {
                        let (Some(provider), Some(id)) =
                            (model["provider"].as_str(), model["id"].as_str())
                        else {
                            return false;
                        };
                        match fields.as_slice() {
                            [selector] => {
                                *selector == id || *selector == format!("{provider}/{id}")
                            }
                            [wanted_provider, wanted_id] => {
                                *wanted_provider == provider && *wanted_id == id
                            }
                            _ => false,
                        }
                    })
                    .collect();
                ensure!(
                    !matches.is_empty(),
                    "未找到模型：{arguments}。发送 /model 查看可用模型。"
                );
                ensure!(
                    matches.len() == 1,
                    "模型名称不唯一，请使用 /model <provider>/<modelId>。"
                );
                let model = matches[0];
                self.request(
                    "set_model",
                    json!({"provider":model["provider"],"modelId":model["id"]}),
                )
                .await?;
                Ok(format!(
                    "已切换模型：{}/{}",
                    model["provider"].as_str().unwrap(),
                    model["id"].as_str().unwrap()
                ))
            }
            ControlCommand::Compact(instructions) => {
                let mut fields = json!({});
                if !instructions.is_empty() {
                    fields["customInstructions"] = json!(instructions);
                }
                // Compaction may call the provider, but never enters prompt/run.
                let result = self.request("compact", fields).await?;
                let before = result["tokensBefore"].as_u64();
                let after = result["estimatedTokensAfter"].as_u64();
                Ok(match (before, after) {
                    (Some(before), Some(after)) => {
                        format!("会话已压缩：{before} → 约 {after} tokens。")
                    }
                    _ => "会话已压缩。".into(),
                })
            }
            ControlCommand::New(arguments) => {
                ensure!(arguments.is_empty(), "用法：/new");
                let response = self.request("new_session", json!({})).await?;
                ensure!(response["cancelled"] != true, "New session cancelled");
                Ok("已新建会话。".into())
            }
        }
    }

    async fn checkpoint_control(&mut self, channel: &str) -> Result<()> {
        if self.managed.is_none() {
            return Ok(());
        }
        self.refresh_managed_path().await?;
        let path = self
            .managed
            .as_ref()
            .unwrap()
            .active
            .clone()
            .context("Missing active Pi session")?;
        let transcript = self.read_checkpoint_file(&path).await?;
        let managed = self.managed.as_mut().unwrap();
        managed.dirty = true;
        // A control confirmation is not a model-generated memory turn.
        managed.backend.save(channel, &transcript, None).await?;
        managed.dirty = false;
        Ok(())
    }

    /// Read Pi's native snapshot from the private directory owned by this run.
    pub async fn native_checkpoint(&mut self, session_dir: &Path) -> Result<Vec<u8>> {
        let path = self.native_session_file(session_dir).await?;
        Ok(self.read_checkpoint_file(&path).await?.into_bytes())
    }

    pub async fn native_session_file(&mut self, session_dir: &Path) -> Result<PathBuf> {
        let state = self.request("get_state", json!({})).await?;
        let path = PathBuf::from(
            state["sessionFile"]
                .as_str()
                .context("Pi returned no session file")?,
        );
        ensure!(
            path.parent() == Some(session_dir),
            "Pi session path outside execution directory"
        );
        Ok(path)
    }

    async fn read_checkpoint_file(&mut self, path: &Path) -> Result<String> {
        if self.ephemeral
            && let Ok(metadata) = tokio::fs::symlink_metadata(path).await
        {
            ensure!(metadata.is_file(), "Pi session path must be a regular file");
        }
        match tokio::fs::read_to_string(path).await {
            Ok(text) => Ok(text),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                // Pi lazily creates files only after a conversation starts. Build
                // a valid v3 snapshot from native state/entries for Mem0 instead
                // of saving an empty string or creating Pi's file behind its back.
                let state = self.request("get_state", json!({})).await?;
                let session_id = state["sessionId"]
                    .as_str()
                    .context("Pi returned no session ID")?;
                let entries = self.request("get_entries", json!({})).await?;
                let header = json!({"type":"session","version":3,"id":session_id,
                    "timestamp":chrono::Utc::now().to_rfc3339(),"cwd":self.cwd});
                let mut transcript = format!("{header}\n");
                for entry in entries["entries"]
                    .as_array()
                    .context("Pi returned no session entries")?
                {
                    transcript.push_str(&serde_json::to_string(entry)?);
                    transcript.push('\n');
                }
                Ok(transcript)
            }
            Err(error) => Err(error.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_exact_builtin_command_names_are_intercepted() {
        assert!(matches!(
            ControlCommand::parse(" /new\n"),
            Some(ControlCommand::New(""))
        ));
        assert!(matches!(
            ControlCommand::parse("/model\tprovider/model"),
            Some(ControlCommand::Model("provider/model"))
        ));
        assert!(matches!(
            ControlCommand::parse("/compact 保留关键决策"),
            Some(ControlCommand::Compact("保留关键决策"))
        ));
        for text in [
            "hello /new",
            "/newspaper",
            "/modelish",
            "/compactly",
            "/skill:example",
            "/handled",
        ] {
            assert!(ControlCommand::parse(text).is_none());
        }
    }
}
