use crate::session::{self, SessionTools};
use async_trait::async_trait;
use beehive_core::{Decision, Engine, EngineError, EngineIo, EventKind, Turn};
use reqwest::{Client, Url, header::HeaderValue};
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Duration;

#[derive(Clone)]
pub struct OpenAiConfig {
    pub endpoint: String,
    pub api_key: Option<String>,
    pub model: String,
}

pub struct OpenAi {
    endpoint: Url,
    authorization: Option<HeaderValue>,
    model: String,
    client: Client,
}

impl OpenAi {
    pub const NAME: &str = "openai";

    pub fn new(config: OpenAiConfig) -> Result<Self, EngineError> {
        let endpoint = Url::parse(&config.endpoint)
            .map_err(|_| permanent("Invalid OpenAI-compatible endpoint URL"))?;
        if !matches!(endpoint.scheme(), "http" | "https")
            || endpoint.host().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
        {
            return Err(permanent(
                "OpenAI-compatible endpoint must use HTTP(S) without embedded credentials",
            ));
        }
        if config.model.trim().is_empty() {
            return Err(permanent("OpenAI-compatible model is required"));
        }
        let authorization = config
            .api_key
            .map(|key| {
                let mut value = HeaderValue::from_str(&format!("Bearer {key}"))
                    .map_err(|_| permanent("Invalid OpenAI API key"))?;
                value.set_sensitive(true);
                Ok::<_, EngineError>(value)
            })
            .transpose()?;
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(180))
            .build()
            .map_err(|error| permanent(error.to_string()))?;
        Ok(Self {
            endpoint,
            authorization,
            model: config.model,
            client,
        })
    }

    async fn complete(&self, messages: &[Value]) -> Result<Choice, EngineError> {
        let parameters: Value = serde_json::from_str(include_str!("session_tool.json"))
            .expect("bundled session tool schema is valid JSON");
        let request = self.client.post(self.endpoint.clone());
        let request = match &self.authorization {
            Some(auth) => request.header(reqwest::header::AUTHORIZATION, auth),
            None => request,
        };
        let response = request
            .json(&json!({
                "model": self.model,
                "messages": messages,
                "tools": [{
                    "type": "function",
                    "function": {
                        "name": session::TOOL_NAME,
                        "description": session::TOOL_DESCRIPTION,
                        "parameters": parameters
                    }
                }],
            }))
            .send()
            .await
            .map_err(|error| EngineError::Transient(error.without_url().to_string()))?;
        let status = response.status();
        if !status.is_success() {
            let error = response.json::<Value>().await.unwrap_or_default();
            let message = error["error"]["message"]
                .as_str()
                .map(|text| text.chars().take(2048).collect::<String>())
                .unwrap_or_else(|| status.to_string());
            return Err(
                if status.is_server_error() || matches!(status.as_u16(), 408 | 429) {
                    EngineError::Transient(message)
                } else {
                    permanent(message)
                },
            );
        }
        let result: Response = response.json().await.map_err(|error| {
            permanent(format!(
                "Invalid OpenAI-compatible response: {}",
                error.without_url()
            ))
        })?;
        result
            .choices
            .into_iter()
            .next()
            .ok_or_else(|| permanent("Model returned no completion choices"))
    }
}

#[derive(Deserialize)]
struct Response {
    choices: Vec<Choice>,
}

#[derive(Deserialize)]
struct Choice {
    finish_reason: Option<String>,
    message: Value,
}

fn permanent(error: impl Into<String>) -> EngineError {
    EngineError::Permanent(error.into())
}

#[async_trait]
impl Engine for OpenAi {
    async fn run(&self, context: Turn, io: &dyn EngineIo) -> Result<Decision, EngineError> {
        let mut messages = history(&context, io).await?;
        let mut tools = SessionTools::new(&context, io);
        for _ in 0..24 {
            let choice = self.complete(&messages).await?;
            let text = choice.message["content"].as_str();
            if matches!(
                choice.finish_reason.as_deref(),
                Some("length" | "content_filter")
            ) {
                return Err(permanent(
                    "Model returned an incomplete or filtered response",
                ));
            }
            let calls = choice.message["tool_calls"].as_array();
            if let Some(calls) = calls.filter(|calls| !calls.is_empty()) {
                messages.push(json!({"role":"assistant","content": text, "tool_calls":calls}));
                for call in calls {
                    let id = call["id"]
                        .as_str()
                        .ok_or_else(|| permanent("Model returned a tool call without an ID"))?;
                    let result = if call["function"]["name"] == session::TOOL_NAME {
                        match call["function"]["arguments"]
                            .as_str()
                            .and_then(|args| serde_json::from_str::<Value>(args).ok())
                        {
                            Some(arguments) => tools.call(arguments).await?,
                            None => json!({"error":"Invalid tool arguments"}),
                        }
                    } else {
                        json!({"error":"Unknown tool"})
                    };
                    messages.push(
                        json!({"role":"tool","tool_call_id":id,"content":result.to_string()}),
                    );
                }
            } else {
                if text.is_none() && !tools.has_disposition() {
                    return Err(permanent(
                        choice.message["refusal"]
                            .as_str()
                            .unwrap_or("Model returned no reply"),
                    ));
                }
                return Ok(tools.finish(text.unwrap_or_default().to_owned()));
            }
        }
        Err(permanent("Model exceeded the session tool-call limit"))
    }
}

async fn history(turn: &Turn, io: &dyn EngineIo) -> Result<Vec<Value>, EngineError> {
    let trigger = session::trigger(turn)?;
    let mut message = session::trigger_text(turn, io).await?;
    if turn.wakeup.attempts > 1 {
        message = format!(
            "This wakeup is being resumed after an interrupted execution. Staged Beehive session actions from prior attempts were discarded.\n\nOriginal wakeup input:\n{message}"
        );
    }
    let mut messages = vec![json!({
        "role":"system",
        "content":format!("{}\nCurrent Beehive turn: {}", session::INSTRUCTIONS, session::turn_metadata(turn))
    })];
    let previous_tasks = session::previous_tasks(turn);
    for event in &turn.events {
        let role = match &event.kind {
            EventKind::Input { task_id, .. } if !previous_tasks.contains(task_id.as_str()) => {
                continue;
            }
            EventKind::Output { task_id, .. }
                if event.sequence < trigger.sequence
                    || task_id
                        .as_ref()
                        .is_some_and(|id| previous_tasks.contains(id.as_str())) =>
            {
                "assistant"
            }
            EventKind::Waiting { task_id, .. }
                if event.sequence < trigger.sequence
                    || task_id
                        .as_ref()
                        .is_some_and(|id| previous_tasks.contains(id.as_str())) =>
            {
                messages.push(json!({"role":"user","content":format!("Session recorded: {}", json!(event.kind))}));
                continue;
            }
            _ if event.sequence < trigger.sequence => "user",
            _ => continue,
        };
        if let Some(text) = session::event_text(&event.kind) {
            messages.push(json!({"role":role,"content":text}));
        }
    }
    messages.push(json!({"role":"user","content":message}));
    Ok(messages)
}
