use crate::store::Task;
use anyhow::{Context, Result, ensure};
use reqwest::{Client, StatusCode, Url};
use serde_json::{Value, json};
use std::{
    env, fmt,
    net::IpAddr,
    path::{Path, PathBuf},
    time::Duration,
};

pub struct Mem0 {
    search: Mem0Recall,
    pub scratch_root: PathBuf,
    pub extension: PathBuf,
}

pub struct Mem0Recall {
    client: Client,
    base: Url,
    memories: Url,
    key: String,
    user: String,
}

#[derive(Debug)]
pub enum Mem0WriteError {
    InvalidRequest,
    Transport,
    Http(StatusCode),
}

impl Mem0WriteError {
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::InvalidRequest => false,
            Self::Transport => true,
            Self::Http(status) => {
                status.is_server_error()
                    || matches!(
                        *status,
                        StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS
                    )
            }
        }
    }
}

impl fmt::Display for Mem0WriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRequest => f.write_str("Invalid Mem0 write request"),
            Self::Transport => f.write_str("Mem0 write request failed in transit"),
            Self::Http(status) => write!(f, "Mem0 write returned HTTP {status}"),
        }
    }
}

impl std::error::Error for Mem0WriteError {}

impl Mem0 {
    pub fn from_env() -> Result<Option<Self>> {
        let Some(url) = env::var_os("PI_RUNTIME_MEM0_URL") else {
            return Ok(None);
        };
        let key_path = env::var("PI_RUNTIME_MEM0_KEY_FILE")?;
        let key = pi_channel_core::secrets::read_token(Path::new(&key_path))?;
        let runtime_dir = env::var("RUNTIME_DIRECTORY")?;
        let user = env::var("PI_RUNTIME_MEM0_USER")?;
        let extension = PathBuf::from(env::var("PI_RUNTIME_MEM0_EXTENSION")?);
        ensure!(extension.is_file(), "Mem0 extension is missing");
        Ok(Some(Self::new(
            url.to_str().context("Invalid Mem0 URL")?,
            &key,
            &user,
            Path::new(&runtime_dir),
            extension,
        )?))
    }

    pub fn new(
        base: &str,
        key: &str,
        user: &str,
        scratch_root: &Path,
        extension: PathBuf,
    ) -> Result<Self> {
        Ok(Self {
            search: Mem0Recall::new(base, key, user)?,
            scratch_root: scratch_root.canonicalize()?,
            extension,
        })
    }

    pub async fn load(&self, channel: &str) -> Result<Option<Vec<u8>>> {
        let response = self
            .search
            .client
            .get(self.search.base.join("/pi/sessions")?)
            .query(&[("channel", channel)])
            .header("X-API-Key", &self.search.key)
            .send()
            .await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        Ok(Some(response.error_for_status()?.bytes().await?.to_vec()))
    }

    pub async fn save(
        &self,
        channel: &str,
        transcript: &str,
        turn: Option<(&Task, &str)>,
    ) -> Result<()> {
        let turn = turn.map(|(task, reply)| {
            json!({
                "task_id": task.id, "user_id": self.search.user, "message": task.message, "reply": reply,
            })
        });
        self.search
            .client
            .put(self.search.base.join("/pi/sessions")?)
            .query(&[("channel", channel)])
            .header("X-API-Key", &self.search.key)
            .json(&json!({"transcript": transcript, "turn": turn}))
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }

    pub fn into_recall(self) -> Mem0Recall {
        self.search
    }

    pub async fn recall(&self, query: &str) -> Result<String> {
        self.search.recall(query).await
    }
}

impl Mem0Recall {
    pub fn from_env() -> Result<Option<Self>> {
        let Some(url) = env::var_os("PI_RUNTIME_MEM0_URL") else {
            return Ok(None);
        };
        let key_path = env::var("PI_RUNTIME_MEM0_KEY_FILE")?;
        let key = pi_channel_core::secrets::read_token(Path::new(&key_path))?;
        let user = env::var("PI_RUNTIME_MEM0_USER")?;
        Ok(Some(Self::new(
            url.to_str().context("Invalid Mem0 URL")?,
            &key,
            &user,
        )?))
    }

    pub fn new(base: &str, key: &str, user: &str) -> Result<Self> {
        let base = Url::parse(base)?;
        ensure!(
            base.scheme() == "http"
                && base
                    .host_str()
                    .and_then(|host| host.parse::<IpAddr>().ok())
                    .is_some_and(|host| host.is_loopback())
                && base.username().is_empty()
                && base.password().is_none(),
            "Mem0 URL must use a local loopback address"
        );
        ensure!(!user.is_empty(), "Mem0 user is required");
        Ok(Self {
            client: Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(12))
                .build()?,
            memories: base.join("/memories")?,
            base,
            key: key.to_owned(),
            user: user.to_owned(),
        })
    }

    /// Identifies the destination for queued writes across worker configuration changes.
    pub fn write_scope(&self) -> String {
        json!([self.memories.as_str(), self.user]).to_string()
    }

    /// Submit a completed turn to Mem0 independently of Pi session storage.
    pub async fn write_turn(
        &self,
        session_id: &str,
        task_id: &str,
        message: &str,
        reply: &str,
    ) -> std::result::Result<(), Mem0WriteError> {
        let response = self
            .client
            .post(self.memories.clone())
            .header("X-API-Key", &self.key)
            .header("Idempotency-Key", task_id)
            .json(&json!({
                "messages": [
                    {"role": "user", "content": message},
                    {"role": "assistant", "content": reply},
                ],
                "user_id": self.user,
                "metadata": {"source": "beehive", "session_id": session_id, "task_id": task_id},
            }))
            .send()
            .await
            .map_err(|error| {
                if error.is_builder() {
                    Mem0WriteError::InvalidRequest
                } else {
                    Mem0WriteError::Transport
                }
            })?;
        let status = response.status();
        if status.is_success() {
            Ok(())
        } else {
            Err(Mem0WriteError::Http(status))
        }
    }

    pub async fn recall(&self, query: &str) -> Result<String> {
        let response: Value = self
            .client
            .post(self.base.join("/search")?)
            .header("X-API-Key", &self.key)
            .timeout(Duration::from_secs(3))
            .json(&json!({
                "query": query, "filters": {"user_id": self.user}, "top_k": 4,
            }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let hits = response["results"]
            .as_array()
            .context("Mem0 results missing")?;
        let records = hits
            .iter()
            .filter_map(|hit| {
                let text = hit["memory"]
                    .as_str()?
                    .chars()
                    .take(1400)
                    .collect::<String>();
                Some(json!({
                    "text": text,
                    "source": hit["metadata"]["source"],
                    "session_id": hit["metadata"]["session_id"],
                    "path": hit["metadata"]["path"],
                }))
            })
            .collect::<Vec<_>>();
        if records.is_empty() {
            return Ok(String::new());
        }
        Ok(serde_json::to_string(&records)?)
    }
}
