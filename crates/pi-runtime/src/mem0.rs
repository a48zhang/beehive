use crate::store::Task;
use anyhow::{Context, Result, ensure};
use reqwest::{Client, StatusCode, Url};
use serde_json::{Value, json};
use std::{
    env,
    net::IpAddr,
    path::{Path, PathBuf},
    time::Duration,
};

pub struct Mem0 {
    client: Client,
    base: Url,
    key: String,
    user: String,
    pub scratch_root: PathBuf,
    pub extension: PathBuf,
}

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
            base,
            key: key.to_owned(),
            user: user.to_owned(),
            scratch_root: scratch_root.canonicalize()?,
            extension,
        })
    }

    pub async fn load(&self, channel: &str) -> Result<Option<Vec<u8>>> {
        let response = self
            .client
            .get(self.base.join("/pi/sessions")?)
            .query(&[("channel", channel)])
            .header("X-API-Key", &self.key)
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
                "task_id": task.id, "user_id": self.user, "message": task.message, "reply": reply,
            })
        });
        self.client
            .put(self.base.join("/pi/sessions")?)
            .query(&[("channel", channel)])
            .header("X-API-Key", &self.key)
            .json(&json!({"transcript": transcript, "turn": turn}))
            .send()
            .await?
            .error_for_status()?;
        Ok(())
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
