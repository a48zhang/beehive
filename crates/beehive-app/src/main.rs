mod rpc;

use std::{
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use beehive_cloud::CloudStore;
use beehive_core::{BlobStore, EngineError, Message, NewSession, Store, Task};
use beehive_engine::{OpenAi, OpenAiConfig, PI_CHECKPOINT_MEDIA_TYPE, Pi, PiConfig};
use beehive_sqlite::{FileBlobStore, SqliteStore};
use beehive_worker::{EngineRegistry, MEMORY_SESSION_ID, MemoryWriter, Worker, WorkerConfig};
use clap::{Parser, Subcommand, ValueEnum};
use pi_channel_core::{id, paths, secrets};
use pi_runtime::mem0::Mem0Recall;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(version, about = "Beehive session runtime")]
struct Cli {
    #[arg(long, env = "BEEHIVE_HOME", default_value_os_t = paths::data_home("beehive"), global = true)]
    home: PathBuf,
    #[arg(long, env = "BEEHIVE_CLOUD_URL", global = true)]
    cloud_url: Option<String>,
    #[arg(
        long,
        env = "BEEHIVE_CLOUD_TOKEN_FILE",
        global = true,
        requires = "cloud_url"
    )]
    cloud_token_file: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Initialize a runtime data directory and QQ-compatible token.
    Init {
        #[arg(long, default_value_t = 8790, value_parser = clap::value_parser!(u16).range(1..))]
        port: u16,
        #[arg(long, value_enum, default_value_t = EngineName::Pi)]
        engine: EngineName,
    },
    /// Run local execution workers and the loopback QQ RPC endpoint.
    Serve,
    /// Run execution workers without an HTTP server.
    Worker,
    /// Create a session or fork an existing session.
    New {
        #[arg(value_parser = session_id)]
        id: Option<String>,
        #[arg(long, value_parser = session_id)]
        parent: Option<String>,
        #[arg(long, requires = "parent", value_parser = clap::value_parser!(i64).range(0..))]
        fork_at: Option<i64>,
        #[arg(long, value_enum)]
        engine: Option<EngineName>,
    },
    /// List sessions ordered by ID.
    Sessions {
        #[arg(long)]
        after: Option<String>,
        #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u32).range(1..=100))]
        limit: u32,
    },
    /// Read one page of a session's event history.
    History {
        #[arg(value_parser = history_session_id)]
        id: String,
        #[arg(long, default_value_t = 0, value_parser = clap::value_parser!(i64).range(0..))]
        after: i64,
        #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u32).range(1..=100))]
        limit: u32,
    },
    /// Schedule a turn in an existing session.
    Wake {
        #[arg(value_parser = session_id)]
        id: String,
        #[arg(long, default_value = "manual wakeup")]
        reason: String,
        /// Run at an RFC 3339 date and time. Defaults to now.
        #[arg(long, value_parser = parse_time)]
        at: Option<i64>,
    },
    /// Submit a user message and print its task ID.
    Send {
        #[arg(value_parser = session_id)]
        id: String,
        message: String,
        #[arg(long)]
        key: Option<String>,
    },
    /// Look up a submitted task.
    Task { id: String },
    /// Create a session from a Pi JSONL checkpoint.
    ImportPi {
        path: PathBuf,
        #[arg(long, value_parser = session_id)]
        id: Option<String>,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
enum EngineName {
    Pi,
    Openai,
}

impl EngineName {
    fn name(self) -> &'static str {
        match self {
            Self::Pi => "pi",
            Self::Openai => "openai",
        }
    }
}

#[derive(Deserialize, Serialize)]
struct Config {
    port: u16,
    engine: EngineName,
}

struct Storage {
    store: Arc<dyn Store>,
    blobs: Arc<dyn BlobStore>,
}

impl Storage {
    fn open(cli: &Cli) -> Result<Self> {
        if let Some(url) = &cli.cloud_url {
            let token_path = cli
                .cloud_token_file
                .as_deref()
                .context("Remote storage requires --cloud-token-file")?;
            let cloud = Arc::new(CloudStore::new(url, secrets::read_token(token_path)?)?);
            return Ok(Self {
                store: cloud.clone(),
                blobs: cloud,
            });
        }
        Ok(Self {
            store: Arc::new(SqliteStore::open(cli.home.join("beehive.sqlite3"))?),
            blobs: Arc::new(FileBlobStore::open(cli.home.join("blobs"))?),
        })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    pi_channel_core::init_logging();
    let cli = Cli::parse();
    if let Command::Init { port, engine } = cli.command {
        return init(&cli, Config { port, engine });
    }
    let config: Config = serde_json::from_slice(
        &fs::read(cli.home.join("config.json")).context("Initialize first: beehive init")?,
    )?;
    ensure!(config.port != 0, "Configuration port must be nonzero");
    let storage = Storage::open(&cli)?;
    let store = storage.store.as_ref();
    match cli.command {
        Command::Init { .. } => unreachable!(),
        Command::Serve => {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, config.port)).await?;
            let token = secrets::token(&cli.home)?;
            let worker = make_worker(&storage, &config).await?;
            let app = rpc::router(storage.store, token, config.engine.name());
            let stop = CancellationToken::new();
            let server =
                axum::serve(listener, app).with_graceful_shutdown(stop.clone().cancelled_owned());
            tracing::info!(port = config.port, "Listening for QQ message RPC");
            tokio::try_join!(run_until_shutdown(worker, stop), async {
                server.await.map_err(anyhow::Error::from)
            })?;
        }
        Command::Worker => {
            run_until_shutdown(
                make_worker(&storage, &config).await?,
                CancellationToken::new(),
            )
            .await?;
        }
        Command::New {
            id,
            parent,
            fork_at,
            engine,
        } => {
            let parent_session = match parent.as_deref() {
                Some(id) => Some(
                    store
                        .get_session(id)
                        .await?
                        .context("Parent session not found")?,
                ),
                None => None,
            };
            let fork_at =
                fork_at.or_else(|| parent_session.as_ref().map(|session| session.revision));
            let config = match (engine, parent_session) {
                (Some(engine), _) => json!({"engine": engine.name()}),
                (None, Some(parent)) => parent.config,
                (None, None) => json!({"engine": config.engine.name()}),
            };
            let session = NewSession {
                id: id.unwrap_or_else(pi_channel_core::id),
                parent_id: parent,
                fork_at,
                config,
                metadata: Value::Null,
            };
            print_json(&store.create_session(session, now()).await?)?;
        }
        Command::Sessions { after, limit } => {
            print_json(&store.list_sessions(after.as_deref(), limit).await?)?;
        }
        Command::History { id, after, limit } => {
            ensure!(store.get_session(&id).await?.is_some(), "Session not found");
            print_json(&store.list_events(&id, after, limit).await?)?;
        }
        Command::Wake { id, reason, at } => {
            let now = now();
            print_json(
                &store
                    .schedule_wake(&id, &reason, at.unwrap_or(now), now)
                    .await?,
            )?;
        }
        Command::Send { id, message, key } => {
            let input = pi_channel_core::protocol::Submit {
                channel: id,
                message,
                idempotency_key: key,
            };
            println!("{}", rpc::submit(store, input, config.engine.name()).await?);
        }
        Command::Task { id } => {
            print_json(&store.get_task(&id).await?.context("Task not found")?)?;
        }
        Command::ImportPi { path, id } => {
            import_pi(&storage, &path, id).await?;
        }
    }
    Ok(())
}

fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn parse_time(value: &str) -> Result<i64, chrono::ParseError> {
    Ok(chrono::DateTime::parse_from_rfc3339(value)?.timestamp_millis())
}

fn session_id(value: &str) -> Result<String, &'static str> {
    if !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-.:".contains(&byte))
    {
        Ok(value.to_owned())
    } else {
        Err("Session ID must be 1–64 ASCII letters, digits, or punctuation from _-.:")
    }
}

fn history_session_id(value: &str) -> Result<String, &'static str> {
    if value == MEMORY_SESSION_ID {
        Ok(value.to_owned())
    } else {
        session_id(value)
    }
}

fn print_json(value: &impl Serialize) -> Result<()> {
    serde_json::to_writer_pretty(io::stdout().lock(), value)?;
    println!();
    Ok(())
}

fn init(cli: &Cli, config: Config) -> Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&cli.home)?;
    let config_path = cli.home.join("config.json");
    ensure!(!config_path.exists(), "Beehive already initialized");
    Storage::open(cli)?;
    let token_path = cli.home.join("token");
    if token_path.exists() {
        secrets::read_token(&token_path)?;
    } else {
        secrets::private_write(&token_path, format!("{}\n", id()).as_bytes())?;
    }
    let mut document = serde_json::to_vec_pretty(&config)?;
    document.push(b'\n');
    secrets::private_write(&config_path, &document)?;
    println!("Initialized {}", cli.home.canonicalize()?.display());
    Ok(())
}

struct Mem0Writer {
    client: Arc<Mem0Recall>,
    scope: String,
}

#[async_trait]
impl MemoryWriter for Mem0Writer {
    fn scope(&self) -> &str {
        &self.scope
    }

    async fn write_turn(&self, task: &Task, reply: &Message) -> Result<(), EngineError> {
        self.client
            .write_turn(&task.session_id, &task.id, &task.message.text, &reply.text)
            .await
            .map_err(|error| {
                if error.is_retryable() {
                    EngineError::Transient(error.to_string())
                } else {
                    EngineError::Permanent(error.to_string())
                }
            })
    }
}

async fn make_worker(storage: &Storage, config: &Config) -> Result<Worker> {
    let mut registry = EngineRegistry::new();
    let pi_path = std::env::var_os("BEEHIVE_PI_EXECUTABLE");
    let use_pi = pi_path.is_some() || matches!(config.engine, EngineName::Pi);
    let writeback = match std::env::var("BEEHIVE_MEM0_WRITEBACK") {
        Err(std::env::VarError::NotPresent) => true,
        Ok(value) if value == "on" => true,
        Ok(value) if value == "off" => false,
        _ => bail!("BEEHIVE_MEM0_WRITEBACK must be on or off"),
    };
    let mem0 = if use_pi || writeback {
        Mem0Recall::from_env()?.map(Arc::new)
    } else {
        None
    };
    if use_pi {
        let executable = match pi_path {
            Some(path) => PathBuf::from(path)
                .canonicalize()
                .context("Resolve BEEHIVE_PI_EXECUTABLE")?,
            None => std::env::var_os("PATH")
                .and_then(|path| {
                    std::env::split_paths(&path)
                        .map(|dir| dir.join("pi"))
                        .find(|file| file.is_file())
                })
                .context("Install Pi or set BEEHIVE_PI_EXECUTABLE")?
                .canonicalize()?,
        };
        let cwd = std::env::var_os("BEEHIVE_PI_CWD")
            .map_or_else(std::env::current_dir, fs::canonicalize)?;
        let mut pi = PiConfig::new(executable, cwd);
        pi.provider = std::env::var("BEEHIVE_PI_PROVIDER").ok();
        pi.model = std::env::var("BEEHIVE_PI_MODEL").ok();
        let pi = Arc::new(Pi::new(pi)?.with_mem0_client(mem0.clone()));
        registry.register_shared("pi", pi.clone());
        if matches!(config.engine, EngineName::Pi) {
            registry.register_shared("default", pi);
        }
    }
    let endpoint = std::env::var("BEEHIVE_OPENAI_ENDPOINT").ok();
    if endpoint.is_some() || matches!(config.engine, EngineName::Openai) {
        let endpoint =
            endpoint.context("Set BEEHIVE_OPENAI_ENDPOINT to the chat completions URL")?;
        let model = std::env::var("BEEHIVE_OPENAI_MODEL").context("Set BEEHIVE_OPENAI_MODEL")?;
        let api_key = std::env::var_os("BEEHIVE_OPENAI_KEY_FILE")
            .map(|path| fs::read_to_string(path).map(|key| key.trim().to_owned()))
            .transpose()
            .context("Read BEEHIVE_OPENAI_KEY_FILE")?;
        let openai = Arc::new(OpenAi::new(OpenAiConfig {
            endpoint,
            model,
            api_key,
        })?);
        registry.register_shared("openai", openai.clone());
        if matches!(config.engine, EngineName::Openai) {
            registry.register_shared("default", openai);
        }
    }
    let mut worker = Worker::new(
        storage.store.clone(),
        storage.blobs.clone(),
        registry,
        WorkerConfig::default(),
    )?;
    if writeback && let Some(client) = mem0 {
        let scope = client.write_scope();
        worker = worker
            .with_memory_writer(Arc::new(Mem0Writer { client, scope }))
            .await?;
    }
    Ok(worker)
}

async fn run_until_shutdown(worker: Worker, stop: CancellationToken) -> Result<()> {
    let worker = worker.run(stop.clone());
    tokio::pin!(worker);
    let result = tokio::select! {
        result = &mut worker => result,
        signal = shutdown_signal() => {
            stop.cancel();
            signal?;
            worker.await
        }
    };
    stop.cancel();
    Ok(result?)
}

async fn shutdown_signal() -> io::Result<()> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result,
        _ = terminate.recv() => Ok(()),
    }
}

async fn import_pi(storage: &Storage, path: &Path, id: Option<String>) -> Result<()> {
    const MAX_CHECKPOINT_BYTES: u64 = 16 * 1024 * 1024;
    let mut bytes = Vec::new();
    fs::File::open(path)?
        .take(MAX_CHECKPOINT_BYTES + 1)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() <= MAX_CHECKPOINT_BYTES as usize,
        "Pi checkpoint exceeds 16 MiB"
    );
    let document = std::str::from_utf8(&bytes)?;
    let mut lines = document.lines();
    let header: Value = serde_json::from_str(lines.next().context("Empty Pi JSONL checkpoint")?)?;
    ensure!(
        header["type"] == "session",
        "Pi JSONL checkpoint has no session header"
    );
    for line in lines.filter(|line| !line.trim().is_empty()) {
        let entry: Value = serde_json::from_str(line)?;
        ensure!(
            entry.is_object(),
            "Pi JSONL checkpoint entries must be objects"
        );
    }
    let blob = storage.blobs.put(PI_CHECKPOINT_MEDIA_TYPE, bytes).await?;
    let session = NewSession {
        id: id.unwrap_or_else(pi_channel_core::id),
        parent_id: None,
        fork_at: None,
        config: json!({"engine": "pi"}),
        metadata: Value::Null,
    };
    print_json(&storage.store.import_session(session, blob, now()).await?)
}
