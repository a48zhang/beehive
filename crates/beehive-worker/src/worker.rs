use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use beehive_core::{
    Action, BlobStore, Claim, Completion, Decision, EngineError, EngineIo, Event, EventKind,
    Session, Store, StoreError, StoreResult, Task, Timestamp, Turn,
};
use tokio::{
    task::JoinSet,
    time::{Instant, MissedTickBehavior, interval_at, sleep},
};
use tokio_util::sync::CancellationToken;

use crate::{EngineRegistry, MEMORY_SESSION_ID, MemoryWriter, WorkerConfig, WorkerError, memory};

/// Executes leased session turns. The store owns all scheduling and turn state.
#[derive(Clone)]
pub struct Worker {
    store: Arc<dyn Store>,
    blobs: Arc<dyn BlobStore>,
    engines: Arc<EngineRegistry>,
    config: WorkerConfig,
    memory: Option<Arc<dyn MemoryWriter>>,
}

impl Worker {
    pub fn new(
        store: Arc<dyn Store>,
        blobs: Arc<dyn BlobStore>,
        engines: EngineRegistry,
        config: WorkerConfig,
    ) -> Result<Self, WorkerError> {
        config.validate()?;
        Ok(Self {
            store,
            blobs,
            engines: Arc::new(engines),
            config,
            memory: None,
        })
    }

    pub async fn with_memory_writer(
        mut self,
        writer: Arc<dyn MemoryWriter>,
    ) -> Result<Self, WorkerError> {
        memory::initialize(self.store.as_ref(), now()).await?;
        self.memory = Some(writer);
        Ok(self)
    }

    /// Runs at most one due wakeup and reports whether a claim was acquired.
    pub async fn run_once(&self) -> Result<bool, WorkerError> {
        let Some(claim) = self.claim().await? else {
            return Ok(false);
        };
        self.run_claim(claim).await?;
        Ok(true)
    }

    /// Polls for work until shutdown. Interrupted turns become eligible when their leases expire.
    pub async fn run(&self, shutdown: CancellationToken) -> Result<(), WorkerError> {
        let mut turns = JoinSet::new();
        loop {
            while turns.len() < self.config.max_concurrency {
                let claim = tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => {
                        turns.shutdown().await;
                        return Ok(());
                    }
                    claim = self.claim() => claim,
                };
                match claim {
                    Ok(Some(claim)) => {
                        let worker = self.clone();
                        turns.spawn(async move { worker.run_claim(claim).await });
                    }
                    Ok(None) => break,
                    Err(error) => {
                        tracing::warn!(%error, "could not claim a wakeup");
                        break;
                    }
                }
            }

            tokio::select! {
                biased;
                _ = shutdown.cancelled() => {
                    turns.shutdown().await;
                    return Ok(());
                }
                joined = turns.join_next(), if !turns.is_empty() => {
                    match joined {
                        Some(Ok(Err(error))) => tracing::warn!(%error, "could not finish a wakeup"),
                        Some(Err(error)) => tracing::warn!(%error, "wakeup task stopped"),
                        _ => {}
                    }
                }
                _ = sleep(self.config.poll_interval), if turns.len() < self.config.max_concurrency => {}
            }
        }
    }

    async fn claim(&self) -> StoreResult<Option<Claim>> {
        self.store
            .claim(now(), milliseconds(self.config.lease_duration))
            .await
    }

    async fn run_claim(&self, claim: Claim) -> StoreResult<()> {
        tokio::select! {
            biased;
            result = self.finish_turn(&claim) => result,
            result = self.renew_until_lost(&claim) => result,
        }
    }

    async fn renew_until_lost(&self, claim: &Claim) -> StoreResult<()> {
        let renew_every = self.config.lease_duration / 3;
        let mut renewals = interval_at(Instant::now() + renew_every, renew_every);
        renewals.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            renewals.tick().await;
            if !self
                .store
                .renew(claim, now(), milliseconds(self.config.lease_duration))
                .await?
            {
                return Ok(());
            }
        }
    }

    async fn finish_turn(&self, claim: &Claim) -> StoreResult<()> {
        let outcome = match self.decide(claim).await {
            Ok(decision) => Completion::Decision { decision },
            Err(EngineError::Store(StoreError::LeaseLost)) => return Ok(()),
            Err(EngineError::Transient(error) | EngineError::Store(StoreError::Backend(error))) => {
                let delay = self.config.retry_delay(claim.wakeup.attempts);
                Completion::Retry {
                    due_at: now().saturating_add(milliseconds(delay)),
                    error,
                }
            }
            Err(error) => Completion::Failed {
                error: error.to_string(),
            },
        };
        let is_decision = matches!(outcome, Completion::Decision { .. });
        match self.store.complete(claim, now(), outcome).await {
            Ok(_) | Err(StoreError::LeaseLost) => Ok(()),
            Err(StoreError::Invalid(error) | StoreError::Conflict(error)) if is_decision => {
                self.store
                    .complete(claim, now(), Completion::Failed { error })
                    .await?;
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    async fn decide(&self, claim: &Claim) -> Result<Decision, EngineError> {
        let id = &claim.wakeup.session_id;
        if id == MEMORY_SESSION_ID {
            return memory::run(self.store.as_ref(), self.memory.as_deref(), &claim.wakeup).await;
        }
        let session = self.store.get_session(id).await?.ok_or_else(|| {
            EngineError::Permanent(format!("session {id} for wakeup no longer exists"))
        })?;
        let engine_name = match session.config.get("engine") {
            None | Some(serde_json::Value::Null) => "default",
            Some(value) => value.as_str().ok_or_else(|| {
                EngineError::Permanent("session config engine must be a string".into())
            })?,
        };
        let engine = self.engines.get(engine_name).ok_or_else(|| {
            EngineError::Permanent(format!("session engine {engine_name:?} is not registered"))
        })?;
        let mut events = Vec::new();
        let mut after = 0;
        while after < session.revision {
            let batch = self.store.list_events(id, after, 256).await?;
            let Some(last_sequence) = batch
                .last()
                .map(|event| event.sequence)
                .filter(|sequence| *sequence > after)
            else {
                return Err(
                    StoreError::Backend(format!("incomplete history for session {id}")).into(),
                );
            };
            after = last_sequence;
            events.extend(
                batch
                    .into_iter()
                    .take_while(|event| event.sequence <= session.revision),
            );
        }
        let io = TurnIo {
            store: self.store.as_ref(),
            blobs: self.blobs.as_ref(),
            claim,
        };
        let memory_turn = self
            .memory
            .as_deref()
            .filter(|_| session.parent_id.is_none())
            .map(|writer| (writer, memory::eligible_tasks(id, &events)));
        let context = Turn {
            session: session.clone(),
            wakeup: claim.wakeup.clone(),
            events,
        };
        let mut decision = engine.run(context, &io).await?;
        self.prepare_children(&session, &mut decision).await?;
        if let Some((writer, eligible)) = memory_turn {
            memory::stage(writer, &eligible, &claim.wakeup, &mut decision);
        }
        Ok(decision)
    }

    async fn prepare_children(
        &self,
        session: &Session,
        decision: &mut Decision,
    ) -> Result<(), EngineError> {
        let mut creates = 0;
        for action in &mut decision.actions {
            let target = match action {
                Action::Create { session } => &session.id,
                Action::Send { session_id, .. } | Action::Wake { session_id, .. } => session_id,
            };
            if target == MEMORY_SESSION_ID {
                return Err(EngineError::Permanent(
                    "A session action cannot target the memory queue".into(),
                ));
            }
            let Action::Create { session: child } = action else {
                continue;
            };
            if child
                .parent_id
                .as_ref()
                .is_some_and(|parent| parent != &session.id)
            {
                return Err(EngineError::Permanent(
                    "a child must belong to the current session".into(),
                ));
            }
            child.parent_id = Some(session.id.clone());
            child.config.clone_from(&session.config);
            creates += 1;
        }
        if creates == 0 {
            return Ok(());
        }

        let mut parent = session.parent_id.clone();
        let mut depth = 0;
        while let Some(id) = &parent {
            depth += 1;
            if depth >= self.config.max_session_depth {
                break;
            }
            let ancestor = self
                .store
                .get_session(id)
                .await?
                .ok_or_else(|| StoreError::Backend(format!("missing ancestor session {id}")))?;
            parent = ancestor.parent_id;
        }
        if depth >= self.config.max_session_depth {
            return Err(EngineError::Permanent(
                "maximum child session depth exceeded".into(),
            ));
        }
        let existing = self.store.list_children(&session.id).await?.len();
        if existing.saturating_add(creates) > self.config.max_children as usize {
            return Err(EngineError::Permanent(
                "maximum child session count exceeded".into(),
            ));
        }
        Ok(())
    }
}

struct TurnIo<'a> {
    store: &'a dyn Store,
    blobs: &'a dyn BlobStore,
    claim: &'a Claim,
}

#[async_trait]
impl EngineIo for TurnIo<'_> {
    async fn emit(&self, event: EventKind) -> StoreResult<Event> {
        self.store
            .append(self.claim, now(), event)
            .await?
            .ok_or(StoreError::LeaseLost)
    }

    async fn get_session(&self, id: &str) -> StoreResult<Option<Session>> {
        self.store.get_session(id).await
    }

    async fn list_events(&self, id: &str, after: i64, limit: u32) -> StoreResult<Vec<Event>> {
        self.store.list_events(id, after, limit).await
    }

    async fn list_children(&self, id: &str) -> StoreResult<Vec<Session>> {
        self.store.list_children(id).await
    }

    async fn get_task(&self, id: &str) -> StoreResult<Option<Task>> {
        self.store.get_task(id).await
    }

    fn blobs(&self) -> &dyn BlobStore {
        self.blobs
    }
}

fn now() -> Timestamp {
    milliseconds(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default(),
    )
}

fn milliseconds(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}
