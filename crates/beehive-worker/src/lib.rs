mod config;
mod memory;
mod registry;
mod worker;

pub use config::WorkerConfig;
pub use memory::{MEMORY_SESSION_ID, MemoryWriter};
pub use registry::EngineRegistry;
pub use worker::Worker;

#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    #[error("invalid worker configuration: {0}")]
    Configuration(&'static str),
    #[error(transparent)]
    Store(#[from] beehive_core::StoreError),
}
