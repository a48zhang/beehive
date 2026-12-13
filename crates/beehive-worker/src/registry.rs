use std::{collections::HashMap, sync::Arc};

use beehive_core::Engine;

/// Resolves the engine name persisted on each session.
#[derive(Clone, Default)]
pub struct EngineRegistry {
    engines: HashMap<String, Arc<dyn Engine>>,
}

impl EngineRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, name: impl Into<String>, engine: impl Engine + 'static) {
        self.register_shared(name, Arc::new(engine));
    }

    pub fn register_shared(&mut self, name: impl Into<String>, engine: Arc<dyn Engine>) {
        self.engines.insert(name.into(), engine);
    }

    pub fn get(&self, name: &str) -> Option<Arc<dyn Engine>> {
        self.engines.get(name).cloned()
    }
}
