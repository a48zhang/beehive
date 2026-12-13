use std::time::Duration;

use crate::WorkerError;

#[derive(Clone, Debug)]
pub struct WorkerConfig {
    pub max_concurrency: usize,
    pub poll_interval: Duration,
    pub lease_duration: Duration,
    pub retry_base: Duration,
    pub retry_max: Duration,
    pub max_session_depth: u32,
    pub max_children: u32,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            max_concurrency: 4,
            poll_interval: Duration::from_millis(250),
            lease_duration: Duration::from_secs(30),
            retry_base: Duration::from_secs(1),
            retry_max: Duration::from_secs(60),
            max_session_depth: 4,
            max_children: 16,
        }
    }
}

impl WorkerConfig {
    pub(crate) fn validate(&self) -> Result<(), WorkerError> {
        if self.max_concurrency == 0 {
            return Err(WorkerError::Configuration(
                "max_concurrency must be at least one",
            ));
        }
        if self.poll_interval < Duration::from_millis(1)
            || self.lease_duration < Duration::from_millis(3)
        {
            return Err(WorkerError::Configuration(
                "poll_interval and lease_duration must be at least 1 ms and 3 ms",
            ));
        }
        if self.retry_base < Duration::from_millis(1) || self.retry_max < self.retry_base {
            return Err(WorkerError::Configuration(
                "retry_base must be at least 1 ms and retry_max must be at least retry_base",
            ));
        }
        Ok(())
    }

    pub(crate) fn retry_delay(&self, attempt: u32) -> Duration {
        self.retry_base
            .saturating_mul(1_u32 << attempt.saturating_sub(1).min(31))
            .min(self.retry_max)
    }
}
