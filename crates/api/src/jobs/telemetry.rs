//! Job telemetry helpers for Sentry Hub propagation

use std::future::Future;
use std::sync::Arc;

/// Guard that ensures Sentry Hub is propagated to spawned tasks
pub struct JobTelemetryGuard {
    #[allow(dead_code)]
    hub: Arc<sentry::Hub>,
}

impl JobTelemetryGuard {
    /// Capture the current Sentry Hub
    pub fn new() -> Self {
        Self {
            hub: sentry::Hub::current(),
        }
    }

    /// Run a future within the captured Hub context
    #[allow(dead_code)]
    pub async fn run<F, T>(&self, future: F) -> T
    where
        F: Future<Output = T>,
    {
        let hub = self.hub.clone();
        sentry::Hub::run(hub, || future).await
    }
}

impl Default for JobTelemetryGuard {
    fn default() -> Self {
        Self::new()
    }
}

/// Spawn a task with Sentry Hub propagation
pub fn spawn_with_hub<F>(future: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let hub = sentry::Hub::current();
    tokio::spawn(async move { sentry::Hub::run(hub, || future).await })
}
