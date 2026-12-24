//! Tracked background work and coordinated server shutdown.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinSet;

/// Maximum time HTTP shutdown waits for tracked tasks before aborting them.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

/// Cancellation and join handles for every server-owned background task.
pub(crate) struct BackgroundTasks {
    shutting_down: AtomicBool,
    cancellation: watch::Sender<bool>,
    tasks: Mutex<JoinSet<()>>,
}

impl BackgroundTasks {
    /// Creates an empty registry with no shutdown requested.
    pub(crate) fn new() -> Arc<Self> {
        let (cancellation, _) = watch::channel(false);
        Arc::new(Self {
            shutting_down: AtomicBool::new(false),
            cancellation,
            tasks: Mutex::new(JoinSet::new()),
        })
    }

    /// Spawns a task unless shutdown has started. The task remains tracked
    /// after its request finishes or its client disconnects.
    pub(crate) fn spawn(
        &self,
        future: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> bool {
        if self.shutting_down.load(Ordering::Acquire) {
            return false;
        }
        let mut tasks = self.tasks.lock().unwrap_or_else(PoisonError::into_inner);
        if self.shutting_down.load(Ordering::Acquire) {
            return false;
        }
        tasks.spawn(future);
        true
    }

    /// Receives `true` when shutdown starts.
    pub(crate) fn subscribe(&self) -> watch::Receiver<bool> {
        self.cancellation.subscribe()
    }

    /// Signals cancellation and joins tasks, or aborts them after the bounded
    /// wait. A task panic or timeout is a shutdown failure.
    pub(crate) async fn shutdown(&self) -> Result<(), String> {
        self.shutting_down.store(true, Ordering::Release);
        self.cancellation.send_replace(true);
        let mut tasks = {
            let mut registry = self.tasks.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *registry)
        };
        let wait = tokio::time::timeout(SHUTDOWN_TIMEOUT, async {
            let mut failure = None;
            while let Some(result) = tasks.join_next().await {
                if let Err(error) = result
                    && !error.is_cancelled()
                    && failure.is_none()
                {
                    failure = Some(format!("background task failed: {error}"));
                }
            }
            failure
        })
        .await;
        match wait {
            Ok(failure) => failure.map_or(Ok(()), Err),
            Err(_) => {
                tasks.abort_all();
                Err(format!(
                    "background tasks did not stop within {} seconds",
                    SHUTDOWN_TIMEOUT.as_secs()
                ))
            }
        }
    }
}

/// Resolves when cancellation is requested; ignores a closed sender because
/// shutdown completion also means no further work should start.
pub(crate) async fn cancelled(receiver: &mut watch::Receiver<bool>) {
    if *receiver.borrow() {
        return;
    }
    while receiver.changed().await.is_ok() {
        if *receiver.borrow_and_update() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn shutdown_cancels_and_joins_tasks_and_refuses_new_work() {
        let tasks = BackgroundTasks::new();
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        let mut cancellation = tasks.subscribe();
        assert!(tasks.spawn(async move {
            cancelled(&mut cancellation).await;
            finished_tx.send(()).ok();
        }));
        assert!(tasks.shutdown().await.is_ok());
        assert!(finished_rx.await.is_ok());
        assert!(!tasks.spawn(async {}));
    }
}
