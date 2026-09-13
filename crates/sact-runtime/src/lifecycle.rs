//! The service lifecycle every Sact service shares.
//!
//! ```text
//! starting ──configuration, resources, backend probe ok──▶ ready
//!    │                                                      │
//!    └──startup failed──▶ failed (exit nonzero)              │ SIGTERM / Ctrl-C
//!                                                           ▼
//!                                              draining ──▶ stopped
//! ```
//!
//! Readiness is deliberately not the same thing as liveness. A draining replica
//! is alive and must keep answering the requests it already accepted, but it is
//! not a candidate for new traffic, so Valled must see `/health/ready` fail
//! before the process goes away.

use std::fmt;

use serde::{Deserialize, Serialize};
use tokio::sync::watch;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleState {
    Starting,
    Ready,
    Draining,
    Stopped,
    Failed,
}

impl LifecycleState {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Stopped | Self::Failed)
    }

    fn may_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Starting, Self::Ready)
                | (Self::Starting, Self::Failed)
                | (Self::Starting, Self::Draining)
                | (Self::Starting, Self::Stopped)
                | (Self::Ready, Self::Draining)
                | (Self::Ready, Self::Failed)
                | (Self::Ready, Self::Stopped)
                | (Self::Draining, Self::Stopped)
                | (Self::Draining, Self::Failed)
        )
    }
}

impl fmt::Display for LifecycleState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::Starting => "starting",
            Self::Ready => "ready",
            Self::Draining => "draining",
            Self::Stopped => "stopped",
            Self::Failed => "failed",
        };
        formatter.write_str(name)
    }
}

#[derive(Debug, thiserror::Error)]
#[error("illegal lifecycle transition from {from} to {to}")]
pub struct IllegalTransition {
    pub from: LifecycleState,
    pub to: LifecycleState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleSnapshot {
    pub state: LifecycleState,
    /// False once a required backend has failed its probe often enough that the
    /// replica should be taken out of rotation.
    pub backends_healthy: bool,
}

impl LifecycleSnapshot {
    /// Ready means: started cleanly, not draining, and every required backend
    /// still reachable.
    pub fn is_ready(self) -> bool {
        self.state == LifecycleState::Ready && self.backends_healthy
    }

    /// Live means the process and its event loop are running. It deliberately
    /// does not consult any backend.
    pub fn is_live(self) -> bool {
        self.state != LifecycleState::Failed
    }
}

/// Shared, watchable lifecycle state.
///
/// Cloning is not needed: hold it behind the `Arc<ServiceRuntime>` that the
/// runtime hands out.
#[derive(Debug)]
pub struct Lifecycle {
    sender: watch::Sender<LifecycleSnapshot>,
}

impl Lifecycle {
    pub fn new() -> Self {
        let (sender, _) = watch::channel(LifecycleSnapshot {
            state: LifecycleState::Starting,
            backends_healthy: false,
        });
        Self { sender }
    }

    pub fn snapshot(&self) -> LifecycleSnapshot {
        *self.sender.borrow()
    }

    pub fn state(&self) -> LifecycleState {
        self.snapshot().state
    }

    pub fn is_ready(&self) -> bool {
        self.snapshot().is_ready()
    }

    pub fn is_live(&self) -> bool {
        self.snapshot().is_live()
    }

    /// True once the service has stopped accepting new work.
    pub fn is_draining(&self) -> bool {
        matches!(
            self.state(),
            LifecycleState::Draining | LifecycleState::Stopped | LifecycleState::Failed
        )
    }

    pub fn subscribe(&self) -> watch::Receiver<LifecycleSnapshot> {
        self.sender.subscribe()
    }

    fn transition(
        &self,
        next: LifecycleState,
        backends_healthy: Option<bool>,
    ) -> Result<(), IllegalTransition> {
        let mut result = Ok(());
        self.sender.send_if_modified(|snapshot| {
            if snapshot.state != next && !snapshot.state.may_transition_to(next) {
                result = Err(IllegalTransition {
                    from: snapshot.state,
                    to: next,
                });
                return false;
            }
            let health = backends_healthy.unwrap_or(snapshot.backends_healthy)
                && !matches!(next, LifecycleState::Failed | LifecycleState::Stopped);
            let changed = snapshot.state != next || snapshot.backends_healthy != health;
            snapshot.state = next;
            snapshot.backends_healthy = health;
            changed
        });
        result
    }

    /// Startup succeeded: configuration parsed, resources resolved, backends
    /// probed.
    pub fn mark_ready(&self) -> Result<(), IllegalTransition> {
        self.transition(LifecycleState::Ready, Some(true))
    }

    pub fn begin_drain(&self) -> Result<(), IllegalTransition> {
        self.transition(LifecycleState::Draining, None)
    }

    pub fn mark_stopped(&self) -> Result<(), IllegalTransition> {
        self.transition(LifecycleState::Stopped, None)
    }

    pub fn mark_failed(&self) -> Result<(), IllegalTransition> {
        self.transition(LifecycleState::Failed, None)
    }

    /// Reports the outcome of a periodic readiness probe. A service that has
    /// lost a required backend stays `ready` as a state but reports unready, so
    /// it recovers without a restart when the backend returns.
    pub fn set_backends_healthy(&self, healthy: bool) {
        self.sender.send_if_modified(|snapshot| {
            if snapshot.backends_healthy == healthy {
                return false;
            }
            snapshot.backends_healthy = healthy;
            true
        });
    }

    /// Resolves the moment the service stops accepting new work.
    pub async fn draining(&self) {
        let mut receiver = self.subscribe();
        loop {
            let state = receiver.borrow_and_update().state;
            if !matches!(state, LifecycleState::Starting | LifecycleState::Ready) {
                return;
            }
            if receiver.changed().await.is_err() {
                return;
            }
        }
    }
}

impl Default for Lifecycle {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_starting_service_is_live_but_not_ready() {
        let lifecycle = Lifecycle::new();
        assert!(lifecycle.is_live());
        assert!(!lifecycle.is_ready());
    }

    #[test]
    fn readiness_follows_the_documented_path() {
        let lifecycle = Lifecycle::new();
        lifecycle.mark_ready().unwrap();
        assert!(lifecycle.is_ready());

        lifecycle.begin_drain().unwrap();
        assert!(
            !lifecycle.is_ready(),
            "a draining replica must report unready"
        );
        assert!(lifecycle.is_live(), "a draining replica is still alive");

        lifecycle.mark_stopped().unwrap();
        assert!(!lifecycle.is_ready());
    }

    #[test]
    fn losing_a_backend_makes_the_replica_unready_without_a_restart() {
        let lifecycle = Lifecycle::new();
        lifecycle.mark_ready().unwrap();

        lifecycle.set_backends_healthy(false);
        assert!(!lifecycle.is_ready());
        assert_eq!(lifecycle.state(), LifecycleState::Ready);

        lifecycle.set_backends_healthy(true);
        assert!(lifecycle.is_ready());
    }

    #[test]
    fn a_failed_startup_cannot_be_walked_back_to_ready() {
        let lifecycle = Lifecycle::new();
        lifecycle.mark_failed().unwrap();
        assert!(!lifecycle.is_live());
        assert!(lifecycle.mark_ready().is_err());
    }

    #[test]
    fn a_drained_service_never_returns_to_service() {
        let lifecycle = Lifecycle::new();
        lifecycle.mark_ready().unwrap();
        lifecycle.begin_drain().unwrap();
        assert!(lifecycle.mark_ready().is_err());
    }

    #[tokio::test]
    async fn waiters_are_released_when_draining_begins() {
        let lifecycle = std::sync::Arc::new(Lifecycle::new());
        lifecycle.mark_ready().unwrap();

        let waiter = {
            let lifecycle = lifecycle.clone();
            tokio::spawn(async move { lifecycle.draining().await })
        };
        lifecycle.begin_drain().unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
            .await
            .expect("drain waiter should be released")
            .unwrap();
    }
}
