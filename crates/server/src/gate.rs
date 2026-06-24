//! The REST-backed `PermissionGate` implementation wiring the normalizer's
//! deferred operator gate-decision loop.
//!
//! The `/gate/{id}` route resolves an operator allow/deny decision via a oneshot
//! the gate awaits. When autopilot=false, the gate emits a gate card and parks
//! on a oneshot receiver until the operator POSTs their decision.

use std::collections::HashMap;
use std::sync::Arc;

use agentspaces_core::TaskId;
use async_trait::async_trait;
use normalizer::{GateDecision, PermissionGate};
use tokio::sync::{Mutex, oneshot};

use crate::error::ServerError;

/// A pending gate decision awaiting the operator's REST response.
struct PendingGate {
    /// The sender the REST handler resolves with the operator's decision.
    sender: oneshot::Sender<GateDecision>,
}

/// The REST-backed permission gate. Maintains a registry of pending gates and
/// resolves them when the operator POSTs to `/gate/{id}`.
pub struct RestGate {
    /// Pending gates keyed by a monotonic gate id.
    pending: Mutex<HashMap<u64, PendingGate>>,
    /// The next gate id to assign.
    next_id: Mutex<u64>,
}

impl RestGate {
    /// Creates a new REST gate with no pending decisions.
    #[must_use]
    pub fn new() -> Self {
        Self {
            pending: Mutex::new(HashMap::new()),
            next_id: Mutex::new(0),
        }
    }

    /// Resolves a pending gate decision from the REST handler.
    ///
    /// Removes the gate identified by `gate_id` from the pending map and sends
    /// the operator's decision to the waiting normalizer. Returns 410 Gone if
    /// the normalizer already timed out and dropped its receiver.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::NotFound`] if the gate id is not pending.
    /// Returns [`ServerError::Gone`] if the normalizer timed out before the
    /// operator resolved the gate.
    pub async fn resolve(&self, gate_id: u64, decision: GateDecision) -> Result<(), ServerError> {
        let mut pending = self.pending.lock().await;

        let gate = pending
            .remove(&gate_id)
            .ok_or_else(|| ServerError::NotFound(format!("gate {gate_id}")))?;

        if gate.sender.send(decision).is_err() {
            tracing::warn!(gate_id, "gate: receiver dropped, normalizer timed out");
            return Err(ServerError::Gone(format!(
                "gate {gate_id} expired: normalizer timed out",
            )));
        }

        Ok(())
    }
}

impl Default for RestGate {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl PermissionGate for RestGate {
    /// Parks until the operator resolves the gate via REST or falls back to
    /// cancelled when the sender is dropped.
    async fn decide(
        &self,
        _task: TaskId,
        _description: &str,
    ) -> Result<GateDecision, normalizer::NormalizerError> {
        let (tx, rx) = oneshot::channel();

        let id = {
            let mut next = self.next_id.lock().await;
            let id = *next;
            *next += 1;
            id
        };

        {
            let mut pending = self.pending.lock().await;
            pending.insert(id, PendingGate { sender: tx });
        }

        let decision = rx.await.unwrap_or(GateDecision::Cancelled);

        Ok(decision)
    }

    /// Sync path: immediately cancels (fail-closed). The async `decide` path is
    /// used for the full REST flow.
    fn decide_sync(&self, _task: TaskId, _description: &str) -> GateDecision {
        GateDecision::Cancelled
    }
}

/// Shared reference to the REST gate used by both the gateway and orchestrator.
pub type SharedGate = Arc<RestGate>;

#[cfg(test)]
mod tests {
    use super::RestGate;
    use agentspaces_core::TaskId;
    use normalizer::{GateDecision, PermissionGate};
    use std::sync::Arc;

    #[tokio::test]
    async fn resolve_allows_a_pending_gate() {
        let gate = Arc::new(RestGate::new());

        let decide_handle = tokio::spawn({
            let gate = Arc::clone(&gate);
            async move { gate.decide(TaskId(1), "write file").await }
        });

        // Give the decide task time to register the pending gate.
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        gate.resolve(0, GateDecision::Allow).await.unwrap();

        let decision = decide_handle.await.unwrap().unwrap();
        assert_eq!(decision, GateDecision::Allow);
    }

    #[tokio::test]
    async fn resolve_unknown_id_returns_not_found() {
        let gate = RestGate::new();

        let result = gate.resolve(99, GateDecision::Allow).await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn resolve_after_receiver_dropped_returns_gone() {
        let gate = Arc::new(RestGate::new());

        let decide_handle = tokio::spawn({
            let gate = Arc::clone(&gate);
            async move { gate.decide(TaskId(1), "op").await }
        });

        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        // Drop the receiver by aborting the decide task.
        decide_handle.abort();
        tokio::task::yield_now().await;

        let result = gate.resolve(0, GateDecision::Allow).await;

        assert!(result.is_err());
    }

    #[test]
    fn decide_sync_returns_cancelled() {
        let gate = RestGate::new();

        let decision = gate.decide_sync(TaskId(1), "op");

        assert_eq!(decision, GateDecision::Cancelled);
    }
}
