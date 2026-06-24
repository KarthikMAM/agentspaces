//! The permission-gate DIP seam for autopilot and operator-decision flows.
//!
//! When `autopilot=false`, the normalizer emits a gate card and awaits the
//! operator's decision via the [`PermissionGate`] trait. The server implements
//! this trait against its REST `/gate/{id}` endpoint; this module
//! provides [`AutopilotGate`] (production: reads the atomic flag) and
//! [`AlwaysAllowGate`] (deterministic test double).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use agentspaces_core::TaskId;
use async_trait::async_trait;

use crate::error::NormalizerError;

/// The outcome of a permission-gate decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GateDecision {
    /// The operator approved the operation.
    Allow,
    /// The operator cancelled the operation.
    Cancelled,
}

/// A seam for resolving permission requests under the autopilot model.
///
/// When `autopilot=true`, implementations answer immediately. When
/// `autopilot=false`, they emit a gate card and block until the operator
/// decides (or the operation is cancelled).
///
/// # Implementors
/// - [`AutopilotGate`] — production: checks `Arc<AtomicBool>` and auto-allows
///   when true; when false, returns `Cancelled` (pending server REST
///   integration which will block-and-await the operator's decision).
/// - [`AlwaysAllowGate`] — test double: always returns `Allow`.
/// - [`AlwaysCancelGate`] — test double: always returns `Cancelled`.
#[async_trait]
pub trait PermissionGate: Send + Sync {
    /// Decides a permission request, potentially awaiting an operator response.
    ///
    /// # Parameters
    /// - `task`: the task requesting permission.
    /// - `description`: a human-readable description of the requested operation.
    ///
    /// # Returns
    /// The operator's [`GateDecision`].
    ///
    /// # Errors
    /// Returns [`NormalizerError::Cancelled`] if the decision cannot be obtained
    /// (e.g., the cancellation token fires while awaiting).
    async fn decide(
        &self,
        task: TaskId,
        description: &str,
    ) -> Result<GateDecision, NormalizerError>;

    /// Synchronous decision path for the ACP permission handler.
    ///
    /// The ACP SDK's `PermissionPolicy` is a sync closure that shares a tokio
    /// task with the drive loop. Blocking that thread deadlocks. This method
    /// provides an immediate (non-blocking) decision for implementations whose
    /// `decide` resolves without suspension (all current implementations).
    ///
    /// When the server provides the REST-backed gate, it will use the
    /// channel-bridge approach through `decide` instead.
    ///
    /// # Parameters
    /// - `task`: the task requesting permission.
    /// - `description`: a human-readable description of the requested operation.
    ///
    /// # Returns
    /// The operator's [`GateDecision`].
    fn decide_sync(&self, task: TaskId, description: &str) -> GateDecision;
}

/// Production gate: auto-allows when autopilot is true, cancels when false.
///
/// The `autopilot=false` path currently returns `Cancelled` as the default-safe
/// fallback. The server will replace this with a blocking await on the
/// operator's REST response via a oneshot channel injected at construction.
pub struct AutopilotGate {
    /// The live autopilot flag, shared with the server's configuration surface.
    autopilot: Arc<AtomicBool>,
}

impl AutopilotGate {
    /// Creates a gate backed by the given autopilot flag.
    ///
    /// # Parameters
    /// - `autopilot`: the shared atomic flag the operator can flip mid-task.
    #[must_use]
    pub fn new(autopilot: Arc<AtomicBool>) -> Self {
        Self { autopilot }
    }
}

#[async_trait]
impl PermissionGate for AutopilotGate {
    async fn decide(
        &self,
        task: TaskId,
        description: &str,
    ) -> Result<GateDecision, NormalizerError> {
        Ok(self.decide_sync(task, description))
    }

    fn decide_sync(&self, _task: TaskId, _description: &str) -> GateDecision {
        if self.autopilot.load(Ordering::Relaxed) {
            return GateDecision::Allow;
        }

        // When autopilot=false: the server injects a oneshot receiver here to
        // block until the operator's REST decision arrives. Until then, the
        // safe default is Cancelled (fail-closed).
        GateDecision::Cancelled
    }
}

/// Test double that always approves permission requests.
pub struct AlwaysAllowGate;

#[async_trait]
impl PermissionGate for AlwaysAllowGate {
    async fn decide(
        &self,
        task: TaskId,
        description: &str,
    ) -> Result<GateDecision, NormalizerError> {
        Ok(self.decide_sync(task, description))
    }

    fn decide_sync(&self, _task: TaskId, _description: &str) -> GateDecision {
        GateDecision::Allow
    }
}

/// Test double that always cancels permission requests.
pub struct AlwaysCancelGate;

#[async_trait]
impl PermissionGate for AlwaysCancelGate {
    async fn decide(
        &self,
        task: TaskId,
        description: &str,
    ) -> Result<GateDecision, NormalizerError> {
        Ok(self.decide_sync(task, description))
    }

    fn decide_sync(&self, _task: TaskId, _description: &str) -> GateDecision {
        GateDecision::Cancelled
    }
}

#[cfg(test)]
mod tests {
    use super::{AlwaysAllowGate, AutopilotGate, GateDecision};
    use crate::gate::PermissionGate;
    use agentspaces_core::TaskId;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    #[tokio::test]
    async fn autopilot_gate_allows_when_flag_true() {
        let flag = Arc::new(AtomicBool::new(true));
        let gate = AutopilotGate::new(flag);

        let decision = gate.decide(TaskId(1), "write file").await.unwrap();

        assert_eq!(decision, GateDecision::Allow);
    }

    #[tokio::test]
    async fn autopilot_gate_cancels_when_flag_false() {
        let flag = Arc::new(AtomicBool::new(false));
        let gate = AutopilotGate::new(flag);

        let decision = gate.decide(TaskId(1), "write file").await.unwrap();

        assert_eq!(decision, GateDecision::Cancelled);
    }

    #[tokio::test]
    async fn always_allow_gate_approves() {
        let gate = AlwaysAllowGate;

        let decision = gate.decide(TaskId(1), "delete file").await.unwrap();

        assert_eq!(decision, GateDecision::Allow);
    }

    #[tokio::test]
    async fn always_cancel_gate_cancels() {
        use super::AlwaysCancelGate;

        let gate = AlwaysCancelGate;

        let decision = gate.decide(TaskId(1), "write file").await.unwrap();

        assert_eq!(decision, GateDecision::Cancelled);
    }

    #[tokio::test]
    async fn autopilot_gate_honors_mid_task_flip() {
        let flag = Arc::new(AtomicBool::new(true));
        let gate = AutopilotGate::new(Arc::clone(&flag));

        let first = gate.decide(TaskId(1), "op1").await.unwrap();
        flag.store(false, std::sync::atomic::Ordering::Relaxed);
        let second = gate.decide(TaskId(1), "op2").await.unwrap();

        assert_eq!(first, GateDecision::Allow);
        assert_eq!(second, GateDecision::Cancelled);
    }
}
