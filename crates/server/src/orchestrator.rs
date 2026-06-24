//! The orchestrator: implements `RoleRunner` by resolving a provider transport,
//! constructing a normalizer, and running it to completion.
//!
//! Routes sealed outcomes through a validated workflow. The orchestrator does not
//! hold per-workflow state — the caller drives stepping.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use agentspaces_core::{
    CancelToken, CoreError, Provider, ProviderSpec, RoleId, RoleRunner, RunOutcome, TaskId,
};
use async_trait::async_trait;
use normalizer::{BusHandle, Normalizer, PermissionGate, SessionMode, WriterHandle};
use tracing::info;

use crate::bus::EventBus;
use crate::workflow;

/// Default timeout for a single normalizer prompt turn.
const DEFAULT_TURN_TIMEOUT: Duration = Duration::from_mins(30);

/// The orchestrator routes role-runs through a validated workflow.
///
/// Implements [`RoleRunner`] so `crates/mcp` can call it via the seam. Spawns a
/// [`Normalizer`] per `(task, role)` invocation with the ACP transport resolved
/// from the role's provider spec.
pub struct Orchestrator {
    /// The shared event bus for Path-A broadcast.
    bus: Arc<EventBus>,
    /// The bounded writer channel handle for Path-B durable events.
    writer: WriterHandle,
    /// The live autopilot flag, shared with the configuration surface.
    autopilot: Arc<AtomicBool>,
    /// The permission gate seam injected into normalizers.
    gate: Arc<dyn PermissionGate>,
    /// The workspace root for resolving worktree paths.
    workspace_root: PathBuf,
}

impl Orchestrator {
    /// Creates an orchestrator wired to the given bus, writer, and gate.
    #[must_use]
    pub fn new(
        bus: Arc<EventBus>,
        writer: WriterHandle,
        autopilot: Arc<AtomicBool>,
        gate: Arc<dyn PermissionGate>,
        workspace_root: PathBuf,
    ) -> Self {
        Self {
            bus,
            writer,
            autopilot,
            gate,
            workspace_root,
        }
    }

    /// Resolves the provider spec for a given role.
    ///
    /// Uses the workspace root to derive the cwd and a default kiro-cli
    /// provider. A full deployment would read persisted role↔provider config.
    fn resolve_provider(&self, _role: &RoleId) -> ProviderSpec {
        let _ = &self.workspace_root;

        ProviderSpec {
            provider: Provider::KiroCli,
            command: "kiro-cli".to_owned(),
            args: vec!["--acp".to_owned()],
            env: Vec::new(),
        }
    }

    /// Resolves the working directory for a task's normalizer session.
    fn resolve_cwd(&self, task: TaskId) -> PathBuf {
        self.workspace_root.join(format!("task-{task}"))
    }
}

#[async_trait]
impl RoleRunner for Orchestrator {
    /// Runs a role by building an ACP transport, constructing a normalizer, and
    /// driving one prompt turn to completion.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::RoleRun`] on normalizer failure or
    /// [`CoreError::Cancelled`] if `ct` fires.
    async fn run_role(
        &self,
        task: TaskId,
        role: RoleId,
        brief: String,
        ct: CancelToken,
    ) -> Result<RunOutcome, CoreError> {
        let spec = self.resolve_provider(&role);
        let transport = acp::build_provider_agent(&spec);
        let cwd = self.resolve_cwd(task);
        let bus_handle: BusHandle = Box::new(BusSinkAdapter(Arc::clone(&self.bus)));

        let normalizer = Normalizer {
            task,
            role: role.clone(),
            gate: Arc::clone(&self.gate),
            autopilot: Arc::clone(&self.autopilot),
            bus: bus_handle,
            writer: self.writer.clone(),
            max_turn: DEFAULT_TURN_TIMEOUT,
        };

        info!(%task, %role, "orchestrator: spawning normalizer");

        let outcome = normalizer
            .run(transport, brief, cwd, SessionMode::New, ct)
            .await
            .map_err(|e| CoreError::RoleRun(e.to_string()))?;

        Ok(outcome)
    }
}

/// Adapts the shared `EventBus` into a boxed `BusSink` for the normalizer.
struct BusSinkAdapter(Arc<EventBus>);

impl normalizer::BusSink for BusSinkAdapter {
    fn emit(&self, card: normalizer::LiveCard) {
        self.0.emit(card);
    }
}

/// Validates a workflow definition before it can run.
///
/// # Errors
///
/// Returns [`CoreError::Workflow`] on structural defects (unreachable states,
/// dead-ends, unsanctioned cycles).
pub fn validate_workflow(workflow: &agentspaces_core::Workflow) -> Result<(), CoreError> {
    workflow::validate(workflow)
}

#[cfg(test)]
mod tests {
    use super::Orchestrator;
    use agentspaces_core::{CancelToken, RoleId, RoleRunner, TaskId};
    use normalizer::AlwaysAllowGate;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use tokio::sync::mpsc;

    use crate::bus::EventBus;

    #[tokio::test]
    async fn run_role_attempts_provider_launch() {
        let bus = Arc::new(EventBus::new());
        let (writer, _rx) = mpsc::channel(16);
        let autopilot = Arc::new(AtomicBool::new(true));
        let gate: Arc<dyn normalizer::PermissionGate> = Arc::new(AlwaysAllowGate);
        let orchestrator = Orchestrator::new(
            bus,
            writer,
            autopilot,
            gate,
            PathBuf::from("/tmp/test-workspace"),
        );

        let result = orchestrator
            .run_role(
                TaskId(1),
                RoleId::from("dev"),
                "hello".to_owned(),
                CancelToken::new(),
            )
            .await;

        // The normalizer will fail to connect (no real provider), but it
        // exercises the full wiring path — transport build, normalizer
        // construction, and run attempt.
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(!err_msg.contains("no transport configured"));
    }
}
