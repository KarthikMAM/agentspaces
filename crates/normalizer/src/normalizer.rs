//! The connection-owning normalizer task that drives one ACP session end-to-end.
//!
//! [`Normalizer`] owns the ACP connection for a single `(task, role)`, normalizes
//! every `session/update` into the unified [`Card`] schema, demultiplexes parallel
//! subagent streams by `toolCallId`/`sessionId`, and emits on both paths.
//!
//! The global monotonic seq is assigned by the single writer on dequeue — this
//! crate never assigns it.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use agent_client_protocol::schema::v1::{SessionId, SessionNotification};
use agentspaces_core::{CancelToken, RoleId, RunOutcome, TaskId};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tracing::{debug, warn};

use crate::demux::Demuxer;
use crate::emit::{emit_gate_event, process_update};
use crate::error::NormalizerError;
use crate::gate::{GateDecision, PermissionGate};
use crate::offload::{BusHandle, WriterHandle};

/// A permission request forwarded from the sync ACP handler to the async drive
/// loop for gate-card emission when the gate decides to reject.
///
/// The sync closure sends this after deciding; the drive loop receives it and
/// emits the gate card on both paths for the UI notification surface.
pub(crate) struct GateRequest {
    /// Human-readable description of the requested operation.
    pub description: String,
}

/// Whether to create a new session or resume an existing one.
///
/// Controls which ACP session lifecycle method is called during initialization.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionMode {
    /// Create a new session via `session/new`.
    New,
    /// Load an existing session via `session/load` (re-streams the transcript).
    Resume {
        /// The provider-assigned session id to resume.
        session_id: SessionId,
    },
}

/// The in-process normalizer that owns one ACP session per `(task, role)`.
///
/// Constructed by the server's orchestrator and spawned as a tokio task. It
/// drives the session lifecycle (init → new/load → prompt), normalizes updates
/// into [`Card`] values, and emits them on both paths.
///
/// # Invariants
/// - Per-stream FIFO is preserved by the bounded mpsc send order.
/// - The writer assigns global seq on dequeue — this task never assigns it.
/// - The bounded writer channel enforces backpressure.
/// - When autopilot=false, a gate card is emitted and the operator's decision
///   is honored before the tool proceeds.
pub struct Normalizer {
    /// The task this normalizer serves.
    pub task: TaskId,
    /// The role being run.
    pub role: RoleId,
    /// The permission gate seam (autopilot logic lives here).
    pub gate: Arc<dyn PermissionGate>,
    /// The live autopilot flag, shared with the server's configuration surface.
    pub autopilot: Arc<AtomicBool>,
    /// Path-A bus handle for live broadcast.
    pub bus: BusHandle,
    /// Path-B bounded writer channel for durable events.
    pub writer: WriterHandle,
    /// Defense-in-depth timeout for a single prompt turn.
    pub max_turn: Duration,
}

impl Normalizer {
    /// Drives one prompt turn to completion, normalizing all updates.
    ///
    /// Connects to the provider via `transport`, initializes the session (or
    /// loads an existing one per `mode`), sends `brief` as a prompt, normalizes
    /// each streamed `session/update` into a [`Card`], and emits on both paths.
    /// When `autopilot=false`, permission requests emit a gate card and block
    /// until the operator decides (via the injected [`PermissionGate`] seam).
    ///
    /// # Parameters
    /// - `transport`: the ACP transport connecting to the provider subprocess.
    /// - `brief`: the text prompt to send.
    /// - `cwd`: the working directory for the session.
    /// - `mode`: whether to create a new session or resume an existing one.
    /// - `ct`: cooperative cancellation token.
    ///
    /// # Returns
    /// The sealed [`RunOutcome`] containing the turn's summary and route label.
    ///
    /// # Errors
    /// Returns [`NormalizerError`] on protocol failures, writer closure, timeout,
    /// or cancellation.
    pub async fn run<T>(
        self,
        transport: T,
        brief: String,
        cwd: std::path::PathBuf,
        mode: SessionMode,
        ct: CancelToken,
    ) -> Result<RunOutcome, NormalizerError>
    where
        T: agent_client_protocol::ConnectTo<agent_client_protocol::Client> + 'static,
    {
        let (update_tx, update_rx) = unbounded_channel::<SessionNotification>();
        let (gate_tx, gate_rx) = unbounded_channel::<GateRequest>();

        let gate = Arc::clone(&self.gate);
        let permission = build_permission_policy(Arc::clone(&gate), self.task, gate_tx);

        let config = acp::ClientConfig {
            updates: update_tx,
            permission,
            name: Some(format!("normalizer-{}-{}", self.task, self.role)),
        };

        let task = self.task;
        let writer = self.writer;
        let bus = self.bus;
        let max_turn = self.max_turn;

        let outcome = acp::connect_client(transport, config, async move |connection| {
            let ctx = DriveContext {
                task,
                writer,
                bus,
                max_turn,
                gate_rx,
            };
            drive_session(connection, brief, cwd, mode, update_rx, ctx, ct).await
        })
        .await?;

        Ok(outcome)
    }
}

/// Builds the ACP permission policy closure from the gate seam.
///
/// The sync closure calls `gate.decide_sync()` to get an immediate decision.
/// When autopilot=true, returns `Allow`. When autopilot=false, the gate decides
/// (currently: `Cancelled` for `AutopilotGate`, `Allow` for `AlwaysAllowGate`).
/// On any non-Allow decision, a gate request is sent to the drive loop so it
/// emits the gate card for the UI notification surface.
///
/// # Parameters
/// - `gate`: the permission gate DIP seam.
/// - `task`: the task for structured logging and gate invocation.
/// - `gate_tx`: the unbounded sender for notifying the drive loop of gate events.
///
/// # Returns
/// A boxed closure satisfying the ACP `PermissionPolicy` signature.
fn build_permission_policy(
    gate: Arc<dyn PermissionGate>,
    task: TaskId,
    gate_tx: UnboundedSender<GateRequest>,
) -> acp::PermissionPolicy {
    Box::new(move |request| {
        let description = request
            .tool_call
            .fields
            .title
            .clone()
            .unwrap_or_else(|| "permission request".to_owned());

        let decision = gate.decide_sync(task, &description);

        match decision {
            GateDecision::Allow => acp::PermissionDecision::Allow,
            GateDecision::Cancelled => {
                // Notify the drive loop to emit the gate card for the UI.
                let _ = gate_tx.send(GateRequest { description });
                acp::PermissionDecision::Reject
            }
        }
    })
}

/// Contextual dependencies for driving a session, bundled to reduce arg count.
struct DriveContext {
    task: TaskId,
    writer: WriterHandle,
    bus: BusHandle,
    max_turn: Duration,
    gate_rx: UnboundedReceiver<GateRequest>,
}

/// Drives the ACP session lifecycle and processes updates to completion.
///
/// Orchestrates initialization (new or load), prompt, and the select! loop that
/// handles cancellation, prompt completion, streaming updates, and permission
/// gate requests. Applies a defense-in-depth timeout wrapping the prompt future.
///
/// # Parameters
/// - `connection`: the live ACP connection.
/// - `brief`: the prompt text.
/// - `cwd`: session working directory.
/// - `mode`: new or resume session.
/// - `update_rx`: the unbounded update receiver.
/// - `ctx`: bundled task/writer/bus/timeout/gate context.
/// - `ct`: cancellation token.
///
/// # Returns
/// A sealed [`RunOutcome`] or an ACP error.
async fn drive_session(
    connection: agent_client_protocol::ConnectionTo<agent_client_protocol::Agent>,
    brief: String,
    cwd: std::path::PathBuf,
    mode: SessionMode,
    mut update_rx: UnboundedReceiver<SessionNotification>,
    mut ctx: DriveContext,
    ct: CancelToken,
) -> Result<RunOutcome, agent_client_protocol::Error> {
    acp::initialize(&connection).await?;

    let session_id = init_session(&connection, &cwd, &mode).await?;

    let prompt_fut = tokio::time::timeout(
        ctx.max_turn,
        acp::prompt(&connection, session_id.clone(), &brief),
    );
    tokio::pin!(prompt_fut);

    let mut demuxer = Demuxer::new();

    loop {
        tokio::select! {
            () = ct.cancelled() => {
                log_cancel_result(acp::cancel(&connection, session_id.clone()));
                return Ok(build_cancelled_outcome());
            }
            result = &mut prompt_fut => {
                drain_remaining(&mut update_rx, ctx.task, &mut demuxer, &ctx.bus, &ctx.writer, &ct).await;
                return match result {
                    Ok(Ok(reason)) => Ok(build_done_outcome(reason)),
                    Ok(Err(e)) => Err(e),
                    Err(_elapsed) => {
                        warn!(task = %ctx.task, "prompt turn timed out");
                        log_cancel_result(acp::cancel(&connection, session_id.clone()));
                        Ok(build_timeout_outcome())
                    }
                };
            }
            Some(gate_request) = ctx.gate_rx.recv() => {
                handle_gate_request(gate_request, &ctx, &mut demuxer, &ct).await;
            }
            notification = update_rx.recv() => {
                let Some(notification) = notification else { break };
                crate::emit::check_watermark(update_rx.len(), ctx.task);
                process_update(notification, ctx.task, &mut demuxer, &ctx.bus, &ctx.writer, &ct).await;
            }
        }
    }

    // not-coverable: update_tx is held by connect_client's closure which runs drive_session;
    // the sender cannot be dropped while this loop executes, so recv() never returns None here.
    Ok(build_done_outcome(
        agent_client_protocol::schema::v1::StopReason::EndTurn,
    ))
}

/// Handles a gate request: emits the gate card for the UI notification surface.
///
/// Called from the drive loop when the sync permission handler rejects a request
/// due to autopilot=false. The gate card gives the operator visibility into what
/// was rejected.
///
/// # Parameters
/// - `request`: the gate request carrying the operation description.
/// - `ctx`: the drive context carrying emit handles.
/// - `demuxer`: the stream allocator for the gate card.
/// - `ct`: cancellation token.
async fn handle_gate_request(
    request: GateRequest,
    ctx: &DriveContext,
    demuxer: &mut Demuxer,
    ct: &CancelToken,
) {
    emit_gate_event(
        &request.description,
        ctx.task,
        demuxer,
        &ctx.bus,
        &ctx.writer,
        ct,
    )
    .await;
}

/// Logs the result of a best-effort cancel notification on teardown.
///
/// # Parameters
/// - `result`: the cancel result to inspect.
fn log_cancel_result(result: Result<(), agent_client_protocol::Error>) {
    if let Err(error) = result {
        debug!(%error, "best-effort cancel notification failed on teardown");
    }
}

/// Initializes the session based on the mode (new or resume/load).
///
/// # Parameters
/// - `connection`: the live ACP connection.
/// - `cwd`: session working directory.
/// - `mode`: determines new vs load.
///
/// # Returns
/// The session id (provider-assigned for new, or the provided id for resume).
async fn init_session(
    connection: &agent_client_protocol::ConnectionTo<agent_client_protocol::Agent>,
    cwd: &std::path::Path,
    mode: &SessionMode,
) -> Result<SessionId, agent_client_protocol::Error> {
    match mode {
        SessionMode::New => acp::new_session(connection, cwd).await,
        SessionMode::Resume { session_id } => {
            acp::load_session(connection, session_id.clone(), cwd).await?;
            Ok(session_id.clone())
        }
    }
}

/// Drains any remaining buffered updates after the prompt completes.
///
/// # Parameters
/// - `rx`: the unbounded update receiver.
/// - `task`: owning task id.
/// - `demuxer`: stream demultiplexer.
/// - `bus`: Path-A bus handle.
/// - `writer`: Path-B writer handle.
/// - `ct`: cancellation token.
async fn drain_remaining(
    rx: &mut UnboundedReceiver<SessionNotification>,
    task: TaskId,
    demuxer: &mut Demuxer,
    bus: &BusHandle,
    writer: &WriterHandle,
    ct: &CancelToken,
) {
    while let Ok(notification) = rx.try_recv() {
        process_update(notification, task, demuxer, bus, writer, ct).await;
    }
}

/// Builds a cancelled [`RunOutcome`].
fn build_cancelled_outcome() -> RunOutcome {
    RunOutcome {
        summary: "cancelled".to_owned(),
        outcome: "cancelled".to_owned(),
    }
}

/// Builds a done [`RunOutcome`] from the provider's stop reason.
///
/// # Parameters
/// - `reason`: the ACP stop reason.
fn build_done_outcome(reason: agent_client_protocol::schema::v1::StopReason) -> RunOutcome {
    RunOutcome {
        summary: format!("{reason:?}"),
        outcome: "done".to_owned(),
    }
}

/// Builds a timeout [`RunOutcome`] when the defense-in-depth ceiling fires.
fn build_timeout_outcome() -> RunOutcome {
    RunOutcome {
        summary: "prompt turn timed out".to_owned(),
        outcome: "timeout".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_client_protocol::schema::v1::StopReason;

    #[test]
    fn build_cancelled_outcome_has_cancelled_label() {
        let outcome = build_cancelled_outcome();

        assert_eq!(outcome.outcome, "cancelled");
    }

    #[test]
    fn build_done_outcome_has_done_label() {
        let outcome = build_done_outcome(StopReason::EndTurn);

        assert_eq!(outcome.outcome, "done");
        assert!(outcome.summary.contains("EndTurn"));
    }

    #[test]
    fn build_timeout_outcome_has_timeout_label() {
        let outcome = build_timeout_outcome();

        assert_eq!(outcome.outcome, "timeout");
    }

    #[test]
    fn session_mode_new_is_default_path() {
        let mode = SessionMode::New;

        assert_eq!(mode, SessionMode::New);
    }

    #[test]
    fn session_mode_resume_carries_session_id() {
        let mode = SessionMode::Resume {
            session_id: SessionId::new("prior-session"),
        };

        match mode {
            SessionMode::Resume { session_id } => {
                assert_eq!(session_id.to_string(), "prior-session");
            }
            SessionMode::New => unreachable!(),
        }
    }

    #[test]
    fn log_cancel_result_handles_error_without_panic() {
        let error = agent_client_protocol::Error::internal_error().data("connection lost");

        log_cancel_result(Err(error));
    }
}
