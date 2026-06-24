//! Integration tests for the bounded-timeout contract of the `run_role` tool.
//!
//! An MCP streamable-HTTP transport disconnect does not cancel an in-flight
//! tool, so `run_role` is bounded by its own timeout. These tests assert that a
//! run exceeding the budget is cancelled and returns an error result — never a
//! hang — that a fast run returns a success result, and that a run failure maps
//! to an error result rather than a transport error.

use std::sync::Arc;
use std::time::Duration;

use agentspaces_core::{CancelToken, CoreError, RoleId, RoleRunner, RunOutcome, TaskId};
use async_trait::async_trait;
use mcp::{AgentSpacesMcp, RunRoleArgs};
use tokio::sync::Notify;

/// A runner that never completes on its own.
///
/// On entry it spawns a watcher on a clone of the cancellation token so a test
/// can observe that the budget timeout cancels in-flight work, then awaits a
/// future that never resolves — so the only way the run ends is the bounding
/// timeout dropping it.
struct HangingRunner {
    cancelled: Arc<Notify>,
}

#[async_trait]
impl RoleRunner for HangingRunner {
    async fn run_role(
        &self,
        _task: TaskId,
        _role: RoleId,
        _brief: String,
        ct: CancelToken,
    ) -> Result<RunOutcome, CoreError> {
        let watcher = ct.clone();
        let signal = self.cancelled.clone();
        tokio::spawn(async move {
            watcher.cancelled().await;
            signal.notify_one();
        });

        std::future::pending().await
    }
}

/// A runner that completes immediately with a successful outcome.
struct FastRunner;

#[async_trait]
impl RoleRunner for FastRunner {
    async fn run_role(
        &self,
        _task: TaskId,
        _role: RoleId,
        _brief: String,
        _ct: CancelToken,
    ) -> Result<RunOutcome, CoreError> {
        Ok(RunOutcome {
            summary: "completed".to_owned(),
            outcome: "done".to_owned(),
        })
    }
}

/// A runner that fails immediately with a domain error.
struct FailingRunner;

#[async_trait]
impl RoleRunner for FailingRunner {
    async fn run_role(
        &self,
        _task: TaskId,
        _role: RoleId,
        _brief: String,
        _ct: CancelToken,
    ) -> Result<RunOutcome, CoreError> {
        Err(CoreError::RoleRun("provider crashed".to_owned()))
    }
}

/// Builds a minimal valid argument set for a `run_role` call.
fn args() -> RunRoleArgs {
    RunRoleArgs {
        role: "dev".to_owned(),
        brief: "do the thing".to_owned(),
    }
}

#[tokio::test]
async fn run_role_exceeding_the_budget_returns_an_error_result_not_a_hang() {
    let signal = Arc::new(Notify::new());
    let runner = Arc::new(HangingRunner { cancelled: signal });
    let server = AgentSpacesMcp::new(runner, TaskId(7), Duration::from_millis(20));

    let result = server.run_role_bounded(args()).await;

    let message = result.content.first().and_then(|block| block.as_text());
    assert_eq!(result.is_error, Some(true));
    assert!(
        message.is_some_and(|content| content.text.contains("budget")),
        "a timed-out run must return the timeout result, not a generic error"
    );
}

#[tokio::test]
async fn run_role_exceeding_the_budget_cancels_in_flight_work() {
    let signal = Arc::new(Notify::new());
    let runner = Arc::new(HangingRunner {
        cancelled: signal.clone(),
    });
    let server = AgentSpacesMcp::new(runner, TaskId(7), Duration::from_millis(20));

    let _ = server.run_role_bounded(args()).await;

    tokio::time::timeout(Duration::from_secs(1), signal.notified())
        .await
        .expect("the budget timeout must cancel the in-flight run via its token");
}

#[tokio::test]
async fn run_role_completing_within_the_budget_returns_a_success_result() {
    let server = AgentSpacesMcp::new(Arc::new(FastRunner), TaskId(1), Duration::from_secs(30));

    let result = server.run_role_bounded(args()).await;

    let summary = result.content.first().and_then(|block| block.as_text());
    assert_eq!(result.is_error, Some(false));
    assert!(
        summary.is_some_and(|content| content.text == "completed"),
        "a successful run must seal its summary into the result content"
    );
}

#[tokio::test]
async fn run_role_failing_returns_an_error_result_not_a_transport_error() {
    let server = AgentSpacesMcp::new(Arc::new(FailingRunner), TaskId(1), Duration::from_secs(30));

    let result = server.run_role_bounded(args()).await;

    let message = result.content.first().and_then(|block| block.as_text());
    assert_eq!(result.is_error, Some(true));
    assert!(
        message.is_some_and(|content| content.text.contains("provider crashed")),
        "the domain error message must surface in the sealed error result"
    );
}
