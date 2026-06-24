//! The MCP server handler exposing `run_role` as a bounded-timeout tool.

use std::sync::Arc;
use std::time::Duration;

use agentspaces_core::{CancelToken, CoreError, RoleRunner, RunOutcome, TaskId};
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, Content, ServerCapabilities, ServerInfo};
use rmcp::{ErrorData, ServerHandler, tool, tool_handler, tool_router};

use crate::args::RunRoleArgs;
use crate::error::{error_result, timeout_result};

/// The human-readable server description advertised to MCP clients.
const SERVER_INSTRUCTIONS: &str = "AgentSpaces MCP server. Exposes run_role(role, brief): \
     runs one role to completion and returns its sealed result, bounded by a per-call timeout.";

/// An MCP server exposing a single tool, `run_role`, backed by a [`RoleRunner`].
///
/// Holds the injected runner, the task every call runs against, and the per-call
/// time budget. Each `run_role` call is bounded by that budget: an MCP
/// streamable-HTTP transport disconnect does not cancel an in-flight tool, so
/// without the explicit bound a disconnected role-run would run unbounded. On
/// budget expiry the call cancels its run via the shared [`CancelToken`] and
/// returns a sealed error result.
///
/// # Invariants
/// `budget` is the maximum wall-clock duration one `run_role` call may take; a
/// run exceeding it is cancelled and reported as a tool error, never a hang.
///
/// # Thread contract
/// `Clone` is cheap — the runner is shared behind an [`Arc`] — so the rmcp
/// transport can clone one handler per session, all sharing the same runner and
/// budget.
#[derive(Clone)]
pub struct AgentSpacesMcp {
    /// The role runner that executes a role to completion.
    runner: Arc<dyn RoleRunner>,
    /// The task every `run_role` invocation runs against.
    task: TaskId,
    /// The per-call wall-clock budget bounding every `run_role` invocation.
    budget: Duration,
    /// The macro-generated tool dispatch table consumed by `#[tool_handler]`.
    tool_router: ToolRouter<Self>,
}

#[tool_router]
impl AgentSpacesMcp {
    /// Creates a server bound to a runner, a task, and a per-call time budget.
    ///
    /// # Parameters
    /// - `runner`: the role runner each `run_role` call delegates to.
    /// - `task`: the task every `run_role` invocation runs against.
    /// - `budget`: the wall-clock ceiling for one call; a run exceeding it is
    ///   cancelled and returned as a tool error.
    ///
    /// # Returns
    /// A server ready to be served over any `rmcp` transport.
    #[must_use]
    pub fn new(runner: Arc<dyn RoleRunner>, task: TaskId, budget: Duration) -> Self {
        Self {
            runner,
            task,
            budget,
            tool_router: Self::tool_router(),
        }
    }

    /// Runs a role to completion and returns its sealed result.
    ///
    /// # Parameters
    /// - `args`: the role id and brief, deserialized from the tool-call payload.
    ///
    /// # Returns
    /// `Ok` wrapping a success [`CallToolResult`] carrying the run summary, or an
    /// error [`CallToolResult`] carrying the failure cause or a timeout message.
    ///
    /// # Errors
    /// Never returns `Err`: every failure — a run error or a budget timeout — is
    /// encoded as an error [`CallToolResult`] so the client always reads a
    /// message rather than a transport fault.
    #[tool(description = "Run a role to completion and return its sealed result")]
    pub async fn run_role(
        &self,
        Parameters(args): Parameters<RunRoleArgs>,
    ) -> Result<CallToolResult, ErrorData> {
        Ok(self.run_role_bounded(args).await)
    }

    /// Runs a role within the configured budget and seals the outcome into a
    /// tool result.
    ///
    /// If the run does not finish within the budget the shared [`CancelToken`]
    /// is cancelled — stopping in-flight work that a transport disconnect would
    /// otherwise leave running — and a timeout error result is returned. This is
    /// the entry point an in-process caller uses to run a role with the same
    /// bound the MCP tool applies.
    ///
    /// # Parameters
    /// - `args`: the role id and brief for this run.
    ///
    /// # Returns
    /// A success result carrying the run summary, or an error result carrying
    /// the failure cause or the timeout message.
    ///
    /// # Side effects
    /// Cancels a fresh per-call [`CancelToken`] when the budget elapses.
    pub async fn run_role_bounded(&self, args: RunRoleArgs) -> CallToolResult {
        let ct = CancelToken::new();
        let run = self
            .runner
            .run_role(self.task, args.role.into(), args.brief, ct.clone());

        let Ok(result) = tokio::time::timeout(self.budget, run).await else {
            ct.cancel();
            return timeout_result();
        };

        Self::seal(result)
    }

    /// Seals a completed run into a tool result.
    ///
    /// # Parameters
    /// - `result`: the runner's outcome — `Ok` carries the summary, `Err` the
    ///   failure cause.
    ///
    /// # Returns
    /// A success [`CallToolResult`] carrying the summary, or an error
    /// [`CallToolResult`] carrying the failure message.
    fn seal(result: Result<RunOutcome, CoreError>) -> CallToolResult {
        match result {
            Ok(outcome) => CallToolResult::success(vec![Content::text(outcome.summary)]),
            Err(error) => error_result(&error),
        }
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for AgentSpacesMcp {
    /// Advertises this server's tool capability and description to a client.
    ///
    /// # Returns
    /// [`ServerInfo`] declaring the tool capability and a human-readable
    /// description of the `run_role` tool.
    fn get_info(&self) -> ServerInfo {
        ServerInfo::new(ServerCapabilities::builder().enable_tools().build())
            .with_instructions(SERVER_INSTRUCTIONS)
    }
}

#[cfg(test)]
mod tests {
    use super::AgentSpacesMcp;
    use crate::args::RunRoleArgs;
    use agentspaces_core::{CancelToken, CoreError, RoleId, RoleRunner, RunOutcome, TaskId};
    use async_trait::async_trait;
    use rmcp::ServerHandler;
    use rmcp::handler::server::wrapper::Parameters;
    use rmcp::model::CallToolResult;
    use std::sync::Arc;
    use std::time::Duration;

    /// A runner that completes immediately with a successful outcome.
    struct OkRunner;

    #[async_trait]
    impl RoleRunner for OkRunner {
        async fn run_role(
            &self,
            _task: TaskId,
            _role: RoleId,
            _brief: String,
            _ct: CancelToken,
        ) -> Result<RunOutcome, CoreError> {
            Ok(RunOutcome {
                summary: "done".to_owned(),
                outcome: "done".to_owned(),
            })
        }
    }

    /// Builds a server over [`OkRunner`] with a budget no test run will exceed.
    fn server() -> AgentSpacesMcp {
        AgentSpacesMcp::new(Arc::new(OkRunner), TaskId(1), Duration::from_secs(30))
    }

    /// Builds a minimal valid argument set for a `run_role` call.
    fn args() -> RunRoleArgs {
        RunRoleArgs {
            role: "dev".to_owned(),
            brief: "x".to_owned(),
        }
    }

    /// The text of a tool result's first content block, when it carries one.
    fn first_text(result: &CallToolResult) -> Option<&str> {
        result
            .content
            .first()
            .and_then(|block| block.as_text())
            .map(|content| content.text.as_str())
    }

    #[tokio::test]
    async fn run_role_tool_wraps_a_successful_run_in_an_ok_result() {
        let server = server();

        let result = server
            .run_role(Parameters(args()))
            .await
            .expect("run_role wraps every run in Ok, never a transport Err");

        assert_eq!(result.is_error, Some(false));
        assert_eq!(first_text(&result), Some("done"));
    }

    #[test]
    fn get_info_advertises_the_run_role_tool() {
        let server = server();

        let info = server.get_info();

        assert!(
            info.instructions
                .expect("get_info advertises run_role instructions")
                .contains("run_role")
        );
    }
}
