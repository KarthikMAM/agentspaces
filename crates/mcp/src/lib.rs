//! `AgentSpaces` MCP server — the agents-as-tools surface.
//!
//! This crate exposes one Model Context Protocol tool, `run_role`, built on the
//! `rmcp` SDK's `#[tool_router]` / `#[tool]` / `#[tool_handler]` macro idiom. The
//! tool calls the `agentspaces_core::RoleRunner` seam — implemented by
//! `crates/server` and injected at construction — and returns one sealed
//! `rmcp::model::CallToolResult`.
//!
//! # Bounded execution
//! Every `run_role` call is bounded by its own timeout. An MCP streamable-HTTP
//! transport disconnect does not cancel an in-flight tool, so without the
//! explicit bound a disconnected role-run would run unbounded. On budget expiry
//! the call cancels its run via the shared `agentspaces_core::CancelToken` and
//! returns a sealed error result rather than hanging.
//!
//! # Crate-graph position
//! `mcp` depends only on `agentspaces_core`, never on `crates/server`. Placing
//! the `RoleRunner` seam in `core` lets this crate compile against the trait
//! while `server` provides the implementation, keeping the build's crate
//! dependency graph acyclic.
//!
//! # Layout
//! - [`AgentSpacesMcp`] — the server handler exposing the `run_role` tool.
//! - [`RunRoleArgs`] — the tool's deserialized, JSON-Schema-described arguments.

mod args;
mod error;
mod server;

pub use args::RunRoleArgs;
pub use server::AgentSpacesMcp;
