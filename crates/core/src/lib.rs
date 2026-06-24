//! `AgentSpaces` domain core — pure types and seam traits, no I/O.
//!
//! This crate is the dependency hub every I/O crate (`store`, `acp`,
//! `normalizer`, `server`, `mcp`) builds on. It owns the domain types and the
//! seam traits the I/O crates implement, so the domain is testable in isolation
//! and `crates/mcp` can call role-runs without depending on `crates/server`.
//!
//! # Purity
//! There is no `rusqlite`, no tokio runtime, no ACP, and no `axum` here. The only
//! non-`serde` dependencies are [`async_trait`](https://docs.rs/async-trait)
//! (object-safe async seam traits) and `tokio_util::sync` (the runtime-agnostic
//! [`CancelToken`], a synchronization primitive — not the tokio runtime). This is
//! the single sanctioned exception to the no-dependency rule.
//!
//! # Identifier newtype policy
//! Every domain identifier is a newtype, never a bare alias or raw primitive, so
//! one id can never be silently swapped for another at a call site: [`TaskId`],
//! [`RoleId`], [`Seq`], [`StreamId`], [`WorkflowId`], and [`StateId`] all wrap
//! their primitive. The newtypes serialize transparently (a newtype struct
//! encodes as its inner value), so the wire/msgpack format is unchanged. The one
//! deliberate exception is the outcome/route label ([`RunOutcome::outcome`] and
//! the [`WfEdge::on`] it is matched against): it stays a raw `String` because
//! `RunOutcome` is part of the stability-confined `RoleRunner` seam and the
//! routing invariant requires both ends to share one type. A heterogeneous facet
//! value ([`FacetCount::value`], which holds a workflow id, a state id, or a tag)
//! and open-vocabulary tags likewise stay raw `String`s.
//!
//! # Layout
//! Each module reads top-down, high-level entry types first and leaf identifiers
//! last; this list mirrors that source order. (The re-exports below are sorted
//! alphabetically — that is a flat public surface enforced by `rustfmt`, distinct
//! from each module's reading order.)
//! - [`task`]-level: [`Task`], then [`TaskId`].
//! - [`role`]-level: [`Role`], then [`RoleId`], [`ProviderSpec`], [`EnvVar`].
//! - [`provider`]-level: [`Provider`].
//! - [`workflow`]-level: [`Workflow`], [`WfState`], [`WfEdge`], then the
//!   [`WorkflowId`] / [`StateId`] newtypes.
//! - [`event`]-level: [`Card`] (the one normalized schema), [`Event`], then
//!   [`EventKind`], [`CardStatus`], [`ToolCard`], [`ToolKind`], and [`Seq`].
//! - [`session`]-level: [`SessionHandle`], then [`StreamId`].
//! - seams: [`RoleRunner`], [`ProviderTransport`], [`Session`] (returning a
//!   [`BoxedSession`]); the focused store seams [`EventStore`] / [`PrefStore`] /
//!   [`Archiver`] and their composite [`Store`]; the request/result DTOs they
//!   exchange; and [`CoreError`].
//!
//! # Package and library naming
//! The package is named `core` (so `cargo build -p core` targets it), but the
//! library target is named `agentspaces_core`. A library named `core` would
//! shadow the standard-library `core` crate in the extern prelude, and the derive
//! macros used here (`thiserror`, `async-trait`) emit `::core::` paths that must
//! resolve to the sysroot — that shadowing breaks both this crate's own doctest
//! compilation and any dependent. Dependents therefore import this crate as
//! `agentspaces_core` (e.g. `agentspaces_core = { path = "../core", package =
//! "core" }`). The module declarations below are private with public re-exports,
//! so the entire public API is reachable from the crate root.

mod error;
mod event;
mod provider;
mod role;
mod session;
mod task;
#[cfg(test)]
mod test_support;
mod traits;
mod workflow;

pub use error::CoreError;
pub use event::{Card, CardStatus, Event, EventKind, Seq, ToolCard, ToolKind};
pub use provider::Provider;
pub use role::{EnvVar, ProviderSpec, Role, RoleId};
pub use session::{SessionHandle, StreamId};
pub use task::{Task, TaskId};
pub use traits::{
    ArchiveReport, Archiver, BoxedSession, CancelToken, EventStore, FacetCount, FacetCounts,
    FeedFilter, PrefStore, ProviderTransport, RoleRunner, RunOutcome, SearchHit, SearchHits,
    SearchKind, SearchQuery, Session, Store, WriteCmd,
};
pub use workflow::{StateId, WfEdge, WfState, Workflow, WorkflowId};
