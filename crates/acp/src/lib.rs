//! `AgentSpaces` ACP client — launches and drives agent providers over stdio.
//!
//! This crate is the thin client layer over the [`agent-client-protocol`] SDK.
//! It owns four responsibilities and nothing more:
//!
//! - **Launch** a provider subprocess over stdio from a domain
//!   [`agentspaces_core::ProviderSpec`] ([`build_provider_agent`]), and implement
//!   the host [`agentspaces_core::ProviderTransport`] seam ([`AcpTransport`]).
//! - **Drive** a client connection ([`connect_client`]): forward the raw
//!   `session/update` stream to a sink and answer permission requests.
//! - **Sequence** the session lifecycle ([`initialize`], [`new_session`],
//!   [`load_session`], [`resume_session`], [`prompt`], [`cancel`]). `session/load`
//!   re-streams the prior transcript; `session/resume` does not.
//! - **Decide** permission outcomes from an autopilot decision
//!   ([`resolve_permission`], [`PermissionDecision`]).
//!
//! # Non-responsibilities
//! This crate performs no normalization: it surfaces the raw `session/update`
//! stream and the session lifecycle, leaving the translation of updates into
//! domain cards to a separate crate. It is executor-independent — the SDK uses no
//! `LocalSet` and every connection future is `Send`.
//!
//! # Errors
//! Every fallible boundary returns [`AcpError`], which maps onto the host
//! [`agentspaces_core::CoreError`] seam.
//!
//! [`agent-client-protocol`]: https://docs.rs/agent-client-protocol

mod client;
mod error;
mod permission;
mod session;
mod transport;

pub use client::{ClientConfig, PermissionPolicy, connect_client};
pub use error::AcpError;
pub use permission::{PermissionDecision, resolve_permission};
pub use session::{cancel, initialize, load_session, new_session, prompt, resume_session};
pub use transport::{AcpTransport, LaunchedSession, build_provider_agent};
