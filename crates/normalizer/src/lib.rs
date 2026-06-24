//! `AgentSpaces` normalizer — in-process ACP session driver and card normalizer.
//!
//! This crate owns the in-process connection-driving task per `(task, role)`. It
//! launches one ACP session end-to-end, normalizes every `session/update` into the
//! unified [`Card`](agentspaces_core::Card) schema, demultiplexes parallel
//! subagent streams by `toolCallId`/`sessionId` into distinct
//! [`StreamId`](agentspaces_core::StreamId) values, and emits:
//!
//! - **Path A** — every normalized card to the bus for immediate in-memory
//!   broadcast (sub-ms, no DB).
//! - **Path B** — the durable subset (carrying `stream_id` + per-stream send
//!   order, but NO global seq) to the store's single writer over a bounded mpsc.
//!
//! # Non-responsibilities
//! This crate does NOT assign the global monotonic `seq` — that is the store
//! writer's job on mpsc-dequeue. It does NOT perform body compression or content
//! addressing — that is the store's body codec path. It does NOT own the CPU
//! offload semaphore — that is created in `crates/server` and shared.
//!
//! # Backpressure
//! The ACP `updates` channel is unbounded at the dispatch boundary by design
//! (the ACP SDK's notification handler cannot block the dispatch loop). This
//! crate is where bounded backpressure is enforced: the writer channel is a
//! bounded `tokio::sync::mpsc`, so a full channel causes the normalizer to await
//! capacity rather than dropping events.

mod cards;
mod demux;
pub(crate) mod emit;
mod error;
mod gate;
mod lifecycle;
mod normalizer;
mod offload;

pub use cards::{is_durable, truncate_title};
pub use demux::Demuxer;
pub use error::NormalizerError;
pub use gate::{AlwaysAllowGate, AlwaysCancelGate, AutopilotGate, GateDecision, PermissionGate};
pub use lifecycle::reap_child;
pub use normalizer::{Normalizer, SessionMode};
pub use offload::{BusHandle, BusSink, LiveCard, WriterHandle};

/// Hidden re-exports for criterion benchmarks. Not part of the public API.
#[doc(hidden)]
pub mod __bench {
    pub use crate::emit::normalize_update_sync;
}
