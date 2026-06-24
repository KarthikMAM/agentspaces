//! `AgentSpaces` server — the integration hub.
//!
//! This crate builds the tokio multi-thread runtime, the axum gateway on
//! `127.0.0.1`, the Path-A event bus, the thin orchestrator (implements
//! `core::RoleRunner`), the petgraph workflow engine, `/search`, the archivist
//! driver, notifications, and the REST-backed `PermissionGate`. It embeds the
//! React SPA via `rust-embed` for single-binary packaging.
//!
//! # Pool sizing
//! A single CPU-offload semaphore (NOT three independent pools) holds the
//! combined off-reactor concurrency budget at approximately the core count.
//! `tokio::runtime::Builder::new_multi_thread` drives the reactor;
//! `.max_blocking_threads(2*C)` hosts the read pool plus `spawn_blocking` tasks;
//! a semaphore with `K = max(1, C-1)` permits bounds concurrent CPU offload.

pub mod auth;
pub mod bus;
mod error;
pub mod gate;
pub mod gateway;
pub mod notify;
pub mod orchestrator;
pub mod prefs;
pub mod search;
pub mod sse;
pub mod static_assets;
pub mod task;
pub mod workflow;

pub use error::ServerError;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use agentspaces_core::EventStore;
use store::{SqliteStore, StoreConfig};
use tokio::sync::Semaphore;

use crate::auth::AuthToken;
use crate::bus::EventBus;
use crate::gate::RestGate;
use crate::orchestrator::Orchestrator;

/// The shared application state accessible from all axum handlers.
///
/// Holds the store, event bus, gate, auth token, the orchestrator (`RoleRunner`),
/// and the CPU-offload semaphore. Passed as `State<Arc<AppState>>` to every
/// handler.
pub struct AppState {
    /// The durable store (`EventStore` + `PrefStore` + `Archiver`).
    pub store: Arc<SqliteStore>,
    /// The Path-A event bus for live card broadcast.
    pub bus: Arc<EventBus>,
    /// The REST-backed permission gate.
    pub gate: Arc<RestGate>,
    /// The loopback auth token for request validation.
    pub token: AuthToken,
    /// The shared CPU-offload semaphore bounding off-reactor concurrency.
    pub offload_permits: Arc<Semaphore>,
    /// The orchestrator implementing `RoleRunner` for end-to-end role execution.
    pub orchestrator: Arc<Orchestrator>,
}

/// Returns the data directory from `AGENTSPACES_DATA_DIR`, defaulting to `.`.
///
/// The binary writes the token file and database into this directory.
#[must_use]
pub fn data_dir() -> PathBuf {
    std::env::var("AGENTSPACES_DATA_DIR").map_or_else(|_| PathBuf::from("."), PathBuf::from)
}

/// Returns the workspace root from `AGENTSPACES_WORKSPACE_DIR`, defaulting to `.`.
///
/// Used as the parent directory for git worktree creation.
#[must_use]
pub fn workspace_dir() -> PathBuf {
    std::env::var("AGENTSPACES_WORKSPACE_DIR").map_or_else(|_| PathBuf::from("."), PathBuf::from)
}

/// Writes the auth token to `<data_dir>/token` with 0600 permissions on Unix.
///
/// # Errors
///
/// Returns an error if the file write or permission set fails.
pub fn write_token_file(data_dir: &std::path::Path, token: &AuthToken) -> anyhow::Result<()> {
    let token_path = data_dir.join("token");

    std::fs::write(&token_path, token.to_hex().as_bytes())
        .map_err(|e| anyhow::anyhow!("failed to write token file: {e}"))?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o600))
            .map_err(|e| anyhow::anyhow!("failed to set token file permissions: {e}"))?;
    }

    Ok(())
}

/// Opens the `SQLite` store at `<data_dir>/agentspaces.db` with 0600 permissions.
///
/// # Errors
///
/// Returns an error if the store cannot be opened or permissions cannot be set.
pub fn open_store(
    data_dir: &std::path::Path,
    permits: Arc<Semaphore>,
) -> anyhow::Result<SqliteStore> {
    let db_path = data_dir.join("agentspaces.db");
    let mut config = StoreConfig::new(db_path.clone());
    config.offload_permits = Some(permits);

    let store =
        SqliteStore::open(config).map_err(|e| anyhow::anyhow!("failed to open store: {e}"))?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&db_path, std::fs::Permissions::from_mode(0o600))
            .map_err(|e| anyhow::anyhow!("failed to set database file permissions: {e}"))?;
    }

    Ok(store)
}

/// Constructs the fully-wired [`AppState`] with writer bridge task spawned.
///
/// Spawns a background task that drains `WriteCmd` from the channel into the
/// store's commit path. Returns the shared state ready for the router.
///
/// Must be called within a tokio runtime context (for `tokio::spawn`).
///
/// # Errors
///
/// Returns an error if token minting, file I/O, or store opening fails.
pub fn build_app_state(
    data_dir: &std::path::Path,
    workspace_root: PathBuf,
) -> anyhow::Result<Arc<AppState>> {
    let token = AuthToken::mint().map_err(|e| anyhow::anyhow!("{e}"))?;

    write_token_file(data_dir, &token)?;

    tracing::info!(token_path = %data_dir.join("token").display(), "loopback auth token written (0600)");

    let permits = Arc::new(Semaphore::new(offload_permit_count()));
    let store = open_store(data_dir, Arc::clone(&permits))?;
    let store = Arc::new(store);

    let bus = Arc::new(EventBus::new());
    let gate = Arc::new(RestGate::new());
    let autopilot = Arc::new(AtomicBool::new(true));

    let (writer_tx, mut writer_rx) = tokio::sync::mpsc::channel::<agentspaces_core::WriteCmd>(256);

    let store_for_bridge = Arc::clone(&store);
    tokio::spawn(async move {
        while let Some(cmd) = writer_rx.recv().await {
            if let Err(e) = store_for_bridge.commit(cmd).await {
                tracing::warn!(error = %e, "writer bridge: commit failed");
            }
        }
    });

    let orchestrator = Arc::new(Orchestrator::new(
        Arc::clone(&bus),
        writer_tx,
        Arc::clone(&autopilot),
        Arc::clone(&gate) as Arc<dyn normalizer::PermissionGate>,
        workspace_root,
    ));

    Ok(Arc::new(AppState {
        store,
        bus,
        gate,
        token,
        offload_permits: permits,
        orchestrator,
    }))
}

/// Returns the CPU-offload permit count: `max(1, cores - 1)`.
///
/// Leaves at least one core for the reactor + single writer.
///
/// # Panics
/// Does not panic; returns a sensible default when parallelism is unavailable.
#[must_use]
pub fn offload_permit_count() -> usize {
    let cores = std::thread::available_parallelism().map_or(2, std::num::NonZero::get);

    cores.saturating_sub(1).max(1)
}

/// Returns the max blocking threads: `2 * cores`.
///
/// Hosts the dedicated read pool plus `spawn_blocking` CPU offload tasks.
///
/// # Panics
/// Does not panic; returns a sensible default when parallelism is unavailable.
#[must_use]
pub fn max_blocking_threads() -> usize {
    let cores = std::thread::available_parallelism().map_or(2, std::num::NonZero::get);

    cores * 2
}

#[cfg(test)]
mod tests {
    use super::{max_blocking_threads, offload_permit_count};

    #[test]
    fn offload_permit_count_is_at_least_one() {
        assert!(offload_permit_count() >= 1);
    }

    #[test]
    fn max_blocking_threads_is_at_least_two() {
        assert!(max_blocking_threads() >= 2);
    }
}
