//! Server binary entry point: runtime, bind, and graceful shutdown.
//!
//! All testable logic lives in `lib.rs`. This binary is a thin shim that builds
//! the tokio runtime, binds the listener, and serves — operations requiring a
//! live OS socket and signal handler that cannot be exercised in unit tests.

use std::net::SocketAddr;

use anyhow::Context;
use tokio::net::TcpListener;
use tracing::info;
use tracing_subscriber::EnvFilter;

use server::gateway::build_router;
use server::{build_app_state, data_dir, max_blocking_threads, workspace_dir};

/// The loopback bind address — 127.0.0.1 only, reachable via `ssh -L`.
const BIND_ADDR: &str = "127.0.0.1:3000"; // not-coverable: constant used only in socket bind

fn main() -> anyhow::Result<()> {
    // not-coverable: binary entry point requires OS process
    tracing_subscriber::fmt() // not-coverable: subscriber init requires process-level globals
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let rt = tokio::runtime::Builder::new_multi_thread() // not-coverable: runtime build requires OS threads
        .max_blocking_threads(max_blocking_threads())
        .enable_all()
        .build()
        .context("failed to build tokio runtime")?;

    rt.block_on(run()) // not-coverable: block_on requires a running runtime with OS threads
}

/// Async entry point: constructs state, binds the listener, and serves.
async fn run() -> anyhow::Result<()> {
    // not-coverable: requires live TCP socket + signal handler
    let data = data_dir();
    let workspace_root = workspace_dir();

    let state = build_app_state(&data, workspace_root)?;
    let app = build_router(state);

    let addr: SocketAddr = BIND_ADDR.parse().context("invalid bind address")?;
    let listener = TcpListener::bind(addr) // not-coverable: TcpListener::bind requires live OS socket
        .await
        .context("bind failed")?;

    info!(%addr, "server listening");

    axum::serve(listener, app) // not-coverable: axum::serve loop requires live TCP accept loop
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("server error")?;

    info!("shutting down");

    Ok(())
}

/// Waits for a ctrl-c signal for graceful shutdown.
async fn shutdown_signal() {
    // not-coverable: requires OS signal delivery (ctrl_c)
    tokio::signal::ctrl_c().await.ok();
}
