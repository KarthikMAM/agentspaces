//! Build script: provisions the local embedding model directory.
//!
//! The semantic-search path loads an ONNX sentence-embedding model from
//! `models/all-MiniLM-L6-v2/` at runtime. Provisioning that model is a
//! build-time concern (a fetch or copy is acceptable then; runtime network
//! egress is not), but the model + the ONNX-Runtime native library cannot
//! always be obtained on an offline build host. This script therefore never
//! fails the build: it re-runs when the model directory changes and, only when
//! the `semantic` feature is enabled, emits an advisory note if the model is
//! absent so semantic search will degrade to FTS5 keyword ranking at runtime.

use std::path::Path;

/// Re-runs the script on model-directory changes and notes an absent model when
/// the semantic feature is enabled, without ever failing the build.
fn main() {
    println!("cargo:rerun-if-changed=models/all-MiniLM-L6-v2");

    let semantic_enabled = std::env::var_os("CARGO_FEATURE_SEMANTIC").is_some();

    if !semantic_enabled {
        return;
    }

    let model = Path::new("models/all-MiniLM-L6-v2/model.onnx");

    if model.exists() {
        return;
    }

    println!(
        "cargo:warning=semantic feature enabled but models/all-MiniLM-L6-v2/model.onnx is \
         absent; semantic search will degrade to FTS5 keyword ranking until the model is \
         provisioned"
    );
}
