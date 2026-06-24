//! The crate-wide store error type and its mapping onto the domain seam error.

use agentspaces_core::CoreError;
use thiserror::Error;

/// The single error type every internal store operation returns.
///
/// Each trust boundary the store crosses — `SQLite` calls, spill-file I/O, body
/// (de)serialization, off-reactor offload joins — maps its failure into one of
/// these variants. The public [`agentspaces_core::Store`] methods convert this
/// into a [`CoreError`] at the seam via the [`From`] impl below, so callers
/// match on one domain error while the store keeps its richer cause internally.
///
/// # Invariants
/// Every variant renders through its `#[error(...)]` template, so any failure is
/// loggable and surfaceable uniformly.
#[derive(Debug, Error)]
pub enum StoreError {
    /// A `SQLite` operation (open, pragma, DDL, query, transaction) failed.
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    /// A spill-sidecar file read, write, fsync, or removal failed.
    #[error("body file io error: {0}")]
    Io(#[from] std::io::Error),

    /// Encoding a card to msgpack for the `events.card` column failed.
    #[error("card encode error: {0}")]
    Encode(#[from] rmp_serde::encode::Error),

    /// Decoding a card from the `events.card` column failed.
    #[error("card decode error: {0}")]
    Decode(#[from] rmp_serde::decode::Error),

    /// An off-reactor `spawn_blocking` offload task panicked or was cancelled.
    #[error("offload task join error: {0}")]
    Join(#[from] tokio::task::JoinError),

    /// The on-disk database (or the configured watermark) is out of space, so
    /// new durable writes are refused. Carries the limiting condition.
    #[error("disk full: {0}")]
    DiskFull(String),

    /// The group-commit transaction failed to begin or commit for a reason
    /// other than disk-full, so the batch did not persist. Carries the rendered
    /// cause. Distinct from [`StoreError::WriterGone`]: the writer keeps running.
    #[error("commit failed: {0}")]
    Commit(String),

    /// The single-writer actor has stopped, so no further commit can complete.
    /// Carries the reason the writer is unavailable.
    #[error("writer unavailable: {0}")]
    WriterGone(String),

    /// The local embedding model is unavailable (feature disabled, model absent,
    /// or load failed), so the search path must degrade to FTS5 keyword ranking.
    /// Carries the reason the embedder could not be used.
    #[error("embedder unavailable: {0}")]
    EmbedderUnavailable(String),

    /// A referenced entity (body, task, or preference key) was not found.
    /// Carries an identifier or description of what was missing.
    #[error("not found: {0}")]
    NotFound(String),

    /// Input that crossed a trust boundary failed validation. Carries the
    /// validation-failure description.
    #[error("invalid input: {0}")]
    InvalidInput(String),

    /// The operation was cancelled via its cancellation token before completing.
    #[error("operation cancelled")]
    Cancelled,
}

impl From<StoreError> for CoreError {
    /// Maps a store error into the domain seam error.
    ///
    /// # Parameters
    /// - `error`: the internal store error produced behind a [`Store`] method.
    ///
    /// # Returns
    /// The closest [`CoreError`] variant: serialization failures map to
    /// [`CoreError::Serialization`], cancellation to [`CoreError::Cancelled`],
    /// missing entities to [`CoreError::NotFound`], invalid input to
    /// [`CoreError::InvalidInput`], and every remaining cause to
    /// [`CoreError::Store`] carrying the rendered message.
    ///
    /// [`Store`]: agentspaces_core::Store
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::Encode(_) | StoreError::Decode(_) => {
                CoreError::Serialization(error.to_string())
            }
            StoreError::Cancelled => CoreError::Cancelled,
            StoreError::NotFound(message) => CoreError::NotFound(message),
            StoreError::InvalidInput(message) => CoreError::InvalidInput(message),
            other => CoreError::Store(other.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::StoreError;
    use agentspaces_core::CoreError;

    #[test]
    fn sqlite_error_maps_to_core_store_variant() {
        let error = StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows);

        let mapped = CoreError::from(error);

        assert!(matches!(mapped, CoreError::Store(_)));
    }

    #[test]
    fn decode_error_maps_to_core_serialization() {
        let bad = rmp_serde::from_slice::<u8>(&[0xc1]).unwrap_err();

        let mapped = CoreError::from(StoreError::Decode(bad));

        assert!(matches!(mapped, CoreError::Serialization(_)));
    }

    #[test]
    fn cancelled_maps_to_core_cancelled() {
        let mapped = CoreError::from(StoreError::Cancelled);

        assert_eq!(mapped, CoreError::Cancelled);
    }

    #[test]
    fn not_found_preserves_the_identifier() {
        let mapped = CoreError::from(StoreError::NotFound("body 7".to_owned()));

        assert_eq!(mapped, CoreError::NotFound("body 7".to_owned()));
    }

    #[test]
    fn invalid_input_preserves_the_description() {
        let mapped = CoreError::from(StoreError::InvalidInput("bad limit".to_owned()));

        assert_eq!(mapped, CoreError::InvalidInput("bad limit".to_owned()));
    }

    #[test]
    fn disk_full_and_writer_gone_render_their_templates() {
        let disk_full = StoreError::DiskFull("watermark 95%".to_owned());
        let writer_gone = StoreError::WriterGone("task ended".to_owned());

        assert_eq!(disk_full.to_string(), "disk full: watermark 95%");
        assert_eq!(writer_gone.to_string(), "writer unavailable: task ended");
    }

    #[test]
    fn embedder_unavailable_maps_to_core_store_variant_and_renders() {
        let error = StoreError::EmbedderUnavailable("model absent".to_owned());
        let rendered = error.to_string();

        let mapped = CoreError::from(error);

        assert_eq!(rendered, "embedder unavailable: model absent");
        assert!(matches!(mapped, CoreError::Store(_)));
    }

    #[test]
    fn io_error_maps_to_core_store_variant() {
        let io = std::io::Error::new(std::io::ErrorKind::PermissionDenied, "spill denied");

        let mapped = CoreError::from(StoreError::Io(io));

        assert!(matches!(mapped, CoreError::Store(_)));
    }
}
