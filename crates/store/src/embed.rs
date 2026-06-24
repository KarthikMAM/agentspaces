//! Local semantic embedding behind a swappable seam, with keyword fallback.
//!
//! The embedding path is optional twice over: the heavyweight ONNX backend
//! compiles only under the `semantic` feature, and even then the search path
//! degrades to FTS5 keyword ranking whenever the model is absent or fails to
//! load. Callers depend on the [`TextEmbedder`] trait, never on the concrete
//! model, so the keyword fallback and a future swap to a different embedding
//! backend share one interface (DIP). The model is loaded locally from a
//! build-time-provisioned directory — never fetched over the network at
//! runtime — so an air-gapped host either ships the model or runs keyword-only.

use std::path::PathBuf;
use std::sync::Arc;

use crate::error::StoreError;
#[cfg(feature = "semantic")]
use crate::schema::EMBEDDING_DIM;

/// The ONNX model filename within the model directory.
const MODEL_FILE: &str = "model.onnx";

/// The tokenizer definition filename.
const TOKENIZER_FILE: &str = "tokenizer.json";

/// The model config filename.
const CONFIG_FILE: &str = "config.json";

/// The special-tokens map filename.
const SPECIAL_TOKENS_FILE: &str = "special_tokens_map.json";

/// The tokenizer-config filename.
const TOKENIZER_CONFIG_FILE: &str = "tokenizer_config.json";

/// A text-to-vector embedding source behind the semantic-search seam.
///
/// Implementations turn a batch of texts into fixed-dimension vectors the vector
/// index ranks against. The trait keeps the concrete model (and its feature
/// gating) out of every caller, so the keyword-only fallback and any future
/// approximate-nearest-neighbor backend slot in behind the same interface.
///
/// # Invariants
/// Every produced vector has length [`TextEmbedder::dimension`]. Implementations
/// are thread-safe; the resident model's interior mutability is the
/// implementation's concern, not the caller's.
pub trait TextEmbedder: Send + Sync {
    /// Returns the embedding dimension every produced vector has.
    fn dimension(&self) -> usize;

    /// Embeds a batch of texts into one vector per input.
    ///
    /// # Parameters
    /// - `texts`: the input texts; an empty slice yields an empty result.
    ///
    /// # Returns
    /// One embedding per input, each of length [`TextEmbedder::dimension`], in
    /// input order.
    ///
    /// # Errors
    /// Returns [`StoreError::EmbedderUnavailable`] if the model fails to run.
    fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, StoreError>;
}

/// Locates the local embedding-model files within a configured directory.
///
/// # Invariants
/// `model_dir` is a directory path; the five model files are resolved beneath
/// it. The config performs no I/O beyond existence checks.
#[derive(Clone, Debug)]
pub struct EmbedderConfig {
    /// The directory holding the ONNX model and tokenizer files.
    model_dir: PathBuf,
}

impl EmbedderConfig {
    /// Creates a config rooted at `model_dir`.
    ///
    /// # Parameters
    /// - `model_dir`: the directory the five model files are resolved beneath.
    #[must_use]
    pub fn new(model_dir: PathBuf) -> Self {
        Self { model_dir }
    }

    /// Returns every required model file path, in fastembed's load order.
    ///
    /// # Returns
    /// The ONNX model path followed by the four tokenizer files.
    fn required_files(&self) -> [PathBuf; 5] {
        [
            self.model_dir.join(MODEL_FILE),
            self.model_dir.join(TOKENIZER_FILE),
            self.model_dir.join(CONFIG_FILE),
            self.model_dir.join(SPECIAL_TOKENS_FILE),
            self.model_dir.join(TOKENIZER_CONFIG_FILE),
        ]
    }

    /// Reports whether every required model file is present on disk.
    ///
    /// # Returns
    /// `true` only when all five files exist; a partial provision reads as
    /// absent so the search path stays on the keyword fallback.
    #[must_use]
    pub fn model_present(&self) -> bool {
        self.required_files().iter().all(|path| path.exists())
    }
}

/// Loads the configured local embedder, or `None` to use keyword search.
///
/// Returns `None` whenever semantic search is unavailable — the `semantic`
/// feature is disabled, the model is absent, or the model fails to load — so the
/// caller transparently falls back to FTS5 keyword ranking with no network
/// egress. This is a query, not a command: it performs read-only existence
/// checks and (under the feature) a one-time model load.
///
/// # Parameters
/// - `config`: the local model location.
///
/// # Returns
/// `Some` resident embedder when the model loaded, else `None`.
#[cfg(not(feature = "semantic"))]
#[must_use]
pub fn load_embedder(config: &EmbedderConfig) -> Option<Arc<dyn TextEmbedder>> {
    let _ = config;

    None
}

/// Loads the configured local embedder, or `None` to use keyword search.
///
/// Returns `None` whenever semantic search is unavailable — the model is absent
/// or fails to load — so the caller transparently falls back to FTS5 keyword
/// ranking with no network egress. This is a query, not a command: it performs
/// read-only existence checks and a one-time model load.
///
/// # Parameters
/// - `config`: the local model location.
///
/// # Returns
/// `Some` resident embedder when the model loaded, else `None`.
#[cfg(feature = "semantic")]
#[must_use]
pub fn load_embedder(config: &EmbedderConfig) -> Option<Arc<dyn TextEmbedder>> {
    match LocalEmbedder::load(config) {
        Ok(embedder) => Some(Arc::new(embedder)),
        Err(error) => {
            tracing::warn!(
                target: "store::embed",
                error = %error,
                "embedder load failed; falling back to FTS5 keyword search"
            );

            None
        }
    }
}

/// The local ONNX sentence-embedding model, resident behind a mutex.
///
/// `fastembed::TextEmbedding::embed` takes `&mut self`, so the resident model
/// sits behind a [`std::sync::Mutex`] to expose the `&self` [`TextEmbedder`]
/// seam. The model is loaded once at store open and kept warm for the process
/// lifetime.
///
/// # Invariants
/// The wrapped model produces [`EMBEDDING_DIM`]-length vectors; construction is
/// the only fallible step, after which embedding only fails on a runtime model
/// error.
#[cfg(feature = "semantic")]
pub struct LocalEmbedder {
    /// The resident fastembed model; `&mut self` on embed forces the mutex.
    model: std::sync::Mutex<fastembed::TextEmbedding>,
}

#[cfg(feature = "semantic")]
impl LocalEmbedder {
    /// Loads the model from the configured local files.
    ///
    /// # Parameters
    /// - `config`: the directory holding the ONNX model and tokenizer files.
    ///
    /// # Returns
    /// A resident embedder ready to serve `embed` calls.
    ///
    /// # Errors
    /// Returns [`StoreError::EmbedderUnavailable`] when a model file is absent
    /// or the ONNX runtime rejects the model.
    pub fn load(config: &EmbedderConfig) -> Result<Self, StoreError> {
        if !config.model_present() {
            return Err(StoreError::EmbedderUnavailable(format!(
                "model files absent under {}",
                config.model_dir.display()
            )));
        }

        let model = build_model(config)?;

        Ok(Self {
            model: std::sync::Mutex::new(model),
        })
    }
}

#[cfg(feature = "semantic")]
impl TextEmbedder for LocalEmbedder {
    fn dimension(&self) -> usize {
        EMBEDDING_DIM
    }

    fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, StoreError> {
        if texts.is_empty() {
            return Ok(Vec::new());
        }

        let mut model = lock_model(&self.model)?;

        // not-coverable: exercises the native ONNX Runtime, which requires the
        // provisioned ~90 MB model absent in this build environment.
        model
            .embed(texts, None)
            .map_err(|error| StoreError::EmbedderUnavailable(error.to_string()))
    }
}

/// Locks the resident model, mapping a poisoned mutex to a runtime error.
///
/// # Parameters
/// - `model`: the mutex guarding the resident model.
///
/// # Returns
/// The locked guard.
///
/// # Errors
/// Returns [`StoreError::EmbedderUnavailable`] if the mutex was poisoned by a
/// prior panic, so a single failed embed never wedges every later search.
#[cfg(feature = "semantic")]
fn lock_model(
    model: &std::sync::Mutex<fastembed::TextEmbedding>,
) -> Result<std::sync::MutexGuard<'_, fastembed::TextEmbedding>, StoreError> {
    model
        .lock()
        .map_err(|_| StoreError::EmbedderUnavailable("embedder mutex poisoned".to_owned()))
}

/// Builds the resident model from the configured local files.
///
/// # Parameters
/// - `config`: the model directory.
///
/// # Returns
/// The constructed fastembed model.
///
/// # Errors
/// Returns [`StoreError::Io`] if a file read fails or
/// [`StoreError::EmbedderUnavailable`] if the ONNX runtime rejects the model.
#[cfg(feature = "semantic")]
fn build_model(config: &EmbedderConfig) -> Result<fastembed::TextEmbedding, StoreError> {
    let tokenizer = read_tokenizer_files(config)?;
    let onnx = std::fs::read(config.model_dir.join(MODEL_FILE))?;
    let model = fastembed::UserDefinedEmbeddingModel::new(onnx, tokenizer);
    // `InitOptionsUserDefined` has no `with_intra_threads`: that builder lives on
    // `TextInitOptions` (the downloading `try_new` path). fastembed's
    // `try_new_from_user_defined` sets the ONNX intra-op thread count itself, so
    // we pass the options as-is. Combined CPU concurrency is already bounded off
    // the reactor by the writer's offload semaphore (see writer.rs), so the
    // embedder runs under one permit rather than its own thread budget.
    let options = fastembed::InitOptionsUserDefined::new();

    // not-coverable: only the Ok arm — a successfully constructed native ONNX
    // Runtime session — requires the provisioned ~90 MB model absent in this build
    // environment. The preceding read_tokenizer_files / std::fs::read and the
    // `map_err` Err arm ARE reachable (a malformed model makes
    // try_new_from_user_defined return Err under `--features semantic`), so only
    // the success construction is excluded, not the surrounding read/parse/map_err.
    fastembed::TextEmbedding::try_new_from_user_defined(model, options)
        .map_err(|error| StoreError::EmbedderUnavailable(error.to_string()))
}

/// Reads the four tokenizer files fastembed needs into memory.
///
/// # Parameters
/// - `config`: the model directory.
///
/// # Returns
/// The populated tokenizer file set.
///
/// # Errors
/// Returns [`StoreError::Io`] if any tokenizer file cannot be read.
#[cfg(feature = "semantic")]
fn read_tokenizer_files(config: &EmbedderConfig) -> Result<fastembed::TokenizerFiles, StoreError> {
    Ok(fastembed::TokenizerFiles {
        tokenizer_file: std::fs::read(config.model_dir.join(TOKENIZER_FILE))?,
        config_file: std::fs::read(config.model_dir.join(CONFIG_FILE))?,
        special_tokens_map_file: std::fs::read(config.model_dir.join(SPECIAL_TOKENS_FILE))?,
        tokenizer_config_file: std::fs::read(config.model_dir.join(TOKENIZER_CONFIG_FILE))?,
    })
}

#[cfg(test)]
mod tests {
    use super::{EmbedderConfig, TextEmbedder, load_embedder};
    use crate::error::StoreError;
    use crate::schema::EMBEDDING_DIM;
    use tempfile::TempDir;

    /// A deterministic in-memory embedder used to exercise the seam without the
    /// native ONNX backend.
    struct StubEmbedder;

    impl TextEmbedder for StubEmbedder {
        fn dimension(&self) -> usize {
            EMBEDDING_DIM
        }

        fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, StoreError> {
            Ok(texts.iter().map(|_| vec![0.0_f32; EMBEDDING_DIM]).collect())
        }
    }

    /// Writes a one-byte placeholder file named `name` under `dir`.
    fn touch(dir: &std::path::Path, name: &str) -> Result<(), Box<dyn std::error::Error>> {
        std::fs::write(dir.join(name), b"x")?;

        Ok(())
    }

    #[test]
    fn model_present_is_false_when_directory_is_empty() {
        let dir = TempDir::new().unwrap();
        let config = EmbedderConfig::new(dir.path().to_path_buf());

        let present = config.model_present();

        assert!(!present);
    }

    #[test]
    fn model_present_is_false_when_only_some_files_exist() {
        let dir = TempDir::new().unwrap();
        touch(dir.path(), "model.onnx").unwrap();
        touch(dir.path(), "tokenizer.json").unwrap();
        let config = EmbedderConfig::new(dir.path().to_path_buf());

        let present = config.model_present();

        assert!(!present);
    }

    #[test]
    fn model_present_is_true_when_all_files_exist() {
        let dir = TempDir::new().unwrap();
        for name in [
            "model.onnx",
            "tokenizer.json",
            "config.json",
            "special_tokens_map.json",
            "tokenizer_config.json",
        ] {
            touch(dir.path(), name).unwrap();
        }
        let config = EmbedderConfig::new(dir.path().to_path_buf());

        let present = config.model_present();

        assert!(present);
    }

    #[test]
    fn load_embedder_returns_none_when_model_absent() {
        let dir = TempDir::new().unwrap();
        let config = EmbedderConfig::new(dir.path().to_path_buf());

        let embedder = load_embedder(&config);

        assert!(embedder.is_none());
    }

    #[test]
    fn stub_embedder_embeds_one_vector_per_text() {
        let embedder = StubEmbedder;
        let texts = vec!["alpha".to_owned(), "beta".to_owned()];

        let vectors = embedder.embed(&texts).unwrap();

        assert_eq!(vectors.len(), 2);
        assert_eq!(vectors[0].len(), EMBEDDING_DIM);
    }

    #[test]
    fn stub_embedder_returns_empty_for_no_texts() {
        let embedder = StubEmbedder;

        let vectors = embedder.embed(&[]).unwrap();

        assert!(vectors.is_empty());
    }

    #[test]
    fn stub_embedder_reports_model_dimension() {
        let embedder = StubEmbedder;

        let dimension = embedder.dimension();

        assert_eq!(dimension, EMBEDDING_DIM);
    }

    #[cfg(feature = "semantic")]
    #[test]
    fn local_embedder_load_fails_when_model_absent() {
        let dir = TempDir::new().unwrap();
        let config = EmbedderConfig::new(dir.path().to_path_buf());

        let result = super::LocalEmbedder::load(&config);

        assert!(matches!(result, Err(StoreError::EmbedderUnavailable(_))));
    }
}
