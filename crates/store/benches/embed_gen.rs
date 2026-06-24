//! Criterion bench: embedding-generation latency through the embedder seam.
//!
//! The real ONNX backend requires the provisioned local model, which is absent
//! on a default build host; this bench drives a deterministic in-bench embedder
//! so the embedding-pipeline shape (batch in, fixed-dimension vectors out) is
//! measured offline. With the `semantic` feature and a provisioned model, the
//! same seam carries the real model latency.

use criterion::Criterion;
use store::TextEmbedder;
use store::schema::EMBEDDING_DIM;

/// A deterministic embedder that fills one axis per input, for offline timing.
struct BenchEmbedder;

impl TextEmbedder for BenchEmbedder {
    fn dimension(&self) -> usize {
        EMBEDDING_DIM
    }

    fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, store::StoreError> {
        Ok(texts.iter().map(|text| axis_vector(text)).collect())
    }
}

/// Maps a text to a one-hot vector keyed by its first byte.
fn axis_vector(text: &str) -> Vec<f32> {
    let mut vector = vec![0.0_f32; EMBEDDING_DIM];
    let axis = usize::from(text.as_bytes().first().copied().unwrap_or(0)) % EMBEDDING_DIM;
    vector[axis] = 1.0;

    vector
}

/// Benchmarks embedding a batch of texts through the seam.
fn bench_embed(criterion: &mut Criterion) {
    let embedder = BenchEmbedder;
    let batch: Vec<String> = (0..32)
        .map(|index| format!("document number {index}"))
        .collect();

    criterion.bench_function("embed_batch_32", |bencher| {
        bencher.iter(|| {
            let _ = embedder.embed(&batch);
        });
    });
}

/// Benchmarks the real local ONNX embedder when the model is provisioned.
///
/// Compiled only under the `semantic` feature; skips silently when the model is
/// absent (so an offline build host still passes), and measures the genuine
/// ONNX forward-pass latency where the model exists.
#[cfg(feature = "semantic")]
fn bench_embed_local(criterion: &mut Criterion) {
    let config = store::EmbedderConfig::new(std::path::PathBuf::from("models/all-MiniLM-L6-v2"));
    let Some(embedder) = store::embed::load_embedder(&config) else {
        return;
    };
    let batch: Vec<String> = (0..32)
        .map(|index| format!("document number {index}"))
        .collect();

    criterion.bench_function("embed_batch_32_local_onnx", |bencher| {
        bencher.iter(|| {
            let _ = embedder.embed(&batch);
        });
    });
}

/// Runs the embedding-generation benchmark under the criterion harness.
fn main() {
    let mut criterion = Criterion::default().configure_from_args();
    bench_embed(&mut criterion);
    #[cfg(feature = "semantic")]
    bench_embed_local(&mut criterion);
    criterion.final_summary();
}
