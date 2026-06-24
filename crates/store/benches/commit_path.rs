//! Criterion bench: single-writer commit-path latency at the durable write path.
//!
//! Measures the end-to-end latency of one `commit` through the writer actor —
//! staging, body offload, and group-commit — with a deterministic stub embedder
//! configured, so each commit also drives the post-commit vector upsert that a
//! semantic build performs. Setup failures skip the bench rather than panicking,
//! since a bench has no caller to propagate to.

use std::sync::Arc;

use agentspaces_core::{Card, CardStatus, EventKind, EventStore, StreamId, TaskId, WriteCmd};
use criterion::Criterion;
use store::schema::EMBEDDING_DIM;
use store::{NewTask, SqliteStore, StoreConfig, StoreError, TextEmbedder, WriterConfig};
use tempfile::TempDir;

/// The number of producers committing concurrently per measured iteration —
/// the ~100-session commit fan-in this benchmark drives.
const CONCURRENCY: usize = 100;

/// The bounded channel + staging high-watermark, sized below `CONCURRENCY` so
/// the 100 producers actually fill staging and engage drain-gated backpressure.
const BACKPRESSURE_BOUND: usize = 32;

/// A deterministic embedder that fills one axis per input, so the bench drives
/// the commit-time vector upsert without the native ONNX backend or a model.
struct BenchEmbedder;

impl TextEmbedder for BenchEmbedder {
    fn dimension(&self) -> usize {
        EMBEDDING_DIM
    }

    fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, StoreError> {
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

/// Builds a sample event command for the commit-path bench.
fn sample_cmd() -> WriteCmd {
    WriteCmd {
        task: TaskId(1),
        stream_id: StreamId(0),
        parent_stream: None,
        stream_seq: 0,
        ts_micros: 0,
        card: Card {
            kind: EventKind::AgentText,
            title: "commit".to_owned(),
            summary: None,
            tool: None,
            status: CardStatus::Completed,
            raw: Vec::new(),
        },
        body: Some(vec![7_u8; 256]),
    }
}

/// Builds the task every committed event references.
fn sample_task() -> NewTask {
    NewTask {
        title: "bench".to_owned(),
        tags: Vec::new(),
        autopilot: false,
        workflow: "dev".to_owned(),
        state: "design".to_owned(),
        updated_micros: 0,
    }
}

/// Builds a store config whose writer is bound below `CONCURRENCY`, so the
/// concurrent fan-in fills staging and engages backpressure.
fn backpressured_config(dir: &TempDir) -> StoreConfig {
    let mut config = StoreConfig::new(dir.path().join("hot.db"));
    config.writer = WriterConfig {
        channel_capacity: BACKPRESSURE_BOUND,
        staging_max: BACKPRESSURE_BOUND,
        ..WriterConfig::default()
    };

    config
}

/// Commits `CONCURRENCY` events concurrently and awaits them all.
async fn commit_fan_in(store: &Arc<SqliteStore>) {
    let mut handles = Vec::with_capacity(CONCURRENCY);

    for _ in 0..CONCURRENCY {
        let store = Arc::clone(store);
        handles.push(tokio::spawn(async move {
            let _ = store.commit(sample_cmd()).await;
        }));
    }

    for handle in handles {
        let _ = handle.await;
    }
}

/// Benchmarks the single-writer commit path under N=100 concurrent fan-in.
fn bench_commit(criterion: &mut Criterion) {
    let Ok(runtime) = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
    else {
        return;
    };
    let Ok(dir) = TempDir::new() else {
        return;
    };
    let embedder: Arc<dyn TextEmbedder> = Arc::new(BenchEmbedder);
    let Ok(store) = SqliteStore::open_with_embedder(backpressured_config(&dir), Some(embedder))
    else {
        return;
    };
    if runtime.block_on(store.create_task(sample_task())).is_err() {
        return;
    }
    let store = Arc::new(store);

    criterion.bench_function("commit_path_n100_concurrent", |bencher| {
        bencher.iter(|| runtime.block_on(commit_fan_in(&store)));
    });
}

/// Runs the commit-path benchmark under the criterion harness.
fn main() {
    let mut criterion = Criterion::default().configure_from_args();
    bench_commit(&mut criterion);
    criterion.final_summary();
}
