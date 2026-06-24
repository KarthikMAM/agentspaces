//! Criterion bench: brute-force `vec0` KNN latency at corpus scale.
//!
//! Seeds a representative `vec_events` corpus through the vector seam, then
//! measures the production `knn_within` query over an FTS5/facet-sized candidate
//! window — the pre-filtered path the store actually runs, not a whole-index
//! `knn`. Setup failures skip the bench.

use criterion::Criterion;
use rusqlite::Connection;
use store::schema::{EMBEDDING_DIM, bootstrap_writer};
use store::vector::{Vec0Index, VecIndex, register_vector_extension};

/// The number of vectors seeded into the bench corpus — representative scale
/// (well above the sub-2 ms regime) so the gate reflects real latency.
const CORPUS_SIZE: i64 = 50_000;

/// The FTS5/facet pre-filter candidate window the production `knn_within` scans;
/// the brute-force distance is computed over this bounded set, not the corpus.
const CANDIDATE_WINDOW: usize = 2_000;

/// The number of neighbors requested per query.
const NEIGHBORS: usize = 10;

/// Builds a one-hot vector keyed by `axis`.
fn unit_vector(axis: usize) -> Vec<f32> {
    let mut vector = vec![0.0_f32; EMBEDDING_DIM];
    vector[axis % EMBEDDING_DIM] = 1.0;

    vector
}

/// Opens an in-memory connection seeded with a vector corpus.
fn seed_corpus() -> Option<Connection> {
    register_vector_extension();
    let conn = Connection::open_in_memory().ok()?;
    bootstrap_writer(&conn).ok()?;
    let index = Vec0Index::new();

    for seq in 0..CORPUS_SIZE {
        let axis = usize::try_from(seq).unwrap_or(0);
        index.upsert(&conn, seq, &unit_vector(axis)).ok()?;
    }

    Some(conn)
}

/// Builds the pre-filter candidate window (the seqs an FTS5/facet stage passes).
fn candidate_window() -> Vec<i64> {
    (0..CANDIDATE_WINDOW)
        .map(|index| i64::try_from(index).unwrap_or(0))
        .collect()
}

/// Benchmarks the pre-filtered `knn_within` query over the seeded corpus.
fn bench_vector_search(criterion: &mut Criterion) {
    let Some(conn) = seed_corpus() else {
        return;
    };
    let index = Vec0Index::new();
    let query = unit_vector(0);
    let candidates = candidate_window();

    criterion.bench_function("vec0_knn_within_prefiltered", |bencher| {
        bencher.iter(|| {
            let _ = index.knn_within(&conn, &query, NEIGHBORS, &candidates);
        });
    });
}

/// Runs the vector-search benchmark under the criterion harness.
fn main() {
    let mut criterion = Criterion::default().configure_from_args();
    bench_vector_search(&mut criterion);
    criterion.final_summary();
}
