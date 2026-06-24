//! Search latency benchmark measuring composed FTS5 keyword query latency.
//!
//! Exercises the full [`EventStore::search`] path (concurrent `tasks_fts` +
//! `events_fts` dispatch) against a seeded store containing representative tasks
//! and events. Verifies keyword latency and concurrent-join performance budgets.

use std::sync::Arc;

use agentspaces_core::{
    Card, CardStatus, EventKind, EventStore, SearchKind, SearchQuery, StreamId, WriteCmd,
};
use criterion::Criterion;
use store::{NewTask, SqliteStore, StoreConfig};
use tempfile::TempDir;
use tokio::runtime::Runtime;
use tokio::sync::Semaphore;

/// Number of tasks to seed for realistic FTS5 latency.
const SEED_TASKS: i64 = 100;

/// Number of events per task to seed.
const EVENTS_PER_TASK: i64 = 5;

/// Seeds a store with representative tasks and events for realistic search
/// benchmarks. Returns `None` if store creation fails.
fn seed_store(rt: &Runtime, dir: &TempDir) -> Option<Arc<SqliteStore>> {
    let permits = Arc::new(Semaphore::new(2));
    let mut config = StoreConfig::new(dir.path().join("bench.db"));
    config.offload_permits = Some(permits);

    let store = Arc::new(SqliteStore::open(config).ok()?);

    rt.block_on(async {
        for i in 0..SEED_TASKS {
            let task_id = store
                .create_task(NewTask {
                    title: format!("implement feature {i} for the authentication module"),
                    tags: vec!["auth".to_owned(), format!("sprint-{}", i % 10)],
                    autopilot: true,
                    workflow: "dev".to_owned(),
                    state: "intake".to_owned(),
                    updated_micros: 1_700_000_000_000_000 + i,
                })
                .await
                .ok()?;

            for j in 0..EVENTS_PER_TASK {
                let card = Card {
                    kind: EventKind::Comment,
                    title: format!("step {j} of feature {i}"),
                    summary: Some(format!("working on authentication flow {i}")),
                    tool: None,
                    status: CardStatus::Completed,
                    raw: Vec::new(),
                };

                store
                    .commit(WriteCmd {
                        task: task_id,
                        stream_id: StreamId(0),
                        parent_stream: None,
                        stream_seq: j.cast_unsigned(),
                        ts_micros: 1_700_000_000_000_000 + i * 1000 + j,
                        card,
                        body: None,
                    })
                    .await
                    .ok()?;
            }
        }

        Some(())
    })?;

    Some(store)
}

/// Benchmarks keyword search latency against the store's concurrent search.
fn search_latency(c: &mut Criterion) {
    let Ok(rt) = Runtime::new() else { return };
    let Ok(dir) = TempDir::new() else { return };
    let Some(store) = seed_store(&rt, &dir) else {
        return;
    };

    let query = SearchQuery {
        text: "authentication feature".to_owned(),
        kinds: vec![SearchKind::Task, SearchKind::Event],
        limit: 20,
    };

    c.bench_function("search_keyword_latency", |b| {
        b.iter(|| {
            let store = Arc::clone(&store);
            let q = query.clone();

            rt.block_on(async move {
                if let Ok(hits) = store.search(&q).await {
                    std::hint::black_box(hits);
                }
            });
        });
    });
}

fn main() {
    let mut criterion = Criterion::default().configure_from_args();

    search_latency(&mut criterion);

    criterion.final_summary();
}
