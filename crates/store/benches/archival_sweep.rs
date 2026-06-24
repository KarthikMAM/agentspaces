//! Criterion bench: archival sweep latency under concurrent live-commit load.
//!
//! Each iteration seeds a fresh idle task, then times the hot-to-cold sweep
//! while a background producer commits live events to a never-idle task — so
//! the sweep and the live commits contend on the single writer, exercising the
//! archival head-of-line-blocking bound on live durable commits. `iter_batched`
//! re-seeds the idle task per iteration. Setup failures skip the bench.

use std::sync::Arc;
use std::time::Duration;

use agentspaces_core::{
    Archiver, CancelToken, Card, CardStatus, EventKind, EventStore, StreamId, TaskId, WriteCmd,
};
use criterion::{BatchSize, Criterion};
use store::{NewTask, SqliteStore, StoreConfig};
use tempfile::TempDir;

/// The number of events seeded per archived task.
const EVENTS_PER_TASK: usize = 16;

/// The number of live commits issued concurrently during each measured sweep,
/// so the bench reflects the sweep's commit-stall impact under concurrent live
/// commits.
const LIVE_COMMITS: usize = 32;

/// Builds a never-idle live task (epoch-far `updated_micros`) the concurrent
/// committer writes to, so a sweep never archives it out from under the load.
fn live_task() -> NewTask {
    NewTask {
        title: "live".to_owned(),
        tags: Vec::new(),
        autopilot: false,
        workflow: "dev".to_owned(),
        state: "running".to_owned(),
        updated_micros: i64::MAX,
    }
}

/// Builds an idle task spec (epoch-old, so any sweep window archives it).
fn idle_task() -> NewTask {
    NewTask {
        title: "idle".to_owned(),
        tags: Vec::new(),
        autopilot: false,
        workflow: "dev".to_owned(),
        state: "done".to_owned(),
        updated_micros: 0,
    }
}

/// Builds one event command for the given task.
fn event_for(task_id: i64) -> WriteCmd {
    WriteCmd {
        task: TaskId(task_id),
        stream_id: StreamId(0),
        parent_stream: None,
        stream_seq: 0,
        ts_micros: 0,
        card: Card {
            kind: EventKind::AgentText,
            title: "archived".to_owned(),
            summary: None,
            tool: None,
            status: CardStatus::Completed,
            raw: Vec::new(),
        },
        body: None,
    }
}

/// Seeds one fresh idle task with events, returning its id.
async fn seed_idle_task(store: &SqliteStore) -> Option<i64> {
    let task = store.create_task(idle_task()).await.ok()?;

    for _ in 0..EVENTS_PER_TASK {
        store.commit(event_for(task.0)).await.ok()?;
    }

    Some(task.0)
}

/// Runs an archival sweep concurrently with a live-commit load.
///
/// A background producer hammers the never-idle live task while the sweep
/// archives the freshly seeded idle task, so both contend on the single writer —
/// the archival head-of-line-blocking bound on live durable commits.
async fn sweep_under_live_commit(store: &Arc<SqliteStore>, live_task_id: i64) {
    let load = spawn_live_commits(store, live_task_id);
    let _ = store
        .archive_idle(Duration::from_secs(0), CancelToken::new())
        .await;
    let _ = load.await;
}

/// Spawns the concurrent live-commit load against the live task.
fn spawn_live_commits(store: &Arc<SqliteStore>, live_task_id: i64) -> tokio::task::JoinHandle<()> {
    let store = Arc::clone(store);

    tokio::spawn(async move {
        for _ in 0..LIVE_COMMITS {
            let _ = store.commit(event_for(live_task_id)).await;
        }
    })
}

/// Benchmarks an archival sweep contending with a concurrent live-commit load.
fn bench_archival_sweep(criterion: &mut Criterion) {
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
    let Ok(store) = SqliteStore::open(StoreConfig::new(dir.path().join("hot.db"))) else {
        return;
    };
    let store = Arc::new(store);
    let Ok(live) = runtime.block_on(store.create_task(live_task())) else {
        return;
    };

    criterion.bench_function("archival_sweep_under_live_commit", |bencher| {
        bencher.iter_batched(
            || {
                let _ = runtime.block_on(seed_idle_task(&store));
            },
            |()| runtime.block_on(sweep_under_live_commit(&store, live.0)),
            BatchSize::SmallInput,
        );
    });
}

/// Runs the archival-sweep benchmark under the criterion harness.
fn main() {
    let mut criterion = Criterion::default().configure_from_args();
    bench_archival_sweep(&mut criterion);
    criterion.final_summary();
}
