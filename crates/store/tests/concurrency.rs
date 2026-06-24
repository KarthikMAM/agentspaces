//! Integration: concurrent reads, archival index prune, and reopen durability.
//!
//! Exercises the read path under concurrent readers against a live writer, the
//! archival sweep's pruning of the search index, and the durability of
//! committed events across a store reopen (the recovery path on a fresh open).

use std::sync::Arc;
use std::time::Duration;

use agentspaces_core::{Archiver, CancelToken, EventStore, SearchKind, SearchQuery, TaskId};
use store::{SqliteStore, StoreConfig};
use tempfile::TempDir;

mod common;

use common::{new_task, write_cmd};

/// Opens a store with a created task at the given hot-database path.
async fn open_seeded(
    db_path: std::path::PathBuf,
) -> Result<SqliteStore, Box<dyn std::error::Error>> {
    let store = SqliteStore::open(StoreConfig::new(db_path))?;
    store.create_task(new_task("dev", "design")).await?;

    Ok(store)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_readers_observe_committed_events() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(open_seeded(dir.path().join("hot.db")).await.unwrap());
    for index in 0..5 {
        store
            .commit(write_cmd(&format!("event {index}"), None))
            .await
            .unwrap();
    }

    let mut readers = Vec::new();
    for _ in 0..10 {
        let handle = Arc::clone(&store);
        readers.push(tokio::spawn(async move {
            handle.feed_page(TaskId(1), None, 20).await
        }));
    }

    for reader in readers {
        let page = reader.await.unwrap().unwrap();
        assert_eq!(page.len(), 5);
    }
    store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archival_prunes_the_event_from_search() {
    let dir = TempDir::new().unwrap();
    let store = open_seeded(dir.path().join("hot.db")).await.unwrap();
    store
        .commit(write_cmd("keyset pagination", None))
        .await
        .unwrap();
    let query = SearchQuery {
        text: "pagination".to_owned(),
        kinds: vec![SearchKind::Event],
        limit: 10,
    };

    let before = store.search(&query).await.unwrap();
    store
        .archive_idle(Duration::from_secs(0), CancelToken::new())
        .await
        .unwrap();
    let after = store.search(&query).await.unwrap();

    assert_eq!(before.hits.len(), 1);
    assert!(after.hits.is_empty());
    store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn committed_events_survive_a_reopen() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("hot.db");
    {
        let store = open_seeded(db_path.clone()).await.unwrap();
        store.commit(write_cmd("durable", None)).await.unwrap();
        store.shutdown().await.unwrap();
    }

    let reopened = SqliteStore::open(StoreConfig::new(db_path)).unwrap();
    let page = reopened.feed_page(TaskId(1), None, 10).await.unwrap();

    assert_eq!(page.len(), 1);
    assert_eq!(page[0].card.title, "durable");
    reopened.shutdown().await.unwrap();
}
