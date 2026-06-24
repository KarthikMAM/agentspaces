//! Build-verify gate: writer staging-buffer liveness.
//!
//! Exercises the four liveness properties of the single-writer staging buffer:
//! a stuck body offload fails forward so the commit gate keeps advancing; a full
//! channel plus a full staging buffer plus many producers never deadlocks
//! (because `seq` is assigned only at writer-dequeue); and a graceful shutdown
//! drains in-flight offloads with no staged event lost.

use std::sync::Arc;
use std::time::Duration;

use agentspaces_core::Seq;
use rusqlite::Connection;
use store::bodies::{BodyStore, Codec};
use store::schema::bootstrap_writer;
use store::vector::{Vec0Index, register_vector_extension};
use store::writer::{Offloader, StoredBody, WriterConfig, WriterHandle, WriterSetup, spawn_writer};
use tempfile::TempDir;

mod common;

use common::{new_task, write_cmd};

/// An offloader whose `process` never resolves, forcing the deadline path.
struct StuckOffloader;

#[async_trait::async_trait]
impl Offloader for StuckOffloader {
    async fn process(&self, _body: Vec<u8>) -> Result<StoredBody, store::StoreError> {
        std::future::pending().await
    }
}

/// An offloader that sleeps before returning a real stored body.
struct SlowOffloader {
    /// How long to delay before encoding.
    delay: Duration,
}

#[async_trait::async_trait]
impl Offloader for SlowOffloader {
    async fn process(&self, body: Vec<u8>) -> Result<StoredBody, store::StoreError> {
        tokio::time::sleep(self.delay).await;
        let hash = store::bodies::content_hash(&body);
        let compressed = store::bodies::compress(&body)?;

        Ok(StoredBody {
            hash,
            codec: Codec::Zstd,
            size_raw: body.len(),
            inline: Some(compressed),
        })
    }
}

/// Builds a writer over a fresh on-disk database with the given offloader,
/// returning the handle and the database path.
fn build(
    dir: &TempDir,
    offloader: Arc<dyn Offloader>,
    config: WriterConfig,
) -> Result<(WriterHandle, std::path::PathBuf), Box<dyn std::error::Error>> {
    register_vector_extension();
    let db_path = dir.path().join("hot.db");
    let conn = Connection::open(&db_path)?;
    bootstrap_writer(&conn)?;

    let setup = WriterSetup {
        conn,
        db_path: Some(db_path.clone()),
        body_store: BodyStore::new(dir.path().join("bodies"))?,
        offloader,
        embedder: None,
        vec_index: Arc::new(Vec0Index::new()),
        offload_permits: None,
        config,
    };

    Ok((spawn_writer(setup), db_path))
}

/// Counts the events durably persisted to the hot database.
fn event_count(db_path: &std::path::Path) -> Result<i64, Box<dyn std::error::Error>> {
    let conn = Connection::open(db_path)?;
    let count = conn.query_row("SELECT count(*) FROM events", [], |row| row.get(0))?;

    Ok(count)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stuck_offload_fails_forward_so_every_event_still_commits() {
    let dir = TempDir::new().unwrap();
    let config = WriterConfig {
        offload_deadline: Duration::from_millis(40),
        ..WriterConfig::default()
    };
    let (writer, db_path) = build(&dir, Arc::new(StuckOffloader), config).unwrap();
    writer.create_task(new_task("dev", "design")).await.unwrap();

    let mut seqs = Vec::new();
    for marker in 0..6 {
        seqs.push(
            writer
                .persist(write_cmd("event", Some(vec![marker; 64])))
                .await
                .unwrap(),
        );
    }
    writer.shutdown().await.unwrap();

    seqs.sort_unstable();
    assert_eq!(seqs, vec![Seq(1), Seq(2), Seq(3), Seq(4), Seq(5), Seq(6)]);
    assert_eq!(event_count(&db_path).unwrap(), 6);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_channel_and_staging_never_deadlocks_under_a_stuck_offload() {
    let dir = TempDir::new().unwrap();
    let config = WriterConfig {
        channel_capacity: 2,
        staging_max: 2,
        group_commit_interval: Duration::from_millis(5),
        offload_deadline: Duration::from_millis(20),
        max_db_bytes: None,
    };
    let (writer, db_path) = build(&dir, Arc::new(StuckOffloader), config).unwrap();
    writer.create_task(new_task("dev", "design")).await.unwrap();

    let mut producers = Vec::new();
    for marker in 0..24 {
        let handle = writer.clone();
        producers.push(tokio::spawn(async move {
            handle
                .persist(write_cmd("event", Some(vec![marker; 64])))
                .await
        }));
    }
    let mut committed = 0;
    for producer in producers {
        producer.await.unwrap().unwrap();
        committed += 1;
    }
    writer.shutdown().await.unwrap();

    assert_eq!(committed, 24);
    assert_eq!(event_count(&db_path).unwrap(), 24);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn graceful_shutdown_drains_an_in_flight_offload_without_loss() {
    let dir = TempDir::new().unwrap();
    let offloader = Arc::new(SlowOffloader {
        delay: Duration::from_millis(60),
    });
    let (writer, db_path) = build(&dir, offloader, WriterConfig::default()).unwrap();
    writer.create_task(new_task("dev", "design")).await.unwrap();

    let producer = {
        let handle = writer.clone();
        tokio::spawn(async move {
            handle
                .persist(write_cmd("event", Some(vec![1_u8; 64])))
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(15)).await;
    writer.shutdown().await.unwrap();
    let seq = producer.await.unwrap().unwrap();

    assert_eq!(seq, Seq(1));
    assert_eq!(event_count(&db_path).unwrap(), 1);
}

/// An offloader that always fails (not hangs), to drive the error fail-forward.
struct ErroringOffloader;

#[async_trait::async_trait]
impl Offloader for ErroringOffloader {
    async fn process(&self, _body: Vec<u8>) -> Result<StoredBody, store::StoreError> {
        Err(store::StoreError::Io(std::io::Error::other(
            "forced offload failure",
        )))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offload_error_fails_forward_so_the_event_still_commits() {
    let dir = TempDir::new().unwrap();
    let (writer, db_path) =
        build(&dir, Arc::new(ErroringOffloader), WriterConfig::default()).unwrap();
    writer.create_task(new_task("dev", "design")).await.unwrap();

    let seq = writer
        .persist(write_cmd("event", Some(vec![1_u8; 64])))
        .await
        .unwrap();
    writer.shutdown().await.unwrap();

    assert_eq!(seq, Seq(1));
    assert_eq!(event_count(&db_path).unwrap(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persist_after_shutdown_reports_writer_gone() {
    let dir = TempDir::new().unwrap();
    let offloader = Arc::new(SlowOffloader {
        delay: Duration::from_millis(1),
    });
    let (writer, _db_path) = build(&dir, offloader, WriterConfig::default()).unwrap();
    writer.shutdown().await.unwrap();

    let result = writer
        .persist(write_cmd("event", Some(vec![1_u8; 64])))
        .await;

    assert!(matches!(result, Err(store::StoreError::WriterGone(_))));
}
