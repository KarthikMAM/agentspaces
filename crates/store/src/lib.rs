//! The durable store: a single-writer `SQLite` actor plus a read-only pool.
//!
//! This crate implements the [`agentspaces_core::Store`] seam over `SQLite`. One
//! writer actor owns the only writable connection and assigns the global event
//! `seq`; a pool of read-only connections serves keyset feed pages, capped facet
//! counts, and search. Full-text search (FTS5) is always available; semantic
//! vector search is layered on top when an embedder is configured, degrading
//! transparently to keyword ranking otherwise.
//!
//! # Entry point
//! [`SqliteStore::open`] bootstraps the schema, attaches the cold-archive
//! database, replays any interrupted archival move, and starts the writer. The
//! returned store is the [`agentspaces_core::Store`] implementation the gateway
//! consumes behind `dyn Store`.
//!
//! # Module layout
//! Each module owns one responsibility: [`writer`] the single-writer actor,
//! [`read_pool`] the read path, [`bodies`] content-addressed body storage,
//! [`fts`] keyword search, [`vector`] the vector-index seam, [`embed`] the
//! embedding seam, [`archivist`] crash-safe hot-to-cold archival, [`schema`] the
//! on-disk schema, and [`error`] the crate error type.
//!
//! # Coverage of `rusqlite` error arms
//! `rusqlite::Connection` is a concrete type with no per-statement
//! fault-injection seam, so the `Err` half of every `prepare_cached` / `execute`
//! / `query(...)?` on a well-formed statement — plus the outer `transaction()` /
//! `commit()` failure arms — is unreachable in tests. Those regions are the
//! crate's documented not-coverable residual; every logic arm (the offload
//! degrade / timeout / fail-forward paths, the disk-full mapping, archival, and
//! search) is exercised. Each individually-enumerable impossible arm also carries
//! an inline `// not-coverable:` note at its site.

pub mod archivist;
pub mod bodies;
pub mod embed;
pub mod fts;
pub mod read_pool;
pub mod schema;
// The vector module lives in `vec.rs` (its File Operations Map name) but is named
// `vector` after the domain concept it owns; `#[path]` bridges the two.
#[path = "vec.rs"]
pub mod vector;
pub mod writer;

mod error;

pub use embed::{EmbedderConfig, TextEmbedder};
pub use error::StoreError;
pub use vector::{Vec0Index, VecHit, VecIndex};
pub use writer::{NewTask, Offloader, WriterConfig};

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use agentspaces_core::{
    ArchiveReport, Archiver, CancelToken, CoreError, Event, EventStore, FacetCounts, FeedFilter,
    PrefStore, SearchHit, SearchHits, SearchQuery, Seq, TaskId, WriteCmd,
};
use async_trait::async_trait;
use rusqlite::Connection;
use tokio::sync::Semaphore;

use crate::archivist::ArchiveBatchOutcome;
use crate::bodies::BodyStore;
use crate::embed::load_embedder;
use crate::read_pool::ReadPool;
use crate::writer::{CodecOffloader, WriterHandle, WriterSetup, offload_concurrency, spawn_writer};

/// The default number of read-only connections the pool pre-opens.
const DEFAULT_READER_COUNT: usize = 4;

/// The default per-batch archival event cap.
const DEFAULT_ARCHIVE_BATCH_ROWS: usize = 256;

/// The construction parameters for a [`SqliteStore`].
///
/// # Invariants
/// `db_path` is the hot database file; `spill_dir`, `cold_path`, and `model_dir`
/// are resolved beside it by [`StoreConfig::new`] but may be overridden.
#[derive(Clone, Debug)]
pub struct StoreConfig {
    /// The hot database file path.
    pub db_path: PathBuf,
    /// The directory holding spilled body sidecars.
    pub spill_dir: PathBuf,
    /// The cold-archive database file path.
    pub cold_path: PathBuf,
    /// The directory holding the optional local embedding model.
    pub model_dir: PathBuf,
    /// The read-only connection pool size.
    pub reader_count: usize,
    /// The writer-actor tuning.
    pub writer: WriterConfig,
    /// The per-batch archival event cap.
    pub archive_batch_rows: usize,
    /// An optional shared CPU-offload budget. `Some` lets a composing layer
    /// inject one semaphore the store shares across the writer offload, the read
    /// pool's blocking queries, and the search-path query embed, so the combined
    /// off-reactor CPU concurrency holds to about the core count across every
    /// consumer; `None` defaults to a store-local semaphore sized one below the
    /// host core count.
    pub offload_permits: Option<Arc<Semaphore>>,
}

impl StoreConfig {
    /// Builds a config rooted at `db_path`, deriving sibling paths beside it.
    ///
    /// # Parameters
    /// - `db_path`: the hot database file path.
    ///
    /// # Returns
    /// A config with `spill_dir`, `cold_path`, and `model_dir` resolved relative
    /// to `db_path`'s parent directory and default tuning.
    #[must_use]
    pub fn new(db_path: PathBuf) -> Self {
        let parent = db_path
            .parent()
            .map_or_else(PathBuf::new, Path::to_path_buf);

        Self {
            spill_dir: parent.join("bodies"),
            cold_path: parent.join("cold.db"),
            model_dir: parent.join("models/all-MiniLM-L6-v2"),
            db_path,
            reader_count: DEFAULT_READER_COUNT,
            writer: WriterConfig::default(),
            archive_batch_rows: DEFAULT_ARCHIVE_BATCH_ROWS,
            offload_permits: None,
        }
    }
}

/// The `SQLite`-backed [`Store`] implementation.
///
/// # Invariants
/// All writes funnel through `writer` (the single writable connection); all
/// reads go through `readers`. Search uses `embedder` for vector re-ranking when
/// present, falling back to keyword ranking otherwise.
pub struct SqliteStore {
    /// The single-writer actor handle.
    writer: WriterHandle,
    /// The read-only connection pool.
    readers: Arc<ReadPool>,
    /// The sidecar store, shared with the offloader and read path.
    body_store: BodyStore,
    /// The vector index used for search re-ranking.
    vec_index: Arc<dyn VecIndex>,
    /// The optional embedder; `None` keeps search keyword-only.
    embedder: Option<Arc<dyn TextEmbedder>>,
    /// The shared CPU-offload budget the search-path query embed acquires a
    /// permit from, shared with the writer offload and the read pool.
    offload_permits: Arc<Semaphore>,
    /// The deadline bounding the off-reactor search-path query embed before it
    /// degrades to keyword order, mirroring the commit-path offload deadline.
    offload_deadline: Duration,
    /// The per-batch archival event cap.
    archive_batch_rows: usize,
}

impl SqliteStore {
    /// Opens a store, loading the configured local embedder when present.
    ///
    /// # Parameters
    /// - `config`: the construction parameters.
    ///
    /// # Returns
    /// A ready store implementing [`Store`].
    ///
    /// # Errors
    /// Returns [`StoreError::Sqlite`] if the schema bootstrap fails or
    /// [`StoreError::Io`] if the spill directory cannot be created.
    pub fn open(config: StoreConfig) -> Result<Self, StoreError> {
        let embedder = load_embedder(&EmbedderConfig::new(config.model_dir.clone()));

        Self::open_with_embedder(config, embedder)
    }

    /// Opens a store with an explicit embedder seam (the injection point).
    ///
    /// # Parameters
    /// - `config`: the construction parameters.
    /// - `embedder`: the embedder to use, or `None` for keyword-only search.
    ///
    /// # Returns
    /// A ready store.
    ///
    /// # Errors
    /// Returns [`StoreError::Sqlite`] if the schema bootstrap or recovery fails,
    /// or [`StoreError::Io`] if the spill directory cannot be created.
    pub fn open_with_embedder(
        config: StoreConfig,
        embedder: Option<Arc<dyn TextEmbedder>>,
    ) -> Result<Self, StoreError> {
        vector::register_vector_extension();
        let StoreConfig {
            db_path,
            spill_dir,
            cold_path,
            model_dir: _,
            reader_count,
            writer: writer_config,
            archive_batch_rows,
            offload_permits,
        } = config;
        let offload_deadline = writer_config.offload_deadline;
        let offload_permits =
            offload_permits.unwrap_or_else(|| Arc::new(Semaphore::new(offload_concurrency())));
        let body_store = BodyStore::new(spill_dir)?;
        let conn = open_writer_connection(&db_path, &cold_path, &body_store)?;
        let vec_index: Arc<dyn VecIndex> = Arc::new(Vec0Index::new());
        let writer = start_writer(
            conn,
            &db_path,
            writer_config,
            &body_store,
            &vec_index,
            embedder.clone(),
            Arc::clone(&offload_permits),
        );
        let readers = ReadPool::open(db_path, reader_count, Arc::clone(&offload_permits))?;

        Ok(Self {
            writer,
            readers: Arc::new(readers),
            body_store,
            vec_index,
            embedder,
            offload_permits,
            offload_deadline,
            archive_batch_rows,
        })
    }

    /// Creates a task, returning its assigned id.
    ///
    /// A concrete extension beyond the [`agentspaces_core::Store`] seam: the
    /// gateway creates task branches and persists them here before committing
    /// their events.
    ///
    /// # Parameters
    /// - `spec`: the task columns.
    ///
    /// # Returns
    /// The new task id.
    ///
    /// # Errors
    /// Returns [`CoreError::Store`] if the insert fails.
    pub async fn create_task(&self, spec: NewTask) -> Result<TaskId, CoreError> {
        self.writer.create_task(spec).await.map_err(CoreError::from)
    }

    /// Reads and decompresses a stored body by id.
    ///
    /// # Parameters
    /// - `body_id`: the body row id.
    ///
    /// # Returns
    /// The raw body bytes.
    ///
    /// # Errors
    /// Returns [`CoreError::NotFound`] if absent or [`CoreError::Store`] if the
    /// read or decompression fails.
    pub async fn read_body(&self, body_id: i64) -> Result<Vec<u8>, CoreError> {
        self.readers
            .read_body(&self.body_store, body_id)
            .await
            .map_err(CoreError::from)
    }

    /// Drains the writer's staging buffer and stops the actor.
    ///
    /// # Errors
    /// Returns [`CoreError::Store`] if the actor already stopped.
    pub async fn shutdown(&self) -> Result<(), CoreError> {
        self.writer.shutdown().await.map_err(CoreError::from)
    }

    /// Runs FTS5 keyword search, re-ranking event hits by vector distance.
    ///
    /// The keyword sub-queries (tasks and events) are dispatched concurrently on
    /// the read pool so the composed latency is the maximum of the legs, not
    /// their sum. Vector re-ranking layers on top when an embedder is
    /// configured.
    ///
    /// # Parameters
    /// - `query`: the search request.
    ///
    /// # Returns
    /// Keyword-ranked hits, with event hits re-ordered by semantic distance when
    /// an embedder is configured.
    ///
    /// # Errors
    /// Returns [`StoreError::Sqlite`] if a query fails.
    async fn search_hybrid(&self, query: &SearchQuery) -> Result<SearchHits, StoreError> {
        let hits = self.readers.concurrent_search(query).await?;
        let Some(embedder) = &self.embedder else {
            return Ok(hits);
        };

        self.rerank(Arc::clone(embedder), query, hits).await
    }

    /// Re-ranks event hits by vector distance over the keyword candidate set.
    ///
    /// A failed embedding degrades to the keyword order rather than erroring, so
    /// search always returns results.
    ///
    /// # Parameters
    /// - `embedder`: the embedder producing the query vector, owned so the embed
    ///   can run on the blocking pool.
    /// - `query`: the search request.
    /// - `hits`: the keyword-ranked hits to re-rank.
    ///
    /// # Returns
    /// The hits with event entries re-ordered by ascending vector distance.
    ///
    /// # Errors
    /// Returns [`StoreError::Sqlite`] if the vector scan fails.
    async fn rerank(
        &self,
        embedder: Arc<dyn TextEmbedder>,
        query: &SearchQuery,
        hits: SearchHits,
    ) -> Result<SearchHits, StoreError> {
        let query_vec = embed_query(
            embedder,
            Arc::clone(&self.offload_permits),
            self.offload_deadline,
            query.text.clone(),
        )
        .await;
        let Some(query_vec) = query_vec else {
            return Ok(hits);
        };
        let seqs = event_seqs(&hits);
        if seqs.is_empty() {
            return Ok(hits);
        }

        let ranked = self
            .readers
            .vector_knn(Arc::clone(&self.vec_index), &query_vec, &seqs, seqs.len())
            .await?;

        Ok(reorder_by_vector(hits, &ranked))
    }

    /// Sweeps idle tasks to cold storage in bounded batches, honoring `ct`.
    ///
    /// # Parameters
    /// - `older_than`: tasks idle longer than this are archived.
    /// - `ct`: cancellation token checked between batches.
    ///
    /// # Returns
    /// The aggregate move counts across every batch.
    ///
    /// # Errors
    /// Returns [`StoreError::Cancelled`] if cancelled mid-sweep or the batch
    /// error the writer produced.
    async fn run_archive(
        &self,
        older_than: Duration,
        ct: CancelToken,
    ) -> Result<ArchiveReport, StoreError> {
        let before = idle_cutoff(older_than);
        let mut report = ArchiveReport::default();

        loop {
            if ct.is_cancelled() {
                return Err(StoreError::Cancelled);
            }

            let outcome = self
                .writer
                .archive_batch(before, self.archive_batch_rows)
                .await?;
            accumulate(&mut report, outcome);

            if outcome.events_moved == 0 && outcome.tasks_archived == 0 {
                self.reclaim_if_swept(&report).await;

                return Ok(report);
            }

            tokio::task::yield_now().await;
        }
    }

    /// Reclaims freed pages and optimizes the index off the hot path when a
    /// sweep actually moved work, best-effort.
    ///
    /// Skips a no-op sweep, and a reclaim failure is logged rather than failing
    /// the sweep — reclamation is maintenance, not a durability guarantee.
    ///
    /// # Parameters
    /// - `report`: the completed sweep's aggregate counts.
    async fn reclaim_if_swept(&self, report: &ArchiveReport) {
        if report.events_moved == 0 && report.tasks_archived == 0 {
            return;
        }

        if let Err(error) = self.writer.reclaim().await {
            // not-coverable: reclaim runs FTS5 'optimize' + incremental_vacuum +
            // wal_checkpoint, none of which fail deterministically without a
            // rusqlite fault seam.
            tracing::warn!(target: "store::archivist", error = %error, "post-sweep reclaim skipped");
        }
    }
}

#[async_trait]
impl EventStore for SqliteStore {
    async fn commit(&self, cmd: WriteCmd) -> Result<Seq, CoreError> {
        self.writer.persist(cmd).await.map_err(CoreError::from)
    }

    async fn feed_page(
        &self,
        task: TaskId,
        before: Option<Seq>,
        limit: u16,
    ) -> Result<Vec<Event>, CoreError> {
        self.readers
            .feed_page(task.0, before.map(|seq| seq.0), limit)
            .await
            .map_err(CoreError::from)
    }

    async fn facet_counts(&self, filter: &FeedFilter) -> Result<FacetCounts, CoreError> {
        self.readers
            .facet_counts(filter)
            .await
            .map_err(CoreError::from)
    }

    async fn search(&self, query: &SearchQuery) -> Result<SearchHits, CoreError> {
        self.search_hybrid(query).await.map_err(CoreError::from)
    }

    async fn backfill_since(&self, after_seq: Seq, limit: u32) -> Result<Vec<Event>, CoreError> {
        self.readers
            .backfill_since(after_seq.0, limit)
            .await
            .map_err(CoreError::from)
    }
}

#[async_trait]
impl PrefStore for SqliteStore {
    async fn get_pref(&self, key: &str) -> Result<Option<String>, CoreError> {
        self.readers.get_pref(key).await.map_err(CoreError::from)
    }

    async fn put_pref(&self, key: &str, val: &str) -> Result<(), CoreError> {
        self.writer
            .put_pref(key.to_owned(), val.to_owned())
            .await
            .map_err(CoreError::from)
    }
}

#[async_trait]
impl Archiver for SqliteStore {
    async fn archive_idle(
        &self,
        older_than: Duration,
        ct: CancelToken,
    ) -> Result<ArchiveReport, CoreError> {
        self.run_archive(older_than, ct)
            .await
            .map_err(CoreError::from)
    }
}

/// Opens the writable connection, bootstraps the schema, and recovers archival.
///
/// # Parameters
/// - `db_path`: the hot database file to open.
/// - `cold_path`: the cold-archive database to attach.
/// - `body_store`: the sidecar store for archival recovery.
///
/// # Returns
/// The bootstrapped, cold-attached, recovered writable connection.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the open, bootstrap, attach, or recovery
/// fails, or [`StoreError::Io`] if a sidecar reconciliation fails.
fn open_writer_connection(
    db_path: &Path,
    cold_path: &Path,
    body_store: &BodyStore,
) -> Result<Connection, StoreError> {
    let mut conn = Connection::open(db_path)?;
    schema::bootstrap_writer(&conn)?;
    archivist::bootstrap_cold(&conn, cold_path)?;
    body_store.startup_gc(&conn)?;
    archivist::recover(&mut conn, body_store)?;

    Ok(conn)
}

/// Starts the writer actor over the prepared connection and seams.
///
/// # Parameters
/// - `conn`: the prepared writable connection.
/// - `db_path`: the hot database path recorded for the byte watermark.
/// - `writer_config`: the writer-actor tuning.
/// - `body_store`: the sidecar store shared with the offloader.
/// - `vec_index`: the vector index events embed into.
/// - `embedder`: the optional embedder for commit-time vector indexing.
/// - `offload_permits`: the shared CPU-offload budget the writer offload draws
///   from, shared with the read pool and the search query embed.
///
/// # Returns
/// The writer handle.
fn start_writer(
    conn: Connection,
    db_path: &Path,
    writer_config: WriterConfig,
    body_store: &BodyStore,
    vec_index: &Arc<dyn VecIndex>,
    embedder: Option<Arc<dyn TextEmbedder>>,
    offload_permits: Arc<Semaphore>,
) -> WriterHandle {
    let offloader: Arc<dyn Offloader> = Arc::new(CodecOffloader::new(body_store.clone()));
    let setup = WriterSetup {
        conn,
        db_path: Some(db_path.to_path_buf()),
        body_store: body_store.clone(),
        offloader,
        embedder,
        vec_index: Arc::clone(vec_index),
        offload_permits: Some(offload_permits),
        config: writer_config,
    };

    spawn_writer(setup)
}

/// Embeds the query text off the reactor under one CPU-offload permit, degrading
/// to keyword order on any failure or timeout.
///
/// Runs the synchronous embedder on `spawn_blocking` — the symmetric twin of the
/// commit-path embed offload — so ONNX inference never occupies a reactor worker,
/// and holds one permit from the shared CPU-offload budget so a concurrent search
/// embed never oversubscribes the cores the reactor and writer need. A failure,
/// panic, or timeout degrades that query to keyword order rather than erroring,
/// so search always returns results; the deadline also bounds how long a wedged
/// embed can hold a shared permit.
///
/// # Parameters
/// - `embedder`: the embedder producing the vector, owned for the blocking task.
/// - `permits`: the shared CPU-offload budget; one permit is held for the embed.
/// - `deadline`: the maximum time to wait before degrading to keyword order.
/// - `text`: the query text.
///
/// # Returns
/// The query vector, or `None` when embedding produced no vector, failed, or
/// timed out.
async fn embed_query(
    embedder: Arc<dyn TextEmbedder>,
    permits: Arc<Semaphore>,
    deadline: Duration,
    text: String,
) -> Option<Vec<f32>> {
    let _permit = permits.acquire_owned().await.ok();
    let task = tokio::task::spawn_blocking(move || embedder.embed(&[text]));

    match tokio::time::timeout(deadline, task).await {
        Ok(Ok(Ok(vectors))) => vectors.into_iter().next(),
        Ok(Ok(Err(error))) => degrade_query_embed(&error.to_string()),
        Ok(Err(error)) => degrade_query_embed(&error.to_string()),
        Err(_elapsed) => degrade_query_embed("query embed timed out"),
    }
}

/// Logs a query-embed failure and degrades that search to keyword order.
///
/// # Parameters
/// - `cause`: the rendered failure cause.
///
/// # Returns
/// `None`, always — the absence of a query vector keeps the keyword order.
fn degrade_query_embed(cause: &str) -> Option<Vec<f32>> {
    tracing::warn!(target: "store::search", cause, "query embed skipped; keyword order kept");

    None
}

/// Collects the event-hit seqs from a keyword result, in keyword order.
///
/// # Parameters
/// - `hits`: the keyword-ranked hits.
///
/// # Returns
/// The seqs of the event hits.
fn event_seqs(hits: &SearchHits) -> Vec<i64> {
    hits.hits
        .iter()
        .filter_map(|hit| hit.seq.map(|seq| seq.0))
        .collect()
}

/// Re-orders a result so task hits keep keyword order and events sort by distance.
///
/// # Parameters
/// - `hits`: the keyword-ranked hits.
/// - `ranked`: the vector hits over the event candidate set.
///
/// # Returns
/// Task hits first (keyword order), then event hits ascending by vector distance
/// (unranked events last, keyword order preserved among equals).
fn reorder_by_vector(hits: SearchHits, ranked: &[VecHit]) -> SearchHits {
    let distances: HashMap<i64, f64> = ranked.iter().map(|hit| (hit.seq, hit.distance)).collect();
    let (mut events, tasks): (Vec<SearchHit>, Vec<SearchHit>) =
        hits.hits.into_iter().partition(|hit| hit.seq.is_some());
    events.sort_by(|left, right| {
        distance_of(&distances, left).total_cmp(&distance_of(&distances, right))
    });

    let mut reordered = tasks;
    reordered.extend(events);

    SearchHits {
        hits: reordered,
        has_more: hits.has_more,
    }
}

/// Returns a hit's vector distance, or a sentinel sinking unranked hits last.
///
/// # Parameters
/// - `distances`: the per-seq distances from the vector scan.
/// - `hit`: the hit to look up.
///
/// # Returns
/// The hit's distance, or [`f64::MAX`] when it has no vector.
fn distance_of(distances: &HashMap<i64, f64>, hit: &SearchHit) -> f64 {
    hit.seq
        .and_then(|seq| distances.get(&seq.0).copied())
        .unwrap_or(f64::MAX)
}

/// Computes the idle cutoff timestamp `older_than` before now.
///
/// # Parameters
/// - `older_than`: how long a task must be idle to archive.
///
/// # Returns
/// The cutoff in microseconds since the Unix epoch, saturating at zero.
fn idle_cutoff(older_than: Duration) -> i64 {
    let span = i64::try_from(older_than.as_micros()).unwrap_or(i64::MAX);

    now_micros().saturating_sub(span)
}

/// Returns the current time in microseconds since the Unix epoch.
///
/// # Returns
/// The current epoch microseconds, or `0` if the clock is before the epoch.
fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_micros()).unwrap_or(i64::MAX)
        })
}

/// Folds one batch outcome into the running archive report.
///
/// # Parameters
/// - `report`: the running aggregate.
/// - `outcome`: the latest batch's counts.
fn accumulate(report: &mut ArchiveReport, outcome: ArchiveBatchOutcome) {
    report.tasks_archived += outcome.tasks_archived;
    report.events_moved += outcome.events_moved;
    report.bodies_pruned += outcome.bodies_pruned;
    report.bytes_reclaimed += outcome.bytes_reclaimed;
}

#[cfg(test)]
mod tests {
    use super::{SqliteStore, StoreConfig};
    use crate::TextEmbedder;
    use crate::error::StoreError;
    use crate::schema::EMBEDDING_DIM;
    use crate::writer::{NewTask, WriterConfig};
    use agentspaces_core::{
        ArchiveReport, Archiver, CancelToken, Card, CardStatus, EventKind, EventStore, FeedFilter,
        PrefStore, SearchKind, SearchQuery, Seq, StateId, StreamId, TaskId, WorkflowId, WriteCmd,
    };
    use rusqlite::Connection;
    use std::sync::Arc;
    use std::time::Duration;
    use tempfile::TempDir;

    /// A deterministic embedder mapping each text's first byte to one axis.
    struct AxisEmbedder;

    impl TextEmbedder for AxisEmbedder {
        fn dimension(&self) -> usize {
            EMBEDDING_DIM
        }

        fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, StoreError> {
            let dimension = self.dimension();

            Ok(texts
                .iter()
                .map(|text| axis_vector(text, dimension))
                .collect())
        }
    }

    /// Builds a one-hot embedding keyed to the text's first byte modulo `dimension`.
    fn axis_vector(text: &str, dimension: usize) -> Vec<f32> {
        let mut vector = vec![0.0_f32; dimension];
        let axis = usize::from(text.as_bytes().first().copied().unwrap_or(0)) % dimension;
        vector[axis] = 1.0;

        vector
    }

    /// Builds a store config rooted at a hot database with a generous offload deadline.
    fn config(dir: &TempDir) -> StoreConfig {
        let mut config = StoreConfig::new(dir.path().join("hot.db"));
        config.writer = WriterConfig {
            offload_deadline: Duration::from_millis(200),
            ..WriterConfig::default()
        };

        config
    }

    /// Builds a `dev`/`design` task spec with one tag and autopilot on.
    fn new_task() -> NewTask {
        NewTask {
            title: "pagination".to_owned(),
            tags: vec!["api".to_owned()],
            autopilot: true,
            workflow: "dev".to_owned(),
            state: "design".to_owned(),
            updated_micros: 0,
        }
    }

    /// Builds a completed `AgentText` command on stream 0 of task 1.
    fn comment(title: &str, body: Option<Vec<u8>>) -> WriteCmd {
        WriteCmd {
            task: TaskId(1),
            stream_id: StreamId(0),
            parent_stream: None,
            stream_seq: 0,
            ts_micros: 0,
            card: Card {
                kind: EventKind::AgentText,
                title: title.to_owned(),
                summary: None,
                tool: None,
                status: CardStatus::Completed,
                raw: Vec::new(),
            },
            body,
        }
    }

    /// Builds a task spec with an explicit last-activity timestamp, so a test can
    /// control which tasks an idle sweep selects.
    fn idle_task_at(updated_micros: i64) -> NewTask {
        NewTask {
            title: "shared-body".to_owned(),
            tags: vec!["api".to_owned()],
            autopilot: true,
            workflow: "dev".to_owned(),
            state: "design".to_owned(),
            updated_micros,
        }
    }

    /// Builds an event command for an explicit task, carrying `body`.
    fn body_comment(task: TaskId, title: &str, body: Vec<u8>) -> WriteCmd {
        WriteCmd {
            task,
            stream_id: StreamId(0),
            parent_stream: None,
            stream_seq: 0,
            ts_micros: 0,
            card: Card {
                kind: EventKind::AgentText,
                title: title.to_owned(),
                summary: None,
                tool: None,
                status: CardStatus::Completed,
                raw: Vec::new(),
            },
            body: Some(body),
        }
    }

    /// Counts the `bodies` rows through an independent read connection, so an
    /// assertion observes the committed refcount state directly.
    fn count_bodies(db_path: &std::path::Path) -> Result<i64, Box<dyn std::error::Error>> {
        let conn = Connection::open(db_path)?;
        let count = conn.query_row("SELECT count(*) FROM bodies", [], |row| row.get(0))?;

        Ok(count)
    }

    /// Reads the refcount of the single surviving `bodies` row.
    fn only_body_refcount(db_path: &std::path::Path) -> Result<i64, Box<dyn std::error::Error>> {
        let conn = Connection::open(db_path)?;
        let refcount = conn.query_row("SELECT refcount FROM bodies", [], |row| row.get(0))?;

        Ok(refcount)
    }

    /// Opens a keyword-only store with one created task.
    async fn open_keyword(dir: &TempDir) -> Result<SqliteStore, Box<dyn std::error::Error>> {
        let store = SqliteStore::open(config(dir))?;
        store.create_task(new_task()).await?;

        Ok(store)
    }

    /// Opens a store and commits one body shared (via global content-hash dedup)
    /// by an event in two tasks, so the body's refcount is 2. Task 1 is
    /// epoch-idle; task 2's idleness is the caller's `task2_updated`, letting a
    /// test choose whether a sweep archives one task or both.
    async fn store_with_shared_body(
        dir: &TempDir,
        task2_updated: i64,
    ) -> Result<(SqliteStore, Vec<u8>), Box<dyn std::error::Error>> {
        let store = SqliteStore::open(config(dir))?;
        let shared = b"a body shared by two tasks".to_vec();
        store.create_task(idle_task_at(0)).await?;
        store.create_task(idle_task_at(task2_updated)).await?;
        store
            .commit(body_comment(TaskId(1), "from one", shared.clone()))
            .await?;
        store
            .commit(body_comment(TaskId(2), "from two", shared.clone()))
            .await?;

        Ok((store, shared))
    }

    #[tokio::test]
    async fn open_with_an_absent_model_uses_keyword_search() {
        let dir = TempDir::new().unwrap();

        let store = SqliteStore::open(config(&dir)).unwrap();

        store.create_task(new_task()).await.unwrap();
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn commit_then_feed_page_round_trips_an_event() {
        let dir = TempDir::new().unwrap();
        let store = open_keyword(&dir).await.unwrap();

        let seq = store
            .commit(comment("hello", Some(b"world".to_vec())))
            .await
            .unwrap();
        let page = store.feed_page(TaskId(1), None, 10).await.unwrap();

        assert_eq!(seq, Seq(1));
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].card.title, "hello");
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn backfill_since_returns_forward_gap_in_ascending_order() {
        let dir = TempDir::new().unwrap();
        let store = open_keyword(&dir).await.unwrap();
        store.commit(comment("first", None)).await.unwrap();
        store.commit(comment("second", None)).await.unwrap();
        store.commit(comment("third", None)).await.unwrap();

        let events = store.backfill_since(Seq(1), 10).await.unwrap();

        assert_eq!(events.len(), 2);
        assert_eq!(events[0].card.title, "second");
        assert_eq!(events[1].card.title, "third");
        assert!(events[0].seq < events[1].seq);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn backfill_since_excludes_the_cursor_event() {
        let dir = TempDir::new().unwrap();
        let store = open_keyword(&dir).await.unwrap();
        store.commit(comment("only", None)).await.unwrap();

        let events = store.backfill_since(Seq(1), 10).await.unwrap();

        assert!(events.is_empty());
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn backfill_since_caps_at_the_limit() {
        let dir = TempDir::new().unwrap();
        let store = open_keyword(&dir).await.unwrap();
        for idx in 0..5 {
            store
                .commit(comment(&format!("e{idx}"), None))
                .await
                .unwrap();
        }

        let events = store.backfill_since(Seq(0), 3).await.unwrap();

        assert_eq!(events.len(), 3);
        assert_eq!(events[0].seq, Seq(1));
        assert_eq!(events[2].seq, Seq(3));
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn prefs_round_trip_through_the_writer_and_read_pool() {
        let dir = TempDir::new().unwrap();
        let store = open_keyword(&dir).await.unwrap();

        store.put_pref("theme", "dark").await.unwrap();
        let value = store.get_pref("theme").await.unwrap();

        assert_eq!(value, Some("dark".to_owned()));
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn keyword_search_finds_a_committed_event() {
        let dir = TempDir::new().unwrap();
        let store = open_keyword(&dir).await.unwrap();
        store
            .commit(comment("keyset pagination", None))
            .await
            .unwrap();

        let query = SearchQuery {
            text: "pagination".to_owned(),
            kinds: vec![SearchKind::Event],
            limit: 10,
        };
        let hits = store.search(&query).await.unwrap();

        assert!(hits.hits.iter().any(|hit| hit.title == "keyset pagination"));
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn facet_counts_reflect_a_created_task() {
        let dir = TempDir::new().unwrap();
        let store = open_keyword(&dir).await.unwrap();

        let counts = store.facet_counts(&FeedFilter::default()).await.unwrap();

        assert_eq!(
            counts
                .workflows
                .iter()
                .find(|c| c.value == "dev")
                .map(|c| c.count),
            Some(1)
        );
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn read_body_returns_the_committed_payload() {
        let dir = TempDir::new().unwrap();
        let store = open_keyword(&dir).await.unwrap();
        store
            .commit(comment("with body", Some(b"payload".to_vec())))
            .await
            .unwrap();

        let page = store.feed_page(TaskId(1), None, 1).await.unwrap();
        let body_id = page[0].body_id.unwrap();
        let body = store.read_body(body_id).await.unwrap();

        assert_eq!(body, b"payload");
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn hybrid_search_keeps_every_event_hit_when_reranking() {
        let dir = TempDir::new().unwrap();
        let embedder: Arc<dyn TextEmbedder> = Arc::new(AxisEmbedder);
        let store = SqliteStore::open_with_embedder(config(&dir), Some(embedder)).unwrap();
        store.create_task(new_task()).await.unwrap();
        store.commit(comment("alpha", None)).await.unwrap();
        store.commit(comment("alpha beta", None)).await.unwrap();

        let query = SearchQuery {
            text: "alpha".to_owned(),
            kinds: vec![SearchKind::Event],
            limit: 10,
        };
        let hits = store.search(&query).await.unwrap();

        assert!(!hits.hits.is_empty());
        assert!(hits.hits.iter().all(|hit| hit.seq.is_some()));
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn archive_idle_sweeps_an_idle_task_to_cold() {
        let dir = TempDir::new().unwrap();
        let store = open_keyword(&dir).await.unwrap();
        store.commit(comment("old", None)).await.unwrap();

        let report = store
            .archive_idle(Duration::from_secs(0), CancelToken::new())
            .await
            .unwrap();
        let page = store.feed_page(TaskId(1), None, 10).await.unwrap();

        assert_eq!(report.events_moved, 1);
        assert!(page.is_empty());
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn archive_idle_honors_a_cancelled_token() {
        let dir = TempDir::new().unwrap();
        let store = open_keyword(&dir).await.unwrap();
        let token = CancelToken::new();
        token.cancel();

        let result = store.archive_idle(Duration::from_secs(0), token).await;

        assert!(result.is_err());
        store.shutdown().await.unwrap();
    }

    /// An embedder that always fails, to drive the degrade-to-keyword path.
    struct FailingEmbedder;

    impl TextEmbedder for FailingEmbedder {
        fn dimension(&self) -> usize {
            EMBEDDING_DIM
        }

        fn embed(&self, _texts: &[String]) -> Result<Vec<Vec<f32>>, StoreError> {
            Err(StoreError::EmbedderUnavailable(format!(
                "forced (dimension {})",
                self.dimension()
            )))
        }
    }

    /// A query embedder whose `embed` blocks past the deadline, driving the
    /// search-path query-embed timeout arm.
    struct SlowEmbedder;

    impl TextEmbedder for SlowEmbedder {
        fn dimension(&self) -> usize {
            EMBEDDING_DIM
        }

        fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, StoreError> {
            let dimension = self.dimension();
            std::thread::sleep(Duration::from_millis(400));

            Ok(texts.iter().map(|_| vec![0.0_f32; dimension]).collect())
        }
    }

    /// A query embedder whose `embed` panics, driving the search-path query-embed
    /// join-error arm.
    struct PanickingEmbedder;

    impl TextEmbedder for PanickingEmbedder {
        fn dimension(&self) -> usize {
            EMBEDDING_DIM
        }

        fn embed(&self, _texts: &[String]) -> Result<Vec<Vec<f32>>, StoreError> {
            panic!("forced embed panic (dimension {})", self.dimension())
        }
    }

    /// Builds a task spec for the given workflow, state, and autopilot flag.
    fn task_spec(workflow: &str, state: &str, autopilot: bool) -> NewTask {
        NewTask {
            title: format!("{workflow}-{state}"),
            tags: vec!["api".to_owned(), "backend".to_owned()],
            autopilot,
            workflow: workflow.to_owned(),
            state: state.to_owned(),
            updated_micros: 0,
        }
    }

    #[tokio::test]
    async fn large_body_spills_and_reads_back() {
        let dir = TempDir::new().unwrap();
        let store = open_keyword(&dir).await.unwrap();
        let big = vec![7_u8; 300 * 1024];

        store
            .commit(comment("large", Some(big.clone())))
            .await
            .unwrap();
        let page = store.feed_page(TaskId(1), None, 1).await.unwrap();
        let body = store.read_body(page[0].body_id.unwrap()).await.unwrap();

        assert_eq!(body, big);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn duplicate_bodies_dedupe_to_one_row() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("hot.db");
        let store = open_keyword(&dir).await.unwrap();

        let first = store
            .commit(comment("a", Some(b"shared".to_vec())))
            .await
            .unwrap();
        let second = store
            .commit(comment("b", Some(b"shared".to_vec())))
            .await
            .unwrap();

        assert_ne!(first, second);
        assert_eq!(count_bodies(&db_path).unwrap(), 1);
        assert_eq!(only_body_refcount(&db_path).unwrap(), 2);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_shared_body_survives_while_a_second_task_still_refers_to_it() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("hot.db");
        let now = super::now_micros();
        let (store, shared) = store_with_shared_body(&dir, now - 1).await.unwrap();

        let report = store
            .archive_idle(Duration::from_hours(1), CancelToken::new())
            .await
            .unwrap();

        assert_eq!(report.tasks_archived, 1);
        assert_eq!(report.bodies_pruned, 0);
        assert_eq!(count_bodies(&db_path).unwrap(), 1);
        assert_eq!(only_body_refcount(&db_path).unwrap(), 1);
        let page = store.feed_page(TaskId(2), None, 10).await.unwrap();
        let surviving = store.read_body(page[0].body_id.unwrap()).await.unwrap();
        assert_eq!(surviving, shared);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_shared_body_is_pruned_once_every_referring_task_archives() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("hot.db");
        let (store, _shared) = store_with_shared_body(&dir, 0).await.unwrap();

        let report = store
            .archive_idle(Duration::from_secs(0), CancelToken::new())
            .await
            .unwrap();

        assert_eq!(report.tasks_archived, 2);
        assert_eq!(report.bodies_pruned, 1);
        assert_eq!(count_bodies(&db_path).unwrap(), 0);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn archival_prunes_inline_and_spill_bodies() {
        let dir = TempDir::new().unwrap();
        let store = open_keyword(&dir).await.unwrap();
        store
            .commit(comment("inline", Some(b"small".to_vec())))
            .await
            .unwrap();
        store
            .commit(comment("spill", Some(vec![3_u8; 300 * 1024])))
            .await
            .unwrap();

        let report = store
            .archive_idle(Duration::from_secs(0), CancelToken::new())
            .await
            .unwrap();

        assert_eq!(report.events_moved, 2);
        assert_eq!(report.bodies_pruned, 2);
        assert!(report.bytes_reclaimed > 0);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn archival_runs_in_multiple_bounded_batches() {
        let dir = TempDir::new().unwrap();
        let mut configured = config(&dir);
        configured.archive_batch_rows = 2;
        let store = SqliteStore::open(configured).unwrap();
        store.create_task(new_task()).await.unwrap();
        for index in 0..5 {
            store
                .commit(comment(&format!("e{index}"), None))
                .await
                .unwrap();
        }

        let report = store
            .archive_idle(Duration::from_secs(0), CancelToken::new())
            .await
            .unwrap();

        assert_eq!(report.events_moved, 5);
        assert_eq!(report.tasks_archived, 1);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn archival_demotes_a_task_with_no_events() {
        let dir = TempDir::new().unwrap();
        let store = open_keyword(&dir).await.unwrap();

        let report = store
            .archive_idle(Duration::from_secs(0), CancelToken::new())
            .await
            .unwrap();

        assert_eq!(report.tasks_archived, 1);
        assert_eq!(report.events_moved, 0);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn facet_counts_apply_workflow_state_and_autopilot_filters() {
        let dir = TempDir::new().unwrap();
        let store = SqliteStore::open(config(&dir)).unwrap();
        store
            .create_task(task_spec("dev", "design", true))
            .await
            .unwrap();
        store
            .create_task(task_spec("dev", "ship", false))
            .await
            .unwrap();
        store
            .create_task(task_spec("ops", "design", true))
            .await
            .unwrap();
        let filter = FeedFilter {
            workflow: Some(WorkflowId::from("dev")),
            state: Some(StateId::from("design")),
            tags: vec!["api".to_owned()],
            autopilot: Some(true),
        };

        let counts = store.facet_counts(&filter).await.unwrap();

        assert_eq!(
            counts
                .workflows
                .iter()
                .find(|c| c.value == "dev")
                .map(|c| c.count),
            Some(1)
        );
        assert!(counts.workflows.iter().all(|c| c.value != "ops"));
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn search_with_a_failing_embedder_keeps_keyword_order() {
        let dir = TempDir::new().unwrap();
        let embedder: Arc<dyn TextEmbedder> = Arc::new(FailingEmbedder);
        let store = SqliteStore::open_with_embedder(config(&dir), Some(embedder)).unwrap();
        store.create_task(new_task()).await.unwrap();
        store
            .commit(comment("keyset pagination", None))
            .await
            .unwrap();
        let query = SearchQuery {
            text: "pagination".to_owned(),
            kinds: vec![SearchKind::Event],
            limit: 10,
        };

        let hits = store.search(&query).await.unwrap();

        assert_eq!(hits.hits.len(), 1);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn search_with_a_slow_embedder_times_out_and_keeps_keyword_order() {
        let dir = TempDir::new().unwrap();
        let embedder: Arc<dyn TextEmbedder> = Arc::new(SlowEmbedder);
        let store = SqliteStore::open_with_embedder(config(&dir), Some(embedder)).unwrap();
        store.create_task(new_task()).await.unwrap();
        store
            .commit(comment("keyset pagination", None))
            .await
            .unwrap();
        let query = SearchQuery {
            text: "pagination".to_owned(),
            kinds: vec![SearchKind::Event],
            limit: 10,
        };

        let hits = store.search(&query).await.unwrap();

        assert_eq!(hits.hits.len(), 1);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn search_with_a_panicking_embedder_keeps_keyword_order() {
        let dir = TempDir::new().unwrap();
        let embedder: Arc<dyn TextEmbedder> = Arc::new(PanickingEmbedder);
        let store = SqliteStore::open_with_embedder(config(&dir), Some(embedder)).unwrap();
        store.create_task(new_task()).await.unwrap();
        store
            .commit(comment("keyset pagination", None))
            .await
            .unwrap();
        let query = SearchQuery {
            text: "pagination".to_owned(),
            kinds: vec![SearchKind::Event],
            limit: 10,
        };

        let hits = store.search(&query).await.unwrap();

        assert_eq!(hits.hits.len(), 1);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn archive_idle_with_no_idle_task_skips_reclaim() {
        let dir = TempDir::new().unwrap();
        let store = SqliteStore::open(config(&dir)).unwrap();

        // No task exists, so the sweep finds nothing and the all-zero report
        // drives the reclaim_if_swept early return (no post-sweep reclaim runs).
        let report = store
            .archive_idle(Duration::from_secs(0), CancelToken::new())
            .await
            .unwrap();

        assert_eq!(report, ArchiveReport::default());
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn task_only_search_with_embedder_skips_vector_rerank() {
        let dir = TempDir::new().unwrap();
        let embedder: Arc<dyn TextEmbedder> = Arc::new(AxisEmbedder);
        let store = SqliteStore::open_with_embedder(config(&dir), Some(embedder)).unwrap();
        store.create_task(new_task()).await.unwrap();
        let query = SearchQuery {
            text: "pagination".to_owned(),
            kinds: vec![SearchKind::Task],
            limit: 10,
        };

        let hits = store.search(&query).await.unwrap();

        assert!(hits.hits.iter().all(|hit| hit.seq.is_none()));
        store.shutdown().await.unwrap();
    }
}
