//! The single-writer actor: the one task that owns the writable connection.
//!
//! Every durable mutation — event commits, task creation, preference writes, and
//! archival batches — funnels through one actor over a bounded channel, so the
//! sole writable [`Connection`] is never shared. The global `seq` is assigned by
//! `SQLite` `AUTOINCREMENT` at the moment the actor INSERTs an event, in dequeue
//! order, so neither compression nor hashing can reorder it and no un-dequeued
//! producer can hold a committable seq — the property that makes the bounded
//! channel deadlock-free.
//!
//! # Liveness
//! Event bodies are offloaded (compress + content-hash) off the actor with a
//! per-entry deadline. A bounded, dequeue-ordered staging buffer holds events
//! until their offload resolves; on timeout or failure the entry fails forward —
//! the event commits with no body and a `Failed` status — so one stuck offload
//! never halts durable persistence for every other session. The staging
//! high-watermark plus the bounded channel propagate backpressure to producers.

use std::collections::VecDeque;
use std::fs;
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use agentspaces_core::{Card, CardStatus, Seq, StreamId, TaskId, WriteCmd};
use rusqlite::{Connection, ErrorCode, Savepoint, Transaction, params};
use tokio::sync::{Semaphore, mpsc, oneshot};

use crate::archivist::{self, ArchiveBatchOutcome};
use crate::bodies::{self, BodyStore, Codec};
use crate::embed::TextEmbedder;
use crate::error::StoreError;
use crate::fts::{self, EventIndexText};
use crate::schema;
use crate::vector::VecIndex;

/// The maximum searchable-text length indexed and embedded per event.
///
/// Bounds the FTS5 and embedding work for a pathologically large body; the feed
/// still serves the full body from the `bodies` table — this caps only the index.
const SEARCH_TEXT_CAP: usize = 64 * 1024;

/// The default hot-database byte watermark: the guard is ON by default with a
/// coarse runaway/disk-exhaustion backstop, complementing (not replacing) the
/// hot/cold archival that bounds the active working set. An archival-bounded
/// hot set never approaches 8 GiB, so this trips only on genuine runaway (e.g.
/// a checkpoint-starved `-wal`); it is tunable via [`WriterConfig::max_db_bytes`]
/// (set to `None` to disable).
const DEFAULT_MAX_DB_BYTES: u64 = 8 * 1024 * 1024 * 1024;

/// Tuning knobs for the writer actor.
///
/// # Invariants
/// `channel_capacity` and `staging_max` are both non-zero; together they bound
/// the in-flight write backlog. `offload_deadline` bounds how long the commit
/// gate waits on one body's offload before failing forward.
#[derive(Clone, Debug)]
pub struct WriterConfig {
    /// Bounded command-channel capacity; the first backpressure stage.
    pub channel_capacity: usize,
    /// Staging-buffer high-watermark; the actor stops dequeuing at this depth.
    pub staging_max: usize,
    /// Group-commit tick; the actor drains the ready prefix at least this often.
    pub group_commit_interval: Duration,
    /// Per-entry offload deadline before fail-forward.
    pub offload_deadline: Duration,
    /// Hot-database byte watermark (main + `-wal` + `-shm`); commits past it are
    /// refused with [`StoreError::DiskFull`]. `Some` by default (see
    /// [`DEFAULT_MAX_DB_BYTES`]); `None` disables the guard.
    pub max_db_bytes: Option<u64>,
}

impl Default for WriterConfig {
    fn default() -> Self {
        Self {
            channel_capacity: 1024,
            staging_max: 256,
            group_commit_interval: Duration::from_millis(10),
            offload_deadline: Duration::from_secs(5),
            max_db_bytes: Some(DEFAULT_MAX_DB_BYTES),
        }
    }
}

/// A task-creation request carrying the columns the `tasks` row needs.
///
/// # Invariants
/// `updated_micros` is the task's last-activity timestamp in microseconds since
/// the Unix epoch; the archivist compares it against the idle cutoff.
#[derive(Clone, Debug)]
pub struct NewTask {
    /// Human-readable title, indexed into `tasks_fts`.
    pub title: String,
    /// Free-form filter tags.
    pub tags: Vec<String>,
    /// Whether provider permission requests auto-approve.
    pub autopilot: bool,
    /// The workflow id this task runs.
    pub workflow: String,
    /// The workflow state id this task currently occupies.
    pub state: String,
    /// Last-activity timestamp in microseconds since the Unix epoch.
    pub updated_micros: i64,
}

/// The stored form of a body after offload: its content address plus bytes.
///
/// # Invariants
/// `inline` is `Some` for [`Codec::Zstd`] / [`Codec::Raw`] and `None` for
/// [`Codec::ZstdSpill`], whose bytes already live in a fsynced sidecar.
#[derive(Clone, Debug)]
pub struct StoredBody {
    /// The blake3-truncated content address.
    pub hash: [u8; bodies::HASH_BYTES],
    /// How the bytes are encoded.
    pub codec: Codec,
    /// The original uncompressed length.
    pub size_raw: usize,
    /// Inline bytes for non-spill codecs; `None` once spilled to a sidecar.
    pub inline: Option<Vec<u8>>,
}

/// The off-actor body codec: size-gated hashing, compression, and spill.
///
/// Implementations run on a thread the actor does not block on, so a large-body
/// hash never stalls the commit loop. The seam lets a test substitute a slow or
/// failing offloader to exercise the fail-forward path.
#[async_trait::async_trait]
pub trait Offloader: Send + Sync {
    /// Encodes one raw body into its stored form.
    ///
    /// # Parameters
    /// - `body`: the raw body bytes (may be empty).
    ///
    /// # Returns
    /// The content-addressed stored form.
    ///
    /// # Errors
    /// Returns [`StoreError::Io`] if compression or the spill write fails, or
    /// [`StoreError::Join`] if the offload worker panics.
    async fn process(&self, body: Vec<u8>) -> Result<StoredBody, StoreError>;
}

/// The shipped offloader: size-gated blake3 + zstd, spilling large bodies.
///
/// # Invariants
/// Bodies at or below [`bodies::BODY_SPILL_THRESHOLD`] return inline; larger
/// bodies are written to a fsynced sidecar before the row commits.
#[derive(Clone, Debug)]
pub struct CodecOffloader {
    /// The sidecar store spilled bodies are written to.
    spill: BodyStore,
}

impl CodecOffloader {
    /// Creates an offloader writing spills into `spill`.
    ///
    /// # Parameters
    /// - `spill`: the sidecar store for bodies past the spill threshold.
    #[must_use]
    pub fn new(spill: BodyStore) -> Self {
        Self { spill }
    }
}

#[async_trait::async_trait]
impl Offloader for CodecOffloader {
    async fn process(&self, body: Vec<u8>) -> Result<StoredBody, StoreError> {
        let spill = self.spill.clone();

        tokio::task::spawn_blocking(move || encode_body(&spill, &body)).await?
    }
}

/// Encodes a body off the actor thread, spilling when it exceeds the threshold.
///
/// # Parameters
/// - `spill`: the sidecar store for spilled bodies.
/// - `body`: the raw body bytes.
///
/// # Returns
/// The stored form: inline for small bodies, a written sidecar for large ones.
///
/// # Errors
/// Returns [`StoreError::Io`] if compression or the sidecar write fails.
fn encode_body(spill: &BodyStore, body: &[u8]) -> Result<StoredBody, StoreError> {
    let hash = bodies::content_hash(body);
    let size_raw = body.len();
    let compressed = bodies::compress(body)?;

    if size_raw > bodies::BODY_SPILL_THRESHOLD {
        spill.write_spill(&hash, &compressed)?;

        return Ok(StoredBody {
            hash,
            codec: Codec::ZstdSpill,
            size_raw,
            inline: None,
        });
    }

    Ok(StoredBody {
        hash,
        codec: Codec::Zstd,
        size_raw,
        inline: Some(compressed),
    })
}

/// The off-reactor outcome of one event's body codec work.
enum BodyOutcome {
    /// The event carried no body.
    Absent,
    /// The body offload timed out or failed — the event fails forward.
    Failed,
    /// The body was content-addressed, compressed, and (if large) spilled.
    Stored(StoredBody),
}

/// The combined off-reactor result for one staged event.
///
/// Both the body codec and the embedding run off the async reactor under one
/// CPU-offload permit, so neither stalls a runtime worker; the writer applies
/// the result to its staged entry on completion.
///
/// # Invariants
/// `embedding` is `Some` only when an embedder is configured and inference
/// succeeded; a failed embedding degrades to keyword-only, never failing the
/// event.
struct Offloaded {
    /// The body codec outcome.
    body: BodyOutcome,
    /// The event embedding, when produced.
    embedding: Option<Vec<f32>>,
}

/// One event's pending embedding work: the embedder paired with its text.
///
/// Pairs the two so [`compute_embedding`] takes a single `Option` — present iff
/// an embedder is configured — instead of two separately-nullable arguments
/// whose `None` branches could diverge (the embedder is checked, but the text is
/// then unconditionally present, leaving a dead second guard).
struct EmbedJob {
    /// The embedder producing the vector, owned for the blocking task.
    embedder: Arc<dyn TextEmbedder>,
    /// The capped text to embed.
    text: String,
}

/// A staged event awaiting its off-reactor work before it can commit.
struct StagingEntry {
    /// Correlates an offload completion back to this entry.
    id: u64,
    /// The owning task.
    task: TaskId,
    /// The stream this event belongs to.
    stream_id: StreamId,
    /// The parent stream, when this is a subagent stream.
    parent_stream: Option<StreamId>,
    /// The event timestamp in microseconds since the Unix epoch.
    ts_micros: i64,
    /// The normalized card; its status flips to `Failed` on fail-forward.
    card: Card,
    /// The capped searchable text indexed into FTS5.
    text: String,
    /// Whether this entry is still waiting on an outstanding offload.
    awaiting_offload: bool,
    /// The resolved body artifact, once its offload completes.
    body_artifact: Option<StoredBody>,
    /// The resolved embedding, once its offload completes (best-effort).
    embedding: Option<Vec<f32>>,
    /// Whether the body offload failed forward (commit with no body, `Failed`).
    failed: bool,
    /// Replies the assigned global seq to the caller.
    reply: oneshot::Sender<Result<Seq, StoreError>>,
}

impl StagingEntry {
    /// Reports whether this entry can commit (its offload, if any, has resolved).
    fn is_ready(&self) -> bool {
        !self.awaiting_offload
    }
}

/// A command processed by the writer actor.
enum WriterCommand {
    /// Durably persist one event, replying its assigned seq.
    Persist {
        /// The event to persist.
        cmd: WriteCmd,
        /// Replies the assigned global seq.
        reply: oneshot::Sender<Result<Seq, StoreError>>,
    },
    /// Create one task row, replying its assigned id.
    CreateTask {
        /// The task columns.
        spec: NewTask,
        /// Replies the new task id.
        reply: oneshot::Sender<Result<TaskId, StoreError>>,
    },
    /// Upsert one preference key.
    PutPref {
        /// The preference key.
        key: String,
        /// The preference value.
        val: String,
        /// Replies once the write commits.
        reply: oneshot::Sender<Result<(), StoreError>>,
    },
    /// Run one bounded archival batch.
    ArchiveBatch {
        /// Tasks last active before this microsecond timestamp are archived.
        before_micros: i64,
        /// The maximum events moved this batch.
        max_rows: usize,
        /// Replies the batch's move counts.
        reply: oneshot::Sender<Result<ArchiveBatchOutcome, StoreError>>,
    },
    /// Reclaim freed pages and optimize the search index, off the hot path.
    Reclaim {
        /// Replies once the reclaim completes.
        reply: oneshot::Sender<Result<(), StoreError>>,
    },
    /// Drain the staging buffer and stop the actor.
    Shutdown {
        /// Signalled once every staged event is committed.
        reply: oneshot::Sender<()>,
    },
}

/// One resolved offload result routed back to the actor.
type OffloadCompletion = (u64, Offloaded);

/// One staged entry's deferred reply paired with the outcome of writing it.
///
/// Each entry is written inside its own savepoint so a single row's failure
/// fails only its reply, not the whole group-commit batch.
struct EntryOutcome {
    /// The caller's seq reply channel.
    reply: oneshot::Sender<Result<Seq, StoreError>>,
    /// The savepoint-isolated write outcome: the assigned seq or a precise error.
    result: Result<Seq, StoreError>,
}

/// The everything-the-actor-owns bundle handed to [`spawn_writer`].
///
/// # Invariants
/// `conn` is the single writable connection; `db_path` is `Some` for an on-disk
/// database (enabling the byte watermark) and `None` for an in-memory one.
pub struct WriterSetup {
    /// The single writable connection the actor owns for its lifetime.
    pub conn: Connection,
    /// The on-disk database path, or `None` for an in-memory database.
    pub db_path: Option<PathBuf>,
    /// The sidecar store used by archival to remove spilled bodies.
    pub body_store: BodyStore,
    /// The body codec offloader.
    pub offloader: Arc<dyn Offloader>,
    /// The optional embedder; `None` keeps search on the keyword path.
    pub embedder: Option<Arc<dyn TextEmbedder>>,
    /// The vector index events are embedded into.
    pub vec_index: Arc<dyn VecIndex>,
    /// An optional shared CPU-offload budget. `Some` injects a semaphore the
    /// caller also shares with the read pool and the search-path query embed, so
    /// the combined off-reactor CPU concurrency holds to about the core count
    /// across every consumer; `None` falls back to a writer-local semaphore sized
    /// by [`offload_concurrency`].
    pub offload_permits: Option<Arc<Semaphore>>,
    /// Actor tuning.
    pub config: WriterConfig,
}

/// A cloneable handle that sends commands to the writer actor.
///
/// # Invariants
/// Every method awaits the actor's reply, so a returned `Ok` means the write is
/// durably committed. A dropped actor surfaces as [`StoreError::WriterGone`].
#[derive(Clone)]
pub struct WriterHandle {
    /// The bounded command channel into the actor.
    sender: mpsc::Sender<WriterCommand>,
}

impl WriterHandle {
    /// Durably commits one event, returning its assigned global seq.
    ///
    /// # Parameters
    /// - `cmd`: the event to persist.
    ///
    /// # Returns
    /// The global seq the writer assigned at INSERT.
    ///
    /// # Errors
    /// Returns [`StoreError::WriterGone`] if the actor stopped, or the commit
    /// error (e.g. [`StoreError::DiskFull`]) the actor produced.
    pub async fn persist(&self, cmd: WriteCmd) -> Result<Seq, StoreError> {
        let (reply, response) = oneshot::channel();

        self.dispatch(WriterCommand::Persist { cmd, reply }, response)
            .await
    }

    /// Creates one task, returning its assigned id.
    ///
    /// # Parameters
    /// - `spec`: the task columns.
    ///
    /// # Returns
    /// The new task id.
    ///
    /// # Errors
    /// Returns [`StoreError::WriterGone`] if the actor stopped, or the insert
    /// error the actor produced.
    pub async fn create_task(&self, spec: NewTask) -> Result<TaskId, StoreError> {
        let (reply, response) = oneshot::channel();

        self.dispatch(WriterCommand::CreateTask { spec, reply }, response)
            .await
    }

    /// Upserts one preference key.
    ///
    /// # Parameters
    /// - `key`: the preference name.
    /// - `val`: the value stored under `key`.
    ///
    /// # Errors
    /// Returns [`StoreError::WriterGone`] if the actor stopped, or the write
    /// error the actor produced. Idempotent: re-writing a key overwrites it.
    pub async fn put_pref(&self, key: String, val: String) -> Result<(), StoreError> {
        let (reply, response) = oneshot::channel();

        self.dispatch(WriterCommand::PutPref { key, val, reply }, response)
            .await
    }

    /// Runs one bounded archival batch over tasks idle before `before_micros`.
    ///
    /// # Parameters
    /// - `before_micros`: tasks last active before this timestamp are archived.
    /// - `max_rows`: the maximum events moved this batch.
    ///
    /// # Returns
    /// The batch's move counts; `events_moved == 0` means the sweep is done.
    ///
    /// # Errors
    /// Returns [`StoreError::WriterGone`] if the actor stopped, or the batch
    /// error the actor produced. Idempotent: a replayed batch is a no-op.
    pub async fn archive_batch(
        &self,
        before_micros: i64,
        max_rows: usize,
    ) -> Result<ArchiveBatchOutcome, StoreError> {
        let (reply, response) = oneshot::channel();
        let command = WriterCommand::ArchiveBatch {
            before_micros,
            max_rows,
            reply,
        };

        self.dispatch(command, response).await
    }

    /// Reclaims freed pages and optimizes the search index, off the hot path.
    ///
    /// Intended to run once after an archival sweep drains, not per batch, so
    /// the maintenance never head-of-line-blocks a live commit.
    ///
    /// # Errors
    /// Returns [`StoreError::WriterGone`] if the actor stopped, or the reclaim
    /// error the actor produced. Idempotent: a no-op sweep reclaims nothing.
    pub async fn reclaim(&self) -> Result<(), StoreError> {
        let (reply, response) = oneshot::channel();

        self.dispatch(WriterCommand::Reclaim { reply }, response)
            .await
    }

    /// Drains every staged event and stops the actor.
    ///
    /// # Errors
    /// Returns [`StoreError::WriterGone`] if the actor already stopped.
    pub async fn shutdown(&self) -> Result<(), StoreError> {
        let (reply, response) = oneshot::channel();

        self.send(WriterCommand::Shutdown { reply }).await?;

        response.await.map_err(|_| writer_gone())
    }

    /// Sends a command and awaits its typed reply.
    ///
    /// # Parameters
    /// - `command`: the command to enqueue.
    /// - `response`: the reply channel embedded in `command`.
    ///
    /// # Returns
    /// The actor's reply value.
    ///
    /// # Errors
    /// Returns [`StoreError::WriterGone`] if the actor stopped before replying.
    async fn dispatch<T>(
        &self,
        command: WriterCommand,
        response: oneshot::Receiver<Result<T, StoreError>>,
    ) -> Result<T, StoreError> {
        self.send(command).await?;

        response.await.map_err(|_| writer_gone())?
    }

    /// Enqueues a command, mapping a closed channel to a writer-gone error.
    ///
    /// # Parameters
    /// - `command`: the command to enqueue.
    ///
    /// # Errors
    /// Returns [`StoreError::WriterGone`] if the actor's channel is closed.
    async fn send(&self, command: WriterCommand) -> Result<(), StoreError> {
        self.sender.send(command).await.map_err(|_| writer_gone())
    }
}

/// Builds the writer-unavailable error.
fn writer_gone() -> StoreError {
    StoreError::WriterGone("writer actor stopped".to_owned())
}

/// Spawns the writer actor and returns a handle to it.
///
/// The actor runs until [`WriterHandle::shutdown`] is called or every handle is
/// dropped, draining the staging buffer either way.
///
/// # Parameters
/// - `setup`: the owned connection, stores, seams, and tuning.
///
/// # Returns
/// A cloneable handle that sends commands to the actor.
#[must_use]
pub fn spawn_writer(setup: WriterSetup) -> WriterHandle {
    let (sender, receiver) = mpsc::channel(setup.config.channel_capacity);
    let (completions_tx, completions_rx) = mpsc::channel(setup.config.staging_max + 1);
    let actor = WriterActor::new(setup);

    tokio::spawn(actor.run(receiver, completions_rx, completions_tx));

    WriterHandle { sender }
}

/// The owned state the writer actor mutates on its single task.
struct WriterActor {
    /// The single writable connection.
    conn: Connection,
    /// The on-disk path for the byte watermark, or `None` in memory.
    db_path: Option<PathBuf>,
    /// The sidecar store archival removes spilled bodies from.
    body_store: BodyStore,
    /// The body codec offloader.
    offloader: Arc<dyn Offloader>,
    /// The optional embedder for vector indexing at commit.
    embedder: Option<Arc<dyn TextEmbedder>>,
    /// The vector index events are embedded into.
    vec_index: Arc<dyn VecIndex>,
    /// Actor tuning.
    config: WriterConfig,
    /// The dequeue-ordered staging buffer.
    staging: VecDeque<StagingEntry>,
    /// The next offload-correlation id.
    next_id: u64,
    /// Bounds concurrent CPU-bound offload (zstd + large-body blake3 + embedding)
    /// to about the core count, so the combined offload never oversubscribes the
    /// cores the reactor and single writer also need. May be a shared budget the
    /// read pool and the search query embed also draw from (injected via
    /// [`WriterSetup::offload_permits`]), or a writer-local default.
    offload_permits: Arc<Semaphore>,
}

/// Returns the default CPU-offload concurrency: one fewer than the host's cores
/// (min 1), reserving a core for the async reactor plus the single-writer thread
/// so a burst of offloads cannot starve them.
///
/// This sizes the writer-local fallback semaphore and is also the default budget
/// the store applies across the writer offload, the read pool, and the search
/// query embed when no shared semaphore is injected.
pub(crate) fn offload_concurrency() -> usize {
    let cores = thread::available_parallelism().map_or(1, NonZeroUsize::get);

    cores.saturating_sub(1).max(1)
}

impl WriterActor {
    /// Builds the actor from its setup bundle.
    ///
    /// # Parameters
    /// - `setup`: the owned connection, stores, seams, and tuning the actor runs
    ///   on; a `None` [`WriterSetup::offload_permits`] falls back to a
    ///   writer-local semaphore sized by [`offload_concurrency`].
    ///
    /// # Returns
    /// The actor with an empty staging buffer, ready for [`WriterActor::run`].
    fn new(setup: WriterSetup) -> Self {
        let offload_permits = setup
            .offload_permits
            .unwrap_or_else(|| Arc::new(Semaphore::new(offload_concurrency())));

        Self {
            conn: setup.conn,
            db_path: setup.db_path,
            body_store: setup.body_store,
            offloader: setup.offloader,
            embedder: setup.embedder,
            vec_index: setup.vec_index,
            config: setup.config,
            staging: VecDeque::new(),
            next_id: 0,
            offload_permits,
        }
    }

    /// Runs the select loop until shutdown, draining the ready prefix each turn.
    ///
    /// # Parameters
    /// - `commands`: the inbound command channel.
    /// - `completions`: resolved offload results routed back to the actor.
    /// - `completions_tx`: the sender cloned into each offload task.
    ///
    /// # Errors
    /// Propagates an unrecoverable drain error; routine commit failures are
    /// reported to the waiting caller via a dropped reply channel.
    async fn run(
        mut self,
        mut commands: mpsc::Receiver<WriterCommand>,
        mut completions: mpsc::Receiver<OffloadCompletion>,
        completions_tx: mpsc::Sender<OffloadCompletion>,
    ) -> Result<(), StoreError> {
        let mut ticker = tokio::time::interval(self.config.group_commit_interval);

        let shutdown_reply = loop {
            let can_accept = self.staging.len() < self.config.staging_max;

            tokio::select! {
                biased;
                Some((id, offloaded)) = completions.recv() => self.resolve(id, offloaded),
                command = commands.recv(), if can_accept => {
                    if let ControlFlow::Break(reply) = self.drive_command(command, &completions_tx) {
                        break reply;
                    }
                }
                _ = ticker.tick() => {}
            }

            self.drain();
        };

        self.finish(completions, completions_tx, shutdown_reply)
            .await
    }

    /// Routes one dequeued command, signalling whether the run loop should stop.
    ///
    /// Extracts the select-arm's command handling so the loop body stays flat:
    /// the loop only matches the returned [`ControlFlow`] rather than nesting a
    /// dequeue match, a `Some` arm, and a reply `if let` inline.
    ///
    /// # Parameters
    /// - `command`: the dequeued command, or `None` once every [`WriterHandle`]
    ///   has dropped and the command channel closed.
    /// - `completions_tx`: the offload-completion sender cloned into a spawned
    ///   offload when the command stages an event.
    ///
    /// # Returns
    /// [`ControlFlow::Continue`] to keep looping, or [`ControlFlow::Break`]
    /// carrying the shutdown reply — `Some(reply)` for an explicit shutdown
    /// command (acknowledged after the drain), `None` for a dropped-channel close
    /// — to stop and drain.
    fn drive_command(
        &mut self,
        command: Option<WriterCommand>,
        completions_tx: &mpsc::Sender<OffloadCompletion>,
    ) -> ControlFlow<Option<oneshot::Sender<()>>> {
        let Some(command) = command else {
            return ControlFlow::Break(None);
        };

        match self.apply(command, completions_tx) {
            Some(reply) => ControlFlow::Break(Some(reply)),
            None => ControlFlow::Continue(()),
        }
    }

    /// Applies one command, returning the shutdown reply when asked to stop.
    ///
    /// # Parameters
    /// - `command`: the command to apply.
    /// - `completions_tx`: the sender cloned into a spawned offload, if any.
    ///
    /// # Returns
    /// `Some(reply)` for a shutdown command (the caller then drains and stops),
    /// `None` for every other command.
    fn apply(
        &mut self,
        command: WriterCommand,
        completions_tx: &mpsc::Sender<OffloadCompletion>,
    ) -> Option<oneshot::Sender<()>> {
        match command {
            WriterCommand::Persist { cmd, reply } => {
                self.stage(cmd, reply, completions_tx);
                None
            }
            WriterCommand::CreateTask { spec, reply } => {
                let _ = reply.send(self.run_create_task(&spec));
                None
            }
            WriterCommand::PutPref { key, val, reply } => {
                let _ = reply.send(self.run_put_pref(&key, &val));
                None
            }
            WriterCommand::ArchiveBatch {
                before_micros,
                max_rows,
                reply,
            } => {
                let _ = reply.send(self.run_archive_batch(before_micros, max_rows));
                None
            }
            WriterCommand::Reclaim { reply } => {
                let _ = reply.send(archivist::reclaim(&self.conn));
                None
            }
            WriterCommand::Shutdown { reply } => Some(reply),
        }
    }

    /// Stages one event, spawning its off-reactor work when needed.
    ///
    /// An offload is spawned when the event carries a body OR an embedder is
    /// configured, so embedding (CPU-bound) never runs in the commit
    /// transaction on the reactor.
    ///
    /// # Parameters
    /// - `cmd`: the event to persist.
    /// - `reply`: the caller's seq reply channel.
    /// - `completions_tx`: cloned into the spawned offload task.
    fn stage(
        &mut self,
        cmd: WriteCmd,
        reply: oneshot::Sender<Result<Seq, StoreError>>,
        completions_tx: &mpsc::Sender<OffloadCompletion>,
    ) {
        let id = self.next_id;
        self.next_id += 1;
        let text = searchable_text(&cmd.card, cmd.body.as_deref());
        let embed_job = self.embedder.clone().map(|embedder| EmbedJob {
            embedder,
            text: text.clone(),
        });
        let awaiting_offload = cmd.body.is_some() || embed_job.is_some();

        if awaiting_offload {
            self.spawn_offload(id, cmd.body, embed_job, completions_tx);
        }

        self.staging.push_back(StagingEntry {
            id,
            task: cmd.task,
            stream_id: cmd.stream_id,
            parent_stream: cmd.parent_stream,
            ts_micros: cmd.ts_micros,
            card: cmd.card,
            text,
            awaiting_offload,
            body_artifact: None,
            embedding: None,
            failed: false,
            reply,
        });
    }

    /// Spawns the deadline-bounded body + embedding offload off the actor.
    ///
    /// # Parameters
    /// - `id`: the entry-correlation id echoed back on completion.
    /// - `body`: the raw body bytes, when the event carries a body.
    /// - `embed_job`: the embedder and text to embed, when an embedder is
    ///   configured.
    /// - `completions_tx`: the result channel back to the actor.
    fn spawn_offload(
        &self,
        id: u64,
        body: Option<Vec<u8>>,
        embed_job: Option<EmbedJob>,
        completions_tx: &mpsc::Sender<OffloadCompletion>,
    ) {
        let offloader = Arc::clone(&self.offloader);
        let permits = Arc::clone(&self.offload_permits);
        let deadline = self.config.offload_deadline;
        let sender = completions_tx.clone();

        tokio::spawn(async move {
            let produced = run_offload(offloader, body, embed_job, deadline, permits).await;
            let _ = sender.send((id, produced)).await;
        });
    }

    /// Records an offload result against its staged entry.
    ///
    /// # Parameters
    /// - `id`: the entry-correlation id.
    /// - `offloaded`: the body outcome (stored / failed / absent) and the
    ///   optional embedding.
    fn resolve(&mut self, id: u64, offloaded: Offloaded) {
        let Some(entry) = self.staging.iter_mut().find(|entry| entry.id == id) else {
            // not-coverable: every spawned offload's id stays staged until its
            // completion resolves it, so an unmatched id is unreachable in
            // practice — this guard is defensive against a future refactor.
            return;
        };

        match offloaded.body {
            BodyOutcome::Absent => {}
            BodyOutcome::Stored(stored) => entry.body_artifact = Some(stored),
            BodyOutcome::Failed => entry.failed = true,
        }
        entry.embedding = offloaded.embedding;
        entry.awaiting_offload = false;
    }

    /// Commits the contiguous ready prefix of the staging buffer.
    fn drain(&mut self) {
        let batch = self.take_ready_prefix();

        if batch.is_empty() {
            return;
        }

        if self.over_watermark() {
            refuse_batch(batch);
            return;
        }

        self.commit(batch);
    }

    /// Removes and returns the ready prefix of the staging buffer in order.
    ///
    /// # Returns
    /// Every leading entry that can commit, leaving the first unready entry and
    /// all that follow it staged.
    fn take_ready_prefix(&mut self) -> Vec<StagingEntry> {
        let mut batch = Vec::new();

        while self.staging.front().is_some_and(StagingEntry::is_ready) {
            if let Some(entry) = self.staging.pop_front() {
                batch.push(entry);
            }
        }

        batch
    }

    /// Reports whether the hot database has reached the byte watermark.
    ///
    /// # Returns
    /// `true` only when a watermark is configured and the on-disk size meets it.
    fn over_watermark(&self) -> bool {
        let Some(max) = self.config.max_db_bytes else {
            return false;
        };
        let Some(path) = &self.db_path else {
            return false;
        };

        database_size(path) >= max
    }

    /// Commits a ready batch with per-entry savepoint isolation.
    ///
    /// Each entry writes inside its own savepoint, so a single row's failure
    /// fails only that caller's reply with a precise error — it never rolls back
    /// the unrelated valid entries nor misreports `WriterGone`; the outer
    /// transaction commits the rest. If the outer commit itself fails (e.g.
    /// `SQLITE_FULL`) nothing persisted, so every caller receives the mapped
    /// commit error.
    ///
    /// # Parameters
    /// - `batch`: the ready entries, in commit (dequeue/causal) order.
    fn commit(&mut self, batch: Vec<StagingEntry>) {
        let vec_index = Arc::clone(&self.vec_index);
        let mut tx = match self.conn.transaction() {
            Ok(tx) => tx,
            // not-coverable: BEGIN fails only when a transaction is already open on
            // the connection, but the actor owns it single-threaded and never
            // nests a transaction — rusqlite exposes no seam to fail BEGIN here.
            Err(error) => return fail_batch(batch, &error),
        };
        let outcomes = write_isolated(&mut tx, vec_index.as_ref(), batch);

        match tx.commit() {
            Ok(()) => send_outcomes(outcomes),
            // not-coverable: a per-statement SQLITE_FULL fails inside the entry's
            // savepoint (caught per-entry in write_in_savepoint), not at the outer
            // COMMIT; failing the outer COMMIT needs a fault seam rusqlite lacks.
            Err(error) => reject_outcomes(outcomes, &error),
        }
    }

    /// Creates one task row inside a short transaction.
    ///
    /// # Parameters
    /// - `spec`: the task columns to insert.
    ///
    /// # Returns
    /// The new task's `AUTOINCREMENT`-assigned id.
    ///
    /// # Errors
    /// Returns [`StoreError::Sqlite`] if the insert, the `tasks_fts` index write,
    /// or the transaction commit fails.
    fn run_create_task(&mut self, spec: &NewTask) -> Result<TaskId, StoreError> {
        let tx = self.conn.transaction()?;
        let task_id = insert_task(&tx, spec)?;

        tx.commit()?;

        Ok(task_id)
    }

    /// Upserts one preference key.
    ///
    /// Naturally idempotent: re-writing the same `(key, val)` overwrites the row
    /// (last-write-wins), so a retry leaves the store in the same state.
    ///
    /// # Parameters
    /// - `key`: the preference name (the conflict target).
    /// - `val`: the value stored under `key`.
    ///
    /// # Errors
    /// Returns [`StoreError::Sqlite`] if the upsert fails.
    fn run_put_pref(&mut self, key: &str, val: &str) -> Result<(), StoreError> {
        self.conn.execute(
            "INSERT INTO prefs(key, val) VALUES (?1, ?2) \
             ON CONFLICT(key) DO UPDATE SET val = excluded.val",
            params![key, val],
        )?;

        Ok(())
    }

    /// Runs one bounded archival batch inside a short transaction.
    ///
    /// # Parameters
    /// - `before_micros`: tasks last active before this microsecond timestamp are
    ///   archivable.
    /// - `max_rows`: the maximum events this batch moves.
    ///
    /// # Returns
    /// The batch's move counts; an all-zero outcome means no idle task remained.
    ///
    /// # Errors
    /// Returns [`StoreError::Sqlite`] if a batch query or commit fails, or
    /// [`StoreError::Io`] if a spilled-body sidecar removal fails.
    fn run_archive_batch(
        &mut self,
        before_micros: i64,
        max_rows: usize,
    ) -> Result<ArchiveBatchOutcome, StoreError> {
        archivist::archive_batch(&mut self.conn, &self.body_store, before_micros, max_rows)
    }

    /// Drains every remaining staged event, then signals the optional reply.
    ///
    /// # Parameters
    /// - `completions`: the offload-result channel, drained to exhaustion.
    /// - `completions_tx`: the actor's sender, dropped so the channel can close.
    /// - `reply`: the shutdown acknowledgement, when a shutdown command drove it.
    ///
    /// # Errors
    /// Never errors; commit failures while draining are logged, not propagated.
    async fn finish(
        mut self,
        mut completions: mpsc::Receiver<OffloadCompletion>,
        completions_tx: mpsc::Sender<OffloadCompletion>,
        reply: Option<oneshot::Sender<()>>,
    ) -> Result<(), StoreError> {
        drop(completions_tx);

        while let Some((id, offloaded)) = completions.recv().await {
            self.resolve(id, offloaded);
        }

        self.drain();

        if let Some(reply) = reply {
            let _ = reply.send(());
        }

        Ok(())
    }
}

/// Runs one event's body codec + embedding off the reactor, under one permit.
///
/// The permit bounds combined CPU-bound offload (zstd, large-body blake3,
/// embedding) to the actor's `offload_permits` budget, and is released when this
/// returns — before the result is sent — so a saturated completion channel never
/// holds a permit. A failed body offload fails the entry forward; a failed
/// embedding degrades to keyword-only (never failing the event).
///
/// # Parameters
/// - `offloader`: the body codec offloader.
/// - `body`: the raw body bytes, when the event carries a body.
/// - `embed_job`: the embedder and text to embed, when an embedder is configured.
/// - `deadline`: the per-unit time budget before failing forward / degrading.
/// - `permits`: the shared CPU-offload semaphore.
///
/// # Returns
/// The combined body outcome and optional embedding.
async fn run_offload(
    offloader: Arc<dyn Offloader>,
    body: Option<Vec<u8>>,
    embed_job: Option<EmbedJob>,
    deadline: Duration,
    permits: Arc<Semaphore>,
) -> Offloaded {
    let _permit = permits.acquire_owned().await.ok();
    let body = encode_body_outcome(offloader.as_ref(), body, deadline).await;
    let embedding = compute_embedding(embed_job, deadline).await;

    Offloaded { body, embedding }
}

/// Encodes one event's body off the reactor, mapping any failure to fail-forward.
///
/// # Parameters
/// - `offloader`: the body codec offloader.
/// - `body`: the raw body bytes, or `None` for a body-less event.
/// - `deadline`: the maximum time to wait before failing forward.
///
/// # Returns
/// [`BodyOutcome::Absent`] for no body, [`BodyOutcome::Stored`] on success, or
/// [`BodyOutcome::Failed`] on timeout/error so the entry commits with no body.
async fn encode_body_outcome(
    offloader: &dyn Offloader,
    body: Option<Vec<u8>>,
    deadline: Duration,
) -> BodyOutcome {
    let Some(bytes) = body else {
        return BodyOutcome::Absent;
    };

    match tokio::time::timeout(deadline, offloader.process(bytes)).await {
        Ok(Ok(stored)) => BodyOutcome::Stored(stored),
        Ok(Err(error)) => {
            tracing::warn!(target: "store::writer", error = %error, "body offload failed; failing forward");
            BodyOutcome::Failed
        }
        Err(_elapsed) => {
            tracing::warn!(target: "store::writer", "body offload timed out; failing forward");
            BodyOutcome::Failed
        }
    }
}

/// Embeds one event's text off the reactor, degrading to `None` on any failure.
///
/// Runs the synchronous embedder on `spawn_blocking` so ONNX inference never
/// occupies a runtime worker; a load/inference failure, panic, or timeout maps
/// to `None`, which the writer treats as keyword-only for that event.
///
/// # Parameters
/// - `job`: the embedder and text to embed, present iff an embedder is
///   configured; `None` keeps the event keyword-only.
/// - `deadline`: the maximum time to wait before degrading.
///
/// # Returns
/// The event's embedding, or `None` when no embedder is configured or embedding
/// did not complete.
async fn compute_embedding(job: Option<EmbedJob>, deadline: Duration) -> Option<Vec<f32>> {
    let job = job?;
    let task = tokio::task::spawn_blocking(move || job.embedder.embed(&[job.text]));

    match tokio::time::timeout(deadline, task).await {
        Ok(Ok(Ok(vectors))) => vectors.into_iter().next(),
        Ok(Ok(Err(error))) => degrade_embedding(&error.to_string()),
        Ok(Err(error)) => degrade_embedding(&error.to_string()),
        Err(_elapsed) => degrade_embedding("embedding timed out"),
    }
}

/// Logs an embedding failure and degrades that event to keyword-only.
///
/// # Parameters
/// - `cause`: the rendered failure cause.
///
/// # Returns
/// `None`, always — the absence of a vector for this event.
fn degrade_embedding(cause: &str) -> Option<Vec<f32>> {
    tracing::warn!(target: "store::writer", cause, "embedding skipped; keyword-only for this event");

    None
}

/// Replies a disk-full error to every refused entry without persisting it.
///
/// # Parameters
/// - `batch`: the entries the watermark refused.
fn refuse_batch(batch: Vec<StagingEntry>) {
    for entry in batch {
        let refusal = StoreError::DiskFull("hot database watermark reached".to_owned());
        let _ = entry.reply.send(Err(refusal));
    }
}

/// Writes every entry in its own savepoint, collecting one outcome per entry.
///
/// A per-entry savepoint failure rolls back only that entry (releasing its seq,
/// since `AUTOINCREMENT` is transactional) and records a precise error for its
/// caller; the surviving entries commit with the enclosing transaction.
///
/// # Parameters
/// - `tx`: the open group-commit transaction.
/// - `vec_index`: the vector index to upsert into.
/// - `batch`: the ready entries, in commit order.
///
/// # Returns
/// One [`EntryOutcome`] per entry, each carrying its reply and write result.
fn write_isolated(
    tx: &mut Transaction<'_>,
    vec_index: &dyn VecIndex,
    batch: Vec<StagingEntry>,
) -> Vec<EntryOutcome> {
    let mut outcomes = Vec::with_capacity(batch.len());

    for entry in batch {
        outcomes.push(write_one(tx, vec_index, entry));
    }

    outcomes
}

/// Writes one entry inside a savepoint, pairing its reply with the result.
///
/// # Parameters
/// - `tx`: the open group-commit transaction.
/// - `vec_index`: the vector index to upsert into.
/// - `entry`: the staged entry to write.
///
/// # Returns
/// The entry's reply channel paired with its write result.
fn write_one(
    tx: &mut Transaction<'_>,
    vec_index: &dyn VecIndex,
    mut entry: StagingEntry,
) -> EntryOutcome {
    let result = write_in_savepoint(tx, vec_index, &mut entry);

    EntryOutcome {
        reply: entry.reply,
        result,
    }
}

/// Writes one entry's rows inside a nested savepoint, isolating its failure.
///
/// # Parameters
/// - `tx`: the open group-commit transaction.
/// - `vec_index`: the vector index to upsert into.
/// - `entry`: the staged entry; its card flips to `Failed` on fail-forward.
///
/// # Returns
/// The assigned global seq on success.
///
/// # Errors
/// Returns the entry's precise write error (e.g. [`StoreError::Sqlite`]); the
/// savepoint is rolled back so no partial row from this entry persists.
fn write_in_savepoint(
    tx: &mut Transaction<'_>,
    vec_index: &dyn VecIndex,
    entry: &mut StagingEntry,
) -> Result<Seq, StoreError> {
    let savepoint = tx.savepoint()?;
    let result = write_event_rows(&savepoint, vec_index, entry);

    finish_savepoint(savepoint, result)
}

/// Releases the savepoint on success or rolls it back on failure.
///
/// # Parameters
/// - `savepoint`: the entry's nested savepoint.
/// - `result`: the entry's write result.
///
/// # Returns
/// The seq on success.
///
/// # Errors
/// Returns the entry's write error (after rolling back), or a savepoint
/// release/rollback failure.
fn finish_savepoint(
    mut savepoint: Savepoint<'_>,
    result: Result<Seq, StoreError>,
) -> Result<Seq, StoreError> {
    let Ok(seq) = result else {
        savepoint.rollback()?;

        return result;
    };

    savepoint.commit()?;

    Ok(seq)
}

/// Writes the body, event, FTS, and vector rows for one entry.
///
/// The embedding was computed off the reactor and carried on `entry`, so this
/// performs only the fast `vec_index.upsert` — never ONNX inference — inside the
/// transaction.
///
/// # Parameters
/// - `conn`: the open savepoint's connection.
/// - `vec_index`: the vector index to upsert into.
/// - `entry`: the staged entry; its card flips to `Failed` on fail-forward.
///
/// # Returns
/// The assigned global seq.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] or [`StoreError::Encode`] if a row write fails.
fn write_event_rows(
    conn: &Connection,
    vec_index: &dyn VecIndex,
    entry: &mut StagingEntry,
) -> Result<Seq, StoreError> {
    let body_id = resolve_body_id(conn, entry)?;
    let seq = insert_event(conn, entry, body_id)?;

    fts::index_event(
        conn,
        seq.0,
        EventIndexText {
            title: &entry.card.title,
            text: &entry.text,
        },
    )?;
    upsert_vector(vec_index, conn, seq, entry.embedding.take());

    Ok(seq)
}

/// Resolves an entry's body row, inserting or deduping it as needed.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `entry`: the staged entry; a failed-forward entry is marked `Failed`.
///
/// # Returns
/// The body row id, or `None` for a body-less or failed-forward event.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the body insert or dedup update fails.
fn resolve_body_id(conn: &Connection, entry: &mut StagingEntry) -> Result<Option<i64>, StoreError> {
    if entry.failed {
        entry.card.status = CardStatus::Failed;

        return Ok(None);
    }

    let Some(stored) = entry.body_artifact.take() else {
        return Ok(None);
    };

    Ok(Some(insert_or_dedup_body(conn, &stored)?))
}

/// Inserts a body row, or increments the refcount of an existing dedup match.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `stored`: the content-addressed stored body.
///
/// # Returns
/// The body row id.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the lookup, update, or insert fails.
fn insert_or_dedup_body(conn: &Connection, stored: &StoredBody) -> Result<i64, StoreError> {
    if let Some(body_id) = find_body(conn, &stored.hash)? {
        conn.prepare_cached("UPDATE bodies SET refcount = refcount + 1 WHERE body_id = ?1")?
            .execute([body_id])?;

        return Ok(body_id);
    }

    conn.prepare_cached(
        "INSERT INTO bodies(hash, codec, size_raw, refcount, data) VALUES (?1, ?2, ?3, 1, ?4)",
    )?
    .execute(params![
        stored.hash.as_slice(),
        stored.codec.as_code(),
        as_i64(stored.size_raw),
        stored.inline
    ])?;

    Ok(conn.last_insert_rowid())
}

/// Looks up an existing body row id by content address.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `hash`: the content address.
///
/// # Returns
/// The matching body id, or `None` when the address is new.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the lookup query fails.
fn find_body(
    conn: &Connection,
    hash: &[u8; bodies::HASH_BYTES],
) -> Result<Option<i64>, StoreError> {
    let mut stmt = conn.prepare_cached("SELECT body_id FROM bodies WHERE hash = ?1")?;
    let mut rows = stmt.query([hash.as_slice()])?;

    match rows.next()? {
        Some(row) => Ok(Some(row.get(0)?)),
        None => Ok(None),
    }
}

/// Inserts the event row, returning its `AUTOINCREMENT`-assigned global seq.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `entry`: the staged entry whose card is persisted.
/// - `body_id`: the referenced body row, if any.
///
/// # Returns
/// The assigned global seq.
///
/// # Errors
/// Returns [`StoreError::Encode`] if the card cannot be encoded or
/// [`StoreError::Sqlite`] if the insert fails.
fn insert_event(
    conn: &Connection,
    entry: &StagingEntry,
    body_id: Option<i64>,
) -> Result<Seq, StoreError> {
    let card_bytes = schema::encode_card(&entry.card)?;
    conn.prepare_cached(
        "INSERT INTO events(task_id, stream_id, parent_stream, ts, kind, card, body_id) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
    )?
    .execute(params![
        entry.task.0,
        entry.stream_id.0,
        entry.parent_stream.map(|stream| stream.0),
        entry.ts_micros,
        schema::kind_code(entry.card.kind),
        card_bytes,
        body_id,
    ])?;

    Ok(Seq(conn.last_insert_rowid()))
}

/// Upserts a pre-computed embedding for `seq`, best-effort.
///
/// The embedding was produced off the reactor and carried on the staged entry;
/// a failed upsert degrades to keyword-only search rather than failing the
/// commit, so a transient vector error never loses a durable event.
///
/// # Parameters
/// - `vec_index`: the vector index to upsert into.
/// - `conn`: the open savepoint's connection.
/// - `seq`: the event's global seq (the vector rowid).
/// - `embedding`: the off-reactor embedding, or `None` for keyword-only.
fn upsert_vector(
    vec_index: &dyn VecIndex,
    conn: &Connection,
    seq: Seq,
    embedding: Option<Vec<f32>>,
) {
    let Some(vector) = embedding else {
        return;
    };

    if let Err(error) = vec_index.upsert(conn, seq.0, &vector) {
        tracing::warn!(target: "store::writer", error = %error, seq = seq.0, "vector indexing skipped");
    }
}

/// Inserts one task row and its `tasks_fts` entry.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `spec`: the task columns.
///
/// # Returns
/// The assigned task id.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the insert or FTS index fails.
fn insert_task(conn: &Connection, spec: &NewTask) -> Result<TaskId, StoreError> {
    conn.prepare_cached(
        "INSERT INTO tasks(title, tags, autopilot, workflow, state, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
    )?
    .execute(params![
        spec.title,
        encode_tags(&spec.tags),
        i64::from(spec.autopilot),
        spec.workflow,
        spec.state,
        spec.updated_micros,
    ])?;
    let task_id = conn.last_insert_rowid();

    fts::index_task(conn, task_id, &spec.title)?;

    Ok(TaskId(task_id))
}

/// Sends each entry its savepoint-isolated outcome after the outer commit.
///
/// # Parameters
/// - `outcomes`: the per-entry replies and results.
fn send_outcomes(outcomes: Vec<EntryOutcome>) {
    for outcome in outcomes {
        let _ = outcome.reply.send(outcome.result);
    }
}

/// Rejects every entry when the outer transaction commit failed.
///
/// An outer-commit failure rolls back the whole transaction, so nothing
/// persisted — every caller (even savepoint-successful ones) receives the
/// mapped commit error rather than a stale seq.
///
/// # Parameters
/// - `outcomes`: the per-entry replies (their results did not durably commit).
/// - `error`: the outer-commit failure.
fn reject_outcomes(outcomes: Vec<EntryOutcome>, error: &rusqlite::Error) {
    // not-coverable: reached only when the outer tx.commit() fails (see commit),
    // which rusqlite exposes no seam to trigger deterministically.
    for outcome in outcomes {
        let _ = outcome.reply.send(Err(commit_failure(error)));
    }
}

/// Fails every entry when the group-commit transaction could not even begin.
///
/// # Parameters
/// - `batch`: the entries that never reached a write.
/// - `error`: the begin-transaction failure.
fn fail_batch(batch: Vec<StagingEntry>, error: &rusqlite::Error) {
    // not-coverable: reached only when BEGIN fails (see commit); the actor owns
    // the connection single-threaded, so BEGIN cannot fail in practice.
    for entry in batch {
        let _ = entry.reply.send(Err(commit_failure(error)));
    }
}

/// Maps a transaction begin/commit failure to a precise store error.
///
/// A `SQLITE_FULL` failure maps to [`StoreError::DiskFull`] (the graceful
/// disk-full stop); any other cause maps to [`StoreError::Commit`] — never the
/// misleading `WriterGone`, since the writer keeps running.
///
/// # Parameters
/// - `error`: the rusqlite begin/commit failure.
///
/// # Returns
/// The mapped store error.
fn commit_failure(error: &rusqlite::Error) -> StoreError {
    let message = error.to_string();

    if is_disk_full(error) {
        return StoreError::DiskFull(format!("commit failed: {message}"));
    }

    StoreError::Commit(message)
}

/// Reports whether a rusqlite error is a `SQLITE_FULL` disk-full failure.
///
/// # Parameters
/// - `error`: the rusqlite error to classify.
///
/// # Returns
/// `true` only for the `SQLITE_FULL` result code.
fn is_disk_full(error: &rusqlite::Error) -> bool {
    matches!(
        error,
        rusqlite::Error::SqliteFailure(failure, _) if failure.code == ErrorCode::DiskFull
    )
}

/// Derives the capped searchable text for an event from its card and body.
///
/// The body is sliced to [`SEARCH_TEXT_CAP`] bytes BEFORE the lossy-UTF-8
/// conversion, so a multi-MB body costs an alloc + scan bounded by the cap, not
/// by the body size — the index only needs the capped prefix, and the feed
/// still serves the full body from the `bodies` table.
///
/// # Parameters
/// - `card`: the normalized card whose title seeds the text.
/// - `body`: the optional raw body bytes; only the leading cap is appended.
///
/// # Returns
/// The title, plus the body prefix when present, truncated to [`SEARCH_TEXT_CAP`]
/// on a char boundary.
fn searchable_text(card: &Card, body: Option<&[u8]>) -> String {
    let mut text = card.title.clone();

    if let Some(bytes) = body {
        let capped = &bytes[..bytes.len().min(SEARCH_TEXT_CAP)];
        text.push(' ');
        text.push_str(&String::from_utf8_lossy(capped));
    }

    truncate_text(text)
}

/// Truncates text to the searchable cap on a char boundary.
///
/// # Parameters
/// - `text`: the candidate searchable text.
///
/// # Returns
/// `text` unchanged when within the cap, else its longest valid prefix.
fn truncate_text(mut text: String) -> String {
    if text.len() <= SEARCH_TEXT_CAP {
        return text;
    }

    let mut end = SEARCH_TEXT_CAP;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);

    text
}

/// Joins tags into the newline-delimited `tasks.tags` storage form.
///
/// # Parameters
/// - `tags`: the task's tags; tags themselves contain no newline.
///
/// # Returns
/// The newline-joined tag string, empty when there are no tags.
fn encode_tags(tags: &[String]) -> String {
    tags.join("\n")
}

/// Converts a byte length into the `i64` `SQLite` column type, saturating.
///
/// # Parameters
/// - `value`: the unsigned length.
///
/// # Returns
/// `value` as `i64`, saturated at `i64::MAX` for an implausibly large body.
fn as_i64(value: usize) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// Returns the hot database's on-disk size: main file + `-wal` + `-shm`.
///
/// Under WAL the main file does not grow until checkpoint — committed pages
/// accumulate in the `-wal` sidecar — so measuring only the main file would
/// under-count and let the watermark miss a checkpoint-starved runaway. Summing
/// the sidecars makes the watermark track real disk usage.
///
/// # Parameters
/// - `path`: the main database file path.
///
/// # Returns
/// The summed size in bytes; an unmeasurable file contributes `0`.
fn database_size(path: &Path) -> u64 {
    file_len(path)
        .saturating_add(file_len(&sidecar_path(path, "-wal")))
        .saturating_add(file_len(&sidecar_path(path, "-shm")))
}

/// Returns one file's size in bytes, or `0` when it cannot be stat'd.
///
/// # Parameters
/// - `path`: the file to measure.
///
/// # Returns
/// The file size, or `0` if the file is absent or unreadable.
fn file_len(path: &Path) -> u64 {
    fs::metadata(path).map_or(0, |meta| meta.len())
}

/// Builds a `SQLite` sidecar path by appending a suffix to the database filename.
///
/// `SQLite` names the WAL/SHM sidecars by appending `-wal` / `-shm` to the full
/// database filename, so the suffix is appended to the whole path, not a stem.
///
/// # Parameters
/// - `path`: the main database file path.
/// - `suffix`: the sidecar suffix (`-wal` or `-shm`).
///
/// # Returns
/// The sidecar path.
fn sidecar_path(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);

    PathBuf::from(name)
}

#[cfg(test)]
mod tests {
    use super::{
        CodecOffloader, EmbedJob, NewTask, Offloader, StoredBody, WriterConfig, WriterHandle,
        WriterSetup, commit_failure, compute_embedding, is_disk_full, spawn_writer, upsert_vector,
    };
    use crate::TextEmbedder;
    use crate::bodies::BodyStore;
    use crate::error::StoreError;
    use crate::schema::{EMBEDDING_DIM, bootstrap_writer};
    use crate::vector::{Vec0Index, register_vector_extension};
    use agentspaces_core::{Card, CardStatus, EventKind, Seq, StreamId, TaskId, WriteCmd};
    use rusqlite::Connection;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::Duration;
    use tempfile::TempDir;

    /// An offloader that never resolves, to drive the fail-forward path.
    struct HangingOffloader;

    #[async_trait::async_trait]
    impl Offloader for HangingOffloader {
        async fn process(&self, _body: Vec<u8>) -> Result<StoredBody, StoreError> {
            std::future::pending().await
        }
    }

    /// Builds a completed `AgentText` card titled `edit` with no body.
    fn sample_card() -> Card {
        Card {
            kind: EventKind::AgentText,
            title: "edit".to_owned(),
            summary: None,
            tool: None,
            status: CardStatus::Completed,
            raw: Vec::new(),
        }
    }

    /// Builds a `WriteCmd` on stream 0 of task 1 carrying an optional raw body.
    fn write_cmd(body: Option<Vec<u8>>) -> WriteCmd {
        WriteCmd {
            task: TaskId(1),
            stream_id: StreamId(0),
            parent_stream: None,
            stream_seq: 0,
            ts_micros: 0,
            card: sample_card(),
            body,
        }
    }

    /// Builds a `dev`/`design` task spec with one tag, autopilot off, epoch-idle.
    fn new_task() -> NewTask {
        NewTask {
            title: "task".to_owned(),
            tags: vec!["a".to_owned()],
            autopilot: false,
            workflow: "dev".to_owned(),
            state: "design".to_owned(),
            updated_micros: 0,
        }
    }

    /// Builds an in-memory writer with the given offloader and config.
    fn finish_build(
        dir: &TempDir,
        offloader: Arc<dyn Offloader>,
        config: WriterConfig,
    ) -> Result<WriterHandle, Box<dyn std::error::Error>> {
        register_vector_extension();
        let conn = Connection::open_in_memory()?;
        bootstrap_writer(&conn)?;

        let setup = WriterSetup {
            conn,
            db_path: None,
            body_store: BodyStore::new(dir.path().join("bodies"))?,
            offloader,
            embedder: None,
            vec_index: Arc::new(Vec0Index::new()),
            offload_permits: None,
            config,
        };

        Ok(spawn_writer(setup))
    }

    /// Builds an in-memory writer with the default codec offloader and config.
    fn build_default() -> Result<(TempDir, WriterHandle), Box<dyn std::error::Error>> {
        let dir = TempDir::new()?;
        let offloader = Arc::new(CodecOffloader::new(BodyStore::new(
            dir.path().join("bodies"),
        )?));
        let writer = finish_build(&dir, offloader, WriterConfig::default())?;

        Ok((dir, writer))
    }

    #[tokio::test]
    async fn persist_without_a_body_assigns_a_seq() {
        let (_dir, writer) = build_default().unwrap();
        writer.create_task(new_task()).await.unwrap();

        let seq = writer.persist(write_cmd(None)).await.unwrap();

        assert_eq!(seq, Seq(1));
        writer.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn persist_with_a_body_dedupes_and_commits_in_order() {
        let (_dir, writer) = build_default().unwrap();
        writer.create_task(new_task()).await.unwrap();

        let first = writer
            .persist(write_cmd(Some(b"body".to_vec())))
            .await
            .unwrap();
        let second = writer
            .persist(write_cmd(Some(b"body".to_vec())))
            .await
            .unwrap();

        assert_eq!(first, Seq(1));
        assert_eq!(second, Seq(2));
        writer.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn hanging_offload_fails_forward_and_advances_the_gate() {
        let dir = TempDir::new().unwrap();
        let config = WriterConfig {
            offload_deadline: Duration::from_millis(50),
            ..WriterConfig::default()
        };
        let writer = finish_build(&dir, Arc::new(HangingOffloader), config).unwrap();
        writer.create_task(new_task()).await.unwrap();

        let blocked = writer
            .persist(write_cmd(Some(b"stuck".to_vec())))
            .await
            .unwrap();
        let next = writer.persist(write_cmd(None)).await.unwrap();

        assert_eq!(blocked, Seq(1));
        assert_eq!(next, Seq(2));
        writer.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn put_pref_overwrites_an_existing_key() {
        let dir = TempDir::new().unwrap();
        let (writer, db_path) = build_on_disk(&dir).unwrap();
        writer
            .put_pref("theme".to_owned(), "dark".to_owned())
            .await
            .unwrap();

        writer
            .put_pref("theme".to_owned(), "light".to_owned())
            .await
            .unwrap();

        writer.shutdown().await.unwrap();
        let conn = Connection::open(&db_path).unwrap();
        let value: String = conn
            .query_row("SELECT val FROM prefs WHERE key = 'theme'", [], |row| {
                row.get(0)
            })
            .unwrap();
        let rows: i64 = conn
            .query_row("SELECT count(*) FROM prefs", [], |row| row.get(0))
            .unwrap();
        assert_eq!(value, "light");
        assert_eq!(rows, 1);
    }

    #[tokio::test]
    async fn a_failing_row_fails_only_its_own_reply_and_the_writer_keeps_running() {
        let (_dir, writer) = build_default().unwrap();
        writer.create_task(new_task()).await.unwrap();
        let orphan = WriteCmd {
            task: TaskId(999),
            ..write_cmd(None)
        };

        let failed = writer.persist(orphan).await;
        let recovered = writer.persist(write_cmd(None)).await;

        assert!(matches!(failed, Err(StoreError::Sqlite(_))));
        assert_eq!(recovered.unwrap(), Seq(1));
        writer.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn watermark_refuses_new_commits() {
        let dir = TempDir::new().unwrap();
        register_vector_extension();
        let db_path = dir.path().join("hot.db");
        let conn = Connection::open(&db_path).unwrap();
        bootstrap_writer(&conn).unwrap();
        let setup = WriterSetup {
            conn,
            db_path: Some(db_path),
            body_store: BodyStore::new(dir.path().join("bodies")).unwrap(),
            offloader: Arc::new(CodecOffloader::new(
                BodyStore::new(dir.path().join("bodies")).unwrap(),
            )),
            embedder: None,
            vec_index: Arc::new(Vec0Index::new()),
            offload_permits: None,
            config: WriterConfig {
                max_db_bytes: Some(1),
                ..WriterConfig::default()
            },
        };
        let writer = spawn_writer(setup);
        writer.create_task(new_task()).await.unwrap();

        let refused = writer.persist(write_cmd(None)).await;

        assert!(matches!(refused, Err(StoreError::DiskFull(_))));
        writer.shutdown().await.unwrap();
    }

    /// An embedder whose `embed` blocks past the deadline, driving the
    /// compute-embedding timeout arm.
    struct SlowEmbedder;

    impl TextEmbedder for SlowEmbedder {
        fn dimension(&self) -> usize {
            EMBEDDING_DIM
        }

        fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, StoreError> {
            let dimension = self.dimension();
            std::thread::sleep(Duration::from_millis(200));

            Ok(texts.iter().map(|_| vec![0.0_f32; dimension]).collect())
        }
    }

    /// An embedder whose `embed` panics, driving the compute-embedding join arm.
    struct PanickingEmbedder;

    impl TextEmbedder for PanickingEmbedder {
        fn dimension(&self) -> usize {
            EMBEDDING_DIM
        }

        fn embed(&self, _texts: &[String]) -> Result<Vec<Vec<f32>>, StoreError> {
            panic!("forced embed panic (dimension {})", self.dimension())
        }
    }

    /// Opens an in-memory, schema-bootstrapped connection with the vector
    /// extension registered.
    fn open_in_memory_bootstrapped() -> Result<Connection, Box<dyn std::error::Error>> {
        register_vector_extension();
        let conn = Connection::open_in_memory()?;
        bootstrap_writer(&conn)?;

        Ok(conn)
    }

    /// Builds a writer over a fresh on-disk database, returning its path so a
    /// test can reopen and assert durability after the actor stops.
    fn build_on_disk(dir: &TempDir) -> Result<(WriterHandle, PathBuf), Box<dyn std::error::Error>> {
        register_vector_extension();
        let db_path = dir.path().join("hot.db");
        let conn = Connection::open(&db_path)?;
        bootstrap_writer(&conn)?;

        let setup = WriterSetup {
            conn,
            db_path: Some(db_path.clone()),
            body_store: BodyStore::new(dir.path().join("bodies"))?,
            offloader: Arc::new(CodecOffloader::new(BodyStore::new(
                dir.path().join("bodies"),
            )?)),
            embedder: None,
            vec_index: Arc::new(Vec0Index::new()),
            offload_permits: None,
            config: WriterConfig::default(),
        };

        Ok((spawn_writer(setup), db_path))
    }

    /// Counts the events durably committed to an on-disk database.
    fn event_count(db_path: &Path) -> Result<i64, Box<dyn std::error::Error>> {
        let conn = Connection::open(db_path)?;
        let count = conn.query_row("SELECT count(*) FROM events", [], |row| row.get(0))?;

        Ok(count)
    }

    /// A synthetic `SQLITE_FULL` rusqlite error for the disk-full mapping tests.
    fn disk_full_error() -> rusqlite::Error {
        rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_FULL), None)
    }

    #[tokio::test]
    async fn compute_embedding_degrades_when_the_embedder_times_out() {
        let job = EmbedJob {
            embedder: Arc::new(SlowEmbedder),
            text: "slow".to_owned(),
        };

        let embedding = compute_embedding(Some(job), Duration::from_millis(10)).await;

        assert!(embedding.is_none());
    }

    #[tokio::test]
    async fn compute_embedding_degrades_when_the_embedder_panics() {
        let job = EmbedJob {
            embedder: Arc::new(PanickingEmbedder),
            text: "boom".to_owned(),
        };

        let embedding = compute_embedding(Some(job), Duration::from_secs(5)).await;

        assert!(embedding.is_none());
    }

    #[test]
    fn upsert_vector_degrades_to_keyword_when_the_index_rejects_the_embedding() {
        let conn = open_in_memory_bootstrapped().unwrap();
        let index = Vec0Index::new();

        // A wrong-length embedding makes the real index reject the upsert, so the
        // degrade-to-keyword arm runs and the durable event is never lost.
        upsert_vector(&index, &conn, Seq(1), Some(vec![0.0_f32; 2]));

        let indexed: i64 = conn
            .query_row("SELECT count(*) FROM vec_events", [], |row| row.get(0))
            .unwrap();
        assert_eq!(indexed, 0);
    }

    #[test]
    fn truncate_text_walks_back_to_a_char_boundary() {
        // A string past the cap whose byte at SEARCH_TEXT_CAP is a UTF-8
        // continuation byte, forcing the boundary walk-back loop to step back.
        let oversized = format!(" {}", "é".repeat(super::SEARCH_TEXT_CAP));

        let truncated = super::truncate_text(oversized);

        assert_eq!(truncated.len(), super::SEARCH_TEXT_CAP - 1);
    }

    #[tokio::test]
    async fn dropping_every_handle_drains_and_stops_the_actor() {
        let dir = TempDir::new().unwrap();
        let (writer, db_path) = build_on_disk(&dir).unwrap();
        writer.create_task(new_task()).await.unwrap();

        let seq = writer.persist(write_cmd(None)).await.unwrap();
        drop(writer);
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert_eq!(seq, Seq(1));
        assert_eq!(event_count(&db_path).unwrap(), 1);
    }

    #[test]
    fn is_disk_full_is_true_for_sqlite_full() {
        assert!(is_disk_full(&disk_full_error()));
    }

    #[test]
    fn is_disk_full_is_false_for_a_non_disk_error() {
        assert!(!is_disk_full(&rusqlite::Error::QueryReturnedNoRows));
    }

    #[test]
    fn commit_failure_maps_sqlite_full_to_disk_full() {
        let mapped = commit_failure(&disk_full_error());

        assert!(matches!(mapped, StoreError::DiskFull(_)));
    }

    #[test]
    fn commit_failure_maps_a_non_disk_error_to_commit() {
        let mapped = commit_failure(&rusqlite::Error::QueryReturnedNoRows);

        assert!(matches!(mapped, StoreError::Commit(_)));
    }
}
