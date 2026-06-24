//! Crash-safe hot-to-cold archival behind a move-intent journal.
//!
//! Idle tasks are aged out of the hot store into an attached cold database in
//! bounded batches that release the writer between them, so a sweep never
//! head-of-line-blocks live commits beyond one batch's transaction. Because a
//! multi-database commit is not atomic as a set under WAL, each batch records
//! its intent in a hot-side journal before copying to cold; [`recover`] replays
//! any journal row left by a crash, idempotently, so no archived event is lost
//! and no body refcount is double-decremented.
//!
//! # Two-phase batch
//! 1. **Copy** (hot journal + cold insert): the window's events and bodies are
//!    copied to cold with the intent journaled — the only cross-database step.
//!    Inline bodies copy verbatim; a spilled (>256 KB) body's compressed bytes
//!    are read from its hot sidecar and inlined into cold so the cold copy is
//!    self-contained before the sidecar is pruned (no body is ever lost).
//! 2. **Purge** (hot only, atomic): the hot FTS5 and vector indexes are pruned,
//!    the hot events deleted, their body refcounts decremented (zero-refcount
//!    bodies and sidecars removed), the task demoted, and the journal cleared.

use std::collections::HashSet;
use std::path::Path;

use rusqlite::{Connection, params};

use crate::bodies::{self, BodyStore, Codec};
use crate::error::StoreError;

/// The cold-store schema, attached as the `cold` database.
const COLD_DDL: &str = "\
CREATE TABLE IF NOT EXISTS cold.cold_events (\
  seq INTEGER PRIMARY KEY,\
  task_id INTEGER NOT NULL,\
  stream_id INTEGER NOT NULL,\
  parent_stream INTEGER,\
  ts INTEGER NOT NULL,\
  kind INTEGER NOT NULL,\
  card BLOB NOT NULL,\
  body_id INTEGER\
) STRICT;\
CREATE TABLE IF NOT EXISTS cold.cold_bodies (\
  body_id INTEGER PRIMARY KEY,\
  hash BLOB NOT NULL UNIQUE,\
  codec INTEGER NOT NULL,\
  size_raw INTEGER NOT NULL,\
  data BLOB\
) STRICT;";

/// The journal phase recorded once a window's cold copy is committed.
const PHASE_COPIED: i64 = 1;

/// The move counts from one archival batch.
///
/// # Invariants
/// `tasks_archived` is `0` or `1` per batch (one task is processed at a time);
/// `events_moved == 0 && tasks_archived == 0` means the sweep found no more
/// idle tasks and is complete.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ArchiveBatchOutcome {
    /// Tasks demoted to cold this batch (`0` or `1`).
    pub tasks_archived: u64,
    /// Hot events moved to cold this batch.
    pub events_moved: u64,
    /// Hot bodies pruned (refcount reached zero) this batch.
    pub bodies_pruned: u64,
    /// Hot bytes reclaimed from pruned bodies this batch.
    pub bytes_reclaimed: u64,
}

/// Attaches the cold database and creates its schema.
///
/// Run once at store open, outside any transaction (`SQLite` forbids `ATTACH`
/// inside one), so every later writer transaction can reference `cold.*`.
///
/// # Parameters
/// - `conn`: the writable connection.
/// - `cold_path`: the cold database file path.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the attach or schema creation fails.
pub fn bootstrap_cold(conn: &Connection, cold_path: &Path) -> Result<(), StoreError> {
    conn.execute("ATTACH DATABASE ?1 AS cold", [path_text(cold_path)?])?;
    conn.execute_batch(COLD_DDL)?;

    Ok(())
}

/// Replays every journaled move left by a crash, idempotently.
///
/// # Parameters
/// - `conn`: the writable connection (with `cold` attached).
/// - `body_store`: the sidecar store for spilled-body removal.
///
/// # Returns
/// The number of journaled windows recovered.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if a replay query fails or
/// [`StoreError::Io`] if a sidecar removal fails.
pub fn recover(conn: &mut Connection, body_store: &BodyStore) -> Result<u64, StoreError> {
    let windows = pending_windows(conn)?;
    let recovered = u64::try_from(windows.len()).unwrap_or(u64::MAX);

    for window in windows {
        redo_copy(conn, body_store, &window)?;
        purge(conn, body_store, &window)?;
    }

    Ok(recovered)
}

/// Reclaims freed pages and compacts the search index off the commit hot path.
///
/// Run once after a sweep drains — never per batch — so the maintenance cannot
/// head-of-line-block a live durable commit: FTS5 `'optimize'` merges the index
/// b-trees so `MATCH` latency does not degrade across archival cycles,
/// `incremental_vacuum` returns the pages freed by the archived rows (the schema
/// sets `auto_vacuum=INCREMENTAL`, so this is bounded rather than a full-file
/// `VACUUM` rewrite under a long write lock), and a truncating WAL checkpoint
/// bounds the `-wal` file. Idempotent: a no-op sweep reclaims nothing.
///
/// # Parameters
/// - `conn`: the writable connection (with `cold` attached).
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the optimize or vacuum statements fail. A
/// busy checkpoint is reported in the PRAGMA's result set, not as an error, so
/// reader contention does not fail the reclaim.
pub fn reclaim(conn: &Connection) -> Result<(), StoreError> {
    conn.execute_batch(
        "INSERT INTO events_fts(events_fts) VALUES('optimize');\
         INSERT INTO tasks_fts(tasks_fts) VALUES('optimize');\
         PRAGMA incremental_vacuum;\
         PRAGMA wal_checkpoint(TRUNCATE);",
    )?;

    Ok(())
}

/// Archives one bounded batch of the oldest idle task's events.
///
/// # Parameters
/// - `conn`: the writable connection (with `cold` attached).
/// - `body_store`: the sidecar store for spilled-body removal.
/// - `before_micros`: tasks last active before this timestamp are archivable.
/// - `max_rows`: the maximum events moved this batch.
///
/// # Returns
/// The batch's move counts; an all-zero outcome means no idle task remained.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if a batch query fails or [`StoreError::Io`]
/// if a sidecar removal fails.
pub fn archive_batch(
    conn: &mut Connection,
    body_store: &BodyStore,
    before_micros: i64,
    max_rows: usize,
) -> Result<ArchiveBatchOutcome, StoreError> {
    let Some(task_id) = next_idle_task(conn, before_micros)? else {
        return Ok(ArchiveBatchOutcome::default());
    };

    let window = plan_window(conn, task_id, max_rows)?;
    let Some(window) = window else {
        return demote_empty_task(conn, task_id);
    };

    copy_phase(conn, body_store, &window)?;

    purge(conn, body_store, &window)
}

/// The task and seq range one batch moves.
#[derive(Clone, Copy, Debug)]
struct MoveWindow {
    /// The task whose events are moving.
    task_id: i64,
    /// The lowest seq in the window.
    lo: i64,
    /// The highest seq in the window.
    hi: i64,
}

impl MoveWindow {
    /// The positional bind values selecting this window's rows: `(task_id, lo, hi)`.
    ///
    /// The single definition of the window's bind triple, shared by every batch
    /// statement whose row predicate is `task_id = ?1 AND seq BETWEEN ?2 AND ?3`,
    /// so the triple is never repeated verbatim across the archival path.
    ///
    /// # Returns
    /// The task id, low seq, and high seq, in positional bind order (`?1`–`?3`).
    fn bounds(&self) -> [i64; 3] {
        [self.task_id, self.lo, self.hi]
    }

    /// The window bind triple plus a trailing codec discriminator at `?4`.
    ///
    /// Extends [`MoveWindow::bounds`] for the two statements that additionally
    /// filter on `bodies.codec`, keeping the codec at `?4` so both share the one
    /// triple-first bind order.
    ///
    /// # Parameters
    /// - `codec`: the codec discriminator bound at `?4`.
    ///
    /// # Returns
    /// `(task_id, lo, hi, codec)`, in positional bind order (`?1`–`?4`).
    fn bounds_with_codec(&self, codec: i64) -> [i64; 4] {
        [self.task_id, self.lo, self.hi, codec]
    }
}

/// Finds the oldest idle hot task, if any.
///
/// # Parameters
/// - `conn`: the writable connection.
/// - `before_micros`: the idle cutoff timestamp.
///
/// # Returns
/// The task id of the oldest idle hot task, or `None` when none remain.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the query fails.
fn next_idle_task(conn: &Connection, before_micros: i64) -> Result<Option<i64>, StoreError> {
    let mut stmt = conn.prepare(
        "SELECT task_id FROM tasks WHERE tier = 0 AND updated_at < ?1 \
         ORDER BY updated_at, task_id LIMIT 1",
    )?;
    let mut rows = stmt.query([before_micros])?;

    match rows.next()? {
        Some(row) => Ok(Some(row.get(0)?)),
        None => Ok(None),
    }
}

/// Plans the next window of up to `max_rows` of a task's oldest hot events.
///
/// # Parameters
/// - `conn`: the writable connection.
/// - `task_id`: the task being archived.
/// - `max_rows`: the per-batch event cap.
///
/// # Returns
/// The seq window, or `None` when the task has no hot events left.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the query fails.
fn plan_window(
    conn: &Connection,
    task_id: i64,
    max_rows: usize,
) -> Result<Option<MoveWindow>, StoreError> {
    let mut stmt = conn.prepare(
        "SELECT min(seq), max(seq) FROM (SELECT seq FROM events WHERE task_id = ?1 \
         ORDER BY seq LIMIT ?2)",
    )?;
    let bounds: (Option<i64>, Option<i64>) = stmt
        .query_row(params![task_id, batch_limit(max_rows)], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;

    match bounds {
        (Some(lo), Some(hi)) => Ok(Some(MoveWindow { task_id, lo, hi })),
        _ => Ok(None),
    }
}

/// Demotes a task that has no hot events left to the cold tier.
///
/// # Parameters
/// - `conn`: the writable connection.
/// - `task_id`: the empty idle task.
///
/// # Returns
/// An outcome crediting one archived task.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the tier update fails.
fn demote_empty_task(conn: &Connection, task_id: i64) -> Result<ArchiveBatchOutcome, StoreError> {
    set_cold_tier(conn, task_id)?;

    Ok(ArchiveBatchOutcome {
        tasks_archived: 1,
        ..ArchiveBatchOutcome::default()
    })
}

/// Phase one: journals the intent and copies the window to cold (cross-database).
///
/// # Parameters
/// - `conn`: the writable connection.
/// - `body_store`: the sidecar store spill bodies' bytes are read from for
///   inlining into cold.
/// - `window`: the task and seq range to copy.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the journal or copy fails, or
/// [`StoreError::Io`] / [`StoreError::NotFound`] if a spill sidecar read fails.
fn copy_phase(
    conn: &mut Connection,
    body_store: &BodyStore,
    window: &MoveWindow,
) -> Result<(), StoreError> {
    let tx = conn.transaction()?;
    journal_intent(&tx, window)?;
    copy_to_cold(&tx, body_store, window)?;

    tx.commit()?;

    Ok(())
}

/// Re-copies a window to cold during recovery, without re-journaling.
///
/// # Parameters
/// - `conn`: the writable connection.
/// - `body_store`: the sidecar store spill bodies' bytes are read from when a
///   cold copy is still missing.
/// - `window`: the journaled window.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the copy fails, or [`StoreError::Io`] /
/// [`StoreError::NotFound`] if a spill sidecar read fails.
fn redo_copy(
    conn: &mut Connection,
    body_store: &BodyStore,
    window: &MoveWindow,
) -> Result<(), StoreError> {
    let tx = conn.transaction()?;
    copy_to_cold(&tx, body_store, window)?;

    tx.commit()?;

    Ok(())
}

/// Records the move intent so a crash mid-copy can be replayed.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `window`: the window being moved.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the journal insert fails.
fn journal_intent(conn: &Connection, window: &MoveWindow) -> Result<(), StoreError> {
    conn.execute(
        "INSERT OR REPLACE INTO move_intent(task_id, window_lo, window_hi, phase) \
         VALUES (?1, ?2, ?3, ?4)",
        params![window.task_id, window.lo, window.hi, PHASE_COPIED],
    )?;

    Ok(())
}

/// Copies a window's events and their bodies into the cold store, idempotently.
///
/// Inline (`Zstd`/`Raw`) bodies carry their bytes in the `data` column, so they
/// copy verbatim. A spill (`ZstdSpill`) body's bytes live only in a hot sidecar
/// that the purge phase deletes, so its compressed bytes are read from the
/// sidecar and inlined into `cold.cold_bodies.data` as a `Zstd` body — making
/// the cold copy self-contained before the sidecar is pruned (the body is the
/// display source of truth, so losing it would violate the no-body-lost
/// archival contract).
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `body_store`: the sidecar store spill bodies' bytes are read from.
/// - `window`: the window to copy.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if a copy fails, or [`StoreError::Io`] /
/// [`StoreError::NotFound`] if a spill sidecar read fails.
fn copy_to_cold(
    conn: &Connection,
    body_store: &BodyStore,
    window: &MoveWindow,
) -> Result<(), StoreError> {
    copy_events_to_cold(conn, window)?;
    copy_inline_bodies_to_cold(conn, window)?;
    copy_spill_bodies_to_cold(conn, body_store, window)?;

    Ok(())
}

/// Copies the window's events to cold, idempotent on replay.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `window`: the window to copy.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the copy fails.
fn copy_events_to_cold(conn: &Connection, window: &MoveWindow) -> Result<(), StoreError> {
    conn.execute(
        "INSERT OR IGNORE INTO cold.cold_events \
         SELECT seq, task_id, stream_id, parent_stream, ts, kind, card, body_id FROM events \
         WHERE task_id = ?1 AND seq BETWEEN ?2 AND ?3",
        rusqlite::params_from_iter(window.bounds()),
    )?;

    Ok(())
}

/// Copies the window's inline (non-spill) bodies to cold verbatim.
///
/// Inline bodies carry their bytes in `data`, so a direct `SELECT` copy is
/// self-contained. Spill bodies are excluded here and handled separately.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `window`: the window whose inline bodies are copied.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the copy fails.
fn copy_inline_bodies_to_cold(conn: &Connection, window: &MoveWindow) -> Result<(), StoreError> {
    conn.execute(
        "INSERT OR IGNORE INTO cold.cold_bodies \
         SELECT body_id, hash, codec, size_raw, data FROM bodies \
         WHERE codec != ?4 AND body_id IN \
         (SELECT DISTINCT body_id FROM events \
          WHERE task_id = ?1 AND seq BETWEEN ?2 AND ?3 AND body_id IS NOT NULL)",
        rusqlite::params_from_iter(window.bounds_with_codec(Codec::ZstdSpill.as_code())),
    )?;

    Ok(())
}

/// Inlines each spill body's sidecar bytes into cold so the copy survives the
/// hot sidecar's later deletion.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `body_store`: the sidecar store the compressed bytes are read from.
/// - `window`: the window whose spill bodies are inlined.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if a copy fails, or [`StoreError::Io`] /
/// [`StoreError::NotFound`] if a sidecar read fails.
fn copy_spill_bodies_to_cold(
    conn: &Connection,
    body_store: &BodyStore,
    window: &MoveWindow,
) -> Result<(), StoreError> {
    for (body_id, hash, size_raw) in spill_bodies_in_window(conn, window)? {
        inline_spill_into_cold(conn, body_store, body_id, &hash, size_raw)?;
    }

    Ok(())
}

/// One spilled body referenced by a window: its row id, content address, and
/// original size.
type SpillBody = (i64, [u8; bodies::HASH_BYTES], i64);

/// Reads the spill bodies referenced by the window's events.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `window`: the window to scan.
///
/// # Returns
/// The `(body_id, hash, size_raw)` tuples of the window's spill bodies.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the query fails or
/// [`StoreError::InvalidInput`] for a malformed stored hash.
fn spill_bodies_in_window(
    conn: &Connection,
    window: &MoveWindow,
) -> Result<Vec<SpillBody>, StoreError> {
    let mut stmt = conn.prepare(
        "SELECT body_id, hash, size_raw FROM bodies WHERE codec = ?4 AND body_id IN \
         (SELECT DISTINCT body_id FROM events \
          WHERE task_id = ?1 AND seq BETWEEN ?2 AND ?3 AND body_id IS NOT NULL)",
    )?;
    let rows = stmt.query_map(
        rusqlite::params_from_iter(window.bounds_with_codec(Codec::ZstdSpill.as_code())),
        |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, Vec<u8>>(1)?,
                row.get::<_, i64>(2)?,
            ))
        },
    )?;

    collect_spill_bodies(rows)
}

/// Materializes spill-body rows, converting each hash blob to a fixed array.
///
/// # Parameters
/// - `rows`: the `(body_id, hash_blob, size_raw)` rows.
///
/// # Returns
/// The decoded spill bodies.
///
/// # Errors
/// Returns the first [`StoreError::Sqlite`] or [`StoreError::InvalidInput`].
fn collect_spill_bodies<I>(rows: I) -> Result<Vec<SpillBody>, StoreError>
where
    I: Iterator<Item = rusqlite::Result<(i64, Vec<u8>, i64)>>,
{
    let mut out = Vec::new();

    for row in rows {
        let (body_id, blob, size_raw) = row?;
        out.push((body_id, bodies::to_hash16(&blob)?, size_raw));
    }

    Ok(out)
}

/// Inlines one spill body's compressed bytes into cold, unless already copied.
///
/// The cold-existence guard keeps recovery idempotent: a replay after the cold
/// copy committed but the purge crashed (which may have deleted the sidecar)
/// skips the now-absent sidecar read because the bytes are already in cold.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `body_store`: the sidecar store the compressed bytes are read from.
/// - `body_id`: the body row id.
/// - `hash`: the body's content address.
/// - `size_raw`: the original uncompressed length.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if a query fails, or [`StoreError::Io`] /
/// [`StoreError::NotFound`] if the sidecar read fails.
fn inline_spill_into_cold(
    conn: &Connection,
    body_store: &BodyStore,
    body_id: i64,
    hash: &[u8; bodies::HASH_BYTES],
    size_raw: i64,
) -> Result<(), StoreError> {
    if cold_body_exists(conn, body_id)? {
        return Ok(());
    }

    let compressed = body_store.read_spill_compressed(hash)?;
    conn.execute(
        "INSERT OR IGNORE INTO cold.cold_bodies(body_id, hash, codec, size_raw, data) \
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            body_id,
            hash.as_slice(),
            Codec::Zstd.as_code(),
            size_raw,
            compressed
        ],
    )?;

    Ok(())
}

/// Reports whether a body has already been copied to the cold store.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `body_id`: the candidate body row id.
///
/// # Returns
/// `true` when `cold.cold_bodies` already holds the row.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the lookup fails.
fn cold_body_exists(conn: &Connection, body_id: i64) -> Result<bool, StoreError> {
    let count: i64 = conn.query_row(
        "SELECT count(*) FROM cold.cold_bodies WHERE body_id = ?1",
        [body_id],
        |row| row.get(0),
    )?;

    Ok(count > 0)
}

/// Phase two: prunes hot indexes, deletes hot events, GCs bodies, clears journal.
///
/// Runs entirely against the hot database, so the whole phase commits atomically.
///
/// # Parameters
/// - `conn`: the writable connection.
/// - `body_store`: the sidecar store for spilled-body removal.
/// - `window`: the window to purge from hot.
///
/// # Returns
/// The batch's move counts.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if a query fails or [`StoreError::Io`] if a
/// sidecar removal fails.
fn purge(
    conn: &mut Connection,
    body_store: &BodyStore,
    window: &MoveWindow,
) -> Result<ArchiveBatchOutcome, StoreError> {
    let tx = conn.transaction()?;
    prune_indexes(&tx, window)?;
    let deleted = delete_hot_events(&tx, window)?;
    let events_moved = u64::try_from(deleted.len()).unwrap_or(u64::MAX);
    let body_ids: Vec<i64> = deleted.into_iter().flatten().collect();
    decrement_refcounts(&tx, &body_ids)?;
    let reclaimed = gc_dereferenced_bodies(&tx, body_store, &body_ids)?;
    let tasks_archived = finalize_task(&tx, window.task_id)?;
    clear_intent(&tx, window)?;

    tx.commit()?;

    Ok(ArchiveBatchOutcome {
        tasks_archived,
        events_moved,
        bodies_pruned: reclaimed.0,
        bytes_reclaimed: reclaimed.1,
    })
}

/// Deletes the window's FTS5 and vector index entries.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `window`: the window whose hot index rows are pruned.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if a delete fails.
fn prune_indexes(conn: &Connection, window: &MoveWindow) -> Result<(), StoreError> {
    let selector = "rowid IN (SELECT seq FROM events WHERE task_id = ?1 AND seq BETWEEN ?2 AND ?3)";
    conn.execute(
        &format!("DELETE FROM events_fts WHERE {selector}"),
        rusqlite::params_from_iter(window.bounds()),
    )?;
    conn.execute(
        &format!("DELETE FROM vec_events WHERE {selector}"),
        rusqlite::params_from_iter(window.bounds()),
    )?;

    Ok(())
}

/// Deletes the window's hot events, returning each deleted event's body id.
///
/// The `RETURNING` clause makes the move idempotent: a replay over an
/// already-deleted window returns nothing, so no body is double-decremented and
/// no event is double-counted. One entry is returned per deleted event — `None`
/// for a body-less event — so the caller counts moves by length and decrements
/// refcounts only for the referenced bodies.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `window`: the window to delete from hot.
///
/// # Returns
/// One optional body id per deleted event, in delete order.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the delete fails.
fn delete_hot_events(
    conn: &Connection,
    window: &MoveWindow,
) -> Result<Vec<Option<i64>>, StoreError> {
    let mut stmt = conn.prepare(
        "DELETE FROM events WHERE task_id = ?1 AND seq BETWEEN ?2 AND ?3 RETURNING body_id",
    )?;
    let rows = stmt.query_map(rusqlite::params_from_iter(window.bounds()), |row| {
        row.get::<_, Option<i64>>(0)
    })?;

    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(StoreError::from)
}

/// Decrements the refcount of every referenced body, once per reference.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `body_ids`: the body ids of the deleted events (with multiplicity).
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if an update fails.
fn decrement_refcounts(conn: &Connection, body_ids: &[i64]) -> Result<(), StoreError> {
    for body_id in body_ids {
        conn.execute(
            "UPDATE bodies SET refcount = refcount - 1 WHERE body_id = ?1",
            [body_id],
        )?;
    }

    Ok(())
}

/// Deletes now-dereferenced bodies and their sidecars among the touched ids.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `body_store`: the sidecar store for spilled-body removal.
/// - `body_ids`: the bodies whose refcounts were just decremented.
///
/// # Returns
/// The count of pruned bodies and the bytes reclaimed.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if a query fails or [`StoreError::Io`] if a
/// sidecar removal fails.
fn gc_dereferenced_bodies(
    conn: &Connection,
    body_store: &BodyStore,
    body_ids: &[i64],
) -> Result<(u64, u64), StoreError> {
    let mut pruned = 0;
    let mut bytes = 0;

    for body_id in dedup(body_ids) {
        if let Some(reclaimed) = prune_body_if_dead(conn, body_store, body_id)? {
            pruned += 1;
            bytes += reclaimed;
        }
    }

    Ok((pruned, bytes))
}

/// Prunes one body and its sidecar when its refcount has reached zero.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `body_store`: the sidecar store for spilled-body removal.
/// - `body_id`: the candidate body.
///
/// # Returns
/// `Some(bytes_reclaimed)` when the body was dead and pruned, else `None`.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if a query fails or [`StoreError::Io`] if the
/// sidecar removal fails.
fn prune_body_if_dead(
    conn: &Connection,
    body_store: &BodyStore,
    body_id: i64,
) -> Result<Option<u64>, StoreError> {
    let Some((codec, size_raw, hash)) = dead_body(conn, body_id)? else {
        return Ok(None);
    };

    bodies::delete_body_row(body_store, conn, body_id, codec, &hash)?;

    Ok(Some(size_raw))
}

/// One dead body's prune metadata: its codec, raw size, and content address.
type DeadBody = (Codec, u64, [u8; bodies::HASH_BYTES]);

/// Reads a body's prune metadata when its refcount has reached zero.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `body_id`: the candidate body.
///
/// # Returns
/// The codec, raw size, and content address when dead, else `None`.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the query fails or
/// [`StoreError::InvalidInput`] for a malformed codec or hash.
fn dead_body(conn: &Connection, body_id: i64) -> Result<Option<DeadBody>, StoreError> {
    let mut stmt = conn
        .prepare("SELECT codec, size_raw, hash FROM bodies WHERE body_id = ?1 AND refcount <= 0")?;
    let mut rows = stmt.query([body_id])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };

    Ok(Some(read_dead_body(row)?))
}

/// Decodes a dead-body row into its prune metadata.
///
/// # Parameters
/// - `row`: a `(codec, size_raw, hash)` row.
///
/// # Returns
/// The codec, raw size, and content address.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] on a read failure, or
/// [`StoreError::InvalidInput`] for a malformed codec or hash length.
fn read_dead_body(row: &rusqlite::Row<'_>) -> Result<DeadBody, StoreError> {
    let codec = Codec::from_code(row.get(0)?)?;
    let size_raw = u64::try_from(row.get::<_, i64>(1)?).unwrap_or(0);
    let blob: Vec<u8> = row.get(2)?;
    let hash = bodies::to_hash16(&blob)?;

    Ok((codec, size_raw, hash))
}

/// Demotes the task to cold when it has no hot events left.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `task_id`: the task being archived.
///
/// # Returns
/// `1` when the task was demoted this call, else `0`.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if a query fails.
fn finalize_task(conn: &Connection, task_id: i64) -> Result<u64, StoreError> {
    if hot_event_count(conn, task_id)? > 0 {
        return Ok(0);
    }

    set_cold_tier(conn, task_id)?;

    Ok(1)
}

/// Counts a task's remaining hot events.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `task_id`: the task to count.
///
/// # Returns
/// The number of hot events still referencing the task.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the count fails.
fn hot_event_count(conn: &Connection, task_id: i64) -> Result<i64, StoreError> {
    let count = conn.query_row(
        "SELECT count(*) FROM events WHERE task_id = ?1",
        [task_id],
        |row| row.get(0),
    )?;

    Ok(count)
}

/// Marks a task as cold-tier.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `task_id`: the task to demote.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the update fails.
fn set_cold_tier(conn: &Connection, task_id: i64) -> Result<(), StoreError> {
    conn.execute("UPDATE tasks SET tier = 1 WHERE task_id = ?1", [task_id])?;

    Ok(())
}

/// Clears a window's move-intent journal row.
///
/// # Parameters
/// - `conn`: the open transaction's connection.
/// - `window`: the journaled window to clear.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the delete fails.
fn clear_intent(conn: &Connection, window: &MoveWindow) -> Result<(), StoreError> {
    conn.execute(
        "DELETE FROM move_intent WHERE task_id = ?1 AND window_lo = ?2",
        params![window.task_id, window.lo],
    )?;

    Ok(())
}

/// Reads every journaled window awaiting recovery.
///
/// # Parameters
/// - `conn`: the writable connection.
///
/// # Returns
/// The pending windows, in journal order.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the query fails.
fn pending_windows(conn: &Connection) -> Result<Vec<MoveWindow>, StoreError> {
    let mut stmt = conn.prepare(
        "SELECT task_id, window_lo, window_hi FROM move_intent ORDER BY task_id, window_lo",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok(MoveWindow {
            task_id: row.get(0)?,
            lo: row.get(1)?,
            hi: row.get(2)?,
        })
    })?;

    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(StoreError::from)
}

/// Deduplicates body ids while preserving first-seen order.
///
/// # Parameters
/// - `body_ids`: the ids, possibly with repeats.
///
/// # Returns
/// The unique ids.
fn dedup(body_ids: &[i64]) -> Vec<i64> {
    let mut seen = HashSet::new();

    body_ids
        .iter()
        .copied()
        .filter(|id| seen.insert(*id))
        .collect()
}

/// Clamps a `usize` batch cap into the `i64` `SQLite` `LIMIT` type.
///
/// # Parameters
/// - `max_rows`: the requested per-batch cap.
///
/// # Returns
/// `max_rows` as `i64`, saturated at `i64::MAX`.
fn batch_limit(max_rows: usize) -> i64 {
    i64::try_from(max_rows).unwrap_or(i64::MAX)
}

/// Renders a path as UTF-8 text for the `ATTACH` statement.
///
/// # Parameters
/// - `path`: the cold database path.
///
/// # Returns
/// The path as a string slice owned copy.
///
/// # Errors
/// Returns [`StoreError::InvalidInput`] if the path is not valid UTF-8.
fn path_text(path: &Path) -> Result<String, StoreError> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| StoreError::InvalidInput("cold database path is not valid UTF-8".to_owned()))
}

#[cfg(test)]
mod tests {
    use super::{ArchiveBatchOutcome, archive_batch, bootstrap_cold, recover};
    use crate::bodies::{BodyStore, Codec, compress, content_hash, decompress};
    use crate::error::StoreError;
    use crate::schema::bootstrap_writer;
    use crate::vector::register_vector_extension;
    use rusqlite::{Connection, params};
    use tempfile::TempDir;

    /// Opens a hot database with the cold archive attached and both schemas
    /// bootstrapped.
    fn open_with_cold(dir: &TempDir) -> Result<Connection, Box<dyn std::error::Error>> {
        register_vector_extension();
        let conn = Connection::open(dir.path().join("hot.db"))?;
        bootstrap_writer(&conn)?;
        bootstrap_cold(&conn, &dir.path().join("cold.db"))?;

        Ok(conn)
    }

    /// Seeds a task with `count` bodiless events at the given last-activity time.
    fn seed_task_with_events(
        conn: &Connection,
        task_id: i64,
        count: i64,
        updated_at: i64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        conn.execute(
            "INSERT INTO tasks(task_id, title, updated_at) VALUES (?1, 't', ?2)",
            params![task_id, updated_at],
        )?;

        for _ in 0..count {
            conn.execute(
                "INSERT INTO events(task_id, stream_id, ts, kind, card) VALUES (?1, 0, 0, 0, x'00')",
                [task_id],
            )?;
        }

        Ok(())
    }

    #[test]
    fn archive_batch_moves_events_and_demotes_a_fully_drained_task() {
        let dir = TempDir::new().unwrap();
        let mut conn = open_with_cold(&dir).unwrap();
        let body_store = BodyStore::new(dir.path().join("bodies")).unwrap();
        seed_task_with_events(&conn, 1, 3, 0).unwrap();

        let outcome = archive_batch(&mut conn, &body_store, 100, 256).unwrap();

        let cold: i64 = conn
            .query_row("SELECT count(*) FROM cold.cold_events", [], |r| r.get(0))
            .unwrap();
        let tier: i64 = conn
            .query_row("SELECT tier FROM tasks WHERE task_id = 1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(outcome.events_moved, 3);
        assert_eq!(outcome.tasks_archived, 1);
        assert_eq!(cold, 3);
        assert_eq!(tier, 1);
    }

    #[test]
    fn archive_batch_bounds_each_batch_to_max_rows() {
        let dir = TempDir::new().unwrap();
        let mut conn = open_with_cold(&dir).unwrap();
        let body_store = BodyStore::new(dir.path().join("bodies")).unwrap();
        seed_task_with_events(&conn, 1, 5, 0).unwrap();

        let outcome = archive_batch(&mut conn, &body_store, 100, 2).unwrap();

        assert_eq!(outcome.events_moved, 2);
        assert_eq!(outcome.tasks_archived, 0);
    }

    #[test]
    fn archive_batch_returns_zero_when_no_idle_task_remains() {
        let dir = TempDir::new().unwrap();
        let mut conn = open_with_cold(&dir).unwrap();
        let body_store = BodyStore::new(dir.path().join("bodies")).unwrap();
        seed_task_with_events(&conn, 1, 1, 500).unwrap();

        let outcome = archive_batch(&mut conn, &body_store, 100, 256).unwrap();

        assert_eq!(outcome, ArchiveBatchOutcome::default());
    }

    #[test]
    fn archive_batch_prunes_indexes_and_decrements_body_refcount() {
        let dir = TempDir::new().unwrap();
        let mut conn = open_with_cold(&dir).unwrap();
        let body_store = BodyStore::new(dir.path().join("bodies")).unwrap();
        conn.execute(
            "INSERT INTO tasks(task_id, title, updated_at) VALUES (1, 't', 0)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO bodies(body_id, hash, codec, size_raw, refcount, data) \
             VALUES (1, ?1, ?2, 9, 1, x'00')",
            params![[1_u8; 16].as_slice(), Codec::Zstd.as_code()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO events(seq, task_id, stream_id, ts, kind, card, body_id) \
             VALUES (7, 1, 0, 0, 0, x'00', 1)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO events_fts(rowid, title, text) VALUES (7, 't', 'b')",
            [],
        )
        .unwrap();

        let outcome = archive_batch(&mut conn, &body_store, 100, 256).unwrap();

        let bodies: i64 = conn
            .query_row("SELECT count(*) FROM bodies", [], |r| r.get(0))
            .unwrap();
        let fts: i64 = conn
            .query_row("SELECT count(*) FROM events_fts", [], |r| r.get(0))
            .unwrap();
        assert_eq!(outcome.bodies_pruned, 1);
        assert_eq!(outcome.bytes_reclaimed, 9);
        assert_eq!(bodies, 0);
        assert_eq!(fts, 0);
    }

    #[test]
    fn archived_spill_body_keeps_its_bytes_recoverable_from_cold() {
        let dir = TempDir::new().unwrap();
        let mut conn = open_with_cold(&dir).unwrap();
        let body_store = BodyStore::new(dir.path().join("bodies")).unwrap();
        let raw = vec![3_u8; 300 * 1024];
        let hash = content_hash(&raw);
        body_store
            .write_spill(&hash, &compress(&raw).unwrap())
            .unwrap();
        conn.execute(
            "INSERT INTO tasks(task_id, title, updated_at) VALUES (1, 't', 0)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO bodies(body_id, hash, codec, size_raw, refcount, data) \
             VALUES (1, ?1, ?2, ?3, 1, NULL)",
            params![
                hash.as_slice(),
                Codec::ZstdSpill.as_code(),
                i64::try_from(raw.len()).unwrap()
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO events(seq, task_id, stream_id, ts, kind, card, body_id) \
             VALUES (7, 1, 0, 0, 0, x'00', 1)",
            [],
        )
        .unwrap();

        archive_batch(&mut conn, &body_store, 100, 256).unwrap();

        let (codec, size_raw, data): (i64, i64, Option<Vec<u8>>) = conn
            .query_row(
                "SELECT codec, size_raw, data FROM cold.cold_bodies WHERE body_id = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        let data = data.expect("cold spill body must carry inline bytes, not NULL");
        let restored = decompress(
            Codec::from_code(codec).unwrap(),
            &data,
            usize::try_from(size_raw).unwrap(),
        )
        .unwrap();
        assert_eq!(restored, raw);
        assert!(!body_store.spill_path(&hash).exists());
    }

    #[test]
    fn recover_replays_a_lingering_journal_idempotently() {
        let dir = TempDir::new().unwrap();
        let mut conn = open_with_cold(&dir).unwrap();
        let body_store = BodyStore::new(dir.path().join("bodies")).unwrap();
        seed_task_with_events(&conn, 1, 2, 0).unwrap();
        conn.execute(
            "INSERT INTO move_intent(task_id, window_lo, window_hi, phase) VALUES (1, 1, 2, 1)",
            [],
        )
        .unwrap();

        let recovered = recover(&mut conn, &body_store).unwrap();

        let hot: i64 = conn
            .query_row("SELECT count(*) FROM events", [], |r| r.get(0))
            .unwrap();
        let pending: i64 = conn
            .query_row("SELECT count(*) FROM move_intent", [], |r| r.get(0))
            .unwrap();
        assert_eq!(recovered, 1);
        assert_eq!(hot, 0);
        assert_eq!(pending, 0);
    }

    #[test]
    fn recover_is_a_no_op_when_no_journal_rows_exist() {
        let dir = TempDir::new().unwrap();
        let mut conn = open_with_cold(&dir).unwrap();
        let body_store = BodyStore::new(dir.path().join("bodies")).unwrap();

        let recovered = recover(&mut conn, &body_store).unwrap();

        assert_eq!(recovered, 0);
    }

    #[test]
    fn recover_skips_a_spill_body_already_present_in_cold() {
        let dir = TempDir::new().unwrap();
        let mut conn = open_with_cold(&dir).unwrap();
        let body_store = BodyStore::new(dir.path().join("bodies")).unwrap();
        let raw = b"already in cold".to_vec();
        let hash = content_hash(&raw);
        let size_raw = i64::try_from(raw.len()).unwrap();
        // A spill row whose sidecar is intentionally ABSENT: the idempotent skip
        // must short-circuit on the existing cold copy WITHOUT reading the
        // sidecar (a non-skip would read the missing sidecar and fail).
        conn.execute(
            "INSERT INTO tasks(task_id, title, updated_at) VALUES (1, 't', 0)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO bodies(body_id, hash, codec, size_raw, refcount, data) \
             VALUES (1, ?1, ?2, ?3, 1, NULL)",
            params![hash.as_slice(), Codec::ZstdSpill.as_code(), size_raw],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO events(seq, task_id, stream_id, ts, kind, card, body_id) \
             VALUES (7, 1, 0, 0, 0, x'00', 1)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO cold.cold_bodies(body_id, hash, codec, size_raw, data) \
             VALUES (1, ?1, ?2, ?3, x'01')",
            params![hash.as_slice(), Codec::Zstd.as_code(), size_raw],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO move_intent(task_id, window_lo, window_hi, phase) VALUES (1, 7, 7, 1)",
            [],
        )
        .unwrap();

        let recovered = recover(&mut conn, &body_store).unwrap();

        assert_eq!(recovered, 1);
    }

    #[cfg(unix)]
    #[test]
    fn path_text_rejects_a_non_utf8_path() {
        use std::os::unix::ffi::OsStrExt;

        let invalid = std::ffi::OsStr::from_bytes(&[0xff, 0xfe]);
        let path = std::path::Path::new(invalid);

        let result = super::path_text(path);

        assert!(matches!(result, Err(StoreError::InvalidInput(_))));
    }
}
