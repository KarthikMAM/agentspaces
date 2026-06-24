//! The on-disk schema: pragmas, table/index/virtual-table DDL, and the
//! encoding contract that maps domain events to and from `SQLite` rows.
//!
//! Centralizing the row encoding here keeps the writer (which inserts) and the
//! read pool / archivist (which read) from each re-deriving how a [`Card`] and
//! an [`Event`] map onto columns, so the on-disk representation has one
//! definition.

use agentspaces_core::{Card, Event, EventKind, Seq, StreamId, TaskId};
use rusqlite::{Connection, Row};

use crate::error::StoreError;

/// The fixed embedding dimension of the `vec_events` vector index.
///
/// Matches the `all-MiniLM-L6-v2` sentence-embedding model the local embedder
/// produces; the `vec0` table column is declared `float[EMBEDDING_DIM]`, so a
/// query vector of any other length is rejected by `SQLite` at bind time.
pub const EMBEDDING_DIM: usize = 384;

/// Pragmas applied to the single writer connection.
///
/// `auto_vacuum=INCREMENTAL` (set before any table is created, so it takes
/// effect on a fresh database) lets the archivist reclaim freed pages with a
/// bounded `PRAGMA incremental_vacuum` off the commit hot path, instead of a
/// full `VACUUM` that would rewrite the whole file under a long write lock and
/// head-of-line-block live commits. WAL gives concurrent readers a consistent
/// snapshot while the writer commits; `synchronous=NORMAL` is crash-consistent
/// on this local filesystem (a power loss may roll back the last un-checkpointed
/// transaction, which is accepted for a local tool); `foreign_keys=ON` enforces
/// the `events -> tasks`/`bodies` references; `busy_timeout` bounds lock
/// contention; `locking_mode=NORMAL` (not EXCLUSIVE) keeps the file lock
/// released so the read pool can open concurrent read-only connections.
const WRITER_PRAGMAS: &str = "\
PRAGMA auto_vacuum=INCREMENTAL;\
PRAGMA journal_mode=WAL;\
PRAGMA synchronous=NORMAL;\
PRAGMA foreign_keys=ON;\
PRAGMA busy_timeout=5000;\
PRAGMA locking_mode=NORMAL;";

/// Pragmas applied to each read-only connection.
///
/// A read-only connection cannot mutate, but it still honors foreign-key
/// declarations for query planning and needs the same busy timeout to wait out
/// a brief writer lock rather than failing fast.
const READER_PRAGMAS: &str = "\
PRAGMA foreign_keys=ON;\
PRAGMA busy_timeout=5000;\
PRAGMA query_only=ON;";

/// The core relational schema: the event spine, its indexes, content-addressed
/// bodies, the archival move-intent journal, and the preferences table.
const CORE_DDL: &str = "\
CREATE TABLE IF NOT EXISTS tasks (\
  task_id INTEGER PRIMARY KEY AUTOINCREMENT,\
  title TEXT NOT NULL,\
  tags TEXT NOT NULL DEFAULT '',\
  autopilot INTEGER NOT NULL DEFAULT 0,\
  workflow TEXT NOT NULL DEFAULT '',\
  state TEXT NOT NULL DEFAULT '',\
  tier INTEGER NOT NULL DEFAULT 0,\
  updated_at INTEGER NOT NULL\
) STRICT;\
CREATE TABLE IF NOT EXISTS bodies (\
  body_id INTEGER PRIMARY KEY AUTOINCREMENT,\
  hash BLOB NOT NULL UNIQUE,\
  codec INTEGER NOT NULL,\
  size_raw INTEGER NOT NULL,\
  refcount INTEGER NOT NULL DEFAULT 1,\
  data BLOB\
) STRICT;\
CREATE TABLE IF NOT EXISTS events (\
  seq INTEGER PRIMARY KEY AUTOINCREMENT,\
  task_id INTEGER NOT NULL REFERENCES tasks(task_id),\
  stream_id INTEGER NOT NULL,\
  parent_stream INTEGER,\
  ts INTEGER NOT NULL,\
  kind INTEGER NOT NULL,\
  card BLOB NOT NULL,\
  body_id INTEGER REFERENCES bodies(body_id)\
) STRICT;\
CREATE INDEX IF NOT EXISTS events_stream ON events(task_id, stream_id, seq);\
CREATE INDEX IF NOT EXISTS events_task_seq ON events(task_id, seq);\
CREATE VIRTUAL TABLE IF NOT EXISTS events_fts USING fts5(title, text, tokenize='unicode61');\
CREATE VIRTUAL TABLE IF NOT EXISTS tasks_fts USING fts5(title, tokenize='unicode61');\
CREATE TABLE IF NOT EXISTS move_intent (\
  task_id INTEGER NOT NULL,\
  window_lo INTEGER NOT NULL,\
  window_hi INTEGER NOT NULL,\
  phase INTEGER NOT NULL,\
  PRIMARY KEY(task_id, window_lo)\
) STRICT;\
CREATE TABLE IF NOT EXISTS prefs (\
  key TEXT PRIMARY KEY,\
  val TEXT NOT NULL\
) STRICT;";

/// Applies the writer pragmas and creates the relational + search schema.
///
/// Idempotent: every statement uses `IF NOT EXISTS`, so bootstrapping an
/// existing database is a no-op. The `vec0` virtual table is created separately
/// (it depends on the `sqlite-vec` extension having been registered before the
/// connection opened) so a vector-extension failure is isolated.
///
/// # Parameters
/// - `conn`: the writable connection to bootstrap.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if any pragma or DDL statement fails.
pub fn bootstrap_writer(conn: &Connection) -> Result<(), StoreError> {
    conn.execute_batch(WRITER_PRAGMAS)?;
    conn.execute_batch(CORE_DDL)?;
    create_vector_table(conn)?;

    Ok(())
}

/// Applies the read-only pragmas to a freshly opened read connection.
///
/// # Parameters
/// - `conn`: a connection opened with `SQLITE_OPEN_READ_ONLY`.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if applying the pragmas fails.
pub fn apply_reader_pragmas(conn: &Connection) -> Result<(), StoreError> {
    conn.execute_batch(READER_PRAGMAS)?;

    Ok(())
}

/// Creates the `vec0` brute-force vector index keyed by `events.seq`.
///
/// # Parameters
/// - `conn`: the writable connection (the `sqlite-vec` extension must already
///   be registered process-wide).
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the virtual-table creation fails (for
/// example when the `sqlite-vec` ABI is incompatible with the bundled `SQLite`).
pub fn create_vector_table(conn: &Connection) -> Result<(), StoreError> {
    let ddl = format!(
        "CREATE VIRTUAL TABLE IF NOT EXISTS vec_events USING \
         vec0(embedding float[{EMBEDDING_DIM}] distance_metric=cosine);"
    );
    conn.execute_batch(&ddl)?;

    Ok(())
}

/// Maps an event kind to its stable on-disk integer code.
///
/// The authoritative kind lives in the encoded `card` blob; this denormalized
/// column code lets future queries filter by kind without decoding every card.
///
/// # Parameters
/// - `kind`: the event kind to encode.
///
/// # Returns
/// A stable integer in `0..=6`, one per [`EventKind`] variant.
#[must_use]
pub fn kind_code(kind: EventKind) -> i64 {
    match kind {
        EventKind::Comment => 0,
        EventKind::ToolCall => 1,
        EventKind::AgentText => 2,
        EventKind::Thinking => 3,
        EventKind::Gate => 4,
        EventKind::Checkpoint => 5,
        EventKind::Status => 6,
    }
}

/// Encodes a card to the msgpack bytes stored in the `events.card` column.
///
/// # Parameters
/// - `card`: the normalized card to encode.
///
/// # Returns
/// The field-named msgpack encoding (schema-evolution safe).
///
/// # Errors
/// Returns [`StoreError::Encode`] if serialization fails.
pub fn encode_card(card: &Card) -> Result<Vec<u8>, StoreError> {
    let bytes = rmp_serde::to_vec_named(card)?;

    Ok(bytes)
}

/// Decodes one [`Event`] from a feed/query row.
///
/// The selected columns MUST be, in order: `seq`, `task_id`, `stream_id`,
/// `parent_stream`, `ts`, `card`, `body_id`.
///
/// # Parameters
/// - `row`: the `SQLite` row positioned at an `events` record.
///
/// # Returns
/// The decoded event, with the card deserialized from its msgpack blob.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if a column read fails or
/// [`StoreError::Decode`] if the card blob cannot be deserialized.
pub fn decode_event(row: &Row<'_>) -> Result<Event, StoreError> {
    let card_bytes: Vec<u8> = row.get(5)?;
    let card: Card = rmp_serde::from_slice(&card_bytes)?;

    Ok(Event {
        seq: Seq(row.get(0)?),
        task_id: TaskId(row.get(1)?),
        stream_id: StreamId(row.get(2)?),
        parent_stream: row.get::<_, Option<i64>>(3)?.map(StreamId),
        ts_micros: row.get(4)?,
        card,
        body_id: row.get(6)?,
    })
}

#[cfg(test)]
mod tests {
    use super::{EMBEDDING_DIM, bootstrap_writer, decode_event, encode_card, kind_code};
    use agentspaces_core::{Card, CardStatus, Event, EventKind, StreamId, TaskId};
    use rusqlite::Connection;

    /// Builds a completed `ToolCall` card carrying a small raw payload.
    fn sample_card() -> Card {
        Card {
            kind: EventKind::ToolCall,
            title: "edit".to_owned(),
            summary: Some("apply patch".to_owned()),
            tool: None,
            status: CardStatus::Completed,
            raw: vec![1, 2, 3],
        }
    }

    /// Opens an in-memory database with the schema bootstrapped.
    fn open_bootstrapped() -> Result<Connection, Box<dyn std::error::Error>> {
        let conn = Connection::open_in_memory()?;
        crate::vector::register_vector_extension();
        bootstrap_writer(&conn)?;

        Ok(conn)
    }

    #[test]
    fn bootstrap_is_idempotent() {
        let conn = open_bootstrapped().unwrap();

        bootstrap_writer(&conn).unwrap();

        let table_count: i64 = conn
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='events'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(table_count, 1);
    }

    #[test]
    fn bootstrap_creates_the_vector_table() {
        let conn = open_bootstrapped().unwrap();

        let exists: i64 = conn
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE name='vec_events'",
                [],
                |row| row.get(0),
            )
            .unwrap();

        assert_eq!(exists, 1);
    }

    #[test]
    fn every_event_kind_maps_to_a_distinct_code() {
        let kinds = [
            EventKind::Comment,
            EventKind::ToolCall,
            EventKind::AgentText,
            EventKind::Thinking,
            EventKind::Gate,
            EventKind::Checkpoint,
            EventKind::Status,
        ];

        let codes: Vec<i64> = kinds.into_iter().map(kind_code).collect();

        let mut sorted = codes.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), kinds.len());
    }

    #[test]
    fn embedding_dimension_matches_the_model() {
        assert_eq!(EMBEDDING_DIM, 384);
    }

    #[test]
    fn card_encodes_then_decodes_through_a_row() {
        let conn = open_bootstrapped().unwrap();
        let card = sample_card();
        conn.execute(
            "INSERT INTO tasks(task_id, title, updated_at) VALUES (1, 't', 0)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO events(task_id, stream_id, parent_stream, ts, kind, card, body_id) \
             VALUES (1, 2, NULL, 99, ?, ?, NULL)",
            rusqlite::params![kind_code(card.kind), encode_card(&card).unwrap()],
        )
        .unwrap();

        let event: Event = conn
            .query_row(
                "SELECT seq, task_id, stream_id, parent_stream, ts, card, body_id FROM events",
                [],
                |row| Ok(decode_event(row)),
            )
            .unwrap()
            .unwrap();

        assert_eq!(event.task_id, TaskId(1));
        assert_eq!(event.stream_id, StreamId(2));
        assert_eq!(event.ts_micros, 99);
        assert_eq!(event.card, card);
    }
}
