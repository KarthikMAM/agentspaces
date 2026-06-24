//! The read path: a pool of read-only connections plus the queries they serve.
//!
//! Reads never touch the writer's connection. Each query checks out a
//! `SQLITE_OPEN_READ_ONLY` connection, runs an indexed lookup, and returns it,
//! so concurrent readers proceed against a consistent WAL snapshot while the
//! writer commits. The feed pages by keyset on `seq` (never `OFFSET`), facet
//! counts come from a capped approximate scan (never an exact `COUNT(*)`), and
//! search composes FTS5 keyword ranking with optional vector re-ranking.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use agentspaces_core::{
    Event, FacetCount, FacetCounts, FeedFilter, SearchHit, SearchHits, SearchKind, SearchQuery,
};
use rusqlite::{Connection, OpenFlags, params};
use tokio::sync::{Mutex, Semaphore};

use crate::bodies::{self, BodyStore, Codec};
use crate::error::StoreError;
use crate::fts;
use crate::schema;
use crate::vector::{VecHit, VecIndex};

/// The maximum tasks a facet scan inspects before reporting approximate counts.
const FACET_SCAN_CAP: i64 = 10_000;

/// A fixed-size pool of read-only connections to one database.
///
/// # Invariants
/// Every pooled connection is opened `SQLITE_OPEN_READ_ONLY`, so no read can
/// mutate. The pool hands out at most `capacity` idle connections and opens a
/// transient one under burst load, dropping it on return rather than growing
/// unbounded. Each read runs on `spawn_blocking` under one `offload_permits`
/// permit, so concurrent reads stay within the shared CPU-offload budget.
pub struct ReadPool {
    /// The database path transient connections are opened against.
    db_path: PathBuf,
    /// The idle-connection high-watermark.
    capacity: usize,
    /// The idle connections available for checkout.
    idle: Mutex<Vec<Connection>>,
    /// The shared CPU-offload budget bounding concurrent blocking reads to about
    /// the core count, shared with the writer offload and the search query embed.
    offload_permits: Arc<Semaphore>,
}

impl ReadPool {
    /// Opens a pool of `capacity` read-only connections to `db_path`.
    ///
    /// # Parameters
    /// - `db_path`: the database file the readers open.
    /// - `capacity`: the number of connections to pre-open and pool.
    /// - `offload_permits`: the shared CPU-offload budget each read acquires one
    ///   permit from before running on the blocking pool.
    ///
    /// # Returns
    /// A ready pool.
    ///
    /// # Errors
    /// Returns [`StoreError::Sqlite`] if a connection cannot be opened or its
    /// read-only pragmas fail to apply.
    pub fn open(
        db_path: PathBuf,
        capacity: usize,
        offload_permits: Arc<Semaphore>,
    ) -> Result<Self, StoreError> {
        let mut idle = Vec::with_capacity(capacity);

        for _ in 0..capacity {
            idle.push(open_reader(&db_path)?);
        }

        Ok(Self {
            db_path,
            capacity,
            idle: Mutex::new(idle),
            offload_permits,
        })
    }

    /// Reads one keyset page of a task's feed, newest first.
    ///
    /// # Parameters
    /// - `task_id`: the owning task rowid.
    /// - `before`: return events with `seq` below this cursor; `None` is latest.
    /// - `limit`: the maximum events to return.
    ///
    /// # Returns
    /// Up to `limit` events ordered by descending seq; empty below the cursor.
    ///
    /// # Errors
    /// Returns [`StoreError::Sqlite`] if the query fails or
    /// [`StoreError::Decode`] if a card blob cannot be deserialized.
    pub async fn feed_page(
        &self,
        task_id: i64,
        before: Option<i64>,
        limit: u16,
    ) -> Result<Vec<Event>, StoreError> {
        let cursor = before.unwrap_or(i64::MAX);
        let fetch = i64::from(limit);

        self.with_reader(move |conn| query_feed(conn, task_id, cursor, fetch))
            .await
    }

    /// Returns durable events with `seq` strictly greater than `after_seq` in
    /// ascending order, bounded by `limit`.
    ///
    /// Serves the SSE reconnect backfill path: a client resumes with its last
    /// received event id and this method returns the forward gap so no durable
    /// event is missed. The scope is global — not task-scoped — matching the
    /// SSE firehose that fans out durable events across all tasks.
    ///
    /// # Parameters
    /// - `after_seq`: events with `seq > after_seq` are returned; the cursor
    ///   event itself is excluded.
    /// - `limit`: the maximum number of events to return.
    ///
    /// # Returns
    /// Up to `limit` events ordered ascending by seq; empty when nothing is
    /// newer than the cursor.
    ///
    /// # Errors
    /// Returns [`StoreError::Sqlite`] if the query fails or
    /// [`StoreError::Decode`] if a card blob cannot be deserialized.
    pub async fn backfill_since(
        &self,
        after_seq: i64,
        limit: u32,
    ) -> Result<Vec<Event>, StoreError> {
        let fetch = i64::from(limit);

        self.with_reader(move |conn| query_backfill(conn, after_seq, fetch))
            .await
    }

    /// Computes approximate facet counts over a capped task scan.
    ///
    /// # Parameters
    /// - `filter`: the facets to constrain the scan by.
    ///
    /// # Returns
    /// Per-workflow, per-state, and per-tag counts over the matching tasks,
    /// capped at [`FACET_SCAN_CAP`] tasks.
    ///
    /// # Errors
    /// Returns [`StoreError::Sqlite`] if the scan query fails.
    pub async fn facet_counts(&self, filter: &FeedFilter) -> Result<FacetCounts, StoreError> {
        let filter = filter.clone();

        self.with_reader(move |conn| scan_facets(conn, &filter))
            .await
    }

    /// Reads a stored preference value by key.
    ///
    /// # Parameters
    /// - `key`: the preference name.
    ///
    /// # Returns
    /// The stored value, or `None` when the key is absent.
    ///
    /// # Errors
    /// Returns [`StoreError::Sqlite`] if the read fails.
    pub async fn get_pref(&self, key: &str) -> Result<Option<String>, StoreError> {
        let key = key.to_owned();

        self.with_reader(move |conn| query_pref(conn, &key)).await
    }

    /// Runs an FTS5 keyword search across the requested kinds.
    ///
    /// # Parameters
    /// - `query`: the search request.
    ///
    /// # Returns
    /// Ranked hits capped per kind, with `has_more` set by fetch-N+1.
    ///
    /// # Errors
    /// Returns [`StoreError::Sqlite`] if the search query fails.
    pub async fn keyword_search(&self, query: &SearchQuery) -> Result<SearchHits, StoreError> {
        let query = query.clone();

        self.with_reader(move |conn| fts::run_search(conn, &query))
            .await
    }

    /// Runs an FTS5 keyword search with independent sub-queries dispatched
    /// concurrently on the read pool, so the composed latency is the maximum of
    /// the legs rather than their sum.
    ///
    /// Each search kind (tasks, events) runs in its own `with_reader` call and
    /// the results are joined via [`tokio::try_join!`] so the combined latency
    /// is the maximum of the two scans, not their sum.
    ///
    /// # Parameters
    /// - `query`: the search request.
    ///
    /// # Returns
    /// Ranked hits capped per kind, with `has_more` set by fetch-N+1. An empty
    /// query text yields an empty result.
    ///
    /// # Errors
    /// Returns [`StoreError::Sqlite`] if any sub-query fails.
    pub async fn concurrent_search(&self, query: &SearchQuery) -> Result<SearchHits, StoreError> {
        let Some(match_query) = fts::sanitize_fts_query(&query.text) else {
            return Ok(SearchHits {
                hits: Vec::new(),
                has_more: false,
            });
        };

        let kinds = effective_kinds(&query.kinds);
        let fetch = i64::from(query.limit) + 1;
        let limit = usize::from(query.limit);

        let tasks_future = self.search_tasks_leg(&kinds, match_query.clone(), fetch);
        let events_future = self.search_events_leg(&kinds, match_query, fetch);
        let (task_rows, event_rows) = tokio::try_join!(tasks_future, events_future)?;

        Ok(merge_search_legs(task_rows, event_rows, limit))
    }

    /// Dispatches the tasks FTS5 leg when tasks are in the requested kinds.
    async fn search_tasks_leg(
        &self,
        kinds: &[SearchKind],
        match_query: String,
        fetch: i64,
    ) -> Result<Vec<SearchHit>, StoreError> {
        if !kinds.contains(&SearchKind::Task) {
            return Ok(Vec::new());
        }

        self.with_reader(move |conn| fts::search_tasks(conn, &match_query, fetch))
            .await
    }

    /// Dispatches the events FTS5 leg when events are in the requested kinds.
    async fn search_events_leg(
        &self,
        kinds: &[SearchKind],
        match_query: String,
        fetch: i64,
    ) -> Result<Vec<SearchHit>, StoreError> {
        if !kinds.contains(&SearchKind::Event) {
            return Ok(Vec::new());
        }

        self.with_reader(move |conn| fts::search_events(conn, &match_query, fetch))
            .await
    }

    /// Ranks `candidates` by vector distance to `query_vec`.
    ///
    /// # Parameters
    /// - `vec_index`: the vector index to query, owned so the read can run on
    ///   the blocking pool.
    /// - `query_vec`: the query embedding.
    /// - `candidates`: the candidate event seqs to restrict the scan to.
    /// - `k`: the maximum neighbors to return.
    ///
    /// # Returns
    /// Up to `k` hits drawn from `candidates`, ascending by distance.
    ///
    /// # Errors
    /// Returns [`StoreError::InvalidInput`] on a wrong-length query or
    /// [`StoreError::Sqlite`] if the scan fails.
    pub async fn vector_knn(
        &self,
        vec_index: Arc<dyn VecIndex>,
        query_vec: &[f32],
        candidates: &[i64],
        k: usize,
    ) -> Result<Vec<VecHit>, StoreError> {
        let query_vec = query_vec.to_vec();
        let candidates = candidates.to_vec();

        self.with_reader(move |conn| vec_index.knn_within(conn, &query_vec, k, &candidates))
            .await
    }

    /// Reads and decompresses a body by id.
    ///
    /// # Parameters
    /// - `body_store`: the sidecar store spilled bodies are read from.
    /// - `body_id`: the body row id.
    ///
    /// # Returns
    /// The raw body bytes.
    ///
    /// # Errors
    /// Returns [`StoreError::NotFound`] if the body row is absent,
    /// [`StoreError::Sqlite`] if the read fails, or [`StoreError::Io`] if a
    /// spill read or decompression fails.
    pub async fn read_body(
        &self,
        body_store: &BodyStore,
        body_id: i64,
    ) -> Result<Vec<u8>, StoreError> {
        let store = body_store.clone();

        self.with_reader(move |conn| load_body(conn, &store, body_id))
            .await
    }

    /// Runs a query against a checked-out reader on the blocking pool.
    ///
    /// The synchronous `rusqlite` work runs on `spawn_blocking`, never on the
    /// async reactor, so a heavy read (facet scan, FTS join, brute-force vector
    /// scan) cannot stall the workers serving the streaming sessions. When the
    /// idle pool is dry under burst, the transient `Connection::open` happens
    /// INSIDE the blocking task too, so opening a connection never runs on the
    /// reactor. One `offload_permits` permit is held across the read, bounding
    /// concurrent blocking reads to the shared CPU-offload budget. The connection
    /// is returned so the pool reclaims it.
    ///
    /// # Parameters
    /// - `query`: the read to run against a borrowed connection; it and its
    ///   result must be `Send + 'static` to cross the blocking-task boundary.
    ///
    /// # Returns
    /// The query's result.
    ///
    /// # Errors
    /// Propagates the query's error, [`StoreError::Sqlite`] if a transient
    /// connection cannot be opened, or [`StoreError::Join`] if the blocking task
    /// panics.
    async fn with_reader<F, T>(&self, query: F) -> Result<T, StoreError>
    where
        F: FnOnce(&Connection) -> Result<T, StoreError> + Send + 'static,
        T: Send + 'static,
    {
        let _permit = self.offload_permits.acquire().await.ok();
        let pooled = self.checkout().await;
        let db_path = self.db_path.clone();
        let (conn, result) =
            tokio::task::spawn_blocking(move || run_reader_query(pooled, &db_path, query)).await?;

        if let Some(conn) = conn {
            self.checkin(conn).await;
        }

        result
    }

    /// Takes an idle connection, or `None` when the pool is dry.
    ///
    /// A `None` signals the caller to open a transient connection inside the
    /// blocking task, keeping the synchronous open off the reactor.
    ///
    /// # Returns
    /// An idle read-only connection, or `None` when none is pooled.
    async fn checkout(&self) -> Option<Connection> {
        let mut idle = self.idle.lock().await;

        idle.pop()
    }

    /// Returns a connection to the pool, dropping it past the capacity watermark.
    ///
    /// # Parameters
    /// - `conn`: the connection to return.
    async fn checkin(&self, conn: Connection) {
        let mut idle = self.idle.lock().await;

        if idle.len() < self.capacity {
            idle.push(conn);
        }
    }
}

/// Runs a read on a pooled connection, opening a transient one off the reactor.
///
/// Runs inside the blocking task: when no pooled connection is supplied (the
/// pool was dry under burst), the transient `Connection::open` happens here on
/// the blocking thread, never on the async reactor. The connection is returned
/// alongside the result so the pool can reclaim it; a `None` connection signals
/// a transient open failed before the query ran.
///
/// # Parameters
/// - `pooled`: an idle connection taken from the pool, or `None` to open a
///   transient one.
/// - `db_path`: the database file a transient connection opens against.
/// - `query`: the read to run against the connection.
///
/// # Returns
/// The (reclaimable connection, query result) pair; the connection is `None`
/// only when a transient open failed.
fn run_reader_query<F, T>(
    pooled: Option<Connection>,
    db_path: &Path,
    query: F,
) -> (Option<Connection>, Result<T, StoreError>)
where
    F: FnOnce(&Connection) -> Result<T, StoreError>,
{
    let conn = match pooled {
        Some(conn) => conn,
        None => match open_reader(db_path) {
            Ok(conn) => conn,
            Err(error) => return (None, Err(error)),
        },
    };
    let result = query(&conn);

    (Some(conn), result)
}

/// Opens one read-only connection and applies its pragmas.
///
/// # Parameters
/// - `db_path`: the database file to open read-only.
///
/// # Returns
/// A pragma-applied read-only connection.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the open or pragma application fails.
fn open_reader(db_path: &Path) -> Result<Connection, StoreError> {
    let conn = Connection::open_with_flags(db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;

    schema::apply_reader_pragmas(&conn)?;

    Ok(conn)
}

/// Reads one keyset feed page from a borrowed connection.
///
/// # Parameters
/// - `conn`: the read connection.
/// - `task_id`: the owning task rowid.
/// - `cursor`: return events with `seq` strictly below this value.
/// - `fetch`: the row limit.
///
/// # Returns
/// The decoded events, newest first.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] or [`StoreError::Decode`] on failure.
fn query_feed(
    conn: &Connection,
    task_id: i64,
    cursor: i64,
    fetch: i64,
) -> Result<Vec<Event>, StoreError> {
    let mut stmt = conn.prepare_cached(
        "SELECT seq, task_id, stream_id, parent_stream, ts, card, body_id FROM events \
         WHERE task_id = ?1 AND seq < ?2 ORDER BY seq DESC LIMIT ?3",
    )?;
    let rows = stmt.query_map(params![task_id, cursor, fetch], |row| {
        Ok(schema::decode_event(row))
    })?;

    collect_events(rows)
}

/// Reads events newer than `after_seq` in ascending order from a connection.
///
/// Global scope (no task filter) — the SSE firehose fans out durable events
/// across all tasks, so a reconnect backfills globally by seq.
///
/// # Parameters
/// - `conn`: the read connection.
/// - `after_seq`: return events with `seq` strictly greater than this value.
/// - `fetch`: the row limit.
///
/// # Returns
/// The decoded events in ascending seq order.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] or [`StoreError::Decode`] on failure.
fn query_backfill(conn: &Connection, after_seq: i64, fetch: i64) -> Result<Vec<Event>, StoreError> {
    let mut stmt = conn.prepare_cached(
        "SELECT seq, task_id, stream_id, parent_stream, ts, card, body_id FROM events \
         WHERE seq > ?1 ORDER BY seq ASC LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![after_seq, fetch], |row| {
        Ok(schema::decode_event(row))
    })?;

    collect_events(rows)
}

/// Materializes decoded events, surfacing the first decode error.
///
/// # Parameters
/// - `rows`: the mapped rows, each a nested SQLite-then-decode result.
///
/// # Returns
/// The decoded events in row order.
///
/// # Errors
/// Returns the first [`StoreError::Sqlite`] or [`StoreError::Decode`].
fn collect_events<I>(rows: I) -> Result<Vec<Event>, StoreError>
where
    I: Iterator<Item = rusqlite::Result<Result<Event, StoreError>>>,
{
    let mut events = Vec::new();

    for row in rows {
        events.push(row??);
    }

    Ok(events)
}

/// Reads one preference value from a borrowed connection.
///
/// # Parameters
/// - `conn`: the read connection.
/// - `key`: the preference name.
///
/// # Returns
/// The stored value, or `None` when absent.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the read fails.
fn query_pref(conn: &Connection, key: &str) -> Result<Option<String>, StoreError> {
    let mut stmt = conn.prepare_cached("SELECT val FROM prefs WHERE key = ?1")?;
    let mut rows = stmt.query([key])?;

    match rows.next()? {
        Some(row) => Ok(Some(row.get(0)?)),
        None => Ok(None),
    }
}

/// One task row's facet-bearing columns.
struct FacetRow {
    /// The task's workflow id.
    workflow: String,
    /// The task's workflow state id.
    state: String,
    /// The task's tags, decoded from the newline-joined column.
    tags: Vec<String>,
}

/// Scans up to [`FACET_SCAN_CAP`] matching tasks and tallies facet counts.
///
/// # Parameters
/// - `conn`: the read connection.
/// - `filter`: the facets to constrain the scan by.
///
/// # Returns
/// Approximate per-workflow, per-state, and per-tag counts.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the scan query fails.
fn scan_facets(conn: &Connection, filter: &FeedFilter) -> Result<FacetCounts, StoreError> {
    let rows = read_facet_rows(conn, filter)?;
    let matching = rows
        .into_iter()
        .filter(|row| has_all_tags(row, &filter.tags));

    Ok(tally_facets(matching))
}

/// Reads the capped, column-filtered task rows for a facet scan.
///
/// # Parameters
/// - `conn`: the read connection.
/// - `filter`: the workflow/state/autopilot constraints applied in SQL.
///
/// # Returns
/// The facet rows, capped at [`FACET_SCAN_CAP`].
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the query fails.
fn read_facet_rows(conn: &Connection, filter: &FeedFilter) -> Result<Vec<FacetRow>, StoreError> {
    let sql = format!(
        "SELECT workflow, state, tags FROM tasks WHERE {} LIMIT ?1",
        facet_where_clause(filter)
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    let binds = rusqlite::params_from_iter(facet_params(filter, FACET_SCAN_CAP));
    let rows = stmt.query_map(binds, read_facet_row)?;

    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(StoreError::from)
}

/// Builds the fixed-column facet WHERE clause, binding values positionally.
///
/// The clause references only fixed column names; every user value is a bound
/// parameter, so no user input is concatenated into SQL.
///
/// # Parameters
/// - `filter`: the workflow/state/autopilot constraints.
///
/// # Returns
/// A boolean SQL expression that always parses, defaulting to `1 = 1`.
fn facet_where_clause(filter: &FeedFilter) -> String {
    let mut clauses = Vec::new();
    let mut next = 2;

    if filter.workflow.is_some() {
        clauses.push(format!("workflow = ?{next}"));
        next += 1;
    }
    if filter.state.is_some() {
        clauses.push(format!("state = ?{next}"));
        next += 1;
    }
    if filter.autopilot.is_some() {
        clauses.push(format!("autopilot = ?{next}"));
    }

    join_clauses(&clauses)
}

/// Joins facet clauses with `AND`, defaulting to an always-true clause.
///
/// # Parameters
/// - `clauses`: the individual column constraints.
///
/// # Returns
/// The combined clause, or `1 = 1` when there are none.
fn join_clauses(clauses: &[String]) -> String {
    if clauses.is_empty() {
        return "1 = 1".to_owned();
    }

    clauses.join(" AND ")
}

/// Builds the positional bind values for a facet scan: cap first, then filters.
///
/// # Parameters
/// - `filter`: the workflow/state/autopilot constraints.
/// - `cap`: the scan row cap bound at `?1`.
///
/// # Returns
/// The bind values in positional order.
fn facet_params(filter: &FeedFilter, cap: i64) -> Vec<rusqlite::types::Value> {
    let mut values = vec![rusqlite::types::Value::Integer(cap)];

    if let Some(workflow) = &filter.workflow {
        values.push(rusqlite::types::Value::Text(workflow.as_str().to_owned()));
    }
    if let Some(state) = &filter.state {
        values.push(rusqlite::types::Value::Text(state.as_str().to_owned()));
    }
    if let Some(autopilot) = filter.autopilot {
        values.push(rusqlite::types::Value::Integer(i64::from(autopilot)));
    }

    values
}

/// Reads one facet row, decoding the newline-joined tags column.
///
/// # Parameters
/// - `row`: a `(workflow, state, tags)` row.
///
/// # Returns
/// The decoded facet row.
///
/// # Errors
/// Returns a [`rusqlite::Error`] if a column read fails.
fn read_facet_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<FacetRow> {
    let tags: String = row.get(2)?;

    Ok(FacetRow {
        workflow: row.get(0)?,
        state: row.get(1)?,
        tags: decode_tags(&tags),
    })
}

/// Reports whether a row carries every required tag.
///
/// # Parameters
/// - `row`: the candidate facet row.
/// - `required`: the tags the filter demands.
///
/// # Returns
/// `true` when every required tag is present (an empty requirement matches all).
fn has_all_tags(row: &FacetRow, required: &[String]) -> bool {
    required.iter().all(|tag| row.tags.contains(tag))
}

/// Tallies workflow, state, and tag counts over the matching rows.
///
/// # Parameters
/// - `rows`: the matching facet rows.
///
/// # Returns
/// The assembled facet counts.
fn tally_facets<I>(rows: I) -> FacetCounts
where
    I: Iterator<Item = FacetRow>,
{
    let mut workflows = Counter::new();
    let mut states = Counter::new();
    let mut tags = Counter::new();

    for row in rows {
        workflows.add(row.workflow);
        states.add(row.state);
        row.tags.into_iter().for_each(|tag| tags.add(tag));
    }

    FacetCounts {
        workflows: workflows.into_counts(),
        states: states.into_counts(),
        tags: tags.into_counts(),
    }
}

/// A small string-frequency tally that emits [`FacetCount`] values.
struct Counter {
    /// The per-value running counts.
    counts: HashMap<String, u64>,
}

impl Counter {
    /// Creates an empty counter.
    fn new() -> Self {
        Self {
            counts: HashMap::new(),
        }
    }

    /// Increments the count for `value`.
    ///
    /// # Parameters
    /// - `value`: the facet value observed.
    fn add(&mut self, value: String) {
        *self.counts.entry(value).or_insert(0) += 1;
    }

    /// Consumes the counter into facet counts, descending by count.
    ///
    /// # Returns
    /// The facet counts, most frequent first.
    fn into_counts(self) -> Vec<FacetCount> {
        let mut counts: Vec<FacetCount> = self
            .counts
            .into_iter()
            .map(|(value, count)| FacetCount { value, count })
            .collect();
        counts.sort_by(|left, right| {
            right
                .count
                .cmp(&left.count)
                .then(left.value.cmp(&right.value))
        });

        counts
    }
}

/// Decodes the newline-joined `tasks.tags` column into individual tags.
///
/// # Parameters
/// - `encoded`: the stored tag string.
///
/// # Returns
/// The non-empty tags; an empty column yields no tags.
fn decode_tags(encoded: &str) -> Vec<String> {
    encoded
        .split('\n')
        .filter(|tag| !tag.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Expands an empty kind list into both search kinds, else clones.
///
/// # Parameters
/// - `requested`: the kinds the caller asked for.
///
/// # Returns
/// The effective kind set: both kinds when empty, else the requested set.
fn effective_kinds(requested: &[SearchKind]) -> Vec<SearchKind> {
    if requested.is_empty() {
        return vec![SearchKind::Task, SearchKind::Event];
    }

    requested.to_vec()
}

/// Merges the concurrently fetched task and event legs into one result page.
///
/// Each leg used fetch-N+1 to detect has-more. This function truncates each
/// leg to `limit` and combines the has-more signals.
///
/// # Parameters
/// - `task_rows`: the task hits (potentially one over `limit` for has-more).
/// - `event_rows`: the event hits (potentially one over `limit` for has-more).
/// - `limit`: the per-kind cap applied to both legs.
///
/// # Returns
/// The combined hits, with `has_more` set when either leg overflowed.
fn merge_search_legs(
    mut task_rows: Vec<SearchHit>,
    mut event_rows: Vec<SearchHit>,
    limit: usize,
) -> SearchHits {
    let has_more = task_rows.len() > limit || event_rows.len() > limit;

    task_rows.truncate(limit);
    event_rows.truncate(limit);

    let mut hits = task_rows;
    hits.append(&mut event_rows);

    SearchHits { hits, has_more }
}

/// Loads and decompresses a body row by id.
///
/// # Parameters
/// - `conn`: the read connection.
/// - `body_store`: the sidecar store for spilled bodies.
/// - `body_id`: the body row id.
///
/// # Returns
/// The raw body bytes.
///
/// # Errors
/// Returns [`StoreError::NotFound`] if absent, [`StoreError::Sqlite`] on a read
/// failure, or [`StoreError::Io`] on a spill read or decompression failure.
fn load_body(
    conn: &Connection,
    body_store: &BodyStore,
    body_id: i64,
) -> Result<Vec<u8>, StoreError> {
    let mut stmt =
        conn.prepare_cached("SELECT codec, size_raw, hash, data FROM bodies WHERE body_id = ?1")?;
    let mut rows = stmt.query([body_id])?;
    let Some(row) = rows.next()? else {
        return Err(StoreError::NotFound(format!("body {body_id}")));
    };

    decode_body_row(body_store, row)
}

/// Decodes one body row into raw bytes, reading the sidecar when spilled.
///
/// # Parameters
/// - `body_store`: the sidecar store for spilled bodies.
/// - `row`: a `(codec, size_raw, hash, data)` row.
///
/// # Returns
/// The raw body bytes.
///
/// # Errors
/// Returns [`StoreError::Sqlite`], [`StoreError::InvalidInput`] for a bad codec
/// code, or [`StoreError::Io`] on a spill read or decompression failure.
fn decode_body_row(body_store: &BodyStore, row: &rusqlite::Row<'_>) -> Result<Vec<u8>, StoreError> {
    let codec = Codec::from_code(row.get(0)?)?;
    let size_raw = usize::try_from(row.get::<_, i64>(1)?).unwrap_or(0);

    if codec.is_spill() {
        let hash = body_hash(row)?;

        return body_store.read_spill(&hash, size_raw);
    }

    let stored: Vec<u8> = row.get(3)?;

    bodies::decompress(codec, &stored, size_raw)
}

/// Reads a body row's content address into the fixed hash array.
///
/// # Parameters
/// - `row`: a body row exposing the hash blob in column 2.
///
/// # Returns
/// The content address.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] on a read failure or
/// [`StoreError::InvalidInput`] if the stored hash has the wrong length.
fn body_hash(row: &rusqlite::Row<'_>) -> Result<[u8; bodies::HASH_BYTES], StoreError> {
    let blob: Vec<u8> = row.get(2)?;

    bodies::to_hash16(&blob)
}

#[cfg(test)]
mod tests {
    use super::ReadPool;
    use crate::bodies::{BodyStore, Codec};
    use crate::schema::{bootstrap_writer, encode_card};
    use crate::vector::register_vector_extension;
    use agentspaces_core::{
        Card, CardStatus, EventKind, FeedFilter, SearchKind, SearchQuery, Seq, TaskId,
    };
    use rusqlite::{Connection, params};
    use std::sync::Arc;
    use tempfile::TempDir;
    use tokio::sync::Semaphore;

    /// Builds a CPU-offload budget for a test pool, sized generously so the
    /// permit never bounds the test's read concurrency.
    fn permits() -> Arc<Semaphore> {
        Arc::new(Semaphore::new(8))
    }

    /// Builds a valid encoded card blob for an `events.card` column.
    fn card_blob() -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        let blob = encode_card(&Card {
            kind: EventKind::Comment,
            title: "seed".to_owned(),
            summary: None,
            tool: None,
            status: CardStatus::Completed,
            raw: Vec::new(),
        })?;

        Ok(blob)
    }

    /// Seeds two tasks, three events on task 1, and one `theme` preference row.
    fn seed_db(path: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
        register_vector_extension();
        let conn = Connection::open(path)?;
        bootstrap_writer(&conn)?;

        conn.execute(
            "INSERT INTO tasks(task_id, title, tags, autopilot, workflow, state, updated_at) \
             VALUES (1, 'pagination', 'api\nbackend', 1, 'dev', 'design', 0)",
            [],
        )?;
        conn.execute(
            "INSERT INTO tasks(task_id, title, tags, autopilot, workflow, state, updated_at) \
             VALUES (2, 'theming', 'ui', 0, 'dev', 'ship', 0)",
            [],
        )?;
        let card = card_blob()?;
        for seq in 1..=3 {
            conn.execute(
                "INSERT INTO events(seq, task_id, stream_id, parent_stream, ts, kind, card, body_id) \
                 VALUES (?1, 1, 0, NULL, 0, 0, ?2, NULL)",
                params![seq, card],
            )?;
        }
        conn.execute("INSERT INTO prefs(key, val) VALUES ('theme', 'dark')", [])?;

        Ok(())
    }

    /// Opens a two-connection read pool over a freshly seeded database.
    fn pool(dir: &TempDir) -> Result<(ReadPool, std::path::PathBuf), Box<dyn std::error::Error>> {
        let path = dir.path().join("hot.db");
        seed_db(&path)?;

        Ok((ReadPool::open(path.clone(), 2, permits())?, path))
    }

    #[tokio::test]
    async fn feed_page_returns_events_newest_first() {
        let dir = TempDir::new().unwrap();
        let (read_pool, _path) = pool(&dir).unwrap();

        let page = read_pool.feed_page(1, None, 10).await.unwrap();

        assert_eq!(page.len(), 3);
        assert!(page[0].seq > page[1].seq);
    }

    #[tokio::test]
    async fn feed_page_keysets_below_the_cursor() {
        let dir = TempDir::new().unwrap();
        let (read_pool, _path) = pool(&dir).unwrap();

        let page = read_pool.feed_page(1, Some(2), 10).await.unwrap();

        assert_eq!(page.len(), 1);
        assert_eq!(page[0].seq, Seq(1));
    }

    #[tokio::test]
    async fn feed_page_caps_at_the_limit() {
        let dir = TempDir::new().unwrap();
        let (read_pool, _path) = pool(&dir).unwrap();

        let page = read_pool.feed_page(1, None, 2).await.unwrap();

        assert_eq!(page.len(), 2);
    }

    #[tokio::test]
    async fn get_pref_reads_a_known_key() {
        let dir = TempDir::new().unwrap();
        let (read_pool, _path) = pool(&dir).unwrap();

        let result = read_pool.get_pref("theme").await.unwrap();

        assert_eq!(result, Some("dark".to_owned()));
    }

    #[tokio::test]
    async fn get_pref_returns_none_for_an_unknown_key() {
        let dir = TempDir::new().unwrap();
        let (read_pool, _path) = pool(&dir).unwrap();

        let result = read_pool.get_pref("absent").await.unwrap();

        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn an_empty_pool_opens_a_transient_connection() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("hot.db");
        seed_db(&path).unwrap();
        let read_pool = ReadPool::open(path, 0, permits()).unwrap();

        let pref = read_pool.get_pref("theme").await.unwrap();

        assert_eq!(pref, Some("dark".to_owned()));
    }

    #[tokio::test]
    async fn a_transient_open_against_a_missing_database_surfaces_an_error() {
        let dir = TempDir::new().unwrap();
        let missing = dir.path().join("never-created.db");
        // capacity 0 pre-opens nothing, so the pool opens successfully; the first
        // query then opens a transient READ_ONLY connection inside the blocking
        // task, which fails because READ_ONLY cannot create the missing file.
        let read_pool = ReadPool::open(missing, 0, permits()).unwrap();

        let result = read_pool.get_pref("theme").await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn facet_counts_tally_workflows_states_and_tags() {
        let dir = TempDir::new().unwrap();
        let (read_pool, _path) = pool(&dir).unwrap();

        let counts = read_pool
            .facet_counts(&FeedFilter::default())
            .await
            .unwrap();

        assert_eq!(
            counts
                .workflows
                .iter()
                .find(|c| c.value == "dev")
                .map(|c| c.count),
            Some(2)
        );
        assert!(counts.tags.iter().any(|c| c.value == "api"));
    }

    #[tokio::test]
    async fn facet_counts_apply_the_autopilot_and_tag_filter() {
        let dir = TempDir::new().unwrap();
        let (read_pool, _path) = pool(&dir).unwrap();
        let filter = FeedFilter {
            autopilot: Some(true),
            tags: vec!["api".to_owned()],
            ..FeedFilter::default()
        };

        let counts = read_pool.facet_counts(&filter).await.unwrap();

        assert_eq!(
            counts
                .states
                .iter()
                .find(|c| c.value == "design")
                .map(|c| c.count),
            Some(1)
        );
        assert!(counts.states.iter().all(|c| c.value != "ship"));
    }

    #[tokio::test]
    async fn keyword_search_finds_a_task_title() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("hot.db");
        seed_db(&path).unwrap();
        let conn = Connection::open(&path).unwrap();
        conn.execute(
            "INSERT INTO tasks_fts(rowid, title) VALUES (1, 'pagination')",
            [],
        )
        .unwrap();
        let read_pool = ReadPool::open(path, 2, permits()).unwrap();
        let query = SearchQuery {
            text: "pagination".to_owned(),
            kinds: Vec::new(),
            limit: 10,
        };

        let hits = read_pool.keyword_search(&query).await.unwrap();

        assert!(hits.hits.iter().any(|hit| hit.task_id == TaskId(1)));
    }

    #[tokio::test]
    async fn read_body_round_trips_an_inline_body() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("hot.db");
        seed_db(&path).unwrap();
        let raw = b"durable body".to_vec();
        let compressed = crate::bodies::compress(&raw).unwrap();
        let conn = Connection::open(&path).unwrap();
        conn.execute(
            "INSERT INTO bodies(body_id, hash, codec, size_raw, refcount, data) \
             VALUES (1, x'00', ?1, ?2, 1, ?3)",
            params![
                Codec::Zstd.as_code(),
                i64::try_from(raw.len()).unwrap(),
                compressed
            ],
        )
        .unwrap();
        let read_pool = ReadPool::open(path, 1, permits()).unwrap();
        let body_store = BodyStore::new(dir.path().join("bodies")).unwrap();

        let body = read_pool.read_body(&body_store, 1).await.unwrap();

        assert_eq!(body, raw);
    }

    #[tokio::test]
    async fn read_body_reports_not_found_for_a_missing_row() {
        let dir = TempDir::new().unwrap();
        let (read_pool, _path) = pool(&dir).unwrap();
        let body_store = BodyStore::new(dir.path().join("bodies")).unwrap();

        let missing = read_pool.read_body(&body_store, 999).await;

        assert!(missing.is_err());
    }

    #[tokio::test]
    async fn backfill_since_returns_events_after_cursor_ascending() {
        let dir = TempDir::new().unwrap();
        let (read_pool, _path) = pool(&dir).unwrap();

        let events = read_pool.backfill_since(1, 10).await.unwrap();

        assert_eq!(events.len(), 2);
        assert_eq!(events[0].seq, Seq(2));
        assert_eq!(events[1].seq, Seq(3));
    }

    #[tokio::test]
    async fn backfill_since_excludes_the_cursor_event() {
        let dir = TempDir::new().unwrap();
        let (read_pool, _path) = pool(&dir).unwrap();

        let events = read_pool.backfill_since(3, 10).await.unwrap();

        assert!(events.is_empty());
    }

    #[tokio::test]
    async fn backfill_since_caps_at_the_limit() {
        let dir = TempDir::new().unwrap();
        let (read_pool, _path) = pool(&dir).unwrap();

        let events = read_pool.backfill_since(0, 2).await.unwrap();

        assert_eq!(events.len(), 2);
        assert_eq!(events[0].seq, Seq(1));
        assert_eq!(events[1].seq, Seq(2));
    }

    #[tokio::test]
    async fn concurrent_search_returns_merged_task_and_event_hits() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("hot.db");
        seed_db(&path).unwrap();
        let conn = Connection::open(&path).unwrap();
        conn.execute(
            "INSERT INTO tasks_fts(rowid, title) VALUES (1, 'pagination')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO events_fts(rowid, title, text) VALUES (1, 'pagination', 'body')",
            [],
        )
        .unwrap();
        drop(conn);
        let read_pool = ReadPool::open(path, 2, permits()).unwrap();
        let query = SearchQuery {
            text: "pagination".to_owned(),
            kinds: Vec::new(),
            limit: 10,
        };

        let hits = read_pool.concurrent_search(&query).await.unwrap();

        assert!(hits.hits.iter().any(|h| h.kind == SearchKind::Task));
        assert!(hits.hits.iter().any(|h| h.kind == SearchKind::Event));
    }
}
