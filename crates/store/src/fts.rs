//! Own-content FTS5 search: index maintenance for the `events_fts` and
//! `tasks_fts` tables and the ranked, injection-safe `/search` composition.
//!
//! Both virtual tables store their own content, so `bm25()` and `snippet()`
//! work natively against the index's copy of the text. User query text is never
//! interpolated into the MATCH expression verbatim — it is reduced to
//! alphanumeric prefix terms — so a stray quote or FTS5 operator can neither
//! raise a syntax error nor alter the query's meaning.

use agentspaces_core::{SearchHit, SearchHits, SearchKind, Seq, TaskId};
use rusqlite::Connection;

use crate::error::StoreError;

/// Weight applied to a title-column match in the event BM25 ranking; a title
/// hit outranks a body hit by this factor.
const TITLE_WEIGHT: f64 = 10.0;

/// Weight applied to a body-column match in the event BM25 ranking.
const BODY_WEIGHT: f64 = 1.0;

/// The maximum token count of a generated event-body snippet.
const SNIPPET_TOKENS: i32 = 10;

/// The title and body text indexed for one event's `events_fts` row.
///
/// Named fields prevent a positional `title`/`text` swap: both columns are
/// `&str`, so a positional `index_event(.., title, text)` could silently invert
/// them, and because `bm25` weights the title column 10× the body
/// ([`TITLE_WEIGHT`] vs [`BODY_WEIGHT`]) a swap would invert ranking for every
/// query with no compile error. Requiring named fields removes that hazard.
///
/// # Invariants
/// `title` is the card title; `text` is the decompressed, search-capped body
/// text (or a body-less fallback).
#[derive(Clone, Copy)]
pub struct EventIndexText<'a> {
    /// The card title, indexed into the `title` column (the 10× bm25 column).
    pub title: &'a str,
    /// The body text, indexed into the `text` column.
    pub text: &'a str,
}

/// Inserts an event's searchable text into the own-content `events_fts` index.
///
/// # Parameters
/// - `conn`: the writable connection (inside the commit transaction).
/// - `seq`: the event's global seq (the FTS rowid).
/// - `indexed`: the title and body text, in a named-field struct so the two
///   `&str` columns cannot be transposed at the call site.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the insert fails.
pub fn index_event(
    conn: &Connection,
    seq: i64,
    indexed: EventIndexText<'_>,
) -> Result<(), StoreError> {
    conn.prepare_cached("INSERT INTO events_fts(rowid, title, text) VALUES (?1, ?2, ?3)")?
        .execute(rusqlite::params![seq, indexed.title, indexed.text])?;

    Ok(())
}

/// Inserts a task title into the own-content `tasks_fts` index.
///
/// # Parameters
/// - `conn`: the writable connection.
/// - `task_id`: the task rowid (the FTS rowid).
/// - `title`: the task title.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the insert fails.
pub fn index_task(conn: &Connection, task_id: i64, title: &str) -> Result<(), StoreError> {
    conn.prepare_cached("INSERT INTO tasks_fts(rowid, title) VALUES (?1, ?2)")?
        .execute(rusqlite::params![task_id, title])?;

    Ok(())
}

/// Removes an event from the `events_fts` index (archival prune).
///
/// # Parameters
/// - `conn`: the writable connection.
/// - `seq`: the event's global seq.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the delete fails. Deleting an absent rowid
/// is a no-op.
pub fn delete_event_index(conn: &Connection, seq: i64) -> Result<(), StoreError> {
    conn.execute("DELETE FROM events_fts WHERE rowid = ?1", [seq])?;

    Ok(())
}

/// Removes a task from the `tasks_fts` index (archival prune).
///
/// # Parameters
/// - `conn`: the writable connection.
/// - `task_id`: the task rowid.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the delete fails.
pub fn delete_task_index(conn: &Connection, task_id: i64) -> Result<(), StoreError> {
    conn.execute("DELETE FROM tasks_fts WHERE rowid = ?1", [task_id])?;

    Ok(())
}

/// Runs a ranked keyword search across the requested entity kinds.
///
/// # Parameters
/// - `conn`: a read connection.
/// - `query`: the search request; an empty `kinds` searches all kinds and
///   `limit` caps each kind.
///
/// # Returns
/// Ranked hits capped at `limit` per kind, with `has_more` set when any kind
/// had more matches than the cap (fetch-N+1, never an exact count). An empty
/// query text yields an empty result.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if a search query fails.
pub fn run_search(
    conn: &Connection,
    query: &agentspaces_core::SearchQuery,
) -> Result<SearchHits, StoreError> {
    let Some(match_query) = sanitize_fts_query(&query.text) else {
        return Ok(SearchHits {
            hits: Vec::new(),
            has_more: false,
        });
    };

    let kinds = requested_kinds(&query.kinds);

    accumulate_hits(conn, &match_query, &kinds, query.limit)
}

/// Expands an empty kind list into the full set, else clones the request.
fn requested_kinds(requested: &[SearchKind]) -> Vec<SearchKind> {
    if requested.is_empty() {
        return vec![SearchKind::Task, SearchKind::Event];
    }

    requested.to_vec()
}

/// Searches each kind and concatenates the capped hits.
fn accumulate_hits(
    conn: &Connection,
    match_query: &str,
    kinds: &[SearchKind],
    limit: u16,
) -> Result<SearchHits, StoreError> {
    let mut hits = Vec::new();
    let mut has_more = false;

    for kind in kinds {
        let (mut found, more) = search_one_kind(conn, *kind, match_query, limit)?;
        has_more = has_more || more;
        hits.append(&mut found);
    }

    Ok(SearchHits { hits, has_more })
}

/// Runs one kind's search with fetch-N+1 has-more detection.
fn search_one_kind(
    conn: &Connection,
    kind: SearchKind,
    match_query: &str,
    limit: u16,
) -> Result<(Vec<SearchHit>, bool), StoreError> {
    let fetch = i64::from(limit) + 1;
    let mut rows = match kind {
        SearchKind::Task => search_tasks(conn, match_query, fetch)?,
        SearchKind::Event => search_events(conn, match_query, fetch)?,
    };
    let has_more = rows.len() > usize::from(limit);

    rows.truncate(usize::from(limit));

    Ok((rows, has_more))
}

/// Runs the `tasks_fts` title search ranked by BM25.
pub(crate) fn search_tasks(
    conn: &Connection,
    match_query: &str,
    fetch: i64,
) -> Result<Vec<SearchHit>, StoreError> {
    let mut stmt = conn.prepare_cached(
        "SELECT rowid, title, bm25(tasks_fts) AS score FROM tasks_fts \
         WHERE tasks_fts MATCH ?1 ORDER BY score LIMIT ?2",
    )?;
    let hits = stmt
        .query_map(rusqlite::params![match_query, fetch], read_task_hit)?
        .collect::<Result<Vec<_>, _>>()?;

    Ok(hits)
}

/// Runs the `events_fts` body search ranked by title-weighted BM25 with
/// snippets.
pub(crate) fn search_events(
    conn: &Connection,
    match_query: &str,
    fetch: i64,
) -> Result<Vec<SearchHit>, StoreError> {
    let mut stmt = conn.prepare_cached(
        "SELECT e.task_id, ef.rowid, ef.title, \
         snippet(events_fts, 1, '[', ']', '…', ?3) AS snip, \
         bm25(events_fts, ?4, ?5) AS score \
         FROM events_fts ef JOIN events e ON e.seq = ef.rowid \
         WHERE events_fts MATCH ?1 ORDER BY score LIMIT ?2",
    )?;
    let hits = stmt
        .query_map(
            rusqlite::params![
                match_query,
                fetch,
                SNIPPET_TOKENS,
                TITLE_WEIGHT,
                BODY_WEIGHT
            ],
            read_event_hit,
        )?
        .collect::<Result<Vec<_>, _>>()?;

    Ok(hits)
}

/// Reads a task search hit from a `(rowid, title, score)` row.
fn read_task_hit(row: &rusqlite::Row<'_>) -> rusqlite::Result<SearchHit> {
    Ok(SearchHit {
        kind: SearchKind::Task,
        task_id: TaskId(row.get(0)?),
        seq: None,
        title: row.get(1)?,
        snippet: None,
        score: row.get(2)?,
    })
}

/// Reads an event search hit from a `(task_id, seq, title, snippet, score)` row.
fn read_event_hit(row: &rusqlite::Row<'_>) -> rusqlite::Result<SearchHit> {
    Ok(SearchHit {
        kind: SearchKind::Event,
        task_id: TaskId(row.get(0)?),
        seq: Some(Seq(row.get(1)?)),
        title: row.get(2)?,
        snippet: row.get(3)?,
        score: row.get(4)?,
    })
}

/// Reduces free-form query text to a safe FTS5 prefix-AND expression.
///
/// Each whitespace-separated token is stripped to its alphanumeric characters,
/// lowercased, and turned into a prefix term, so the result contains only
/// `[a-z0-9]` tokens plus the `*` prefix operator — no quotes or FTS5 operators
/// from user input survive.
///
/// # Parameters
/// - `text`: the raw user query.
///
/// # Returns
/// The MATCH expression, or `None` when no alphanumeric token remains.
pub(crate) fn sanitize_fts_query(text: &str) -> Option<String> {
    let terms: Vec<String> = text.split_whitespace().filter_map(prefix_term).collect();

    if terms.is_empty() {
        return None;
    }

    Some(terms.join(" "))
}

/// Builds one alphanumeric prefix term from a raw token.
fn prefix_term(token: &str) -> Option<String> {
    let cleaned: String = token.chars().filter(char::is_ascii_alphanumeric).collect();

    if cleaned.is_empty() {
        return None;
    }

    Some(format!("{}*", cleaned.to_lowercase()))
}

#[cfg(test)]
mod tests {
    use super::{
        EventIndexText, delete_event_index, delete_task_index, index_event, index_task, run_search,
        sanitize_fts_query,
    };
    use agentspaces_core::{SearchKind, SearchQuery, Seq, TaskId};
    use rusqlite::Connection;

    /// Opens an in-memory database seeded with one task and one event row.
    fn open_indexed() -> Result<Connection, Box<dyn std::error::Error>> {
        let conn = Connection::open_in_memory()?;
        crate::vector::register_vector_extension();
        crate::schema::bootstrap_writer(&conn)?;

        conn.execute(
            "INSERT INTO tasks(task_id, title, updated_at) VALUES (1, 'pagination work', 0)",
            [],
        )?;
        conn.execute(
            "INSERT INTO events(seq, task_id, stream_id, parent_stream, ts, kind, card, body_id) \
             VALUES (5, 1, 0, NULL, 0, 0, x'00', NULL)",
            [],
        )?;

        Ok(conn)
    }

    /// Builds an unfiltered search query for the given text, capped at ten hits.
    fn query(text: &str) -> SearchQuery {
        SearchQuery {
            text: text.to_owned(),
            kinds: Vec::new(),
            limit: 10,
        }
    }

    #[test]
    fn sanitize_strips_operators_and_keeps_prefix_terms() {
        let sanitized = sanitize_fts_query("foo \"bar*\" OR baz)");

        assert_eq!(sanitized, Some("foo* bar* or* baz*".to_owned()));
    }

    #[test]
    fn sanitize_returns_none_for_punctuation_only_text() {
        assert_eq!(sanitize_fts_query("   *(){}  "), None);
    }

    #[test]
    fn empty_query_yields_no_hits() {
        let conn = open_indexed().unwrap();

        let hits = run_search(&conn, &query("")).unwrap();

        assert!(hits.hits.is_empty());
        assert!(!hits.has_more);
    }

    #[test]
    fn task_title_search_returns_a_task_hit() {
        let conn = open_indexed().unwrap();
        index_task(&conn, 1, "pagination work").unwrap();

        let hits = run_search(&conn, &query("pagination")).unwrap();

        assert_eq!(hits.hits.len(), 1);
        assert_eq!(hits.hits[0].kind, SearchKind::Task);
        assert_eq!(hits.hits[0].task_id, TaskId(1));
    }

    #[test]
    fn event_search_returns_a_snippet_and_seq() {
        let conn = open_indexed().unwrap();
        index_event(
            &conn,
            5,
            EventIndexText {
                title: "edit handler",
                text: "added keyset pagination to the feed",
            },
        )
        .unwrap();

        let hits = run_search(&conn, &query("keyset")).unwrap();

        assert_eq!(hits.hits.len(), 1);
        assert_eq!(hits.hits[0].kind, SearchKind::Event);
        assert_eq!(hits.hits[0].seq, Some(Seq(5)));
        assert!(hits.hits[0].snippet.is_some());
    }

    #[test]
    fn kind_filter_restricts_results() {
        let conn = open_indexed().unwrap();
        index_task(&conn, 1, "pagination work").unwrap();
        index_event(
            &conn,
            5,
            EventIndexText {
                title: "pagination",
                text: "pagination body",
            },
        )
        .unwrap();
        let mut request = query("pagination");
        request.kinds = vec![SearchKind::Task];

        let hits = run_search(&conn, &request).unwrap();

        assert!(hits.hits.iter().all(|hit| hit.kind == SearchKind::Task));
    }

    #[test]
    fn has_more_is_set_when_matches_exceed_the_limit() {
        let conn = open_indexed().unwrap();
        for seq in 100..103 {
            conn.execute(
                "INSERT INTO events(seq, task_id, stream_id, parent_stream, ts, kind, card, body_id) \
                 VALUES (?1, 1, 0, NULL, 0, 0, x'00', NULL)",
                [seq],
            )
            .unwrap();
            index_event(
                &conn,
                seq,
                EventIndexText {
                    title: "match",
                    text: "match body",
                },
            )
            .unwrap();
        }
        let mut request = query("match");
        request.limit = 2;

        let hits = run_search(&conn, &request).unwrap();

        assert_eq!(hits.hits.len(), 2);
        assert!(hits.has_more);
    }

    #[test]
    fn delete_index_entries_removes_them_from_search() {
        let conn = open_indexed().unwrap();
        index_task(&conn, 1, "pagination work").unwrap();
        index_event(
            &conn,
            5,
            EventIndexText {
                title: "pagination",
                text: "pagination body",
            },
        )
        .unwrap();

        delete_task_index(&conn, 1).unwrap();
        delete_event_index(&conn, 5).unwrap();

        let hits = run_search(&conn, &query("pagination")).unwrap();
        assert!(hits.hits.is_empty());
    }
}
