//! Vector search: the `sqlite-vec` extension registration, the swappable
//! [`VecIndex`] seam, and the brute-force `vec0` implementation.
//!
//! Brute-force cosine distance over `vec0` is O(N) in the indexed row count, so
//! callers bound N with an FTS5/facet pre-filter and pass the surviving
//! candidate rowids to [`VecIndex::knn_within`]. The trait keeps an
//! approximate-nearest-neighbor implementation a drop-in replacement behind the
//! same interface once N outgrows brute force.

use std::os::raw::c_int;
use std::sync::Once;

use rusqlite::Connection;
use rusqlite::types::Value;

use crate::error::StoreError;
use crate::schema::EMBEDDING_DIM;

/// One ranked vector-search result.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct VecHit {
    /// The matching event's global seq (the `vec_events` rowid).
    pub seq: i64,
    /// The cosine distance to the query vector; smaller is a closer match.
    pub distance: f64,
}

/// A swappable vector-index seam over the event embeddings.
///
/// The shipped implementation is [`Vec0Index`] (brute-force `vec0`); an
/// approximate-nearest-neighbor index can replace it behind this trait without
/// touching callers. Implementations operate on a caller-supplied connection so
/// the writer and the read pool each use their own.
pub trait VecIndex: Send + Sync {
    /// The embedding dimension this index accepts.
    fn dimension(&self) -> usize;

    /// Inserts or replaces the embedding for one event.
    ///
    /// # Parameters
    /// - `conn`: a writable connection.
    /// - `seq`: the event's global seq (the index rowid).
    /// - `embedding`: the row's embedding; its length MUST equal
    ///   [`VecIndex::dimension`].
    ///
    /// # Errors
    /// Returns [`StoreError::InvalidInput`] if the embedding length is wrong, or
    /// [`StoreError::Sqlite`] if the write fails.
    fn upsert(&self, conn: &Connection, seq: i64, embedding: &[f32]) -> Result<(), StoreError>;

    /// Removes the embedding for one event, if present.
    ///
    /// # Parameters
    /// - `conn`: a writable connection.
    /// - `seq`: the event's global seq.
    ///
    /// # Errors
    /// Returns [`StoreError::Sqlite`] if the delete fails. Deleting an absent
    /// rowid is a no-op, not an error.
    fn delete(&self, conn: &Connection, seq: i64) -> Result<(), StoreError>;

    /// Returns the `k` nearest neighbors to `query` across the whole index.
    ///
    /// # Parameters
    /// - `conn`: a read or write connection.
    /// - `query`: the query embedding; length MUST equal the dimension.
    /// - `k`: the maximum number of neighbors to return.
    ///
    /// # Returns
    /// Up to `k` hits ordered by ascending distance; empty when the index is
    /// empty or `k == 0`.
    ///
    /// # Errors
    /// Returns [`StoreError::InvalidInput`] on a wrong-length query or
    /// [`StoreError::Sqlite`] if the query fails.
    fn knn(&self, conn: &Connection, query: &[f32], k: usize) -> Result<Vec<VecHit>, StoreError>;

    /// Returns the `k` nearest neighbors to `query` restricted to `candidates`.
    ///
    /// This is the budgeted path: an FTS5/facet pre-filter bounds the candidate
    /// set so brute-force distance is computed over a small subset.
    ///
    /// # Parameters
    /// - `conn`: a read or write connection.
    /// - `query`: the query embedding; length MUST equal the dimension.
    /// - `k`: the maximum number of neighbors to return.
    /// - `candidates`: the rowids to consider; an empty slice yields no hits.
    ///
    /// # Returns
    /// Up to `k` hits drawn from `candidates`, ordered by ascending distance.
    ///
    /// # Errors
    /// Returns [`StoreError::InvalidInput`] on a wrong-length query or
    /// [`StoreError::Sqlite`] if the query fails.
    fn knn_within(
        &self,
        conn: &Connection,
        query: &[f32],
        k: usize,
        candidates: &[i64],
    ) -> Result<Vec<VecHit>, StoreError>;
}

/// The brute-force `vec0` vector index.
#[derive(Clone, Copy, Debug, Default)]
pub struct Vec0Index;

impl Vec0Index {
    /// Creates a brute-force `vec0` index handle.
    ///
    /// # Returns
    /// A zero-sized handle; the index state lives in the `vec_events` table.
    #[must_use]
    pub fn new() -> Self {
        Self
    }

    /// Validates a vector's length against the fixed embedding dimension.
    ///
    /// # Parameters
    /// - `vector`: the embedding or query vector to check.
    ///
    /// # Errors
    /// Returns [`StoreError::InvalidInput`] when the length is not
    /// [`EMBEDDING_DIM`].
    fn check_dimension(vector: &[f32]) -> Result<(), StoreError> {
        if vector.len() == EMBEDDING_DIM {
            return Ok(());
        }

        Err(StoreError::InvalidInput(format!(
            "embedding length {} does not match dimension {EMBEDDING_DIM}",
            vector.len()
        )))
    }
}

impl VecIndex for Vec0Index {
    fn dimension(&self) -> usize {
        EMBEDDING_DIM
    }

    fn upsert(&self, conn: &Connection, seq: i64, embedding: &[f32]) -> Result<(), StoreError> {
        Self::check_dimension(embedding)?;
        let bytes = embedding_to_bytes(embedding);

        conn.prepare_cached("DELETE FROM vec_events WHERE rowid = ?1")?
            .execute([seq])?;
        conn.prepare_cached("INSERT INTO vec_events(rowid, embedding) VALUES (?1, ?2)")?
            .execute(rusqlite::params![seq, bytes])?;

        Ok(())
    }

    fn delete(&self, conn: &Connection, seq: i64) -> Result<(), StoreError> {
        conn.execute("DELETE FROM vec_events WHERE rowid = ?1", [seq])?;

        Ok(())
    }

    fn knn(&self, conn: &Connection, query: &[f32], k: usize) -> Result<Vec<VecHit>, StoreError> {
        Self::check_dimension(query)?;

        if k == 0 {
            return Ok(Vec::new());
        }

        let bytes = embedding_to_bytes(query);
        let limit = i64::try_from(k).unwrap_or(i64::MAX);

        query_knn_match(conn, &bytes, limit)
    }

    fn knn_within(
        &self,
        conn: &Connection,
        query: &[f32],
        k: usize,
        candidates: &[i64],
    ) -> Result<Vec<VecHit>, StoreError> {
        Self::check_dimension(query)?;

        if k == 0 || candidates.is_empty() {
            return Ok(Vec::new());
        }

        let bytes = embedding_to_bytes(query);
        let limit = i64::try_from(k).unwrap_or(i64::MAX);

        query_distance_scan(conn, &bytes, limit, candidates)
    }
}

/// Runs the native `vec0` KNN query over the whole index.
///
/// # Parameters
/// - `conn`: the connection to query.
/// - `query_bytes`: the little-endian float32 query vector.
/// - `limit`: the maximum number of neighbors (`k`).
///
/// # Returns
/// Hits ordered by ascending distance.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the KNN query fails.
fn query_knn_match(
    conn: &Connection,
    query_bytes: &[u8],
    limit: i64,
) -> Result<Vec<VecHit>, StoreError> {
    let mut stmt = conn.prepare_cached(
        "SELECT rowid, distance FROM vec_events \
         WHERE embedding MATCH ?1 AND k = ?2 ORDER BY distance",
    )?;
    let hits = stmt
        .query_map(rusqlite::params![query_bytes, limit], read_vec_hit)?
        .collect::<Result<Vec<_>, _>>()?;

    Ok(hits)
}

/// Runs a brute-force cosine-distance scan restricted to `candidates`.
///
/// # Parameters
/// - `conn`: the connection to query.
/// - `query_bytes`: the little-endian float32 query vector.
/// - `limit`: the maximum number of neighbors (`k`).
/// - `candidates`: the rowids to score.
///
/// # Returns
/// Up to `limit` hits drawn from `candidates`, ordered by ascending distance.
///
/// # Errors
/// Returns [`StoreError::Sqlite`] if the scan query fails.
fn query_distance_scan(
    conn: &Connection,
    query_bytes: &[u8],
    limit: i64,
    candidates: &[i64],
) -> Result<Vec<VecHit>, StoreError> {
    let placeholders = vec!["?"; candidates.len()].join(",");
    let sql = format!(
        "SELECT rowid, vec_distance_cosine(embedding, ?) AS d FROM vec_events \
         WHERE rowid IN ({placeholders}) ORDER BY d LIMIT ?"
    );
    let values = distance_scan_params(query_bytes, candidates, limit);
    let mut stmt = conn.prepare(&sql)?;
    let hits = stmt
        .query_map(rusqlite::params_from_iter(values), read_vec_hit)?
        .collect::<Result<Vec<_>, _>>()?;

    Ok(hits)
}

/// Builds the positional bind values for the candidate distance scan.
///
/// The order matches the query: the query vector, then each candidate rowid,
/// then the limit.
///
/// # Parameters
/// - `query_bytes`: the little-endian float32 query vector.
/// - `candidates`: the rowids to score.
/// - `limit`: the result cap.
///
/// # Returns
/// The bind values in positional order.
fn distance_scan_params(query_bytes: &[u8], candidates: &[i64], limit: i64) -> Vec<Value> {
    let mut values = Vec::with_capacity(candidates.len() + 2);
    values.push(Value::Blob(query_bytes.to_vec()));
    values.extend(candidates.iter().map(|rowid| Value::Integer(*rowid)));
    values.push(Value::Integer(limit));

    values
}

/// Reads a [`VecHit`] from a `(rowid, distance)` result row.
///
/// # Parameters
/// - `row`: a row exposing the rowid in column 0 and the distance in column 1.
///
/// # Returns
/// The decoded hit.
///
/// # Errors
/// Returns a [`rusqlite::Error`] if either column read fails.
fn read_vec_hit(row: &rusqlite::Row<'_>) -> rusqlite::Result<VecHit> {
    Ok(VecHit {
        seq: row.get(0)?,
        distance: row.get(1)?,
    })
}

/// Flattens an embedding into the little-endian float32 byte layout `vec0`
/// expects for a blob-bound vector.
///
/// # Parameters
/// - `embedding`: the float32 vector.
///
/// # Returns
/// The little-endian byte encoding (`4 * embedding.len()` bytes).
fn embedding_to_bytes(embedding: &[f32]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(embedding.len() * 4);
    for value in embedding {
        bytes.extend_from_slice(&value.to_le_bytes());
    }

    bytes
}

/// The `sqlite-vec` auto-extension entry point, in the C shape `SQLite` expects.
type AutoExtensionEntry = unsafe extern "C" fn(
    *mut rusqlite::ffi::sqlite3,
    *mut *mut std::os::raw::c_char,
    *const rusqlite::ffi::sqlite3_api_routines,
) -> c_int;

/// Registers the `sqlite-vec` loadable extension process-wide, exactly once.
///
/// MUST be called before opening any connection that uses the `vec_events`
/// table. The registration is idempotent across calls via a one-shot guard, so
/// repeated store opens in one process register the extension only once.
pub fn register_vector_extension() {
    static REGISTER: Once = Once::new();

    REGISTER.call_once(|| {
        // Registering sqlite-vec uses the sqlite3_auto_extension C FFI plus a
        // transmute of the entry point to the shape SQLite's loader expects;
        // this is the documented registration path and the crate's only unsafe.
        // allow: sole sqlite-vec FFI registration site, justified above
        #[allow(unsafe_code)]
        unsafe {
            let entry: AutoExtensionEntry =
                std::mem::transmute(sqlite_vec::sqlite3_vec_init as *const ());
            rusqlite::ffi::sqlite3_auto_extension(Some(entry));
        }
    });
}

#[cfg(test)]
mod tests {
    use super::{Vec0Index, VecIndex, register_vector_extension};
    use crate::schema::{EMBEDDING_DIM, bootstrap_writer};
    use rusqlite::Connection;

    /// Builds a one-hot embedding with `1.0` on `axis` and zeros elsewhere.
    fn unit_vector(axis: usize) -> Vec<f32> {
        let mut vector = vec![0.0_f32; EMBEDDING_DIM];
        vector[axis] = 1.0;

        vector
    }

    /// Opens an in-memory database with the vector extension registered.
    fn open_with_vectors() -> Result<Connection, Box<dyn std::error::Error>> {
        let conn = Connection::open_in_memory()?;
        register_vector_extension();
        bootstrap_writer(&conn)?;

        Ok(conn)
    }

    #[test]
    fn dimension_reports_the_model_size() {
        let index = Vec0Index::new();

        assert_eq!(index.dimension(), EMBEDDING_DIM);
    }

    #[test]
    fn upsert_rejects_a_wrong_length_embedding() {
        let conn = open_with_vectors().unwrap();
        let index = Vec0Index::new();

        let result = index.upsert(&conn, 1, &[0.0, 1.0]);

        assert!(result.is_err());
    }

    #[test]
    fn knn_returns_the_closest_row_first() {
        let conn = open_with_vectors().unwrap();
        let index = Vec0Index::new();
        index.upsert(&conn, 10, &unit_vector(0)).unwrap();
        index.upsert(&conn, 20, &unit_vector(1)).unwrap();

        let hits = index.knn(&conn, &unit_vector(0), 2).unwrap();

        assert_eq!(hits[0].seq, 10);
        assert!(hits[0].distance <= hits[1].distance);
    }

    #[test]
    fn upsert_replaces_an_existing_embedding() {
        let conn = open_with_vectors().unwrap();
        let index = Vec0Index::new();
        index.upsert(&conn, 10, &unit_vector(0)).unwrap();

        index.upsert(&conn, 10, &unit_vector(1)).unwrap();

        let count: i64 = conn
            .query_row(
                "SELECT count(*) FROM vec_events WHERE rowid = 10",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
    }

    #[test]
    fn knn_with_zero_k_returns_empty() {
        let conn = open_with_vectors().unwrap();
        let index = Vec0Index::new();
        index.upsert(&conn, 10, &unit_vector(0)).unwrap();

        let hits = index.knn(&conn, &unit_vector(0), 0).unwrap();

        assert!(hits.is_empty());
    }

    #[test]
    fn knn_rejects_a_wrong_length_query() {
        let conn = open_with_vectors().unwrap();
        let index = Vec0Index::new();

        let result = index.knn(&conn, &[1.0, 2.0], 5);

        assert!(result.is_err());
    }

    #[test]
    fn delete_removes_the_embedding() {
        let conn = open_with_vectors().unwrap();
        let index = Vec0Index::new();
        index.upsert(&conn, 10, &unit_vector(0)).unwrap();

        index.delete(&conn, 10).unwrap();

        let hits = index.knn(&conn, &unit_vector(0), 5).unwrap();
        assert!(hits.is_empty());
    }

    #[test]
    fn knn_within_restricts_to_candidates() {
        let conn = open_with_vectors().unwrap();
        let index = Vec0Index::new();
        index.upsert(&conn, 10, &unit_vector(0)).unwrap();
        index.upsert(&conn, 20, &unit_vector(0)).unwrap();

        let hits = index.knn_within(&conn, &unit_vector(0), 5, &[20]).unwrap();

        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].seq, 20);
    }

    #[test]
    fn knn_within_with_no_candidates_returns_empty() {
        let conn = open_with_vectors().unwrap();
        let index = Vec0Index::new();
        index.upsert(&conn, 10, &unit_vector(0)).unwrap();

        let hits = index.knn_within(&conn, &unit_vector(0), 5, &[]).unwrap();

        assert!(hits.is_empty());
    }

    #[test]
    fn knn_within_with_zero_k_returns_empty() {
        let conn = open_with_vectors().unwrap();
        let index = Vec0Index::new();
        index.upsert(&conn, 10, &unit_vector(0)).unwrap();

        let hits = index.knn_within(&conn, &unit_vector(0), 0, &[10]).unwrap();

        assert!(hits.is_empty());
    }
}
