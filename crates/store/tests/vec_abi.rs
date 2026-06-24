//! Build-verify gate: `sqlite-vec` ↔ bundled-rusqlite ABI composition.
//!
//! Asserts the `sqlite-vec` extension registers through `sqlite3_auto_extension`
//! and that a `vec0` virtual table plus a KNN `MATCH … k = ?` round-trips
//! against the `SQLite` bundled by rusqlite. An ABI skew fails here, at build
//! time, rather than at runtime; the `VecIndex` seam is the documented escape.

use rusqlite::Connection;
use store::schema::{EMBEDDING_DIM, bootstrap_writer};
use store::vector::{Vec0Index, VecIndex, register_vector_extension};

/// Builds a one-hot embedding on `axis`.
fn unit_vector(axis: usize) -> Vec<f32> {
    let mut vector = vec![0.0_f32; EMBEDDING_DIM];
    vector[axis % EMBEDDING_DIM] = 1.0;

    vector
}

/// Opens an in-memory database with the vector extension registered.
fn open_vectored() -> Result<Connection, Box<dyn std::error::Error>> {
    register_vector_extension();
    let conn = Connection::open_in_memory()?;
    bootstrap_writer(&conn)?;

    Ok(conn)
}

#[test]
fn vec0_virtual_table_is_created_against_bundled_sqlite() {
    let conn = open_vectored().unwrap();

    let created: i64 = conn
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE name = 'vec_events'",
            [],
            |row| row.get(0),
        )
        .unwrap();

    assert_eq!(created, 1);
}

#[test]
fn vec0_knn_round_trips_the_nearest_neighbor() {
    let conn = open_vectored().unwrap();
    let index = Vec0Index::new();
    index.upsert(&conn, 10, &unit_vector(0)).unwrap();
    index.upsert(&conn, 20, &unit_vector(1)).unwrap();

    let hits = index.knn(&conn, &unit_vector(0), 2).unwrap();

    assert_eq!(hits[0].seq, 10);
    assert!(hits[0].distance <= hits[1].distance);
}

#[test]
fn vec0_knn_within_restricts_to_candidate_rowids() {
    let conn = open_vectored().unwrap();
    let index = Vec0Index::new();
    index.upsert(&conn, 10, &unit_vector(0)).unwrap();
    index.upsert(&conn, 20, &unit_vector(0)).unwrap();

    let hits = index.knn_within(&conn, &unit_vector(0), 5, &[20]).unwrap();

    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].seq, 20);
}
