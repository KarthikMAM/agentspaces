//! Content-addressed bodies: size-gated `blake3` hashing, `zstd` compression,
//! sidecar spill for large payloads, and crash-recovery startup GC.
//!
//! A body is addressed by the first 16 bytes of its `blake3` hash — the address
//! is derived from the content, never from the codec, so the same bytes dedupe
//! to one row whether stored compressed inline, spilled to a sidecar, or (on a
//! fail-forward) kept raw. Hashing is size-gated so a large body never blocks a
//! reactor worker: small bodies hash on the calling thread in microseconds;
//! bodies past [`BODY_SPILL_THRESHOLD`] hash with the data-parallel
//! `update_rayon` path the writer runs off-reactor.

use std::io::Write;
use std::path::{Path, PathBuf};

use rusqlite::Connection;

use crate::error::StoreError;

/// Bodies at or below this size are stored inline in the `bodies.data` column;
/// larger bodies spill to a content-addressed sidecar file and hash off the
/// reactor.
pub const BODY_SPILL_THRESHOLD: usize = 256 * 1024;

/// The number of leading `blake3` bytes used as the content address.
///
/// Truncating to 128 bits gives a birthday bound around `2^64`, ample for a
/// dedup key while halving the index footprint of the full 256-bit digest.
pub const HASH_BYTES: usize = 16;

/// The `zstd` compression level applied to inline and spilled bodies — the
/// library default, balancing ratio against CPU on the offload pool.
const ZSTD_LEVEL: i32 = 3;

/// The sidecar filename suffix for a spilled, `zstd`-compressed body.
const SPILL_SUFFIX: &str = ".zst";

/// How a body's bytes are encoded in storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Codec {
    /// Stored verbatim inline (the fail-forward path when compression could not
    /// complete in time).
    Raw,
    /// `zstd`-compressed inline in the `bodies.data` column.
    Zstd,
    /// `zstd`-compressed in a sidecar file; `bodies.data` is NULL.
    ZstdSpill,
}

impl Codec {
    /// Returns the stable integer code stored in the `bodies.codec` column.
    ///
    /// # Returns
    /// `0` for [`Codec::Raw`], `1` for [`Codec::Zstd`], `2` for
    /// [`Codec::ZstdSpill`].
    #[must_use]
    pub fn as_code(self) -> i64 {
        match self {
            Self::Raw => 0,
            Self::Zstd => 1,
            Self::ZstdSpill => 2,
        }
    }

    /// Parses a `bodies.codec` integer back into a [`Codec`].
    ///
    /// # Parameters
    /// - `code`: the stored integer code.
    ///
    /// # Errors
    /// Returns [`StoreError::InvalidInput`] for any value outside `0..=2`.
    pub fn from_code(code: i64) -> Result<Self, StoreError> {
        match code {
            0 => Ok(Self::Raw),
            1 => Ok(Self::Zstd),
            2 => Ok(Self::ZstdSpill),
            other => Err(StoreError::InvalidInput(format!(
                "unknown body codec {other}"
            ))),
        }
    }

    /// Reports whether this codec stores its bytes in a sidecar file.
    #[must_use]
    pub fn is_spill(self) -> bool {
        matches!(self, Self::ZstdSpill)
    }
}

/// Computes the 16-byte content address of `data`, size-gating the hash work.
///
/// Bodies past [`BODY_SPILL_THRESHOLD`] use `blake3`'s data-parallel
/// `update_rayon`; the writer runs that path off the reactor. Small bodies hash
/// on the calling thread. The returned address is identical regardless of which
/// path produced it.
///
/// # Parameters
/// - `data`: the raw body bytes (may be empty).
///
/// # Returns
/// The first [`HASH_BYTES`] bytes of the `blake3` digest.
#[must_use]
pub fn content_hash(data: &[u8]) -> [u8; HASH_BYTES] {
    let mut hasher = blake3::Hasher::new();

    update_sized(&mut hasher, data);

    truncate_hash(&hasher.finalize())
}

/// Feeds `data` into `hasher`, choosing the parallel path for large inputs.
///
/// # Parameters
/// - `hasher`: the in-progress `blake3` hasher.
/// - `data`: the bytes to absorb.
fn update_sized(hasher: &mut blake3::Hasher, data: &[u8]) {
    if data.len() > BODY_SPILL_THRESHOLD {
        hasher.update_rayon(data);
        return;
    }

    hasher.update(data);
}

/// Truncates a full `blake3` digest to the [`HASH_BYTES`]-byte content address.
///
/// # Parameters
/// - `hash`: the finalized digest.
///
/// # Returns
/// The leading [`HASH_BYTES`] bytes.
fn truncate_hash(hash: &blake3::Hash) -> [u8; HASH_BYTES] {
    let mut address = [0_u8; HASH_BYTES];
    address.copy_from_slice(&hash.as_bytes()[..HASH_BYTES]);

    address
}

/// Compresses a body with `zstd` at the configured level.
///
/// # Parameters
/// - `data`: the raw body bytes.
///
/// # Returns
/// The compressed bytes.
///
/// # Errors
/// Returns [`StoreError::Io`] if compression fails.
pub fn compress(data: &[u8]) -> Result<Vec<u8>, StoreError> {
    let compressed = zstd::bulk::compress(data, ZSTD_LEVEL)?;

    Ok(compressed)
}

/// Reconstructs a body's raw bytes from its stored form.
///
/// # Parameters
/// - `codec`: how the stored bytes are encoded.
/// - `stored`: the stored bytes (inline blob or sidecar contents).
/// - `size_raw`: the original uncompressed length, used to size the
///   decompression buffer.
///
/// # Returns
/// The raw body bytes. For [`Codec::Raw`] the stored bytes are returned as-is.
///
/// # Errors
/// Returns [`StoreError::Io`] if decompression fails.
pub fn decompress(codec: Codec, stored: &[u8], size_raw: usize) -> Result<Vec<u8>, StoreError> {
    if codec == Codec::Raw {
        return Ok(stored.to_vec());
    }

    let raw = zstd::bulk::decompress(stored, size_raw)?;

    Ok(raw)
}

/// The sidecar store for spilled (>[`BODY_SPILL_THRESHOLD`]) bodies, plus the
/// startup reconciliation that keeps sidecar files and `bodies` rows consistent
/// after a crash.
#[derive(Clone, Debug)]
pub struct BodyStore {
    /// The directory holding content-addressed sidecar files.
    spill_dir: PathBuf,
}

impl BodyStore {
    /// Opens (creating if needed) the sidecar directory.
    ///
    /// # Parameters
    /// - `spill_dir`: the directory for spilled body files.
    ///
    /// # Errors
    /// Returns [`StoreError::Io`] if the directory cannot be created.
    pub fn new(spill_dir: PathBuf) -> Result<Self, StoreError> {
        std::fs::create_dir_all(&spill_dir)?;

        Ok(Self { spill_dir })
    }

    /// Returns the content-addressed path for a spilled body.
    ///
    /// # Parameters
    /// - `hash`: the body's content address.
    ///
    /// # Returns
    /// `<spill_dir>/<hex(hash)>.zst`.
    #[must_use]
    pub fn spill_path(&self, hash: &[u8; HASH_BYTES]) -> PathBuf {
        self.spill_dir
            .join(format!("{}{SPILL_SUFFIX}", hex_encode(hash)))
    }

    /// Writes a compressed body to its sidecar and fsyncs it before returning,
    /// so a committed row never references unflushed bytes.
    ///
    /// # Parameters
    /// - `hash`: the body's content address (the filename).
    /// - `compressed`: the `zstd`-compressed body bytes.
    ///
    /// # Errors
    /// Returns [`StoreError::Io`] if the write or fsync fails.
    pub fn write_spill(
        &self,
        hash: &[u8; HASH_BYTES],
        compressed: &[u8],
    ) -> Result<(), StoreError> {
        let path = self.spill_path(hash);
        let mut file = std::fs::File::create(&path)?;

        file.write_all(compressed)?;
        file.sync_all()?;

        Ok(())
    }

    /// Reads and decompresses a spilled body.
    ///
    /// # Parameters
    /// - `hash`: the body's content address.
    /// - `size_raw`: the original uncompressed length.
    ///
    /// # Returns
    /// The raw body bytes.
    ///
    /// # Errors
    /// Returns [`StoreError::NotFound`] if the sidecar is missing, or
    /// [`StoreError::Io`] if the read or decompression fails.
    pub fn read_spill(
        &self,
        hash: &[u8; HASH_BYTES],
        size_raw: usize,
    ) -> Result<Vec<u8>, StoreError> {
        let compressed = self.read_spill_raw(hash)?;

        decompress(Codec::ZstdSpill, &compressed, size_raw)
    }

    /// Reads a spilled body's raw `zstd`-compressed bytes without decompressing.
    ///
    /// Archival inlines these bytes into the cold store as a [`Codec::Zstd`]
    /// body so the cold copy is self-contained before the hot sidecar is pruned,
    /// avoiding the decompress-then-recompress round trip a full read would cost.
    ///
    /// # Parameters
    /// - `hash`: the body's content address.
    ///
    /// # Returns
    /// The sidecar's compressed bytes verbatim.
    ///
    /// # Errors
    /// Returns [`StoreError::NotFound`] if the sidecar is missing, or
    /// [`StoreError::Io`] if the read fails.
    pub fn read_spill_compressed(&self, hash: &[u8; HASH_BYTES]) -> Result<Vec<u8>, StoreError> {
        self.read_spill_raw(hash)
    }

    /// Reads a spilled body's raw `zstd`-compressed sidecar bytes verbatim.
    ///
    /// The shared read prelude behind both [`BodyStore::read_spill`] (which
    /// decompresses the result) and [`BodyStore::read_spill_compressed`] (which
    /// returns it as-is), so the existence check, the not-found mapping, and the
    /// sidecar read have one definition rather than two verbatim copies.
    ///
    /// # Parameters
    /// - `hash`: the body's content address (the sidecar filename).
    ///
    /// # Returns
    /// The sidecar's compressed bytes.
    ///
    /// # Errors
    /// Returns [`StoreError::NotFound`] if the sidecar is missing, or
    /// [`StoreError::Io`] if the read fails.
    fn read_spill_raw(&self, hash: &[u8; HASH_BYTES]) -> Result<Vec<u8>, StoreError> {
        let path = self.spill_path(hash);

        if !path.exists() {
            return Err(StoreError::NotFound(format!(
                "spill body {}",
                hex_encode(hash)
            )));
        }

        let compressed = std::fs::read(&path)?;

        Ok(compressed)
    }

    /// Removes a spilled body's sidecar, treating an already-absent file as
    /// success (idempotent, so archival deletion replays cleanly).
    ///
    /// # Parameters
    /// - `hash`: the body's content address.
    ///
    /// # Errors
    /// Returns [`StoreError::Io`] for a removal failure other than "not found".
    pub fn remove_spill(&self, hash: &[u8; HASH_BYTES]) -> Result<(), StoreError> {
        let path = self.spill_path(hash);

        match std::fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            // not-coverable: a remove_file failure other than NotFound (e.g. a
            // permission error) has no deterministic fault seam in tests.
            Err(error) => Err(StoreError::Io(error)),
        }
    }

    /// Reconciles sidecar files and `bodies` rows after a crash.
    ///
    /// Runs three idempotent passes: delete sidecar files with no matching
    /// `bodies` row; for spill rows whose sidecar is missing, null the
    /// referencing events and drop the row; and delete bodies whose refcount
    /// has reached zero (with their sidecars).
    ///
    /// # Parameters
    /// - `conn`: the writable connection.
    ///
    /// # Returns
    /// The total number of reconciliation actions taken.
    ///
    /// # Errors
    /// Returns [`StoreError::Io`] or [`StoreError::Sqlite`] if a pass fails.
    pub fn startup_gc(&self, conn: &Connection) -> Result<u64, StoreError> {
        let orphan_files = self.gc_orphan_spill_files(conn)?;
        let missing_bodies = self.gc_missing_spill_bodies(conn)?;
        let zero_refcount = gc_zero_refcount_bodies(self, conn)?;

        Ok(orphan_files + missing_bodies + zero_refcount)
    }

    /// Deletes sidecar files that no `bodies` row references.
    fn gc_orphan_spill_files(&self, conn: &Connection) -> Result<u64, StoreError> {
        let mut removed = 0;

        for entry in std::fs::read_dir(&self.spill_dir)? {
            removed += Self::reconcile_spill_file(conn, &entry?.path())?;
        }

        Ok(removed)
    }

    /// Removes one sidecar file when no `bodies` row carries its hash.
    fn reconcile_spill_file(conn: &Connection, path: &Path) -> Result<u64, StoreError> {
        let Some(hash) = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(parse_spill_hash)
        else {
            return Ok(0);
        };

        if body_exists(conn, &hash)? {
            return Ok(0);
        }

        std::fs::remove_file(path)?;

        Ok(1)
    }

    /// Repairs spill rows whose sidecar file vanished.
    fn gc_missing_spill_bodies(&self, conn: &Connection) -> Result<u64, StoreError> {
        let mut repaired = 0;

        for (body_id, hash) in collect_spill_bodies(conn)? {
            repaired += self.repair_if_missing(conn, body_id, &hash)?;
        }

        Ok(repaired)
    }

    /// Nulls referencing events and drops a spill row whose sidecar is missing.
    fn repair_if_missing(
        &self,
        conn: &Connection,
        body_id: i64,
        hash: &[u8; HASH_BYTES],
    ) -> Result<u64, StoreError> {
        if self.spill_path(hash).exists() {
            return Ok(0);
        }

        conn.execute(
            "UPDATE events SET body_id = NULL WHERE body_id = ?1",
            [body_id],
        )?;
        conn.execute("DELETE FROM bodies WHERE body_id = ?1", [body_id])?;

        Ok(1)
    }
}

/// Deletes bodies whose refcount has reached zero, plus any sidecar files.
fn gc_zero_refcount_bodies(store: &BodyStore, conn: &Connection) -> Result<u64, StoreError> {
    let mut pruned = 0;

    for (body_id, codec, hash) in collect_zero_refcount(conn)? {
        delete_body_row(store, conn, body_id, codec, &hash)?;
        pruned += 1;
    }

    Ok(pruned)
}

/// Deletes one body row and its sidecar (when spilled), sidecar-first.
///
/// The sidecar is removed before the row so a crash between the two leaves at
/// most an orphan sidecar (which [`BodyStore::startup_gc`] reclaims), never a
/// row pointing at a deleted sidecar. Shared by startup GC and the archivist so
/// the crash-safe ordering has one definition.
///
/// # Parameters
/// - `store`: the sidecar store the spill file is removed from.
/// - `conn`: the writable connection (or its open transaction).
/// - `body_id`: the row to delete.
/// - `codec`: the body's codec; only [`Codec::ZstdSpill`] has a sidecar.
/// - `hash`: the body's content address (the sidecar filename).
///
/// # Errors
/// Returns [`StoreError::Io`] if the sidecar removal fails or
/// [`StoreError::Sqlite`] if the row delete fails.
pub(crate) fn delete_body_row(
    store: &BodyStore,
    conn: &Connection,
    body_id: i64,
    codec: Codec,
    hash: &[u8; HASH_BYTES],
) -> Result<(), StoreError> {
    if codec.is_spill() {
        store.remove_spill(hash)?;
    }

    conn.execute("DELETE FROM bodies WHERE body_id = ?1", [body_id])?;

    Ok(())
}

/// Reports whether a `bodies` row carries the given content address.
fn body_exists(conn: &Connection, hash: &[u8; HASH_BYTES]) -> Result<bool, StoreError> {
    let count: i64 = conn.query_row(
        "SELECT count(*) FROM bodies WHERE hash = ?1",
        [hash.as_slice()],
        |row| row.get(0),
    )?;

    Ok(count > 0)
}

/// Collects `(body_id, hash)` for every spill-codec body row.
fn collect_spill_bodies(conn: &Connection) -> Result<Vec<(i64, [u8; HASH_BYTES])>, StoreError> {
    let mut stmt = conn.prepare("SELECT body_id, hash FROM bodies WHERE codec = ?1")?;
    let rows = stmt.query_map([Codec::ZstdSpill.as_code()], |row| {
        Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))
    })?;

    collect_hash_rows(rows)
}

/// Collects `(body_id, codec, hash)` for every body whose refcount is `<= 0`.
fn collect_zero_refcount(
    conn: &Connection,
) -> Result<Vec<(i64, Codec, [u8; HASH_BYTES])>, StoreError> {
    let mut stmt = conn.prepare("SELECT body_id, codec, hash FROM bodies WHERE refcount <= 0")?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, Vec<u8>>(2)?,
        ))
    })?;

    let mut out = Vec::new();
    for row in rows {
        let (body_id, code, hash) = row?;
        out.push((body_id, Codec::from_code(code)?, to_hash16(&hash)?));
    }

    Ok(out)
}

/// Materializes `(body_id, hash)` rows, converting each hash blob to a fixed
/// array.
fn collect_hash_rows<I>(rows: I) -> Result<Vec<(i64, [u8; HASH_BYTES])>, StoreError>
where
    I: Iterator<Item = rusqlite::Result<(i64, Vec<u8>)>>,
{
    let mut out = Vec::new();

    for row in rows {
        let (body_id, hash) = row?;
        out.push((body_id, to_hash16(&hash)?));
    }

    Ok(out)
}

/// Converts a hash blob to the fixed [`HASH_BYTES`] content-address array.
///
/// The single conversion point for a stored `bodies.hash` blob, shared by the
/// read pool and the archivist so the length invariant and its error message
/// have one definition.
///
/// # Parameters
/// - `blob`: the stored hash bytes.
///
/// # Returns
/// The content address.
///
/// # Errors
/// Returns [`StoreError::InvalidInput`] if the blob is not [`HASH_BYTES`] long.
pub(crate) fn to_hash16(blob: &[u8]) -> Result<[u8; HASH_BYTES], StoreError> {
    <[u8; HASH_BYTES]>::try_from(blob).map_err(|_| {
        StoreError::InvalidInput(format!("hash length {} is not {HASH_BYTES}", blob.len()))
    })
}

/// Hex-encodes bytes for a content-addressed filename.
fn hex_encode(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    bytes.iter().fold(
        String::with_capacity(bytes.len() * 2),
        |mut encoded, byte| {
            let _ = write!(encoded, "{byte:02x}");

            encoded
        },
    )
}

/// Parses a sidecar filename back into a content address.
///
/// # Parameters
/// - `file_name`: a candidate sidecar filename.
///
/// # Returns
/// The decoded address, or `None` when the name is not a valid
/// `<32 hex chars>.zst`.
fn parse_spill_hash(file_name: &str) -> Option<[u8; HASH_BYTES]> {
    let hex = file_name.strip_suffix(SPILL_SUFFIX)?;
    let bytes = hex.as_bytes();

    if bytes.len() != HASH_BYTES * 2 {
        return None;
    }

    decode_hex_pairs(bytes)
}

/// Decodes `2 * HASH_BYTES` ASCII hex digits into the content address.
fn decode_hex_pairs(bytes: &[u8]) -> Option<[u8; HASH_BYTES]> {
    let mut address = [0_u8; HASH_BYTES];

    for (index, slot) in address.iter_mut().enumerate() {
        let pair = std::str::from_utf8(&bytes[index * 2..index * 2 + 2]).ok()?;
        *slot = u8::from_str_radix(pair, 16).ok()?;
    }

    Some(address)
}

#[cfg(test)]
mod tests {
    use super::{
        BODY_SPILL_THRESHOLD, BodyStore, Codec, HASH_BYTES, compress, content_hash, decompress,
        parse_spill_hash, to_hash16,
    };
    use crate::error::StoreError;
    use crate::schema::bootstrap_writer;
    use rusqlite::Connection;
    use tempfile::TempDir;

    /// Builds a body store rooted in a fresh temporary directory.
    fn body_store() -> Result<(TempDir, BodyStore), Box<dyn std::error::Error>> {
        let dir = TempDir::new()?;
        let store = BodyStore::new(dir.path().join("bodies"))?;

        Ok((dir, store))
    }

    /// Opens an in-memory database with the schema bootstrapped.
    fn open_writer() -> Result<Connection, Box<dyn std::error::Error>> {
        let conn = Connection::open_in_memory()?;
        crate::vector::register_vector_extension();
        bootstrap_writer(&conn)?;

        Ok(conn)
    }

    #[test]
    fn codec_codes_round_trip() {
        for codec in [Codec::Raw, Codec::Zstd, Codec::ZstdSpill] {
            let decoded = Codec::from_code(codec.as_code()).unwrap();

            assert_eq!(decoded, codec);
        }
    }

    #[test]
    fn codec_from_unknown_code_is_rejected() {
        let result = Codec::from_code(9);

        assert!(result.is_err());
    }

    #[test]
    fn codec_is_spill_only_for_the_spill_variant() {
        assert!(Codec::ZstdSpill.is_spill());
        assert!(!Codec::Zstd.is_spill());
    }

    #[test]
    fn content_hash_is_stable_and_sixteen_bytes() {
        let first = content_hash(b"durable event body");
        let second = content_hash(b"durable event body");

        assert_eq!(first, second);
        assert_eq!(first.len(), HASH_BYTES);
    }

    #[test]
    fn content_hash_uses_the_parallel_path_for_large_bodies() {
        let large = vec![7_u8; BODY_SPILL_THRESHOLD + 1];

        let hash = content_hash(&large);

        assert_eq!(hash.len(), HASH_BYTES);
    }

    #[test]
    fn zstd_round_trips_through_compress_and_decompress() {
        let raw = b"the quick brown fox".repeat(64);

        let compressed = compress(&raw).unwrap();
        let restored = decompress(Codec::Zstd, &compressed, raw.len()).unwrap();

        assert_eq!(restored, raw);
    }

    #[test]
    fn raw_codec_decompresses_to_the_input() {
        let raw = b"uncompressed".to_vec();

        let restored = decompress(Codec::Raw, &raw, raw.len()).unwrap();

        assert_eq!(restored, raw);
    }

    #[test]
    fn spill_write_then_read_round_trips() {
        let (_dir, store) = body_store().unwrap();
        let raw = vec![3_u8; 1024];
        let hash = content_hash(&raw);
        let compressed = compress(&raw).unwrap();

        store.write_spill(&hash, &compressed).unwrap();
        let restored = store.read_spill(&hash, raw.len()).unwrap();

        assert_eq!(restored, raw);
    }

    #[test]
    fn read_spill_reports_not_found_for_a_missing_body() {
        let (_dir, store) = body_store().unwrap();

        let result = store.read_spill(&[0_u8; HASH_BYTES], 10);

        assert!(result.is_err());
    }

    #[test]
    fn remove_spill_is_idempotent() {
        let (_dir, store) = body_store().unwrap();
        let hash = [9_u8; HASH_BYTES];
        store.write_spill(&hash, b"x").unwrap();

        store.remove_spill(&hash).unwrap();
        store.remove_spill(&hash).unwrap();

        assert!(!store.spill_path(&hash).exists());
    }

    #[test]
    fn parse_spill_hash_accepts_valid_and_rejects_invalid_names() {
        let valid = format!("{}.zst", "ab".repeat(HASH_BYTES));

        assert!(parse_spill_hash(&valid).is_some());
        assert!(parse_spill_hash("not-a-body.txt").is_none());
        assert!(parse_spill_hash("short.zst").is_none());
        assert!(parse_spill_hash("zz".repeat(HASH_BYTES).as_str()).is_none());
    }

    #[test]
    fn startup_gc_deletes_orphan_spill_files() {
        let (_dir, store) = body_store().unwrap();
        let conn = open_writer().unwrap();
        let hash = [1_u8; HASH_BYTES];
        store.write_spill(&hash, b"orphan").unwrap();

        let actions = store.startup_gc(&conn).unwrap();

        assert_eq!(actions, 1);
        assert!(!store.spill_path(&hash).exists());
    }

    #[test]
    fn startup_gc_repairs_a_spill_row_with_a_missing_sidecar() {
        let (_dir, store) = body_store().unwrap();
        let conn = open_writer().unwrap();
        conn.execute(
            "INSERT INTO bodies(hash, codec, size_raw, refcount, data) \
             VALUES (?1, ?2, 10, 1, NULL)",
            rusqlite::params![[2_u8; HASH_BYTES].as_slice(), Codec::ZstdSpill.as_code()],
        )
        .unwrap();

        let actions = store.startup_gc(&conn).unwrap();

        let remaining: i64 = conn
            .query_row("SELECT count(*) FROM bodies", [], |row| row.get(0))
            .unwrap();
        assert_eq!(actions, 1);
        assert_eq!(remaining, 0);
    }

    #[test]
    fn startup_gc_prunes_zero_refcount_bodies_and_their_sidecars() {
        let (_dir, store) = body_store().unwrap();
        let conn = open_writer().unwrap();
        let hash = [4_u8; HASH_BYTES];
        store.write_spill(&hash, b"dead").unwrap();
        conn.execute(
            "INSERT INTO bodies(hash, codec, size_raw, refcount, data) \
             VALUES (?1, ?2, 10, 0, NULL)",
            rusqlite::params![hash.as_slice(), Codec::ZstdSpill.as_code()],
        )
        .unwrap();

        let actions = store.startup_gc(&conn).unwrap();

        assert_eq!(actions, 1);
        assert!(!store.spill_path(&hash).exists());
    }

    #[test]
    fn startup_gc_ignores_a_non_spill_filename() {
        let dir = TempDir::new().unwrap();
        let spill_dir = dir.path().join("bodies");
        let store = BodyStore::new(spill_dir.clone()).unwrap();
        let conn = open_writer().unwrap();
        let junk = spill_dir.join("not-a-body.txt");
        std::fs::write(&junk, b"junk").unwrap();

        let actions = store.startup_gc(&conn).unwrap();

        assert_eq!(actions, 0);
        assert!(junk.exists());
    }

    #[test]
    fn to_hash16_rejects_a_wrong_length_blob() {
        let result = to_hash16(&[1, 2, 3]);

        assert!(matches!(result, Err(StoreError::InvalidInput(_))));
    }
}
