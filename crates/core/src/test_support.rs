//! Shared `#[cfg(test)]` assertion helpers for the `agentspaces_core` crate.
//!
//! Two assertion clusters recurred verbatim across the per-module unit tests:
//! the serde msgpack round-trip and the `serde_bytes` compact-`bin8` frame
//! guard. Consolidating them here removes the duplicated round-trip boilerplate
//! and the twin frame guard, so a change to the encoder or the frame check is a
//! single-site edit rather than a crate-wide sweep.
//!
//! [`assert_msgpack_round_trip`] proves that every domain type's `Serialize` and
//! `Deserialize` derives are symmetrical — a property the wire protocol relies
//! on. [`assert_encodes_as_msgpack_bin8`] guards the `#[serde(with =
//! "serde_bytes")]` attribute on byte-vector fields: without the attribute, a
//! `Vec<u8>` encodes as an array of integers (one or two bytes per element),
//! while the attribute encodes the same payload as one contiguous `bin8` frame
//! that is both smaller and faster to decode.

use std::fmt::Debug;

use serde::Serialize;
use serde::de::DeserializeOwned;

/// The result type the fallible test helpers return.
///
/// A test helper performing a genuinely fallible operation — a msgpack
/// encode/decode — returns this and propagates with `?`, so a failure surfaces as
/// a typed error the calling `#[test]` unwraps with a message rather than a panic
/// buried inside the helper. The boxed error unifies the distinct codec and
/// domain error types behind one return type.
pub(crate) type TestResult = Result<(), Box<dyn std::error::Error>>;

/// Asserts `value` survives an `rmp_serde` msgpack encode/decode round-trip
/// unchanged. Both encode and decode are infallible for well-formed
/// `Serialize + DeserializeOwned` derives, so a failure here is a broken derive
/// and panics immediately with a diagnostic message.
pub(crate) fn assert_msgpack_round_trip<T>(value: &T)
where
    T: Serialize + DeserializeOwned + PartialEq + Debug,
{
    let bytes = rmp_serde::to_vec_named(value).expect("serialize round-trip value");
    let decoded: T = rmp_serde::from_slice(&bytes).expect("deserialize round-trip value");

    assert_eq!(&decoded, value);
}

/// Asserts `encoded` contains `payload` as one contiguous msgpack `bin8` frame
/// (`0xc4`, a one-byte length, then the bytes verbatim) — the proof a
/// `#[serde(with = "serde_bytes")]` byte field encodes compactly rather than as a
/// msgpack array, where every byte `> 127` would expand to a two-byte int and
/// erase the contiguous frame. The guard fails the moment the attribute is
/// dropped.
///
/// # Errors
/// Returns an error when `payload` exceeds 255 bytes — beyond the `bin8` size
/// class this guard can frame.
pub(crate) fn assert_encodes_as_msgpack_bin8(encoded: &[u8], payload: &[u8]) -> TestResult {
    let length = u8::try_from(payload.len())
        .map_err(|_| format!("bin8 payload must be <= 255 bytes, got {}", payload.len()))?;
    let mut frame = Vec::with_capacity(payload.len() + 2);
    frame.push(0xc4);
    frame.push(length);
    frame.extend_from_slice(payload);

    assert!(
        encoded
            .windows(frame.len())
            .any(|window| window == frame.as_slice()),
        "expected a compact msgpack bin8 frame (serde_bytes); an array-of-int \
         encoding means the serde_bytes attribute was dropped"
    );
    Ok(())
}

#[test]
fn bin8_guard_rejects_a_payload_larger_than_the_bin8_size_class() {
    let oversize = vec![0_u8; 256];

    let result = assert_encodes_as_msgpack_bin8(&[], &oversize);

    assert!(result.is_err());
}
