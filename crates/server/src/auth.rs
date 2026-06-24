//! Loopback authentication: CSPRNG token mint and constant-time comparison.
//!
//! The gateway binds `127.0.0.1` only, reachable via `ssh -L`. The loopback
//! token is a 256-bit value from `getrandom` (pinned to the 0.2 API) compared
//! in constant time via `subtle::ConstantTimeEq` to prevent timing oracles.

use subtle::ConstantTimeEq;

use crate::error::ServerError;

/// Length of the loopback auth token in bytes (256 bits).
const TOKEN_BYTES: usize = 32;

/// A loopback auth token minted from a CSPRNG.
///
/// Wraps a fixed-size byte array. Comparison uses constant-time equality to
/// prevent timing-based oracle attacks on the token value.
#[derive(Clone)]
pub struct AuthToken {
    /// The raw 256-bit token value.
    bytes: [u8; TOKEN_BYTES],
}

impl AuthToken {
    /// Mints a fresh token from the OS CSPRNG.
    ///
    /// # Errors
    /// Returns [`ServerError::Internal`] if the OS entropy source is unavailable.
    pub fn mint() -> Result<Self, ServerError> {
        let mut bytes = [0u8; TOKEN_BYTES];

        getrandom::getrandom(&mut bytes)
            .map_err(|e| ServerError::Internal(format!("token mint failed: {e}")))?;

        Ok(Self { bytes })
    }

    /// Returns the token as a hex-encoded string for file persistence.
    #[must_use]
    pub fn to_hex(&self) -> String {
        hex_encode(&self.bytes)
    }

    /// Validates a presented token against this token in constant time.
    ///
    /// Decodes the hex-encoded `presented` string and compares it to the stored
    /// bytes using `subtle::ConstantTimeEq`. Returns `Ok(())` on match.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::Unauthorized`] when the token is missing, malformed,
    /// wrong length, or does not match.
    pub fn verify(&self, presented: &str) -> Result<(), ServerError> {
        let decoded = hex_decode(presented).ok_or(ServerError::Unauthorized)?;

        if decoded.len() != TOKEN_BYTES {
            return Err(ServerError::Unauthorized);
        }

        let equal: bool = self.bytes.ct_eq(&decoded).into();

        if !equal {
            return Err(ServerError::Unauthorized);
        }

        Ok(())
    }
}

/// Hex-encodes a byte slice without allocating a formatter.
fn hex_encode(bytes: &[u8]) -> String {
    let mut hex = String::with_capacity(bytes.len() * 2);

    for byte in bytes {
        hex.push(nibble_to_char(byte >> 4));
        hex.push(nibble_to_char(byte & 0x0f));
    }

    hex
}

/// Converts a 4-bit nibble to its lowercase hex character.
fn nibble_to_char(nibble: u8) -> char {
    match nibble {
        0..=9 => (b'0' + nibble) as char,
        _ => (b'a' + nibble - 10) as char,
    }
}

/// Decodes a hex string into bytes, returning `None` on invalid input.
fn hex_decode(hex: &str) -> Option<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        return None;
    }

    let mut bytes = Vec::with_capacity(hex.len() / 2);

    for chunk in hex.as_bytes().chunks(2) {
        let high = char_to_nibble(chunk[0])?;
        let low = char_to_nibble(chunk[1])?;
        bytes.push((high << 4) | low);
    }

    Some(bytes)
}

/// Converts a hex ASCII byte to its 4-bit nibble value.
fn char_to_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{AuthToken, hex_decode, hex_encode};

    #[test]
    fn mint_produces_a_32_byte_token() {
        let token = AuthToken::mint().unwrap();

        assert_eq!(token.bytes.len(), 32);
    }

    #[test]
    fn to_hex_produces_64_character_lowercase_string() {
        let token = AuthToken::mint().unwrap();

        let hex = token.to_hex();

        assert_eq!(hex.len(), 64);
        assert!(hex.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn verify_accepts_a_matching_token() {
        let token = AuthToken::mint().unwrap();
        let hex = token.to_hex();

        let result = token.verify(&hex);

        assert!(result.is_ok());
    }

    #[test]
    fn verify_rejects_a_wrong_token() {
        let token = AuthToken::mint().unwrap();

        let result = token.verify("00".repeat(32).as_str());

        assert!(result.is_err());
    }

    #[test]
    fn verify_rejects_an_invalid_hex_string() {
        let token = AuthToken::mint().unwrap();

        let result = token.verify("not-hex");

        assert!(result.is_err());
    }

    #[test]
    fn verify_rejects_a_wrong_length_token() {
        let token = AuthToken::mint().unwrap();

        let result = token.verify("aabb");

        assert!(result.is_err());
    }

    #[test]
    fn hex_round_trips() {
        let bytes = [0xde, 0xad, 0xbe, 0xef];

        let encoded = hex_encode(&bytes);
        let decoded = hex_decode(&encoded).unwrap();

        assert_eq!(decoded, bytes);
    }

    #[test]
    fn hex_decode_handles_uppercase() {
        let decoded = hex_decode("DEADBEEF").unwrap();

        assert_eq!(decoded, [0xde, 0xad, 0xbe, 0xef]);
    }

    #[test]
    fn hex_decode_rejects_odd_length() {
        assert!(hex_decode("abc").is_none());
    }

    #[test]
    fn hex_decode_rejects_invalid_chars() {
        assert!(hex_decode("zzzz").is_none());
    }
}
