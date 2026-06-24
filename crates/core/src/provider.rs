//! The ACP providers a role can be run against.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::error::CoreError;

/// An ACP provider the normalizer launches as a subprocess over stdio.
///
/// The set is closed: each variant is a provider with a first-party ACP
/// integration the build supports end-to-end. The enum is deliberately not
/// `#[non_exhaustive]` — adding a provider is an intentional API change, so
/// downstream `match`es stay exhaustive and the compiler flags every site that
/// must handle a new provider.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Provider {
    /// The `kiro-cli` ACP provider.
    KiroCli,
    /// The `claude-code` ACP provider.
    ClaudeCode,
}

impl Provider {
    /// Every provider variant, in declaration order — the single source of truth
    /// for the known-provider set. Both [`Provider::as_str`]'s inverse parse
    /// ([`Provider::from_str`]) and the unknown-provider error hint derive from
    /// this array, so neither can drift from the actual variant set.
    const ALL: [Provider; 2] = [Self::KiroCli, Self::ClaudeCode];

    /// Returns the canonical lowercase identifier for this provider (`"kiro-cli"`
    /// / `"claude-code"`), used in configuration, logs, and the inverse
    /// [`Provider::from_str`].
    ///
    /// This is the ONE place the identifier strings live: [`Provider::from_str`]
    /// parses by matching against `as_str`, and [`fmt::Display`] renders through
    /// it, so a renamed identifier changes every direction at once.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::KiroCli => "kiro-cli",
            Self::ClaudeCode => "claude-code",
        }
    }

    /// Builds the "unknown provider" error message naming the unrecognized
    /// `value` and the full expected set.
    ///
    /// The expected set is derived from [`Provider::ALL`] via [`Provider::as_str`]
    /// — the same single source of truth the parse uses — so the hint can never
    /// list a provider the parser does not accept.
    fn unknown_provider_message(value: &str) -> String {
        let expected = Self::ALL
            .into_iter()
            .map(Provider::as_str)
            .collect::<Vec<_>>()
            .join(", ");

        format!("unknown provider \"{value}\" (expected one of: {expected})")
    }
}

impl fmt::Display for Provider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for Provider {
    type Err = CoreError;

    /// Parses a provider from its canonical identifier.
    ///
    /// Drives entirely off [`Provider::ALL`] and [`Provider::as_str`] — the
    /// single source of truth — by finding the variant whose identifier equals
    /// `value`, so a new variant parses with no second mapping to maintain.
    ///
    /// # Errors
    /// Returns [`CoreError::InvalidInput`] when `value` is not a known provider
    /// identifier; the message names the unrecognized value and the expected
    /// provider set.
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|provider| provider.as_str() == value)
            .ok_or_else(|| CoreError::InvalidInput(Self::unknown_provider_message(value)))
    }
}

#[cfg(test)]
mod tests {
    use super::Provider;
    use crate::error::CoreError;
    use crate::test_support::assert_msgpack_round_trip;
    use std::collections::HashSet;
    use std::str::FromStr;

    #[test]
    fn as_str_maps_each_variant_to_its_identifier() {
        assert_eq!(Provider::KiroCli.as_str(), "kiro-cli");
        assert_eq!(Provider::ClaudeCode.as_str(), "claude-code");
    }

    #[test]
    fn from_str_round_trips_every_known_identifier() {
        for provider in Provider::ALL {
            let parsed = Provider::from_str(provider.as_str()).expect("known identifier parses");

            assert_eq!(parsed, provider);
        }
    }

    #[test]
    fn from_str_rejects_an_unknown_identifier() {
        let result = Provider::from_str("gpt-cli");

        assert_eq!(
            result,
            Err(CoreError::InvalidInput(
                "unknown provider \"gpt-cli\" (expected one of: kiro-cli, claude-code)".to_owned()
            ))
        );
    }

    #[test]
    fn display_matches_the_canonical_identifier() {
        assert_eq!(Provider::ClaudeCode.to_string(), "claude-code");
    }

    #[test]
    fn provider_is_usable_as_a_set_key() {
        let mut providers = HashSet::new();
        providers.insert(Provider::KiroCli);

        assert!(providers.contains(&Provider::KiroCli));
        assert!(!providers.contains(&Provider::ClaudeCode));
    }

    #[test]
    fn every_variant_round_trips_through_msgpack() {
        for provider in Provider::ALL {
            assert_msgpack_round_trip(&provider);
        }
    }

    #[test]
    fn debug_renders_the_variant_name() {
        assert!(format!("{:?}", Provider::KiroCli).contains("KiroCli"));
    }
}
