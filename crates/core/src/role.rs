//! Role domain types: the agent personas a workflow state runs.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::provider::Provider;

/// An agent persona bound to a provider, run at one or more workflow states.
///
/// A role pairs a stable [`RoleId`] with a display name, optional standing
/// instructions (the persona's system prompt, distinct from the per-run brief
/// passed to [`crate::RoleRunner::run_role`]), and the [`ProviderSpec`] used to
/// launch it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Role {
    /// The role's stable [`RoleId`] identifier, referenced from workflow states.
    pub id: RoleId,
    /// The human-readable display name shown in the UI role picker.
    pub name: String,
    /// Standing persona instructions applied to every run of this role, distinct
    /// from the per-run brief passed to [`crate::RoleRunner::run_role`].
    pub instructions: Option<String>,
    /// The [`ProviderSpec`] describing how to launch the provider subprocess
    /// backing this role.
    pub provider: ProviderSpec,
}

/// A stable role identifier (e.g. `"intake"`, `"design"`, `"dev"`).
///
/// A newtype over `String` so a role id cannot be confused with an arbitrary
/// string at a call site, and so `crates/mcp` can convert an inbound argument
/// with `role.into()`. The inner value is public for direct construction and
/// comparison.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RoleId(pub String);

impl RoleId {
    /// Borrows the identifier as a string slice for comparison and lookup; never
    /// empty for a well-formed role.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<String> for RoleId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for RoleId {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl fmt::Display for RoleId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// How to launch a provider subprocess for a role.
///
/// The launch contract `crates/acp` consumes to spawn an ACP provider over
/// stdio: which [`Provider`] integration to use, the executable and its
/// arguments, and the environment overrides, mapped to the ACP
/// `McpServerStdio { name, command, args, env }` launch shape.
///
/// # Invariants
/// `command` is the executable to spawn; `args` are passed verbatim in order;
/// `env` overrides are applied on top of the inherited environment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderSpec {
    /// The [`Provider`] integration this spec launches, selecting the ACP
    /// protocol variant.
    pub provider: Provider,
    /// The executable path or name to spawn as a subprocess.
    pub command: String,
    /// The arguments passed to the executable in order, forming the full
    /// command line.
    pub args: Vec<String>,
    /// The environment variable overrides applied on top of the inherited
    /// process environment when spawning the provider subprocess.
    pub env: Vec<EnvVar>,
}

/// A single environment variable passed to a launched provider subprocess.
///
/// Named rather than a bare `(String, String)` tuple so the key and value are
/// unambiguous at every use site.
///
/// # Secret redaction
/// Provider env vars routinely carry credentials (e.g. `ANTHROPIC_API_KEY`), so
/// `Debug` is hand-written to render the key but mask the value as
/// `"<redacted>"`. A derived `Debug` would leak the secret value into any log,
/// trace, or panic message that formats a [`ProviderSpec`] or [`Role`] — both
/// embed `EnvVar` and derive `Debug`, so the redaction propagates through them.
/// The value is still serialized (the launcher needs it), so this guards only the
/// human-facing `Debug` surface, consistent with the OWASP "keep secrets out of
/// logs" guidance.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnvVar {
    /// The environment variable name (e.g. `"ANTHROPIC_API_KEY"`).
    pub key: String,
    /// The environment variable value, which may contain secrets and is
    /// therefore redacted from [`Debug`] output.
    pub value: String,
}

impl fmt::Debug for EnvVar {
    /// Formats the variable with its value redacted as `"<redacted>"`, so a secret
    /// never leaks through `{:?}` — directly or via an enclosing
    /// [`ProviderSpec`]/[`Role`].
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EnvVar")
            .field("key", &self.key)
            .field("value", &"<redacted>")
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::{EnvVar, ProviderSpec, Role, RoleId};
    use crate::provider::Provider;
    use crate::test_support::assert_msgpack_round_trip;
    use std::collections::HashSet;

    /// Builds a representative `kiro-cli` [`ProviderSpec`] carrying a command, one
    /// arg, and one env override, so a round-trip and debug assertion exercise
    /// every field.
    fn sample_spec() -> ProviderSpec {
        ProviderSpec {
            provider: Provider::KiroCli,
            command: "kiro-cli".to_owned(),
            args: vec!["--acp".to_owned()],
            env: vec![EnvVar {
                key: "RUST_LOG".to_owned(),
                value: "info".to_owned(),
            }],
        }
    }

    /// Builds a representative [`Role`] bound to the [`sample_spec`] provider, with
    /// a display name and standing instructions, so a round-trip or debug
    /// assertion covers every field.
    fn sample_role() -> Role {
        Role {
            id: RoleId::from("dev"),
            name: "Developer".to_owned(),
            instructions: Some("Write production-grade code.".to_owned()),
            provider: sample_spec(),
        }
    }

    #[test]
    fn role_id_converts_from_owned_and_borrowed_strings() {
        let from_owned: RoleId = "dev".to_owned().into();
        let from_borrowed: RoleId = "dev".into();

        assert_eq!(from_owned, from_borrowed);
    }

    #[test]
    fn role_id_exposes_its_text_and_displays_it() {
        let id = RoleId::from("review");

        assert_eq!(id.as_str(), "review");
        assert_eq!(id.to_string(), "review");
    }

    #[test]
    fn role_id_is_usable_as_a_set_key() {
        let mut ids = HashSet::new();
        ids.insert(RoleId::from("ship"));

        assert!(ids.contains(&RoleId::from("ship")));
        assert!(!ids.contains(&RoleId::from("dev")));
    }

    #[test]
    fn provider_spec_round_trips_through_msgpack() {
        let spec = sample_spec();

        assert_msgpack_round_trip(&spec);
    }

    #[test]
    fn provider_spec_preserves_equality_on_clone() {
        let spec = sample_spec();

        assert_eq!(spec.clone(), spec);
    }

    #[test]
    fn env_var_round_trips_through_msgpack() {
        assert_msgpack_round_trip(&EnvVar {
            key: "PATH".to_owned(),
            value: "/usr/bin".to_owned(),
        });
    }

    #[test]
    fn env_var_debug_redacts_the_secret_value() {
        let var = EnvVar {
            key: "ANTHROPIC_API_KEY".to_owned(),
            value: "sk-secret-must-not-leak".to_owned(),
        };

        let rendered = format!("{var:?}");

        assert!(rendered.contains("ANTHROPIC_API_KEY"));
        assert!(!rendered.contains("sk-secret-must-not-leak"));
        assert!(rendered.contains("<redacted>"));
    }

    #[test]
    fn role_debug_does_not_leak_a_provider_env_secret() {
        let mut role = sample_role();
        role.provider.env = vec![EnvVar {
            key: "ANTHROPIC_API_KEY".to_owned(),
            value: "sk-secret-must-not-leak".to_owned(),
        }];

        let rendered = format!("{role:?}");

        assert!(!rendered.contains("sk-secret-must-not-leak"));
        assert!(rendered.contains("<redacted>"));
    }

    #[test]
    fn role_round_trips_through_msgpack() {
        let role = sample_role();

        assert_msgpack_round_trip(&role);
    }

    #[test]
    fn role_preserves_equality_on_clone() {
        let role = sample_role();

        assert_eq!(role.clone(), role);
    }

    #[test]
    fn role_id_round_trips_through_msgpack() {
        assert_msgpack_round_trip(&RoleId::from("intake"));
    }
}
