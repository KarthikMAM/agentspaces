//! The deserialized arguments for the `run_role` MCP tool.

use schemars::JsonSchema;
use serde::Deserialize;

/// The arguments a client supplies when invoking the `run_role` tool.
///
/// Deserialized from the MCP tool-call payload and JSON-Schema-described for
/// client discovery. Both fields are required: an absent or wrong-typed field
/// fails deserialization at the protocol boundary before the tool body runs, so
/// the tool never observes a partially-formed argument set.
///
/// # Invariants
/// `role` is a role identifier converted to an `agentspaces_core::RoleId`;
/// `brief` is passed verbatim to the role as its per-run instruction.
#[derive(Clone, Debug, Deserialize, JsonSchema)]
pub struct RunRoleArgs {
    /// The id of the role to run (e.g. `"dev"`).
    pub role: String,
    /// The per-run instruction passed verbatim to the role.
    pub brief: String,
}

#[cfg(test)]
mod tests {
    use super::RunRoleArgs;

    #[test]
    fn deserializes_from_a_complete_json_payload() {
        let payload = r#"{"role":"dev","brief":"add pagination"}"#;

        let args: RunRoleArgs =
            serde_json::from_str(payload).expect("a complete payload deserializes");

        assert_eq!(args.role, "dev");
        assert_eq!(args.brief, "add pagination");
    }

    #[test]
    fn rejects_a_payload_missing_a_required_field() {
        let payload = r#"{"role":"dev"}"#;

        let parsed = serde_json::from_str::<RunRoleArgs>(payload);

        assert!(
            parsed.is_err(),
            "a payload missing the required brief field must fail at the boundary"
        );
    }

    #[test]
    fn derives_a_json_schema_naming_both_fields() {
        let schema = schemars::schema_for!(RunRoleArgs);

        let rendered = serde_json::to_string(&schema).expect("the derived schema serializes");

        assert!(rendered.contains("role"));
        assert!(rendered.contains("brief"));
    }

    #[test]
    fn clone_preserves_both_fields() {
        let args = RunRoleArgs {
            role: "review".to_owned(),
            brief: "check".to_owned(),
        };

        let copy = args.clone();

        assert_eq!(copy.role, args.role);
        assert_eq!(copy.brief, args.brief);
    }

    #[test]
    fn debug_renders_the_field_values() {
        let args = RunRoleArgs {
            role: "review".to_owned(),
            brief: "check".to_owned(),
        };

        let rendered = format!("{args:?}");

        assert!(rendered.contains("review"));
        assert!(rendered.contains("check"));
    }
}
