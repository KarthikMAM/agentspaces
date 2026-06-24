//! Maps an autopilot permission decision onto an ACP permission-request outcome.

use agent_client_protocol::schema::v1::{
    PermissionOption, PermissionOptionKind, RequestPermissionOutcome, RequestPermissionRequest,
    SelectedPermissionOutcome,
};

/// The decision an autopilot policy reaches for a provider permission request.
///
/// The policy that produces this value lives with the caller (it consults the
/// task's autopilot setting and, when autopilot is off, the operator's choice).
/// This crate only translates the decision into the wire outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PermissionDecision {
    /// Approve the operation by selecting an allow-capable option.
    Allow,
    /// Decline the operation, answering the request as cancelled.
    Reject,
}

/// Resolves a permission request into its ACP outcome under the given decision.
///
/// # Parameters
/// - `request`: the provider's permission request, carrying the selectable options.
/// - `decision`: the autopilot decision to apply.
///
/// # Returns
/// [`RequestPermissionOutcome::Selected`] with the first allow-capable option when
/// `decision` is [`PermissionDecision::Allow`] and such an option is offered;
/// [`RequestPermissionOutcome::Cancelled`] when the decision is
/// [`PermissionDecision::Reject`] or no allow-capable option is offered (including
/// an empty option list).
#[must_use]
pub fn resolve_permission(
    request: &RequestPermissionRequest,
    decision: PermissionDecision,
) -> RequestPermissionOutcome {
    if decision == PermissionDecision::Reject {
        return RequestPermissionOutcome::Cancelled;
    }

    let Some(option) = request.options.iter().find(|option| is_allow(option)) else {
        return RequestPermissionOutcome::Cancelled;
    };

    RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(option.option_id.clone()))
}

/// Reports whether a permission option grants (rather than denies) the operation.
///
/// # Parameters
/// - `option`: the permission option to classify.
///
/// # Returns
/// `true` for [`PermissionOptionKind::AllowOnce`] / [`PermissionOptionKind::AllowAlways`],
/// `false` for every other (including future) option kind.
fn is_allow(option: &PermissionOption) -> bool {
    matches!(
        option.kind,
        PermissionOptionKind::AllowOnce | PermissionOptionKind::AllowAlways
    )
}

#[cfg(test)]
mod tests {
    use super::{PermissionDecision, resolve_permission};
    use agent_client_protocol::schema::v1::{
        PermissionOption, PermissionOptionKind, RequestPermissionOutcome, RequestPermissionRequest,
        SelectedPermissionOutcome, ToolCallUpdate, ToolCallUpdateFields,
    };

    /// Builds a permission option with the given id and kind under a fixed label.
    fn option(id: &str, kind: PermissionOptionKind) -> PermissionOption {
        PermissionOption::new(id.to_owned(), "label", kind)
    }

    /// Builds a permission request offering the given options for a fixed tool call.
    fn request_with(options: Vec<PermissionOption>) -> RequestPermissionRequest {
        let tool_call = ToolCallUpdate::new("call-1", ToolCallUpdateFields::default());

        RequestPermissionRequest::new("session-1", tool_call, options)
    }

    #[test]
    fn reject_decision_cancels_regardless_of_options() {
        let request = request_with(vec![option("a", PermissionOptionKind::AllowOnce)]);

        let outcome = resolve_permission(&request, PermissionDecision::Reject);

        assert_eq!(outcome, RequestPermissionOutcome::Cancelled);
    }

    #[test]
    fn allow_selects_the_first_allow_once_option() {
        let request = request_with(vec![
            option("reject", PermissionOptionKind::RejectOnce),
            option("once", PermissionOptionKind::AllowOnce),
        ]);

        let outcome = resolve_permission(&request, PermissionDecision::Allow);

        assert_eq!(
            outcome,
            RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new("once"))
        );
    }

    #[test]
    fn allow_selects_an_allow_always_option_when_present() {
        let request = request_with(vec![option("always", PermissionOptionKind::AllowAlways)]);

        let outcome = resolve_permission(&request, PermissionDecision::Allow);

        assert_eq!(
            outcome,
            RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new("always"))
        );
    }

    #[test]
    fn allow_cancels_when_only_reject_options_are_offered() {
        let request = request_with(vec![
            option("reject-once", PermissionOptionKind::RejectOnce),
            option("reject-always", PermissionOptionKind::RejectAlways),
        ]);

        let outcome = resolve_permission(&request, PermissionDecision::Allow);

        assert_eq!(outcome, RequestPermissionOutcome::Cancelled);
    }

    #[test]
    fn allow_cancels_when_no_options_are_offered() {
        let request = request_with(Vec::new());

        let outcome = resolve_permission(&request, PermissionDecision::Allow);

        assert_eq!(outcome, RequestPermissionOutcome::Cancelled);
    }
}
