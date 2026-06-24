//! Batched, ranked notifications: in-app default, opt-in off-box channels.
//!
//! A blocking summons (gate/block) fires immediately; "finished" notifications
//! batch. Never one ping per tool call. The in-app/desktop channel is the default
//! (on-box); Slack/email are explicit opt-in with redaction + TLS + timeout.

use agentspaces_core::TaskId;
use tracing::info;

/// The priority of a notification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotifyPriority {
    /// A blocking summons requiring immediate operator attention.
    Immediate,
    /// A batched notification delivered on the next batch window.
    Batched,
}

/// A notification to deliver to the operator.
#[derive(Clone, Debug)]
pub struct Notification {
    /// The owning task.
    pub task: TaskId,
    /// A short message describing what needs attention.
    pub message: String,
    /// The delivery priority.
    pub priority: NotifyPriority,
}

/// Dispatches a notification via the configured channel (in-app default).
///
/// Logs the notification event for the SSE surface to surface to the operator.
/// Off-box channels (Slack/email) are opt-in extensions not wired in the
/// initial server build.
pub fn dispatch(notification: &Notification) {
    info!(
        task = %notification.task,
        priority = ?notification.priority,
        message = %notification.message,
        "notification dispatched",
    );
}

#[cfg(test)]
mod tests {
    use super::{Notification, NotifyPriority, dispatch};
    use agentspaces_core::TaskId;

    #[test]
    fn dispatch_does_not_panic_on_immediate() {
        let notification = Notification {
            task: TaskId(1),
            message: "gate pending".to_owned(),
            priority: NotifyPriority::Immediate,
        };

        dispatch(&notification);
    }

    #[test]
    fn dispatch_does_not_panic_on_batched() {
        let notification = Notification {
            task: TaskId(2),
            message: "task finished".to_owned(),
            priority: NotifyPriority::Batched,
        };

        dispatch(&notification);
    }
}
