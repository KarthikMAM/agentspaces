//! The server crate error type and its mapping to HTTP responses.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use thiserror::Error;
use tracing::error;

use agentspaces_core::CoreError;

/// Errors surfaced by the server crate at the gateway boundary.
///
/// Each variant maps to a specific HTTP status code via [`IntoResponse`]. The
/// display text is logged server-side; the client receives a safe, redacted
/// message body.
#[derive(Debug, Error)]
pub enum ServerError {
    /// A store operation (commit, read, search, archive) failed.
    #[error("store: {0}")]
    Store(String),

    /// The request payload failed validation at the gateway boundary.
    #[error("bad request: {0}")]
    BadRequest(String),

    /// The loopback auth token is missing or invalid.
    #[error("unauthorized")]
    Unauthorized,

    /// A referenced entity does not exist.
    #[error("not found: {0}")]
    NotFound(String),

    /// An internal failure not attributable to the client.
    #[error("internal: {0}")]
    Internal(String),

    /// The targeted resource has expired or been consumed (e.g. a gate whose
    /// normalizer already timed out).
    #[error("gone: {0}")]
    Gone(String),
}

impl IntoResponse for ServerError {
    fn into_response(self) -> Response {
        let (status, client_message) = match &self {
            Self::Store(_) | Self::Internal(_) => {
                (StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
            }
            Self::BadRequest(_) => (StatusCode::BAD_REQUEST, "bad request"),
            Self::Unauthorized => (StatusCode::UNAUTHORIZED, "unauthorized"),
            Self::NotFound(_) => (StatusCode::NOT_FOUND, "not found"),
            Self::Gone(_) => (StatusCode::GONE, "gone"),
        };

        error!(error = %self, "request failed");

        (status, client_message).into_response()
    }
}

impl From<CoreError> for ServerError {
    fn from(error: CoreError) -> Self {
        match error {
            CoreError::Store(msg) => Self::Store(msg),
            CoreError::NotFound(msg) => Self::NotFound(msg),
            CoreError::InvalidInput(msg) | CoreError::Workflow(msg) => Self::BadRequest(msg),
            CoreError::Cancelled => Self::Internal("cancelled".to_owned()),
            CoreError::Transport(msg) | CoreError::RoleRun(msg) | CoreError::Serialization(msg) => {
                Self::Internal(msg)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ServerError;
    use agentspaces_core::CoreError;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;

    #[test]
    fn store_error_maps_to_500() {
        let error = ServerError::Store("db down".to_owned());

        let response = error.into_response();

        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[test]
    fn bad_request_maps_to_400() {
        let error = ServerError::BadRequest("invalid slug".to_owned());

        let response = error.into_response();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn unauthorized_maps_to_401() {
        let error = ServerError::Unauthorized;

        let response = error.into_response();

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[test]
    fn not_found_maps_to_404() {
        let error = ServerError::NotFound("task 7".to_owned());

        let response = error.into_response();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[test]
    fn gone_maps_to_410() {
        let error = ServerError::Gone("gate expired".to_owned());

        let response = error.into_response();

        assert_eq!(response.status(), StatusCode::GONE);
    }

    #[test]
    fn internal_maps_to_500() {
        let error = ServerError::Internal("something broke".to_owned());

        let response = error.into_response();

        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[test]
    fn core_error_maps_through_from() {
        let cases = [
            (
                CoreError::Store("x".to_owned()),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (CoreError::NotFound("y".to_owned()), StatusCode::NOT_FOUND),
            (
                CoreError::InvalidInput("z".to_owned()),
                StatusCode::BAD_REQUEST,
            ),
            (
                CoreError::Workflow("cycle".to_owned()),
                StatusCode::BAD_REQUEST,
            ),
            (CoreError::Cancelled, StatusCode::INTERNAL_SERVER_ERROR),
            (
                CoreError::Transport("tcp broken".to_owned()),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                CoreError::RoleRun("normalizer panic".to_owned()),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                CoreError::Serialization("bad json".to_owned()),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
        ];

        for (core, expected_status) in cases {
            let server: ServerError = core.into();
            let response = server.into_response();
            assert_eq!(response.status(), expected_status);
        }
    }
}
