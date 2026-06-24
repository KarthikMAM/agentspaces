//! The axum gateway: route wiring with auth middleware and brace-param syntax.
//!
//! Assembles the [`Router`] with SSE, search, prefs, gate, task, and static-asset
//! routes. Auth middleware enforces the loopback token on all protected routes;
//! `/health` and the static fallback are intentionally unauthenticated.

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::IntoResponse;
use axum::routing::{get, post, put};
use axum::{Json, Router};
use normalizer::GateDecision;
use serde::Deserialize;

use crate::AppState;
use crate::auth::AuthToken;
use crate::error::ServerError;
use crate::prefs;
use crate::search;
use crate::sse;
use crate::task;

/// Builds the axum router with auth-protected and public routes.
///
/// Protected routes require a valid `Authorization: Bearer <token>` header.
/// The `/health` endpoint and static fallback are intentionally public.
pub fn build_router(state: Arc<AppState>) -> Router {
    let protected = Router::new()
        .route("/events", get(sse::sse_handler))
        .route("/search", get(search::search_handler))
        .route("/prefs/{key}", get(prefs::get_pref))
        .route("/prefs/{key}", put(prefs::put_pref))
        .route("/gate/{id}", post(gate_handler))
        .route("/tasks", post(task::create_task_handler))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            auth_middleware,
        ));

    Router::new()
        .merge(protected)
        .route("/health", get(health))
        .fallback(crate::static_assets::static_handler)
        .with_state(state)
}

/// Auth middleware: rejects requests without a valid loopback token.
///
/// Extracts the `Authorization: Bearer <hex>` header and verifies the token in
/// constant time. Returns 401 on missing, malformed, or invalid tokens.
async fn auth_middleware(
    State(state): State<Arc<AppState>>,
    request: Request,
    next: Next,
) -> Result<impl IntoResponse, ServerError> {
    validate_auth(request.headers(), &state.token)?;

    Ok(next.run(request).await)
}

/// POST `/gate/{id}` — resolves an operator gate decision.
///
/// Looks up the pending gate by id and delivers the operator's allow/cancel
/// choice to the waiting normalizer.
///
/// # Errors
///
/// Returns 404 if the gate id is not pending, 400 if the decision is invalid.
async fn gate_handler(
    State(state): State<Arc<AppState>>,
    axum::extract::Path(id): axum::extract::Path<u64>,
    Json(body): Json<GateRequest>,
) -> Result<impl IntoResponse, ServerError> {
    let decision = parse_decision(&body.decision)?;

    state.gate.resolve(id, decision).await?;

    Ok(StatusCode::OK)
}

/// Request payload for the gate resolution endpoint.
#[derive(Deserialize)]
struct GateRequest {
    /// The operator's decision: `"allow"` or `"cancel"`.
    decision: String,
}

/// Parses the decision string into a [`GateDecision`].
fn parse_decision(raw: &str) -> Result<GateDecision, ServerError> {
    match raw {
        "allow" => Ok(GateDecision::Allow),
        "cancel" => Ok(GateDecision::Cancelled),
        _ => Err(ServerError::BadRequest(format!(
            "invalid decision: '{raw}'; expected 'allow' or 'cancel'",
        ))),
    }
}

/// GET `/health` — liveness probe. Unauthenticated by design.
async fn health() -> &'static str {
    "ok"
}

/// Extracts and validates the auth token from request headers.
///
/// Expects the header `Authorization: Bearer <64-char hex>` and compares in
/// constant time via `subtle::ConstantTimeEq`.
///
/// # Errors
///
/// Returns [`ServerError::Unauthorized`] when the token is missing, malformed,
/// wrong length, or does not match.
pub fn validate_auth(headers: &HeaderMap, token: &AuthToken) -> Result<(), ServerError> {
    let header_value = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or(ServerError::Unauthorized)?;

    token.verify(header_value)
}

#[cfg(test)]
mod tests {
    use super::parse_decision;
    use normalizer::GateDecision;

    #[test]
    fn parse_decision_accepts_allow() {
        assert_eq!(parse_decision("allow").unwrap(), GateDecision::Allow);
    }

    #[test]
    fn parse_decision_accepts_cancel() {
        assert_eq!(parse_decision("cancel").unwrap(), GateDecision::Cancelled);
    }

    #[test]
    fn parse_decision_rejects_unknown() {
        assert!(parse_decision("maybe").is_err());
    }
}
