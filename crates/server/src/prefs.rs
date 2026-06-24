//! UI preferences handlers: GET/PUT for cross-device theme/density/view sync.

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use serde::{Deserialize, Serialize};

use agentspaces_core::PrefStore;

use crate::AppState;
use crate::error::ServerError;

/// Response payload for a preference read.
#[derive(Serialize)]
pub struct PrefResponse {
    /// The preference key.
    pub key: String,
    /// The stored value, or `None` when absent.
    pub value: Option<String>,
}

/// Request payload for a preference write.
#[derive(Deserialize)]
pub struct PrefRequest {
    /// The value to store.
    pub value: String,
}

/// GET `/prefs/{key}` — reads a stored UI preference.
///
/// Fetches the value associated with `key` from the preference store for
/// cross-device configuration sync.
///
/// # Errors
///
/// Returns [`ServerError`] when the store read fails.
pub async fn get_pref(
    State(state): State<Arc<AppState>>,
    Path(key): Path<String>,
) -> Result<Json<PrefResponse>, ServerError> {
    let value = state.store.get_pref(&key).await?;

    Ok(Json(PrefResponse { key, value }))
}

/// PUT `/prefs/{key}` — writes a UI preference for cross-device sync.
///
/// Stores `body.value` under `key` in the preference store, echoing the
/// written value in the response.
///
/// # Errors
///
/// Returns [`ServerError`] when the store write fails.
pub async fn put_pref(
    State(state): State<Arc<AppState>>,
    Path(key): Path<String>,
    Json(body): Json<PrefRequest>,
) -> Result<Json<PrefResponse>, ServerError> {
    state.store.put_pref(&key, &body.value).await?;

    Ok(Json(PrefResponse {
        key,
        value: Some(body.value),
    }))
}

#[cfg(test)]
mod tests {
    use super::{PrefRequest, PrefResponse};

    #[test]
    fn pref_response_serializes() {
        let response = PrefResponse {
            key: "theme".to_owned(),
            value: Some("dark".to_owned()),
        };

        let json = serde_json::to_string(&response).unwrap();

        assert!(json.contains("dark"));
    }

    #[test]
    fn pref_request_deserializes() {
        let json = r#"{"value": "light"}"#;

        let request: PrefRequest = serde_json::from_str(json).unwrap();

        assert_eq!(request.value, "light");
    }
}
