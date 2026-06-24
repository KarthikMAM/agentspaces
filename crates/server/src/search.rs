//! The `/search` endpoint: FTS5 keyword + optional vector hybrid dispatch.
//!
//! Delegates to [`EventStore::search`] which implements the concurrent sub-query
//! dispatch internally on the blocking read pool. The composed latency target
//! (combined latency is the max of the legs, not their sum) is owned by the
//! store layer; this handler is a thin
//! gateway adapter that parses query parameters and forwards to the store.

use std::sync::Arc;

use axum::Json;
use axum::extract::{Query, State};

use agentspaces_core::{EventStore, SearchHits, SearchQuery};

use crate::AppState;
use crate::error::ServerError;

/// Query parameters for the search endpoint.
#[derive(serde::Deserialize)]
pub struct SearchParams {
    /// The raw query text.
    pub q: String,
    /// Comma-separated entity types to search (empty = all).
    #[serde(default)]
    pub types: String,
    /// Maximum results per kind.
    #[serde(default = "default_limit")]
    pub limit: u16,
}

/// Default search result limit per kind.
fn default_limit() -> u16 {
    20
}

/// GET `/search` — FTS5 keyword + optional vector hybrid search.
///
/// Accepts a query string, optional type filter, and result limit, then
/// delegates to the store's concurrent search implementation. Returns ranked
/// hits grouped by kind with `has_more` for fetch-N+1 pagination.
///
/// # Errors
///
/// Returns [`ServerError`] when the underlying store query fails.
pub async fn search_handler(
    State(state): State<Arc<AppState>>,
    Query(params): Query<SearchParams>,
) -> Result<Json<SearchHits>, ServerError> {
    let kinds = parse_kinds(&params.types);

    let query = SearchQuery {
        text: params.q,
        kinds,
        limit: params.limit,
    };

    let hits = state.store.search(&query).await?;

    Ok(Json(hits))
}

/// Parses a comma-separated types string into search kinds.
fn parse_kinds(types: &str) -> Vec<agentspaces_core::SearchKind> {
    if types.is_empty() {
        return Vec::new();
    }

    types
        .split(',')
        .filter_map(|t| match t.trim() {
            "task" => Some(agentspaces_core::SearchKind::Task),
            "event" => Some(agentspaces_core::SearchKind::Event),
            _ => None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::parse_kinds;
    use agentspaces_core::SearchKind;

    #[test]
    fn parse_kinds_returns_empty_for_empty_string() {
        assert!(parse_kinds("").is_empty());
    }

    #[test]
    fn parse_kinds_parses_known_types() {
        let kinds = parse_kinds("task,event");

        assert_eq!(kinds, vec![SearchKind::Task, SearchKind::Event]);
    }

    #[test]
    fn parse_kinds_ignores_unknown_types() {
        let kinds = parse_kinds("task,unknown,event");

        assert_eq!(kinds, vec![SearchKind::Task, SearchKind::Event]);
    }

    #[test]
    fn parse_kinds_trims_whitespace() {
        let kinds = parse_kinds(" task , event ");

        assert_eq!(kinds, vec![SearchKind::Task, SearchKind::Event]);
    }
}
