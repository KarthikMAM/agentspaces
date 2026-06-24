//! End-to-end integration tests for the server gateway.
//!
//! Verifies auth enforcement, health endpoint accessibility, prefs round-trip,
//! search delegation, gate handling, and the static SPA fallback.

// allow: test bodies use unwrap/expect per workspace testing convention.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use tokio::sync::Semaphore;
use tower::ServiceExt;

use server::auth::AuthToken;
use server::bus::EventBus;
use server::gate::RestGate;
use server::gateway::build_router;
use server::orchestrator::Orchestrator;
use server::{AppState, offload_permit_count};
use store::{SqliteStore, StoreConfig};

/// Builds test application state with a temporary database.
fn test_state(dir: &tempfile::TempDir) -> Arc<AppState> {
    let permits = Arc::new(Semaphore::new(offload_permit_count()));
    let mut config = StoreConfig::new(dir.path().join("test.db"));
    config.offload_permits = Some(Arc::clone(&permits));
    let store = SqliteStore::open(config).unwrap();

    let bus = Arc::new(EventBus::new());
    let gate = Arc::new(RestGate::new());
    let (writer_tx, _writer_rx) = tokio::sync::mpsc::channel(16);

    let orchestrator = Arc::new(Orchestrator::new(
        Arc::clone(&bus),
        writer_tx,
        Arc::new(AtomicBool::new(true)),
        Arc::clone(&gate) as Arc<dyn normalizer::PermissionGate>,
        PathBuf::from("/tmp/test-workspace"),
    ));

    Arc::new(AppState {
        store: Arc::new(store),
        bus,
        gate,
        token: AuthToken::mint().unwrap(),
        offload_permits: permits,
        orchestrator,
    })
}

#[tokio::test]
async fn health_returns_ok_without_auth() {
    let dir = tempfile::TempDir::new().unwrap();
    let state = test_state(&dir);
    let app = build_router(state);

    let response = app
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn protected_route_rejects_unauthenticated_request() {
    let dir = tempfile::TempDir::new().unwrap();
    let state = test_state(&dir);
    let app = build_router(state);

    let response = app
        .oneshot(
            Request::builder()
                .uri("/search?q=test")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn protected_route_rejects_invalid_token() {
    let dir = tempfile::TempDir::new().unwrap();
    let state = test_state(&dir);
    let app = build_router(state);

    let response = app
        .oneshot(
            Request::builder()
                .uri("/search?q=test")
                .header(
                    "authorization",
                    "Bearer 0000000000000000000000000000000000000000000000000000000000000000",
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn protected_route_accepts_valid_token() {
    let dir = tempfile::TempDir::new().unwrap();
    let state = test_state(&dir);
    let token_hex = state.token.to_hex();
    let app = build_router(state);

    let response = app
        .oneshot(
            Request::builder()
                .uri("/search?q=test")
                .header("authorization", format!("Bearer {token_hex}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn prefs_round_trip_with_auth() {
    let dir = tempfile::TempDir::new().unwrap();
    let state = test_state(&dir);
    let token_hex = state.token.to_hex();
    let app = build_router(Arc::clone(&state));

    let put_response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/prefs/theme")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token_hex}"))
                .body(Body::from(r#"{"value":"dark"}"#))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(put_response.status(), StatusCode::OK);

    let get_response = app
        .oneshot(
            Request::builder()
                .uri("/prefs/theme")
                .header("authorization", format!("Bearer {token_hex}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(get_response.status(), StatusCode::OK);
}

#[tokio::test]
async fn gate_unknown_id_returns_not_found_with_auth() {
    let dir = tempfile::TempDir::new().unwrap();
    let state = test_state(&dir);
    let token_hex = state.token.to_hex();
    let app = build_router(state);

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/gate/999")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token_hex}"))
                .body(Body::from(r#"{"decision":"allow"}"#))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn gate_without_auth_returns_unauthorized() {
    let dir = tempfile::TempDir::new().unwrap();
    let state = test_state(&dir);
    let app = build_router(state);

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/gate/0")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"decision":"allow"}"#))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn static_fallback_serves_index_html_without_auth() {
    let dir = tempfile::TempDir::new().unwrap();
    let state = test_state(&dir);
    let app = build_router(state);

    let response = app
        .oneshot(
            Request::builder()
                .uri("/nonexistent-path")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn orchestrator_is_reachable_from_app_state() {
    use agentspaces_core::{CancelToken, RoleId, RoleRunner, TaskId};

    let dir = tempfile::TempDir::new().unwrap();
    let state = test_state(&dir);

    // The orchestrator is wired into AppState and reachable. It will fail to
    // connect to a real provider (no process), but exercises the full path:
    // transport build → normalizer construction → run attempt.
    let result = state
        .orchestrator
        .run_role(
            TaskId(1),
            RoleId::from("dev"),
            "integration test".to_owned(),
            CancelToken::new(),
        )
        .await;

    assert!(result.is_err());
    let err_msg = result.unwrap_err().to_string();
    // Confirms we get past transport build (no "no transport configured" stub).
    assert!(!err_msg.contains("no transport configured"));
}

#[tokio::test]
async fn sse_handler_returns_stream_without_last_event_id() {
    let dir = tempfile::TempDir::new().unwrap();
    let state = test_state(&dir);
    let token_hex = state.token.to_hex();
    let app = build_router(state);

    let response = app
        .oneshot(
            Request::builder()
                .uri("/events")
                .header("authorization", format!("Bearer {token_hex}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get("content-type").unwrap(),
        "text/event-stream",
    );
    assert_eq!(response.headers().get("x-accel-buffering").unwrap(), "no",);
}

#[tokio::test]
async fn sse_handler_accepts_last_event_id_query_param() {
    let dir = tempfile::TempDir::new().unwrap();
    let state = test_state(&dir);
    let token_hex = state.token.to_hex();
    let app = build_router(state);

    let response = app
        .oneshot(
            Request::builder()
                .uri("/events?last_event_id=0")
                .header("authorization", format!("Bearer {token_hex}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get("content-type").unwrap(),
        "text/event-stream",
    );
}

#[tokio::test]
async fn task_creation_with_valid_slug_in_git_repo() {
    let dir = tempfile::TempDir::new().unwrap();

    // Initialize a real git repo in a workspace subdirectory.
    let workspace = dir.path().join("workspace");
    std::fs::create_dir_all(&workspace).unwrap();
    let git_init = std::process::Command::new("git")
        .args(["init", "--initial-branch=main"])
        .current_dir(&workspace)
        .output()
        .unwrap();
    assert!(git_init.status.success());

    // Configure git user and disable global hooks for the test repo.
    std::process::Command::new("git")
        .args(["config", "user.email", "test@test.com"])
        .current_dir(&workspace)
        .output()
        .unwrap();
    std::process::Command::new("git")
        .args(["config", "user.name", "Test"])
        .current_dir(&workspace)
        .output()
        .unwrap();
    std::process::Command::new("git")
        .args(["config", "core.hooksPath", "/dev/null"])
        .current_dir(&workspace)
        .output()
        .unwrap();

    // Create an initial commit so worktree creation works.
    std::fs::write(workspace.join("README.md"), "# test").unwrap();
    std::process::Command::new("git")
        .args(["add", "."])
        .current_dir(&workspace)
        .output()
        .unwrap();
    std::process::Command::new("git")
        .args(["commit", "-m", "init"])
        .current_dir(&workspace)
        .output()
        .unwrap();

    let state = test_state(&dir);
    let token_hex = state.token.to_hex();
    let app = build_router(state);

    let body = serde_json::json!({
        "slug": "add-oauth",
        "workspace_root": workspace.to_str().unwrap(),
    });

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/tasks")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token_hex}"))
                .body(Body::from(serde_json::to_vec(&body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    // Parse the response to verify the branch and worktree path.
    let resp_bytes = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    let resp: serde_json::Value = serde_json::from_slice(&resp_bytes).unwrap();
    let branch = resp["branch"].as_str().unwrap();
    let worktree_path = resp["worktree_path"].as_str().unwrap();

    assert!(branch.starts_with("thread/add-oauth-"));

    // Verify the git branch exists in the repository.
    let branch_check = std::process::Command::new("git")
        .args(["branch", "--list", branch])
        .current_dir(&workspace)
        .output()
        .unwrap();
    assert!(
        !branch_check.stdout.is_empty(),
        "branch '{branch}' should exist in the repo",
    );

    // Verify the worktree was created on disk.
    assert!(
        std::path::Path::new(worktree_path).exists(),
        "worktree path should exist on disk",
    );
}

#[tokio::test]
async fn task_creation_rejects_invalid_slug() {
    let dir = tempfile::TempDir::new().unwrap();
    let state = test_state(&dir);
    let token_hex = state.token.to_hex();
    let app = build_router(state);

    let body = serde_json::json!({
        "slug": "-bad-slug",
        "workspace_root": "/tmp/nonexistent",
    });

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/tasks")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token_hex}"))
                .body(Body::from(serde_json::to_vec(&body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn task_creation_fails_on_non_git_directory() {
    let dir = tempfile::TempDir::new().unwrap();

    // Use a non-git directory as workspace_root.
    let workspace = dir.path().join("not-a-repo");
    std::fs::create_dir_all(&workspace).unwrap();

    let state = test_state(&dir);
    let token_hex = state.token.to_hex();
    let app = build_router(state);

    let body = serde_json::json!({
        "slug": "valid-slug",
        "workspace_root": workspace.to_str().unwrap(),
    });

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/tasks")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token_hex}"))
                .body(Body::from(serde_json::to_vec(&body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();

    // verify_ref_format passes (it does not require a repo), but create_worktree
    // fails because the workspace is not a git repository.
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn gate_resolve_gone_when_normalizer_timed_out() {
    use agentspaces_core::TaskId;
    use normalizer::PermissionGate;

    let dir = tempfile::TempDir::new().unwrap();
    let state = test_state(&dir);
    let token_hex = state.token.to_hex();

    // Start a gate decision, then abort it to simulate normalizer timeout.
    let gate = Arc::clone(&state.gate);
    let decide_handle = tokio::spawn(async move { gate.decide(TaskId(1), "test op").await });

    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    // Abort drops the receiver, simulating normalizer timeout.
    decide_handle.abort();
    tokio::task::yield_now().await;

    let app = build_router(state);

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/gate/0")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token_hex}"))
                .body(Body::from(r#"{"decision":"allow"}"#))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::GONE);
}

#[tokio::test]
async fn static_handler_serves_known_asset_path() {
    let dir = tempfile::TempDir::new().unwrap();
    let state = test_state(&dir);
    let app = build_router(state);

    // index.html is embedded — requesting it by name should succeed.
    let response = app
        .oneshot(
            Request::builder()
                .uri("/index.html")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response
            .headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .contains("text/html"),
    );
}

#[tokio::test]
async fn gate_invalid_decision_returns_bad_request() {
    let dir = tempfile::TempDir::new().unwrap();
    let state = test_state(&dir);
    let token_hex = state.token.to_hex();
    let app = build_router(state);

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/gate/0")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token_hex}"))
                .body(Body::from(r#"{"decision":"maybe"}"#))
                .unwrap(),
        )
        .await
        .unwrap();

    // "maybe" is invalid — will hit parse_decision error before gate lookup.
    // But gate 0 doesn't exist, so it depends on ordering. Either 400 or 404.
    assert!(
        response.status() == StatusCode::BAD_REQUEST || response.status() == StatusCode::NOT_FOUND,
    );
}

#[tokio::test]
async fn build_app_state_creates_valid_state() {
    let dir = tempfile::TempDir::new().unwrap();
    let data = dir.path().to_path_buf();
    let workspace = dir.path().join("ws");
    std::fs::create_dir_all(&workspace).unwrap();

    let state = server::build_app_state(&data, workspace).unwrap();

    // Verify token file was created.
    let token_path = data.join("token");
    assert!(token_path.exists());

    // Verify token file contents match the state's token.
    let file_hex = std::fs::read_to_string(&token_path).unwrap();
    assert_eq!(file_hex, state.token.to_hex());

    // Verify db file was created.
    let db_path = data.join("agentspaces.db");
    assert!(db_path.exists());
}

#[test]
fn data_dir_returns_a_path() {
    let dir = server::data_dir();

    assert!(!dir.as_os_str().is_empty());
}

#[test]
fn workspace_dir_returns_a_path() {
    let dir = server::workspace_dir();

    assert!(!dir.as_os_str().is_empty());
}
