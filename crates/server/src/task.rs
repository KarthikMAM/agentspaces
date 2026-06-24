//! Task creation: slug validation, git worktree provisioning, and store insert.
//!
//! Implements task-as-branch creation with argv-vector git invocations,
//! slug validation against `[a-z0-9-]`, and timeout-bounded subprocesses.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::State;
use serde::{Deserialize, Serialize};
use tokio::process::Command;
use tracing::{info, warn};

use crate::AppState;
use crate::error::ServerError;

/// Timeout for git subprocess operations.
const GIT_TIMEOUT: Duration = Duration::from_secs(30);

/// Request payload for task creation.
#[derive(Deserialize)]
pub struct CreateTaskRequest {
    /// The task slug used for branch naming. Must match `[a-z0-9][a-z0-9-]*`.
    pub slug: String,
    /// The working directory root where the worktree is created.
    pub workspace_root: PathBuf,
}

/// Response payload after task creation.
#[derive(Serialize)]
pub struct CreateTaskResponse {
    /// The created task's identifier.
    pub task_id: i64,
    /// The branch name created for this task.
    pub branch: String,
    /// The worktree path on disk.
    pub worktree_path: PathBuf,
}

/// POST `/tasks` — creates a task with a git worktree.
///
/// Validates the slug, creates a branch `thread/<slug>-<short_id>` and a git
/// worktree under the workspace root, then persists the task in the store.
///
/// # Errors
///
/// Returns 400 on invalid slug or git ref-format rejection, 500 on git
/// subprocess failure or store error.
pub async fn create_task_handler(
    State(state): State<Arc<AppState>>,
    Json(body): Json<CreateTaskRequest>,
) -> Result<Json<CreateTaskResponse>, ServerError> {
    validate_slug(&body.slug)?;

    let now_micros = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| (d.as_micros() & 0x7FFF_FFFF_FFFF_FFFF) as i64);

    let spec = store::NewTask {
        title: body.slug.clone(),
        tags: Vec::new(),
        autopilot: true,
        workflow: "dev".to_owned(),
        state: "intake".to_owned(),
        updated_micros: now_micros,
    };

    let task_id = state.store.create_task(spec).await?;
    let short_id = format!("{:04x}", task_id.0.unsigned_abs() & 0xFFFF);
    let branch = format!("thread/{}-{short_id}", body.slug);

    verify_ref_format(&branch).await?;

    let worktree_path = body.workspace_root.join(&branch);

    create_worktree(&body.workspace_root, &worktree_path, &branch).await?;

    info!(task_id = task_id.0, %branch, "task created with worktree");

    Ok(Json(CreateTaskResponse {
        task_id: task_id.0,
        branch,
        worktree_path,
    }))
}

/// Validates a task slug against `[a-z0-9][a-z0-9-]*[a-z0-9]` (or single char).
///
/// Rejects slugs starting with `-`, containing `..`, or with characters outside
/// the allowed set.
///
/// # Errors
///
/// Returns [`ServerError::BadRequest`] on invalid slugs.
fn validate_slug(slug: &str) -> Result<(), ServerError> {
    if slug.is_empty() || slug.len() > 64 {
        return Err(ServerError::BadRequest(
            "slug must be 1-64 characters".into(),
        ));
    }

    if slug.starts_with('-') || slug.ends_with('-') {
        return Err(ServerError::BadRequest(
            "slug must not start or end with '-'".into(),
        ));
    }

    if slug.contains("..") {
        return Err(ServerError::BadRequest("slug must not contain '..'".into()));
    }

    let valid = slug
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');

    if !valid {
        return Err(ServerError::BadRequest(
            "slug must contain only [a-z0-9-]".into(),
        ));
    }

    Ok(())
}

/// Verifies a branch name via `git check-ref-format --branch`.
///
/// The `--branch` flag accepts the next positional argument as the branch
/// name to validate. No `--` separator is used because `--branch` is a mode
/// selector (not a filter flag), and the branch value is pre-validated to
/// `[a-z0-9-/]` by the slug check above.
///
/// # Errors
///
/// Returns [`ServerError::BadRequest`] when git rejects the ref.
async fn verify_ref_format(branch: &str) -> Result<(), ServerError> {
    let output = tokio::time::timeout(GIT_TIMEOUT, {
        Command::new("git")
            .args(["check-ref-format", "--branch"])
            .arg(branch)
            .output()
    })
    .await
    .map_err(|_| ServerError::Internal("git check-ref-format timed out".into()))?
    .map_err(|e| ServerError::Internal(format!("git check-ref-format failed: {e}")))?;

    if !output.status.success() {
        return Err(ServerError::BadRequest(format!(
            "invalid branch name: '{branch}'",
        )));
    }

    Ok(())
}

/// Creates a git worktree at `path` on `branch` from `repo_root`.
///
/// Uses argv-vector construction with `--` before user-derived paths.
///
/// # Errors
///
/// Returns [`ServerError::Internal`] on timeout or subprocess failure.
async fn create_worktree(
    repo_root: &PathBuf,
    path: &PathBuf,
    branch: &str,
) -> Result<(), ServerError> {
    let output = tokio::time::timeout(GIT_TIMEOUT, {
        Command::new("git")
            .current_dir(repo_root)
            .args(["worktree", "add", "-b"])
            .arg(branch)
            .arg("--")
            .arg(path)
            .output()
    })
    .await
    .map_err(|_| {
        warn!("git worktree add timed out");
        ServerError::Internal("git worktree add timed out".into())
    })?
    .map_err(|e| ServerError::Internal(format!("git worktree add failed: {e}")))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        warn!(%stderr, "git worktree add failed");
        return Err(ServerError::Internal("git worktree creation failed".into()));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::validate_slug;

    #[test]
    fn valid_slug_accepted() {
        assert!(validate_slug("add-oauth").is_ok());
        assert!(validate_slug("fix-123").is_ok());
        assert!(validate_slug("a").is_ok());
    }

    #[test]
    fn empty_slug_rejected() {
        assert!(validate_slug("").is_err());
    }

    #[test]
    fn slug_starting_with_dash_rejected() {
        assert!(validate_slug("-bad").is_err());
    }

    #[test]
    fn slug_ending_with_dash_rejected() {
        assert!(validate_slug("bad-").is_err());
    }

    #[test]
    fn slug_with_dot_dot_rejected() {
        assert!(validate_slug("bad..slug").is_err());
    }

    #[test]
    fn slug_with_uppercase_rejected() {
        assert!(validate_slug("BadSlug").is_err());
    }

    #[test]
    fn slug_with_special_chars_rejected() {
        assert!(validate_slug("bad/slug").is_err());
        assert!(validate_slug("bad slug").is_err());
    }

    #[test]
    fn slug_exceeding_max_length_rejected() {
        let long = "a".repeat(65);
        assert!(validate_slug(&long).is_err());
    }

    #[test]
    fn slug_at_max_length_accepted() {
        let max = "a".repeat(64);
        assert!(validate_slug(&max).is_ok());
    }
}
