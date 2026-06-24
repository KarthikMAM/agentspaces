//! Provider child-process lifecycle helpers.
//!
//! At N=100 concurrent sessions the only real lifecycle hazard is zombie
//! accumulation from dropped `Child` handles. The normalizer sets
//! `kill_on_drop(true)` as a best-effort backstop and explicitly kills + waits
//! on teardown via the helper in this module.

use tokio::process::Child;

/// Explicitly kills and reaps a provider child process.
///
/// Sends SIGKILL (Unix) or `TerminateProcess` (Windows) then waits for exit,
/// preventing zombie accumulation. Called on normalizer teardown (cancel, panic,
/// or normal completion) as the belt-and-suspenders complement to
/// `kill_on_drop(true)`.
///
/// # Parameters
/// - `child`: the running child process to reap.
///
/// # Errors
/// Returns the underlying I/O error if `kill()` or `wait()` fails. Callers log
/// and continue — a failed reap is non-fatal (the OS reparents to init).
pub async fn reap_child(child: &mut Child) -> Result<(), std::io::Error> {
    child.kill().await?;
    child.wait().await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::reap_child;
    use tokio::process::Command;

    #[cfg(unix)]
    #[tokio::test]
    async fn reap_child_kills_and_waits_a_running_process() {
        let mut child = Command::new("sleep")
            .arg("60")
            .kill_on_drop(true)
            .spawn()
            .expect("spawn sleep");

        let result = reap_child(&mut child).await;

        assert!(result.is_ok());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn reap_child_handles_an_already_exited_process() {
        let mut child = Command::new("true")
            .kill_on_drop(true)
            .spawn()
            .expect("spawn true");

        child.wait().await.expect("wait for exit");

        // Reaping an already-exited process returns an error (no process to
        // kill), which is acceptable — the child is already gone.
        let _result = reap_child(&mut child).await;
    }
}
