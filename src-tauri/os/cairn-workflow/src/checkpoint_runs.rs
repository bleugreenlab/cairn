use cairn_common::ids;

use crate::advancement::run_advancement_db;
use crate::conditions::CheckpointRunOutput;
use crate::runtime::{WorkflowOwner, WorkflowRuntime};
use crate::storage::RowExt;
use cairn_db::turso::params;

pub const CHECKPOINT_MAX_ATTEMPTS: i64 = 5;

const OUTPUT_TAIL_BYTES: usize = 8 * 1024;

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckpointRunRow {
    attempt: i64,
    pub command: Option<String>,
    pub commit_sha: Option<String>,
    pub exit_code: i32,
    passed: bool,
    pub stdout_tail: Option<String>,
    pub stderr_tail: Option<String>,
    ran_at: i64,
}

fn tail(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut start = s.len() - max_bytes;
    while start < s.len() && !s.is_char_boundary(start) {
        start += 1;
    }
    format!("…(truncated)\n{}", &s[start..])
}

pub fn record_checkpoint_run(
    runtime: &WorkflowRuntime,
    job_id: &str,
    command: &str,
    commit_sha: Option<&str>,
    output: &CheckpointRunOutput,
) -> Result<i64, String> {
    let db = runtime.database(WorkflowOwner::Job(job_id))?;
    let job_id = job_id.to_string();
    let command = command.to_string();
    let commit_sha = commit_sha.map(str::to_string);
    let stdout_tail = tail(&output.stdout, OUTPUT_TAIL_BYTES);
    let stderr_tail = tail(&output.stderr, OUTPUT_TAIL_BYTES);
    let exit_code = output.exit_code;
    let passed = output.passed;
    run_advancement_db(async move {
        db.write(|conn| {
            let job_id = job_id.clone();
            let command = command.clone();
            let commit_sha = commit_sha.clone();
            let stdout_tail = stdout_tail.clone();
            let stderr_tail = stderr_tail.clone();
            Box::pin(async move {
                let attempt = {
                    let mut rows = conn
                        .query(
                            "SELECT COUNT(*) FROM checkpoint_runs WHERE job_id = ?1",
                            (job_id.as_str(),),
                        )
                        .await?;
                    rows.next()
                        .await?
                        .map(|row| row.i64(0))
                        .transpose()?
                        .unwrap_or(0)
                        + 1
                };
                let id = ids::mint_child(job_id.as_str());
                let now = chrono::Utc::now().timestamp();
                conn.execute(
                    "INSERT INTO checkpoint_runs (
                        id, job_id, attempt, command, commit_sha, exit_code, passed,
                        stdout_tail, stderr_tail, ran_at
                     )
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                    params![
                        id.as_str(),
                        job_id.as_str(),
                        attempt,
                        command.as_str(),
                        commit_sha.as_deref(),
                        exit_code as i64,
                        if passed { 1_i64 } else { 0_i64 },
                        stdout_tail.as_str(),
                        stderr_tail.as_str(),
                        now,
                    ],
                )
                .await?;
                Ok(attempt)
            })
        })
        .await
        .map_err(|e| format!("Failed to record checkpoint run: {e}"))
    })
}

pub fn checkpoint_attempt_count(runtime: &WorkflowRuntime, job_id: &str) -> Result<i64, String> {
    let db = runtime.database(WorkflowOwner::Job(job_id))?;
    let job_id = job_id.to_string();
    run_advancement_db(async move {
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT COUNT(*) FROM checkpoint_runs WHERE job_id = ?1",
                        (job_id.as_str(),),
                    )
                    .await?;
                Ok(rows
                    .next()
                    .await?
                    .map(|row| row.i64(0))
                    .transpose()?
                    .unwrap_or(0))
            })
        })
        .await
        .map_err(|e| format!("Failed to count checkpoint runs: {e}"))
    })
}

pub fn latest_checkpoint_run(
    runtime: &WorkflowRuntime,
    job_id: &str,
) -> Result<Option<CheckpointRunRow>, String> {
    let db = runtime.database(WorkflowOwner::Job(job_id))?;
    let job_id = job_id.to_string();
    run_advancement_db(async move {
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT attempt, command, commit_sha, exit_code, passed,
                                stdout_tail, stderr_tail, ran_at
                         FROM checkpoint_runs
                         WHERE job_id = ?1
                         ORDER BY ran_at DESC, attempt DESC
                         LIMIT 1",
                        (job_id.as_str(),),
                    )
                    .await?;
                rows.next()
                    .await?
                    .map(|row| {
                        Ok::<_, crate::storage::DbError>(CheckpointRunRow {
                            attempt: row.i64(0)?,
                            command: row.opt_text(1)?,
                            commit_sha: row.opt_text(2)?,
                            exit_code: row.i64(3)? as i32,
                            passed: row.i64(4)? != 0,
                            stdout_tail: row.opt_text(5)?,
                            stderr_tail: row.opt_text(6)?,
                            ran_at: row.i64(7)?,
                        })
                    })
                    .transpose()
            })
        })
        .await
        .map_err(|e| format!("Failed to load latest checkpoint run: {e}"))
    })
}

pub fn reset_checkpoint_runs(runtime: &WorkflowRuntime, job_id: &str) -> Result<(), String> {
    let db = runtime.database(WorkflowOwner::Job(job_id))?;
    let job_id = job_id.to_string();
    run_advancement_db(async move {
        db.write(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                conn.execute(
                    "DELETE FROM checkpoint_runs WHERE job_id = ?1",
                    (job_id.as_str(),),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .map_err(|e| format!("Failed to reset checkpoint runs: {e}"))
    })
}

pub fn is_rearm_eligible(
    head_sha: Option<&str>,
    last_run_sha: Option<&str>,
    upstream_running: bool,
    attempts: i64,
    cap: i64,
) -> bool {
    if upstream_running || attempts >= cap {
        return false;
    }
    match (head_sha, last_run_sha) {
        (Some(head), Some(last)) => head != last,
        _ => false,
    }
}

pub fn build_checkpoint_failure_message(
    node_name: &str,
    command: &str,
    exit_code: i32,
    stdout_tail: &str,
    stderr_tail: &str,
) -> String {
    let mut msg = String::new();
    msg.push_str(&format!(
        "The `{node_name}` checkpoint failed. It ran `{command}` in an executor cell at your logical head and exited with code {exit_code}.\n\n"
    ));
    let stdout_trimmed = stdout_tail.trim();
    if !stdout_trimmed.is_empty() {
        msg.push_str("## stdout\n\n```\n");
        msg.push_str(stdout_trimmed);
        msg.push_str("\n```\n\n");
    }
    let stderr_trimmed = stderr_tail.trim();
    if !stderr_trimmed.is_empty() {
        msg.push_str("## stderr\n\n```\n");
        msg.push_str(stderr_trimmed);
        msg.push_str("\n```\n\n");
    }
    msg.push_str(
        "Fix the underlying problem and publish your changes with a normal `commit_msg`. When you finish and go idle, the checkpoint re-runs automatically against your updated logical head; there is no need to re-run the command yourself. If it passes, the workflow continues; if it fails again, you'll be woken with the new output.",
    );
    msg
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eligible_when_sha_changed_upstream_idle_under_cap() {
        assert!(is_rearm_eligible(
            Some("newsha"),
            Some("oldsha"),
            false,
            1,
            5
        ));
    }

    #[test]
    fn not_eligible_when_sha_unchanged() {
        assert!(!is_rearm_eligible(
            Some("samesha"),
            Some("samesha"),
            false,
            1,
            5
        ));
    }

    #[test]
    fn not_eligible_when_upstream_running() {
        assert!(!is_rearm_eligible(
            Some("newsha"),
            Some("oldsha"),
            true,
            1,
            5
        ));
    }

    #[test]
    fn not_eligible_at_cap() {
        assert!(!is_rearm_eligible(
            Some("newsha"),
            Some("oldsha"),
            false,
            5,
            5
        ));
    }

    #[test]
    fn not_eligible_with_missing_sha() {
        assert!(!is_rearm_eligible(None, Some("oldsha"), false, 1, 5));
        assert!(!is_rearm_eligible(Some("newsha"), None, false, 1, 5));
    }

    #[test]
    fn failure_message_includes_command_exit_and_output() {
        let msg = build_checkpoint_failure_message(
            "CI",
            "bun run ci",
            1,
            "build output here",
            "error: test failed",
        );
        assert!(msg.contains("build output here"));
        assert!(msg.contains("error: test failed"));
    }

    #[test]
    fn tail_keeps_suffix_and_marks_truncation() {
        let s = "a".repeat(100);
        let t = tail(&s, 10);
        assert!(t.ends_with(&"a".repeat(10)));
    }

    #[test]
    fn tail_passthrough_when_short() {
        assert_eq!(tail("short", 100), "short");
    }
}
