//! What the backups are doing, for the settings page and
//! `cairn storage backup status`.

use cairn_db::storage::backups::{self as records, BackupOutcome, BackupRun};
use serde::Serialize;

use super::scheduler::{next_due_ms, schedule_state};
use super::{jobs, kill_switch_refusal, RestoreStatus, KILL_SWITCH_ENV};
use crate::orchestrator::Orchestrator;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunSummary {
    pub id: i64,
    pub stream: &'static str,
    pub subject: String,
    pub trigger: String,
    pub outcome: &'static str,
    pub started_at: i64,
    pub finished_at: Option<i64>,
    pub duration_ms: Option<i64>,
    pub detail: Option<String>,
    pub snapshot_id: Option<String>,
    pub compressed_bytes: Option<i64>,
    pub uploaded_bytes: Option<i64>,
    pub lock_held_ms: Option<i64>,
    pub pruned: Option<i64>,
}

impl From<&BackupRun> for RunSummary {
    fn from(run: &BackupRun) -> Self {
        Self {
            id: run.id,
            stream: run.stream.as_str(),
            subject: run.subject.clone(),
            trigger: run.trigger.clone(),
            outcome: run.outcome.as_str(),
            started_at: run.started_at,
            finished_at: run.finished_at,
            duration_ms: run.finished_at.map(|end| end - run.started_at),
            detail: run.detail.clone(),
            snapshot_id: run.snapshot_id.clone(),
            compressed_bytes: run.compressed_bytes,
            uploaded_bytes: run.uploaded_bytes,
            lock_held_ms: run.lock_held_ms,
            pruned: run.pruned,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SubjectSummary {
    pub stream: &'static str,
    pub subject: String,
    pub last_ok: Option<RunSummary>,
    pub last: Option<RunSummary>,
    /// When the scheduler next runs it; `None` is the next tick.
    pub next_due_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackupSummary {
    /// The kill switch allows passes.
    pub allowed: bool,
    /// Settings make backups run: an S3 backend and `storage.backup.enabled`.
    pub active: bool,
    /// Why nothing runs, when nothing does.
    pub reason: Option<String>,
    pub instance_id: Option<String>,
    pub subjects: Vec<SubjectSummary>,
    pub recent: Vec<RunSummary>,
    pub restores: Vec<RestoreStatus>,
}

/// The summary, from the pass records and the settings alone: no request
/// goes to the backend.
pub async fn summary(orch: &Orchestrator) -> Result<BackupSummary, String> {
    let db = orch.db.local.clone();
    let allowed = orch.backups.allowed();
    let settings = cairn_config::storage::load_storage_settings(&orch.config_dir);
    let active = settings
        .as_ref()
        .is_ok_and(|settings| settings.backup_active());
    let reason = if !allowed {
        Some(kill_switch_refusal())
    } else {
        match &settings {
            Err(error) => Some(format!("storage settings are invalid: {error}")),
            Ok(_) if !active => Some(
                "Backups run only with storage.backend.kind s3 and storage.backup.enabled.".into(),
            ),
            Ok(_) => None,
        }
    };
    let backup = settings
        .map(|settings| settings.backup())
        .unwrap_or_default();
    let instance_id = db
        .query_opt(
            "SELECT instance_id FROM backup_instance WHERE singleton = 1",
            (),
            |row| crate::storage::RowExt::text(row, 0),
        )
        .await
        .map_err(|error| error.to_string())?;
    let mut subjects = Vec::new();
    for (stream, subject) in records::subjects(&db)
        .await
        .map_err(|error| error.to_string())?
    {
        let Some(job) = jobs().into_iter().find(|job| job.stream() == stream) else {
            continue;
        };
        let (settled, failures, last_failure) = schedule_state(&db, stream, &subject).await?;
        let last_ok = records::latest_run(&db, stream, &subject, &[BackupOutcome::Ok])
            .await
            .map_err(|error| error.to_string())?;
        let last = records::latest_run(
            &db,
            stream,
            &subject,
            &[
                BackupOutcome::Running,
                BackupOutcome::Ok,
                BackupOutcome::Skipped,
                BackupOutcome::Failed,
                BackupOutcome::Interrupted,
            ],
        )
        .await
        .map_err(|error| error.to_string())?;
        subjects.push(SubjectSummary {
            stream: stream.as_str(),
            subject,
            last_ok: last_ok.as_ref().map(RunSummary::from),
            last: last.as_ref().map(RunSummary::from),
            next_due_at: next_due_ms(
                job.interval(&backup),
                settled.as_ref(),
                failures,
                last_failure.as_ref(),
            ),
        });
    }
    let recent = records::recent_runs(&db, 20)
        .await
        .map_err(|error| error.to_string())?
        .iter()
        .map(RunSummary::from)
        .collect();
    Ok(BackupSummary {
        allowed,
        active,
        reason,
        instance_id,
        subjects,
        recent,
        restores: orch.backup_restores(),
    })
}

fn bytes(count: Option<i64>) -> String {
    match count {
        None => "-".into(),
        Some(count) if count >= 1 << 30 => format!("{:.1} GiB", count as f64 / (1u64 << 30) as f64),
        Some(count) if count >= 1 << 20 => format!("{:.1} MiB", count as f64 / (1u64 << 20) as f64),
        Some(count) => format!("{count} B"),
    }
}

fn when(ms: Option<i64>) -> String {
    ms.and_then(chrono::DateTime::from_timestamp_millis)
        .map(|at| at.format("%Y-%m-%d %H:%M UTC").to_string())
        .unwrap_or_else(|| "-".into())
}

impl BackupSummary {
    /// The summary as markdown: the settings page section and the CLI's
    /// status output.
    pub fn render(&self) -> String {
        let mut out = String::new();
        if let Some(reason) = &self.reason {
            out.push_str(&format!("Backups are not running. {reason}\n"));
        } else {
            out.push_str("Backups are running.\n");
        }
        if let Some(instance) = &self.instance_id {
            out.push_str(&format!("Instance: `{instance}`\n"));
        }
        if self.subjects.is_empty() {
            out.push_str("\nNo backup pass has run yet.\n");
        } else {
            out.push_str(
                "\n| Stream | Subject | Last good | Last outcome | Size | Lock held | Next due |\n\
                 |---|---|---|---|---|---|---|\n",
            );
            for subject in &self.subjects {
                let last = subject.last.as_ref();
                let outcome = last
                    .map(|run| match &run.detail {
                        Some(detail) => format!("{} ({detail})", run.outcome),
                        None => run.outcome.to_string(),
                    })
                    .unwrap_or_else(|| "-".into());
                let ok = subject.last_ok.as_ref();
                out.push_str(&format!(
                    "| {} | {} | {} | {} | {} | {} | {} |\n",
                    subject.stream,
                    subject.subject,
                    when(ok.and_then(|run| run.finished_at)),
                    outcome.replace('|', "/"),
                    bytes(ok.and_then(|run| run.compressed_bytes)),
                    ok.and_then(|run| run.lock_held_ms)
                        .map(|ms| format!("{ms} ms"))
                        .unwrap_or_else(|| "-".into()),
                    subject
                        .next_due_at
                        .map(|at| when(Some(at)))
                        .unwrap_or_else(|| "next tick".into()),
                ));
            }
        }
        for restore in &self.restores {
            out.push_str(&format!(
                "\n{:?} `{}` of {} {} {}: {:?}\n",
                restore.kind,
                restore.id,
                restore.stream,
                restore.subject,
                restore.snapshot_id,
                restore.state
            ));
        }
        out.push_str(&format!(
            "\nSet {KILL_SWITCH_ENV}=off in the runner's environment to stop every pass.\n"
        ));
        out
    }
}
