use std::collections::HashMap;

use cairn_config::storage::{BackupSettings, DestinationTarget, DEFAULT_DESTINATION_ID};
use cairn_db::storage::backups::{self as records, BackupOutcome, BackupRun, BackupStream};
use serde::Serialize;

use super::scheduler::{next_due_ms, schedule_state};
use super::{jobs, kill_switch_refusal, KILL_SWITCH_ENV};
use cairn_core::backup_coordination::restores::RestoreStatus;
use cairn_core::internal::orchestrator::Orchestrator;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunSummary {
    pub id: i64,
    pub destination: String,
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
            destination: run.destination.clone(),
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
    pub label: Option<String>,
    pub last_ok: Option<RunSummary>,
    pub last: Option<RunSummary>,
    pub next_due_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DestinationSummary {
    pub id: String,
    pub label: String,
    pub kind: &'static str,
    pub target: String,
    pub enabled: bool,
    pub subjects: Vec<SubjectSummary>,
    pub problem: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackupSummary {
    pub allowed: bool,
    pub active: bool,
    pub reason: Option<String>,
    pub instance_id: Option<String>,
    pub subjects: Vec<SubjectSummary>,
    pub destinations: Vec<DestinationSummary>,
    pub recent: Vec<RunSummary>,
    pub restores: Vec<RestoreStatus>,
}

pub fn readable_target(target: &DestinationTarget) -> String {
    match target {
        DestinationTarget::Directory { path } => path.clone(),
        DestinationTarget::S3(location) => {
            let mut place = format!("{}/{}", location.endpoint, location.bucket);
            if let Some(prefix) = &location.prefix {
                place.push('/');
                place.push_str(prefix);
            }
            place
        }
    }
}

async fn subject_summaries(
    db: &cairn_core_base::storage::LocalDb,
    destination: &str,
    schedule: &BackupSettings,
    recorded: &[(String, BackupStream, String)],
    jj_labels: &HashMap<String, String>,
) -> Result<Vec<SubjectSummary>, String> {
    let mut subjects = Vec::new();
    for (_, stream, subject) in recorded.iter().filter(|(id, _, _)| *id == destination) {
        let label = if *stream == BackupStream::Jj {
            let Some(label) = jj_labels.get(subject) else {
                continue;
            };
            Some(label.clone())
        } else {
            None
        };
        let Some(job) = jobs().into_iter().find(|job| job.stream() == *stream) else {
            continue;
        };
        let (settled, failures, last_failure) =
            schedule_state(db, destination, *stream, subject).await?;
        let last_ok = records::latest_run(db, destination, *stream, subject, &[BackupOutcome::Ok])
            .await
            .map_err(|error| error.to_string())?;
        let last = records::latest_run(
            db,
            destination,
            *stream,
            subject,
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
            subject: subject.clone(),
            label,
            last_ok: last_ok.as_ref().map(RunSummary::from),
            last: last.as_ref().map(RunSummary::from),
            next_due_at: next_due_ms(
                job.interval(schedule),
                settled.as_ref(),
                failures,
                last_failure.as_ref(),
            ),
        });
    }
    Ok(subjects)
}

// WHY: the newest pass across a destination's subjects decides whether it is
// in trouble now; an old failure a later pass recovered from is history.
fn problem(subjects: &[SubjectSummary]) -> Option<String> {
    subjects
        .iter()
        .filter_map(|subject| subject.last.as_ref())
        .max_by_key(|run| (run.started_at, run.id))
        .filter(|run| run.outcome == BackupOutcome::Failed.as_str())
        .map(|run| {
            run.detail
                .clone()
                .unwrap_or_else(|| "the last pass failed".into())
        })
}

pub async fn summary(orch: &Orchestrator) -> Result<BackupSummary, String> {
    let db = orch.db.local.clone();
    let allowed = orch.backups.allowed();
    let in_force = super::in_force(&orch.db, &orch.config_dir);
    let configured = in_force
        .as_ref()
        .map(|in_force| in_force.destinations.clone())
        .unwrap_or_default();
    // WHY: the top-level fields predate destinations and describe one: the
    // `default` destination, or the only one there is. Every one of them is
    // read from that same selection, so they never mix two destinations.
    let selected = configured
        .iter()
        .find(|destination| destination.id == DEFAULT_DESTINATION_ID)
        .or(match configured.as_slice() {
            [only] => Some(only),
            _ => None,
        });
    let selected_id = match selected {
        Some(destination) => Some(destination.id.clone()),
        None if configured.is_empty() => Some(DEFAULT_DESTINATION_ID.to_string()),
        None => None,
    };
    let active = match selected {
        Some(destination) => destination.schedule.enabled,
        None => configured
            .iter()
            .any(|destination| destination.schedule.enabled),
    };
    let reason = if !allowed {
        Some(kill_switch_refusal())
    } else {
        match (&in_force, selected) {
            (Err(error), _) => Some(format!("storage settings are invalid: {error}")),
            (Ok(_), Some(destination)) if !active => {
                Some(format!("Backups to {} are turned off.", destination.label))
            }
            (Ok(_), _) if !active => Some(
                "No backup destination is enabled: add one in Settings → Storage, or set \
                 storage.backend.kind s3."
                    .into(),
            ),
            (Ok(_), _) => None,
        }
    };
    let instance_id = db
        .query_opt(
            "SELECT instance_id FROM backup_instance WHERE singleton = 1",
            (),
            |row| cairn_core_base::storage::RowExt::text(row, 0),
        )
        .await
        .map_err(|error| error.to_string())?;
    let recorded = records::subjects(&db)
        .await
        .map_err(|error| error.to_string())?;
    let jj_labels = super::jj_job::project_subjects(&db, &orch.config_dir)
        .await?
        .into_iter()
        .map(|subject| (subject.id, subject.label))
        .collect();
    let mut destinations = Vec::new();
    for destination in &configured {
        let subjects = subject_summaries(
            &db,
            &destination.id,
            &destination.schedule,
            &recorded,
            &jj_labels,
        )
        .await?;
        let problem = if allowed {
            problem(&subjects)
        } else {
            Some(kill_switch_refusal())
        };
        destinations.push(DestinationSummary {
            id: destination.id.clone(),
            label: destination.label.clone(),
            kind: destination.target.kind(),
            target: readable_target(&destination.target),
            enabled: destination.schedule.enabled,
            subjects,
            problem,
        });
    }
    let subjects = match (selected, &selected_id) {
        (Some(destination), _) => destinations
            .iter()
            .find(|summary| summary.id == destination.id)
            .map(|summary| summary.subjects.clone())
            .unwrap_or_default(),
        (None, Some(id)) => {
            subject_summaries(&db, id, &BackupSettings::default(), &recorded, &jj_labels).await?
        }
        (None, None) => Vec::new(),
    };
    let recent = records::recent_runs(&db, selected_id.as_deref(), 20)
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
        destinations,
        recent,
        restores: orch.backups.restores.all(),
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
