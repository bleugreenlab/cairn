use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use cairn_core_base::storage::DbResult;

use crate::execution::checks_turn_end::turn_end_logs_root;
use crate::node_scratch::owner::OwnerFate;
use crate::orchestrator::Orchestrator;
use crate::scratch::residences::{
    held_jobs, job_fate, measure, remove_staged, stage, JobFate, RECLAIMING_PREFIX,
};

pub const GRACE: Duration = Duration::from_secs(7 * 24 * 60 * 60);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Pass {
    pub removed: usize,
    pub removed_bytes: u64,
    pub failed: usize,
}

#[derive(Default)]
struct Scan {
    quiet: Vec<(String, PathBuf)>,
    staged: Vec<PathBuf>,
}

fn scan(root: &Path, cutoff_unix_ms: u64) -> Scan {
    let mut scan = Scan::default();
    for entry in std::fs::read_dir(root).into_iter().flatten().flatten() {
        if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            continue;
        }
        let Ok(job) = entry.file_name().into_string() else {
            continue;
        };
        let path = entry.path();
        if job.starts_with(RECLAIMING_PREFIX) {
            scan.staged.push(path);
        } else if measure(&path).newest_write_unix_ms <= cutoff_unix_ms {
            scan.quiet.push((job, path));
        }
    }
    scan
}

// WHY: a resolved issue can move to another resolution and keep the earlier
// timestamp, so only the current status's own counts. One without it, or reopened
// since its owner was judged, reads as resolved in the far future and is kept.
async fn issue_resolved_at_ms(orch: &Orchestrator, job: &str) -> DbResult<Option<u64>> {
    let seconds = orch
        .db
        .local
        .query_opt_i64(
            "SELECT COALESCE(CASE i.status WHEN 'merged' THEN i.merged_at
                                          WHEN 'closed' THEN i.closed_at
                                          WHEN 'done' THEN i.done_at END, ?2)
             FROM jobs j JOIN issues i ON i.id = j.issue_id WHERE j.id = ?1",
            (job.to_owned(), i64::MAX),
        )
        .await?;
    Ok(seconds.map(|seconds| (seconds.max(0) as u64).saturating_mul(1_000)))
}

async fn past_grace(
    orch: &Orchestrator,
    job: &str,
    owners: &mut HashMap<(Option<String>, Option<String>), OwnerFate>,
    cutoff_unix_ms: u64,
) -> bool {
    match job_fate(&orch.db, job, owners).await {
        JobFate::Missing => true,
        JobFate::Owner(OwnerFate::Live) => false,
        JobFate::Owner(OwnerFate::Unknown(error)) => {
            log::warn!("check logs: kept those of job {job}; its owner could not be read: {error}");
            false
        }
        JobFate::Owner(OwnerFate::Ended(_)) => match issue_resolved_at_ms(orch, job).await {
            Ok(resolved) => resolved.is_none_or(|at| at <= cutoff_unix_ms),
            Err(error) => {
                log::warn!(
                    "check logs: kept those of job {job}; when its issue resolved could not be read: {error}"
                );
                false
            }
        },
    }
}

pub fn remove_quiet_logs(
    orch: &Orchestrator,
    root: &Path,
    job: &str,
    path: &Path,
    cutoff_unix_ms: u64,
) -> io::Result<Option<u64>> {
    if held_jobs(orch).contains(job) {
        return Ok(None);
    }
    let staged = orch.while_review_logs_idle(job, || {
        let footprint = measure(path);
        (footprint.newest_write_unix_ms <= cutoff_unix_ms)
            .then(|| stage(root, path).map(|staged| (staged, footprint.logical_bytes)))
    });
    let Some(staged) = staged.flatten() else {
        return Ok(None);
    };
    let (staged, bytes) = staged?;
    remove_staged(&staged)?;
    Ok(Some(bytes))
}

fn finish_staged(staged: Vec<PathBuf>) -> usize {
    let mut failed = 0;
    for path in staged {
        if let Err(error) = remove_staged(&path) {
            failed += 1;
            log::warn!(
                "check logs: could not finish removing {}; retried next pass: {error}",
                path.display()
            );
        }
    }
    failed
}

pub async fn remove_ended_check_logs(orch: &Orchestrator, now_unix_ms: u64) -> Pass {
    let root = turn_end_logs_root(orch);
    let cutoff = now_unix_ms.saturating_sub(GRACE.as_millis() as u64);
    let mut pass = Pass::default();
    let scan_root = root.clone();
    let scanned = tokio::task::spawn_blocking(move || {
        let mut scan = scan(&scan_root, cutoff);
        let failed = finish_staged(std::mem::take(&mut scan.staged));
        (scan.quiet, failed)
    })
    .await;
    let quiet = match scanned {
        Ok((quiet, failed)) => {
            pass.failed = failed;
            quiet
        }
        Err(error) => {
            log::warn!("check logs: scanning {} failed: {error}", root.display());
            return pass;
        }
    };
    let mut owners = HashMap::new();
    for (job, path) in quiet {
        if !past_grace(orch, &job, &mut owners, cutoff).await {
            continue;
        }
        let (remover, root, name) = (orch.clone(), root.clone(), job.clone());
        let removed = tokio::task::spawn_blocking(move || {
            remove_quiet_logs(&remover, &root, &name, &path, cutoff)
        })
        .await
        .unwrap_or_else(|error| Err(io::Error::other(error)));
        match removed {
            Ok(Some(bytes)) => {
                pass.removed += 1;
                pass.removed_bytes = pass.removed_bytes.saturating_add(bytes);
            }
            Ok(None) => {}
            Err(error) => {
                pass.failed += 1;
                log::warn!(
                    "check logs: could not remove those of job {job}; retried next pass: {error}"
                );
            }
        }
    }
    if pass != Pass::default() {
        log::info!(
            "check logs: removed those of {} ended job(s), {} bytes; {} removal(s) failed",
            pass.removed,
            pass.removed_bytes,
            pass.failed
        );
    }
    pass
}
