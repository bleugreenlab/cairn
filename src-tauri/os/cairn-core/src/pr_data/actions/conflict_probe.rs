//! Exact-head, observation-only conflict evidence. No branch preparation or install.
use super::conflict::{SourceConflictReport, SourceConflicts, StoreView};
use crate::storage::LocalDb;
use cairn_db::turso::params;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

fn pair_lock(key: (String, String, String, String)) -> Arc<tokio::sync::Mutex<()>> {
    type Key = (String, String, String, String);
    static LOCKS: OnceLock<Mutex<HashMap<Key, Weak<tokio::sync::Mutex<()>>>>> = OnceLock::new();
    let mut locks = LOCKS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    locks.retain(|_, lock| lock.strong_count() > 0);
    if let Some(lock) = locks.get(&key).and_then(Weak::upgrade) {
        return lock;
    }
    let lock = Arc::new(tokio::sync::Mutex::new(()));
    locks.insert(key, Arc::downgrade(&lock));
    lock
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) enum ProbeOutcome {
    Clean,
    Conflicting,
    Unknown,
}

#[derive(Clone, Serialize, Deserialize)]
struct NativeCommit {
    commit_id: String,
    change_id: String,
    description: String,
    files: Vec<String>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct CachedProbe {
    pub outcome: ProbeOutcome,
    pub paths: Vec<String>,
    pub detail: Option<String>,
    native: Vec<NativeCommit>,
    tip_conflicted: bool,
    native_unknown: Option<String>,
    #[serde(default)]
    base_conflicted: bool,
    #[serde(default)]
    attempts: u8,
    #[serde(default)]
    next_retry_at: Option<i64>,
}

impl CachedProbe {
    pub(super) fn unknown(detail: String) -> Self {
        Self {
            outcome: ProbeOutcome::Unknown,
            paths: Vec::new(),
            detail: Some(detail),
            native: Vec::new(),
            tip_conflicted: false,
            native_unknown: None,
            base_conflicted: false,
            attempts: 0,
            next_retry_at: None,
        }
    }

    fn conclusive(&self) -> bool {
        (self.base_conflicted && self.native_unknown.is_none())
            || self.outcome == ProbeOutcome::Clean
            || (self.outcome == ProbeOutcome::Conflicting && !self.paths.is_empty())
    }

    pub(super) fn inconclusive_note(&self) -> Option<String> {
        if self.conclusive() {
            return None;
        }
        let reason = self
            .detail
            .as_deref()
            .unwrap_or("The probe did not reach a conclusion.");
        let lifecycle = match self.next_retry_at {
            Some(next) => format!(
                "attempt {}/5; retry eligible at {}",
                self.attempts,
                chrono::DateTime::from_timestamp(next, 0)
                    .map(|time| time.to_rfc3339())
                    .unwrap_or_else(|| next.to_string())
            ),
            None if self.attempts >= 5 => {
                "retry budget exhausted (5/5 attempts); no further probe for this pair".into()
            }
            None => "retry pending".into(),
        };
        Some(format!("Prospective conflict probe inconclusive: {reason} ({lifecycle}). This observation does not establish or resolve a conflict."))
    }

    pub(super) fn source_conflicts(&self) -> SourceConflicts {
        if let Some(reason) = &self.native_unknown {
            return SourceConflicts::Unknown(reason.clone());
        }
        if self.native.is_empty() {
            return SourceConflicts::Clean;
        }
        SourceConflicts::Conflicted(SourceConflictReport {
            tip_conflicted: self.tip_conflicted,
            commits: self
                .native
                .iter()
                .map(|c| crate::jj::ConflictedCommit {
                    commit_id: c.commit_id.clone(),
                    change_id: c.change_id.clone(),
                    description: c.description.clone(),
                    files: c.files.clone(),
                })
                .collect(),
        })
    }
}

/// Conclusive evidence is permanent for an immutable pair. Inconclusive
/// attempts reserve their retry deadline durably before any native/Git work.
pub(crate) async fn cached_probe(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    source: &str,
    base: &str,
    view: &StoreView,
) -> Result<CachedProbe, String> {
    cached_probe_with(
        db,
        ProbeRequest {
            project_id,
            branch,
            source,
            base,
            view,
            now: chrono::Utc::now().timestamp(),
        },
        compute_probe,
    )
    .await
}

pub(super) struct ProbeRequest<'a> {
    pub project_id: &'a str,
    pub branch: &'a str,
    pub source: &'a str,
    pub base: &'a str,
    pub view: &'a StoreView,
    pub now: i64,
}

pub(super) async fn cached_probe_with(
    db: &LocalDb,
    request: ProbeRequest<'_>,
    prospective_compute: fn(&StoreView, &str, &str) -> CachedProbe,
) -> Result<CachedProbe, String> {
    let ProbeRequest {
        project_id,
        branch,
        source,
        base,
        view,
        now,
    } = request;
    let lock = pair_lock((project_id.into(), branch.into(), source.into(), base.into()));
    let _flight = lock.lock().await;
    let stored = db
        .query_opt_text(
            "SELECT result_json FROM pr_conflict_probes
         WHERE project_id=?1 AND branch=?2 AND source_head=?3 AND base_head=?4",
            params![project_id, branch, source, base],
        )
        .await
        .map_err(|e| e.to_string())?;
    let prior: Option<CachedProbe> = stored
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|e| e.to_string())?;
    if let Some(probe) = &prior {
        if probe.conclusive()
            || probe.attempts >= 5
            || probe.next_retry_at.is_some_and(|next| now < next)
        {
            return Ok(probe.clone());
        }
    }
    // Legacy inconclusive rows represent one attempt. Reserve even an initial
    // attempt before work, so a crash spends the budget and retains backoff.
    let attempts = prior.as_ref().map_or(0, |p| p.attempts.max(1)) + 1;
    let next_retry_at = (attempts < 5).then(|| now + (60_i64 << (attempts - 1)));
    let mut pending = prior.unwrap_or_else(|| {
        let mut probe = CachedProbe::unknown("Native inspection has not completed.".into());
        probe.native_unknown = probe.detail.clone();
        probe
    });
    pending.outcome = ProbeOutcome::Unknown;
    pending.attempts = attempts;
    pending.next_retry_at = next_retry_at;
    pending.detail =
        Some("The probe was interrupted before a conclusive result was recorded.".into());
    let pending_json = serde_json::to_string(&pending).map_err(|e| e.to_string())?;
    let claimed = match stored {
        Some(old) => db.execute(
            "UPDATE pr_conflict_probes SET result_json=?5
             WHERE project_id=?1 AND branch=?2 AND source_head=?3 AND base_head=?4 AND result_json=?6",
            params![project_id,branch,source,base,pending_json.as_str(),old],
        ).await,
        None => db.execute(
            "INSERT OR IGNORE INTO pr_conflict_probes
             (project_id,branch,source_head,base_head,result_json) VALUES (?1,?2,?3,?4,?5)",
            params![project_id,branch,source,base,pending_json.as_str()],
        ).await,
    }.map_err(|e| e.to_string())?;
    if claimed == 0 {
        let json = db
            .query_opt_text(
                "SELECT result_json FROM pr_conflict_probes
             WHERE project_id=?1 AND branch=?2 AND source_head=?3 AND base_head=?4",
                params![project_id, branch, source, base],
            )
            .await
            .map_err(|e| e.to_string())?
            .ok_or("claimed probe disappeared")?;
        return serde_json::from_str(&json).map_err(|e| e.to_string());
    }
    let native_view = owned_view(view);
    let (native_source, native_base) = (source.to_string(), base.to_string());
    let mut result = match tokio::task::spawn_blocking(move || {
        compute_native(&native_view, &native_source, &native_base)
    })
    .await
    {
        Ok(result) => result,
        Err(error) => {
            let mut result = CachedProbe::unknown(format!("native conflict probe worker: {error}"));
            result.native_unknown = result.detail.clone();
            result
        }
    };
    result.attempts = attempts;
    result.next_retry_at = next_retry_at;
    // Preserve completed native safety while prospective work is in flight.
    let native_json = serde_json::to_string(&result).map_err(|e| e.to_string())?;
    db.execute(
        "UPDATE pr_conflict_probes SET result_json=?5
         WHERE project_id=?1 AND branch=?2 AND source_head=?3 AND base_head=?4 AND result_json=?6",
        params![
            project_id,
            branch,
            source,
            base,
            native_json.as_str(),
            pending_json
        ],
    )
    .await
    .map_err(|e| e.to_string())?;
    if !result.conclusive() && result.native_unknown.is_none() && !result.tip_conflicted {
        let prospective_view = owned_view(view);
        let (prospective_source, prospective_base) = (source.to_string(), base.to_string());
        let prospective = tokio::task::spawn_blocking(move || {
            prospective_compute(&prospective_view, &prospective_source, &prospective_base)
        })
        .await
        .unwrap_or_else(|e| {
            CachedProbe::unknown(format!("prospective conflict probe worker: {e}"))
        });
        result.outcome = prospective.outcome;
        result.paths = prospective.paths;
        result.detail = prospective.detail;
    }
    if result.conclusive() {
        result.next_retry_at = None;
    }
    let json = serde_json::to_string(&result).map_err(|e| e.to_string())?;
    db.execute(
        "UPDATE pr_conflict_probes SET result_json=?5
         WHERE project_id=?1 AND branch=?2 AND source_head=?3 AND base_head=?4 AND result_json=?6",
        params![project_id, branch, source, base, json.as_str(), native_json],
    )
    .await
    .map_err(|e| e.to_string())?;
    Ok(result)
}

fn owned_view(view: &StoreView) -> StoreView {
    match view {
        StoreView::Pinned { jj, store } => StoreView::Pinned {
            jj: jj.clone(),
            store: store.clone(),
        },
        StoreView::Absent => StoreView::Absent,
        StoreView::Unknown(reason) => StoreView::Unknown(reason.clone()),
    }
}

fn compute_native(view: &StoreView, source: &str, base: &str) -> CachedProbe {
    let mut result = CachedProbe::unknown("The prospective probe was interrupted.".into());
    let native = (|| {
        let (jj, store) = view.pinned()?;
        let jj = jj.with_operation_budget(Duration::from_secs(5));
        result.base_conflicted = !crate::jj::conflicted_commits_checked(&jj, store, base)?.is_empty();
        if result.base_conflicted {
            result.detail = Some("The base tip is conflicted; this pair is excluded from source conflict observation.".into());
        }
        let commits =
            crate::jj::conflicted_commits_checked(&jj, store, &format!("{base}..{source}"))?;
        let tip = crate::jj::conflicted_commits_checked(&jj, store, source)?;
        Ok(if commits.is_empty() {
            SourceConflicts::Clean
        } else {
            SourceConflicts::Conflicted(SourceConflictReport {
                commits,
                tip_conflicted: !tip.is_empty(),
            })
        })
    })()
    .unwrap_or_else(SourceConflicts::Unknown);
    match native {
        SourceConflicts::Clean => {}
        SourceConflicts::Unknown(reason) => {
            result = CachedProbe::unknown(reason.clone());
            result.native_unknown = Some(reason);
        }
        SourceConflicts::Conflicted(report) => {
            result.tip_conflicted = report.tip_conflicted;
            if report.tip_conflicted {
                result.outcome = ProbeOutcome::Conflicting;
                result.paths = report
                    .commits
                    .iter()
                    .filter(|c| source.starts_with(&c.commit_id))
                    .flat_map(|c| c.files.clone())
                    .collect();
                // A short native ID may not identify the exact tip in all jj formats.
                if result.paths.is_empty() {
                    result.paths = report
                        .commits
                        .iter()
                        .flat_map(|c| c.files.clone())
                        .collect();
                }
                result.paths.sort();
                result.paths.dedup();
                result.detail = Some("The source tip carries recorded conflicts.".into());
            }
            result.native = report
                .commits
                .into_iter()
                .map(|c| NativeCommit {
                    commit_id: c.commit_id,
                    change_id: c.change_id,
                    description: c.description,
                    files: c.files,
                })
                .collect();
        }
    }
    result
}

fn compute_probe(view: &StoreView, source: &str, base: &str) -> CachedProbe {
    let result = (|| {
        let (_, store) = view.pinned()?;
        // An object lease protects immutable inputs from GC, not the project
        // store writer lock. No operation, bookmark, session or checkout is changed.
        let _lease = crate::jj::StoreObjectLease::for_store(store)?;
        let git_dir =
            crate::jj::store_git_dir(store).ok_or("store has no backing Git repository")?;
        let output = cairn_platform::process::bounded_command_output(
            cairn_platform::env::git()
                .arg("--git-dir")
                .arg(git_dir)
                .args([
                    "merge-tree",
                    "--write-tree",
                    "--name-only",
                    "-z",
                    base,
                    source,
                ]),
            Duration::from_secs(5),
            "prospective PR conflict probe",
        )?;
        let mergeable =
            crate::pr_data::helpers::compute_local_mergeable(Ok(crate::services::GitOutput {
                success: output.status.success(),
                stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
                stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
            }));
        match (output.status.code(), mergeable) {
            (Some(0), crate::models::MergeableState::Mergeable) => {
                Ok((ProbeOutcome::Clean, Vec::new()))
            }
            (Some(1), crate::models::MergeableState::Conflicting) => {
                crate::pr_data::helpers::merge_tree_conflict_paths(&String::from_utf8_lossy(
                    &output.stdout,
                ))
                .map(|paths| (ProbeOutcome::Conflicting, paths))
                .ok_or_else(|| "merge-tree returned no usable conflict paths".to_string())
            }
            _ => Err(format!(
                "merge-tree failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            )),
        }
    })();
    match result {
        Ok((outcome, paths)) => CachedProbe {
            outcome,
            paths,
            detail: None,
            native: Vec::new(),
            tip_conflicted: false,
            native_unknown: None,
            base_conflicted: false,
            attempts: 0,
            next_retry_at: None,
        },
        Err(reason) => CachedProbe::unknown(reason),
    }
}

/// A provider conflict is actionable even when an otherwise readable exact pair
/// has no computable paths. Unknown native state never licenses that inference.
pub(super) async fn observe(
    orch: &crate::orchestrator::Orchestrator,
    db: &LocalDb,
    observation: crate::orchestrator::conflict_wake::Observation<'_>,
    probe: &CachedProbe,
    provider_conflicting: bool,
    ticket: i64,
) -> Result<(), String> {
    if probe.native_unknown.is_some() || probe.base_conflicted {
        return Ok(());
    }
    if probe.outcome == ProbeOutcome::Conflicting && !probe.paths.is_empty() {
        crate::orchestrator::conflict_wake::observe_ordered(orch, db, observation, ticket).await
    } else if provider_conflicting {
        crate::orchestrator::conflict_wake::observe_ordered(
            orch,
            db,
            crate::orchestrator::conflict_wake::Observation {
                paths: &[],
                detail: Some(
                    "The provider reports a conflict; conflict paths could not be computed.",
                ),
                ..observation
            },
            ticket,
        )
        .await
    } else if probe.outcome == ProbeOutcome::Clean {
        crate::orchestrator::conflict_wake::clean_ordered(
            orch,
            db,
            observation.project_id,
            observation.branch,
            observation.source_head,
            observation.base_head,
            ticket,
        )
        .await
    } else {
        Ok(())
    }
}
