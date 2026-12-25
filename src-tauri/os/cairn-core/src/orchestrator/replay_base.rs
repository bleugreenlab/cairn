use std::fmt;
use std::path::Path;

use cairn_db::turso::params;

use cairn_core_base::jj::JjEnv;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BaseSource {
    Recorded,
    PullRequestTarget,
    ProjectDefault,
}

impl BaseSource {
    pub fn describe(self) -> &'static str {
        match self {
            BaseSource::Recorded => "the base this branch recorded",
            BaseSource::PullRequestTarget => "the branch its pull request targets",
            BaseSource::ProjectDefault => "the project's default branch",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedBase {
    pub branch: String,
    pub commit: String,
    pub source: BaseSource,
    pub superseded: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BaseResolutionError {
    NothingRecorded {
        branch: String,
    },
    Unresolvable {
        branch: String,
        candidate: String,
        source: BaseSource,
        diagnostic: String,
    },
    NoSurvivingBase {
        branch: String,
        recorded: String,
        tried: Vec<String>,
    },
}

impl fmt::Display for BaseResolutionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BaseResolutionError::NothingRecorded { branch } => write!(
                f,
                "`{branch}` has no base branch recorded, so there is nothing to replay it onto."
            ),
            BaseResolutionError::Unresolvable {
                branch,
                candidate,
                source: BaseSource::Recorded,
                diagnostic,
            } => write!(
                f,
                "`{branch}` records the base `{candidate}`, and the store could not say which \
                 commit that names: {diagnostic}. A name resolving to several commits at once is \
                 the usual cause. Nothing was substituted for it, because a branch whose base is \
                 unknown must not be moved onto a base someone guessed."
            ),
            BaseResolutionError::Unresolvable {
                branch,
                candidate,
                source,
                diagnostic,
            } => write!(
                f,
                "`{branch}` records a base that no longer exists in the store, so it would fall \
                 back to `{candidate}`, {} — and the store could not say which commit THAT names \
                 either: {diagnostic}. A name resolving to several commits at once is the usual \
                 cause. Nothing beyond it was tried: the fallback exists to find where this work \
                 is still going, not to keep asking until some branch answers.",
                source.describe()
            ),
            BaseResolutionError::NoSurvivingBase {
                branch,
                recorded,
                tried,
            } => {
                write!(
                    f,
                    "`{branch}` records the base `{recorded}`, which no longer exists in the \
                     store — the usual cause is that its parent merged and the branch was \
                     deleted. "
                )?;
                if tried.is_empty() {
                    write!(
                        f,
                        "Nothing else names where this work is going: it has no open pull request \
                         and its project records no default branch."
                    )
                } else {
                    write!(
                        f,
                        "The branches that would stand in for it do not resolve either ({}), so \
                         there is nowhere to replay it onto.",
                        tried
                            .iter()
                            .map(|name| format!("`{name}`"))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                }
            }
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BaseCandidates {
    pub recorded: Option<String>,
    pub pull_request_target: Option<String>,
    pub project_default: Option<String>,
}

impl BaseCandidates {
    #[doc(hidden)]
    pub fn with_session_fallback(mut self, session_base: Option<&str>) -> Self {
        if self.recorded.is_none() {
            self.recorded = session_base
                .filter(|base| !base.is_empty())
                .map(str::to_string);
        }
        self
    }
}

fn non_empty(value: Option<String>) -> Option<String> {
    value.filter(|value| !value.is_empty())
}

pub async fn load_base_candidates(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<BaseCandidates> {
    let mut rows = conn
        .query(
            "SELECT j.base_branch,
                    p.default_branch,
                    (SELECT mr.target_branch
                       FROM merge_requests mr
                      WHERE mr.project_id = j.project_id
                        AND mr.source_branch = j.branch
                        AND mr.status NOT IN ('merged', 'closed')
                      ORDER BY mr.opened_at DESC
                      LIMIT 1)
             FROM jobs j JOIN projects p ON p.id = j.project_id
             WHERE j.id = ?1 LIMIT 1",
            params![job_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(BaseCandidates::default());
    };
    Ok(BaseCandidates {
        recorded: non_empty(row.opt_text(0)?),
        project_default: non_empty(row.opt_text(1)?),
        pull_request_target: non_empty(row.opt_text(2)?),
    })
}

pub(crate) async fn load_base_candidates_for_job(
    db: &LocalDb,
    job_id: &str,
) -> Result<BaseCandidates, String> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move { load_base_candidates(conn, &job_id).await })
    })
    .await
    .map_err(|error| format!("load replay base candidates: {error}"))
}

// WHY: `jj log -r <name>` errors on a name that is not there, so the exact-bookmark
// form is asked first to tell a deleted base from a broken store.
fn resolve_one(jj: &JjEnv, store: &Path, name: &str) -> Result<Option<String>, String> {
    if let Some(commit) = cairn_core_base::jj::base_commit_checked(jj, store, name)? {
        return Ok(Some(commit));
    }
    // WHY: as a revset the bare name is the local bookmark, which may lag origin.
    if cairn_core_base::jj::declared_origin_authority(store).contains(name) {
        return Ok(None);
    }
    match cairn_core_base::jj::revset_commit_checked(jj, store, name) {
        Ok(commit) => Ok(commit),
        Err(error) => {
            log::debug!("replay base `{name}` did not resolve as a revset either: {error}");
            Ok(None)
        }
    }
}

pub fn resolve_base(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    candidates: &BaseCandidates,
) -> Result<ResolvedBase, BaseResolutionError> {
    resolve_with(|name| resolve_one(jj, store, name), branch, candidates)
}

#[doc(hidden)]
pub fn resolve_with(
    mut ask: impl FnMut(&str) -> Result<Option<String>, String>,
    branch: &str,
    candidates: &BaseCandidates,
) -> Result<ResolvedBase, BaseResolutionError> {
    let Some(recorded) = candidates.recorded.clone() else {
        return Err(BaseResolutionError::NothingRecorded {
            branch: branch.to_string(),
        });
    };

    let unresolvable = |candidate: &str, source, diagnostic| BaseResolutionError::Unresolvable {
        branch: branch.to_string(),
        candidate: candidate.to_string(),
        source,
        diagnostic,
    };

    match ask(&recorded) {
        Ok(Some(commit)) => {
            return Ok(ResolvedBase {
                branch: recorded,
                commit,
                source: BaseSource::Recorded,
                superseded: None,
            })
        }
        Ok(None) => {}
        Err(diagnostic) => return Err(unresolvable(&recorded, BaseSource::Recorded, diagnostic)),
    }

    let mut tried: Vec<String> = Vec::new();
    for (candidate, source) in [
        (
            candidates.pull_request_target.as_deref(),
            BaseSource::PullRequestTarget,
        ),
        (
            candidates.project_default.as_deref(),
            BaseSource::ProjectDefault,
        ),
    ] {
        let Some(candidate) = candidate else { continue };
        if candidate == recorded || tried.iter().any(|seen| seen == candidate) {
            continue;
        }
        match ask(candidate) {
            Ok(Some(commit)) => {
                return Ok(ResolvedBase {
                    branch: candidate.to_string(),
                    commit,
                    source,
                    superseded: Some(recorded),
                })
            }
            Ok(None) => tried.push(candidate.to_string()),
            Err(diagnostic) => return Err(unresolvable(candidate, source, diagnostic)),
        }
    }

    Err(BaseResolutionError::NoSurvivingBase {
        branch: branch.to_string(),
        recorded,
        tried,
    })
}

#[doc(hidden)]
pub async fn repoint_recorded_base(
    db: &LocalDb,
    _guard: &crate::orchestrator::JjStoreGuard,
    job_id: &str,
    base_branch: &str,
) -> Result<(), String> {
    let changed = db
        .execute(
            "UPDATE jobs SET base_branch = ?2, updated_at = ?3 WHERE id = ?1",
            params![job_id, base_branch, chrono::Utc::now().timestamp()],
        )
        .await
        .map_err(|error| format!("could not repoint job {job_id} onto `{base_branch}`: {error}"))?;
    if changed != 1 {
        return Err(format!(
            "job {job_id} disappeared before its base could be corrected"
        ));
    }
    Ok(())
}
