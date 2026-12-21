use std::path::{Path, PathBuf};

use cairn_db::turso::params;
use cairn_platform::stack::off_frame;
use cairn_uri::{parse_uri, CairnResource};

use crate::callback::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use cairn_core_base::run_context::{self, RunContext};
use cairn_core_base::storage::RowExt;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct BranchResolution {
    pub project_id: String,
    pub repository_path: PathBuf,
    pub object_repository_path: PathBuf,
    pub rev: String,
    pub commit_id: String,
    pub default_commit_id: String,
    pub default_branch: String,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) enum RequestedCacheCaller {
    IntegrationBaseline,
    Operator {
        device_id: String,
    },
    Agent {
        principal: cairn_common::identity::PrincipalRef,
        project_id: String,
        job_id: String,
        issue_id: Option<String>,
        run_id: String,
    },
}

impl RequestedCacheCaller {
    pub(crate) async fn authenticate(
        orch: &Orchestrator,
        request: &McpCallbackRequest,
    ) -> Result<Self, String> {
        if request.is_desktop_operator() {
            return Ok(Self::Operator {
                device_id: orch.anon_device_manager.device_id().to_string(),
            });
        }
        if request.speaks_for_no_run() {
            return Err("check cache caller is not authenticated".into());
        }
        let agent = run_context::authenticated_agent(&orch.db, request).await?;
        let (run, _) = run_context::lookup_run_routed(&orch.db, request).await?;
        if agent.run_id != run.run_id || agent.job_id != run.job_id {
            return Err("check cache caller does not match the authenticated run".into());
        }
        Ok(Self::Agent {
            principal: cairn_common::identity::PrincipalRef::Agent {
                node: agent.home,
                run_id: Some(agent.run_id),
            },
            project_id: run.project_id,
            job_id: run.job_id,
            issue_id: run.issue_id,
            run_id: run.run_id,
        })
    }
}

#[derive(Clone, Copy)]
enum CacheProducer<'a> {
    Agent(&'a RunContext),
    Requested {
        request_id: &'a str,
        caller: Option<&'a RequestedCacheCaller>,
    },
    AutomaticCheck {
        attempt_id: &'a str,
        issue: Option<&'a str>,
    },
}

impl<'a> CacheProducer<'a> {
    fn run(self) -> Option<&'a RunContext> {
        match self {
            Self::Agent(run) => Some(run),
            Self::AutomaticCheck { .. } | Self::Requested { .. } => None,
        }
    }

    fn scope_id(self) -> &'a str {
        match self {
            Self::Agent(run) => &run.run_id,
            Self::Requested { request_id, .. } => request_id,
            Self::AutomaticCheck { attempt_id, .. } => attempt_id,
        }
    }

    fn issue(self) -> Option<&'a str> {
        match self {
            Self::Agent(run) => run.issue_id.as_deref(),
            Self::Requested {
                caller: Some(RequestedCacheCaller::Agent { issue_id, .. }),
                ..
            } => issue_id.as_deref(),
            Self::Requested { .. } => None,
            Self::AutomaticCheck { issue, .. } => issue,
        }
    }
}

pub async fn resolve_bound_project_caches(
    orch: &Orchestrator,
    bound: &BranchResolution,
    run: &RunContext,
) -> Result<Option<Box<cairn_common::executor_protocol::ProjectCacheDispatch>>, String> {
    resolve_project_caches(orch, bound, CacheProducer::Agent(run), None, None).await
}

pub async fn resolve_captured_project_caches(
    orch: &Orchestrator,
    captured: &CapturedRevision,
    run: &RunContext,
) -> Result<Option<Box<cairn_common::executor_protocol::ProjectCacheDispatch>>, String> {
    resolve_captured_caches(orch, captured, CacheProducer::Agent(run)).await
}

pub(crate) async fn resolve_automatic_check_project_caches(
    orch: &Orchestrator,
    captured: &CapturedRevision,
    attempt_id: &str,
    issue: Option<&str>,
) -> Result<Option<Box<cairn_common::executor_protocol::ProjectCacheDispatch>>, String> {
    resolve_captured_caches(
        orch,
        captured,
        CacheProducer::AutomaticCheck { attempt_id, issue },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_requested_check_project_caches(
    orch: &Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
    project_id: &str,
    repository: &Path,
    commit: &str,
    request_id: &str,
    capture: Option<&crate::execution::checks::CheckCapture>,
    caller: Option<&RequestedCacheCaller>,
) -> Result<Option<Box<cairn_common::executor_protocol::ProjectCacheDispatch>>, String> {
    let capture = capture.filter(|capture| capture.head_after == commit);
    let authority = capture.and_then(|capture| capture.authenticated_authority.as_ref());
    let project = project_context_by_id_in_db(db, &orch.config_dir, project_id).await?;
    let default_branch = project.default_branch;
    if matches!(caller, Some(RequestedCacheCaller::IntegrationBaseline))
        && !matches!(authority, Some(RevisionAuthority::Exact {
            kind: ExactRevisionKind::IntegrationBaseline,
            rev,
        }) if rev == &default_branch)
    {
        return Err("integration cache capture does not match the sealed default branch".into());
    }
    let pinned_base = match authority {
        Some(RevisionAuthority::Exact {
            kind: ExactRevisionKind::IntegrationBaseline,
            ..
        }) => Some(commit),
        Some(RevisionAuthority::Managed { .. }) => capture
            .filter(|capture| capture.base_branch.as_deref() == Some(default_branch.as_str()))
            .and_then(|capture| capture.base_commit.as_deref()),
        _ => None,
    };
    let bound = BranchResolution {
        project_id: project_id.into(),
        repository_path: cairn_core_base::jj::project_store_dir(&orch.config_dir, repository),
        object_repository_path: repository.to_path_buf(),
        rev: authority.map_or(commit, RevisionAuthority::rev).into(),
        commit_id: commit.into(),
        default_commit_id: String::new(),
        default_branch,
    };
    resolve_project_caches(
        orch,
        &bound,
        CacheProducer::Requested { request_id, caller },
        authority,
        pinned_base,
    )
    .await
}

async fn resolve_captured_caches(
    orch: &Orchestrator,
    captured: &CapturedRevision,
    producer: CacheProducer<'_>,
) -> Result<Option<Box<cairn_common::executor_protocol::ProjectCacheDispatch>>, String> {
    let bound = BranchResolution {
        project_id: captured.revision.project_id.clone(),
        repository_path: captured.store.clone(),
        object_repository_path: captured.revision.project_path.clone(),
        rev: captured.rev().into(),
        commit_id: captured.commit_id.clone(),
        default_commit_id: String::new(),
        default_branch: captured.revision.default_branch.clone(),
    };
    let pinned_base = match &captured.revision.authority {
        RevisionAuthority::Exact {
            kind: ExactRevisionKind::IntegrationBaseline,
            ..
        } => Some(captured.commit_id.as_str()),
        _ => captured
            .prepared
            .as_ref()
            .filter(|prepared| prepared.base_branch == captured.revision.default_branch)
            .map(|prepared| prepared.base_commit.as_str()),
    };
    resolve_project_caches(
        orch,
        &bound,
        producer,
        Some(&captured.revision.authority),
        pinned_base,
    )
    .await
}

async fn resolve_project_caches(
    orch: &Orchestrator,
    bound: &BranchResolution,
    producer: CacheProducer<'_>,
    authority: Option<&RevisionAuthority>,
    pinned_base: Option<&str>,
) -> Result<Option<Box<cairn_common::executor_protocol::ProjectCacheDispatch>>, String> {
    use cairn_common::executor_protocol::ProjectCacheDispatch;
    use cairn_config::project_settings::{
        load_project_caches_at, resolve_project_cache_declarations,
    };

    let run = producer.run();
    if run.is_some_and(|run| run.project_id != bound.project_id) {
        return Err("cache dispatch project does not match the authenticated run".into());
    }
    let db = cairn_core_base::routing::routing_db_for_id(
        &orch.db,
        run.map_or(bound.project_id.as_str(), |run| run.run_id.as_str()),
    )
    .await
    .map_err(|error| error.to_string())?;
    let context = crate::config::project_source_context::ProjectSourceContext::load_in(
        &db,
        &orch.config_dir,
        &bound.project_id,
    )
    .await?;
    if context.is_workspace() {
        return Ok(None);
    }
    let checkout = bound.object_repository_path.clone();
    let commit = bound.commit_id.clone();
    let (base, current, default_commit) = {
        let store = bound.repository_path.clone();
        let default_branch = bound.default_branch.clone();
        let reader = crate::config::tree_readers::ObjectRepoTree {
            repo: checkout.clone(),
        };
        let current = load_project_caches_at(&checkout, &commit, &reader)?;
        if current.is_empty() {
            return Ok(None);
        }
        if let CacheProducer::Requested { caller, .. } = producer {
            verify_requested_cache_caller(&db, &bound.project_id, caller, authority).await?;
        }
        if !crate::config::library::trust::is_trusted(&checkout) {
            return Err("project cache population requires trusted InTree configuration".into());
        }
        let default_commit = match pinned_base {
            Some(commit) => commit.to_owned(),
            None => cairn_vcs::resolve_coordinate(&store, &default_branch)
                .await
                .map_err(|error| error.to_string())?,
        };
        let base = load_project_caches_at(&checkout, &default_commit, &reader)?;
        (base, current, default_commit)
    };
    let job_id = match authority {
        None => run.map(|run| run.job_id.clone()),
        Some(RevisionAuthority::Managed { owner_job_id, .. }) => owner_job_id.clone(),
        Some(RevisionAuthority::Exact { .. }) => None,
    };
    let (branch_id, ancestors, authenticated_base) = if let Some(job_id) = job_id {
        let project_id = bound.project_id.clone();
        let lineage = db
            .read(move |conn| {
                let job_id = job_id.clone();
                let project_id = project_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                    .query(
                        "WITH RECURSIVE lineage(id, branch, base_branch, parent_job_id, issue_id, depth) AS (
                   SELECT id, branch, base_branch, parent_job_id, issue_id, 0 FROM jobs
                     WHERE id = ?1 AND project_id = ?2
                   UNION ALL
                   SELECT p.id, p.branch, p.base_branch, p.parent_job_id, p.issue_id, depth + 1
                     FROM lineage l
                     LEFT JOIN issues i ON i.id = l.issue_id AND i.project_id = ?2
                     JOIN jobs p ON p.id = COALESCE(l.parent_job_id, i.parent_job_id)
                     WHERE p.project_id = ?2 AND p.branch = l.base_branch AND l.depth < 64
                       AND (l.parent_job_id IS NOT NULL OR p.issue_id = i.parent_issue_id)
                 ) SELECT id, branch, base_branch FROM lineage ORDER BY depth",
                        params![job_id, project_id],
                    )
                    .await?;
                    let mut lineage = Vec::new();
                    while let Some(row) = rows.next().await? {
                        lineage.push((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?));
                    }
                    Ok::<_, cairn_core_base::storage::DbError>(lineage)
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        let (job, branch, selected_base) = lineage
            .first()
            .ok_or("missing authenticated cache branch record")?;
        let effective =
            resolve_job_rev(branch.clone(), selected_base.clone(), &bound.default_branch);
        if bound.rev != effective {
            return Err("cache dispatch does not match the run's recorded checkout".into());
        }
        let authenticated_base =
            branch.is_none() && bound.rev == bound.default_branch && commit == default_commit;
        let branch_id = format!("{job}:{effective}");
        let ancestors = lineage
            .iter()
            .skip(1)
            .filter_map(|(job, branch, _)| branch.as_ref().map(|branch| format!("{job}:{branch}")))
            .collect::<Vec<_>>();
        (branch_id, ancestors, authenticated_base)
    } else {
        let base_capture = matches!(
            authority,
            Some(RevisionAuthority::Exact {
                kind: ExactRevisionKind::IntegrationBaseline,
                ..
            })
        ) && bound.rev == bound.default_branch
            && commit == default_commit;
        (
            format!("exact:{}:{commit}", producer.scope_id()),
            Vec::new(),
            base_capture,
        )
    };
    let caches = resolve_project_cache_declarations(
        &base,
        &current,
        &branch_id,
        &ancestors,
        authenticated_base,
    )?;
    let principal = match producer {
        CacheProducer::Requested {
            caller: Some(RequestedCacheCaller::Agent { principal, .. }),
            ..
        } => principal.clone(),
        CacheProducer::Requested {
            caller: Some(RequestedCacheCaller::Operator { device_id }),
            ..
        } => cairn_common::identity::PrincipalRef::Machine {
            device_id: device_id.clone(),
        },
        CacheProducer::Requested { caller: None, .. } => {
            return Err("project caches require an authenticated check caller".into());
        }
        _ => match run {
            Some(run) => {
                let agent = run_context::authenticated_agent_for_run(&orch.db, &run.run_id).await?;
                if agent.job_id != run.job_id {
                    return Err(
                        "cache producer principal does not own the authenticated run".into(),
                    );
                }
                cairn_common::identity::PrincipalRef::Agent {
                    node: agent.home,
                    run_id: Some(agent.run_id),
                }
            }
            None => cairn_common::identity::PrincipalRef::Machine {
                device_id: orch.anon_device_manager.device_id().to_string(),
            },
        },
    };
    Ok(Some(Box::new(ProjectCacheDispatch {
        project_id: bound.project_id.clone(),
        revision: commit,
        branch_id,
        principal,
        issue: producer.issue().map(str::to_owned),
        run: match producer {
            CacheProducer::Requested {
                caller: Some(RequestedCacheCaller::Agent { run_id, .. }),
                ..
            } => Some(run_id.clone()),
            _ => run.map(|run| run.run_id.clone()),
        },
        caches,
    })))
}

async fn verify_requested_cache_caller(
    db: &cairn_core_base::storage::LocalDb,
    project_id: &str,
    caller: Option<&RequestedCacheCaller>,
    authority: Option<&RevisionAuthority>,
) -> Result<(), String> {
    let caller = caller
        .ok_or("project caches require an authenticated check caller; file a new check request")?;
    let authority = authority.ok_or(
        "project caches require an authenticated revision capture; file a new check request",
    )?;
    if matches!(
        authority,
        RevisionAuthority::Managed {
            owner_job_id: None,
            ..
        }
    ) {
        return Err("project caches require a verified owner for a managed check revision".into());
    }
    if let RequestedCacheCaller::Agent {
        project_id: caller_project,
        job_id,
        ..
    } = caller
    {
        if caller_project != project_id {
            return Err(
                "cache dispatch project does not match the authenticated check caller".into(),
            );
        }
        if let RevisionAuthority::Managed {
            owner_job_id: Some(owner),
            ..
        } = authority
        {
            if job_id != owner
                && !crate::orchestrator::base_advance::shares_live_branch(db, owner, job_id).await?
            {
                return Err(
                    "the authenticated check caller does not share the captured cache branch"
                        .into(),
                );
            }
        }
    }
    Ok(())
}

pub async fn resolve_store_lock(
    orch: &crate::orchestrator::Orchestrator,
    request: &cairn_common::protocol::CallbackRequest,
) -> Option<std::path::PathBuf> {
    resolve_current_for_read(orch, request)
        .await
        .ok()
        .map(|resolution| resolution.repository_path)
}

pub async fn resolve_current_for_read(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<BranchResolution, String> {
    let (run, db) = run_context::lookup_run_routed(&orch.db, request).await?;
    resolve_run_coordinate(orch, run, db).await
}

pub(crate) async fn resolve_current_for_run(
    orch: &Orchestrator,
    run_id: &str,
) -> Result<BranchResolution, String> {
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, run_id)
        .await
        .map_err(|error| error.to_string())?;
    let run = run_context::lookup_run_by_id(&db, run_id).await?;
    resolve_run_coordinate(orch, run, db).await
}

async fn resolve_run_coordinate(
    orch: &Orchestrator,
    run: RunContext,
    db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
) -> Result<BranchResolution, String> {
    let project = project_context_by_id_in_db(&db, &orch.config_dir, &run.project_id).await?;
    let job_id = run.job_id.clone();
    let coordinates = db
        .read(move |conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT branch, base_branch FROM jobs WHERE id = ?1 LIMIT 1",
                        params![job_id],
                    )
                    .await?;
                rows.next()
                    .await?
                    .map(|row| {
                        Ok::<_, cairn_core_base::storage::DbError>((
                            row.opt_text(0)?,
                            row.opt_text(1)?,
                        ))
                    })
                    .transpose()
            })
        })
        .await
        .map_err(|error| error.to_string())?
        .unwrap_or((None, None));
    let own_branch = coordinates.0.clone();
    let rev = resolve_job_rev(coordinates.0, coordinates.1, &project.default_branch);
    let project_path = project
        .project_path
        .ok_or_else(|| format!("project '{}' has no local repository", project.project_id))?;
    let repository_path = cairn_core_base::jj::project_store_dir(&orch.config_dir, &project_path);
    let resolved = if rev == project.default_branch && own_branch.as_deref() != Some(rev.as_str()) {
        read_default_base(orch, &repository_path, &rev)
            .await
            .map_err(cairn_vcs::CoordinateResolutionError::Repository)
    } else {
        cairn_vcs::resolve_coordinate(&repository_path, &rev).await
    };
    let commit_id = match resolved {
        Ok(commit_id) => commit_id,
        Err(error) => {
            let mut error = workspace_store_resolution_error(
                &project.project_id,
                &project.label,
                &repository_path,
                &error,
            )
            .unwrap_or_else(|| map_own_coordinate_error(error, &rev, own_branch.as_deref()));
            match &mut error {
                BranchRefResolutionError::OwnBranchLost { .. } => log::error!(
                    "run {} (job {}) lost its own branch `{rev}`: it no longer resolves in {}",
                    run.run_id,
                    run.job_id,
                    repository_path.display()
                ),
                BranchRefResolutionError::UnsettledStore { own_head, .. }
                    if own_branch.as_deref() == Some(rev.as_str()) =>
                {
                    *own_head = last_accepted_head(&db, &project.project_id, &rev).await;
                }
                _ => {}
            }
            return Err(error.to_string());
        }
    };
    let default_commit_id =
        resolve_default_for_read(orch, &repository_path, &project.default_branch, &commit_id).await;
    Ok(BranchResolution {
        project_id: project.project_id,
        repository_path,
        object_repository_path: project_path,
        rev,
        commit_id,
        default_commit_id,
        default_branch: project.default_branch,
    })
}

pub(crate) async fn project_repository_path(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<PathBuf, String> {
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let project = project_context_by_id_in_db(&db, &orch.config_dir, project_id).await?;
    project
        .project_path
        .ok_or_else(|| format!("project '{project_id}' has no local repository"))
}

pub async fn current_base_branch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<(String, Option<String>), String> {
    let (run, db) = run_context::lookup_run_routed(&orch.db, request).await?;
    let job_id = run.job_id.clone();
    let base = db
        .read(move |conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT base_branch FROM jobs WHERE id = ?1 LIMIT 1",
                        params![job_id],
                    )
                    .await?;
                Ok::<_, cairn_core_base::storage::DbError>(match rows.next().await? {
                    Some(row) => row.opt_text(0)?,
                    None => None,
                })
            })
        })
        .await
        .map_err(|error| error.to_string())?
        .filter(|base| !base.trim().is_empty());
    Ok((run.project_id, base))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicationBase {
    pub branch: String,
    pub commit: String,
    declared: Option<String>,
    default_branch: String,
}

impl PublicationBase {
    pub fn from_prepared(
        prepared: &crate::orchestrator::base_advance::preparation::PreparedBranch,
    ) -> Self {
        Self {
            branch: prepared.base_branch().to_string(),
            commit: prepared.base_commit.clone(),
            declared: prepared.declared_base(),
            default_branch: prepared.project_default().to_string(),
        }
    }
}

fn normalized_base(declared: Option<String>) -> Option<String> {
    declared
        .map(|name| name.trim().to_string())
        .filter(|name| !name.is_empty())
}

pub async fn capture_publication_base(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resolution: &BranchResolution,
) -> Result<PublicationBase, String> {
    let (run, db) = run_context::lookup_run_routed(&orch.db, request).await?;
    if run.project_id != resolution.project_id {
        return Err("publication belongs to a different project".to_string());
    }
    let job_id = run.job_id;
    let declared = db
        .read(move |conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT base_branch FROM jobs WHERE id = ?1 LIMIT 1",
                        params![job_id],
                    )
                    .await?;
                let row = rows.next().await?.ok_or_else(|| {
                    cairn_core_base::storage::DbError::Row("publication job is missing".to_string())
                })?;
                row.opt_text(0)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let declared = normalized_base(declared);
    let project =
        project_context_by_id_in_db(&db, &orch.config_dir, &resolution.project_id).await?;
    let branch = declared
        .clone()
        .unwrap_or_else(|| project.default_branch.clone());
    let commit = cairn_vcs::resolve_coordinate(&resolution.repository_path, &branch)
        .await
        .map_err(|error| format!("publication base `{branch}` is unresolved: {error}"))?;
    Ok(PublicationBase {
        branch,
        commit,
        declared,
        default_branch: project.default_branch,
    })
}

fn map_own_coordinate_error(
    error: cairn_vcs::CoordinateResolutionError,
    requested: &str,
    own_branch: Option<&str>,
) -> BranchRefResolutionError {
    if matches!(error, cairn_vcs::CoordinateResolutionError::Absent { .. })
        && own_branch == Some(requested)
    {
        return BranchRefResolutionError::OwnBranchLost {
            branch: requested.to_string(),
        };
    }
    map_coordinate_error(error, requested)
}

async fn last_accepted_head(
    db: &cairn_core_base::storage::LocalDb,
    project_id: &str,
    branch: &str,
) -> Option<String> {
    db.query_opt(
        "SELECT head_sha FROM merge_requests
         WHERE project_id = ?1 AND source_branch = ?2 AND status = 'open'
           AND head_sha IS NOT NULL
         ORDER BY updated_at DESC LIMIT 1",
        (project_id.to_string(), branch.to_string()),
        |row| row.text(0),
    )
    .await
    .ok()
    .flatten()
}

fn resolve_job_rev(
    branch: Option<String>,
    base_branch: Option<String>,
    default_branch: &str,
) -> String {
    branch
        .or(base_branch)
        .unwrap_or_else(|| default_branch.to_string())
}

pub(crate) async fn read_default_base(
    orch: &Orchestrator,
    store: &Path,
    branch: &str,
) -> Result<String, String> {
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let (store, branch) = (store.to_path_buf(), branch.to_string());
    tokio::task::spawn_blocking(move || {
        cairn_core_base::jj::default_base_commit(&jj, &store, &branch)?
            .ok_or_else(|| format!("the store has no canonical default base for `{branch}`"))
    })
    .await
    .map_err(|error| error.to_string())?
}

pub(crate) async fn capture_default_check_revision(
    orch: &Orchestrator,
    project_id: &str,
    project_path: &Path,
    store: &Path,
    default_branch: &str,
) -> Result<CapturedRevision, String> {
    let commit_id = read_default_base(orch, store, default_branch).await?;
    Ok(CapturedRevision {
        revision: TypedRevision {
            project_id: project_id.into(),
            project_path: project_path.to_path_buf(),
            default_branch: default_branch.into(),
            requested: default_branch.into(),
            authority: RevisionAuthority::Exact {
                rev: default_branch.into(),
                kind: ExactRevisionKind::IntegrationBaseline,
            },
        },
        store: store.to_path_buf(),
        commit_id,
        prepared: None,
    })
}

async fn resolve_default_for_read(
    orch: &Orchestrator,
    repository_path: &Path,
    default_branch: &str,
    commit_id: &str,
) -> String {
    match read_default_base(orch, repository_path, default_branch).await {
        Ok(default_commit_id) => default_commit_id,
        Err(error) => {
            log::warn!(
                "default branch `{default_branch}` did not resolve ({error}); serving this read \
                 from {commit_id} alone"
            );
            commit_id.to_string()
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum RevisionAuthority {
    Managed {
        branch: String,
        owner_job_id: Option<String>,
    },
    Exact {
        rev: String,
        kind: ExactRevisionKind,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum ExactRevisionKind {
    IntegrationBaseline,
    Commit,
    UnmanagedRef,
}

impl RevisionAuthority {
    pub fn rev(&self) -> &str {
        match self {
            Self::Managed { branch, .. } => branch,
            Self::Exact { rev, .. } => rev,
        }
    }
}

#[derive(Debug, Clone)]
pub struct TypedRevision {
    pub project_id: String,
    pub project_path: PathBuf,
    pub default_branch: String,
    pub(crate) requested: String,
    pub(crate) authority: RevisionAuthority,
}

#[derive(Clone, Copy)]
pub(crate) enum RevisionScope<'a> {
    Caller(&'a McpCallbackRequest),
    Project(&'a str),
}

pub(crate) async fn resolve_typed_revision(
    orch: &Orchestrator,
    scope: RevisionScope<'_>,
    requested: &str,
) -> Result<TypedRevision, BranchRefResolutionError> {
    let unresolvable = |diagnostic: String| BranchRefResolutionError::Unresolvable {
        requested: requested.to_string(),
        diagnostic,
    };
    let trimmed = requested.trim();
    if trimmed.is_empty() {
        return Err(BranchRefResolutionError::Invalid {
            requested: requested.to_string(),
        });
    }
    let (project, named_node, rev) = match resolve_node_uri(orch, trimmed)
        .await
        .map_err(unresolvable)?
    {
        Some(job) => {
            if let RevisionScope::Project(project_id) = scope {
                if job.project_id != project_id {
                    return Err(unresolvable(format!(
                        "it names a node of another project, and this request belongs to project \
                         '{project_id}'"
                    )));
                }
            }
            let branch = job
                .branch
                .filter(|branch| !branch.trim().is_empty())
                .ok_or_else(|| unresolvable("the node has no recorded branch".into()))?;
            let project = project_context_by_id(orch, &job.project_id)
                .await
                .map_err(unresolvable)?;
            (project, Some(job.job_id), branch)
        }
        None => {
            let project = match scope {
                RevisionScope::Caller(request) => project_context_for_request(orch, request).await,
                RevisionScope::Project(project_id) => project_context_by_id(orch, project_id).await,
            }
            .map_err(unresolvable)?;
            let rev = raw_read_rev(trimmed, &project);
            (project, None, rev)
        }
    };
    let project_path = project.project_path.clone().ok_or_else(|| {
        unresolvable(format!(
            "project '{}' has no local repository",
            project.project_id
        ))
    })?;
    let authority = if named_node.is_none() && rev == project.default_branch {
        RevisionAuthority::Exact {
            rev,
            kind: ExactRevisionKind::IntegrationBaseline,
        }
    } else if live_branch_owner(orch, &project.project_id, &rev)
        .await
        .map_err(unresolvable)?
        .is_some()
    {
        RevisionAuthority::Managed {
            branch: rev,
            owner_job_id: named_node,
        }
    } else {
        let kind = if named_node.is_none() && looks_like_commit_id(&rev) {
            ExactRevisionKind::Commit
        } else {
            ExactRevisionKind::UnmanagedRef
        };
        RevisionAuthority::Exact { rev, kind }
    };
    Ok(TypedRevision {
        project_id: project.project_id,
        project_path,
        default_branch: project.default_branch,
        requested: requested.to_string(),
        authority,
    })
}

pub(crate) async fn resolve_own_branch_revision(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    job_id: &str,
) -> Result<TypedRevision, String> {
    let project = project_context_by_id(orch, project_id).await?;
    let project_path = project
        .project_path
        .clone()
        .ok_or_else(|| format!("project '{project_id}' has no local repository"))?;
    Ok(TypedRevision {
        project_id: project.project_id,
        project_path,
        default_branch: project.default_branch,
        requested: branch.to_string(),
        authority: RevisionAuthority::Managed {
            branch: branch.to_string(),
            owner_job_id: Some(job_id.to_string()),
        },
    })
}

async fn live_branch_owner(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
) -> Result<Option<String>, String> {
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    crate::orchestrator::base_advance::preparation::live_branch_owner(&db, project_id, branch).await
}

fn looks_like_commit_id(rev: &str) -> bool {
    (7..=64).contains(&rev.len()) && rev.bytes().all(|byte| byte.is_ascii_hexdigit())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CapturePurpose {
    Check,
    CheckRequest {
        named: String,
        requester_job_id: Option<String>,
    },
    ReviewWave {
        job_id: String,
        carry: crate::orchestrator::base_advance::preparation::CarryPolicy,
    },
    Run,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PreparedCapture {
    pub(crate) branch: String,
    pub(crate) head_before: String,
    pub(crate) head_after: String,
    pub(crate) base_branch: String,
    pub(crate) base_commit: String,
    pub(crate) git_tree: String,
    pub(crate) advanced: bool,
    pub(crate) attempts: u32,
    pub(crate) warnings: Vec<String>,
    pub(crate) declined_carry:
        Option<crate::orchestrator::base_advance::preparation::DeclinedCarry>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RunCompileCoordinates {
    pub(crate) project: String,
    pub(crate) base_ref: String,
    pub(crate) base: String,
    pub(crate) head: String,
}

pub async fn own_run_compile_coordinates(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resolution: &BranchResolution,
) -> Option<RunCompileCoordinates> {
    let (run, db) = run_context::lookup_run_routed(&orch.db, request)
        .await
        .ok()?;
    if run.project_id != resolution.project_id {
        return None;
    }
    let (branch, base_ref) = db
        .read(move |conn| {
            let job_id = run.job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT branch, base_branch FROM jobs WHERE id = ?1",
                        params![job_id],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok((row.opt_text(0)?, row.opt_text(1)?)),
                    None => Ok((None, None)),
                }
            })
        })
        .await
        .ok()?;
    if branch.as_deref() != Some(resolution.rev.as_str()) {
        return None;
    }
    let base_ref = normalized_base(base_ref).unwrap_or_else(|| resolution.default_branch.clone());
    if base_ref != resolution.default_branch || base_ref == resolution.rev {
        return None;
    }
    let coordinate =
        cairn_core_base::jj::store_base_revision(&resolution.repository_path, &base_ref);
    let tip = cairn_vcs::resolve_coordinate(&resolution.repository_path, &coordinate)
        .await
        .ok()?;
    let fork = cairn_vcs::merge_base(&resolution.repository_path, &resolution.commit_id, &tip)
        .await
        .ok()?;
    Some(RunCompileCoordinates {
        project: resolution.project_id.clone(),
        base_ref,
        base: fork.base,
        head: resolution.commit_id.clone(),
    })
}

#[derive(Debug, Clone)]
pub struct CapturedRevision {
    pub revision: TypedRevision,
    pub store: PathBuf,
    pub commit_id: String,
    pub(crate) prepared: Option<PreparedCapture>,
}

impl CapturedRevision {
    pub fn rev(&self) -> &str {
        self.revision.authority.rev()
    }

    pub(crate) fn attribution(&self) -> (String, Option<String>) {
        match &self.prepared {
            Some(prepared) => (
                prepared.base_branch.clone(),
                Some(prepared.base_commit.clone()),
            ),
            None => (self.revision.default_branch.clone(), None),
        }
    }

    pub fn run_compile_coordinates(&self) -> Option<RunCompileCoordinates> {
        let prepared = self.prepared.as_ref()?;
        Some(RunCompileCoordinates {
            project: self.revision.project_id.clone(),
            base_ref: prepared.base_branch.clone(),
            base: prepared.base_commit.clone(),
            head: self.commit_id.clone(),
        })
    }

    pub fn provenance(&self) -> String {
        let exact = |what: &str| {
            format!(
                "exact snapshot of {what} `{}` at {}; not prepared against any base",
                self.rev(),
                short_commit(&self.commit_id)
            )
        };
        let mut text = match (&self.prepared, &self.revision.authority) {
            (
                Some(
                    prepared @ PreparedCapture {
                        declined_carry: Some(declined),
                        ..
                    },
                ),
                _,
            ) => {
                format!(
                    "`{}` at {} replays onto its base `{}@{}` with its own patch unchanged, so \
                     that carry was declined and the head is judged as it stands, against \
                     `{}@{}`; nothing was changed",
                    prepared.branch,
                    short_commit(&prepared.head_after),
                    prepared.base_branch,
                    short_commit(&declined.onto_base),
                    prepared.base_branch,
                    short_commit(&prepared.base_commit),
                )
            }
            (Some(prepared), _) if prepared.advanced => format!(
                "prepared `{}` onto its base `{}@{}`: head {} became {}",
                prepared.branch,
                prepared.base_branch,
                short_commit(&prepared.base_commit),
                short_commit(&prepared.head_before),
                short_commit(&prepared.head_after),
            ),
            (Some(prepared), _) => format!(
                "`{}` at {} already contains its base `{}@{}`; nothing was changed",
                prepared.branch,
                short_commit(&prepared.head_after),
                prepared.base_branch,
                short_commit(&prepared.base_commit),
            ),
            (None, RevisionAuthority::Exact { kind, .. }) => exact(match kind {
                ExactRevisionKind::IntegrationBaseline => "the default branch",
                ExactRevisionKind::Commit => "commit",
                ExactRevisionKind::UnmanagedRef => "ref",
            }),
            (None, RevisionAuthority::Managed { .. }) => exact("branch"),
        };
        if let Some(prepared) = &self.prepared {
            text.push_str(&format!(" (git tree {})", short_commit(&prepared.git_tree)));
            for warning in &prepared.warnings {
                text.push_str(&format!("; warning: {warning}"));
            }
        }
        text
    }
}

fn short_commit(commit: &str) -> &str {
    &commit[..commit.len().min(12)]
}

#[derive(Debug)]
pub enum RevisionCaptureError {
    Resolution(BranchRefResolutionError),
    Preparation {
        branch: String,
        refusal: Box<crate::orchestrator::base_advance::preparation::PreparationRefusal>,
    },
}

impl RevisionCaptureError {
    pub(crate) fn merge_queue_deferral(&self) -> Option<&str> {
        use crate::orchestrator::base_advance::preparation::PreparationRefusal;
        match self {
            Self::Preparation { refusal, .. } => match &**refusal {
                PreparationRefusal::InMergeQueue { refusal } => Some(refusal),
                _ => None,
            },
            Self::Resolution(_) => None,
        }
    }

    pub(crate) fn base_conflict(
        &self,
    ) -> Option<&crate::orchestrator::base_advance::preparation::BaseConflict> {
        use crate::orchestrator::base_advance::preparation::PreparationRefusal;
        match self {
            Self::Preparation { refusal, .. } => match &**refusal {
                PreparationRefusal::Conflict(conflict) => Some(conflict),
                _ => None,
            },
            Self::Resolution(_) => None,
        }
    }
}

impl std::fmt::Display for RevisionCaptureError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use crate::orchestrator::base_advance::preparation::PreparationRefusal;
        match self {
            Self::Resolution(error) => write!(f, "{error}"),
            Self::Preparation {
                branch: prepared_branch,
                refusal,
            } => match &**refusal {
                PreparationRefusal::Conflict(conflict) => {
                    let crate::orchestrator::base_advance::preparation::BaseConflict {
                        branch,
                        head,
                        base_branch,
                        base_commit,
                        paths,
                        record,
                    } = &**conflict;
                    use crate::orchestrator::base_advance::preparation::ConflictRecord;
                    let owner = match record {
                        ConflictRecord::Session { intent_id, .. } => format!(
                            "The branch's owner already holds this conflict in its open conflict \
                             session {intent_id} (`cairn:~/rebase` on its node)"
                        ),
                        ConflictRecord::CheckEvidence { owner_notice, .. } => {
                            told_owner(owner_notice.as_ref())
                        }
                    };
                    write!(
                        f,
                        "Conflicts with base: branch `{branch}` at {} cannot take its base \
                     `{base_branch}@{}` cleanly (conflicting paths: {}). Nothing on the branch \
                     changed and nothing ran, so this is not a test result. {owner}; to test \
                     the branch as it stands, name its commit {} instead.",
                        short_commit(head),
                        short_commit(base_commit),
                        if paths.is_empty() {
                            "none reported".to_string()
                        } else {
                            paths.join(", ")
                        },
                        short_commit(head),
                    )
                }
                refusal => write!(
                    f,
                    "Branch `{prepared_branch}` could not be prepared against its base, so \
                     nothing ran and there is no verdict: {refusal}"
                ),
            },
        }
    }
}

fn told_owner(notice: Option<&crate::orchestrator::conflict_wake::OwnerNotice>) -> String {
    use crate::orchestrator::conflict_wake::NoticeDelivery;
    let opens = "its next commit opens the conflict to resolve";
    let Some(notice) = notice else {
        return "Nobody was told; the branch's owner meets this conflict at its next commit or \
                merge"
            .to_string();
    };
    let because = notice
        .reason
        .as_deref()
        .map(|reason| format!(" ({reason})"))
        .unwrap_or_default();
    match notice.delivery {
        NoticeDelivery::Delivered => {
            format!("The branch's owner has received a waking conflict notice, and {opens}")
        }
        NoticeDelivery::Queued => format!(
            "A waking conflict notice is queued for the branch's owner{because}, and {opens}"
        ),
        NoticeDelivery::Undeliverable => {
            format!("The branch's owner cannot be resumed to receive the conflict notice{because}")
        }
        NoticeDelivery::Pending => format!(
            "The conflict notice to the branch's owner is not delivered yet{because} and is \
             retried at the next observation"
        ),
    }
}

pub(crate) async fn capture_revision(
    orch: &Orchestrator,
    revision: TypedRevision,
    store: PathBuf,
    purpose: CapturePurpose,
) -> Result<CapturedRevision, RevisionCaptureError> {
    use crate::orchestrator::base_advance::preparation::{
        prepare_branch, prepare_for_check_request, PreparationRequest,
    };
    if let Some(diagnostic) = orch
        .startup_readiness
        .workspace_store_failure(&revision.project_id)
    {
        return Err(RevisionCaptureError::Resolution(
            BranchRefResolutionError::WorkspaceUnavailable {
                diagnostic: diagnostic.to_string(),
            },
        ));
    }
    let RevisionAuthority::Managed {
        branch,
        owner_job_id,
    } = &revision.authority
    else {
        let rev = revision.authority.rev();
        let commit_id = if rev == revision.default_branch {
            read_default_base(orch, &store, rev)
                .await
                .map_err(|diagnostic| {
                    RevisionCaptureError::Resolution(BranchRefResolutionError::Unresolvable {
                        requested: revision.requested.clone(),
                        diagnostic,
                    })
                })?
        } else {
            cairn_vcs::resolve_coordinate(&store, rev)
                .await
                .map_err(|error| {
                    RevisionCaptureError::Resolution(map_coordinate_error(
                        error,
                        &revision.requested,
                    ))
                })?
        };
        return Ok(CapturedRevision {
            revision,
            store,
            commit_id,
            prepared: None,
        });
    };
    let (project_id, owner) = (revision.project_id.clone(), owner_job_id.clone());
    let check_request = matches!(purpose, CapturePurpose::CheckRequest { .. });
    let request = match purpose {
        CapturePurpose::Check => PreparationRequest::for_check(project_id, branch.clone(), owner),
        CapturePurpose::CheckRequest {
            named,
            requester_job_id,
        } => PreparationRequest::for_check_request(
            orch,
            project_id,
            branch.clone(),
            owner,
            named,
            requester_job_id,
        ),
        CapturePurpose::ReviewWave { job_id, carry } => PreparationRequest {
            capturing_review_of: Some(job_id),
            carry_policy: carry,
            ..PreparationRequest::for_check(project_id, branch.clone(), owner)
        },
        CapturePurpose::Run => PreparationRequest::for_run(project_id, branch.clone(), owner),
    };
    let preparation = if check_request {
        off_frame(|| prepare_for_check_request(orch, request)).await
    } else {
        off_frame(|| prepare_branch(orch, request)).await
    };
    let prepared = preparation.map_err(|refusal| RevisionCaptureError::Preparation {
        branch: branch.clone(),
        refusal: Box::new(refusal),
    })?;
    use crate::orchestrator::base_advance::preparation::PreparedExport;
    let mut warnings = prepared.warnings.clone();
    if let PreparedExport::Failed { error, recorded } = &prepared.export {
        warnings.push(match recorded {
            Some(intent) => format!(
                "the prepared head is installed but its Git export failed ({error}); the next \
                 preparation of this branch recovers it from record {intent}"
            ),
            None => format!(
                "the prepared head is installed but its Git export failed ({error}) and no \
                 recovery record could be kept"
            ),
        });
    }
    let captured = PreparedCapture {
        branch: branch.clone(),
        head_before: prepared.head_before.clone(),
        head_after: prepared.head_after.clone(),
        base_branch: prepared.base_branch().to_string(),
        base_commit: prepared.base_commit.clone(),
        git_tree: prepared.tree.clone(),
        advanced: prepared.advanced,
        attempts: prepared.attempts,
        warnings,
        declined_carry: prepared.declined_carry.clone(),
    };
    Ok(CapturedRevision {
        revision,
        store: prepared.store.clone(),
        commit_id: captured.head_after.clone(),
        prepared: Some(captured),
    })
}

pub(crate) fn run_revision_store(orch: &Orchestrator, project_path: &Path) -> PathBuf {
    let managed_store = cairn_core_base::jj::project_store_dir(&orch.config_dir, project_path);
    if cairn_core_base::jj::is_jj_dir(&managed_store) {
        managed_store
    } else {
        project_path.to_path_buf()
    }
}

pub(crate) const BRANCH_RETIRED: &str = "branch_retired";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetirementCause {
    IssueMerged,
    IssueClosed,
    IssueDone,
    JobCancelled,
    SessionClosed,
}

impl RetirementCause {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::IssueMerged => "issue_merged",
            Self::IssueClosed => "issue_closed",
            Self::IssueDone => "issue_done",
            Self::JobCancelled => "job_cancelled",
            Self::SessionClosed => "session_closed",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchRetired {
    pub branch: String,
    pub job_id: String,
    pub issue: Option<String>,
    pub cause: RetirementCause,
}

impl std::fmt::Display for BranchRetired {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let issue = self.issue.as_deref().unwrap_or("its issue");
        let why = match self.cause {
            RetirementCause::IssueMerged => format!("issue {issue} was merged"),
            RetirementCause::IssueClosed => format!("issue {issue} was closed"),
            RetirementCause::IssueDone => format!("issue {issue} was resolved done"),
            RetirementCause::JobCancelled => {
                "this session's work was stopped for good when its issue (or the issue it \
                 builds on) resolved"
                    .to_string()
            }
            RetirementCause::SessionClosed => format!(
                "the session this work was prepared in was closed when {issue} resolved; if the \
                 issue was reopened since, its work continues in a new session"
            ),
        };
        write!(
            f,
            "{BRANCH_RETIRED} ({cause}): branch `{branch}` no longer accepts commits from this \
             session because {why}. Nothing was committed: no commit was sealed and the branch \
             did not move. Retrying will not change this. Reading files and reading or writing \
             cairn:// resources still work; put anything worth keeping in a comment on the \
             issue, then end your turn.",
            cause = self.cause.as_str(),
            branch = self.branch,
        )
    }
}

pub(crate) const BRANCH_IN_MERGE_QUEUE: &str = "BRANCH_IN_MERGE_QUEUE";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchFrozen {
    pub branch: String,
    pub entry_id: String,
    pub state: String,
}

impl std::fmt::Display for BranchFrozen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.state == "repair" {
            return write!(
                f,
                "{BRANCH_IN_MERGE_QUEUE}: branch `{branch}` was ejected from the merge queue \
                 (entry `{entry}`) and its queue-fix repair is the only work that commits to it \
                 until the repair checks back in or is escalated. Nothing was committed. \
                 Reading, running commands without commit_msg, and scratch files are \
                 unaffected.",
                branch = self.branch,
                entry = self.entry_id,
            );
        }
        write!(
            f,
            "{BRANCH_IN_MERGE_QUEUE}: branch `{branch}` is checked in to the merge queue as \
             entry `{entry}` ({state}) and is frozen until it lands or is escalated. Nothing was \
             committed. Reading, running commands without commit_msg, and scratch files are \
             unaffected. To change the code, ask the filer to withdraw it.",
            branch = self.branch,
            entry = self.entry_id,
            state = self.state,
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublicationAuthority {
    Authorized,
    Retired(BranchRetired),
    Frozen(BranchFrozen),
    Unknown(String),
}

pub(crate) async fn publication_authority(
    dbs: &cairn_core_base::db::DbState,
    job_id: &str,
    run_id: Option<&str>,
    branch: Option<&str>,
) -> PublicationAuthority {
    match cairn_core_base::routing::routing_db_for_id(dbs, job_id).await {
        Ok(db) => publication_authority_in(&db, job_id, run_id, branch).await,
        Err(error) => PublicationAuthority::Unknown(error.to_string()),
    }
}

pub async fn publication_authority_in(
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
    run_id: Option<&str>,
    branch: Option<&str>,
) -> PublicationAuthority {
    let found = db
        .query_opt(
            "SELECT j.status, i.status, p.key, i.number, COALESCE(j.branch, j.base_branch),
                    EXISTS(SELECT 1 FROM merge_requests mr
                            WHERE mr.project_id = j.project_id AND mr.issue_id = j.issue_id
                              AND mr.status = 'merged'
                              AND mr.issue_resolution_generation = i.resolution_generation)
                    OR EXISTS(SELECT 1 FROM merge_attempt_events e
                         JOIN merge_requests mr ON mr.id = e.merge_request_id
                        WHERE mr.project_id = j.project_id AND mr.issue_id = j.issue_id
                          AND e.state = 'executing'
                          AND e.detail LIKE '{\"publication\":%'
                          AND COALESCE(json_extract(e.detail, '$.issueGeneration'), 0)
                              = i.resolution_generation
                          AND (SELECT l.state FROM merge_attempt_events l
                                WHERE l.attempt_id = e.attempt_id
                                ORDER BY l.sequence DESC LIMIT 1)
                              IN ('executing', 'indeterminate'))
               FROM jobs j
               JOIN projects p ON p.id = j.project_id
               LEFT JOIN issues i ON i.id = j.issue_id
              WHERE j.id = ?1",
            params![job_id.to_string()],
            |row| {
                Ok((
                    row.text(0)?,
                    row.opt_text(1)?,
                    row.text(2)?,
                    row.opt_i64(3)?,
                    row.opt_text(4)?,
                    row.i64(5)? != 0,
                ))
            },
        )
        .await;
    let (job_status, issue_status, project_key, issue_number, job_branch, landed) = match found {
        Ok(Some(found)) => found,
        Ok(None) => return PublicationAuthority::Authorized,
        Err(error) => return PublicationAuthority::Unknown(error.to_string()),
    };
    let mut cause = match issue_status.as_deref() {
        Some("merged") => Some(RetirementCause::IssueMerged),
        Some("closed") => Some(RetirementCause::IssueClosed),
        Some("done") => Some(RetirementCause::IssueDone),
        _ if landed => Some(RetirementCause::IssueMerged),
        _ if job_status == "cancelled" => Some(RetirementCause::JobCancelled),
        _ => None,
    };
    if let (None, Some(run_id)) = (cause, run_id) {
        let session = db
            .query_opt(
                "SELECT s.status, s.terminal_reason
                   FROM runs r JOIN sessions s ON s.id = r.session_id
                  WHERE r.id = ?1",
                params![run_id.to_string()],
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await;
        match session {
            Ok(Some((status, reason)))
                if status == "closed"
                    && matches!(
                        reason.as_deref(),
                        Some("issue_merged" | "issue_closed" | "issue_done")
                    ) =>
            {
                cause = Some(RetirementCause::SessionClosed)
            }
            Ok(_) => {}
            Err(error) => return PublicationAuthority::Unknown(error.to_string()),
        }
    }
    let branch = branch
        .map(str::to_string)
        .or(job_branch)
        .unwrap_or_else(|| "this session's branch".to_string());
    if let Some(cause) = cause {
        return PublicationAuthority::Retired(BranchRetired {
            branch,
            job_id: job_id.to_string(),
            issue: issue_number.map(|number| format!("{project_key}/{number}")),
            cause,
        });
    }
    match merge_queue_hold(db, job_id).await {
        Ok(None) => PublicationAuthority::Authorized,
        Ok(Some((entry_id, state))) => PublicationAuthority::Frozen(BranchFrozen {
            branch,
            entry_id,
            state,
        }),
        Err(error) => PublicationAuthority::Unknown(error.to_string()),
    }
}

pub(crate) async fn merge_queue_gate_for_job(
    orch: &crate::orchestrator::Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
) -> cairn_core_base::storage::DbResult<Option<tokio::sync::OwnedMutexGuard<()>>> {
    let key = db
        .query_opt(
            "SELECT project_id, issue_id FROM jobs WHERE id = ?1 AND issue_id IS NOT NULL",
            (job_id.to_string(),),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await?;
    match key {
        Some((project, issue)) => Ok(Some(
            orch.merge_queue_branch_gate(&project, &issue)
                .lock_owned()
                .await,
        )),
        None => Ok(None),
    }
}

pub(crate) async fn merge_queue_hold(
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
) -> cairn_core_base::storage::DbResult<Option<(String, String)>> {
    db.query_opt(
        "SELECT q.id, q.state FROM jobs j
           JOIN merge_queue_entries q ON q.issue_id = j.issue_id
          WHERE j.id = ?1 AND q.state IN ('queued', 'batched')
         UNION ALL
         SELECT f.entry_id, 'repair' FROM jobs j
           JOIN merge_queue_fixes f ON f.issue_id = j.issue_id
          WHERE j.id = ?1 AND f.state = 'open'
            AND f.execution_id <> COALESCE(j.execution_id, '')
         LIMIT 1",
        params![job_id.to_string()],
        |row| Ok((row.text(0)?, row.text(1)?)),
    )
    .await
}

pub(crate) async fn unattributed_held_authority(
    dbs: &cairn_core_base::db::DbState,
    job_id: &str,
    branch: &str,
) -> PublicationAuthority {
    let db = match cairn_core_base::routing::routing_db_for_id(dbs, job_id).await {
        Ok(db) => db,
        Err(error) => return PublicationAuthority::Unknown(error.to_string()),
    };
    let closed = db
        .query_opt(
            "SELECT p.key, i.number
               FROM sessions s
               JOIN jobs j ON j.id = s.job_id
               JOIN projects p ON p.id = j.project_id
               LEFT JOIN issues i ON i.id = j.issue_id
              WHERE s.job_id = ?1 AND s.status = 'closed'
                AND s.terminal_reason IN ('issue_merged', 'issue_closed')
              LIMIT 1",
            params![job_id.to_string()],
            |row| Ok((row.text(0)?, row.opt_i64(1)?)),
        )
        .await;
    match closed {
        Ok(None) => PublicationAuthority::Authorized,
        Ok(Some((project_key, number))) => PublicationAuthority::Retired(BranchRetired {
            branch: branch.to_string(),
            job_id: job_id.to_string(),
            issue: number.map(|number| format!("{project_key}/{number}")),
            cause: RetirementCause::SessionClosed,
        }),
        Err(error) => PublicationAuthority::Unknown(error.to_string()),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BranchRefResolutionError {
    WorkspaceUnavailable {
        diagnostic: String,
    },
    WorkspaceUninitialized {
        label: String,
        store: PathBuf,
        diagnostic: String,
    },
    Invalid {
        requested: String,
    },
    Unresolvable {
        requested: String,
        diagnostic: String,
    },
    Ambiguous {
        requested: String,
    },
    Conflicted {
        requested: String,
        versions: Vec<String>,
        reason: Option<String>,
        commands: Vec<String>,
    },
    OwnBranchLost {
        branch: String,
    },
    UnsettledStore {
        requested: String,
        heads: Vec<String>,
        own_head: Option<String>,
    },
}

impl std::fmt::Display for BranchRefResolutionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::WorkspaceUnavailable { diagnostic } => f.write_str(diagnostic),
            Self::WorkspaceUninitialized {
                label,
                store,
                diagnostic,
            } => write!(
                f,
                "Cannot resolve {label} coordinates: no store at {}. Restart Cairn to initialize or recover it. Cause: {diagnostic}",
                store.display()
            ),
            Self::Invalid { requested } => write!(f, "Invalid branch ref '{requested}'"),
            Self::Unresolvable {
                requested,
                diagnostic,
            } => write!(
                f,
                "Could not resolve branch ref '{requested}' to a commit: {diagnostic}"
            ),
            Self::Ambiguous { requested } => write!(
                f,
                "Branch ref '{requested}' is ambiguous; exactly one commit is required"
            ),
            Self::Conflicted {
                requested,
                versions,
                reason,
                commands,
            } => {
                write!(
                    f,
                    "Branch '{requested}' has {} different versions of its history recorded ({}), \
                     and they could not be combined automatically",
                    versions.len(),
                    versions.join(" and ")
                )?;
                if let Some(reason) = reason {
                    write!(f, " because {reason}")?;
                }
                write!(
                    f,
                    ". You can still read and search files at any one of them by using that \
                     version's id in place of the branch name. Nothing has been discarded. The \
                     branch's rebase page (`cairn:~/rebase` on the node that owns it) lists every \
                     version and what combining them involves."
                )?;
                if !commands.is_empty() {
                    write!(
                        f,
                        " A maintainer can combine them with these commands, choosing one \
                         ordering:\n\n```\n{}\n```",
                        commands.join("\n")
                    )?;
                }
                Ok(())
            }
            Self::OwnBranchLost { branch } => write!(
                f,
                "This session's own branch '{branch}' no longer exists, so no file read, file \
                 write, or command on it can be served. Nothing this session did removed it, and \
                 retrying will not bring it back. Reading files by absolute path and reading or \
                 writing cairn:// resources still work. Stop here: put anything worth keeping \
                 where the next attempt will find it, such as a comment on the issue, then end \
                 your turn. A new execution of the issue starts on a fresh branch."
            ),
            Self::UnsettledStore {
                requested,
                heads,
                own_head,
            } => {
                write!(
                    f,
                    "Branch ref '{requested}' cannot be resolved right now: the project's \
                     version-control store has {} operation histories ({}), recorded \
                     concurrently by something outside Cairn's serialized writers (for example a \
                     `jj` command in a shell), that no writer has combined yet. This branch did \
                     not cause it, and retrying will not help until a Cairn writer settles the \
                     store. Reads and runs by full commit id still work",
                    heads.len(),
                    heads.join(", ")
                )?;
                match own_head {
                    Some(head) => write!(f, ": pass `branch:\"{head}\"`, this branch's last head")?,
                    None => write!(
                        f,
                        ": pass the commit id of the head `cairn:~/diff` shows as `branch:`"
                    )?,
                }
                write!(
                    f,
                    ". Please report this through `cairn://bug`: it means some writer is not \
                     taking Cairn's store lock."
                )
            }
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ProjectBranchContext {
    project_id: String,
    label: String,
    pub(crate) project_path: Option<PathBuf>,
    pub(crate) default_branch: String,
}

#[derive(Debug, Clone)]
struct JobBranchContext {
    branch: Option<String>,
    project_id: String,
    job_id: String,
}

fn workspace_store_resolution_error(
    project_id: &str,
    label: &str,
    store: &Path,
    error: &cairn_vcs::CoordinateResolutionError,
) -> Option<BranchRefResolutionError> {
    if project_id != "workspace"
        || !matches!(error, cairn_vcs::CoordinateResolutionError::Repository(_))
    {
        return None;
    }
    let diagnostic = error.to_string();
    if std::fs::symlink_metadata(store)
        .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
    {
        return Some(BranchRefResolutionError::WorkspaceUninitialized {
            label: label.to_string(),
            store: store.to_path_buf(),
            diagnostic,
        });
    }
    Some(BranchRefResolutionError::WorkspaceUnavailable {
        diagnostic: format!(
            "Cannot resolve {label} coordinates at {}. Check permissions or restore the store from backup, then restart Cairn. Cause: {diagnostic}",
            store.display()
        ),
    })
}

fn map_coordinate_error(
    error: cairn_vcs::CoordinateResolutionError,
    requested: &str,
) -> BranchRefResolutionError {
    match error {
        cairn_vcs::CoordinateResolutionError::Invalid(_) => BranchRefResolutionError::Invalid {
            requested: requested.to_string(),
        },
        cairn_vcs::CoordinateResolutionError::Ambiguous(_) => BranchRefResolutionError::Ambiguous {
            requested: requested.to_string(),
        },
        cairn_vcs::CoordinateResolutionError::Conflicted {
            targets, refusal, ..
        } => BranchRefResolutionError::Conflicted {
            requested: requested.to_string(),
            versions: targets,
            reason: refusal.as_ref().map(|refusal| refusal.reason.clone()),
            commands: refusal.map(|refusal| refusal.commands).unwrap_or_default(),
        },
        cairn_vcs::CoordinateResolutionError::Unsettled { heads } => {
            BranchRefResolutionError::UnsettledStore {
                requested: requested.to_string(),
                heads,
                own_head: None,
            }
        }
        other => BranchRefResolutionError::Unresolvable {
            requested: requested.to_string(),
            diagnostic: other.to_string(),
        },
    }
}

pub async fn resolve_for_read(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    branch: &str,
) -> Result<BranchResolution, String> {
    let (project, rev) = match resolve_node_uri(orch, branch).await? {
        Some(job) => node_read_target(orch, branch, job).await?,
        None => {
            let project = project_context_for_request(orch, request).await?;
            let rev = raw_read_rev(branch, &project);
            (project, rev)
        }
    };
    resolve_read_in_project(orch, project, rev, branch).await
}

pub async fn resolve_for_project_read(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
) -> Result<BranchResolution, String> {
    let (project, rev) = match resolve_node_uri(orch, branch).await? {
        Some(job) => node_read_target(orch, branch, job).await?,
        None => {
            let project = project_context_by_id(orch, project_id).await?;
            let rev = raw_read_rev(branch, &project);
            (project, rev)
        }
    };
    if project.project_id != project_id {
        return Err(format!(
            "'{branch}' names a node in a different project; refusing to substitute its branch"
        ));
    }
    resolve_read_in_project(orch, project, rev, branch).await
}

const AMBIGUOUS_COMMITS_SHOWN: usize = 5;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitRefusal {
    Ambiguous {
        candidates: Vec<(String, String)>,
        total: usize,
    },
    Unresolvable(String),
}

impl CommitRefusal {
    pub fn describe(&self, subject: &str, location: &str, entry: &str) -> String {
        match self {
            Self::Ambiguous { candidates, total } => {
                let listed = candidates
                    .iter()
                    .take(AMBIGUOUS_COMMITS_SHOWN)
                    .map(|(id, subject)| format!("{} \"{subject}\"", short_commit(id)))
                    .collect::<Vec<_>>()
                    .join(", ");
                let unlisted = total.saturating_sub(candidates.len().min(AMBIGUOUS_COMMITS_SHOWN));
                let more = if unlisted > 0 {
                    format!(" and {unlisted} more")
                } else {
                    String::new()
                };
                format!(
                    "{subject} `{location}` `{entry}` is a prefix {total} commits share: {listed}{more}; name one with more characters"
                )
            }
            Self::Unresolvable(why) => {
                format!("{subject} `{location}` `{entry}` names no commit: {why}")
            }
        }
    }
}

pub fn not_reachable_on_main(commit: &str, main: &str) -> String {
    format!(
        "commit {commit} exists but is not reachable on main ({})",
        short_commit(main)
    )
}

pub fn commit_revision(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        trimmed.to_ascii_lowercase()
    } else {
        trimmed.to_string()
    }
}

pub(crate) async fn resolve_project_commit(
    orch: &Orchestrator,
    project_id: &str,
    revision: &str,
) -> Result<String, CommitRefusal> {
    let why = match resolve_for_project_read(orch, project_id, revision).await {
        Ok(resolution) => return Ok(resolution.commit_id),
        Err(why) => why,
    };
    if revision.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        if let Ok(store) = resolve_for_project_read(orch, project_id, "main").await {
            if let Ok((shown, total)) = cairn_vcs::history::commits_with_prefix(
                &store.repository_path,
                revision,
                AMBIGUOUS_COMMITS_SHOWN,
                std::time::Duration::from_secs(5),
            )
            .await
            {
                if total > 1 {
                    return Err(CommitRefusal::Ambiguous {
                        candidates: shown
                            .iter()
                            .map(|info| (info.commit_id.clone(), info.subject().to_string()))
                            .collect(),
                        total,
                    });
                }
            }
        }
    }
    Err(CommitRefusal::Unresolvable(why))
}

async fn node_read_target(
    orch: &Orchestrator,
    branch: &str,
    job: JobBranchContext,
) -> Result<(ProjectBranchContext, String), String> {
    let rev = job
        .branch
        .ok_or_else(|| format!("Node URI '{branch}' has no recorded branch"))?;
    Ok((project_context_by_id(orch, &job.project_id).await?, rev))
}

fn raw_read_rev(branch: &str, project: &ProjectBranchContext) -> String {
    if branch.trim() == "main" {
        project.default_branch.clone()
    } else {
        branch.trim().to_string()
    }
}

async fn resolve_read_in_project(
    orch: &Orchestrator,
    project: ProjectBranchContext,
    rev: String,
    branch: &str,
) -> Result<BranchResolution, String> {
    let project_path = project
        .project_path
        .ok_or_else(|| format!("project '{}' has no local repository", project.project_id))?;
    let repository_path = cairn_core_base::jj::project_store_dir(&orch.config_dir, &project_path);
    let requested = branch.to_string();
    let is_default = rev == project.default_branch;
    let resolved = if is_default {
        read_default_base(orch, &repository_path, &rev)
            .await
            .map_err(cairn_vcs::CoordinateResolutionError::Repository)
    } else {
        cairn_vcs::resolve_coordinate(&repository_path, &rev).await
    };
    let commit_id = resolved.map_err(|error| {
        if let Some(error) = workspace_store_resolution_error(
            &project.project_id,
            &project.label,
            &repository_path,
            &error,
        ) {
            return error.to_string();
        }
        match error {
            cairn_vcs::CoordinateResolutionError::Repository(diagnostic) if is_default => {
                diagnostic
            }
            error => map_coordinate_error(error, &requested).to_string(),
        }
    })?;
    let default_commit_id =
        resolve_default_for_read(orch, &repository_path, &project.default_branch, &commit_id).await;
    Ok(BranchResolution {
        project_id: project.project_id,
        repository_path,
        object_repository_path: project_path,
        rev,
        commit_id,
        default_commit_id,
        default_branch: project.default_branch,
    })
}

pub async fn capture_for_run(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    branch: &str,
) -> Result<CapturedRevision, RevisionCaptureError> {
    let revision = resolve_typed_revision(orch, RevisionScope::Caller(request), branch)
        .await
        .map_err(RevisionCaptureError::Resolution)?;
    let store = run_revision_store(orch, &revision.project_path);
    capture_revision(orch, revision, store, CapturePurpose::Run).await
}

async fn project_context_for_request(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<ProjectBranchContext, String> {
    let run = run_context::lookup_run(&orch.db.local, request).await?;
    project_context_by_id(orch, &run.project_id).await
}

async fn project_context_by_id(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<ProjectBranchContext, String> {
    project_context_by_id_in_db(&orch.db.local, &orch.config_dir, project_id).await
}

pub(crate) async fn project_context_by_id_in_db(
    db: &cairn_core_base::storage::LocalDb,
    home: &Path,
    project_id: &str,
) -> Result<ProjectBranchContext, String> {
    let owned_id = project_id.to_string();
    let (repo_path, stored_default, name, key) = db
        .read(move |conn| {
            let project_id = owned_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT repo_path, default_branch, name, key FROM projects WHERE id = ?1 LIMIT 1",
                        params![project_id.as_str()],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Err(cairn_core_base::storage::DbError::Row(format!(
                        "No project found with id '{project_id}'"
                    )));
                };
                Ok((row.opt_text(0)?, row.opt_text(1)?, row.text(2)?, row.text(3)?))
            })
        })
        .await
        .map_err(|e| e.to_string())?;
    let repo_path = repo_path.filter(|path| !path.trim().is_empty());
    let source = match repo_path {
        Some(_) => Some(
            crate::config::project_source_context::ProjectSourceContext::load_in(
                db, home, project_id,
            )
            .await?,
        ),
        None => None,
    };
    let default_branch = crate::config::project_settings::effective_default_branch(
        source.as_ref().map(|context| context.source()).as_ref(),
        stored_default.as_deref(),
    );
    Ok(ProjectBranchContext {
        project_id: project_id.to_string(),
        label: format!("{name} ({key})"),
        project_path: repo_path.map(PathBuf::from),
        default_branch,
    })
}

async fn resolve_node_uri(
    orch: &Orchestrator,
    value: &str,
) -> Result<Option<JobBranchContext>, String> {
    let Some(resource) = parse_uri(value) else {
        return Ok(None);
    };
    match resource {
        CairnResource::Node {
            project,
            number,
            exec_seq,
            node_id,
        } => job_by_node_uri(orch, &project, number, exec_seq, &node_id, None)
            .await
            .map(Some),
        CairnResource::Task {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => job_by_node_uri(orch, &project, number, exec_seq, &node_id, Some(&task_name))
            .await
            .map(Some),
        _ => Ok(None),
    }
}

async fn job_by_node_uri(
    orch: &Orchestrator,
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: Option<&str>,
) -> Result<JobBranchContext, String> {
    let project = cairn_uri::canonical_project(project);
    let node_id = node_id.to_string();
    let task_name = task_name.map(ToOwned::to_owned);
    orch.db
        .local
        .read(move |conn| {
            let project = project.clone();
            let node_id = node_id.clone();
            let task_name = task_name.clone();
            Box::pin(async move {
                let mut rows = if let Some(task_name) = task_name {
                    let job_id = cairn_core_base::jobs::queries::job_id_for_node_coordinate_conn(
                        conn,
                        &project,
                        number,
                        exec_seq,
                        &node_id,
                        Some(&task_name),
                    )
                    .await?
                    .unwrap_or_default();
                    conn.query(
                        "SELECT branch, project_id, id FROM jobs WHERE id = ?1",
                        params![job_id.as_str()],
                    )
                    .await?
                } else {
                    conn.query(
                        "SELECT j.branch, p.id, j.id
                         FROM jobs j
                         JOIN issues i ON j.issue_id = i.id
                         JOIN projects p ON i.project_id = p.id
                         JOIN executions e ON j.execution_id = e.id
                         WHERE p.key = ?1
                           AND i.number = ?2
                           AND e.seq = ?3
                           AND j.parent_job_id IS NULL
                           AND j.uri_segment = ?4
                         ORDER BY j.created_at DESC
                         LIMIT 1",
                        params![project.as_str(), number, exec_seq, node_id.as_str()],
                    )
                    .await?
                };
                rows.next()
                    .await?
                    .map(|row| job_context_from_row(&row))
                    .transpose()?
                    .ok_or_else(|| {
                        cairn_core_base::storage::DbError::Row(format!(
                            "No job found for branch node URI '{project}/{number}/{exec_seq}/{node_id}'"
                        ))
                    })
            })
        })
        .await
        .map_err(|e| e.to_string())
}

fn job_context_from_row(
    row: &cairn_db::turso::Row,
) -> cairn_core_base::storage::DbResult<JobBranchContext> {
    Ok(JobBranchContext {
        branch: row.opt_text(0)?,
        project_id: row.text(1)?,
        job_id: row.text(2)?,
    })
}

#[cfg(test)]
mod tests {
    use super::{
        map_own_coordinate_error, publication_authority_in, resolve_job_rev,
        BranchRefResolutionError, PublicationAuthority, RetirementCause,
    };

    #[test]
    fn a_conflicting_capture_says_who_was_told() {
        use crate::orchestrator::base_advance::preparation::{
            BaseConflict, ConflictRecord, PreparationRefusal,
        };
        use crate::orchestrator::conflict_wake::{NoticeDelivery, OwnerNotice};
        let refusal = |owner_notice: Option<OwnerNotice>| {
            super::RevisionCaptureError::Preparation {
                branch: "agent/b".into(),
                refusal: Box::new(PreparationRefusal::Conflict(Box::new(BaseConflict {
                    branch: "agent/b".into(),
                    head: "e19aaa2f9b5487122fb1".into(),
                    base_branch: "main".into(),
                    base_commit: "43a201093337308ff876".into(),
                    paths: vec!["src-tauri/os/cairn-workspace-hack/Cargo.toml".into()],
                    record: ConflictRecord::CheckEvidence {
                        intent_id: "intent".into(),
                        owner_notice,
                    },
                }))),
            }
            .to_string()
        };
        let delivered = refusal(Some(OwnerNotice {
            delivery: NoticeDelivery::Delivered,
            reason: None,
        }));
        assert!(
            delivered.contains("The branch's owner has received a waking conflict notice"),
            "{delivered}"
        );
        assert!(!delivered.contains("nobody was woken"), "{delivered}");
        assert!(
            delivered.contains("(conflicting paths: src-tauri/os/cairn-workspace-hack/Cargo.toml)"),
            "{delivered}"
        );
        let untold = refusal(None);
        assert!(untold.contains("Nobody was told"), "{untold}");
    }

    async fn authority_db(
        issue_status: &str,
        job_status: &str,
    ) -> cairn_core_base::storage::LocalDb {
        let db = cairn_core_base::storage::migrated_test_db("publication-authority.db").await;
        db.execute_script(format!(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('p-1', 'w', 'Proj', 'proj', '/tmp/proj', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('issue-1', 'p-1', 7, 'Issue', '{issue_status}', 'idle', 'none', 1, 1);
            INSERT INTO jobs(id, project_id, issue_id, node_name, status, branch, created_at, updated_at)
             VALUES('job-1', 'p-1', 'issue-1', 'builder', '{job_status}', 'agent/proj-7-builder-0', 1, 1);
            "
        ))
        .await
        .unwrap();
        db
    }

    #[tokio::test]
    async fn a_resolved_issue_retires_the_branch_with_its_resolution_as_cause() {
        for (status, job_status, cause) in [
            ("merged", "cancelled", RetirementCause::IssueMerged),
            ("closed", "running", RetirementCause::IssueClosed),
        ] {
            let db = authority_db(status, job_status).await;
            let PublicationAuthority::Retired(retired) =
                publication_authority_in(&db, "job-1", None, Some("agent/proj-7-builder-0")).await
            else {
                panic!("{status}/{job_status}: expected the branch to be retired");
            };
            assert_eq!(retired.cause, cause, "{status}/{job_status}");
            assert_eq!(retired.issue.as_deref(), Some("proj/7"));
        }
    }

    #[tokio::test]
    async fn a_recorded_landing_retires_only_its_issue_generation() {
        let db = authority_db("active", "running").await;
        db.execute_script(
            "INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch,
                status, opened_at, updated_at, issue_resolution_generation)
             SELECT 'mr-landed', 'job-1', 'p-1', 'issue-1', 'Landed',
                    'agent/proj-7-builder-0', 'main', 'merged', 1, 1, resolution_generation
               FROM issues WHERE id = 'issue-1';"
                .to_string(),
        )
        .await
        .unwrap();
        assert!(matches!(
            publication_authority_in(&db, "job-1", None, None).await,
            PublicationAuthority::Retired(retired) if retired.cause == RetirementCause::IssueMerged
        ));
        db.execute(
            "UPDATE issues SET resolution_generation = resolution_generation + 1 WHERE id = 'issue-1'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            publication_authority_in(&db, "job-1", None, None).await,
            PublicationAuthority::Authorized
        );
    }

    #[tokio::test]
    async fn a_cancelled_job_on_an_open_issue_is_refused() {
        let db = authority_db("active", "cancelled").await;
        let PublicationAuthority::Retired(retired) =
            publication_authority_in(&db, "job-1", None, Some("agent/proj-7-builder-0")).await
        else {
            panic!("a cancelled job must not publish");
        };
        assert_eq!(retired.cause, RetirementCause::JobCancelled);
    }

    #[tokio::test]
    async fn an_unknown_job_is_not_refused() {
        let db = authority_db("active", "running").await;
        assert_eq!(
            publication_authority_in(&db, "job-missing", None, Some("main")).await,
            PublicationAuthority::Authorized
        );
    }

    #[test]
    fn pure_branch_read_resolution_never_repairs_names() {
        let source = include_str!("branch.rs");
        for (start, end) in [
            (
                "pub async fn resolve_current_for_read(",
                "pub async fn current_base_branch(",
            ),
            (
                "async fn resolve_default_for_read(",
                "pub(crate) enum RevisionAuthority {",
            ),
            (
                "async fn resolve_read_in_project(",
                "pub async fn capture_for_run(",
            ),
        ] {
            let body = source
                .split_once(start)
                .unwrap()
                .1
                .split_once(end)
                .unwrap()
                .0;
            assert!(
                body.contains("cairn_vcs::resolve_coordinate(")
                    || body.contains("read_default_base("),
                "{start}"
            );
            for forbidden in [
                "resolve_coordinate_repairing_conflicts(",
                "acquire_jj_store_lock(",
                "repair_conflicted_branch_name(",
                "coordinate_repository(",
                "ensure_store_initialized(",
                "reconcile_siblings",
            ] {
                assert!(!body.contains(forbidden), "{start} gained {forbidden}");
            }
        }
    }

    #[test]
    fn timeout_and_cooldown_refusals_are_preparation_outcomes_not_verdicts() {
        use crate::orchestrator::base_advance::preparation::PreparationRefusal;
        for refusal in [
            PreparationRefusal::TimedOut {
                head: "h".repeat(40),
                base_branch: "main".into(),
                base_commit: "b".repeat(40),
                budget: std::time::Duration::from_secs(30),
                blocker: None,
            },
            PreparationRefusal::Cooldown {
                fingerprint: "tip:destination".into(),
                retry_at: 1_793_926_013,
            },
        ] {
            let error = super::RevisionCaptureError::Preparation {
                branch: "agent/x".into(),
                refusal: Box::new(refusal),
            };
            assert!(error.base_conflict().is_none());
        }
    }

    #[test]
    fn capturing_delivers_nothing_itself() {
        let source = include_str!("branch.rs");
        for start in [
            "pub(crate) async fn capture_revision(",
            "pub async fn capture_for_run(",
        ] {
            let body = source
                .split_once(start)
                .unwrap()
                .1
                .split_once("\n}\n")
                .unwrap()
                .0;
            for forbidden in [
                "queue_system",
                "attention",
                "Steer",
                "Interrupt",
                "record_conflict_session",
            ] {
                assert!(!body.contains(forbidden), "{start} reaches {forbidden}");
            }
        }
    }

    fn absent(coordinate: &str) -> cairn_vcs::CoordinateResolutionError {
        cairn_vcs::CoordinateResolutionError::Absent {
            coordinate: coordinate.to_string(),
            diagnostic: format!("Revision `{coordinate}` doesn't exist"),
        }
    }

    #[test]
    fn an_absent_own_branch_is_a_lost_branch_not_an_unresolvable_ref() {
        let branch = "agent/cairn-4897-builder-0";
        assert_eq!(
            map_own_coordinate_error(absent(branch), branch, Some(branch)),
            BranchRefResolutionError::OwnBranchLost {
                branch: branch.to_string()
            }
        );
    }

    #[test]
    fn an_absent_base_stays_an_unresolvable_ref() {
        let base = "agent/cairn-1-coordinator-0";
        assert!(matches!(
            map_own_coordinate_error(absent(base), base, None),
            BranchRefResolutionError::Unresolvable { .. }
        ));
        assert!(matches!(
            map_own_coordinate_error(absent(base), base, Some("agent/cairn-1-builder-0")),
            BranchRefResolutionError::Unresolvable { .. }
        ));
    }

    #[test]
    fn an_unsettled_store_names_the_commit_id_workaround() {
        let branch = "agent/cairn-9167-builder-0";
        let split = || cairn_vcs::CoordinateResolutionError::Unsettled {
            heads: vec!["aa11".into(), "bb22".into()],
        };
        let error = map_own_coordinate_error(split(), branch, Some(branch));
        assert!(
            matches!(
                &error,
                BranchRefResolutionError::UnsettledStore { own_head: None, .. }
            ),
            "{error:?}"
        );
        let unknown = error.to_string();
        assert!(
            unknown.contains("2 operation histories (aa11, bb22)"),
            "{unknown}"
        );
        assert!(unknown.contains("retrying will not help"), "{unknown}");
        assert!(unknown.contains("cairn:~/diff"), "{unknown}");
        assert!(unknown.contains("cairn://bug"), "{unknown}");

        let mut error = map_own_coordinate_error(split(), branch, Some(branch));
        if let BranchRefResolutionError::UnsettledStore { own_head, .. } = &mut error {
            *own_head = Some("0123abcd".into());
        }
        let known = error.to_string();
        assert!(known.contains("branch:\"0123abcd\""), "{known}");
        assert!(!known.contains("cairn:~/diff"), "{known}");
    }

    #[test]
    fn job_rev_prefers_its_own_branch() {
        assert_eq!(
            resolve_job_rev(
                Some("agent/cairn-1-builder-1".into()),
                Some("agent/cairn-1-coordinator-0".into()),
                "main"
            ),
            "agent/cairn-1-builder-1"
        );
    }

    #[test]
    fn branchless_job_falls_back_to_its_base_branch() {
        assert_eq!(
            resolve_job_rev(None, Some("agent/cairn-1-coordinator-0".into()), "main"),
            "agent/cairn-1-coordinator-0"
        );
    }

    #[test]
    fn branchless_job_with_no_base_falls_back_to_the_project_default() {
        assert_eq!(resolve_job_rev(None, None, "trunk"), "trunk");
    }
}
