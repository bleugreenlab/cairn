use std::collections::HashMap;
use std::path::{Path, PathBuf};

use cairn_common::ids;
use cairn_db::turso::params;

use cairn_core::github::cli::OriginRepo;
use cairn_core::internal::execution::actions::{extract_pr_details, find_implementation_context};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::merge_requests::port::PrOpened;
use cairn_core::models::ActionRun;
use cairn_core_base::services::GitClient;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

pub async fn handle_pr_node(
    orch: &Orchestrator,
    action_run: &ActionRun,
    inputs: HashMap<String, serde_json::Value>,
) -> Result<PrOpened, String> {
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, &action_run.execution_id)
        .await?;
    let implementation = find_implementation_context(orch, action_run).await?;
    let (title, body) = extract_pr_details(&inputs, orch, action_run).await?;

    let producing_job_id = action_run
        .parent_job_id
        .as_deref()
        .ok_or("PR action run has no parent_job_id for merge_request ownership")?;
    let opened = orch
        .pr()
        .open_pr_for_job(
            orch,
            &db,
            producing_job_id,
            &action_run.project_id,
            action_run.issue_id.as_deref(),
            &implementation.branch,
            implementation.base_branch.as_deref(),
            &title,
            body.as_deref(),
        )
        .await?;
    cairn_workflow::ports::fire_pr_node_port(
        &db,
        &action_run.execution_id,
        &action_run.recipe_node_id,
        "open",
    )
    .await?;
    Ok(opened)
}

#[derive(Clone)]
struct PrVcs {
    gh_cwd: PathBuf,
    jj: cairn_core_base::jj::JjEnv,
    branch: String,
    config_dir: PathBuf,
}

impl PrVcs {
    fn resolve(orch: &Orchestrator, repo_path: &str, branch: &str) -> Self {
        Self {
            gh_cwd: PathBuf::from(repo_path),
            jj: cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir),
            branch: branch.to_string(),
            config_dir: orch.config_dir.clone(),
        }
    }

    fn has_remote(&self) -> bool {
        cairn_core_base::git::has_remote(&self.gh_cwd)
    }

    async fn publish(&self, orch: &Orchestrator) -> Result<Option<String>, String> {
        let store = cairn_core_base::jj::project_store_dir(&self.config_dir, &self.gh_cwd);
        cairn_core::internal::orchestrator::base_advance::publish_managed_branch_from_host(
            orch,
            &store,
            &self.branch,
        )
        .await
        .map_err(|error| {
            format!(
                "could not publish `{}` to GitHub, so no pull request was opened: {error}",
                self.branch
            )
        })
    }

    async fn head_sha(&self) -> Result<String, String> {
        let store = cairn_core_base::jj::project_store_dir(&self.config_dir, &self.gh_cwd);
        cairn_vcs::resolve_coordinate(&store, &self.branch)
            .await
            .map_err(|error| error.to_string())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EffectivePrBase {
    branch: String,
    original: Option<String>,
    substituted: bool,
}

async fn project_default_branch(
    db: &LocalDb,
    home: &std::path::Path,
    project_id: &str,
) -> Result<String, String> {
    cairn_core::internal::orchestrator::base_advance::load_project_default_branch(
        db, home, project_id,
    )
    .await?
    .ok_or_else(|| format!("Project {project_id} has no integration default"))
}

async fn resolve_effective_pr_base(
    db: &LocalDb,
    git: &dyn GitClient,
    vcs: &PrVcs,
    project_id: &str,
    has_remote: bool,
    recorded_base: Option<&str>,
) -> Result<EffectivePrBase, String> {
    let default_branch = project_default_branch(db, &vcs.config_dir, project_id).await?;
    let Some(recorded_base) = recorded_base.map(str::trim).filter(|base| !base.is_empty()) else {
        return Ok(EffectivePrBase {
            branch: default_branch,
            original: None,
            substituted: false,
        });
    };

    if recorded_base == "HEAD" || recorded_base.starts_with("origin/") || !has_remote {
        return Ok(EffectivePrBase {
            branch: recorded_base.to_string(),
            original: Some(recorded_base.to_string()),
            substituted: false,
        });
    }

    let store = cairn_core_base::jj::project_store_dir(&vcs.config_dir, vcs.gh_cwd.as_path());
    if cairn_core_base::jj::is_jj_dir(&store) {
        let unknown = |error: String| {
            format!(
                "whether PR base branch `{recorded_base}` still exists is unknown ({error}); the \
                 pull request was not opened against a substitute base"
            )
        };
        let pinned = vcs.jj.pin_settled_read(&store).map_err(unknown)?;
        if cairn_core_base::jj::bookmark_commit_checked(&pinned, &store, recorded_base)
            .map_err(unknown)?
            .is_some()
        {
            return Ok(EffectivePrBase {
                branch: recorded_base.to_string(),
                original: Some(recorded_base.to_string()),
                substituted: false,
            });
        }
    }

    match cairn_core_base::git::live_origin_branch_exists(git, vcs.gh_cwd.as_path(), recorded_base)
    {
        Ok(true) => Ok(EffectivePrBase {
            branch: recorded_base.to_string(),
            original: Some(recorded_base.to_string()),
            substituted: false,
        }),
        Ok(false) => {
            log::warn!(
                "Recorded PR base branch `{}` no longer exists on origin; targeting project default branch `{}` instead.",
                recorded_base,
                default_branch
            );
            Ok(EffectivePrBase {
                branch: default_branch,
                original: Some(recorded_base.to_string()),
                substituted: true,
            })
        }
        Err(error) => Err(format!(
            "Failed to check whether PR base branch `{recorded_base}` exists on origin: {error}"
        )),
    }
}

fn pr_base_substitution_note(original: &str, effective: &str) -> String {
    format!(
        "Note: The recorded base branch `{original}` no longer exists, so Cairn targeted `{effective}` instead."
    )
}

fn pr_body_with_effective_base_note(
    body: Option<&str>,
    effective_base: &EffectivePrBase,
) -> Option<String> {
    if !effective_base.substituted {
        return body.map(ToOwned::to_owned);
    }

    let original = effective_base.original.as_deref()?;
    let note = pr_base_substitution_note(original, &effective_base.branch);
    let body = body.unwrap_or("").trim_end();
    if body.contains(&note) {
        return Some(body.to_string());
    }
    if body.is_empty() {
        Some(note)
    } else {
        Some(format!("{body}\n\n{note}"))
    }
}

async fn fire_pr_open_review(
    orch: &Orchestrator,
    db: &LocalDb,
    vcs: &PrVcs,
    mr_id: &str,
    job_id: &str,
    issue_id: Option<&str>,
    published_head: Option<&str>,
) {
    let store = cairn_core_base::jj::project_store_dir(&vcs.config_dir, &vcs.gh_cwd);
    // WHY: owner commits and replays advance head_sha under this lock; without it a stale read overwrites a newer head.
    let guard = orch
        .acquire_jj_store_lock(
            &store,
            cairn_core::internal::orchestrator::StoreLockClass::Foreground,
            "record opened PR head",
        )
        .await;
    let head_sha = match published_head {
        Some(head) => Ok(head.to_string()),
        None => vcs.head_sha().await,
    };
    if let Ok(head_sha) = head_sha {
        if let Err(e) = set_mr_head_sha(db, mr_id, job_id, &head_sha).await {
            log::warn!(
                "Failed to record merge_request head_sha for {}: {}",
                mr_id,
                e
            );
        }
    }
    drop(guard);
    if let Some(issue_id) = issue_id {
        cairn_core::internal::orchestrator::lifecycle::create_review_push_for_pr_open(
            orch,
            issue_id,
            &vcs.branch,
        )
        .await;
    }
}

pub(crate) async fn upstream_sync_pr_body(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    issue_id: Option<&str>,
    repo: &std::path::Path,
    branch: &str,
    body: Option<&str>,
) -> Result<Option<String>, String> {
    let disclosure = cairn_core::internal::orchestrator::upstream_resolution::disclosure(
        orch, db, project_id, issue_id, repo, branch,
    )
    .await?;
    Ok(match (body, disclosure) {
        (Some(body), Some(disclosure)) => Some(format!("{body}\n\n{disclosure}")),
        (None, Some(disclosure)) => Some(disclosure),
        (body, None) => body.map(str::to_string),
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn open_pr_for_job(
    orch: &Orchestrator,
    db: &LocalDb,
    producing_job_id: &str,
    project_id: &str,
    issue_id: Option<&str>,
    branch_name: &str,
    base_branch: Option<&str>,
    title: &str,
    body: Option<&str>,
) -> Result<PrOpened, String> {
    let repository = cairn_core_base::projects::crud::resolve_project_repository(
        &orch.db,
        project_id,
        &orch.config_dir,
    )
    .await
    .map_err(|error| error.to_string())?;
    let repo_path = repository.local_repo_path.to_string_lossy().into_owned();
    let vcs = PrVcs::resolve(orch, &repo_path, branch_name);
    let has_remote = vcs.has_remote();
    let effective_base = resolve_effective_pr_base(
        db,
        orch.services.git.as_ref(),
        &vcs,
        project_id,
        has_remote,
        base_branch,
    )
    .await?;
    let body = pr_body_with_effective_base_note(body, &effective_base);
    let body = upstream_sync_pr_body(
        orch,
        db,
        project_id,
        issue_id,
        &repository.local_repo_path,
        branch_name,
        body.as_deref(),
    )
    .await?;
    let now = chrono::Utc::now().timestamp() as i32;
    let store =
        cairn_core_base::jj::project_store_dir(&orch.config_dir, &repository.local_repo_path);
    let record = MergeRequestRecord {
        producing_job_id,
        project_id,
        issue_id,
        title,
        body: body.as_deref(),
        source_branch: branch_name,
        declared_base: base_branch,
        target_branch: effective_base.branch.as_str(),
        is_local: !has_remote,
    };

    let identity = PublicationIdentity::from_record(&record);
    let publication = async {
        let existing_github = if has_remote {
            discover_github_pr(&vcs, branch_name).await?
        } else {
            None
        };
        let canonical_known = if let Some((_, url)) = &existing_github {
            db.read(|conn| {
                let identity = identity.clone();
                let url = url.clone();
                Box::pin(
                    async move { canonical_for_url(conn, &identity.record(), &url, None).await },
                )
            })
            .await
            .map_err(|error| error.to_string())?
            .is_some_and(|(_, same_owner)| !same_owner)
        } else {
            false
        };
        let seeded = if canonical_known {
            None
        } else {
            Some(record_merge_request(orch, db, &store, &record, None, None, now).await?)
        };
        if seeded.is_some() {
            orch.invalidate_pr_refresh(producing_job_id, "pull-request-seeded");
            let _ = orch.services.emitter.emit(
                "db-change",
                cairn_core::internal::notify::merge_request_db_change_ids(
                    "insert",
                    None,
                    Some(producing_job_id),
                    issue_id,
                    project_id,
                    None,
                ),
            );
        }
        let published_head;
        let github = if has_remote {
            let (pr_url, pushed) = open_or_update_github_pr(
                orch,
                &vcs,
                branch_name,
                Some(effective_base.branch.as_str()),
                title,
                body.as_deref(),
                existing_github,
                db,
                &identity,
            )
            .await?;
            published_head = pushed;
            let pr_number = pr_url
                .rsplit('/')
                .next()
                .and_then(|value| value.parse::<i32>().ok())
                .ok_or_else(|| format!("Could not parse PR number from URL: {pr_url}"))?;
            Some((pr_url, pr_number))
        } else {
            published_head = vcs.head_sha().await.ok();
            None
        };

        let canonical_id = record_merge_request(
            orch,
            db,
            &store,
            &record,
            seeded.as_deref(),
            github.as_ref().map(|(url, number)| (url.as_str(), *number)),
            chrono::Utc::now().timestamp() as i32,
        )
        .await?;
        Ok::<_, String>((canonical_id, github, published_head))
    }
    .await;
    let (canonical_id, github, published_head) = match publication {
        Ok(id) => id,
        Err(error) => {
            if has_remote {
                if let Err(cleanup) = db
                    .write(|conn| {
                        let identity = identity.clone();
                        Box::pin(async move {
                            retire_unbound_seed(conn, &identity.record(), None).await
                        })
                    })
                    .await
                {
                    log::warn!("Could not retire unbound PR seed: {cleanup}");
                }
            }
            return Err(error);
        }
    };
    if let Some(pr_number) = github.as_ref().map(|(_, number)| *number) {
        let reconciled = reconcile_github_pr_base(
            || merge_request_target(db, &canonical_id),
            |base| edit_github_pr_base(orch, db, project_id, vcs.clone(), pr_number, base),
            &effective_base.branch,
        )
        .await;
        if let Err(error) = reconciled {
            log::warn!(
                "pull request #{pr_number} for `{branch_name}` may present a stale base: {error}"
            );
        }
    }
    fire_pr_open_review(
        orch,
        db,
        &vcs,
        &canonical_id,
        producing_job_id,
        issue_id,
        published_head.as_deref(),
    )
    .await;
    orch.invalidate_pr_refresh(producing_job_id, "pull-request-opened");
    let _ = orch.services.emitter.emit(
        "db-change",
        cairn_core::internal::notify::merge_request_db_change_ids(
            "update",
            None,
            Some(producing_job_id),
            issue_id,
            project_id,
            None,
        ),
    );

    match orch.pr().refresh_pr_for_job(orch, producing_job_id).await {
        Ok(_) => {
            if let Err(error) =
                cairn_core::internal::execution::advancement::recompute_job(orch, producing_job_id)
            {
                log::warn!(
                    "Failed to recompute job {} after PR cache refresh: {}",
                    producing_job_id,
                    error
                );
            }
        }
        Err(error) => log::warn!(
            "Failed to refresh PR cache after creating PR for job {} (PR is open; continuing): {}",
            producing_job_id,
            error
        ),
    }
    if let Some(issue_id) = issue_id {
        orch.wake_for_issue(issue_id).await;
    }

    Ok(PrOpened {
        url: github
            .map(|(url, _)| url)
            .unwrap_or_else(|| format!("local://{branch_name}")),
        published_head,
    })
}

#[allow(clippy::too_many_arguments)]
async fn open_or_update_github_pr(
    orch: &Orchestrator,
    vcs: &PrVcs,
    branch_name: &str,
    base_branch: Option<&str>,
    title: &str,
    body: Option<&str>,
    existing: Option<(i64, String)>,
    db: &LocalDb,
    identity: &PublicationIdentity,
) -> Result<(String, Option<String>), String> {
    log::info!("Creating PR for branch {}", branch_name);
    let pushed = vcs.publish(orch).await?;
    if let Some(base) = base_branch {
        ensure_base_branch_on_origin(orch, db, &identity.project, vcs, base).await?;
    }
    let checkout = vcs.gh_cwd.clone();
    let branch_name = branch_name.to_string();
    let base_branch = base_branch.map(ToString::to_string);
    let create_title = title.to_string();
    let create_body = body.map(ToString::to_string);
    let (pr_url, edit_number) = tokio::task::spawn_blocking(move || {
        let body_str = create_body.as_deref().unwrap_or("");
        let origin = OriginRepo::of_checkout(&checkout)?;
        if let Some((number, url)) = existing {
            return Ok((url, Some(number)));
        }
        let output = origin
            .pr_create(
                &checkout,
                &create_title,
                body_str,
                base_branch.as_deref(),
                &branch_name,
            )
            .output()
            .map_err(|e| format!("Failed to run gh: {}", e))?;

        if output.status.success() {
            let pr_url = String::from_utf8_lossy(&output.stdout).trim().to_string();
            log::info!("Created PR at {}", pr_url);
            return Ok((pr_url, None));
        }

        let stderr = String::from_utf8_lossy(&output.stderr);
        if !(stderr.contains("already exists") || stderr.contains("pull request for")) {
            return Err(format!("gh pr create failed: {}", stderr));
        }

        log::info!(
            "PR already exists for branch {}, updating instead",
            branch_name
        );
        let (number, url) = find_github_pr(&origin, &checkout, &branch_name)?.ok_or_else(|| {
            format!("gh reported a pull request for `{branch_name}` that it cannot find")
        })?;
        Ok((url, Some(number)))
    })
    .await
    .map_err(|error| format!("PR subprocess task failed: {error}"))??;
    if let Some(number) = edit_number {
        db.read(|conn| {
            let identity = identity.clone();
            let url = pr_url.clone();
            Box::pin(async move { canonical_for_url(conn, &identity.record(), &url, None).await })
        })
        .await
        .map_err(|error| error.to_string())?;
        let checkout = vcs.gh_cwd.clone();
        let title = title.to_owned();
        let body = body.unwrap_or_default().to_owned();
        tokio::task::spawn_blocking(move || {
            let origin = OriginRepo::of_checkout(&checkout)?;
            edit_github_pr_prose(&origin, &checkout, number, &title, &body)
        })
        .await
        .map_err(|error| format!("PR edit task failed: {error}"))??;
    }
    Ok((pr_url, pushed))
}

async fn discover_github_pr(vcs: &PrVcs, branch: &str) -> Result<Option<(i64, String)>, String> {
    let checkout = vcs.gh_cwd.clone();
    let branch = branch.to_owned();
    tokio::task::spawn_blocking(move || {
        let origin = OriginRepo::of_checkout(&checkout)?;
        find_github_pr(&origin, &checkout, &branch)
    })
    .await
    .map_err(|error| format!("PR discovery task failed: {error}"))?
}

fn find_github_pr(
    origin: &OriginRepo,
    checkout: &Path,
    branch_name: &str,
) -> Result<Option<(i64, String)>, String> {
    let view_output = origin
        .pr_view_for_head(checkout, branch_name)
        .output()
        .map_err(|e| format!("Failed to run gh pr view: {}", e))?;
    if !view_output.status.success() {
        let view_stderr = String::from_utf8_lossy(&view_output.stderr);
        if view_stderr.contains("no pull requests found") {
            return Ok(None);
        }
        return Err(format!(
            "could not tell whether `{branch_name}` already has a pull request, so none was \
             created: {view_stderr}"
        ));
    }
    let view_json: serde_json::Value = serde_json::from_slice(&view_output.stdout)
        .map_err(|e| format!("Failed to parse PR details: {}", e))?;
    let pr_number = view_json
        .get("number")
        .and_then(|n| n.as_i64())
        .ok_or("Missing PR number in response")?;
    let pr_url = view_json
        .get("url")
        .and_then(|u| u.as_str())
        .ok_or("Missing PR URL in response")?
        .to_string();
    match view_json.get("state").and_then(|s| s.as_str()) {
        Some("OPEN") | None => {}
        Some(state) => {
            return Err(format!(
                "pull request #{pr_number} for `{branch_name}` is {}; Cairn does not open a \
                 replacement for it. Reopen it on GitHub, or ask the issue's filer how to proceed.",
                state.to_lowercase()
            ));
        }
    }
    Ok(Some((pr_number, pr_url)))
}

fn edit_github_pr_prose(
    origin: &OriginRepo,
    checkout: &Path,
    pr_number: i64,
    title: &str,
    body: &str,
) -> Result<(), String> {
    let edit_output = origin
        .pr_edit_prose(checkout, pr_number, title, body)
        .output()
        .map_err(|e| format!("Failed to run gh pr edit: {}", e))?;
    if !edit_output.status.success() {
        let edit_stderr = String::from_utf8_lossy(&edit_output.stderr);
        return Err(format!("Failed to update PR: {}", edit_stderr));
    }
    Ok(())
}

const PR_BASE_RECONCILE_ATTEMPTS: usize = 3;

async fn reconcile_github_pr_base<R, RF, E, EF>(
    mut read_target: R,
    mut edit_base: E,
    requested: &str,
) -> Result<(), String>
where
    R: FnMut() -> RF,
    RF: std::future::Future<Output = Result<String, String>>,
    E: FnMut(String) -> EF,
    EF: std::future::Future<Output = Result<(), String>>,
{
    let mut asked = requested.to_string();
    for _ in 0..PR_BASE_RECONCILE_ATTEMPTS {
        let target = read_target().await?;
        if target == asked {
            return Ok(());
        }
        edit_base(target.clone()).await?;
        asked = target;
    }
    let target = read_target().await?;
    if target == asked {
        Ok(())
    } else {
        Err(format!(
            "the recorded target kept moving while the remote was retargeted (now `{target}`, \
             remote asked for `{asked}`)"
        ))
    }
}

async fn merge_request_target(db: &LocalDb, mr_id: &str) -> Result<String, String> {
    db.query_text(
        "SELECT target_branch FROM merge_requests WHERE id = ?1",
        (mr_id.to_string(),),
    )
    .await
    .map_err(|error| format!("could not read merge request {mr_id}'s target: {error}"))?
    .ok_or_else(|| format!("merge request {mr_id} has no target"))
}

async fn edit_github_pr_base(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    vcs: PrVcs,
    pr_number: i32,
    base: String,
) -> Result<(), String> {
    ensure_base_branch_on_origin(orch, db, project_id, &vcs, &base).await?;
    tokio::task::spawn_blocking(move || {
        let output = OriginRepo::of_checkout(&vcs.gh_cwd)?
            .pr_edit_base(&vcs.gh_cwd, i64::from(pr_number), &base)
            .output()
            .map_err(|e| format!("Failed to run gh pr edit: {e}"))?;
        if output.status.success() {
            Ok(())
        } else {
            Err(format!(
                "gh pr edit --base `{base}` failed: {}",
                String::from_utf8_lossy(&output.stderr)
            ))
        }
    })
    .await
    .map_err(|error| format!("pull request retarget task failed: {error}"))?
}

async fn ensure_base_branch_on_origin(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    vcs: &PrVcs,
    base_branch: &str,
) -> Result<(), String> {
    refuse_upstream_base(base_branch)?;
    let default = project_default_branch(db, &vcs.config_dir, project_id).await?;
    if base_branch == default || base_branch == "HEAD" || base_branch.starts_with("origin/") {
        return Ok(());
    }
    let store = cairn_core_base::jj::project_store_dir(&vcs.config_dir, &vcs.gh_cwd);
    let read_store = store.clone();
    let base = base_branch.to_owned();
    let needed = tokio::task::spawn_blocking(move || base_needs_publication(&read_store, &base))
        .await
        .map_err(|error| format!("pull request base check failed: {error}"))??;
    if !needed {
        return Ok(());
    }
    cairn_core::internal::orchestrator::base_advance::publish_managed_branch_from_host(
        orch,
        &store,
        base_branch,
    )
    .await
    .map(|_| ())
}

fn refuse_upstream_base(base_branch: &str) -> Result<(), String> {
    if base_branch.starts_with("upstream/") || base_branch.ends_with("@upstream") {
        return Err(format!(
            "refusing to publish `{base_branch}` to origin: it names the fork's upstream, \
             which Cairn only reads"
        ));
    }
    Ok(())
}

fn base_needs_publication(store: &Path, branch: &str) -> Result<bool, String> {
    if !cairn_core_base::jj::is_jj_dir(store) {
        return Ok(false);
    }
    let needed = || {
        let state = cairn_core_base::jj::read_local_branch_state(store, branch)?;
        let Some(local) = state.bookmark else {
            return Ok(false);
        };
        let Some(origin) = state.origin else {
            return Ok(true);
        };
        if local == origin {
            return Ok(false);
        }
        let git = cairn_core_base::jj::StoreGit::of(store)?;
        Ok(!git.is_ancestor(&local, &origin)?)
    };
    needed().map_err(|error: String| {
        format!("could not prepare PR base `{branch}` for publication: {error}")
    })
}

pub async fn pr_publish_input_revision(
    orch: &Orchestrator,
    action_run: &ActionRun,
) -> Result<Option<String>, String> {
    use sha2::{Digest, Sha256};
    let Some(parent) = action_run.parent_job_id.as_deref() else {
        return Ok(None);
    };
    let db = cairn_core_base::routing::owning_db_for_action_run(&orch.db, &action_run.id).await?;
    let artifact = db.query_all(
        "SELECT id, version FROM artifacts WHERE job_id = ?1 AND artifact_type = 'create-pr' ORDER BY version DESC, updated_at DESC, id DESC LIMIT 1",
        (parent.to_owned(),),
        |row| Ok((row.text(0)?, row.i64(1)?)),
    ).await.map_err(|e| e.to_string())?.into_iter().next();
    let Some((artifact_id, version)) = artifact else {
        return Ok(None);
    };
    let Ok(implementation) = find_implementation_context(orch, action_run).await else {
        return Ok(None);
    };
    let Ok(head) = cairn_core::internal::execution::cache::resolve_job_logical_head(
        orch,
        &implementation.job_id,
    )
    .await
    else {
        return Ok(None);
    };
    if head.is_empty() || implementation.branch.is_empty() {
        return Ok(None);
    }
    let input = serde_json::json!({
        "artifact": {"id": artifact_id, "version": version},
        "branch": implementation.branch,
        "head": head,
    });
    Ok(Some(format!(
        "{:x}",
        Sha256::digest(input.to_string().as_bytes())
    )))
}

struct MergeRequestRecord<'a> {
    producing_job_id: &'a str,
    project_id: &'a str,
    issue_id: Option<&'a str>,
    title: &'a str,
    body: Option<&'a str>,
    source_branch: &'a str,
    declared_base: Option<&'a str>,
    target_branch: &'a str,
    is_local: bool,
}

fn declared(base: Option<&str>) -> Option<&str> {
    base.map(str::trim).filter(|base| !base.is_empty())
}

async fn record_merge_request(
    orch: &Orchestrator,
    db: &LocalDb,
    store: &Path,
    record: &MergeRequestRecord<'_>,
    seeded: Option<&str>,
    github: Option<(&str, i32)>,
    now: i32,
) -> Result<String, String> {
    let purpose = "pull-request target record";
    let reservation = orch
        .reserve_branches(
            store,
            &[record.source_branch],
            purpose,
            cairn_core::internal::orchestrator::STORE_LOCK_TIMEOUT,
        )
        .await?;
    let guard = cairn_core::internal::orchestrator::acquire_store_lock(
        orch,
        Some(store),
        cairn_core::internal::orchestrator::StoreLockClass::Foreground,
        purpose,
        cairn_core::internal::orchestrator::STORE_LOCK_TIMEOUT,
    )
    .await?
    .expect("a named store always yields a guard");
    write_merge_request_row(db, store, &guard, &reservation, record, seeded, github, now).await
}

#[allow(clippy::too_many_arguments)]
async fn write_merge_request_row(
    db: &LocalDb,
    store: &Path,
    guard: &cairn_core::internal::orchestrator::JjStoreGuard,
    reservation: &cairn_core::internal::orchestrator::BranchReservation,
    record: &MergeRequestRecord<'_>,
    seeded: Option<&str>,
    github: Option<(&str, i32)>,
    now: i32,
) -> Result<String, String> {
    if !guard.covers(store) || !reservation.covers(store, record.source_branch) {
        return Err(format!(
            "merge_request for `{}` must be written under its store guard and source reservation",
            record.source_branch
        ));
    }
    let producing_job_id = record.producing_job_id.to_string();
    let project_id = record.project_id.to_string();
    let issue_id = record.issue_id.map(ToOwned::to_owned);
    let title = record.title.to_string();
    let body = record.body.map(ToOwned::to_owned);
    let source_branch = record.source_branch.to_string();
    let declared_seen = declared(record.declared_base).map(ToOwned::to_owned);
    let resolved_target = record.target_branch.to_string();
    let is_local = i64::from(record.is_local);
    let seeded = seeded.map(ToOwned::to_owned);
    let (github_pr_url, github_pr_number) = github
        .map(|(url, number)| (Some(url.to_string()), Some(number)))
        .unwrap_or((None, None));
    let github_state = github.map(|_| "OPEN".to_string());

    db.write(|conn| {
        let (producing_job_id, project_id, issue_id, title, body, source_branch) = (
            producing_job_id.clone(),
            project_id.clone(),
            issue_id.clone(),
            title.clone(),
            body.clone(),
            source_branch.clone(),
        );
        let (declared_seen, resolved_target, seeded) = (
            declared_seen.clone(),
            resolved_target.clone(),
            seeded.clone(),
        );
        let (github_pr_url, github_state) = (github_pr_url.clone(), github_state.clone());
        Box::pin(async move {
            validate_merge_request_job(conn, &producing_job_id, &project_id, &source_branch)
                .await?;
            let mut rows = conn
                .query(
                    "SELECT base_branch FROM jobs WHERE id = ?1",
                    params![producing_job_id.as_str()],
                )
                .await?;
            let current_declared = match rows.next().await? {
                Some(row) => row.opt_text(0)?,
                None => None,
            };
            let current_declared = declared(current_declared.as_deref()).map(ToOwned::to_owned);
            let moved = current_declared != declared_seen;
            if moved {
                log::warn!(
                    "job {producing_job_id}'s declared base moved from {declared_seen:?} to \
                     {current_declared:?} while its pull request was being opened against \
                     `{resolved_target}`; keeping the re-pointed target"
                );
            }

            let identity = MergeRequestRecord {
                producing_job_id: &producing_job_id,
                project_id: &project_id,
                issue_id: issue_id.as_deref(),
                title: &title,
                body: body.as_deref(),
                source_branch: &source_branch,
                declared_base: declared_seen.as_deref(),
                target_branch: &resolved_target,
                is_local: is_local != 0,
            };
            let canonical = match github_pr_url.as_deref() {
                Some(url) => canonical_for_url(conn, &identity, url, seeded.as_deref())
                    .await?
                    .map(|(id, _)| id),
                None => None,
            };
            let mut existing = match canonical.as_deref().or(seeded.as_deref()) {
                Some(id) => {
                    conn.query(
                        "SELECT id, target_branch, status, github_pr_url FROM merge_requests WHERE id = ?1",
                        params![id],
                    )
                    .await?
                }
                None => {
                    conn.query(
                        "SELECT id, target_branch, status, github_pr_url
                         FROM merge_requests
                         WHERE (job_id = ?1
                            OR job_id IN (
                                SELECT ar.id
                                FROM action_runs ar
                                WHERE ar.parent_job_id = ?1
                            ))
                         ORDER BY CASE WHEN job_id = ?1 THEN 0 ELSE 1 END, updated_at DESC
                         LIMIT 1",
                        params![producing_job_id.as_str()],
                    )
                    .await?
                }
            };
            let mut existing_row = existing.next().await?;
            if existing_row.is_none()
                && is_local != 0
                && runs_on_adopted_branch(conn, &identity).await?
            {
                existing = conn
                    .query(
                        "SELECT id, target_branch, status, github_pr_url FROM merge_requests
                          WHERE project_id = ?1 AND issue_id IS ?2 AND source_branch = ?3
                            AND status = 'open' AND is_local = 1
                          ORDER BY updated_at DESC LIMIT 1",
                        params![
                            project_id.as_str(),
                            issue_id.as_deref(),
                            source_branch.as_str()
                        ],
                    )
                    .await?;
                existing_row = existing.next().await?;
            }
            if let Some(row) = existing_row {
                let existing_id = row.text(0)?;
                let existing_target = row.opt_text(1)?.unwrap_or_else(|| "main".to_string());
                let status = row.text(2)?;
                if status == "merged" && seeded.is_none() {
                    return Err(DbError::internal(format!(
                        "job {producing_job_id}'s pull request already landed (merge request \
                         {existing_id} is merged); a landed record is never reopened, so no new \
                         pull request was opened"
                    )));
                }
                if status == "merged" {
                    if let (Some(bound), Some(returned)) =
                        (row.opt_text(3)?, github_pr_url.as_deref())
                    {
                        if bound != returned {
                            return Err(DbError::internal(format!(
                                "landed merge request {existing_id} is bound to {bound}, not {returned}"
                            )));
                        }
                    }
                    conn.execute(
                        "UPDATE merge_requests
                         SET github_pr_number = COALESCE(github_pr_number, ?1),
                             github_pr_url = COALESCE(github_pr_url, ?2),
                             updated_at = ?3
                         WHERE id = ?4",
                        params![
                            github_pr_number,
                            github_pr_url.as_deref(),
                            now,
                            existing_id.as_str()
                        ],
                    )
                    .await?;
                    return Ok(existing_id);
                }
                let target_branch = if moved {
                    existing_target.as_str()
                } else {
                    resolved_target.as_str()
                };
                if canonical.is_some() {
                    retire_unbound_seed(conn, &identity, Some(&existing_id)).await?;
                }
                // WHY: each open runs this twice (seed, then result), so assignment would let the seed erase an earlier open's binding.
                conn.execute(
                    "UPDATE merge_requests
                     SET job_id = ?1,
                         title = ?2,
                         body = ?3,
                         source_branch = ?4,
                         target_branch = ?5,
                         status = 'open',
                         github_pr_number = COALESCE(?6, github_pr_number),
                         github_pr_url = COALESCE(?7, github_pr_url),
                         github_state = COALESCE(?8, github_state),
                         is_local = ?9,
                         updated_at = ?10
                     WHERE id = ?11",
                    params![
                        producing_job_id.as_str(),
                        title.as_str(),
                        body.as_deref(),
                        source_branch.as_str(),
                        target_branch,
                        github_pr_number,
                        github_pr_url.as_deref(),
                        github_state.as_deref(),
                        is_local,
                        now,
                        existing_id.as_str()
                    ],
                )
                .await?;
                if status != "open" {
                    conn.on_commit(cairn_db::admission_hint::evidence_changed);
                }
                merge_request_opened_conn(conn, &existing_id, &producing_job_id, i64::from(now))
                    .await?;
                return Ok(existing_id);
            }

            let target_branch = if moved {
                match current_declared {
                    Some(base) => base,
                    None => {
                        let mut rows = conn
                            .query(
                                "SELECT default_branch FROM projects WHERE id = ?1",
                                (project_id.as_str(),),
                            )
                            .await?;
                        rows.next()
                            .await?
                            .and_then(|row| row.opt_text(0).ok().flatten())
                            .unwrap_or_else(|| "main".to_string())
                    }
                }
            } else {
                resolved_target
            };
            let mr_id = ids::mint_child(project_id.as_str());
            conn.execute(
                "INSERT INTO merge_requests(
                    id, job_id, project_id, issue_id, title, body,
                    source_branch, target_branch, status, merge_method, opened_at,
                    updated_at, github_pr_number, github_pr_url, github_state, is_local
                 )
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'open',
                         'squash', ?9, ?10, ?11, ?12, ?13, ?14)",
                params![
                    mr_id.as_str(),
                    producing_job_id.as_str(),
                    project_id.as_str(),
                    issue_id.as_deref(),
                    title.as_str(),
                    body.as_deref(),
                    source_branch.as_str(),
                    target_branch.as_str(),
                    now,
                    now,
                    github_pr_number,
                    github_pr_url.as_deref(),
                    github_state.as_deref(),
                    is_local,
                ],
            )
            .await?;
            merge_request_opened_conn(conn, &mr_id, &producing_job_id, i64::from(now)).await?;
            conn.on_commit(cairn_db::admission_hint::evidence_changed);
            Ok(mr_id)
        })
    })
    .await
    .map_err(|e| format!("Failed to record merge_request: {}", e))
}

#[derive(Clone)]
struct PublicationIdentity {
    job: String,
    project: String,
    issue: Option<String>,
    branch: String,
}

impl PublicationIdentity {
    fn from_record(record: &MergeRequestRecord<'_>) -> Self {
        Self {
            job: record.producing_job_id.into(),
            project: record.project_id.into(),
            issue: record.issue_id.map(str::to_owned),
            branch: record.source_branch.into(),
        }
    }

    fn record(&self) -> MergeRequestRecord<'_> {
        MergeRequestRecord {
            producing_job_id: &self.job,
            project_id: &self.project,
            issue_id: self.issue.as_deref(),
            source_branch: &self.branch,
            title: "",
            body: None,
            declared_base: None,
            target_branch: "",
            is_local: false,
        }
    }
}

async fn canonical_for_url(
    conn: &cairn_core_base::storage::TrackedConnection,
    record: &MergeRequestRecord<'_>,
    url: &str,
    seeded: Option<&str>,
) -> DbResult<Option<(String, bool)>> {
    let mut rows = conn
        .query(
            "SELECT mr.id, COALESCE(ar.parent_job_id, mr.job_id), mr.project_id, mr.issue_id,
                    mr.source_branch, mr.status, mr.is_local
               FROM merge_requests mr LEFT JOIN action_runs ar ON ar.id = mr.job_id
              WHERE mr.github_pr_url = ?1",
            params![url],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let id = row.text(0)?;
    let owner = row.opt_text(1)?;
    let status = row.text(5)?;
    let same_owner = owner.as_deref() == Some(record.producing_job_id);
    let identity_matches = row.text(2)? == record.project_id
        && row.opt_text(3)?.as_deref() == record.issue_id
        && row.text(4)? == record.source_branch
        && (row.opt_i64(6)?.unwrap_or_default() != 0) == record.is_local;
    drop(rows);

    if identity_matches && same_owner && (status != "merged" || seeded == Some(id.as_str())) {
        return Ok(Some((id, true)));
    }
    if identity_matches
        && !record.is_local
        && status == "open"
        && runs_on_adopted_branch(conn, record).await?
    {
        return Ok(Some((id, false)));
    }
    Err(DbError::internal(format!(
        "pull request {url} is already recorded as {id} ({status}) and cannot be reused by job {}",
        record.producing_job_id
    )))
}

async fn runs_on_adopted_branch(
    conn: &cairn_core_base::storage::TrackedConnection,
    record: &MergeRequestRecord<'_>,
) -> DbResult<bool> {
    let mut adopting = conn
        .query(
            "SELECT 1 FROM jobs j JOIN executions e ON e.id = j.execution_id
              WHERE j.id = ?1 AND j.project_id = ?2 AND j.issue_id IS ?3 AND j.branch = ?4
                AND json_extract(e.snapshot, '$.adoptedBranch') = ?4",
            params![
                record.producing_job_id,
                record.project_id,
                record.issue_id,
                record.source_branch
            ],
        )
        .await?;
    Ok(adopting.next().await?.is_some())
}

async fn retire_unbound_seed(
    conn: &cairn_core_base::storage::TrackedConnection,
    record: &MergeRequestRecord<'_>,
    canonical: Option<&str>,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "DELETE FROM merge_requests
          WHERE job_id = ?1 AND project_id = ?2 AND issue_id IS ?3 AND source_branch = ?4
            AND id IS NOT ?5 AND status = 'open' AND is_local = 0
            AND github_pr_url IS NULL AND COALESCE(github_pr_number, 0) = 0 AND head_sha IS NULL
            AND NOT EXISTS (SELECT 1 FROM pr_submissions s WHERE s.merge_request_id = merge_requests.id)
            AND NOT EXISTS (SELECT 1 FROM merge_attempt_events a WHERE a.merge_request_id = merge_requests.id)
            AND NOT EXISTS (SELECT 1 FROM pr_resolution_attributions a WHERE a.merge_request_id = merge_requests.id)
          RETURNING id",
            params![
                record.producing_job_id,
                record.project_id,
                record.issue_id,
                record.source_branch,
                canonical
            ],
        )
        .await?;
    let mut retired = Vec::new();
    while let Some(row) = rows.next().await? {
        retired.push(row.text(0)?);
    }
    drop(rows);
    for id in retired {
        cairn_db::stored_status::executions::pr_seed_retired(
            conn,
            &id,
            record.producing_job_id,
            canonical,
        )
        .await?;
        let _ = cairn_db::stored_status::notifications::pr_seed_retired(conn, &id).await?;
    }
    Ok(())
}

async fn merge_request_opened_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    mr_id: &str,
    job_id: &str,
    now: i64,
) -> Result<(), DbError> {
    use cairn_db::stored_status::notifications as stored;
    let _ = stored::pr_row_opened(conn, mr_id).await?;
    let _ = stored::reviews_closed_for_job(conn, job_id, now).await?;
    Ok(())
}

async fn validate_merge_request_job(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    project_id: &str,
    source_branch: &str,
) -> Result<(), DbError> {
    let mut rows = conn
        .query(
            "SELECT branch FROM jobs WHERE id = ?1 AND project_id = ?2 LIMIT 1",
            params![job_id, project_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Err(DbError::internal(format!(
            "merge_request job_id {job_id} does not reference a persisted job"
        )));
    };
    let branch = row.opt_text(0)?;
    if branch.as_deref() != Some(source_branch) {
        return Err(DbError::internal(format!(
            "merge_request job_id {job_id} has branch {:?}, expected source_branch {source_branch}",
            branch
        )));
    }
    Ok(())
}

async fn set_mr_head_sha(
    db: &LocalDb,
    mr_id: &str,
    job_id: &str,
    head_sha: &str,
) -> Result<(), String> {
    let mr_id = mr_id.to_string();
    let job_id = job_id.to_string();
    let head_sha = head_sha.to_string();
    db.write(|conn| {
        let mr_id = mr_id.clone();
        let job_id = job_id.clone();
        let head_sha = head_sha.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE merge_requests SET head_sha = ?1 WHERE id = ?2 AND job_id = ?3 AND status = 'open'",
                params![head_sha.as_str(), mr_id.as_str(), job_id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::internal::execution::actions::testing::{lock_orchestrator, test_db};
    use cairn_core_base::services::{testing::MockGitClient, GitOutput, RealGitClient};
    use std::process::Command as StdCommand;

    #[test]
    fn an_upstream_base_is_never_published() {
        for base in ["upstream/main", "main@upstream"] {
            let refused = refuse_upstream_base(base).unwrap_err();
            assert!(refused.contains("only reads"), "{refused}");
        }
        refuse_upstream_base("main").unwrap();
        refuse_upstream_base("agent/upstream-sync").unwrap();
    }

    const PR_STORE: &str = "/fixture/pr-store";

    fn mr_record<'a>(
        job: &'a str,
        project: &'a str,
        issue: Option<&'a str>,
        declared_base: Option<&'a str>,
        target: &'a str,
    ) -> MergeRequestRecord<'a> {
        MergeRequestRecord {
            producing_job_id: job,
            project_id: project,
            issue_id: issue,
            title: "Title",
            body: Some("Body"),
            source_branch: "agent/p-1-builder",
            declared_base,
            target_branch: target,
            is_local: true,
        }
    }

    async fn write_row(
        db: &LocalDb,
        record: &MergeRequestRecord<'_>,
        seeded: Option<&str>,
        github: Option<(&str, i32)>,
    ) -> Result<String, String> {
        let orch = lock_orchestrator().await;
        let store = Path::new(PR_STORE);
        let reservation = orch
            .reserve_branches(
                store,
                &[record.source_branch],
                "test pull-request open",
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
        let guard = orch
            .acquire_jj_store_lock(
                store,
                cairn_core::internal::orchestrator::StoreLockClass::Foreground,
                "test pull-request open",
            )
            .await;
        write_merge_request_row(db, store, &guard, &reservation, record, seeded, github, 10).await
    }

    async fn seed_child_job(db: &LocalDb) {
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at) VALUES ('p-race','default','P','p','/tmp/p','main',1,1);
             INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-race','p-race',1,'T','active','none',1,1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-race','recipe','i-race','p-race','running',1,1,'{}');
             INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, branch, base_branch, status, uri_segment, node_name, created_at, updated_at) VALUES ('job-race','e-race','builder','i-race','p-race','agent/p-1-builder','agent/parent','complete','builder','Builder',1,1);",
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn adopted_publication_reuses_the_url_and_retires_a_prior_seed() {
        use cairn_core_base::merge_requests::{
            context, testing::seed_pr_node_merge_request_for_artifact_job,
        };
        let db = test_db().await;
        seed_pr_node_merge_request_for_artifact_job(&db).await;
        db.execute_script(
            "UPDATE jobs SET branch = 'agent/p-1-builder' WHERE id = 'builder-job';
             UPDATE merge_requests SET job_id = 'builder-job', is_local = 0,
                    source_branch = 'agent/p-1-builder' WHERE id = 'mr-pr-node';
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, snapshot, started_at, seq, lifecycle)
               SELECT 'repair', recipe_id, issue_id, project_id, status,
                      json_set(snapshot, '$.adoptedBranch', 'agent/p-1-builder'), started_at, 2, 'parallel'
                 FROM executions WHERE id = 'exec-pr-node';
             INSERT INTO jobs (id, execution_id, recipe_node_id, status, issue_id, project_id, branch, created_at, updated_at)
               VALUES ('repair-job', 'repair', 'builder', 'complete', 'issue-pr-node', 'proj-pr-node', 'agent/p-1-builder', 2, 2);",
        ).await.unwrap();
        let _ = db
            .write(|conn| {
                Box::pin(async move {
                    cairn_db::stored_status::executions::pr_opened(conn, "mr-pr-node").await
                })
            })
            .await
            .unwrap();
        let url = "https://g/pr/82";
        db.execute(
            "UPDATE merge_requests SET github_pr_url = ?1, github_pr_number = 82",
            params![url],
        )
        .await
        .unwrap();
        let record = MergeRequestRecord {
            is_local: false,
            title: "Repaired",
            ..mr_record(
                "repair-job",
                "proj-pr-node",
                Some("issue-pr-node"),
                None,
                "main",
            )
        };
        let seed = write_row(&db, &record, None, None).await.unwrap();
        assert_ne!(seed, "mr-pr-node");

        let mismatched = MergeRequestRecord {
            issue_id: None,
            ..record
        };
        assert!(write_row(&db, &mismatched, Some(&seed), Some((url, 82)))
            .await
            .is_err());
        assert_eq!(
            row_text(&db, "mr-pr-node", "job_id").await.as_deref(),
            Some("builder-job")
        );
        for hint in [None, None] {
            assert_eq!(
                write_row(&db, &record, hint, Some((url, 82)))
                    .await
                    .unwrap(),
                "mr-pr-node"
            );
        }
        assert_eq!(
            row_text(&db, "mr-pr-node", "job_id").await.as_deref(),
            Some("repair-job")
        );
        assert_eq!(
            row_text(&db, "mr-pr-node", "title").await.as_deref(),
            Some("Repaired")
        );
        assert_eq!(row_text(&db, &seed, "status").await, None);
        assert_eq!(
            db.query_opt(
                "SELECT COUNT(*) FROM executions WHERE current_pr_id = 'mr-pr-node'",
                (),
                |row| row.i64(0)
            )
            .await
            .unwrap(),
            Some(2),
        );
        assert!(context::resolve_mr_context_for_job(&db, "builder-job")
            .await
            .is_err());
        assert_eq!(
            context::resolve_mr_context_for_job(&db, "repair-job")
                .await
                .unwrap()
                .mr_id,
            "mr-pr-node"
        );
        assert_eq!(
            context::historical_artifact_pr_url(&db, "builder-job")
                .await
                .unwrap()
                .as_deref(),
            Some(url)
        );

        db.execute("UPDATE merge_requests SET status = 'merged'", ())
            .await
            .unwrap();
        assert!(write_row(&db, &record, None, Some((url, 82)))
            .await
            .is_err());
        assert_eq!(
            row_text(&db, "mr-pr-node", "status").await.as_deref(),
            Some("merged")
        );
    }

    async fn repoint_child_to_main(db: &LocalDb) {
        db.execute_script(
            "UPDATE jobs SET base_branch = 'main' WHERE id = 'job-race';
             UPDATE merge_requests SET target_branch = 'main' WHERE job_id = 'job-race';",
        )
        .await
        .unwrap();
    }

    async fn row_text(db: &LocalDb, id: &str, column: &str) -> Option<String> {
        db.query_opt(
            format!("SELECT {column} FROM merge_requests WHERE id = ?1"),
            params![id],
            |row| row.opt_text(0),
        )
        .await
        .unwrap()
        .flatten()
    }

    #[tokio::test]
    async fn post_network_write_keeps_a_target_repointed_during_the_open() {
        let db = test_db().await;
        seed_child_job(&db).await;
        let stale = mr_record(
            "job-race",
            "p-race",
            Some("i-race"),
            Some("agent/parent"),
            "agent/parent",
        );
        let seeded = write_row(&db, &stale, None, None).await.unwrap();
        assert_eq!(
            row_text(&db, &seeded, "target_branch").await.as_deref(),
            Some("agent/parent")
        );

        repoint_child_to_main(&db).await;
        let recorded = write_row(&db, &stale, Some(&seeded), Some(("https://g/pr/7", 7)))
            .await
            .unwrap();

        assert_eq!(recorded, seeded);
        assert_eq!(
            row_text(&db, &seeded, "target_branch").await.as_deref(),
            Some("main")
        );
        assert_eq!(
            row_text(&db, &seeded, "github_pr_url").await.as_deref(),
            Some("https://g/pr/7")
        );
    }

    #[tokio::test]
    async fn seed_after_a_repoint_targets_the_current_declared_base() {
        let db = test_db().await;
        seed_child_job(&db).await;
        db.execute_script(
            "UPDATE jobs SET base_branch = 'agent/grandparent' WHERE id = 'job-race';",
        )
        .await
        .unwrap();
        let stale = mr_record(
            "job-race",
            "p-race",
            Some("i-race"),
            Some("agent/parent"),
            "agent/parent",
        );

        let seeded = write_row(&db, &stale, None, None).await.unwrap();
        assert_eq!(
            row_text(&db, &seeded, "target_branch").await.as_deref(),
            Some("agent/grandparent")
        );
    }

    #[tokio::test]
    async fn a_landed_row_is_never_reopened_or_retargeted() {
        let db = test_db().await;
        seed_child_job(&db).await;
        let open = mr_record(
            "job-race",
            "p-race",
            Some("i-race"),
            Some("agent/parent"),
            "agent/parent",
        );
        let seeded = write_row(&db, &open, None, None).await.unwrap();
        db.execute_script("UPDATE merge_requests SET status = 'merged', github_state = 'MERGED';")
            .await
            .unwrap();

        let changed_target = MergeRequestRecord {
            target_branch: "main",
            ..mr_record(
                "job-race",
                "p-race",
                Some("i-race"),
                Some("agent/parent"),
                "main",
            )
        };
        write_row(
            &db,
            &changed_target,
            Some(&seeded),
            Some(("https://g/pr/8", 8)),
        )
        .await
        .unwrap();
        assert_eq!(
            row_text(&db, &seeded, "status").await.as_deref(),
            Some("merged")
        );
        assert_eq!(
            row_text(&db, &seeded, "github_state").await.as_deref(),
            Some("MERGED")
        );
        assert_eq!(
            row_text(&db, &seeded, "target_branch").await.as_deref(),
            Some("agent/parent")
        );
        assert_eq!(
            row_text(&db, &seeded, "github_pr_url").await.as_deref(),
            Some("https://g/pr/8")
        );

        write_row(&db, &open, None, None).await.unwrap_err();
        assert_eq!(
            row_text(&db, &seeded, "status").await.as_deref(),
            Some("merged")
        );
        assert_eq!(
            row_text(&db, &seeded, "target_branch").await.as_deref(),
            Some("agent/parent")
        );
        assert_eq!(
            db.query_opt("SELECT COUNT(*) FROM merge_requests", (), |row| row.i64(0))
                .await
                .unwrap(),
            Some(1)
        );
    }

    #[tokio::test]
    async fn the_row_write_refuses_witnesses_for_another_branch() {
        let db = test_db().await;
        seed_child_job(&db).await;
        let orch = lock_orchestrator().await;
        let store = Path::new(PR_STORE);
        let reservation = orch
            .reserve_branches(
                store,
                &["agent/other"],
                "test",
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
        let guard = orch
            .acquire_jj_store_lock(
                store,
                cairn_core::internal::orchestrator::StoreLockClass::Foreground,
                "test",
            )
            .await;
        let record = mr_record(
            "job-race",
            "p-race",
            None,
            Some("agent/parent"),
            "agent/parent",
        );

        write_merge_request_row(&db, store, &guard, &reservation, &record, None, None, 10)
            .await
            .unwrap_err();
        assert_eq!(
            db.query_opt("SELECT COUNT(*) FROM merge_requests", (), |row| row.i64(0))
                .await
                .unwrap(),
            Some(0)
        );
    }

    #[tokio::test]
    async fn the_record_waits_for_a_landing_that_holds_the_source_reservation() {
        let db = std::sync::Arc::new(test_db().await);
        seed_child_job(&db).await;
        let orch = std::sync::Arc::new(lock_orchestrator().await);
        let store = Path::new(PR_STORE);
        let landing = orch
            .reserve_branches(
                store,
                &["agent/p-1-builder", "agent/parent"],
                "test landing",
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();

        let open = {
            let (db, orch) = (db.clone(), orch.clone());
            cairn_common::task::spawn(async move {
                let record = mr_record(
                    "job-race",
                    "p-race",
                    Some("i-race"),
                    Some("agent/parent"),
                    "agent/parent",
                );
                record_merge_request(&orch, &db, Path::new(PR_STORE), &record, None, None, 10).await
            })
        };
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(
            !open.is_finished(),
            "the open must wait for the landing's reservation"
        );
        assert_eq!(
            db.query_opt("SELECT COUNT(*) FROM merge_requests", (), |row| row.i64(0))
                .await
                .unwrap(),
            Some(0)
        );
        drop(landing);

        tokio::time::timeout(std::time::Duration::from_secs(10), open)
            .await
            .expect("the open proceeds once the landing releases")
            .unwrap()
            .unwrap();
    }

    async fn reconcile_over(
        targets: &[&str],
        requested: &str,
    ) -> (Result<(), String>, Vec<String>) {
        let reads = std::sync::Mutex::new(
            targets
                .iter()
                .map(|target| target.to_string())
                .collect::<Vec<_>>(),
        );
        let edits = std::sync::Mutex::new(Vec::new());
        let result = reconcile_github_pr_base(
            || {
                let mut reads = reads.lock().unwrap();
                let next = if reads.len() > 1 {
                    reads.remove(0)
                } else {
                    reads[0].clone()
                };
                async move { Ok(next) }
            },
            |base| {
                edits.lock().unwrap().push(base);
                async { Ok(()) }
            },
            requested,
        )
        .await;
        (result, edits.into_inner().unwrap())
    }

    #[tokio::test]
    async fn remote_base_untouched_when_the_record_matches_the_request() {
        let (result, edits) = reconcile_over(&["agent/parent"], "agent/parent").await;
        assert!(result.is_ok());
        assert!(edits.is_empty());
    }

    #[tokio::test]
    async fn a_newer_target_is_never_overridden_by_the_stale_one() {
        let (result, edits) = reconcile_over(&["main", "release"], "agent/parent").await;
        assert!(result.is_ok());
        assert_eq!(edits, ["main", "release"]);
    }

    #[tokio::test]
    async fn a_target_that_keeps_moving_is_followed_a_bounded_number_of_times() {
        let (result, edits) = reconcile_over(&["a", "b", "c", "d", "e"], "agent/parent").await;
        assert_eq!(edits.len(), PR_BASE_RECONCILE_ATTEMPTS);
        assert!(result.unwrap_err().contains("kept moving"));
    }

    fn production_fn<'a>(source: &'a str, name: &str) -> &'a str {
        let start = source
            .find(&format!("fn {name}("))
            .unwrap_or_else(|| panic!("{name} exists"));
        let end = start + source[start..].find("\n}\n").expect("a closing brace");
        &source[start..end]
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    #[serial_test::serial(jj)]
    async fn github_pr_creation_and_retargeting_publish_only_bases_origin_lacks() {
        use cairn_core_base::db::DbState;
        use cairn_core_base::jj::{
            self,
            tests::{git, git_stdout, init_project, jj_bin},
        };
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::SearchIndex;
        use std::os::unix::fs::PermissionsExt;
        use std::sync::Arc;

        let Some(bin) = jj_bin() else {
            eprintln!("skipping PR base publication test: no jj");
            return;
        };
        let temp = tempfile::tempdir().unwrap();
        let checkout = temp.path().join("checkout");
        let origin = temp.path().join("github.com/example/project.git");
        std::fs::create_dir_all(&checkout).unwrap();
        std::fs::create_dir_all(&origin).unwrap();
        git(&origin, &["init", "--bare", "-b", "main"]);
        init_project(&checkout);
        let old = git_stdout(&checkout, &["rev-parse", "HEAD"]);
        git(&checkout, &["branch", "release/x"]);
        git(
            &checkout,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );
        git(&checkout, &["push", "origin", "main", "release/x"]);
        let home = temp.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        let jj = jj::environment(&bin, &home);
        let store = jj::project_store_dir(&home, &checkout);
        jj::ensure_project_store(&jj, &store, &checkout).unwrap();
        for branch in ["main", "release/x"] {
            jj::declare_origin_authority(&store, branch).unwrap();
        }

        git(&checkout, &["switch", "-c", "origin-advance"]);
        git(
            &checkout,
            &["commit", "--allow-empty", "-m", "advance both remote bases"],
        );
        let advanced = git_stdout(&checkout, &["rev-parse", "HEAD"]);
        git(
            &checkout,
            &["push", "origin", "HEAD:main", "HEAD:release/x"],
        );
        for branch in ["main", "release/x"] {
            jj::import_git_with_remote_authority(&jj, &store, branch).unwrap();
            let state = jj::read_local_branch_state(&store, branch).unwrap();
            assert_eq!(state.bookmark.as_deref(), Some(old.as_str()), "{branch}");
            assert_eq!(state.origin.as_deref(), Some(advanced.as_str()), "{branch}");
        }

        let source = "agent/example-1-builder";
        git(&checkout, &["switch", "-c", source, &old]);
        git(&checkout, &["commit", "--allow-empty", "-m", "PR head"]);
        let source_head = git_stdout(&checkout, &["rev-parse", "HEAD"]);
        git(&checkout, &["push", "origin", source]);
        jj::import_git(&jj, &store).unwrap();

        let db = Arc::new(test_db().await);
        let repo = checkout.to_str().unwrap().replace('\'', "''");
        db.execute_script(format!(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('p-release', 'default', 'Project', 'example', '{repo}', 'release/x', 1, 1);"
        ))
        .await
        .unwrap();
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(
                db.clone(),
                Arc::new(SearchIndex::open_or_create(home.join("search")).unwrap()),
            )),
            Arc::new(TestServicesBuilder::new().build()),
            home,
            cairn_core::surface_testing::surface_ports(),
        )
        .fixture_compute_budgets()
        .jj_binary_path(bin)
        .build();
        let vcs = PrVcs::resolve(&orch, checkout.to_str().unwrap(), source);
        let identity = PublicationIdentity {
            job: "source-job".into(),
            project: "p-release".into(),
            issue: None,
            branch: source.into(),
        };

        let forge = temp.path().join("gh");
        std::fs::write(
            &forge,
            r#"#!/bin/sh
set -eu
operation=$2
if [ -f fail-first-create ] && [ "$operation" = create ]; then
    rm fail-first-create
    printf 'temporary forge failure\n' >&2
    exit 1
fi
while [ "$1" != "--base" ]; do shift; done
base=$2
tip=$(git --git-dir="$(git remote get-url origin)" rev-parse "refs/heads/$base")
printf '%s %s %s\n' "$operation" "$base" "$tip" >> forge.log
printf 'https://github.com/example/project/pull/1\n'
"#,
        )
        .unwrap();
        std::fs::set_permissions(&forge, std::fs::Permissions::from_mode(0o755)).unwrap();
        let _forge = cairn_core::github::cli::testing::serve_origin(&checkout, forge);

        let open = async |base: &str| {
            let (url, _) = open_or_update_github_pr(
                &orch,
                &vcs,
                source,
                Some(base),
                "Example",
                None,
                None,
                &db,
                &identity,
            )
            .await
            .unwrap();
            assert_eq!(url, "https://github.com/example/project/pull/1");
        };
        git(
            &checkout,
            &[
                "symbolic-ref",
                "refs/remotes/origin/HEAD",
                "refs/remotes/origin/main",
            ],
        );
        std::fs::write(checkout.join("fail-first-create"), "").unwrap();
        let error = open_or_update_github_pr(
            &orch,
            &vcs,
            source,
            Some("release/x"),
            "Example",
            None,
            None,
            &db,
            &identity,
        )
        .await
        .unwrap_err();
        assert!(error.contains("temporary forge failure"), "{error}");
        open("release/x").await;
        edit_github_pr_base(&orch, &db, "p-release", vcs.clone(), 1, "release/x".into())
            .await
            .unwrap();
        open("main").await;
        git(
            &checkout,
            &["symbolic-ref", "--delete", "refs/remotes/origin/HEAD"],
        );
        open("release/x").await;
        edit_github_pr_base(&orch, &db, "p-release", vcs.clone(), 1, "release/x".into())
            .await
            .unwrap();

        let error =
            cairn_core::internal::orchestrator::base_advance::publish_managed_branch_from_host(
                &orch,
                &store,
                "release/x",
            )
            .await
            .unwrap_err();
        assert!(error.contains("origin is authoritative"), "{error}");
        assert!(error.contains(&old) && error.contains(&advanced), "{error}");
        for branch in ["main", "release/x"] {
            assert_eq!(git_stdout(&checkout, &["rev-parse", branch]), old);
            assert_eq!(git_stdout(&origin, &["rev-parse", branch]), advanced);
            let state = jj::read_local_branch_state(&store, branch).unwrap();
            assert_eq!(state.bookmark.as_deref(), Some(old.as_str()));
            assert_eq!(state.origin.as_deref(), Some(advanced.as_str()));
        }

        let parent = "agent/example-parent";
        let workspace = temp.path().join("parent");
        jj::add_workspace(&jj, &store, &workspace, parent, "release/x", None).unwrap();
        let seal_parent = |file: &str| {
            std::fs::write(workspace.join(file), file).unwrap();
            jj::seal(&jj, &workspace, file, None).unwrap();
            jj::read_local_branch_state(&store, parent)
                .unwrap()
                .bookmark
                .unwrap()
        };
        let parent_first = seal_parent("first");
        assert!(jj::read_local_branch_state(&store, parent)
            .unwrap()
            .origin
            .is_none());
        open(parent).await;
        let parent_second = seal_parent("second");
        assert_ne!(parent_first, parent_second);
        edit_github_pr_base(&orch, &db, "p-release", vcs.clone(), 1, parent.into())
            .await
            .unwrap();

        db.execute_script(format!(
            "INSERT INTO jobs (id, project_id, status, branch, base_branch, created_at, updated_at)
             VALUES ('parent-job', 'p-release', 'running', '{parent}', 'release/x', 1, 1);"
        ))
        .await
        .unwrap();
        git(&checkout, &["switch", "-c", "further-advance", &advanced]);
        git(
            &checkout,
            &["commit", "--allow-empty", "-m", "base advances again"],
        );
        let further = git_stdout(&checkout, &["rev-parse", "HEAD"]);
        jj::import_git(&jj, &store).unwrap();
        jj.run(
            &store,
            &[
                "rebase",
                "-s",
                &parent_first,
                "-d",
                &further,
                "--ignore-working-copy",
            ],
            "replay the published parent",
        )
        .unwrap();
        let replayed = jj::read_local_branch_state(&store, parent).unwrap();
        let replayed_tip = replayed.bookmark.unwrap();
        assert_eq!(replayed.origin.as_deref(), Some(parent_second.as_str()));
        let store_git = jj::StoreGit::of(&store).unwrap();
        assert!(!store_git
            .is_ancestor(&parent_second, &replayed_tip)
            .unwrap());
        assert!(!store_git
            .is_ancestor(&replayed_tip, &parent_second)
            .unwrap());
        edit_github_pr_base(&orch, &db, "p-release", vcs.clone(), 1, parent.into())
            .await
            .unwrap();

        jj.run(
            &store,
            &[
                "bookmark",
                "set",
                parent,
                "-r",
                &source_head,
                "--allow-backwards",
            ],
            "make the parent diverge",
        )
        .unwrap();
        let error = edit_github_pr_base(&orch, &db, "p-release", vcs, 1, parent.into())
            .await
            .unwrap_err();
        assert!(error.contains("origin has unaccounted commits"), "{error}");
        assert_eq!(git_stdout(&origin, &["rev-parse", parent]), replayed_tip);

        let calls = std::fs::read_to_string(checkout.join("forge.log")).unwrap();
        assert_eq!(
            calls.lines().collect::<Vec<_>>(),
            [
                format!("create release/x {advanced}"),
                format!("edit release/x {advanced}"),
                format!("create main {advanced}"),
                format!("create release/x {advanced}"),
                format!("edit release/x {advanced}"),
                format!("create {parent} {parent_first}"),
                format!("edit {parent} {parent_second}"),
                format!("edit {parent} {replayed_tip}"),
            ]
        );
    }

    #[test]
    fn the_effective_base_reads_a_pinned_view_and_never_guesses() {
        let source = include_str!("action_node.rs");
        let body = production_fn(source, "resolve_effective_pr_base");
        assert!(body.contains(".pin_settled_read(&store)"), "{body}");
        assert!(body.contains("bookmark_commit_checked(&pinned"), "{body}");
        assert!(
            !body.contains("cairn_core_base::jj::bookmark_commit(&vcs.jj"),
            "{body}"
        );
    }

    async fn seed_project_with_default_branch(
        db: &LocalDb,
        project_id: &str,
        default_branch: &str,
    ) {
        let project_id = project_id.to_string();
        let default_branch = default_branch.to_string();
        db.write(|conn| {
            let project_id = project_id.clone();
            let default_branch = default_branch.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at) VALUES (?1, 'default', 'P', 'p', '/tmp/p', ?2, 1, 1)",
                    params![project_id.as_str(), default_branch.as_str()],
                )
                .await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();
    }

    fn test_pr_vcs() -> PrVcs {
        test_pr_vcs_with_repo(Path::new("/tmp/p"))
    }

    fn test_pr_vcs_with_repo(repo: &Path) -> PrVcs {
        PrVcs {
            gh_cwd: repo.to_path_buf(),
            jj: cairn_core_base::jj::environment("jj", Path::new("/tmp/cairn")),
            branch: "agent/p-1-builder".to_string(),
            config_dir: PathBuf::from("/tmp/cairn"),
        }
    }

    fn run_git(repo: &Path, args: &[&str]) {
        let output = StdCommand::new("git")
            .args(args)
            .current_dir(repo)
            .output()
            .unwrap_or_else(|error| panic!("failed to run git {args:?}: {error}"));
        assert!(
            output.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn expect_live_origin_probe(git: &mut MockGitClient, branch: &'static str, exists: bool) {
        let stdout = if exists {
            format!("1111111111111111111111111111111111111111\trefs/heads/{branch}\n")
        } else {
            String::new()
        };
        git.expect_run()
            .withf(move |repo, args| {
                repo == Path::new("/tmp/p")
                    && args
                        == &vec![
                            "ls-remote".to_string(),
                            "--heads".to_string(),
                            "origin".to_string(),
                            format!("refs/heads/{branch}"),
                        ]
            })
            .return_once(move |_, _| {
                Ok(GitOutput {
                    success: true,
                    stdout,
                    stderr: String::new(),
                })
            });
    }

    #[tokio::test]
    async fn resolve_effective_pr_base_keeps_existing_remote_base() {
        let db = test_db().await;
        seed_project_with_default_branch(&db, "p-base-live", "main").await;
        let vcs = test_pr_vcs();
        let mut git = MockGitClient::new();
        expect_live_origin_probe(&mut git, "agent/live-parent", true);

        let effective = resolve_effective_pr_base(
            &db,
            &git,
            &vcs,
            "p-base-live",
            true,
            Some("agent/live-parent"),
        )
        .await
        .unwrap();

        assert_eq!(effective.branch, "agent/live-parent");
        assert_eq!(effective.original.as_deref(), Some("agent/live-parent"));
        assert!(!effective.substituted);
    }

    #[tokio::test]
    async fn resolve_effective_pr_base_falls_back_when_remote_base_missing() {
        let db = test_db().await;
        seed_project_with_default_branch(&db, "p-base-missing", "main").await;
        let vcs = test_pr_vcs();
        let mut git = MockGitClient::new();
        expect_live_origin_probe(&mut git, "agent/deleted-parent", false);

        let effective = resolve_effective_pr_base(
            &db,
            &git,
            &vcs,
            "p-base-missing",
            true,
            Some("agent/deleted-parent"),
        )
        .await
        .unwrap();

        assert_eq!(effective.branch, "main");
        assert_eq!(effective.original.as_deref(), Some("agent/deleted-parent"));
        assert!(effective.substituted);
    }

    #[tokio::test]
    async fn resolve_effective_pr_base_keeps_local_only_recorded_base_without_note() {
        let db = test_db().await;
        seed_project_with_default_branch(&db, "p-local", "main").await;
        let vcs = test_pr_vcs();
        let git = MockGitClient::new();

        let effective = resolve_effective_pr_base(
            &db,
            &git,
            &vcs,
            "p-local",
            false,
            Some("agent/local-parent"),
        )
        .await
        .unwrap();

        assert_eq!(effective.branch, "agent/local-parent");
        assert_eq!(effective.original.as_deref(), Some("agent/local-parent"));
        assert!(!effective.substituted);
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial_test::serial(jj)]
    async fn resolve_effective_pr_base_keeps_unpushed_store_bookmark() {
        use std::path::Path;

        use cairn_core_base::jj::tests::jj_bin;
        fn git(repo: &Path, args: &[&str]) {
            let ok = cairn_core::internal::env::git()
                .args(args)
                .current_dir(repo)
                .output()
                .map(|o| o.status.success())
                .unwrap_or(false);
            assert!(ok, "git {args:?} failed");
        }

        let Some(bin) = jj_bin() else {
            eprintln!(
                "skipping resolve_effective_pr_base_keeps_unpushed_store_bookmark: jj not resolvable"
            );
            return;
        };

        let temp = tempfile::tempdir().unwrap();
        let config_dir = temp.path().join("config");
        std::fs::create_dir_all(&config_dir).unwrap();

        let project_repo = temp.path().join("project");
        std::fs::create_dir_all(&project_repo).unwrap();
        git(&project_repo, &["init", "-q", "-b", "main"]);
        git(&project_repo, &["config", "user.email", "a@b.c"]);
        git(&project_repo, &["config", "user.name", "tester"]);
        std::fs::write(project_repo.join("README.md"), "base\n").unwrap();
        git(&project_repo, &["add", "-A"]);
        git(&project_repo, &["commit", "-qm", "init"]);

        let jj = cairn_core_base::jj::environment(&bin, &config_dir);
        let store_dir = cairn_core_base::jj::project_store_dir(&config_dir, &project_repo);
        cairn_core_base::jj::ensure_project_store(&jj, &store_dir, &project_repo).unwrap();
        let ws_path = temp.path().join("wt");
        cairn_core_base::jj::add_workspace(
            &jj,
            &store_dir,
            &ws_path,
            "agent/coord-integration",
            "main",
            None,
        )
        .unwrap();

        let db = test_db().await;
        seed_project_with_default_branch(&db, "p-store", "main").await;
        let vcs = PrVcs {
            gh_cwd: project_repo.clone(),
            jj: cairn_core_base::jj::environment(&bin, &config_dir),
            branch: "agent/coord-integration".to_string(),
            config_dir: config_dir.clone(),
        };
        let git_client = MockGitClient::new();

        let effective = resolve_effective_pr_base(
            &db,
            &git_client,
            &vcs,
            "p-store",
            true,
            Some("agent/coord-integration"),
        )
        .await
        .unwrap();

        assert_eq!(effective.branch, "agent/coord-integration");
        assert_eq!(
            effective.original.as_deref(),
            Some("agent/coord-integration")
        );
        assert!(!effective.substituted);
    }

    #[tokio::test]
    async fn resolve_effective_pr_base_uses_live_origin_not_local_tracking_ref() {
        let temp = tempfile::tempdir().unwrap();
        let origin = temp.path().join("origin.git");
        let source = temp.path().join("source");
        let checkout = temp.path().join("checkout");
        std::fs::create_dir(&source).unwrap();

        run_git(
            temp.path(),
            &["init", "-b", "main", "--bare", origin.to_str().unwrap()],
        );
        run_git(&source, &["init", "-b", "main"]);
        run_git(&source, &["config", "user.email", "agent@example.com"]);
        run_git(&source, &["config", "user.name", "Cairn Agent"]);
        std::fs::write(source.join("README.md"), "base\n").unwrap();
        run_git(&source, &["add", "README.md"]);
        run_git(&source, &["commit", "-m", "base"]);
        run_git(
            &source,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );
        run_git(&source, &["push", "origin", "main"]);
        run_git(&source, &["checkout", "-b", "agent/live-parent"]);
        std::fs::write(source.join("README.md"), "base\nlive parent\n").unwrap();
        run_git(&source, &["commit", "-am", "live parent"]);
        run_git(&source, &["push", "origin", "agent/live-parent"]);
        run_git(
            temp.path(),
            &[
                "clone",
                "--single-branch",
                "--branch",
                "main",
                origin.to_str().unwrap(),
                checkout.to_str().unwrap(),
            ],
        );

        let local_tracking = StdCommand::new("git")
            .args([
                "rev-parse",
                "--verify",
                "refs/remotes/origin/agent/live-parent",
            ])
            .current_dir(&checkout)
            .output()
            .unwrap();
        assert!(
            !local_tracking.status.success(),
            "test setup should leave the live branch absent from local tracking refs"
        );

        let db = test_db().await;
        seed_project_with_default_branch(&db, "p-live-origin", "main").await;
        let vcs = test_pr_vcs_with_repo(&checkout);
        let git = RealGitClient;

        let effective = resolve_effective_pr_base(
            &db,
            &git,
            &vcs,
            "p-live-origin",
            true,
            Some("agent/live-parent"),
        )
        .await
        .unwrap();

        assert_eq!(effective.branch, "agent/live-parent");
        assert!(!effective.substituted);
    }

    #[tokio::test]
    async fn upsert_merge_request_persists_inherited_integration_target() {
        let db = test_db().await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at) VALUES ('p-int','default','P','p','/tmp/p','main',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-int','p-int',1,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-int','recipe','i-int','p-int','running',1,1,'{}')", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, branch, status, uri_segment, node_name, created_at, updated_at) VALUES ('job-int','e-int','builder','i-int','p-int','agent/p-1-builder','complete','builder','Builder',1,1)", ()).await?;
                Ok::<_, DbError>(())
            })
        }).await.unwrap();

        write_row(
            &db,
            &mr_record(
                "job-int",
                "p-int",
                Some("i-int"),
                None,
                "agent/coord-integration",
            ),
            None,
            None,
        )
        .await
        .unwrap();

        let stored = db
            .query_text(
                "SELECT target_branch FROM merge_requests WHERE job_id = 'job-int' LIMIT 1",
                (),
            )
            .await
            .unwrap()
            .expect("merge_request row exists");
        assert_eq!(stored, "agent/coord-integration");
    }

    #[tokio::test]
    async fn upsert_merge_request_rejects_dangling_job_id() {
        let db = test_db().await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at) VALUES ('p-missing','default','P','p','/tmp/p','main',1,1);",
        )
        .await
        .unwrap();

        write_row(
            &db,
            &mr_record("not-a-job", "p-missing", None, None, "main"),
            None,
            None,
        )
        .await
        .expect_err("dangling merge_request job_id must fail closed");
    }

    #[tokio::test]
    async fn upsert_merge_request_relinks_existing_dangling_open_row() {
        let db = test_db().await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at) VALUES ('p-relink','default','P','p','/tmp/p','main',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-relink','p-relink',1,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-relink','recipe','i-relink','p-relink','running',1,1,'{}')", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, branch, status, uri_segment, node_name, created_at, updated_at) VALUES ('job-relink','e-relink','builder','i-relink','p-relink','agent/p-1-builder','complete','builder','Builder',1,1)", ()).await?;
                conn.execute("INSERT INTO action_runs(id, execution_id, recipe_node_id, action_config_id, issue_id, project_id, status, parent_job_id, created_at) VALUES ('pr-action-run','e-relink','pr','builtin:pr','i-relink','p-relink','blocked','job-relink',1)", ()).await?;
                conn.execute("INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at) VALUES ('mr-relink','pr-action-run','p-relink','i-relink','Old','agent/p-1-builder','main','open',1,1)", ()).await?;
                Ok::<_, DbError>(())
            })
        }).await.unwrap();

        write_row(
            &db,
            &MergeRequestRecord {
                title: "New",
                body: None,
                ..mr_record("job-relink", "p-relink", Some("i-relink"), None, "main")
            },
            None,
            None,
        )
        .await
        .unwrap();

        assert_eq!(
            db.query_text(
                "SELECT job_id FROM merge_requests WHERE id = 'mr-relink'",
                ()
            )
            .await
            .unwrap()
            .unwrap(),
            "job-relink"
        );
        assert_eq!(
            db.query_text(
                "SELECT title FROM merge_requests WHERE id = 'mr-relink'",
                ()
            )
            .await
            .unwrap()
            .unwrap(),
            "New"
        );
        let count = db
            .query_opt("SELECT COUNT(*) FROM merge_requests", (), |row| row.i64(0))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(count, 1);
    }
}
