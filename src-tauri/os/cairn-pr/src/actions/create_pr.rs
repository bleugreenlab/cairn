use cairn_core::internal::orchestrator::base_advance::{
    publish_managed_branch_head_typed, ManagedPublicationError,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

use cairn_core_base::merge_requests::context::{
    db_error, query_mr_context_for_create_pr_artifact_job,
};

async fn update_merge_request_title_body(
    db: &LocalDb,
    mr_id: &str,
    title: &str,
    body: Option<&str>,
    now: i64,
) -> Result<(), String> {
    let mr_id = mr_id.to_string();
    let title = title.to_string();
    let body = body.map(ToOwned::to_owned);
    db.write(|conn| {
        let mr_id = mr_id.clone();
        let title = title.clone();
        let body = body.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE merge_requests
                 SET title = ?1, body = ?2, updated_at = ?3
                 WHERE id = ?4",
                params![title.as_str(), body.as_deref(), now, mr_id.as_str()],
            )
            .await?;
            let _ = cairn_db::stored_status::notifications::pr_row_summarized(conn, &mr_id).await?;
            Ok(())
        })
    })
    .await
    .map_err(|e| db_error("Failed to update merge request title/body", e))
}

async fn edit_github_pr_title_body(
    repo_path: &str,
    pr_number: i32,
    title: &str,
    body: Option<&str>,
) -> Result<(), String> {
    let checkout = std::path::Path::new(repo_path);
    let output = cairn_core::github::cli::OriginRepo::of_checkout(checkout)?
        .pr_edit_prose(checkout, i64::from(pr_number), title, body.unwrap_or(""))
        .output()
        .map_err(|e| format!("Failed to run gh pr edit: {e}"))?;
    if output.status.success() {
        return Ok(());
    }
    Err(format!(
        "Failed to update GitHub PR #{pr_number}: {}",
        String::from_utf8_lossy(&output.stderr)
    ))
}

async fn source_branch_for_merge_request(db: &LocalDb, mr_id: &str) -> Result<String, String> {
    db.query_text(
        "SELECT source_branch FROM merge_requests WHERE id = ?1",
        (mr_id.to_string(),),
    )
    .await
    .map_err(|error| format!("Failed to resolve merge request source branch: {error}"))?
    .filter(|branch| !branch.trim().is_empty())
    .ok_or_else(|| format!("merge request {mr_id} has no source branch to publish"))
}

async fn publish_merge_request_branch(
    orch: &Orchestrator,
    repo_path: &str,
    mr_id: &str,
) -> Result<(String, Option<String>), String> {
    let branch = source_branch_for_merge_request(&orch.db.local, mr_id).await?;
    let store =
        cairn_core_base::jj::project_store_dir(&orch.config_dir, std::path::Path::new(repo_path));
    let head = cairn_core::internal::orchestrator::base_advance::publish_managed_branch_from_host(
        orch, &store, &branch,
    )
    .await
    .map_err(|error| format!("could not publish `{branch}`: {error}"))?;
    Ok((branch, head))
}

fn publish_failure_remedy(error: &str) -> &'static str {
    if error.contains("stale publication recovery refused") {
        "GitHub holds a copy of this branch whose history this branch does not share, so Cairn \
         will not overwrite it. A person needs to decide which history the pull request should \
         carry."
    } else {
        "The pull request still shows its previous head. Patch this artifact with \
         action:\"publish\" again once the cause above is cleared."
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sealed {
    Merged,
    Closed,
}

impl Sealed {
    fn of(status: Option<&str>, github_state: Option<&str>) -> Option<Self> {
        let github = github_state.map(str::to_ascii_lowercase);
        if status == Some("merged") || github.as_deref() == Some("merged") {
            Some(Self::Merged)
        } else if status == Some("closed") || github.as_deref() == Some("closed") {
            Some(Self::Closed)
        } else {
            None
        }
    }

    fn from_state(state: &cairn_core::models::PrState) -> Option<Self> {
        match state {
            cairn_core::models::PrState::Merged => Some(Self::Merged),
            cairn_core::models::PrState::Closed => Some(Self::Closed),
            cairn_core::models::PrState::Open | cairn_core::models::PrState::Unpublished => None,
        }
    }
}

pub(super) async fn recorded_seal(db: &LocalDb, mr_id: &str) -> Result<Option<Sealed>, String> {
    db.query_opt(
        "SELECT status, github_state FROM merge_requests WHERE id = ?1",
        (mr_id.to_string(),),
        |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
    )
    .await
    .map_err(|error| db_error("Failed to read the merge request's state", error))
    .map(|row| row.and_then(|(status, github)| Sealed::of(status.as_deref(), github.as_deref())))
}

pub(super) fn issue_uri_of(node_uri: &str) -> Option<String> {
    let rest = node_uri.strip_prefix("cairn://p/")?;
    let mut parts = rest.splitn(3, '/');
    let (key, number) = (parts.next()?, parts.next()?);
    (!key.is_empty() && !number.is_empty() && number.bytes().all(|b| b.is_ascii_digit()))
        .then(|| format!("cairn://p/{key}/{number}"))
}

pub use cairn_core_base::merge_requests::artifact_sync::{
    DeferredPrSync, DeferredPrSyncOutcome, GatedAct, DEFERRED_PR_SYNC_PENDING,
};

pub(crate) fn sealed_refusal(
    node_uri: Option<&str>,
    pr_number: Option<i32>,
    sealed: Sealed,
    act: GatedAct,
) -> String {
    let subject = match pr_number {
        Some(number) => format!("PR #{number}"),
        None => "change".to_string(),
    };
    let outcome = match sealed {
        Sealed::Merged => "merged",
        Sealed::Closed => "closed without merging",
    };
    let issue = node_uri.and_then(|uri| Some((uri, issue_uri_of(uri)?)));
    let (executions, continuity) = match issue {
        Some((node, issue)) => (format!("{issue}/executions"), node.to_string()),
        None => (
            "cairn://p/PROJECT/NUMBER/executions".to_string(),
            "<this node's URI>".to_string(),
        ),
    };
    let consequence = act.consequence();
    format!(
        "This node's {subject} {outcome}. Follow-up work goes in a new execution on this issue \
         (`{executions}` with `continuity`), or a new issue. {consequence}\n\
         e.g. write({{changes:[{{target:\"{executions}\",mode:\"append\",payload:{{continuity:\"{continuity}\"}}}}]}})"
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrGate {
    Writable,
    Unreachable(cairn_core::github::reachability::ForgeUnreachable),
}

pub async fn ensure_pr_artifact_writable(
    orch: &Orchestrator,
    job_id: &str,
    live: bool,
    act: GatedAct,
) -> Result<PrGate, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let owned_job_id = job_id.to_string();
    let Some(mr) = db
        .read(|conn| {
            let job_id = owned_job_id.clone();
            Box::pin(
                async move { query_mr_context_for_create_pr_artifact_job(conn, &job_id).await },
            )
        })
        .await
        .map_err(|e| db_error("Failed to resolve merge request", e))?
    else {
        return Ok(PrGate::Writable);
    };
    if let Some(sealed) = recorded_seal(&db, &mr.mr_id).await? {
        return Err(refusal_for_job(&db, job_id, mr.github_pr_number, sealed, act).await);
    }
    let Some(pr_number) = mr.github_pr_number.filter(|_| live && !mr.is_local) else {
        return Ok(PrGate::Writable);
    };
    // WHY: the read uses the GitHub App; a missing installation is refused here,
    // not parked as a forge wait.
    let owner = cairn_core::github::credentials::get_owner_repo_for_pr(&mr.pr_url, &mr.repo_path)
        .map(|(owner, _)| owner)
        .map_err(|error| unconfirmed_refusal(pr_number, Unconfirmed::UnknownOwner(error), act))?;
    if let Err(detail) =
        cairn_core::security::broker::github::installation_authority(&orch.db.local, &owner).await
    {
        return Err(unconfirmed_refusal(
            pr_number,
            Unconfirmed::NotInstalled { owner, detail },
            act,
        ));
    }
    // WHY: the snapshot records any merge or close it observes, and the refusal below
    // depends on that write.
    let snapshot = match crate::actions::refresh::pr_snapshot_for_job(
        orch,
        &mr.job_id,
        Some(std::time::Instant::now()),
    )
    .await
    {
        Ok(snapshot) => snapshot,
        Err(error) => {
            let unreachable = cairn_core::github::reachability::ForgeUnreachable::find_in(&error);
            if let (Some(unreachable), GatedAct::NewVersion | GatedAct::ProseSync) =
                (unreachable, act)
            {
                return Ok(PrGate::Unreachable(unreachable));
            }
            return Err(unconfirmed_refusal(
                pr_number,
                Unconfirmed::Unanswered(error),
                act,
            ));
        }
    };
    match Sealed::from_state(&snapshot.cache.state) {
        Some(sealed) => Err(refusal_for_job(&db, job_id, Some(pr_number), sealed, act).await),
        None => Ok(PrGate::Writable),
    }
}

enum Unconfirmed {
    UnknownOwner(String),
    NotInstalled { owner: String, detail: String },
    Unanswered(String),
}

fn unconfirmed_refusal(pr_number: i32, cause: Unconfirmed, act: GatedAct) -> String {
    let consequence = act.consequence();
    if let Unconfirmed::Unanswered(error) = &cause {
        if let Some(unreachable) =
            cairn_core::github::reachability::ForgeUnreachable::find_in(error)
        {
            return format!(
                "{} Could not confirm PR #{pr_number} is still open. {consequence}\nRemedy: retry \
                 once GitHub answers. Acting on a pull request that may have merged is refused.",
                unreachable.sentence()
            );
        }
    }
    let (cause, remedy) = match cause {
        Unconfirmed::UnknownOwner(error) => (
            format!("its repository owner could not be resolved ({error})"),
            "check the pull request URL bound to this node's merge request, then retry."
                .to_string(),
        ),
        Unconfirmed::NotInstalled { owner, detail } => (
            format!("no GitHub App installation for {owner} ({detail})"),
            format!(
                "install Cairn's GitHub App on {owner} (connect the app first if none is), then \
                 retry. The edit runs through `gh`, but whether the pull request is still open \
                 is read through the app."
            ),
        ),
        Unconfirmed::Unanswered(error) => (
            format!("GitHub did not answer the read ({error})"),
            "retry once GitHub answers. The write is refused rather than risk rewriting a pull \
             request that may have merged."
                .to_string(),
        ),
    };
    format!(
        "Could not confirm PR #{pr_number} is still open: {cause}. {consequence}\nRemedy: {remedy}"
    )
}

async fn refusal_for_job(
    db: &LocalDb,
    job_id: &str,
    pr_number: Option<i32>,
    sealed: Sealed,
    act: GatedAct,
) -> String {
    let node_uri = cairn_core::messages::delivery::node_uri_for_job(db, job_id).await;
    sealed_refusal(node_uri.as_deref(), pr_number, sealed, act)
}

struct RefreshedAfterPublish<'a> {
    summary: String,
    heads: &'a crate::publication::HeadComparison,
}

fn publish_outcome_message(
    branch: &str,
    origin_tip: Option<&str>,
    refreshed: Result<RefreshedAfterPublish<'_>, String>,
) -> String {
    use crate::publication::HeadComparison;

    let short = |commit: &str| commit.chars().take(12).collect::<String>();
    let pushed = match origin_tip {
        Some(tip) => format!("Pushed `{branch}`; origin holds {}", short(tip)),
        None => format!("Pushed `{branch}`; origin's tip could not be read back"),
    };
    match refreshed {
        Err(error) => format!(
            "{pushed}, but re-reading the pull request failed: {error}. Whether it shows the \
             pushed head is unknown; patch with action:\"refresh\" to re-read it."
        ),
        Ok(RefreshedAfterPublish {
            heads: HeadComparison::Divergent(divergence),
            ..
        }) => format!(
            "{pushed}. {} The branch may have moved again during the push, or GitHub has not \
             caught up yet; read the artifact again before acting on the pull request's signals.",
            divergence.note(branch)
        ),
        Ok(RefreshedAfterPublish {
            heads: HeadComparison::Unknown,
            summary,
        }) => format!(
            "{pushed}. The re-read of {summary} could not compare its head with the branch, so \
             whether it shows the pushed head is unknown."
        ),
        Ok(RefreshedAfterPublish {
            heads: HeadComparison::Equal(head),
            summary,
        }) => format!(
            "{pushed}, and {summary} holds {}, the branch's current head.",
            short(head)
        ),
    }
}

pub async fn publish_pr_branch_for_job(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<String, String> {
    let barrier = cairn_core::runs::batches::held::job_commit_barrier(orch, job_id).await;
    publish_pr_branch_past_barrier(orch, job_id)
        .await
        .map(|reply| barrier.prefix(reply))
        .map_err(|error| barrier.prefix(error))
}

async fn publish_pr_branch_past_barrier(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<String, String> {
    let mr = crate::actions::try_resolve_mr_context_for_job(&orch.db.local, job_id)
        .await?
        .ok_or_else(|| {
            format!("job {job_id} has no pull request whose branch could be published")
        })?;
    if mr.is_local {
        return Err(
            "this change was opened without a GitHub remote, so there is nothing to publish; it \
             merges through Cairn's store"
                .to_string(),
        );
    }
    if mr.github_pr_number.is_none() {
        return Err(
            "no pull request is bound to this change yet, so there is no pull request head to \
             advance; patch with action:\"refresh\" to bind one that exists"
                .to_string(),
        );
    }
    ensure_pr_artifact_writable(orch, job_id, true, GatedAct::Publish).await?;

    let (branch, _) = publish_merge_request_branch(orch, &mr.repo_path, &mr.mr_id)
        .await
        .map_err(|error| format!("{error}. {}", publish_failure_remedy(&error)))?;

    let origin_tip = cairn_core_base::git::origin_branch_tip(
        &*orch.services.git,
        std::path::Path::new(&mr.repo_path),
        &branch,
    )
    .ok()
    .flatten();
    orch.invalidate_pr_refresh(&mr.job_id, "branch-published");
    let refreshed = crate::actions::refresh::pr_snapshot_for_job(
        orch,
        &mr.job_id,
        Some(std::time::Instant::now()),
    )
    .await;
    Ok(publish_outcome_message(
        &branch,
        origin_tip.as_deref(),
        refreshed
            .as_deref()
            .map(|snapshot| RefreshedAfterPublish {
                summary: cairn_core_base::merge_requests::snapshot::refreshed_summary(
                    &snapshot.cache,
                ),
                heads: &snapshot.heads,
            })
            .map_err(|error| error.to_string()),
    ))
}

#[derive(Debug, Clone, Copy)]
pub struct PublishedBranch<'a> {
    pub branch: &'a str,
    pub head: Option<&'a str>,
}

pub async fn complete_deferred_pr_sync(
    orch: &Orchestrator,
    deferral: &DeferredPrSync,
    published: Option<PublishedBranch<'_>>,
) -> Result<DeferredPrSyncOutcome, String> {
    super::forge_wait::settle_for_write(orch, deferral, published, true).await
}

pub async fn sync_saved_create_pr(
    orch: &Orchestrator,
    saved: &DeferredPrSync,
) -> Result<DeferredPrSyncOutcome, String> {
    super::forge_wait::settle_for_write(orch, saved, None, false).await
}

pub(super) async fn sync_pr_prose(
    orch: &Orchestrator,
    job_id: &str,
    artifact_id: &str,
    title: &str,
    body: Option<&str>,
    published: Option<PublishedBranch<'_>>,
    fence: &super::forge_wait::ClaimFence<'_>,
) -> Result<
    Option<cairn_core_base::merge_requests::submission::SubmitOutcome>,
    ManagedPublicationError,
> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let Some(edited) = edit_pr_prose(orch, &db, job_id, title, body, published, fence).await?
    else {
        return Ok(None);
    };
    let published_head = edited.published_head;
    // WHY: the head this push answered, not a later read of origin, which a concurrent
    // write may have moved.
    let outcome = cairn_core::merge_requests::submission::submit_after_publish(
        orch,
        &db,
        &edited.owner_job_id,
        artifact_id,
        published_head,
    )
    .await;
    Ok(Some(outcome))
}

struct EditedProse {
    owner_job_id: String,
    published_head: cairn_core_base::merge_requests::submission::PublishedHead,
}

async fn edit_pr_prose(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    title: &str,
    body: Option<&str>,
    published: Option<PublishedBranch<'_>>,
    fence: &super::forge_wait::ClaimFence<'_>,
) -> Result<Option<EditedProse>, ManagedPublicationError> {
    let job_id = job_id.to_string();
    let Some(mr_context) = db
        .read(|conn| {
            let job_id = job_id.clone();
            Box::pin(
                async move { query_mr_context_for_create_pr_artifact_job(conn, &job_id).await },
            )
        })
        .await
        .map_err(|e| db_error("Failed to resolve merge request", e))?
    else {
        return Ok(None);
    };
    // WHY: a merge can be recorded between the gate and this edit.
    if let Some(sealed) = recorded_seal(db, &mr_context.mr_id).await? {
        return Err(refusal_for_job(
            db,
            &job_id,
            mr_context.github_pr_number,
            sealed,
            GatedAct::ProseSync,
        )
        .await
        .into());
    }

    let source = source_branch_for_merge_request(db, &mr_context.mr_id).await?;
    let body = crate::action_node::upstream_sync_pr_body(
        orch,
        db,
        &mr_context.project_id,
        mr_context.issue_id.as_deref(),
        std::path::Path::new(&mr_context.repo_path),
        &source,
        body,
    )
    .await?;
    let body = body.as_deref();

    let mut published_head = cairn_core_base::merge_requests::submission::PublishedHead::Local;
    if let Some(pr_number) = mr_context.github_pr_number {
        let already_published = published.filter(|published| published.branch == source);
        fence.check().await?;
        let head = match already_published {
            Some(published) => published.head.map(str::to_string),
            None => {
                let store = cairn_core_base::jj::project_store_dir(
                    &orch.config_dir,
                    std::path::Path::new(&mr_context.repo_path),
                );
                publish_managed_branch_head_typed(
                    orch,
                    &store,
                    &source,
                    cairn_core::internal::orchestrator::BatchAdmission::None,
                )
                .await?
            }
        };
        published_head = cairn_core_base::merge_requests::submission::PublishedHead::Origin(head);
        fence.check().await?;
        edit_pull_request_prose(
            orch,
            &mr_context.repo_path,
            &mr_context.mr_id,
            pr_number,
            title,
            body,
        )
        .await?;
    }

    let now = chrono::Utc::now().timestamp();
    update_merge_request_title_body(db, &mr_context.mr_id, title, body, now).await?;
    orch.invalidate_pr_refresh(&mr_context.job_id, "pull-request-title-or-body");
    let _ = orch.services.emitter.emit(
        "db-change",
        cairn_core::internal::notify::merge_request_db_change_ids(
            "update",
            Some(&mr_context.mr_id),
            Some(&mr_context.job_id),
            mr_context.issue_id.as_deref(),
            &mr_context.project_id,
            None,
        ),
    );
    Ok(Some(EditedProse {
        owner_job_id: mr_context.job_id,
        published_head,
    }))
}

async fn edit_pull_request_prose(
    orch: &Orchestrator,
    repo_path: &str,
    mr_id: &str,
    pr_number: i32,
    title: &str,
    body: Option<&str>,
) -> Result<(), String> {
    #[cfg(any(test, feature = "test-utils"))]
    let scripted = prose_edit_seam::intercept(orch, repo_path, mr_id, pr_number, title, body).await;
    #[cfg(not(any(test, feature = "test-utils")))]
    let scripted: Option<Result<(), String>> = {
        let _ = (orch, mr_id);
        None
    };
    match scripted {
        Some(result) => result,
        None => edit_github_pr_title_body(repo_path, pr_number, title, body).await,
    }
}

pub(super) async fn restore_pull_request_prose(
    orch: &Orchestrator,
    db: &LocalDb,
    repo_path: &str,
    mr_id: &str,
    pr_number: i32,
    title: &str,
    body: Option<&str>,
) -> Result<(), String> {
    edit_pull_request_prose(orch, repo_path, mr_id, pr_number, title, body).await?;
    update_merge_request_title_body(db, mr_id, title, body, chrono::Utc::now().timestamp()).await
}

#[cfg(any(test, feature = "test-utils"))]
pub mod prose_edit_seam {
    use std::collections::HashMap;
    use std::sync::{Arc, LazyLock, Mutex};

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct ProseEditProbe {
        pub pr_number: i32,
        pub title: String,
        pub body: Option<String>,
        pub store_lock_holder: Option<String>,
        pub branch_reservation_holder: Option<String>,
    }

    type Script = Arc<dyn Fn(&ProseEditProbe) -> Result<(), String> + Send + Sync>;
    type Installed = (Script, Arc<Mutex<Vec<ProseEditProbe>>>);
    static SEAMS: LazyLock<Mutex<HashMap<String, Installed>>> = LazyLock::new(Default::default);

    pub struct ProseEdits {
        repo_path: String,
        probes: Arc<Mutex<Vec<ProseEditProbe>>>,
    }

    impl ProseEdits {
        pub fn probes(&self) -> Vec<ProseEditProbe> {
            self.probes.lock().unwrap().clone()
        }
    }

    impl Drop for ProseEdits {
        fn drop(&mut self) {
            SEAMS.lock().unwrap().remove(&self.repo_path);
        }
    }

    pub fn install(
        repo_path: &std::path::Path,
        script: impl Fn(&ProseEditProbe) -> Result<(), String> + Send + Sync + 'static,
    ) -> ProseEdits {
        let repo_path = repo_path.to_string_lossy().into_owned();
        let probes = Arc::new(Mutex::new(Vec::new()));
        SEAMS
            .lock()
            .unwrap()
            .insert(repo_path.clone(), (Arc::new(script), probes.clone()));
        ProseEdits { repo_path, probes }
    }

    pub(super) async fn intercept(
        orch: &cairn_core::internal::orchestrator::Orchestrator,
        repo_path: &str,
        mr_id: &str,
        pr_number: i32,
        title: &str,
        body: Option<&str>,
    ) -> Option<Result<(), String>> {
        let (script, probes) = SEAMS.lock().unwrap().get(repo_path).cloned()?;
        let store = cairn_core_base::jj::project_store_dir(
            &orch.config_dir,
            std::path::Path::new(repo_path),
        );
        let branch = super::source_branch_for_merge_request(&orch.db.local, mr_id)
            .await
            .unwrap_or_default();
        let probe = ProseEditProbe {
            pr_number,
            title: title.to_string(),
            body: body.map(str::to_string),
            store_lock_holder: orch
                .store_lock_status(&store)
                .and_then(|status| status.holder.map(|(operation, _)| operation)),
            branch_reservation_holder: orch.branch_reservation_holder(&store, &branch),
        };
        probes.lock().unwrap().push(probe.clone());
        Some(script(&probe))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::actions::test_support::{
        migrated_db, seed_remote_open_merge_request, test_orchestrator,
    };
    use cairn_core_base::services::testing::MockGitClient;

    #[tokio::test(flavor = "current_thread")]
    async fn publish_refuses_a_merged_or_closed_pull_request_without_pushing() {
        for (column, value, outcome) in [
            ("status", "closed", "PR #2833 closed without merging"),
            ("github_state", "MERGED", "PR #2833 merged"),
        ] {
            let db = migrated_db().await;
            let repo = tempfile::tempdir().unwrap();
            seed_remote_open_merge_request(&db, "owner-job", &repo.path().to_string_lossy()).await;
            db.execute(
                format!("UPDATE merge_requests SET {column} = ?1 WHERE id = 'mr-remote'"),
                params![value],
            )
            .await
            .unwrap();
            let orch = test_orchestrator(db, MockGitClient::new());

            let error = publish_pr_branch_for_job(&orch, "owner-job")
                .await
                .expect_err("a merged or closed pull request must not be published");
            assert!(
                error.contains(outcome)
                    && error.contains("continuity")
                    && error.contains("The branch was not published."),
                "{column}={value}: {error}"
            );
            assert!(
                !error.contains("could not publish"),
                "{column}={value}: the refusal must precede any push: {error}"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn publish_refuses_an_unbound_change_without_pushing() {
        let db = migrated_db().await;
        let repo = tempfile::tempdir().unwrap();
        seed_remote_open_merge_request(&db, "owner-job", &repo.path().to_string_lossy()).await;
        db.execute(
            "UPDATE merge_requests SET github_pr_number = NULL WHERE id = 'mr-remote'",
            (),
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db, MockGitClient::new());

        publish_pr_branch_for_job(&orch, "owner-job")
            .await
            .expect_err("an unbound change has no pull request head to advance");
    }
}
