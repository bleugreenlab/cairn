//! Sync an edited `create-pr` artifact's prose into the PR it already produced.

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

use cairn_core::merge_requests::context::{db_error, query_mr_context_for_create_pr_artifact_job};

/// Update the local merge-request prose cache after a create-pr artifact edit
/// has become the PR's source of truth.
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

/// The branch a merge-request row publishes from.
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

/// Resolve the branch a merge request publishes from and push it through the
/// recovering wrapper every managed push uses. Returns the branch published
/// and the head origin holds for it after the push (`None` without an
/// origin); the error names the branch.
async fn publish_merge_request_branch(
    orch: &Orchestrator,
    repo_path: &str,
    mr_id: &str,
) -> Result<(String, Option<String>), String> {
    let branch = source_branch_for_merge_request(&orch.db.local, mr_id).await?;
    let store = cairn_core::internal::jj::project_store_dir(
        &orch.config_dir,
        std::path::Path::new(repo_path),
    );
    let head = cairn_core::internal::orchestrator::base_advance::publish_managed_branch_from_host(
        orch, &store, &branch,
    )
    .await
    .map_err(|error| format!("could not publish `{branch}`: {error}"))?;
    Ok((branch, head))
}

/// Publish the branch behind an already-open PR before its prose is re-synced.
///
/// Re-writing a `create-pr` artifact is the sanctioned trigger for publishing a
/// builder's branch, and the affordance docs tell agents so. Without this the
/// artifact edit moved only the PR's title and body: a builder that pushed
/// review fixes and re-saved its artifact left the PR presenting the pre-fix
/// tree as its reviewable, mergeable version, and a coordinator merging on first
/// sight of the artifact ships code the review already invalidated.
///
/// Fails closed. This is external state other people and agents act on, so
/// "could not publish" must not be reported as a completed sync. Answers the
/// head origin holds after the push.
async fn publish_branch_for_artifact_sync(
    orch: &Orchestrator,
    repo_path: &str,
    mr_id: &str,
) -> Result<Option<String>, String> {
    publish_merge_request_branch(orch, repo_path, mr_id)
        .await
        .map(|(_, head)| head)
        .map_err(|error| {
            format!(
                "Failed to publish before syncing the create-pr artifact: {error}. The pull \
                 request still presents its previous head, so the artifact was not synced."
            )
        })
}

/// What a failed `action:"publish"` leaves to do. A convergence refusal means
/// origin holds history this branch does not share, which Cairn will not
/// overwrite on its own; anything else is a cause the reply has just named.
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

/// How a node's pull request was resolved. A resolved pull request's create-pr
/// artifact is sealed: it is the record of what merged (or closed), so nothing
/// writes a new version of it or pushes its prose or branch again. A reopened
/// pull request stays sealed; its follow-up is a new execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sealed {
    Merged,
    Closed,
}

impl Sealed {
    /// The seal a row's recorded status and last-fetched GitHub state imply.
    /// Either side saying merged is a merge; GitHub can merge a pull request
    /// the row recorded closed.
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

/// The merge request's recorded lifecycle, read before anything is written,
/// pushed or edited.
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

/// `cairn://p/KEY/N` for a node URI `cairn://p/KEY/N/EXEC/NODE`.
pub(super) fn issue_uri_of(node_uri: &str) -> Option<String> {
    let rest = node_uri.strip_prefix("cairn://p/")?;
    let mut parts = rest.splitn(3, '/');
    let (key, number) = (parts.next()?, parts.next()?);
    (!key.is_empty() && !number.is_empty() && number.bytes().all(|b| b.is_ascii_digit()))
        .then(|| format!("cairn://p/{key}/{number}"))
}

pub use cairn_core::merge_requests::artifact_sync::{
    DeferredPrSync, DeferredPrSyncOutcome, GatedAct, DEFERRED_PR_SYNC_PENDING,
};

/// The one refusal of a write to a sealed create-pr artifact. It names the
/// route a follow-up takes, because a second pull request from the node whose
/// pull request already resolved is exactly what the seal exists to stop.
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

/// What [`ensure_pr_artifact_writable`] established, when it did not refuse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrGate {
    /// Nothing stands in the way: there is no pull request yet, it is local,
    /// only the record was asked and calls it open, or GitHub confirmed it open.
    Writable,
    /// GitHub could not be reached, so whether the pull request is still open
    /// is unknown. Only a local act gets this answer; the caller stores and
    /// holds publication ([`super::forge_wait`]) instead of publishing.
    Unreachable(cairn_core::github::reachability::ForgeUnreachable),
}

/// The one gate on every write of a create-pr artifact: a new version, a
/// publish of its branch, or a sync of its prose into the pull request.
///
/// The recorded state answers first and costs no network call. A pull request
/// the record calls open is then read live from GitHub when `live` is set,
/// unconditionally: `github_fetched_at` dates the last fetch that changed
/// something, not the last look, so no stored timestamp can say the record is
/// fresh. A read GitHub answered with a merge or close refuses, because a
/// stale "open" is how a merged pull request's record came to be rewritten.
/// A read that never reached GitHub refuses only an act on GitHub; a local act
/// is told [`PrGate::Unreachable`]. `live` is unset only where network I/O must
/// not run (under a store lock); the deferred sync re-gates live.
///
/// A job with no merge request yet is writable: its first pull request has not
/// opened. `act` is what the caller was about to do, which a refusal says did
/// not happen.
pub async fn ensure_pr_artifact_writable(
    orch: &Orchestrator,
    job_id: &str,
    live: bool,
    act: GatedAct,
) -> Result<PrGate, String> {
    let db = cairn_core::execution::routing::owning_db_for_job(&orch.db, job_id)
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
    // The live read goes through the GitHub App even though the prose edit runs
    // through `gh`. A missing installation is fixed in GitHub's settings, where
    // retrying does nothing, so it is told apart before the read is attempted.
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
    // The snapshot's own observation of a merge or close records it, so the
    // refusal below and the row agree.
    let snapshot = match crate::actions::refresh::pr_snapshot_for_job(
        orch,
        &mr.job_id,
        Some(std::time::Instant::now()),
    )
    .await
    {
        Ok(snapshot) => snapshot,
        Err(error) => {
            // Where the two cases part. Storing a version, or syncing one
            // already stored, changes nothing on GitHub until it is published,
            // so a read that never reached GitHub lets it store and hold its
            // publication; the forge settlement publishes it only once GitHub
            // confirms the pull request open, and never over a merged or
            // closed one. Publishing the branch acts on GitHub at once and
            // stays refused, as does `action:"merge"`, whose landing refuses
            // on its own when the pull request's state cannot be read.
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

/// Why a pull request the record calls open could not be confirmed open. Each
/// cause carries its own remedy, because the gate fails closed on all of them.
enum Unconfirmed {
    /// The pull request's URL named no repository owner.
    UnknownOwner(String),
    /// No GitHub App installation covers the owner, so there is no credential
    /// to read the pull request with.
    NotInstalled { owner: String, detail: String },
    /// The read was attempted and GitHub did not answer it.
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

/// [`sealed_refusal`] addressed from the node `job_id` belongs to.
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

/// What a live re-read after the push establishes about the pull request.
struct RefreshedAfterPublish<'a> {
    summary: String,
    /// The refresh's own comparison of the PR head with the branch head. It is
    /// `Unknown` for a pull request no longer open, and whenever the comparison
    /// could not run.
    heads: &'a crate::publication::HeadComparison,
}

/// The reply to a successful push. It claims the pull request holds the
/// branch only when the refresh's comparison found the heads `Equal`; otherwise
/// it says what the push did and keeps the divergence, or the uncertainty, the
/// refresh found. The branch can move again between the push and the re-read
/// (a seal, a base advance), so the pushed commit is named from origin, not
/// from the bookmark.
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

/// `action:"publish"` on a PR artifact: publish the branch behind the job's
/// OPEN pull request at its current head, then re-read the pull request and
/// report what it verifiably holds.
///
/// This is the lever an agent reaches for when the artifact warns that the pull
/// request holds an older head than the branch, instead of committing again to
/// force a push. The publish self-heals a stale or untracked origin copy of the
/// branch that shares its history, and refuses one that does not.
///
/// Refused without pushing unless the pull request is bound and open, both as
/// recorded and as GitHub reports it live ([`ensure_pr_artifact_writable`]):
/// publishing the branch of a merged or closed pull request could recreate a
/// remote branch removed on purpose.
///
/// A commit barrier first: commits earlier batches sealed on the branch but
/// could not publish are republished, so the push carries them.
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

    let origin_tip = cairn_core::internal::git::origin_branch_tip(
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
                summary: cairn_core::merge_requests::snapshot::refreshed_summary(&snapshot.cache),
                heads: &snapshot.heads,
            })
            .map_err(|error| error.to_string()),
    ))
}

/// Sync an edited `create-pr` artifact into the already-open PR it produced:
/// publish the branch, then update the prose.
///
/// A builder can rewrite its `create-pr` artifact after a PR node/action has
/// opened the live PR. In that case the artifact is the source of truth the
/// reviewer should see — both its *tree* and its prose — so the branch is
/// published to origin first and only then are GitHub and the local
/// `merge_requests` cache updated.
///
/// `artifact_id` is the stored `create-pr` version whose `title` and `body`
/// these are.
pub async fn sync_create_pr_artifact_for_job(
    orch: &Orchestrator,
    job_id: &str,
    artifact_id: &str,
    title: &str,
    body: Option<&str>,
) -> Result<Option<cairn_core::merge_requests::submission::SubmitOutcome>, String> {
    sync_pr_prose(orch, job_id, artifact_id, title, body, None, None)
        .await
        .map(Option::flatten)
}

/// A branch a write already pushed, and the head origin held after its push.
#[derive(Debug, Clone, Copy)]
pub struct PublishedBranch<'a> {
    pub branch: &'a str,
    pub head: Option<&'a str>,
}

/// How many times [`complete_deferred_pr_sync`] re-syncs when a newer artifact
/// version lands while it is editing the pull request.
const DEFERRED_PR_SYNC_ATTEMPTS: usize = 3;

pub(super) async fn latest_artifact_version(
    orch: &Orchestrator,
    job_id: &str,
    output_name: &str,
) -> Result<(String, i32, serde_json::Value), String> {
    let db = cairn_core::execution::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let (job_id, output_name) = (job_id.to_string(), output_name.to_string());
    let row = db
        .read(|conn| {
            let (job_id, output_name) = (job_id.clone(), output_name.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id, version, data FROM artifacts
                          WHERE job_id = ?1 AND output_name = ?2
                          ORDER BY version DESC LIMIT 1",
                        params![job_id.as_str(), output_name.as_str()],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some((row.text(0)?, row.i64(1)? as i32, row.text(2)?))),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|e| db_error("Failed to load the create-pr artifact", e))?
        .ok_or_else(|| format!("job {job_id} has no `{output_name}` artifact to sync"))?;
    let data = serde_json::from_str(&row.2)
        .map_err(|error| format!("the stored create-pr artifact does not parse: {error}"))?;
    Ok((row.0, row.1, data))
}

/// Sync a deferred create-pr artifact into its pull request. Runs with no store
/// lock or branch reservation held. `published` is a branch the write already
/// pushed after releasing the lock; it is not pushed again, and the head its
/// push left on origin is the one submitted.
///
/// The pull request always receives the artifact's latest version, and only
/// while the deferred one is still the latest when the sync starts: a newer
/// version is that version's own write to sync. A version that lands during the
/// edit is followed, a bounded number of times, so an older edit never has the
/// last word on the pull request's prose.
///
/// The outcome is the deferred version's own, and once its sync has settled
/// nothing that happens to a newer version replaces it. Following a newer
/// version edits its prose only: that version's write publishes its branch and
/// records its submission, and this write's push is no evidence for it. A
/// newer version that does not reach the pull request is named beside the
/// outcome.
pub async fn complete_deferred_pr_sync(
    orch: &Orchestrator,
    deferral: &DeferredPrSync,
    published: Option<PublishedBranch<'_>>,
) -> Result<DeferredPrSyncOutcome, String> {
    let (id, version, data) =
        latest_artifact_version(orch, &deferral.job_id, &deferral.output_name).await?;
    if id != deferral.artifact_id {
        return Ok(DeferredPrSyncOutcome::Superseded {
            by_version: version,
        });
    }
    // The version was stored under a store lock, where only the recorded
    // state could be checked. GitHub answers before its prose is pushed;
    // a merge seen here restores the record and keeps this version as a
    // post-merge draft.
    if let PrGate::Unreachable(unreachable) =
        ensure_pr_artifact_writable(orch, &deferral.job_id, true, GatedAct::ProseSync).await?
    {
        return hold_deferred(orch, &deferral.job_id, &id, version, &unreachable).await;
    }
    let (title, body) = artifact_prose(&data, version)?;
    let submission = match sync_pr_prose(orch, &deferral.job_id, &id, title, body, published, None)
        .await
    {
        Ok(Some(submission)) => {
            super::forge_wait::clear_prose_hold_through(orch, &deferral.job_id, version).await;
            submission
        }
        Ok(None) => return Ok(DeferredPrSyncOutcome::NoPullRequest),
        Err(error) => {
            return match cairn_core::github::reachability::ForgeUnreachable::from_command_failure(
                &error,
            ) {
                Some(unreachable) => {
                    hold_deferred(orch, &deferral.job_id, &id, version, &unreachable).await
                }
                None => Err(error),
            };
        }
    };
    let unfollowed = follow_newer_versions(orch, deferral, id).await.err();
    Ok(DeferredPrSyncOutcome::Synced {
        submission,
        unfollowed,
    })
}

/// Put on the pull request each `create-pr` version written after `synced_id`
/// while its sync ran, a bounded number of times. Prose only: a newer version's
/// hold, publication and submission are its own write's. The error says why
/// the latest version is not on the pull request.
async fn follow_newer_versions(
    orch: &Orchestrator,
    deferral: &DeferredPrSync,
    mut synced_id: String,
) -> Result<(), String> {
    for _ in 1..DEFERRED_PR_SYNC_ATTEMPTS {
        let (id, version, data) =
            latest_artifact_version(orch, &deferral.job_id, &deferral.output_name).await?;
        if id == synced_id {
            return Ok(());
        }
        let (title, body) = artifact_prose(&data, version)?;
        match edit_pr_prose(orch, &deferral.job_id, title, body, BranchPush::Leave, None).await {
            Ok(Some(_)) => {}
            Ok(None) => {
                return Err(format!(
                    "version {version} did not reach the pull request: it is no longer open"
                ))
            }
            Err(error) => {
                let Some(unreachable) =
                    cairn_core::github::reachability::ForgeUnreachable::from_command_failure(
                        &error,
                    )
                else {
                    return Err(format!(
                        "version {version} did not reach the pull request: {error}; save it again \
                         to sync it"
                    ));
                };
                // Held, it is synced once GitHub answers.
                return super::forge_wait::hold_prose_for_job(
                    orch,
                    &deferral.job_id,
                    &id,
                    version,
                    &unreachable,
                )
                .await
                .map(|_| ())
                .map_err(|hold| {
                    format!(
                        "version {version} did not reach the pull request and was not held: {hold}"
                    )
                });
            }
        }
        synced_id = id;
    }
    let (id, version, _) =
        latest_artifact_version(orch, &deferral.job_id, &deferral.output_name).await?;
    if id == synced_id {
        Ok(())
    } else {
        Err(format!(
            "versions kept landing while the pull request was synced, and version {version} did \
             not reach it; save the artifact again to sync it"
        ))
    }
}

fn artifact_prose(data: &serde_json::Value, version: i32) -> Result<(&str, Option<&str>), String> {
    let title = data
        .get("title")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| format!("create-pr artifact version {version} has no title"))?;
    Ok((title, data.get("body").and_then(serde_json::Value::as_str)))
}

async fn hold_deferred(
    orch: &Orchestrator,
    job_id: &str,
    artifact_id: &str,
    version: i32,
    unreachable: &cairn_core::github::reachability::ForgeUnreachable,
) -> Result<DeferredPrSyncOutcome, String> {
    super::forge_wait::hold_prose_for_job(orch, job_id, artifact_id, version, unreachable)
        .await
        .map(|reply| DeferredPrSyncOutcome::Held { reply })
}

/// Publish the branch behind `job_id`'s pull request and edit its prose to
/// `title` and `body`, the content of `create-pr` version `artifact_id`. The
/// submission it then records cites that version and the head this sync's push
/// (or `published`'s) left on origin.
pub(super) async fn sync_pr_prose(
    orch: &Orchestrator,
    job_id: &str,
    artifact_id: &str,
    title: &str,
    body: Option<&str>,
    published: Option<PublishedBranch<'_>>,
    fence: Option<&super::forge_wait::ClaimFence<'_>>,
) -> Result<Option<Option<cairn_core::merge_requests::submission::SubmitOutcome>>, String> {
    let Some(edited) = edit_pr_prose(
        orch,
        job_id,
        title,
        body,
        BranchPush::Publish(published),
        fence,
    )
    .await?
    else {
        return Ok(None);
    };
    let Some(published_head) = edited.published_head else {
        return Ok(Some(None));
    };
    // The head this sync's push answered becomes the job's submission, never a
    // later read of origin or the bookmark, which a concurrent write may have
    // moved since; and only while `artifact_id` is still the latest version.
    let outcome = cairn_core::merge_requests::submission::submit_after_publish(
        orch,
        &orch.db.local,
        &edited.owner_job_id,
        artifact_id,
        published_head,
    )
    .await;
    Ok(Some(Some(outcome)))
}

/// Whether a prose edit publishes the branch first.
#[derive(Clone, Copy)]
enum BranchPush<'a> {
    /// Push the branch, or take `published`'s push, and report the head it
    /// left on origin.
    Publish(Option<PublishedBranch<'a>>),
    /// Edit the prose only.
    Leave,
}

/// A pull request whose prose was edited.
struct EditedProse {
    /// The job owning the merge request.
    owner_job_id: String,
    /// What the publish left on origin; `None` when the branch was left alone.
    published_head: Option<cairn_core::merge_requests::submission::PublishedHead>,
}

/// Edit the prose of `job_id`'s pull request on GitHub and in its row, after
/// publishing its branch when `push` asks. `None` when the job has no pull
/// request.
async fn edit_pr_prose(
    orch: &Orchestrator,
    job_id: &str,
    title: &str,
    body: Option<&str>,
    push: BranchPush<'_>,
    fence: Option<&super::forge_wait::ClaimFence<'_>>,
) -> Result<Option<EditedProse>, String> {
    let job_id = job_id.to_string();
    let Some(mr_context) = orch
        .db
        .local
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
    // Every caller has passed the gate already; the recorded seal is checked
    // again here because a merge can be recorded between the gate and this
    // edit, and an edit of a merged pull request rewrites its record.
    if let Some(sealed) = recorded_seal(&orch.db.local, &mr_context.mr_id).await? {
        return Err(refusal_for_job(
            &orch.db.local,
            &job_id,
            mr_context.github_pr_number,
            sealed,
            GatedAct::ProseSync,
        )
        .await);
    }

    // Only a bound remote PR has a head to advance; a local-only change has no
    // origin to publish to and nothing external reading it.
    let mut published_head = match push {
        BranchPush::Publish(_) => {
            Some(cairn_core::merge_requests::submission::PublishedHead::Local)
        }
        BranchPush::Leave => None,
    };
    if let Some(pr_number) = mr_context.github_pr_number {
        if let BranchPush::Publish(published) = push {
            let source = source_branch_for_merge_request(&orch.db.local, &mr_context.mr_id).await?;
            let already_published = published.filter(|published| published.branch == source);
            // A settlement's claim is re-read before each act on GitHub; once
            // another pass has taken it, this one stops without acting.
            if let Some(fence) = fence {
                fence.check().await?;
            }
            let head = match already_published {
                Some(published) => published.head.map(str::to_string),
                None => {
                    publish_branch_for_artifact_sync(orch, &mr_context.repo_path, &mr_context.mr_id)
                        .await?
                }
            };
            published_head =
                Some(cairn_core::merge_requests::submission::PublishedHead::Origin(head));
        }
        if let Some(fence) = fence {
            fence.check().await?;
        }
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
    update_merge_request_title_body(&orch.db.local, &mr_context.mr_id, title, body, now).await?;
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

/// Edit a bound pull request's title and body on GitHub.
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

/// Put a resolved pull request's merged prose back on GitHub and in its row,
/// after Cairn itself pushed a post-merge draft over it. The seal's gate never
/// sees this edit: it restores the record the gate protects.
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

/// Lets an integration test stand in for `gh pr edit` on one repository and
/// observe the locks held at the moment the pull request would be edited.
#[cfg(any(test, feature = "test-utils"))]
pub mod prose_edit_seam {
    use std::collections::HashMap;
    use std::sync::{Arc, LazyLock, Mutex};

    /// What was held when a pull-request edit ran.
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

    /// The installed stand-in; dropping it removes it.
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

    /// Answer every pull-request edit for the checkout at `repo_path` with
    /// `script` instead of running `gh`.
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
        let store = cairn_core::internal::jj::project_store_dir(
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
        migrated_db, seed_local_open_merge_request, seed_remote_open_merge_request,
        test_orchestrator,
    };
    use cairn_core::internal::services::testing::MockGitClient;
    use cairn_core::internal::storage::RowExt;

    #[tokio::test(flavor = "current_thread")]
    async fn sync_create_pr_artifact_updates_local_merge_request_cache() {
        let db = migrated_db().await;
        seed_local_open_merge_request(&db, "owner-job").await;
        let orch = test_orchestrator(db, MockGitClient::new());

        let synced = sync_create_pr_artifact_for_job(
            &orch,
            "owner-job",
            "artifact",
            "New archive semantics",
            Some("Updated PR body"),
        )
        .await
        .unwrap();

        assert!(synced.is_some());
        let row: (String, String) = orch
            .db
            .local
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT title, body FROM merge_requests WHERE id = 'mr-local'",
                            (),
                        )
                        .await?;
                    let row = rows.next().await?.unwrap();
                    Ok((row.text(0)?, row.text(1)?))
                })
            })
            .await
            .unwrap();
        assert_eq!(row.0, "New archive semantics");
        assert_eq!(row.1, "Updated PR body");
    }

    /// Re-saving the artifact is the sanctioned trigger for publishing a
    /// builder's branch, so a sync that cannot publish must NOT report success.
    /// Reporting `Ok` here is how two pull requests came to present their
    /// pre-review trees as the reviewable version while their branches carried
    /// the fixes.
    #[tokio::test(flavor = "current_thread")]
    async fn sync_create_pr_artifact_fails_closed_when_the_branch_cannot_be_published() {
        let db = migrated_db().await;
        let repo = tempfile::tempdir().unwrap();
        seed_remote_open_merge_request(&db, "owner-job", &repo.path().to_string_lossy()).await;
        let orch = test_orchestrator(db, MockGitClient::new());

        sync_create_pr_artifact_for_job(&orch, "owner-job", "artifact", "Title", Some("Body"))
            .await
            .expect_err("an unpublishable branch must not report a completed sync");
    }

    /// A merged or closed pull request's branch is never published: the refusal
    /// comes from the recorded state, before any push is attempted (reaching
    /// the push here would fail with "could not publish", since the fixture has
    /// no store). It is the seal's one refusal, route included.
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

    /// Without a bound pull request there is no head to advance.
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

    #[tokio::test(flavor = "current_thread")]
    async fn sync_create_pr_artifact_noops_without_merge_request() {
        let db = migrated_db().await;
        let orch = test_orchestrator(db, MockGitClient::new());

        let synced = sync_create_pr_artifact_for_job(
            &orch,
            "missing-job",
            "artifact",
            "Title",
            Some("Body"),
        )
        .await
        .unwrap();

        assert!(synced.is_none());
    }
}
