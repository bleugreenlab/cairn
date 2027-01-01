use std::path::Path;

use super::super::{build_failure, payload_non_empty_str, target_resource_for_request};
use cairn_common::authorization::AuthorityDecision;
use cairn_common::contract::ChangeItem;
use cairn_core::authorization::prepare::Prepared;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::base_advance::preparation::{
    AcceptanceDebt, AcceptanceDismissal,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::values::ResourceMutationResult;
use cairn_uri::CairnResource;

#[derive(Debug, PartialEq, Eq)]
enum RebaseAction<'a> {
    Replay {
        fingerprint: Option<&'a str>,
        take_committed_tip: bool,
        drop_incoming_reason: Option<&'a str>,
        cancel_holding_batch: bool,
        withdrawal: Option<cairn_core_base::jj::IntegrationWithdrawal>,
    },
    FastForwardFromOrigin {
        base: bool,
    },
    MergeOrigin,
    Repair,
    Regenerate,
    DismissAcceptance(Dismissal<'a>),
}

#[derive(Debug, PartialEq, Eq)]
struct Dismissal<'a> {
    acceptance_id: &'a str,
    expected_head: &'a str,
    reason: &'a str,
}

const DISMISSAL_KEYS: [&str; 3] = ["acceptance_id", "expected_head", "reason"];
const REPLAY_AND_FAST_FORWARD_KEYS: [&str; 6] = [
    "withdraw_integration",
    "fingerprint",
    "resolution",
    "drop_incoming_reason",
    "branch",
    "cancel_holding_batch",
];
const MAX_DISMISSAL_REASON_CHARS: usize = 2000;
const DISMISSAL_PURPOSE: &str = "dismiss an unknown acceptance";

fn present_key<'k>(payload: &serde_json::Value, keys: &[&'k str]) -> Option<&'k str> {
    keys.iter()
        .copied()
        .find(|key| payload.get(key).is_some_and(|value| !value.is_null()))
}

fn is_full_commit_id(value: &str) -> bool {
    matches!(value.len(), 40 | 64)
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn parse_rebase_action(payload: &serde_json::Value) -> Result<RebaseAction<'_>, String> {
    let action =
        payload_non_empty_str(payload, "action", &[]).ok_or("payload.action is required")?;
    if action == "dismiss-acceptance" {
        return parse_dismissal(payload).map(RebaseAction::DismissAcceptance);
    }
    if !matches!(
        action,
        "replay" | "fast-forward-from-origin" | "merge-origin" | "repair" | "regenerate"
    ) {
        return Err(format!(
            "payload.action must be 'replay', 'fast-forward-from-origin', 'merge-origin', 'repair', 'regenerate', 'rebuild', 'catch-up-mode', 'mark-reviewed' or 'dismiss-acceptance', got '{action}'"
        ));
    }
    if let Some(key) = present_key(payload, &DISMISSAL_KEYS) {
        return Err(format!(
            "payload.{key} applies only to action:'dismiss-acceptance'"
        ));
    }
    if action == "merge-origin" {
        if let Some(key) = present_key(payload, &REPLAY_AND_FAST_FORWARD_KEYS) {
            return Err(format!(
                "payload.{key} does not apply to action:'merge-origin', which merges origin's \
                 copy of this node's own branch (or, for a stewarding round, of its PR's head \
                 branch) into the store's and takes nothing else"
            ));
        }
        return Ok(RebaseAction::MergeOrigin);
    }
    if action == "regenerate" {
        if let Some(key) = present_key(payload, &REPLAY_AND_FAST_FORWARD_KEYS) {
            return Err(format!(
                "payload.{key} does not apply to action:'regenerate', which only runs the \
                 branch's declared regeneration again at its head"
            ));
        }
        return Ok(RebaseAction::Regenerate);
    }
    if action == "repair" {
        if let Some(key) = present_key(payload, &REPLAY_AND_FAST_FORWARD_KEYS) {
            return Err(format!(
                "payload.{key} does not apply to action:'repair', which only retries the \
                 branch's recorded recovery repair"
            ));
        }
        return Ok(RebaseAction::Repair);
    }
    let cancel_holding_batch = match payload.get("cancel_holding_batch") {
        None | Some(serde_json::Value::Null) => false,
        Some(serde_json::Value::Bool(cancel)) => *cancel,
        Some(_) => return Err("payload.cancel_holding_batch is true or false".to_string()),
    };
    if cancel_holding_batch && action != "replay" {
        return Err("payload.cancel_holding_batch applies only to replay: it cancels the run batch holding this branch at the mutation boundary, then requests the replay".to_string());
    }
    let fast_forward_branch = payload_non_empty_str(payload, "branch", &[]);
    if fast_forward_branch.is_some() && action != "fast-forward-from-origin" {
        return Err("payload.branch applies only to fast-forward-from-origin".to_string());
    }
    if fast_forward_branch.is_some_and(|value| value != "base") {
        return Err("payload.branch must be 'base' when provided: fast-forward-from-origin acts on this node's branch, or with branch:'base' on the branch it is cut from".to_string());
    }
    let fingerprint = payload_non_empty_str(payload, "fingerprint", &[]);
    let resolution = payload_non_empty_str(payload, "resolution", &[]);
    if resolution.is_some_and(|value| value != "take-committed-tip") {
        return Err("payload.resolution must be 'take-committed-tip' when provided".to_string());
    }
    let drop_incoming_reason = payload_non_empty_str(payload, "drop_incoming_reason", &[]);
    if drop_incoming_reason.is_some() && resolution.is_none() {
        return Err("payload.drop_incoming_reason only applies to \
                    resolution:'take-committed-tip', which is what discards incoming hunks; a \
                    plain replay drops nothing"
            .to_string());
    }
    let withdrawal = match payload.get("withdraw_integration") {
        None | Some(serde_json::Value::Null) => None,
        Some(value) => {
            if action != "replay" {
                return Err("payload.withdraw_integration applies only to replay".to_string());
            }
            let withdrawal: cairn_core_base::jj::IntegrationWithdrawal =
                serde_json::from_value(value.clone())
                    .map_err(|error| format!("payload.withdraw_integration: {error}"))?;
            if !is_full_commit_id(&withdrawal.expected_head)
                || withdrawal.claims.is_empty()
                || withdrawal
                    .claims
                    .iter()
                    .any(|pair| !is_full_commit_id(&pair.claim) || !is_full_commit_id(&pair.base))
            {
                return Err("payload.withdraw_integration needs a nonempty claims list and full claim, base, and expected_head commit IDs".to_string());
            }
            Some(withdrawal)
        }
    };
    Ok(if action == "fast-forward-from-origin" {
        RebaseAction::FastForwardFromOrigin {
            base: fast_forward_branch.is_some(),
        }
    } else {
        RebaseAction::Replay {
            fingerprint,
            take_committed_tip: resolution.is_some(),
            drop_incoming_reason,
            cancel_holding_batch,
            withdrawal,
        }
    })
}

fn parse_dismissal(payload: &serde_json::Value) -> Result<Dismissal<'_>, String> {
    if let Some(key) = present_key(payload, &REPLAY_AND_FAST_FORWARD_KEYS) {
        return Err(format!(
            "payload.{key} does not apply to action:'dismiss-acceptance', which replays, \
             resolves and fast-forwards nothing; send the dismissal on its own with \
             acceptance_id, expected_head and reason"
        ));
    }
    let required = |key: &str| {
        payload_non_empty_str(payload, key, &[])
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                format!(
                    "payload.{key} is required for action:'dismiss-acceptance' (acceptance_id, \
                     expected_head and reason, as cairn:~/rebase lists them)"
                )
            })
    };
    let acceptance_id = required("acceptance_id")?;
    let expected_head = required("expected_head")?;
    let reason = required("reason")?.trim();
    if !is_full_commit_id(expected_head) {
        return Err(format!(
            "payload.expected_head must be the branch's full current commit id (40 or 64 \
             lower-case hex characters) exactly as cairn:~/rebase shows it; '{expected_head}' \
             is not one, and a prefix or a branch name is refused"
        ));
    }
    if reason.chars().count() > MAX_DISMISSAL_REASON_CHARS {
        return Err(format!(
            "payload.reason is longer than {MAX_DISMISSAL_REASON_CHARS} characters; say why \
             retiring the row is correct in a sentence or two"
        ));
    }
    Ok(Dismissal {
        acceptance_id,
        expected_head,
        reason,
    })
}

// WHY: deliberately no operator path; only the owning node or its tasks may
// dismiss the branch's debt or publish a merge onto it.
pub(crate) async fn authorize_branch_owner(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    owner_job_id: &str,
    act: &str,
) -> Result<(), String> {
    let (ctx, _) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request)
        .await
        .map_err(|_| {
            format!(
                "Unauthorized: {act} is the repair of the node that owns the branch, and this \
                 request comes from no agent run. Ask that node to send it."
            )
        })?;
    if ctx.job_id != owner_job_id {
        return Err(format!(
            "Unauthorized: {act} is for the node that owns this branch, or a task it \
             delegated; this request comes from a different node. Nothing was changed."
        ));
    }
    Ok(())
}

async fn dismiss_acceptance(
    orch: &Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
    project: &str,
    branch: &str,
    dismissal: &Dismissal<'_>,
    dry_run: bool,
) -> Result<String, String> {
    let Dismissal {
        acceptance_id,
        expected_head,
        reason,
    } = dismissal;
    let project_id =
        cairn_core_base::run_context::project_id_by_key(&orch.db.local, project).await?;
    let repo = cairn_core::internal::orchestrator::base_advance::load_project_repo_path(
        &orch.db,
        &project_id,
    )
    .await?
    .filter(|path| !path.is_empty())
    .ok_or_else(|| {
        "Cairn holds no repository path for this project, so no store journal can owe an \
             acceptance here"
            .to_string()
    })?;
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&repo));
    if dry_run {
        return Ok(format!(
            "Would dismiss unknown acceptance `{acceptance_id}` of `{branch}` if the branch's \
             head is still `{expected_head}` when read under its reservation and the store \
             lock. Nothing would move, export or publish."
        ));
    }
    let reservation = orch
        .reserve_branches(
            &store,
            &[branch],
            DISMISSAL_PURPOSE,
            cairn_core::internal::orchestrator::STORE_LOCK_TIMEOUT,
        )
        .await?;
    let guard = cairn_core::internal::orchestrator::acquire_store_lock(
        orch,
        Some(&store),
        cairn_core::internal::orchestrator::StoreLockClass::Foreground,
        DISMISSAL_PURPOSE,
        cairn_core::internal::orchestrator::STORE_LOCK_TIMEOUT,
    )
    .await?
    .ok_or_else(|| "the store lock was not taken".to_string())?;
    let outcome =
        cairn_core::internal::orchestrator::base_advance::preparation::dismiss_unknown_acceptance(
            db,
            &guard,
            &reservation,
            &project_id,
            &store,
            branch,
            acceptance_id,
            expected_head,
            reason,
        )
        .await?;
    drop(guard);
    drop(reservation);
    Ok(match outcome {
        AcceptanceDismissal::Dismissed => format!(
            "Dismissed acceptance `{acceptance_id}` of `{branch}` at its current head \
             `{expected_head}`. The row stays in the journal as `dismissed` with your reason. \
             Its drop claims were never proven and are discarded, not accepted. Nothing moved, \
             exported or published. The branch's next writer is admitted unless it still owes \
             another acceptance; a later publication must still account for every commit only \
             origin holds, and may still refuse."
        ),
        AcceptanceDismissal::AlreadyDismissed => format!(
            "Acceptance `{acceptance_id}` of `{branch}` was already dismissed at \
             `{expected_head}` with this reason; nothing changed."
        ),
    })
}

pub(crate) fn acceptance_debt_section(
    debt: &Result<Vec<AcceptanceDebt>, String>,
    head: Option<&str>,
) -> String {
    let rows = match debt {
        Ok(rows) if rows.is_empty() => return String::new(),
        Ok(rows) => rows,
        Err(error) => {
            return format!(
                "### Acceptance debt\n\nWhether this branch owes an earlier install's \
                 acceptance is unknown: the journal could not be read ({error}). Writers of \
                 this branch refuse until it can be.\n"
            )
        }
    };
    let mut out = String::from(
        "### Acceptance debt\n\nThis branch owes the acceptance of an earlier install, and \
         every writer of it refuses until that is settled.\n\n",
    );
    match head {
        Some(head) => out.push_str(&format!("Current head: `{head}`\n\n")),
        None => out.push_str(
            "Current head: unknown right now (the store could not be read at one settled \
             view).\n\n",
        ),
    }
    let mut any_unknown = false;
    for row in rows {
        let install = format!("install from `{}` to `{}`", row.head_before, row.head_after);
        match row.status.as_str() {
            "pending" => out.push_str(&format!(
                "- `{}` **pending**, {install}. It settles at this branch's next guarded \
                 write against the literal head: the install's resulting head accepts it, its \
                 starting head abandons it, anything else makes it unknown. A pending row \
                 cannot be dismissed.\n",
                row.id
            )),
            "unknown" => {
                any_unknown = true;
                out.push_str(&format!(
                    "- `{}` **unknown**, {install}. No head names this install, so it needs \
                     an explicit repair.\n",
                    row.id
                ));
                match head {
                    Some(head) => out.push_str(&format!(
                        "  Dismiss it (this node or its tasks only): \
                         `write({{changes:[{{target:\"cairn:~/rebase\",mode:\"patch\",payload:{{action:\"dismiss-acceptance\",acceptance_id:\"{}\",expected_head:\"{head}\",reason:\"...\"}}}}]}})`\n",
                        row.id
                    )),
                    None => out.push_str(
                        "  Its dismissal needs the branch's exact current head, which cannot \
                         be read right now; re-read this page before dismissing.\n",
                    ),
                }
            }
            other => out.push_str(&format!("- `{}` **{other}**, {install}.\n", row.id)),
        }
    }
    if any_unknown {
        out.push_str(
            "\n⚠️ Dismissing retires the row; it never accepts it. The row's drop claims were \
             never proven and are discarded, and nothing moves, exports or publishes. A later \
             publication must still account for every commit only origin holds, and may still \
             refuse. Dismiss only once the current head is the work you mean to keep.\n",
        );
    }
    out
}

struct CatchUpSetting {
    mode: String,
    review_paths: Vec<String>,
    reviewed_through: Option<String>,
}

fn parse_catch_up_setting(payload: &serde_json::Value) -> Result<CatchUpSetting, String> {
    let mode = payload_non_empty_str(payload, "mode", &[]).ok_or_else(|| {
        "catch-up-mode needs payload.mode: 'merge' (catch up by one merge commit) or 'replay' \
         (end the mode)"
            .to_string()
    })?;
    if !matches!(mode, "merge" | "replay") {
        return Err(format!(
            "payload.mode must be 'merge' or 'replay', got '{mode}'"
        ));
    }
    let review_paths = match payload.get("review_paths") {
        None | Some(serde_json::Value::Null) => Vec::new(),
        Some(serde_json::Value::Array(items)) => items
            .iter()
            .map(|item| {
                item.as_str().map(ToOwned::to_owned).ok_or_else(|| {
                    "payload.review_paths is a list of path globs (strings)".to_string()
                })
            })
            .collect::<Result<Vec<_>, _>>()?,
        Some(_) => return Err("payload.review_paths is a list of path globs".to_string()),
    };
    let reviewed_through =
        payload_non_empty_str(payload, "reviewed_through", &[]).map(str::to_string);
    if mode == "replay" && (!review_paths.is_empty() || reviewed_through.is_some()) {
        return Err(
            "review_paths and reviewed_through apply only to mode:'merge'; mode:'replay' ends the \
             mode"
                .to_string(),
        );
    }
    cairn_core::internal::orchestrator::catch_up::validate_review_paths(&review_paths)?;
    Ok(CatchUpSetting {
        mode: mode.to_string(),
        review_paths,
        reviewed_through,
    })
}

pub(crate) async fn rebase_authority(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: &ChangeItem,
) -> Option<Prepared> {
    if item.mode != ChangeMode::Patch {
        return None;
    }
    let payload = item.payload.as_ref()?;
    if payload_non_empty_str(payload, "action", &[]) != Some("catch-up-mode") {
        return None;
    }
    let CairnResource::NodeRebase {
        project,
        number,
        exec_seq,
        node_id,
    } = target_resource_for_request(orch, request, item)
        .await
        .ok()?
    else {
        return None;
    };
    Some(
        match resolve_catch_up(orch, &project, number, exec_seq, &node_id, payload).await {
            Ok(request) => Prepared::Authority(request.authority),
            Err(CatchUpRefusal::Invalid(error)) => Prepared::Invalid(error),
            Err(CatchUpRefusal::Refused(error)) => Prepared::Refused(error),
        },
    )
}

struct CatchUpRequest {
    setting: CatchUpSetting,
    project_id: String,
    store: std::path::PathBuf,
    reviewed_through: Option<String>,
    authority: cairn_common::authorization::AuthorityRequest,
}

enum CatchUpRefusal {
    Invalid(String),
    Refused(String),
}

async fn resolve_catch_up(
    orch: &Orchestrator,
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    payload: &serde_json::Value,
) -> Result<CatchUpRequest, CatchUpRefusal> {
    let setting = parse_catch_up_setting(payload).map_err(CatchUpRefusal::Invalid)?;
    let db = orch.db.for_project(project).await;
    let rows = crate::NodeRebaseRows::read(&db, project, number, exec_seq, node_id)
        .await
        .map_err(CatchUpRefusal::Invalid)?;
    let branch = rows.branch.clone().ok_or_else(|| {
        CatchUpRefusal::Invalid("This node has no branch to set a catch-up mode on.".to_string())
    })?;
    let project_id = rows
        .project_id()
        .ok_or_else(|| {
            CatchUpRefusal::Invalid("this node's project could not be read".to_string())
        })?
        .to_string();
    let default_branch = project_default_branch(&db, &project_id)
        .await
        .map_err(CatchUpRefusal::Invalid)?;
    if branch == default_branch {
        return Err(CatchUpRefusal::Refused(format!(
            "Refused: `{branch}` is the project's default branch, which never catches up with \
             anything. Nothing changed."
        )));
    }
    let store = rows
        .store_path(orch)
        .await
        .map_err(CatchUpRefusal::Invalid)?;
    let reviewed_through = if setting.mode == "merge" {
        let base = cairn_core::internal::orchestrator::catch_up::base_branch(
            &db,
            &orch.config_dir,
            &project_id,
            &branch,
            &rows.job_id,
        )
        .await
        .map_err(CatchUpRefusal::Invalid)?;
        let mark = review_mark(
            orch,
            &store,
            &branch,
            &base,
            setting.reviewed_through.clone(),
        )
        .await
        .map_err(|error| CatchUpRefusal::Refused(format!("Refused: {error}. Nothing changed.")))?;
        Some(mark)
    } else {
        None
    };
    let authority = cairn_core::authorization::normalize::branch_catch_up_request(
        &project_id,
        &branch,
        &setting.mode,
        &setting.review_paths,
        reviewed_through.as_deref(),
    );
    Ok(CatchUpRequest {
        setting,
        project_id,
        store,
        reviewed_through,
        authority,
    })
}

async fn review_mark(
    orch: &Orchestrator,
    store: &std::path::Path,
    branch: &str,
    base_branch: &str,
    revision: Option<String>,
) -> Result<String, String> {
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let (store, branch, base_branch) = (
        store.to_path_buf(),
        branch.to_string(),
        base_branch.to_string(),
    );
    tokio::task::spawn_blocking(move || match revision {
        Some(revision) => base_branch_commit(&jj, &store, &base_branch, &revision),
        None => {
            let tip = cairn_core_base::jj::bookmark_commit_checked(&jj, &store, &branch)?
                .ok_or_else(|| format!("`{branch}` does not resolve in the store"))?;
            let base = cairn_core_base::jj::store_base_revision(&store, &base_branch);
            let base_tip = cairn_core_base::jj::revset_commit_checked(&jj, &store, &base)?
                .ok_or_else(|| format!("`{base_branch}` does not resolve in the store"))?;
            let bases = cairn_core_base::jj::merge_bases(&jj, &store, &tip, &base_tip)?;
            match bases.as_slice() {
                [base] => Ok(base.clone()),
                _ => Err(format!(
                    "`{branch}` and `{base_branch}` share {} merge bases ({}), so there is no \
                     one default review mark; pass reviewed_through explicitly",
                    bases.len(),
                    bases.join(", ")
                )),
            }
        }
    })
    .await
    .map_err(|error| format!("review mark worker failed: {error}"))?
}

async fn writer(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    owning_job: &str,
) -> Result<String, String> {
    match super::writer(orch, request).await? {
        super::Writer::Run { job_id, .. } if job_id != owning_job => Err(
            "Refused: only this branch's owning node or the operator may change its rebase state. \
             Nothing changed."
                .to_string(),
        ),
        writer => Ok(writer.principal().to_string()),
    }
}

async fn cancel_holding(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
    branch: &str,
) -> Result<String, String> {
    let by = writer(orch, request, job_id).await?;
    let Some(batch) =
        cairn_core::internal::orchestrator::base_advance::inflight_run_batch_on_branch(
            db, job_id, branch,
        )
        .await?
    else {
        return Ok("No run batch held this branch, so nothing was cancelled.\n\n".to_string());
    };
    let report = cairn_core::internal::runs::batches::cancel::cancel_batch(
        orch,
        db,
        &batch.request_id,
        &by,
        cairn_core::internal::runs::batches::cancel::CANCEL_SETTLE_WAIT,
    )
    .await;
    let progress =
        cairn_core::internal::runs::batches::detached::live_progress(orch, &batch.request_id);
    let handle = batch.cancel_uri().unwrap_or_else(|| {
        cairn_core::internal::runs::batches::detached::batch_handle(
            None,
            batch.number,
            &batch.request_id,
        )
    });
    Ok(format!(
        "{}\n\n",
        report.sentence_with_progress(
            &handle,
            progress.as_ref(),
            chrono::Utc::now().timestamp_millis(),
        )
    ))
}

fn base_branch_commit(
    jj: &cairn_core_base::jj::JjEnv,
    store: &std::path::Path,
    base_branch: &str,
    revision: &str,
) -> Result<String, String> {
    let commit = cairn_core_base::jj::revset_commit_checked(jj, store, revision)?
        .ok_or_else(|| format!("`{revision}` does not name one commit in the store"))?;
    let base_revset = cairn_core_base::jj::base_revset(store, base_branch);
    if !cairn_core_base::jj::revset_descends_from(jj, store, &base_revset, &commit) {
        return Err(format!(
            "{commit} is not in the history of `{base_branch}`; a review mark is a commit of \
             this branch's base, which is what landing measures from"
        ));
    }
    Ok(commit)
}

async fn project_default_branch(
    db: &cairn_core_base::storage::LocalDb,
    project_id: &str,
) -> Result<String, String> {
    db.query_opt_text(
        "SELECT default_branch FROM projects WHERE id = ?1",
        (project_id.to_string(),),
    )
    .await
    .map_err(|error| error.to_string())?
    .ok_or_else(|| "the project's default branch could not be read".to_string())
}

#[allow(clippy::too_many_arguments)]
async fn set_catch_up_mode(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    db: &cairn_core_base::storage::LocalDb,
    rows: &crate::NodeRebaseRows,
    branch: &str,
    resource: (&str, i32, i32, &str),
    payload: &serde_json::Value,
    dry_run: bool,
) -> Result<String, String> {
    let (project, number, exec_seq, node_id) = resource;
    let CatchUpRequest {
        setting,
        project_id,
        store,
        reviewed_through,
        authority,
    } = match resolve_catch_up(orch, project, number, exec_seq, node_id, payload).await {
        Ok(request) => request,
        Err(CatchUpRefusal::Invalid(error) | CatchUpRefusal::Refused(error)) => return Err(error),
    };
    if dry_run {
        return Ok(format!("Would {}", authority.summary));
    }
    let Some(actor) = cairn_core::authorization::resolve_actor(orch, request).await else {
        return Err(format!(
            "Denied: a branch's catch-up mode is the operator's to approve, and this request comes \
             from no run that could ask. Ask an agent on this node to request it; the operator's \
             approval of that card sets it. Asked: {}.",
            authority.summary
        ));
    };
    let (decision, event_id) =
        cairn_core::authorization::authorize_recorded(&actor, &authority).await?;
    match decision {
        AuthorityDecision::Direct | AuthorityDecision::AllowedByGrant { .. } => {}
        AuthorityDecision::ApprovalRequired(reason) | AuthorityDecision::Forbidden(reason) => {
            return Err(cairn_core::authorization::refusal_message(
                &authority, reason,
            ))
        }
    }
    let asker = actor
        .principal
        .node_uri
        .clone()
        .or_else(|| actor.principal.run_id.clone())
        .unwrap_or_else(|| "an unnamed run".to_string());
    let who = match event_id {
        Some(event) => format!("operator (approved {event}, asked by {asker})"),
        None => format!("operator (asked by {asker})"),
    };

    if setting.mode == "replay" {
        let cleared = cairn_core::internal::orchestrator::catch_up::clear(
            db,
            &project_id,
            &store,
            branch,
            &who,
            "returned to catching up by replay",
        )
        .await?;
        return Ok(if cleared {
            format!("`{branch}` catches up by replay again; its merge catch-up mode is cleared.")
        } else {
            format!("`{branch}` had no catch-up mode; it catches up by replay.")
        });
    }

    let reviewed_through =
        reviewed_through.ok_or_else(|| "a merge-mode request names no review mark".to_string())?;
    let mode = cairn_core::internal::orchestrator::catch_up::set(
        db,
        cairn_core::internal::orchestrator::catch_up::SetCatchUpMode {
            project_id: &project_id,
            store: &store,
            bookmark: branch,
            job_id: &rows.job_id,
            actor: &who,
            review_paths: &setting.review_paths,
            reviewed_through: &reviewed_through,
        },
    )
    .await?;
    Ok(format!(
        "`{branch}` now catches up by merge (set by {who}). Review-required paths: {}. Reviewed \
         through {}. It is never replayed; the next base advance merges the base into it.",
        if mode.review_paths.is_empty() {
            "none".to_string()
        } else {
            mode.review_paths.join(", ")
        },
        mode.reviewed_through
    ))
}

async fn mark_reviewed(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    db: &cairn_core_base::storage::LocalDb,
    rows: &crate::NodeRebaseRows,
    branch: &str,
    payload: &serde_json::Value,
    dry_run: bool,
) -> Result<String, String> {
    let through = payload_non_empty_str(payload, "through", &[])
        .ok_or_else(|| {
            "mark-reviewed needs payload.through: the base commit you reviewed through".to_string()
        })?
        .to_string();
    let project_id = rows
        .project_id()
        .ok_or_else(|| "this node's project could not be read".to_string())?
        .to_string();
    let store = rows.store_path(orch).await?;
    let mode =
        cairn_core::internal::orchestrator::catch_up::mode_for(db, &project_id, &store, branch)
            .await?
            .ok_or_else(|| {
                format!("`{branch}` has no catch-up mode, so there is no review mark to move")
            })?;
    let who = writer(orch, request, &rows.job_id).await?;
    let base_branch = cairn_core::internal::orchestrator::catch_up::base_branch(
        db,
        &orch.config_dir,
        &project_id,
        branch,
        &rows.job_id,
    )
    .await?;
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let (read_store, previous) = (store.clone(), mode.reviewed_through.clone());
    let commit = tokio::task::spawn_blocking(move || -> Result<String, String> {
        let commit = base_branch_commit(&jj, &read_store, &base_branch, &through)?;
        if !cairn_core_base::jj::revset_descends_from(&jj, &read_store, &commit, &previous) {
            return Err(format!(
                "{commit} is not at or after the current review mark {previous}; a review mark \
                 only moves forward"
            ));
        }
        Ok(commit)
    })
    .await
    .map_err(|error| format!("review mark worker failed: {error}"))??;
    if dry_run {
        return Ok(format!("Would mark `{branch}` reviewed through {commit}"));
    }
    cairn_core::internal::orchestrator::catch_up::mark_reviewed(db, &mode, &commit, &who).await?;
    Ok(format!(
        "`{branch}` is marked reviewed through {commit} by {who} (was {}).",
        mode.reviewed_through
    ))
}

mod acceptance;

const REBUILD_KEYS: [&str; 4] = [
    "source_commit",
    "source_base",
    "source_base_reason",
    "expected_tip",
];

async fn require_rebuild_branch_owner(
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
    branch: &str,
) -> Result<(), String> {
    match rebuild_branch_owner_refusal(db, job_id, branch).await? {
        Some(reason) => Err(reason.to_string()),
        None => Ok(()),
    }
}

async fn rebuild_branch_owner_refusal(
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
    branch: &str,
) -> Result<Option<&'static str>, String> {
    let job = job_id.to_string();
    let default = db.query_opt_text(
        "SELECT p.default_branch FROM projects p JOIN jobs j ON j.project_id = p.id WHERE j.id = ?1",
        (job.clone(),),
    ).await.map_err(|e| e.to_string())?.ok_or_else(|| "rebuild project is missing".to_string())?;
    if branch == default {
        return Ok(Some(
            "rebuild refuses to replace the project's default branch",
        ));
    }
    let parent_branch = db
        .query_opt_text(
            "SELECT p.branch FROM jobs j JOIN jobs p ON p.id = j.parent_job_id WHERE j.id = ?1",
            (job.clone(),),
        )
        .await
        .map_err(|e| e.to_string())?;
    if parent_branch.as_deref() == Some(branch) {
        return Ok(Some("rebuild refused: this node inherits the upstream branch; address its owning node instead"));
    }
    let execution = db
        .query_opt_text(
            "SELECT execution_id FROM jobs WHERE id = ?1",
            (job.clone(),),
        )
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "rebuild owner has no execution".to_string())?;
    let node = db
        .query_opt_text("SELECT recipe_node_id FROM jobs WHERE id = ?1", (job,))
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "rebuild owner has no recipe node".to_string())?;
    let snapshot = cairn_core_base::jobs::queries::load_execution_snapshot(db, &execution)
        .await
        .map_err(|e| e.to_string())?;
    let node = snapshot
        .recipe
        .nodes
        .iter()
        .find(|candidate| candidate.id == node)
        .ok_or_else(|| "rebuild owning recipe node is absent from its execution".to_string())?;
    let db_node =
        cairn_core::internal::execution::dag::recipe_node_to_db(node, &snapshot.recipe.id);
    if !cairn_core::internal::execution::step_behavior::resolve_node_behavior(&db_node).mints_branch
    {
        return Ok(Some("rebuild refused: this node did not mint an isolated branch; address its owning node instead"));
    }
    Ok(None)
}

fn rebuild_coordinates(payload: &serde_json::Value) -> Result<(&str, &str, &str, &str), String> {
    let source = payload_non_empty_str(payload, "source_commit", &[]).ok_or_else(|| {
        "rebuild requires source_commit: the full last clean branch commit ID".to_string()
    })?;
    let expected = payload_non_empty_str(payload, "expected_tip", &[]).ok_or_else(|| {
        "rebuild requires expected_tip: the full flagged branch tip ID".to_string()
    })?;
    for key in [
        "branch",
        "resolution",
        "fingerprint",
        "drop_incoming_reason",
        "mode",
        "through",
        "review_paths",
        "reviewed_through",
        "acceptance_id",
        "expected_head",
        "reason",
    ] {
        if payload.get(key).is_some() {
            return Err(format!("payload.{key} does not apply to rebuild"));
        }
    }
    let source_base = payload_non_empty_str(payload, "source_base", &[])
        .ok_or_else(|| "rebuild requires source_base: owner-attested full original branch cut ID, excluding inherited parent changes".to_string())?;
    let reason = payload_non_empty_str(payload, "source_base_reason", &[])
        .ok_or_else(|| "rebuild requires source_base_reason explaining why this is the original cut, excluding inherited parent changes".to_string())?;
    Ok((source, source_base, reason, expected))
}

#[allow(clippy::too_many_arguments)]
async fn rebuild(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    payload: &serde_json::Value,
    dry_run: bool,
) -> Result<String, String> {
    let (source, source_base, reason, expected) = rebuild_coordinates(payload)?;
    let (source, source_base, reason, expected) = (
        source.to_string(),
        source_base.to_string(),
        reason.to_string(),
        expected.to_string(),
    );
    let db = orch.db.for_project(project).await;
    let rows = crate::NodeRebaseRows::read(&db, project, number, exec_seq, node_id).await?;
    writer(orch, request, &rows.job_id).await?;
    let branch = rows
        .branch
        .clone()
        .ok_or_else(|| "This node has no branch to rebuild".to_string())?;
    require_rebuild_branch_owner(&db, &rows.job_id, &branch).await?;
    let base = crate::node_base_branch(orch, &rows, &branch).await?;
    let store = rows.store_path(orch).await?;
    let _guard = orch
        .acquire_jj_store_lock(
            &store,
            cairn_core::internal::orchestrator::StoreLockClass::Background,
            format!("explicit rebuild: {branch}"),
        )
        .await;
    cairn_core::internal::orchestrator::branch_recovery::refuse_if_fenced(
        &db,
        &store,
        &[&branch, &base],
        "rebuild flagged branch",
    )
    .await?;
    if let Some(batch) =
        cairn_core::internal::orchestrator::base_advance::inflight_run_batch_on_branch(
            &db,
            &rows.job_id,
            &branch,
        )
        .await?
    {
        return Err(format!(
            "Rebuild refused while {}; let that batch finish or cancel it, then retry.",
            batch.hold_clause()
        ));
    }
    // WHY: read under the store lock, where a parent's session opens or settles, so
    // the answer holds through the native call below.
    if let Some(hold) =
        cairn_core::internal::orchestrator::base_advance::preparation::held_by_parent_conflict(
            &db, &store, &branch, &base,
        )
        .await?
    {
        return Err(format!(
            "Rebuild refused: `{}` is held behind its parent `{}`, whose conflict session {} with \
             `{}` at {} is open. Nothing was rebuilt; resolve the parent's session first, then \
             retry.",
            hold.branch, hold.parent, hold.session, hold.parent_base, hold.parent_destination
        ));
    }
    let snapshot = acceptance::Snapshot::capture(&db, &store, &branch, &rows.job_id).await?;
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let (worker_jj, worker_store, worker_branch, worker_base) =
        (jj.clone(), store.clone(), branch.clone(), base.clone());
    let outcome = tokio::task::spawn_blocking(move || {
        cairn_core_base::jj::rebuild_flagged_branch(
            &worker_jj,
            &worker_store,
            &worker_branch,
            &worker_base,
            &source,
            &source_base,
            &reason,
            &expected,
            dry_run,
        )
    })
    .await
    .map_err(|error| format!("rebuild worker failed: {error}"))??;
    match outcome {
        cairn_core_base::jj::RebuildOutcome::Preview { summary } => Ok(summary),
        cairn_core_base::jj::RebuildOutcome::Accepted {
            previous_tip,
            rebuilt_tip,
            base_commit,
            summary,
            export_error,
        } => {
            let retained = snapshot.accept(&db, &jj, &store, &branch, &base, &previous_tip, &rebuilt_tip, &base_commit).await
                .map_err(|error| format!("Rebuild remains committed at {rebuilt_tip}, but metadata acceptance failed: {error}. Retry this same rebuild request; it will not create another native head."))?;
            let summary = if retained == 0 {
                summary
            } else {
                format!("{summary} Retained {retained} newer or unproven replay generations; those obligations were not superseded.")
            };
            match export_error {
                Some(error) => Err(format!("{summary} Metadata accepted, but Git export failed: {error}. Retry this same rebuild request to retry export only.")),
                None => Ok(summary),
            }
        }
    }
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let result = dispatch_action(orch, request, index, item, dry_run, resource).await;
    let replay = item.mode == ChangeMode::Patch
        && item
            .payload
            .as_ref()
            .is_some_and(|payload| payload_non_empty_str(payload, "action", &[]) == Some("replay"));
    if !replay {
        return result;
    }
    let unminted = |text: String| {
        if text.starts_with("replay_request_id:")
            || text.starts_with("No replay request was minted;")
        {
            text
        } else {
            format!("No replay request was minted; replay_request_id, intent id and served time are unavailable.\n\n{text}")
        }
    };
    match result {
        Ok(summary) => Ok(summary.map(unminted)),
        Err(mut failure) => {
            failure.error = unminted(failure.error);
            Err(failure)
        }
    }
}

async fn dispatch_action(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let summary = match (resource, item.mode) {
        (
            CairnResource::NodeRebase {
                project,
                number,
                exec_seq,
                node_id,
            },
            ChangeMode::Patch,
        ) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "mode=patch requires payload"))?;
            if payload_non_empty_str(payload, "action", &[]) == Some("rebuild") {
                return rebuild(
                    orch, request, project, *number, *exec_seq, node_id, payload, dry_run,
                )
                .await
                .map(Some)
                .map_err(|error| build_failure(index, item, error));
            }
            if let Some(key) = present_key(payload, &REBUILD_KEYS) {
                return Err(build_failure(
                    index,
                    item,
                    format!("payload.{key} applies only to action:'rebuild'"),
                ));
            }
            if matches!(
                payload_non_empty_str(payload, "action", &[]),
                Some("catch-up-mode" | "mark-reviewed")
            ) {
                let db = orch.db.for_project(project).await;
                let rows = crate::NodeRebaseRows::read(&db, project, *number, *exec_seq, node_id)
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                let branch = rows.branch.clone().ok_or_else(|| {
                    build_failure(index, item, "This node has no branch.".to_string())
                })?;
                let outcome =
                    if payload_non_empty_str(payload, "action", &[]) == Some("catch-up-mode") {
                        set_catch_up_mode(
                            orch,
                            request,
                            &db,
                            &rows,
                            &branch,
                            (project.as_str(), *number, *exec_seq, node_id.as_str()),
                            payload,
                            dry_run,
                        )
                        .await
                    } else {
                        mark_reviewed(orch, request, &db, &rows, &branch, payload, dry_run).await
                    };
                return outcome
                    .map(Some)
                    .map_err(|error| build_failure(index, item, error));
            }
            let action =
                parse_rebase_action(payload).map_err(|error| build_failure(index, item, error))?;

            let db = orch.db.for_project(project).await;
            // WHY: read, then release: the origin fetch and replay below wait on the
            // store lock this same write batch may hold.
            let rows = crate::NodeRebaseRows::read(&db, project, *number, *exec_seq, node_id)
                .await
                .map_err(|error| build_failure(index, item, error))?;
            let no_branch = if matches!(action, RebaseAction::DismissAcceptance(_)) {
                "This node has no branch, so it owes no acceptance."
            } else {
                "This node has no branch to replay."
            };
            let branch = rows
                .branch
                .clone()
                .ok_or_else(|| build_failure(index, item, no_branch.to_string()))?;

            match action {
                RebaseAction::DismissAcceptance(dismissal) => {
                    authorize_branch_owner(orch, request, &rows.job_id, "dismissing an acceptance")
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    dismiss_acceptance(orch, &db, project, &branch, &dismissal, dry_run)
                        .await
                        .map_err(|error| build_failure(index, item, error))?
                }
                RebaseAction::Regenerate if dry_run => {
                    format!("Would run `{branch}`'s declared regeneration again at its head")
                }
                RebaseAction::Regenerate => {
                    let project_id = rows.project_id().ok_or_else(|| {
                        build_failure(index, item, "this node's project is unknown".to_string())
                    })?;
                    let store = rows
                        .store_path(orch)
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    cairn_core::internal::orchestrator::base_advance::regenerate::redispatch(
                        orch,
                        db.clone(),
                        project_id,
                        &store,
                        &branch,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?
                }
                RebaseAction::Repair if dry_run => {
                    format!("Would retry the targeted recovery repair of `{branch}` now")
                }
                RebaseAction::Repair => {
                    let store = rows
                        .store_path(orch)
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    cairn_core::internal::orchestrator::branch_recovery::repair_now(
                        orch, &db, &store, &branch,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?
                }
                RebaseAction::FastForwardFromOrigin { base } => {
                    let target = if base {
                        crate::node_base_branch(orch, &rows, &branch)
                            .await
                            .map_err(|error| build_failure(index, item, error))?
                    } else {
                        branch.clone()
                    };
                    if dry_run {
                        format!(
                            "Would take origin's copy of `{target}` if it is a pure fast-forward"
                        )
                    } else {
                        let project_id = cairn_core_base::run_context::project_id_by_key(
                            &orch.db.local,
                            project,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                        cairn_core::internal::orchestrator::base_branch_sync::fast_forward_now(
                            orch,
                            &project_id,
                            &target,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?
                    }
                }
                RebaseAction::MergeOrigin => {
                    authorize_branch_owner(
                        orch,
                        request,
                        &rows.job_id,
                        "merging origin's copy into a branch",
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                    let contribution =
                        cairn_core::internal::execution::contribution_branch::job_contribution(
                            &db,
                            &rows.job_id,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    if let Some(contribution) = contribution {
                        if dry_run {
                            format!(
                                "Would merge origin's `{}` (the stewarded PR's head) into this \
                                 round's `{branch}` with one two-parent merge in the store; \
                                 nothing is pushed",
                                contribution.head_ref
                            )
                        } else {
                            let project_id = cairn_core_base::run_context::project_id_by_key(
                                &orch.db.local,
                                project,
                            )
                            .await
                            .map_err(|error| build_failure(index, item, error))?;
                            cairn_core::internal::orchestrator::base_advance::merge_pr_head_into_round(
                                orch,
                                &project_id,
                                &rows.job_id,
                                &branch,
                                &contribution,
                            )
                            .await
                            .map_err(|error| build_failure(index, item, error))?
                        }
                    } else if dry_run {
                        format!(
                            "Would merge origin's copy of `{branch}` into the store's with one \
                             two-parent merge, push it to origin as a fast-forward, and take it \
                             into the store"
                        )
                    } else {
                        let project_id = cairn_core_base::run_context::project_id_by_key(
                            &orch.db.local,
                            project,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                        cairn_core::internal::orchestrator::base_advance::merge_origin_into_branch(
                            orch,
                            &project_id,
                            &branch,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?
                    }
                }
                RebaseAction::Replay {
                    cancel_holding_batch,
                    ..
                } if dry_run => {
                    if cancel_holding_batch {
                        format!(
                            "Would cancel the run batch holding `{branch}`, if any, and request a store-side replay of it"
                        )
                    } else {
                        format!("Would request a store-side replay of `{branch}`")
                    }
                }
                RebaseAction::Replay {
                    fingerprint,
                    take_committed_tip,
                    drop_incoming_reason,
                    cancel_holding_batch,
                    withdrawal,
                } => {
                    let cancelled = if cancel_holding_batch {
                        cancel_holding(orch, request, &db, &rows.job_id, &branch)
                            .await
                            .map_err(|error| build_failure(index, item, error))?
                    } else {
                        String::new()
                    };
                    let replay =
                        cairn_core::internal::orchestrator::base_advance::request_branch_replay_with_withdrawal(
                            orch,
                            &db,
                            &rows.job_id,
                            &branch,
                            fingerprint,
                            take_committed_tip,
                            drop_incoming_reason,
                            withdrawal,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    if cancelled.is_empty() {
                        replay
                    } else {
                        format!("{replay}\n\n{cancelled}")
                    }
                }
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(summary))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;

    #[test]
    #[allow(clippy::single_element_loop)]
    fn rebuild_payload_requires_explicit_coordinates_and_rejects_replay_overrides() {
        use serde_json::json;
        assert!(rebuild_coordinates(&json!({}))
            .unwrap_err()
            .contains("source_commit"));
        assert!(rebuild_coordinates(&json!({"source_commit":"source"}))
            .unwrap_err()
            .contains("expected_tip"));
        assert!(
            rebuild_coordinates(&json!({"source_commit":"source", "expected_tip":"tip"}))
                .unwrap_err()
                .contains("source_base")
        );
        assert!(rebuild_coordinates(
            &json!({"source_commit":"source", "source_base":"cut", "expected_tip":"tip"})
        )
        .unwrap_err()
        .contains("source_base_reason"));
        for key in ["branch"] {
            let mut payload = json!({"source_commit":"source", "source_base":"cut", "source_base_reason":"original cut", "expected_tip":"tip"});
            payload[key] = json!("override");
            assert!(rebuild_coordinates(&payload).unwrap_err().contains(key));
        }
        assert_eq!(
            rebuild_coordinates(&json!({"source_commit":"source", "source_base":"cut", "source_base_reason":"original cut", "expected_tip":"tip"})).unwrap(),
            ("source", "cut", "original cut", "tip")
        );
    }

    #[tokio::test]
    async fn rebuild_dispatch_denies_inherited_and_default_branches_before_store_access() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("rebuild-inherited.db").await);
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
               VALUES ('proj-1','default','Project','proj','/repo','main',1,1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('issue-1','proj-1',1,'Issue','active',1,1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('exec-1','recipe-default','issue-1','proj-1','running',1,1);
             INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, base_branch, uri_segment, created_at, updated_at)
               VALUES ('parent','exec-1','builder','issue-1','proj-1','running','agent/parent','main','builder',1,1);
             INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, parent_job_id, agent_config_id, status, branch, base_branch, uri_segment, created_at, updated_at)
               VALUES ('child','exec-1','reviewer','issue-1','proj-1','parent','workflow','running','agent/parent','main','reviewer',1,1);"
        ).await.unwrap();
        let mut snapshot: cairn_core::models::ExecutionSnapshot = serde_json::from_str(
            &crate::test_support::shipping_execution_snapshot_json("issue-1", "proj-1"),
        )
        .unwrap();
        snapshot.recipe.id = "recipe-default".into();
        let node = &mut snapshot.recipe.nodes[0];
        node.id = "reviewer".into();
        node.agent_config.as_mut().unwrap().git_config = Some(cairn_core::models::AgentGitConfig {
            branch_mode: cairn_core::models::BranchMode::Inherit,
            ..Default::default()
        });
        db.execute(
            "UPDATE executions SET snapshot=?1 WHERE id='exec-1'",
            (serde_json::to_string(&snapshot).unwrap(),),
        )
        .await
        .unwrap();
        let rows = crate::NodeRebaseRows::read(&db, "proj", 1, 1, "reviewer")
            .await
            .unwrap();
        assert_eq!(rows.job_id, "child");
        assert_eq!(rows.branch.as_deref(), Some("agent/parent"));
        let root = tempfile::tempdir().unwrap();
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(
                db.clone(),
                Arc::new(SearchIndex::open_or_create(root.path().join("search")).unwrap()),
            )),
            Arc::new(TestServicesBuilder::new().build()),
            root.path().to_path_buf(),
            crate::test_support::test_surface_ports(),
        )
        .build();
        let item = ChangeItem {
            target: "cairn://p/proj/1/1/reviewer/rebase".into(),
            mode: ChangeMode::Patch,
            payload: Some(serde_json::json!({
                "action":"rebuild",
                "source_base_reason":"original cut",
                "source_base":"123456789abcdef0123456789abcdef012345678",
                "source_commit":"0123456789abcdef0123456789abcdef01234567",
                "expected_tip":"abcdef0123456789abcdef0123456789abcdef01"
            })),
        };
        let request = McpCallbackRequest {
            thread_id: None,
            cwd: String::new(),
            run_id: None,
            tool: "write".into(),
            payload: serde_json::Value::Null,
            tool_use_id: None,
            answer_bound_ms: None,
            origin: Some(cairn_common::protocol::DispatchOrigin::DesktopOperator),
            callback_id: None,
        };
        let resource = CairnResource::NodeRebase {
            project: "proj".into(),
            number: 1,
            exec_seq: 1,
            node_id: "reviewer".into(),
        };
        let error = dispatch(&orch, &request, 0, &item, false, &resource)
            .await
            .unwrap_err();
        assert!(
            format!("{error:?}").contains("inherits the upstream branch"),
            "{error:?}"
        );
        db.execute_script(
            "UPDATE jobs SET branch='main', base_branch='agent/parent' WHERE id='child';",
        )
        .await
        .unwrap();
        let error = dispatch(&orch, &request, 0, &item, false, &resource)
            .await
            .unwrap_err();
        assert!(format!("{error:?}").contains("default branch"), "{error:?}");

        db.execute_script(
            "UPDATE jobs SET parent_job_id=NULL, branch='agent/parent', base_branch='main' WHERE id='child';",
        )
        .await
        .unwrap();
        let error = dispatch(&orch, &request, 0, &item, false, &resource)
            .await
            .unwrap_err();
        assert!(
            format!("{error:?}").contains("did not mint an isolated branch"),
            "{error:?}"
        );
    }

    async fn catch_up_fixture(
        name: &str,
    ) -> (Arc<cairn_core_base::storage::LocalDb>, Orchestrator) {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db(name).await);
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
               VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'main', 1, 1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('issue-1', 'proj-1', 1, 'Issue', 'active', 1, 1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('exec-1', 'recipe-default', 'issue-1', 'proj-1', 'running', 1, 1);
             INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, base_branch, uri_segment, created_at, updated_at)
               VALUES ('job-1', 'exec-1', 'node', 'issue-1', 'proj-1', 'running', 'agent/one', 'main', 'builder', 1, 1);
             INSERT INTO jobs (id, execution_id, issue_id, project_id, status, branch, base_branch, uri_segment, created_at, updated_at)
               VALUES ('done', 'exec-1', 'issue-1', 'proj-1', 'complete', 'agent/done', 'agent/one', 'done', 1, 1),
                      ('gone', 'exec-1', 'issue-1', 'proj-1', 'cancelled', 'agent/gone', 'agent/one', 'gone', 1, 1),
                      ('broke', 'exec-1', 'issue-1', 'proj-1', 'failed', 'agent/broke', 'agent/one', 'broke', 1, 1);",
        )
        .await
        .unwrap();
        let root = tempfile::tempdir().unwrap().keep();
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(
                db.clone(),
                Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap()),
            )),
            Arc::new(TestServicesBuilder::new().build()),
            root,
            crate::test_support::test_surface_ports(),
        )
        .build();
        (db, orch)
    }

    fn run_less_request() -> McpCallbackRequest {
        McpCallbackRequest {
            callback_id: None,
            thread_id: None,
            cwd: String::new(),
            run_id: None,
            tool: "write".into(),
            payload: serde_json::Value::Null,
            tool_use_id: None,
            answer_bound_ms: None,
            origin: None,
        }
    }

    fn catch_up_item() -> ChangeItem {
        ChangeItem {
            target: "cairn://p/proj/1/1/builder/rebase".into(),
            mode: ChangeMode::Patch,
            payload: Some(serde_json::json!({"action": "catch-up-mode", "mode": "merge"})),
        }
    }

    fn builder_rebase() -> CairnResource {
        CairnResource::NodeRebase {
            project: "proj".into(),
            number: 1,
            exec_seq: 1,
            node_id: "builder".into(),
        }
    }

    struct CatchUpStore {
        db: Arc<cairn_core_base::storage::LocalDb>,
        orch: Orchestrator,
        store: std::path::PathBuf,
        base: String,
        branch_tip: String,
        main_ahead: String,
        _dirs: [tempfile::TempDir; 3],
    }

    async fn catch_up_store(bin: &str, name: &str) -> CatchUpStore {
        let home = tempfile::tempdir().unwrap();
        let repo = tempfile::tempdir().unwrap();
        let workspaces = tempfile::tempdir().unwrap();
        let git = |args: &[&str]| {
            let out = cairn_core::internal::env::git()
                .args(args)
                .current_dir(repo.path())
                .output()
                .unwrap();
            assert!(out.status.success(), "git {args:?}");
        };
        std::fs::write(repo.path().join("shared.txt"), "original\n").unwrap();
        git(&["init", "-q", "-b", "main"]);
        git(&["config", "user.email", "tests@cairn.local"]);
        git(&["config", "user.name", "Cairn tests"]);
        git(&["add", "-A"]);
        git(&["commit", "-q", "-m", "base"]);

        let jj = cairn_core_base::jj::environment(bin, home.path());
        let store = cairn_core_base::jj::project_store_dir(home.path(), repo.path());
        cairn_core_base::jj::ensure_project_store(&jj, &store, repo.path()).unwrap();
        let ws = workspaces.path().join("one");
        cairn_core_base::jj::add_workspace(&jj, &store, &ws, "agent/one", "main", None).unwrap();
        std::fs::write(ws.join("shared.txt"), "branch\n").unwrap();
        cairn_core_base::jj::seal(&jj, &ws, "edit shared.txt", None).unwrap();
        let base = cairn_core_base::jj::bookmark_commit(&jj, &store, "main").unwrap();
        let branch_tip = cairn_core_base::jj::bookmark_commit(&jj, &store, "agent/one").unwrap();
        assert_ne!(base, branch_tip);
        let next = workspaces.path().join("next");
        cairn_core_base::jj::add_workspace(&jj, &store, &next, "agent/next", "main", None).unwrap();
        std::fs::create_dir_all(next.join("src")).unwrap();
        std::fs::write(next.join("src/a.rs"), "// a base change\n").unwrap();
        cairn_core_base::jj::seal(&jj, &next, "base change", None).unwrap();
        let main_ahead = cairn_core_base::jj::bookmark_commit(&jj, &store, "agent/next").unwrap();
        jj.run(
            &store,
            &[
                "bookmark",
                "set",
                "main",
                "-r",
                &main_ahead,
                "--ignore-working-copy",
            ],
            "advance main",
        )
        .unwrap();
        assert_ne!(main_ahead, base);

        let db = Arc::new(cairn_core_base::storage::migrated_test_db(name).await);
        let repo_sql = repo.path().to_string_lossy().replace('\'', "''");
        let snapshot = serde_json::json!({
            "recipe": {
                "id": "recipe-default", "name": "Recipe", "description": null,
                "trigger": "manual", "nodes": [], "edges": []
            },
            "agents": {
                "builder": {
                    "id": "builder", "name": "Builder", "description": "Builder",
                    "prompt": "prompt", "tools": [], "disallowedTools": null,
                    "skills": null, "fence": "ask"
                }
            },
            "skills": {},
            "triggerContext": {
                "issueId": "issue-1", "projectId": "proj-1", "triggerType": "manual"
            },
            "delegatedPackets": [],
            "createdAt": 1
        })
        .to_string()
        .replace('\'', "''");
        db.execute_script(format!(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
               VALUES ('proj-1', 'default', 'Project', 'proj', '{repo_sql}', 'main', 1, 1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('issue-1', 'proj-1', 1, 'Issue', 'active', 1, 1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
               VALUES ('exec-1', 'recipe-default', 'issue-1', 'proj-1', 'running', 1, 1, '{snapshot}');
             INSERT INTO jobs (id, execution_id, recipe_node_id, agent_config_id, issue_id, project_id, status, branch, base_branch, uri_segment, created_at, updated_at)
               VALUES ('job-1', 'exec-1', 'builder', 'builder', 'issue-1', 'proj-1', 'running', 'agent/one', 'main', 'builder', 1, 1);
             INSERT INTO jobs (id, execution_id, issue_id, project_id, status, branch, base_branch, uri_segment, created_at, updated_at)
               VALUES ('done', 'exec-1', 'issue-1', 'proj-1', 'complete', 'agent/done', 'agent/one', 'done', 1, 1),
                      ('gone', 'exec-1', 'issue-1', 'proj-1', 'cancelled', 'agent/gone', 'agent/one', 'gone', 1, 1),
                      ('broke', 'exec-1', 'issue-1', 'proj-1', 'failed', 'agent/broke', 'agent/one', 'broke', 1, 1);
             INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at)
               VALUES ('run-1', 'issue-1', 'proj-1', 'job-1', 'live', 1, 1);"
        ))
        .await
        .unwrap();
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(
                db.clone(),
                Arc::new(SearchIndex::open_or_create(home.path().join("search")).unwrap()),
            )),
            Arc::new(TestServicesBuilder::new().build()),
            home.path().to_path_buf(),
            crate::test_support::test_surface_ports(),
        )
        .jj_binary_path(bin)
        .build();
        CatchUpStore {
            db,
            orch,
            store,
            base,
            branch_tip,
            main_ahead,
            _dirs: [home, repo, workspaces],
        }
    }

    impl CatchUpStore {
        async fn mode(&self) -> Option<cairn_core::internal::orchestrator::catch_up::CatchUpMode> {
            cairn_core::internal::orchestrator::catch_up::mode_for(
                &self.db,
                "proj-1",
                &self.store,
                "agent/one",
            )
            .await
            .unwrap()
        }

        async fn permission_requests(&self) -> i64 {
            use cairn_core_base::storage::RowExt;
            self.db
                .query_one("SELECT COUNT(*) FROM permission_requests", (), |row| {
                    row.i64(0)
                })
                .await
                .unwrap()
        }
    }

    fn as_run(changes: serde_json::Value) -> McpCallbackRequest {
        McpCallbackRequest {
            run_id: Some("run-1".into()),
            tool_use_id: Some(uuid::Uuid::new_v4().to_string()),
            payload: serde_json::json!({ "changes": changes }),
            ..run_less_request()
        }
    }

    fn catch_up_change(reviewed_through: &str) -> serde_json::Value {
        serde_json::json!([{
            "target": "cairn://p/proj/1/1/builder/rebase",
            "mode": "patch",
            "payload": {
                "action": "catch-up-mode",
                "mode": "merge",
                "reviewed_through": reviewed_through,
                "review_paths": ["src/**"],
            },
        }])
    }

    #[tokio::test]
    async fn a_review_mark_outside_the_default_branch_is_refused_before_any_card() {
        let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
            return;
        };
        let s = catch_up_store(&bin, "catch-up-bad-mark.db").await;
        cairn_mcp::handlers::write::handle_write(&s.orch, &as_run(catch_up_change("nope"))).await;
        assert_eq!(s.permission_requests().await, 0);
    }

    async fn approve_catch_up(s: &CatchUpStore, mark: &str) {
        use cairn_core::internal::authorization::permission::{
            resolve_permission_request, testing::desktop_approval, PermissionAnswer,
            PermissionDecision,
        };
        let request = as_run(catch_up_change(mark));

        let write = {
            let (orch, request) = (s.orch.clone(), request.clone());
            cairn_common::task::spawn(async move {
                cairn_mcp::handlers::write::handle_write(&orch, &request).await
            })
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while s.permission_requests().await == 0 {
            if write.is_finished() {
                panic!("the write ended without a card: {}", write.await.unwrap());
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the write never raised its card"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(s.permission_requests().await, 1, "exactly one card");
        assert!(s.mode().await.is_none(), "nothing is set before approval");
        let (request_id, tool_input) =
            s.db.query_one(
                "SELECT id, tool_input FROM permission_requests",
                (),
                |row| {
                    use cairn_core_base::storage::RowExt;
                    Ok((row.text(0)?, row.text(1)?))
                },
            )
            .await
            .unwrap();
        assert!(
            tool_input.contains(mark),
            "the card names the resolved mark: {tool_input}"
        );

        resolve_permission_request(
            &s.orch,
            &request_id,
            PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval()),
        )
        .await
        .unwrap();
        let mut result = write.await.unwrap();
        if result.contains("suspended pending authority approval") {
            result = cairn_mcp::handlers::write::handle_write(&s.orch, &request).await;
        }
        assert!(result.contains("now catches up by merge"), "{result}");
        let mode = s.mode().await.expect("the approval set the mode");
        assert_eq!(mode.reviewed_through, mark);
        assert_eq!(mode.review_paths, vec!["src/**".to_string()]);
        assert_eq!(s.permission_requests().await, 1, "still the one card");
    }

    fn instructed_mark(message: &str) -> String {
        let start = message
            .find("through:\"")
            .unwrap_or_else(|| panic!("no mark-reviewed instruction: {message}"))
            + "through:\"".len();
        let end = message[start..].find('"').unwrap();
        message[start..start + end].to_string()
    }

    fn mark_reviewed_change(through: &str) -> serde_json::Value {
        serde_json::json!([{
            "target": "cairn://p/proj/1/1/builder/rebase",
            "mode": "patch",
            "payload": {"action": "mark-reviewed", "through": through},
        }])
    }

    async fn merge_mode(
        s: &CatchUpStore,
    ) -> cairn_core::internal::orchestrator::catch_up::CatchUpMode {
        cairn_core::internal::orchestrator::catch_up::set(
            &s.db,
            cairn_core::internal::orchestrator::catch_up::SetCatchUpMode {
                project_id: "proj-1",
                store: &s.store,
                bookmark: "agent/one",
                job_id: "job-1",
                actor: "operator",
                review_paths: &["src/**".to_string()],
                reviewed_through: &s.base,
            },
        )
        .await
        .unwrap()
    }

    async fn follow_mark_instruction(s: &CatchUpStore, message: &str, expected: &str) {
        let through = instructed_mark(message);
        assert_eq!(through, expected, "{message}");
        cairn_mcp::handlers::write::handle_write(&s.orch, &as_run(mark_reviewed_change(&through)))
            .await;
        assert_eq!(s.mode().await.unwrap().reviewed_through, expected);
    }

    #[tokio::test]
    async fn the_landing_refusals_mark_reviewed_instruction_succeeds_as_written() {
        let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
            return;
        };
        let s = catch_up_store(&bin, "catch-up-landing-instruction.db").await;
        let mode = merge_mode(&s).await;
        let jj = cairn_core_base::jj::environment(&s.orch.jj_binary_path, &s.orch.config_dir);
        let refusal = cairn_core::internal::orchestrator::catch_up::landing_review_gate(
            &s.orch,
            &mode,
            &jj,
            &s.store,
            "main",
            &s.main_ahead,
        )
        .await
        .unwrap_err();

        follow_mark_instruction(&s, &refusal, &s.main_ahead).await;
        let mode = s.mode().await.unwrap();
        cairn_core::internal::orchestrator::catch_up::landing_review_gate(
            &s.orch,
            &mode,
            &jj,
            &s.store,
            "main",
            &s.main_ahead,
        )
        .await
        .expect("the reviewed base no longer blocks the landing");
    }

    #[tokio::test]
    async fn the_merge_notes_mark_reviewed_instruction_succeeds_as_written() {
        let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
            return;
        };
        let s = catch_up_store(&bin, "catch-up-parent-instruction.db").await;
        let jj = cairn_core_base::jj::environment(&s.orch.jj_binary_path, &s.orch.config_dir);
        let parent_ws = s._dirs[2].path().join("parent");
        cairn_core_base::jj::add_workspace(
            &jj,
            &s.store,
            &parent_ws,
            "agent/parent",
            &s.base,
            None,
        )
        .unwrap();
        std::fs::create_dir_all(parent_ws.join("src")).unwrap();
        std::fs::write(parent_ws.join("src/parent.rs"), "// parent change\n").unwrap();
        cairn_core_base::jj::seal(&jj, &parent_ws, "parent change", None).unwrap();
        let parent_tip =
            cairn_core_base::jj::bookmark_commit(&jj, &s.store, "agent/parent").unwrap();
        assert!(!cairn_core_base::jj::revset_descends_from(
            &jj,
            &s.store,
            "main",
            &parent_tip
        ));
        assert!(!cairn_core_base::jj::revset_descends_from(
            &jj,
            &s.store,
            &parent_tip,
            &s.main_ahead
        ));
        s.db.execute_script("UPDATE jobs SET base_branch='agent/parent' WHERE id='job-1';")
            .await
            .unwrap();

        merge_mode(&s).await;
        let page = crate::read_node_rebase(
            &s.orch,
            "proj",
            1,
            1,
            "builder",
            &[],
            cairn_core_base::resource_support::paging::ReadLimits::Paged,
        )
        .await
        .unwrap();
        let refusal = cairn_core::internal::orchestrator::catch_up::landing_review_gate(
            &s.orch,
            &s.mode().await.unwrap(),
            &jj,
            &s.store,
            "agent/parent",
            &parent_tip,
        )
        .await
        .unwrap_err();
        assert_eq!(instructed_mark(&refusal), parent_tip);

        let merged = cairn_core_base::jj::MergedCatchUp {
            merge: s.branch_tip.clone(),
            old_base: s.base.clone(),
            new_base: parent_tip.clone(),
            resolved: false,
        };
        let note = cairn_core::internal::orchestrator::catch_up::merge_note(
            "agent/one",
            "agent/parent",
            &merged,
            &["src/parent.rs".to_string()],
            &[],
        );
        follow_mark_instruction(&s, &note, &parent_tip).await;
        cairn_core::internal::orchestrator::catch_up::landing_review_gate(
            &s.orch,
            &s.mode().await.unwrap(),
            &jj,
            &s.store,
            "agent/parent",
            &parent_tip,
        )
        .await
        .expect("reviewing the parent clears the landing gate");
        assert_eq!(instructed_mark(&page), parent_tip, "{page}");
        cairn_mcp::handlers::write::handle_write(
            &s.orch,
            &as_run(mark_reviewed_change(&s.main_ahead)),
        )
        .await;
        assert_eq!(s.mode().await.unwrap().reviewed_through, parent_tip);

        cairn_mcp::handlers::write::handle_write(&s.orch, &as_run(mark_reviewed_change(&s.base)))
            .await;
        cairn_core::internal::orchestrator::catch_up::clear(
            &s.db,
            "proj-1",
            &s.store,
            "agent/one",
            "operator",
            "reset for approval",
        )
        .await
        .unwrap();
        cairn_mcp::handlers::write::handle_write(&s.orch, &as_run(catch_up_change(&s.main_ahead)))
            .await;
        assert_eq!(s.permission_requests().await, 0);
        assert!(s.mode().await.is_none());
        approve_catch_up(&s, &parent_tip).await;
    }

    #[tokio::test]
    async fn a_branch_carrying_only_a_lagging_local_default_is_behind_origin() {
        let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
            return;
        };
        let s = catch_up_store(&bin, "rebase-lagging-default.db").await;
        let repo = s._dirs[1].path();
        let jj = cairn_core_base::jj::environment(&s.orch.jj_binary_path, &s.orch.config_dir);
        jj.run(
            &s.store,
            &[
                "bookmark",
                "set",
                "main",
                "-r",
                &s.base,
                "--allow-backwards",
                "--ignore-working-copy",
            ],
            "leave local main behind",
        )
        .unwrap();
        cairn_core_base::jj::create_bookmark_at(&jj, &s.store, "agent/parent", &s.base).unwrap();
        cairn_vcs::jj::testing::git(repo, &["remote", "add", "origin", "/fixture/origin"]);
        cairn_vcs::jj::testing::git(
            repo,
            &["update-ref", "refs/remotes/origin/main", &s.main_ahead],
        );
        cairn_core_base::jj::import_git_with_remote_authority(&jj, &s.store, "main").unwrap();
        assert_eq!(
            cairn_core_base::jj::bookmark_commit(&jj, &s.store, "main").as_deref(),
            Some(s.base.as_str()),
            "the premise: the local default lags origin"
        );
        let page = || {
            crate::read_node_rebase(
                &s.orch,
                "proj",
                1,
                1,
                "builder",
                &[],
                cairn_core_base::resource_support::paging::ReadLimits::Paged,
            )
        };

        let behind = page().await.unwrap();
        assert!(behind.contains(&s.main_ahead), "{behind}");
        assert!(!behind.contains("already carries"), "{behind}");

        s.db.execute_script("UPDATE jobs SET base_branch='agent/parent' WHERE id='job-1';")
            .await
            .unwrap();
        let stacked = page().await.unwrap();
        assert!(
            stacked.contains("already carries `agent/parent`") && stacked.contains(&s.base),
            "{stacked}"
        );
    }

    #[tokio::test]
    async fn catch_up_mode_is_open_to_a_branch_other_work_was_cut_from() {
        let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
            return;
        };
        let s = catch_up_store(&bin, "catch-up-with-children.db").await;
        let (db, orch) = (&s.db, &s.orch);
        let (request, item, resource) = (run_less_request(), catch_up_item(), builder_rebase());

        for live in [false, true] {
            if live {
                db.execute_script(
                    "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, branch, base_branch, uri_segment, created_at, updated_at)
                       VALUES ('live', 'exec-1', 'issue-1', 'proj-1', 'running', 'agent/live', 'agent/one', 'live', 1, 1);",
                )
                .await
                .unwrap();
            }
            match rebase_authority(orch, &request, &item).await {
                Some(Prepared::Authority(authority)) => {
                    assert!(
                        authority.summary.contains("agent/one"),
                        "{}",
                        authority.summary
                    );
                    assert!(authority.summary.contains(&s.base), "{}", authority.summary);
                }
                other => {
                    panic!("preparation names the operator's authority (live={live}): {other:?}")
                }
            }
            dispatch(orch, &request, 0, &item, true, &resource)
                .await
                .unwrap()
                .unwrap();
        }

        dispatch(orch, &request, 0, &item, false, &resource)
            .await
            .unwrap_err();
        assert!(s.mode().await.is_none());
    }

    #[tokio::test]
    async fn catch_up_mode_refuses_the_default_branch_before_any_card() {
        let (db, orch) = catch_up_fixture("catch-up-default.db").await;
        db.execute_script("UPDATE jobs SET branch = 'main' WHERE id = 'job-1';")
            .await
            .unwrap();
        let (request, item, resource) = (run_less_request(), catch_up_item(), builder_rebase());
        match rebase_authority(&orch, &request, &item).await {
            Some(Prepared::Refused(reason)) => {
                assert!(reason.contains("default branch"), "{reason}")
            }
            other => panic!("the default branch is refused in preparation: {other:?}"),
        }
        let error = dispatch(&orch, &request, 0, &item, true, &resource)
            .await
            .unwrap_err();
        assert!(format!("{error:?}").contains("default branch"), "{error:?}");
    }

    const HEAD: &str = "0123456789abcdef0123456789abcdef01234567";

    fn dismissal(extra: serde_json::Value) -> serde_json::Value {
        let mut payload = serde_json::json!({
            "action": "dismiss-acceptance",
            "acceptance_id": "acceptance-1",
            "expected_head": HEAD,
            "reason": "  the install was superseded by the owner's own rewrite  ",
        });
        for (key, value) in extra.as_object().unwrap() {
            payload[key] = value.clone();
        }
        payload
    }

    #[test]
    fn a_dismissal_names_the_row_the_full_head_and_a_trimmed_reason() {
        assert_eq!(
            parse_rebase_action(&dismissal(serde_json::json!({}))).unwrap(),
            RebaseAction::DismissAcceptance(Dismissal {
                acceptance_id: "acceptance-1",
                expected_head: HEAD,
                reason: "the install was superseded by the owner's own rewrite",
            })
        );
        let sha256 = "a".repeat(64);
        assert!(
            parse_rebase_action(&dismissal(serde_json::json!({"expected_head": sha256}))).is_ok()
        );
    }

    #[test]
    fn a_dismissal_missing_any_coordinate_is_refused_by_name() {
        for key in DISMISSAL_KEYS {
            let mut payload = dismissal(serde_json::json!({}));
            payload.as_object_mut().unwrap().remove(key);
            let error = parse_rebase_action(&payload).unwrap_err();
            assert!(
                error.contains(&format!("payload.{key} is required")),
                "{error}"
            );
            for blank in ["", "   "] {
                let error =
                    parse_rebase_action(&dismissal(serde_json::json!({ key: blank }))).unwrap_err();
                assert!(
                    error.contains(&format!("payload.{key}")),
                    "{key}={blank:?}: {error}"
                );
            }
        }
    }

    #[test]
    fn a_dismissal_needs_the_literal_full_head_never_a_prefix_or_a_name() {
        let heads: Vec<String> = vec![HEAD[..12].to_string(), HEAD.to_uppercase()];
        for head in heads {
            let error =
                parse_rebase_action(&dismissal(serde_json::json!({ "expected_head": head })))
                    .unwrap_err();
            assert!(error.contains("full current commit id"), "{head}: {error}");
        }
    }

    #[test]
    #[allow(clippy::single_element_loop)]
    fn a_dismissal_carries_no_replay_or_fast_forward_key() {
        for (key, value) in [("fingerprint", "fp")] {
            let error =
                parse_rebase_action(&dismissal(serde_json::json!({ key: value }))).unwrap_err();
            assert!(
                error.contains(&format!(
                    "payload.{key} does not apply to action:'dismiss-acceptance'"
                )),
                "{error}"
            );
        }
    }

    #[test]
    fn an_overlong_reason_is_refused() {
        let reason = "x".repeat(MAX_DISMISSAL_REASON_CHARS + 1);
        let error =
            parse_rebase_action(&dismissal(serde_json::json!({ "reason": reason }))).unwrap_err();
        assert!(error.contains("payload.reason is longer than"), "{error}");
    }

    #[test]
    fn withdrawing_an_integration_requires_exact_replay_coordinates() {
        let full = "a".repeat(40);
        let mut payload = serde_json::json!({
            "action": "replay",
            "withdraw_integration": {"claims": [{"claim": full, "base": full}], "expected_head": full}
        });
        assert!(matches!(
            parse_rebase_action(&payload),
            Ok(RebaseAction::Replay {
                withdrawal: Some(_),
                ..
            })
        ));
        payload["action"] = "fast-forward-from-origin".into();
        assert!(parse_rebase_action(&payload).is_err());
        payload["action"] = "replay".into();
        payload["withdraw_integration"]["expected_head"] = "aabb".into();
        assert!(parse_rebase_action(&payload).is_err());
    }

    #[test]
    fn the_replay_and_fast_forward_shapes_are_unchanged() {
        assert_eq!(
            parse_rebase_action(&serde_json::json!({
                "action": "replay",
                "fingerprint": "fp",
                "resolution": "take-committed-tip",
                "drop_incoming_reason": "moot",
            }))
            .unwrap(),
            RebaseAction::Replay {
                fingerprint: Some("fp"),
                take_committed_tip: true,
                drop_incoming_reason: Some("moot"),
                withdrawal: None,
                cancel_holding_batch: false,
            }
        );
        assert_eq!(
            parse_rebase_action(
                &serde_json::json!({"action": "replay", "cancel_holding_batch": true})
            )
            .unwrap(),
            RebaseAction::Replay {
                fingerprint: None,
                take_committed_tip: false,
                drop_incoming_reason: None,
                cancel_holding_batch: true,
                withdrawal: None,
            }
        );
        assert_eq!(
            parse_rebase_action(
                &serde_json::json!({"action": "fast-forward-from-origin", "branch": "base"})
            )
            .unwrap(),
            RebaseAction::FastForwardFromOrigin { base: true }
        );
        assert_eq!(
            parse_rebase_action(&serde_json::json!({"action": "merge-origin"})).unwrap(),
            RebaseAction::MergeOrigin
        );
        for (payload, expected) in [
            (serde_json::json!({"action": "undo"}), "payload.action must be 'replay', 'fast-forward-from-origin', 'merge-origin', 'repair', 'regenerate', 'rebuild', 'catch-up-mode', 'mark-reviewed' or 'dismiss-acceptance', got 'undo'"),
            (serde_json::json!({"action": "merge-origin", "branch": "base"}), "payload.branch does not apply to action:'merge-origin', which merges origin's copy of this node's own branch (or, for a stewarding round, of its PR's head branch) into the store's and takes nothing else"),
            (serde_json::json!({"action": "replay", "branch": "base"}), "payload.branch applies only to fast-forward-from-origin"),
            (serde_json::json!({"action": "replay", "resolution": "ours"}), "payload.resolution must be 'take-committed-tip' when provided"),
            (serde_json::json!({"action": "replay", "cancel_holding_batch": "yes"}), "payload.cancel_holding_batch is true or false"),
            (serde_json::json!({"action": "fast-forward-from-origin", "cancel_holding_batch": true}), "payload.cancel_holding_batch applies only to replay: it cancels the run batch holding this branch at the mutation boundary, then requests the replay"),
        ] {
            assert_eq!(parse_rebase_action(&payload).unwrap_err(), expected);
        }
        assert!(parse_rebase_action(
            &serde_json::json!({"action": "replay", "drop_incoming_reason": "moot"})
        )
        .unwrap_err()
        .contains("a plain replay drops nothing"));
    }

    #[test]
    fn a_regenerate_carries_no_other_action_key() {
        assert_eq!(
            parse_rebase_action(&serde_json::json!({"action": "regenerate"})).unwrap(),
            RebaseAction::Regenerate
        );
        let error = parse_rebase_action(&serde_json::json!({
            "action": "regenerate",
            "fingerprint": "fp",
        }))
        .unwrap_err();
        assert!(
            error.contains("does not apply to action:'regenerate'"),
            "{error}"
        );
    }

    #[test]
    fn a_repair_carries_no_other_action_key() {
        assert_eq!(
            parse_rebase_action(&serde_json::json!({"action": "repair"})).unwrap(),
            RebaseAction::Repair
        );
        for key in REPLAY_AND_FAST_FORWARD_KEYS {
            let error = parse_rebase_action(&serde_json::json!({"action": "repair", key: "base"}))
                .unwrap_err();
            assert!(
                error.contains(&format!("payload.{key} does not apply to action:'repair'")),
                "{error}"
            );
        }
        for key in DISMISSAL_KEYS {
            assert_eq!(
                parse_rebase_action(&serde_json::json!({"action": "repair", key: "x"}))
                    .unwrap_err(),
                format!("payload.{key} applies only to action:'dismiss-acceptance'")
            );
        }
    }

    fn debt(id: &str, status: &str) -> AcceptanceDebt {
        AcceptanceDebt {
            id: id.to_string(),
            status: status.to_string(),
            head_before: "b".repeat(40),
            head_after: "c".repeat(40),
            bracket_id: None,
            bracket_bookmark: None,
            bracket_git_ref: None,
        }
    }

    #[test]
    fn an_unreadable_journal_is_unknown_debt_never_none() {
        let section = acceptance_debt_section(&Err("database is locked".to_string()), Some(HEAD));
        assert!(
            section.contains("is unknown") && section.contains("database is locked"),
            "{section}"
        );
    }

    #[test]
    fn an_unknown_row_offers_the_exact_dismissal_and_warns_it_discards_claims() {
        let section = acceptance_debt_section(&Ok(vec![debt("acc-u", "unknown")]), Some(HEAD));
        assert!(
            section.contains(&format!(
                "payload:{{action:\"dismiss-acceptance\",acceptance_id:\"acc-u\",expected_head:\"{HEAD}\",reason:\"...\"}}"
            )),
            "{section}"
        );
        assert!(section.contains(&"b".repeat(40)) && section.contains(&"c".repeat(40)));
    }

    #[test]
    fn a_pending_row_settles_and_is_never_offered_a_dismissal() {
        let section = acceptance_debt_section(&Ok(vec![debt("acc-p", "pending")]), Some(HEAD));
        assert!(section.contains("`acc-p` **pending**"), "{section}");
    }
}
