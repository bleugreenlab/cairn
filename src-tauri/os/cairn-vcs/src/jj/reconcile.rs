use super::*;
use std::path::Path;

pub(crate) fn restore_bookmark(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    expected_current: &str,
    tip: &str,
) -> Result<(), String> {
    super::packed_refs::with_packed_refs_patience_for(
        jj,
        PackedRefs::JjStore(store),
        "restore exact squash source",
        || {
            crate::repoint_bookmark_if_unchanged(
                store,
                branch,
                &[expected_current.to_string()],
                tip,
                "restore exact source after refused squash export",
            )
        },
    )?;
    super::advance::export_accepted_branch(jj, store, branch, tip)
}

pub fn operation_id(jj: &JjEnv, store: &Path) -> Result<String, String> {
    let op_id = jj
        .run(
            store,
            &[
                "op",
                "log",
                "--no-graph",
                "-n",
                "1",
                "-T",
                "id",
                "--ignore-working-copy",
            ],
            "jj op id",
        )
        .map(|s| s.trim().to_string())?;
    if jj.is_budgeted() {
        let snapshot = super::recovery::RollbackSnapshot::capture(store, &op_id);
        jj.ledger().remember(snapshot);
    }
    Ok(op_id)
}

pub fn restore_operation(jj: &JjEnv, store: &Path, op_id: &str) -> Result<(), String> {
    if jj.is_budgeted() {
        return super::recovery::restore_recorded(jj, store, op_id);
    }
    // WHY: patient because every rollback depends on it; restoring one operation twice
    // yields the same view.
    super::packed_refs::with_packed_refs_patience_for(
        jj,
        PackedRefs::JjStore(store),
        "jj op restore",
        || {
            jj.run(
                store,
                &[
                    "op",
                    "restore",
                    "--what",
                    "repo",
                    op_id,
                    "--ignore-working-copy",
                ],
                "jj op restore",
            )
        },
    )?;
    // WHY: the one export naming no expectation: an op restore rewinds every local bookmark
    // at once, so there is no single (branch, commit) to verify.
    export_git_preserving_checkout(jj, store, true, "jj git export (after op restore)")
}

pub(crate) fn restore_operation_and_export(
    jj: &JjEnv,
    store: &Path,
    op_id: &str,
    branch: &str,
    ctx: &str,
) -> Result<(), String> {
    restore_operation(jj, store, op_id)?;
    if jj.is_budgeted() {
        return Ok(());
    }
    super::export_bookmark_advance(jj, store, true, branch, ctx)
}

pub fn reconcile_failure_is_permanent(kind: &str) -> bool {
    matches!(
        kind,
        "immutable_commit" | "ambiguous_divergence" | "missing_bookmark" | MERGE_CATCH_UP_REFUSED
    )
}

pub fn reconcile_failure_kind(error: &str) -> &'static str {
    if error.contains(ROLLBACK_INCOMPLETE) {
        return ROLLBACK_FAILED;
    }
    if is_jj_timeout_error(error) {
        return RECONCILE_TIMEOUT;
    }
    if error.contains(STALE_DIAGNOSIS) {
        return REF_LOCK_STALE;
    }
    if error.starts_with(MERGE_CATCH_UP_REFUSAL) {
        return MERGE_CATCH_UP_REFUSED;
    }
    if error.contains(CONTENTION_DIAGNOSIS) || packed_refs_lock_error(error) {
        return REF_LOCK_CONTENTION;
    }
    let error = error.to_ascii_lowercase();
    if error.contains("immutable") {
        "immutable_commit"
    } else if error.contains(crate::jj::CONFLICTED_NAME_REFUSAL)
        || (error.contains("name `") && error.contains("` is conflicted"))
    {
        "conflicted_bookmark"
    } else if error.contains("ambiguous") || error.contains("divergent") {
        "ambiguous_divergence"
    } else if error.contains("bookmark")
        && (error.contains("missing") || error.contains("not found"))
    {
        "missing_bookmark"
    } else if error.contains("durable base") || error.contains("persist") {
        "persistence"
    } else if error.contains("notify") || error.contains("message") {
        "notification"
    } else {
        "transient_process"
    }
}

pub const RECONCILE_TIMEOUT: &str = "reconcile_timeout";
pub const REF_LOCK_CONTENTION: &str = "ref_lock_contention";
pub const REF_LOCK_STALE: &str = "ref_lock_stale";
pub const ROLLBACK_FAILED: &str = "rollback_failed";

pub const ROLLBACK_INCOMPLETE: &str = "rollback incomplete:";

pub(crate) fn rollback_incomplete(detail: &str) -> String {
    format!("{ROLLBACK_INCOMPLETE} {detail}")
}

pub fn reconcile_failure_is_ref_lock(kind: &str) -> bool {
    kind == REF_LOCK_CONTENTION || kind == REF_LOCK_STALE
}
