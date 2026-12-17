use super::*;
use std::path::Path;

// WHY: jj 0.42 has no non-snapshotting staleness probe, so staleness is classified by error text.
pub fn is_stale_error(msg: &str) -> bool {
    msg.contains("working copy is stale") || msg.contains("behind its branch tip")
}

pub fn is_jj_timeout_error(msg: &str) -> bool {
    (msg.contains(" timed out after ") && msg.contains(" and was killed"))
        || msg.contains("timed out: operation budget exhausted")
}

pub(crate) const LOST_SEAL_MSG: &str =
    "seal captured no change (the working copy was reset under a concurrent store advance)";

pub fn is_lost_seal_error(msg: &str) -> bool {
    msg.contains(LOST_SEAL_MSG)
}

// WHY: omits "behind its branch tip" so `is_stale_error` never matches it: this refusal must
// preserve `@`, which a stale-recovery discard would destroy.
pub const CONFLICTED_BRANCH_SEAL_MSG: &str =
    "seal refused: branch tip carries a recorded conflict; sealing forward would advance onto the conflict";

pub fn is_conflicted_branch_seal_error(msg: &str) -> bool {
    msg.contains(CONFLICTED_BRANCH_SEAL_MSG)
}

pub(crate) const EXPORT_FREEZE_MSG: &str =
    "jj→git export froze: the backing git ref does not match the bookmark it must publish";

pub fn is_export_freeze_error(msg: &str) -> bool {
    msg.contains(EXPORT_FREEZE_MSG)
}

// WHY: no `--ignore-working-copy`: updating the working copy is the operation, and jj refuses the
// flag on commands that must write one.
pub fn update_stale(jj: &JjEnv, ws: &Path) -> Result<(), String> {
    jj.run(
        ws,
        &["workspace", "update-stale"],
        "jj workspace update-stale",
    )
    .map(|_| ())
}

pub(crate) fn run_needing_store_workspace(
    jj: &JjEnv,
    store_dir: &Path,
    args: &[&str],
    ctx: &str,
) -> Result<String, String> {
    match jj.run(store_dir, args, ctx) {
        Err(error) if is_stale_error(&error) => {
            log::info!(
                "{ctx}: the store's default workspace is stale ({error}); refreshing it and \
                 retrying once"
            );
            update_stale(jj, store_dir)?;
            jj.run(store_dir, args, ctx)
        }
        other => other,
    }
}

#[cfg(test)]
mod timeout_tests {
    use super::is_jj_timeout_error;

    #[test]
    fn recognizes_only_bounded_runner_timeout_errors() {
        assert!(is_jj_timeout_error(
            "jj git push timed out after 600s and was killed"
        ));
        assert!(!is_jj_timeout_error(
            "jj git push failed: connection timed out"
        ));
    }
}
