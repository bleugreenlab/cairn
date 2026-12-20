//! The operator's checkout of a project's default branch, left behind a landing.
//!
//! After a landing onto the default branch the checkout repair moves the
//! operator's checkout onto the new commit. It declines, leaving HEAD detached
//! at the previous commit, when the landed commit adds a path at which he holds
//! a file git does not (untracked or ignored) with other contents, because
//! `reset --hard` would destroy it (`cairn_vcs::checkout::untracked_collisions`).
//! That is an ordinary outcome of a landing, and it does not clear by itself:
//! every later reconcile meets the same file. So it is a hold in his
//! notification center, naming the files and what to do, opened once per
//! project and set of files and released when a later reconcile (or a Settings
//! save's own checkout move) puts the checkout on the branch again.
//!
//! A Settings save that lands its own untracked files moves the checkout
//! itself after the landing, so its landing raises nothing here: it lands
//! with `RequestCheckout::ChangedFilesChecked`, and that landing's reconcile
//! does not report. A push that arrives by webhook reports through its
//! caller, which holds the orchestrator.
//!
//! The record lives in this process: after a restart the next landing's
//! reconcile finds the same collision and opens it again, and a Settings save
//! refused meanwhile works it out from the checkout itself.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use crate::merge_requests::helpers::LeftBehind;
use crate::notifications::{ExpectedRelease, Hold, HoldSource, HOLDS_TABLE, RECENT_WINDOW_SECS};
use crate::orchestrator::Orchestrator;

const SOURCE: &str = "stranded_checkout";

#[derive(Clone)]
struct Stranding {
    reason: String,
    local_default_work: bool,
    branch: String,
    opened_at: i64,
    released_at: Option<i64>,
}

/// By project id.
static STRANDED: LazyLock<Mutex<HashMap<String, Stranding>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn stranded() -> std::sync::MutexGuard<'static, HashMap<String, Stranding>> {
    STRANDED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What the person reads: why the checkout stayed behind `default` and what
/// to do, completing "...was left on the previous commit because ".
pub(crate) fn because(default: &str, left: &LeftBehind) -> Option<String> {
    match left {
        LeftBehind::LocalDefaultWork => Some(format!(
            "local {default} contains work not represented by origin/{default}. Cairn left it untouched and uses origin/{default} for agent work. Review the two histories before syncing them"
        )),
        LeftBehind::Untracked(files) => {
            let it = if files.len() == 1 { "it" } else { "them" };
            Some(format!(
                "{default} now adds files where you have {}, which git does not track. Move {it} aside, then run `git checkout {default}`",
                files.join(", ")
            ))
        }
        LeftBehind::Unknown(why) => Some(format!(
            "Cairn could not tell whether {default} adds files you have locally that git does not track ({why}). Check `git status`, then run `git checkout {default}`"
        )),
        // The pre-merge gate refuses tracked edits up front; one that appears
        // after it is the long-standing warning's to report.
        LeftBehind::TrackedEdits => None,
    }
}

/// Take note of where a reconcile after a landing left `project_id`'s
/// checkout: open a hold when it was left behind for a reason the operator
/// must act on, release one when it is on the branch again.
pub(crate) async fn observe(
    orch: &Orchestrator,
    project_id: &str,
    default: &str,
    left: Option<&LeftBehind>,
) {
    let Some(left) = left else {
        release(orch, project_id);
        return;
    };
    let Some(because) = because(default, left) else {
        return;
    };
    let key = project_key(orch, project_id).await;
    let local_default_work = matches!(left, LeftBehind::LocalDefaultWork);
    let reason = if local_default_work {
        format!("{key}: {because}.")
    } else {
        format!("{key}'s checkout was left on the previous commit because {because}.")
    };
    record(orch, project_id, default, reason, local_default_work);
}

async fn project_key(orch: &Orchestrator, project_id: &str) -> String {
    let Ok(db) = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id).await else {
        return "This project".to_string();
    };
    crate::config::project_source_context::ProjectSourceContext::load_in(
        &db,
        &orch.config_dir,
        project_id,
    )
    .await
    .map(|context| context.project_key)
    .unwrap_or_else(|_| "This project".to_string())
}

fn record(
    orch: &Orchestrator,
    project_id: &str,
    default: &str,
    reason: String,
    local_default_work: bool,
) {
    {
        let mut stranded = stranded();
        if stranded
            .get(project_id)
            .is_some_and(|open| open.released_at.is_none() && open.reason == reason)
        {
            return;
        }
        log::warn!("{reason}");
        stranded.insert(
            project_id.to_string(),
            Stranding {
                reason,
                local_default_work,
                branch: default.to_string(),
                opened_at: chrono::Utc::now().timestamp(),
                released_at: None,
            },
        );
    }
    // Registering replaces the source by name, so this is idempotent, and it
    // announces the change.
    orch.register_hold_source(Arc::new(Notices));
    announce(orch, project_id);
}

/// The checkout is on the default branch again.
pub(crate) fn release(orch: &Orchestrator, project_id: &str) {
    release_where(orch, project_id, |_| true);
}

pub(crate) async fn observe_default(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    outcome: &cairn_core_base::jj::BookmarkReconciliation,
) {
    use cairn_core_base::jj::BookmarkReconciliation::*;
    match outcome {
        AheadOfOrigin { .. } | Diverged { .. } | ConflictedUserWork { .. } => {
            observe(
                orch,
                project_id,
                branch,
                Some(&LeftBehind::LocalDefaultWork),
            )
            .await;
        }
        Unchanged { .. } | BehindOrigin { .. } => {
            release_where(orch, project_id, |open| open.local_default_work);
        }
        NoRemote => {}
    }
}

fn release_where(orch: &Orchestrator, project_id: &str, applies: impl FnOnce(&Stranding) -> bool) {
    let released = {
        let mut stranded = stranded();
        match stranded.get_mut(project_id) {
            Some(open) if open.released_at.is_none() && applies(open) => {
                open.released_at = Some(chrono::Utc::now().timestamp());
                true
            }
            _ => false,
        }
    };
    if released {
        announce(orch, project_id);
    }
}

fn announce(orch: &Orchestrator, project_id: &str) {
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({ "table": HOLDS_TABLE, "projectId": project_id }),
    );
}

struct Notices;

impl HoldSource for Notices {
    fn name(&self) -> &'static str {
        SOURCE
    }

    fn holds(&self, project_id: &str) -> Vec<Hold> {
        let now = chrono::Utc::now().timestamp();
        stranded()
            .get(project_id)
            .filter(|stranding| {
                stranding
                    .released_at
                    .is_none_or(|at| now - at < RECENT_WINDOW_SECS)
            })
            .map(|stranding| Hold {
                id: format!("{SOURCE}:{project_id}:{}", stranding.opened_at),
                project_id: Some(project_id.to_string()),
                reason: stranding.reason.clone(),
                expected_release: Some(ExpectedRelease::Text(format!(
                    "When your checkout is on {} again, checked at the next merge or Settings save",
                    stranding.branch
                ))),
                override_label: None,
                source_uri: None,
                opened_at: stranding.opened_at,
                released_at: stranding.released_at,
            })
            .into_iter()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_reason_names_the_files_and_what_to_do() {
        assert_eq!(
            because("main", &LeftBehind::Untracked(vec!["added.rs".into()])).unwrap(),
            "main now adds files where you have added.rs, which git does not track. Move it aside, then run `git checkout main`"
        );
        assert!(because("main", &LeftBehind::Unknown("boom".into()))
            .unwrap()
            .contains("could not tell"));
        assert_eq!(because("main", &LeftBehind::TrackedEdits), None);
    }
}
