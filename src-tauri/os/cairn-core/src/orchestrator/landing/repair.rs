//! Repairing a default branch that a merge outside Cairn left carrying
//! provisional identifiers.
//!
//! The landing binder ([`super::bind`]) numbers `NEXT_*.sql` migrations and a
//! `/// Version NEXT` protocol heading when a branch lands through Cairn. A
//! pull request merged on GitHub skips it, and the default branch then carries
//! the provisional spelling: every branch carried onto it fails its
//! `migrations` check, and every landing that touches an identifier is refused
//! until someone binds them by hand.
//!
//! After each base-branch poll, [`check`] looks once at each new tip of a
//! project's default branch (however it got there, so an outside merge is
//! caught without being recognised as one). A tip carrying a provisional
//! identifier is repaired: [`super::bind::plan_repair`] plans the binding by
//! the binder's own rules against that tip, the plan is sealed under the store
//! lock as one `Bind landing identifiers` commit on a `request/` branch whose
//! only parent is the tip, and that commit lands through the operator-request
//! landing (`land_request_commit`): the provably-human merge policy is
//! enforced, the landing is an exact fast-forward under the store lock and
//! reservation like any other, and its publication is journaled and
//! recovered. A landing that moved the tip first (an in-flight landing taking
//! a number) makes the sealed commit stale; it is discarded and the repair
//! plans again on the new tip, so it binds the next free values after that
//! landing's. The merged issue's filing thread and devops are told what was
//! bound, or why nothing could be.
//!
//! It is safe at any time. A tip with nothing provisional needs nothing, so a
//! second look finds the repaired tip clean. A store that already applied a
//! migration under its `NEXT_` stem adopts the bound number by name on its
//! next boot without running it again (`MigrationRunner::plan`'s adoption in
//! `cairn-db`, pinned by `a_provisional_row_is_adopted_by_name_and_not_re_applied`).

use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;

use cairn_db::turso::params;

use super::bind::{self, BindPlan};
use crate::orchestrator::landing::transaction::RequestLandingError;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

/// How many times a repair seals again after a landing moved the tip first.
const MAX_REPAIR_ATTEMPTS: usize = 3;

/// The thread told about every repair, beside the merged issue's own.
const NOTICE_THREAD: &str = "devops";

/// The request-attempt namespace a repair's branch lives under.
const ATTEMPT_PREFIX: &str = "bind-repair-";

/// Per-process: the last default-branch tip examined for each project's
/// branch. A restart forgets it, and the first poll after looks at the tip
/// once more, which a clean tip answers with nothing.
#[derive(Default)]
pub(crate) struct Examined {
    tips: Mutex<HashMap<(String, String), String>>,
}

impl Examined {
    /// Whether `tip` is new for `branch`, recording it as examined.
    fn first_look(&self, project_id: &str, branch: &str, tip: &str) -> bool {
        let mut tips = self.tips.lock().unwrap_or_else(|e| e.into_inner());
        let key = (project_id.to_string(), branch.to_string());
        if tips.get(&key).map(String::as_str) == Some(tip) {
            return false;
        }
        tips.insert(key, tip.to_string());
        true
    }
}

/// What one repair did.
#[derive(Debug)]
pub enum Repair {
    /// The tip carries nothing provisional.
    Clean,
    /// The bind commit landed on the default branch.
    Landed {
        commit: String,
        /// The tip the commit was sealed on.
        base: String,
        plan: BindPlan,
        provisional: Vec<String>,
    },
    /// Nothing landed.
    Refused {
        provisional: Vec<String>,
        plan: Option<BindPlan>,
        why: String,
    },
}

/// Look at `branch`'s tip once per tip, and repair it if it carries a
/// provisional identifier. Called after each base-branch poll.
pub async fn check(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    repo_path: &Path,
    branch: &str,
) {
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo_path);
    let Ok(tip) = cairn_vcs::resolve_coordinate(&store, branch).await else {
        return;
    };
    if !orch
        .base_branch_sync
        .examined
        .first_look(project_id, branch, &tip)
    {
        return;
    }
    let outcome = repair(orch, db, project_id, repo_path, branch, &tip).await;
    report(orch, db, project_id, repo_path, branch, &tip, &outcome).await;
}

/// Bind every provisional identifier `branch` carries at `tip`, landing the
/// binding as one commit (see the module doc).
pub async fn repair(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    repo_path: &Path,
    branch: &str,
    tip: &str,
) -> Repair {
    let refused = |provisional: Vec<String>, plan: Option<BindPlan>, why: String| Repair::Refused {
        provisional,
        plan,
        why,
    };
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo_path);
    let config = match crate::config::project_source_context::ProjectSourceContext::load_in(
        db,
        &orch.config_dir,
        project_id,
    )
    .await
    {
        Ok(config) => config,
        Err(error) => {
            return refused(
                Vec::new(),
                None,
                format!("the project's config source could not be selected: {error}"),
            )
        }
    };
    let rules_at = |jj: &cairn_core_base::jj::JjEnv, store: &Path, rev: &str| {
        super::identifier_rules(&super::landing_settings_at(
            &config.source(),
            jj,
            store,
            rev,
        ))
    };
    let provisional = match rules_at(&jj, &store, tip).and_then(|rules| {
        bind::with_tip_reader(&jj, &store, tip, |reader| {
            bind::provisional_of(&rules, reader)
        })
    }) {
        Ok(provisional) => provisional,
        Err(error) => return refused(Vec::new(), None, error),
    };
    if provisional.is_empty() {
        return Repair::Clean;
    }
    let mut moved = String::new();
    for _ in 0..MAX_REPAIR_ATTEMPTS {
        let attempt_id = format!("{ATTEMPT_PREFIX}{}", uuid::Uuid::new_v4());
        let request_branch = cairn_core_base::jj::request_branch(&attempt_id);
        let trailer = cairn_core_base::jj::request_attempt_trailer(&attempt_id);
        let sealed = crate::orchestrator::landing::request_branch::seal_request_edits(
            orch,
            project_id,
            &request_branch,
            branch,
            |jj, store, base| {
                let plan = bind::plan_repair(jj, store, base, &rules_at(jj, store, base)?)?;
                if plan.edits.is_empty() {
                    return Ok(None);
                }
                let message = format!("{}\n\n{trailer}", plan.commit_message());
                let edits = plan.edits.iter().map(bind::FileEdit::landing_tree_edit);
                Ok(Some((message, edits.collect(), plan)))
            },
        )
        .await;
        let sealed = match sealed {
            Ok(Some(sealed)) => sealed,
            // Something landed first and bound them already.
            Ok(None) => return Repair::Clean,
            Err(error) => return refused(provisional, None, error),
        };
        #[cfg(any(test, feature = "test-utils"))]
        {
            let hook = AFTER_SEAL.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        let landed = crate::orchestrator::landing::transaction::land_request_commit(
            orch,
            project_id,
            &attempt_id,
            &request_branch,
            bind::BIND_SUBJECT,
            crate::orchestrator::landing::transaction::RequestCheckout::WholeCheckoutClean,
        )
        .await;
        let ended = match &landed {
            Ok(landing) => {
                crate::orchestrator::landing::request_branch::retire_request_branch(
                    orch,
                    project_id,
                    &request_branch,
                    branch,
                    &landing.landed_commit,
                )
                .await
            }
            Err(_) => {
                crate::orchestrator::landing::request_branch::discard_request_branch(
                    orch,
                    project_id,
                    &request_branch,
                    &sealed.commit,
                )
                .await
            }
        };
        if let Err(error) = ended {
            log::warn!("identifier repair: `{request_branch}` was left in the store: {error}");
        }
        match landed {
            Ok(landing) => {
                return Repair::Landed {
                    commit: landing.landed_commit,
                    base: sealed.base,
                    plan: sealed.planned,
                    provisional,
                }
            }
            Err(RequestLandingError::BaseMoved(why)) => moved = why,
            Err(RequestLandingError::PolicyRefused(why) | RequestLandingError::Failed(why)) => {
                return refused(provisional, Some(sealed.planned), why)
            }
        }
    }
    refused(
        provisional,
        None,
        format!(
            "`{branch}` kept moving under the repair, {MAX_REPAIR_ATTEMPTS} times (last: {moved})"
        ),
    )
}

/// Runs once, between a repair's seal and its landing.
#[cfg(any(test, feature = "test-utils"))]
pub static AFTER_SEAL: Mutex<Option<Box<dyn FnOnce() + Send>>> = Mutex::new(None);

/// The merged pull request a provisional identifier came in with.
#[derive(Debug, Clone, PartialEq, Eq)]
struct MergedIssue {
    issue_id: String,
    /// `cairn://p/KEY/N`.
    uri: String,
    parent_thread_id: Option<String>,
}

/// Tell the merged issue (a comment), its filing thread and devops what a
/// repair did. A clean tip says nothing.
async fn report(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    repo_path: &Path,
    branch: &str,
    tip: &str,
    outcome: &Repair,
) {
    let (provisional, body) = match outcome {
        Repair::Clean => return,
        Repair::Landed {
            commit,
            base,
            plan,
            provisional,
        } => (
            provisional,
            format!(
                "[Identifier repair] `{branch}` carried provisional identifiers no landing bound \
                 ({listed}), so every branch carried onto it failed its identifier checks. Cairn \
                 bound them in one commit, `{commit}` on `{base}`: {summary}. Files moved \
                 byte-identical, and a store that already applied a migration under its NEXT \
                 name adopts the number on its next boot without running it again. A merge on \
                 GitHub skips the landing binder; merging through Cairn binds at landing.{notes}",
                listed = provisional.join(", "),
                commit = short(commit),
                base = short(base),
                summary = plan.summary(),
                notes = if plan.notes.is_empty() {
                    String::new()
                } else {
                    format!("\n\n{}", plan.notes.join("\n"))
                },
            ),
        ),
        Repair::Refused {
            provisional,
            plan,
            why,
        } => (
            provisional,
            format!(
                "⛔ [Identifier repair] `{branch}` at `{tip}` carries provisional identifiers no \
                 landing bound ({listed}), and Cairn could not bind them: {why}. Every branch \
                 carried onto `{branch}` fails its identifier checks until they are bound. Bind \
                 them in one change landed through Cairn{planned}.",
                tip = short(tip),
                listed = if provisional.is_empty() {
                    "not read".to_string()
                } else {
                    provisional.join(", ")
                },
                planned = match plan {
                    Some(plan) => format!(
                        "; the binder planned {}:\n\n{}",
                        plan.summary(),
                        plan.notes.join("\n")
                    ),
                    None => String::new(),
                },
            ),
        ),
    };
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo_path);
    let merged = merged_issue(orch, db, project_id, &store, branch, tip, provisional).await;
    if let Repair::Landed { commit, plan, .. } = outcome {
        crate::orchestrator::landing::record::insert_allocations(
            orch,
            project_id,
            merged.as_ref().map(|merged| merged.issue_id.as_str()),
            branch,
            Some(commit),
            plan,
        )
        .await;
    }
    let body = match &merged {
        Some(merged) => format!("{body}\n\nThe identifiers came in with {}.", merged.uri),
        None => body,
    };
    if let Some(merged) = &merged {
        crate::orchestrator::landing::record::comment_on_issue(orch, db, &merged.issue_id, &body)
            .await;
    }
    let mut threads = Vec::new();
    if let Some(thread) = merged.and_then(|merged| merged.parent_thread_id) {
        threads.push(thread);
    }
    match notice_thread(db, project_id).await {
        Ok(Some(devops)) if !threads.contains(&devops) => threads.push(devops),
        Ok(_) => {}
        Err(error) => log::warn!("identifier repair: could not resolve {NOTICE_THREAD}: {error}"),
    }
    use crate::messages::reporters::DEFAULT_BRANCH_WATCH as WATCH;
    for thread in threads {
        if let Err(error) = crate::messages::delivery::append_thread_message(
            orch,
            db,
            &thread,
            crate::messages::delivery::ThreadSender::System {
                name: WATCH.name,
                uri: WATCH.uri,
            },
            &body,
            WATCH.urgency,
        )
        .await
        {
            log::warn!("identifier repair: could not tell thread {thread}: {error}");
        }
    }
}

async fn notice_thread(db: &LocalDb, project_id: &str) -> Result<Option<String>, String> {
    let project_id = project_id.to_string();
    db.read(move |conn| {
        let project_id = project_id.clone();
        Box::pin(async move {
            crate::threads::thread_id_by_home_conn(
                conn,
                &project_id,
                &cairn_uri::ThreadHome::top(NOTICE_THREAD),
            )
            .await
        })
    })
    .await
    .map_err(|error| error.to_string())
}

/// The merged pull request that brought the provisional identifiers onto
/// `branch`: the earliest-merged one whose recorded merge commit contains the
/// commit that first added a provisional file (for a heading alone, the
/// protocol file's latest change). A squash merge's commit is that commit
/// itself; a merge commit descends from it.
async fn merged_issue(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    branch: &str,
    tip: &str,
    provisional: &[String],
) -> Option<MergedIssue> {
    // A heading entry reads `file (`/// Version NEXT`)`; a file entry is a path.
    let introduced = match provisional.iter().find(|entry| !entry.contains(" (")) {
        Some(path) => format!("roots(::{tip} & files({path:?}))"),
        None => {
            let entry = provisional.first()?;
            let file = entry.split(" (").next().unwrap_or(entry);
            format!("latest(::{tip} & files({file:?}))")
        }
    };
    let merged = db
        .query_all(
            "SELECT mr.merged_commit, mr.issue_id, i.number, p.key, i.parent_thread_id
               FROM merge_requests mr
               JOIN issues i ON i.id = mr.issue_id
               JOIN projects p ON p.id = mr.project_id
              WHERE mr.project_id = ?1 AND mr.target_branch = ?2 AND mr.status = 'merged'
                AND mr.merged_commit IS NOT NULL
              ORDER BY mr.merged_at DESC LIMIT 50",
            params![project_id, branch],
            |row| {
                Ok((
                    row.text(0)?,
                    MergedIssue {
                        issue_id: row.text(1)?,
                        uri: format!("cairn://p/{}/{}", row.text(3)?, row.i64(2)?),
                        parent_thread_id: row.opt_text(4)?,
                    },
                ))
            },
        )
        .await
        .map_err(|error| log::warn!("identifier repair: merged requests unreadable: {error}"))
        .ok()?;
    if merged.is_empty() {
        return None;
    }
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let candidates = merged
        .iter()
        .map(|(commit, _)| format!("present({commit})"))
        .collect::<Vec<_>>()
        .join(" | ");
    let revset = format!("({introduced})::{tip} & ({candidates})");
    let found = jj
        .run(
            store,
            &[
                "log",
                "-r",
                &revset,
                "--no-graph",
                "-T",
                "commit_id ++ \"\\n\"",
                "--ignore-working-copy",
            ],
            "jj log (identifier repair's merged request)",
        )
        .map_err(|error| log::warn!("identifier repair: {error}"))
        .ok()?;
    let found: Vec<&str> = found.lines().map(str::trim).collect();
    // Newest-merged first, so the last match is the earliest merge.
    merged
        .into_iter()
        .rev()
        .find(|(commit, _)| found.contains(&commit.as_str()))
        .map(|(_, merged)| merged)
}

fn short(commit: &str) -> &str {
    &commit[..commit.len().min(12)]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_tip_is_examined_once_per_branch() {
        let examined = Examined::default();
        assert!(examined.first_look("p", "main", "a"));
        assert!(!examined.first_look("p", "main", "a"));
        assert!(examined.first_look("p", "release", "a"));
        assert!(examined.first_look("p", "main", "b"));
        assert!(examined.first_look("q", "main", "b"));
    }
}
