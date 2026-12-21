use std::collections::HashSet;
use std::future::Future;
use std::sync::{Mutex, OnceLock};

use cairn_common::requests::{
    ActorFacts, ContributionAct, DependencyStanding, OperatorRequest, RequestKind, RequestState,
};
use cairn_db::storage::upstream_contribution_open::{self as records, StackChoiceRow};
use cairn_db::storage::upstream_contributions::{self as rows, ContributionState};
use cairn_vcs::jj::StoreGit;

use super::blocking;
use crate::models::contribution_filing as stored;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

pub(crate) trait Replay: Sync {
    fn replay(
        &self,
        orch: &Orchestrator,
        db: &LocalDb,
        job_id: &str,
        branch: &str,
    ) -> impl Future<Output = Result<String, String>> + Send;
}

pub(crate) struct BranchReplay;

impl Replay for BranchReplay {
    async fn replay(
        &self,
        orch: &Orchestrator,
        db: &LocalDb,
        job_id: &str,
        branch: &str,
    ) -> Result<String, String> {
        crate::orchestrator::base_advance::request_branch_replay(
            orch, db, job_id, branch, None, false, None,
        )
        .await
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Landing {
    Unreachable,
    Contains,
    Replayed,
}

struct InFlight(String);

fn in_flight() -> &'static Mutex<HashSet<String>> {
    static SET: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    SET.get_or_init(Default::default)
}

impl InFlight {
    fn enter(key: String) -> Option<Self> {
        in_flight()
            .lock()
            .unwrap()
            .insert(key.clone())
            .then_some(Self(key))
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        in_flight().lock().unwrap().remove(&self.0);
    }
}

pub(crate) async fn reconcile_parked(orch: &Orchestrator) {
    reconcile(orch, &BranchReplay, None).await;
}

pub(crate) async fn reconcile_dependents(orch: &Orchestrator, dependency_id: &str) {
    reconcile(orch, &BranchReplay, Some(dependency_id)).await;
}

pub(crate) async fn reconcile<R: Replay>(orch: &Orchestrator, replay: &R, only: Option<&str>) {
    let waiting = match records::waiting_stack_choices(&orch.db.local).await {
        Ok(waiting) => waiting,
        Err(error) => {
            log::warn!("Parked contribution cards not listed: {error}");
            return;
        }
    };
    for row in waiting {
        if let Err(error) = reconcile_one(orch, replay, &row, only).await {
            log::warn!("Parked contribution card {}: {error}", row.request_id);
        }
    }
}

fn shown_closed(request: &OperatorRequest) -> bool {
    request
        .facts
        .as_ref()
        .and_then(|facts| serde_json::from_value::<ActorFacts>(facts.document.clone()).ok())
        .and_then(|facts| facts.upstream_contribution_open)
        .and_then(|open| open.stack)
        .is_some_and(|stack| stack.standing == DependencyStanding::Closed)
}

async fn landing(
    store: std::path::PathBuf,
    base_ref: String,
    merged_sha: String,
    onto_head: String,
    branch: String,
) -> Result<Landing, String> {
    blocking("stack landing read", move || {
        let Some(tip) = cairn_core_base::jj::remote_bookmark_target(
            &store,
            cairn_core_base::jj::READ_ONLY_REMOTE,
            &base_ref,
        )?
        else {
            return Ok(Landing::Unreachable);
        };
        let git = StoreGit::of(&store)?;
        if !git.has_commit(&merged_sha)? || !git.is_ancestor(&merged_sha, &tip)? {
            return Ok(Landing::Unreachable);
        }
        let head = match cairn_vcs::local_bookmark_targets(&store, &branch)?.as_slice() {
            [head] => head.clone(),
            _ => {
                return Err(format!(
                    "the cut branch `{branch}` is absent or conflicted in the store"
                ))
            }
        };
        classify(&git, &tip, &merged_sha, &onto_head, &head)
    })
    .await
}

fn classify(
    git: &StoreGit,
    tip: &str,
    merged_sha: &str,
    onto_head: &str,
    head: &str,
) -> Result<Landing, String> {
    let carries_merge = git.is_ancestor(merged_sha, head)?;
    let dependency_in_upstream = git.is_ancestor(onto_head, tip)?;
    let carries_dependency = git.is_ancestor(onto_head, head)?;
    Ok(
        if carries_merge && (dependency_in_upstream || !carries_dependency) {
            Landing::Replayed
        } else {
            Landing::Contains
        },
    )
}

async fn reconcile_one<R: Replay>(
    orch: &Orchestrator,
    replay: &R,
    row: &StackChoiceRow,
    only: Option<&str>,
) -> Result<(), String> {
    let Some(request) = cairn_db::storage::requests::get_request(&orch.db.local, &row.request_id)
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(());
    };
    if request.kind != RequestKind::UpstreamContribution || request.state != RequestState::Open {
        return Ok(());
    }
    let filing = stored::decode(request.target.as_deref())?;
    let (ContributionAct::Open, Some(open), Some(branch)) =
        (filing.act, filing.open.as_ref(), filing.branch.as_ref())
    else {
        return Ok(());
    };
    let (repo, db) = super::open::project_repo(orch, &filing).await?;
    let Some(onto) =
        crate::upstream_contributions::stack::stacked_unsettled(&db, &filing.execution_id).await?
    else {
        return Ok(());
    };
    if only.is_some_and(|id| id != onto.contribution_id) {
        return Ok(());
    }
    let dependency = rows::get(&db, &onto.contribution_id)
        .await
        .map_err(|error| error.to_string())?;
    let merged_sha = match dependency {
        None => return refresh_closed(orch, &request, &row.request_id).await,
        Some(dependency) if dependency.state == ContributionState::Closed => {
            return refresh_closed(orch, &request, &row.request_id).await
        }
        Some(dependency) if dependency.state == ContributionState::Merged => {
            match dependency.merged_sha {
                Some(sha) => sha,
                None => return Ok(()),
            }
        }
        Some(_) => return Ok(()),
    };
    let observe = || {
        landing(
            repo.store.clone(),
            open.base_ref.clone(),
            merged_sha.clone(),
            onto.head.clone(),
            branch.clone(),
        )
    };
    let mut state = observe().await?;
    if state == Landing::Contains {
        let Some(_flight) = InFlight::enter(format!("{}:{}", row.request_id, onto.head)) else {
            return Ok(());
        };
        records::release_stack_replay(
            &orch.db.local,
            &row.request_id,
            chrono::Utc::now().timestamp_millis(),
        )
        .await
        .map_err(|error| error.to_string())?;
        replay
            .replay(orch, &db, &open.job_id, branch)
            .await
            .map_err(|why| format!("replay onto upstream did not land: {why}"))?;
        state = observe().await?;
    }
    if state != Landing::Replayed {
        return Ok(());
    }
    let policy = super::open::policy(orch, &db, &filing.project_id, &repo.store)
        .await?
        .unwrap_or_default();
    let (store, read_branch) = (repo.store.clone(), branch.clone());
    let head = blocking(
        "store read",
        move || match cairn_vcs::local_bookmark_targets(&store, &read_branch)?.as_slice() {
            [head] => Ok(head.clone()),
            _ => Err(format!(
                "the cut branch `{read_branch}` is absent or conflicted in the store"
            )),
        },
    )
    .await?;
    crate::upstream_contributions::cut::file_contribution_checks(
        orch,
        &filing.project_id,
        &repo.key,
        &open.job_id,
        &filing.execution_id,
        &head,
        &policy,
    )
    .await?;
    records::clear_stack_choice(
        &orch.db.local,
        &row.request_id,
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .map_err(|error| error.to_string())?;
    if let Err(error) =
        super::dependency::release_alone_ref(&repo.store, &filing.execution_id).await
    {
        log::warn!(
            "cut-alone ref of {} not released: {error}",
            filing.execution_id
        );
    }
    super::super::refresh_facts(orch, &row.request_id).await
}

async fn refresh_closed(
    orch: &Orchestrator,
    request: &OperatorRequest,
    request_id: &str,
) -> Result<(), String> {
    if shown_closed(request) {
        return Ok(());
    }
    super::super::refresh_facts(orch, request_id).await
}

#[cfg(test)]
mod tests {
    use super::*;

    struct History {
        dir: tempfile::TempDir,
    }

    impl History {
        fn new() -> Self {
            let dir = tempfile::TempDir::new().unwrap();
            let history = Self { dir };
            history.git(&["init", "-q", "-b", "main"]);
            history.commit("base.txt", "base");
            history.git(&["checkout", "-qb", "feature"]);
            history
        }

        fn git(&self, args: &[&str]) -> String {
            let output = std::process::Command::new("git")
                .current_dir(self.dir.path())
                .args([
                    "-c",
                    "user.name=t",
                    "-c",
                    "user.email=t@t",
                    "-c",
                    "commit.gpgsign=false",
                ])
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8_lossy(&output.stdout).trim().to_string()
        }

        fn commit(&self, path: &str, message: &str) -> String {
            std::fs::write(self.dir.path().join(path), message).unwrap();
            self.git(&["add", "-A"]);
            self.git(&["commit", "-qm", message]);
            self.git(&["rev-parse", "HEAD"])
        }

        fn classify(&self, tip: &str, merged: &str, onto: &str, head: &str) -> Landing {
            let git = StoreGit::at(self.dir.path().join(".git"));
            classify(&git, tip, merged, onto, head).unwrap()
        }

        fn own_commits_onto(&self, target: &str, own: &[&str]) -> String {
            self.git(&["checkout", "-qB", "replayed", target]);
            for commit in own {
                self.git(&["cherry-pick", commit]);
            }
            self.git(&["rev-parse", "HEAD"])
        }

        fn stack(&self) -> (String, String, String, String) {
            let d1 = self.commit("d1.txt", "d1");
            let d2 = self.commit("d2.txt", "d2");
            let s1 = self.commit("s1.txt", "s1");
            let s2 = self.commit("s2.txt", "s2");
            (d1, d2, s1, s2)
        }
    }

    #[test]
    fn a_squash_merged_dependency_is_replayed_only_once_the_cut_sits_on_the_squash() {
        let h = History::new();
        let (_, d2, s1, s2) = h.stack();
        h.git(&["checkout", "-q", "main"]);
        h.git(&["merge", "--squash", &d2]);
        h.git(&["commit", "-qm", "squash"]);
        let squash = h.git(&["rev-parse", "HEAD"]);
        assert_eq!(h.classify(&squash, &squash, &d2, &s2), Landing::Contains);
        let replayed = h.own_commits_onto(&squash, &[&s1, &s2]);
        assert_eq!(
            h.classify(&squash, &squash, &d2, &replayed),
            Landing::Replayed
        );
    }

    #[test]
    fn a_merge_committed_dependency_is_replayed_though_it_stays_an_ancestor() {
        let h = History::new();
        let (_, d2, s1, s2) = h.stack();
        h.git(&["checkout", "-q", "main"]);
        h.git(&["merge", "--no-ff", "-qm", "merge", &d2]);
        let merge = h.git(&["rev-parse", "HEAD"]);
        assert_eq!(h.classify(&merge, &merge, &d2, &s2), Landing::Contains);
        let replayed = h.own_commits_onto(&merge, &[&s1, &s2]);
        assert_eq!(
            h.classify(&merge, &merge, &d2, &replayed),
            Landing::Replayed
        );
    }

    #[test]
    fn a_rebase_merged_dependency_is_replayed_only_once_the_cut_sits_on_the_rebased_commits() {
        let h = History::new();
        let (d1, d2, s1, s2) = h.stack();
        h.git(&["checkout", "-q", "main"]);
        h.git(&["cherry-pick", "-x", &d1, &d2]);
        let rebased = h.git(&["rev-parse", "HEAD"]);
        assert_eq!(h.classify(&rebased, &rebased, &d2, &s2), Landing::Contains);
        let replayed = h.own_commits_onto(&rebased, &[&s1, &s2]);
        assert_eq!(
            h.classify(&rebased, &rebased, &d2, &replayed),
            Landing::Replayed
        );
    }

    #[test]
    fn a_fast_forwarded_dependency_needs_no_replay() {
        let h = History::new();
        let (_, d2, _, s2) = h.stack();
        h.git(&["checkout", "-q", "main"]);
        h.git(&["merge", "--ff-only", "-q", &d2]);
        assert_eq!(h.classify(&d2, &d2, &d2, &s2), Landing::Replayed);
    }

    #[test]
    fn a_replayed_cut_stays_replayed_as_upstream_moves_on() {
        let h = History::new();
        let (_, d2, s1, s2) = h.stack();
        h.git(&["checkout", "-q", "main"]);
        h.git(&["merge", "--no-ff", "-qm", "merge", &d2]);
        let merge = h.git(&["rev-parse", "HEAD"]);
        let replayed = h.own_commits_onto(&merge, &[&s1, &s2]);
        h.git(&["checkout", "-q", "main"]);
        let later = h.commit("later.txt", "later");
        assert_eq!(
            h.classify(&later, &merge, &d2, &replayed),
            Landing::Replayed
        );
    }
}
