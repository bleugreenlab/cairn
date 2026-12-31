mod heal;
mod install;
mod receipts;
mod replay;
mod squash;

use crate::ancestry::CheckedAncestry as _;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use jj_lib::backend::{CommitId, CopyId, TreeValue};
use jj_lib::commit::Commit;
use jj_lib::merge::Merge;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::RefTarget;
use jj_lib::ref_name::RefName;
use jj_lib::repo::{MutableRepo, Repo as _};
use jj_lib::repo_path::RepoPathBuf;

use super::block_on;
use super::boundaries::{exact_base_successor, replay_boundaries};
use super::budget::Deadline;
use super::evidence::{
    accepted_source_claims, branch_commits, rewrite_predecessors, validate_removed_claims,
    ReceiptScanBudget, ACCEPTED_SOURCE_CLAIM_LIMIT, RECEIPT_CAPACITY, REMOTE_PROOF_ANCESTOR_LIMIT,
    REMOVED_CLAIM_INVARIANT, REWRITE_RECEIPT_LIMIT, SOURCE_HISTORY_LIMIT, SQUASH_RECEIPT_LIMIT,
    TEMPORAL_PREDECESSOR_LIMIT,
};
use super::heal::heal_branch;
use super::landing::compute_branch_squash;
use super::snapshot::normal_target;
use crate::jj::testing::*;
use crate::jj::*;
use std::time::SystemTime;
use tempfile::TempDir;

async fn fixture_commit(
    repo: &mut MutableRepo,
    parent: &Commit,
    path: &str,
    content: &str,
) -> Commit {
    let path = RepoPathBuf::from_internal_string(path).unwrap();
    let mut reader = futures::io::Cursor::new(content.as_bytes());
    let id = repo.store().write_file(&path, &mut reader).await.unwrap();
    let mut tree = MergedTreeBuilder::new(parent.tree());
    tree.set_or_remove(
        path,
        Merge::resolved(Some(TreeValue::File {
            id,
            executable: false,
            copy_id: CopyId::placeholder(),
        })),
    );
    let tree = tree.write_tree().await.unwrap();
    repo.new_commit(vec![parent.id().clone()], tree)
        .set_description(content)
        .detach()
        .write_hidden()
        .await
        .unwrap()
}

// WHY: production entry points drive their own executor, so async fixture setup crosses a
// thread boundary first.
fn quota_sync<T: Send>(work: impl FnOnce() -> T + Send) -> T {
    std::thread::scope(|scope| scope.spawn(work).join().unwrap())
}

struct ReplayFixture {
    _home: TempDir,
    project: TempDir,
    jj: JjEnv,
    store: PathBuf,
}

impl ReplayFixture {
    fn new(conflict: bool) -> Option<Self> {
        let bin = jj_bin()?;
        let home = TempDir::new().unwrap();
        let project = TempDir::new().unwrap();
        init_project(project.path());
        std::fs::write(project.path().join("common.txt"), "original\n").unwrap();
        git(project.path(), &["add", "-A"]);
        git(project.path(), &["commit", "-qm", "common ancestor"]);
        git(project.path(), &["checkout", "-qb", "feature"]);
        let own_path = if conflict { "common.txt" } else { "owner.txt" };
        for (content, message) in [("owner one\n", "owner one"), ("owner two\n", "owner two")] {
            std::fs::write(project.path().join(own_path), content).unwrap();
            git(project.path(), &["add", "-A"]);
            git(project.path(), &["commit", "-qm", message]);
        }
        git(project.path(), &["checkout", "-q", "main"]);
        let base_path = if conflict { "common.txt" } else { "base.txt" };
        std::fs::write(project.path().join(base_path), "incoming\n").unwrap();
        git(project.path(), &["add", "-A"]);
        git(project.path(), &["commit", "-qm", "advanced base"]);
        let jj = JjEnv::resolve(&bin, home.path());
        let store = home.path().join("store");
        ensure_project_store(&jj, &store, project.path()).unwrap();
        Some(Self {
            _home: home,
            project,
            jj,
            store,
        })
    }

    fn run(&self, args: &[&str]) -> String {
        let mut args = args.to_vec();
        args.push("--ignore-working-copy");
        self.jj
            .run(&self.store, &args, "detached replay fixture")
            .unwrap()
    }

    fn snapshot(&self) -> BranchAdvanceSnapshot {
        capture_branch_advance(&self.store, "feature", "main").unwrap()
    }
}
