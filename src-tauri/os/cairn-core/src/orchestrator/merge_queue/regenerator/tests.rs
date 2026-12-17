//! The fleet regenerator over a scripted lease: what the lease's delta
//! changed comes back as paths, sealing commits or refuses it, and a lease
//! that outlives its bound is an error.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use super::*;
use crate::execution::checks::{
    CheckExecutionFailure, PlannedCheckBatchOutcome, PlannedCheckBatchRequest,
};
use crate::orchestrator::base_advance::regenerate::{
    candidate_job, install_test_lease, regenerate_at, ScriptedLease,
};
use crate::orchestrator::merge_queue::scope::{classify, CandidateScope, GitTree, ScopeConfig};
use crate::orchestrator::merge_queue::screen::{
    screen, CandidateIdentity, ScreenMember, TextualCandidate,
};
use crate::orchestrator::merge_queue::seal::{seal, SealRefusal, SealedCandidate};
use crate::orchestrator::merge_queue::test_repo::Repo;
use crate::runs::batches::checks::CheckExecResult;

const PROJECT: &str = "project";
const CONFIG: &str = r#"landing:
  regenerate:
    - paths: ["gen/**"]
      regenerate: bun run gen
      check: bun run gen:check
"#;

/// What the scripted lease does at the commit it is asked to run at.
#[derive(Clone)]
enum Answer {
    /// Both commands pass, having written (or, for `None`, deleted) these.
    Writes(Vec<(&'static str, Option<&'static str>)>),
    /// The check command exits 1.
    CheckFails,
    /// Never answers within any bound a test sets.
    Hangs,
}

struct Fixture {
    repo: Repo,
    orch: Orchestrator,
    _home: tempfile::TempDir,
}

/// A repository whose base carries [`CONFIG`], a trusted project over it,
/// and leases of its store answered by `answer`.
async fn fixture(db_name: &str, answer: Answer) -> (Fixture, String) {
    let repo = Repo::new();
    let base = repo.commit_files(&[
        (".cairn/config.yaml", Some(CONFIG)),
        ("gen/source.txt", Some("source\n")),
        ("gen/old.txt", Some("old\n")),
        ("src.rs", Some("fn main() {}\n")),
    ]);
    let db = cairn_core_base::storage::migrated_test_db(db_name).await;
    let repo_sql = repo.work.to_string_lossy().replace('\'', "''");
    db.execute_script(format!(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, \
         created_at, updated_at) VALUES ('{PROJECT}', 'default', 'Project', 'proj', \
         '{repo_sql}', 'main', 1, 1);"
    ))
    .await
    .unwrap();
    // The rule is the selected InTree config's, in force only when trusted.
    // Trust is stored, not only registered, so the orchestrator's startup
    // refresh keeps it.
    crate::projects::library_trust::trust_for_test(&db, PROJECT).await;
    let home = tempfile::tempdir().unwrap();
    let config_dir = home.path().to_path_buf();
    let db_state = Arc::new(cairn_core_base::db::DbState::new(
        Arc::new(db),
        Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(
                config_dir.join("search-index.db"),
            )
            .unwrap(),
        ),
    ));
    let orch = Orchestrator::builder(
        db_state,
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        config_dir,
        crate::surface_testing::surface_ports(),
    )
    .build();
    let job = candidate_job(&orch, PROJECT).await.unwrap();
    install_test_lease(&job.store, scripted(answer));
    (
        Fixture {
            repo,
            orch,
            _home: home,
        },
        base,
    )
}

fn scripted(answer: Answer) -> Arc<ScriptedLease> {
    Arc::new(
        move |lease: PlannedCheckBatchRequest| -> BoxFuture<'static, Result<PlannedCheckBatchOutcome, String>> {
        let answer = answer.clone();
        Box::pin(async move {
            let commit = lease.sealed_commit.clone();
            assert_eq!(
                lease
                    .items
                    .iter()
                    .map(|item| item.command.as_str())
                    .collect::<Vec<_>>(),
                ["bun run gen", "bun run gen:check"],
                "one cell runs the rule's regenerate, then its check"
            );
            let (check, delta) = match answer {
                Answer::Hangs => {
                    tokio::time::sleep(Duration::from_secs(600)).await;
                    unreachable!("the bound ends the wait first")
                }
                Answer::CheckFails => (1, None),
                Answer::Writes(files) => (
                    0,
                    Some(delta_commit(Path::new(&lease.repository), &commit, &files)),
                ),
            };
            let ended = |exit: i32| -> Result<CheckExecResult, CheckExecutionFailure> {
                Ok(CheckExecResult {
                    exit_code: Some(exit),
                    output: if exit == 0 {
                        ""
                    } else {
                        "gen/out.txt is stale"
                    }
                    .into(),
                    timed_out: false,
                    duration_ms: None,
                    provenance: None,
                    publication: None,
                })
            };
            let mut request =
                crate::runs::publication::testing::identity_request(PROJECT, "repository");
            request.repository =
                cairn_common::executor_protocol::RepositoryLocator::ColocatedPath {
                    project_id: PROJECT.into(),
                    repository_id: "repository".into(),
                    absolute_path: lease.repository.clone(),
                };
            request.base_commit = commit.clone();
            Ok(PlannedCheckBatchOutcome {
                results: HashMap::from([(0, ended(0)), (1, ended(check))]),
                request: Some(request),
                delta: delta.map(|delta_commit| crate::fleet::MutationDelta {
                    base_commit: commit.clone(),
                    delta_commit,
                    upload_receipt: None,
                }),
                store_dir: Some(lease.store_dir.clone()),
            })
        })
    })
}

use futures_util::future::BoxFuture;

/// A commit on `base` writing `files`, made off to the side through a private
/// index and referenced by nothing, the shape a cell's delta arrives in.
fn delta_commit(work: &Path, base: &str, files: &[(&str, Option<&str>)]) -> String {
    let dir = tempfile::tempdir().unwrap();
    let index: PathBuf = dir.path().join("index");
    let git = |args: &[&str], input: Option<&str>| -> String {
        use std::io::Write as _;
        let mut child = cairn_platform::env::git()
            .args(["-c", "user.name=t", "-c", "user.email=t@t"])
            .args(args)
            .env("GIT_INDEX_FILE", &index)
            .current_dir(work)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.unwrap_or_default().as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success(), "git {args:?} failed");
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    git(&["read-tree", base], None);
    for (path, content) in files {
        match content {
            Some(content) => {
                let blob = git(&["hash-object", "-w", "--stdin"], Some(content));
                let entry = format!("100644,{blob},{path}");
                git(&["update-index", "--add", "--cacheinfo", &entry], None);
            }
            None => {
                git(&["update-index", "--force-remove", "--", path], None);
            }
        }
    }
    let tree = git(&["write-tree"], None);
    git(
        &["commit-tree", &tree, "-p", base, "-m", "regenerated"],
        None,
    )
}

fn rule() -> LandingRegenerateRule {
    LandingRegenerateRule {
        paths: vec!["gen/**".into()],
        regenerate: "bun run gen".into(),
        check: "bun run gen:check".into(),
        executor: None,
        timeout: Some(30),
        lane: None,
    }
}

fn identity() -> CandidateIdentity {
    CandidateIdentity {
        name: "Cairn merge queue".into(),
        email: "queue@cairn.invalid".into(),
        timestamp: 1_765_000_000,
    }
}

/// One member editing the rule's source, screened onto `base`.
fn candidate(repo: &Repo, base: &str) -> (TextualCandidate, CandidateScope) {
    repo.branch_from(base, "member");
    let head_sha = repo.commit("gen/source.txt", "edited\n");
    let members = [ScreenMember {
        entry_id: "member".into(),
        head_sha,
    }];
    let candidate = screen(&repo.git_dir(), base, &members, &identity()).unwrap();
    let config = ScopeConfig::in_tree(&GitTree::read(&repo.git_dir(), base).unwrap());
    let admitted = classify(
        &repo.git_dir(),
        base,
        &candidate.tip,
        config.as_ref(),
        config.as_ref(),
    )
    .unwrap();
    (candidate, admitted)
}

/// Seal the fixture's one-member candidate from `spawn_blocking`, as the
/// driver does, with the fleet regenerator blocking on the runtime.
async fn seal_with_fleet(fx: &Fixture, base: &str) -> Result<SealedCandidate, SealRefusal> {
    let (candidate, admitted) = candidate(&fx.repo, base);
    let regenerator =
        FleetCandidateRegenerator::new(tokio::runtime::Handle::current(), fx.orch.clone(), PROJECT);
    let git_dir = fx.repo.git_dir();
    tokio::task::spawn_blocking(move || {
        seal(&git_dir, &candidate, &identity(), &admitted, &regenerator)
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn regenerate_at_reads_a_scripted_lease_back_as_paths() {
    let (fx, base) = fixture(
        "mq-regenerator-paths.db",
        Answer::Writes(vec![
            ("gen/out.txt", Some("generated\n")),
            ("gen/old.txt", None),
        ]),
    )
    .await;
    let refs = fx.repo.git(&["for-each-ref"]);
    let job = candidate_job(&fx.orch, PROJECT).await.unwrap();
    let paths = regenerate_at(&fx.orch, &job, &rule(), &base).await.unwrap();
    assert_eq!(
        paths,
        BTreeMap::from([
            ("gen/old.txt".to_string(), None),
            ("gen/out.txt".to_string(), Some(b"generated\n".to_vec())),
        ])
    );
    assert_eq!(fx.repo.git(&["for-each-ref"]), refs, "no ref moved");
}

#[tokio::test(flavor = "multi_thread")]
async fn seal_from_spawn_blocking_commits_the_fleet_regeneration() {
    let (fx, base) = fixture(
        "mq-regenerator-seal.db",
        Answer::Writes(vec![("gen/out.txt", Some("generated\n"))]),
    )
    .await;
    let sealed = seal_with_fleet(&fx, &base).await.unwrap();
    assert_eq!(sealed.regenerations.len(), 1);
    assert_eq!(sealed.regenerations[0].commit, sealed.candidate_sha);
    assert_eq!(
        fx.repo.show(&sealed.candidate_sha, "gen/out.txt"),
        "generated"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fleet_regeneration_outside_its_globs_is_refused_by_seal() {
    let (fx, base) = fixture(
        "mq-regenerator-outside.db",
        Answer::Writes(vec![
            ("gen/out.txt", Some("generated\n")),
            ("src.rs", Some("fn main() { rewritten() }\n")),
        ]),
    )
    .await;
    assert_eq!(
        seal_with_fleet(&fx, &base).await,
        Err(SealRefusal::RegenerationOutside {
            rule: vec!["gen/**".into()],
            paths: vec!["src.rs".into()],
        })
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_regeneration_check_refuses_the_seal_as_infrastructure() {
    let (fx, base) = fixture("mq-regenerator-check.db", Answer::CheckFails).await;
    match seal_with_fleet(&fx, &base).await {
        Err(SealRefusal::Regeneration { rule, error }) => {
            assert_eq!(rule, ["gen/**"]);
            assert!(
                error.contains("`bun run gen:check` failed (exit 1)"),
                "{error}"
            );
            assert!(error.contains("gen/out.txt is stale"), "{error}");
        }
        other => panic!("a failing check is a regeneration refusal: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_regeneration_that_outlives_its_bound_is_an_error() {
    let (fx, base) = fixture("mq-regenerator-timeout.db", Answer::Hangs).await;
    let regenerator = FleetCandidateRegenerator {
        slack: Duration::from_millis(200),
        ..FleetCandidateRegenerator::new(
            tokio::runtime::Handle::current(),
            fx.orch.clone(),
            PROJECT,
        )
    };
    let rule = LandingRegenerateRule {
        timeout: Some(0),
        ..rule()
    };
    let error = tokio::task::spawn_blocking(move || regenerator.regenerate(&rule, &base))
        .await
        .unwrap()
        .unwrap_err();
    assert!(error.contains("did not settle within"), "{error}");
}
