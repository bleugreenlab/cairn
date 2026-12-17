//! A job cut from upstream's default branch (`execution.cutFrom`) end to end
//! against real repositories: resolved from a fork issue's landing, minted at
//! upstream's tip, refused at its PR step until every commit names its
//! landing, and then handed to the contribution seam with nothing pushed and
//! no merge request.
//!
//! `upstream` and `origin` are bare repositories in a tempdir; the store holds
//! `main@upstream` as the upstream poll imports it.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use super::*;
use crate::upstream_contributions::cut::{self, CutSourceRef, OPEN_UNAVAILABLE};
use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};

const BRANCH: &str = "agent/project-1-builder-1";

struct Cut {
    orch: Orchestrator,
    root: tempfile::TempDir,
    checkout: PathBuf,
    origin: PathBuf,
    upstream_git: PathBuf,
    jj: cairn_core_base::jj::JjEnv,
    store: PathBuf,
    /// Issue 2's two landings on the fork's `main`, in first-parent order,
    /// which upstream lacks: the issue was reopened and merged again.
    landings: [String; 2],
}

fn bare(path: &Path) {
    std::fs::create_dir_all(path).unwrap();
    git(path, &["init", "-q", "--bare", "-b", "main"]);
}

fn refs(repo: &Path) -> BTreeMap<String, String> {
    git_stdout(repo, &["for-each-ref", "--format=%(refname) %(objectname)"])
        .lines()
        .filter_map(|line| line.split_once(' '))
        .map(|(name, sha)| (name.to_string(), sha.to_string()))
        .collect()
}

fn import_upstream(fx: &Cut) {
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                cairn_core_base::jj::ensure_project_store(&fx.jj, &fx.store, &fx.checkout).unwrap();
                cairn_core_base::jj::import_remote_bookmark(&fx.jj, &fx.store, "upstream", "main")
                    .unwrap();
            })
            .join()
            .unwrap()
    });
}

/// A fork whose `main` carries issue 2's two landings on top of upstream's
/// `main`,
/// followed by the project, with `main@upstream` in the store. `None` when jj
/// is not resolvable here.
async fn forked() -> Option<Cut> {
    let bin = jj_bin()?;
    let orch = fixture().await;
    let root = tempfile::tempdir().unwrap();
    let origin = root.path().join("origin.git");
    let upstream_git = root.path().join("upstream.git");
    let checkout = root.path().join("fork");
    bare(&origin);
    bare(&upstream_git);
    std::fs::create_dir_all(&checkout).unwrap();
    init_project(&checkout);
    git(
        &checkout,
        &["remote", "add", "origin", &origin.to_string_lossy()],
    );
    git(
        &checkout,
        &["remote", "add", "upstream", &upstream_git.to_string_lossy()],
    );
    git(&checkout, &["push", "-q", "upstream", "main"]);
    let mut landed = Vec::new();
    for (file, message) in [
        ("feature.rs", "feature (#2)"),
        ("fix.rs", "fix the feature (#2)"),
    ] {
        std::fs::write(checkout.join(file), "pub fn feature() {}\n").unwrap();
        git(&checkout, &["add", "-A"]);
        git(&checkout, &["commit", "-q", "-m", message]);
        landed.push(git_stdout(&checkout, &["rev-parse", "HEAD"]));
    }
    let landings: [String; 2] = landed.try_into().unwrap();
    git(&checkout, &["push", "-q", "origin", "main"]);
    git(&checkout, &["fetch", "-q", "upstream"]);
    orch.db
        .local
        .execute(
            "UPDATE projects SET repo_path=?1, default_branch='main', upstream_full_name='up/fork',
                    upstream_default_branch='main', upstream_tracking=1
              WHERE id='project'",
            (checkout.to_string_lossy().to_string(),),
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('source','project',2,'Feature','active',1,1);
             INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch,
               target_branch, status, opened_at, updated_at, merged_at, merged_commit)
             VALUES ('mr-second', 'source-job-2', 'project', 'source', 'Fix', 'agent/y',
               'main', 'merged', 2, 2, 2, '{second}'),
                    ('mr-first', 'source-job-1', 'project', 'source', 'Feature', 'agent/x',
               'main', 'merged', 1, 1, 1, '{first}');",
            first = landings[0],
            second = landings[1],
        ))
        .await
        .unwrap();
    let jj = cairn_core_base::jj::environment(&bin, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &checkout);
    let fx = Cut {
        orch,
        root,
        checkout,
        origin,
        upstream_git,
        jj,
        store,
        landings,
    };
    import_upstream(&fx);
    Some(fx)
}

fn named(numbers: &[&str]) -> Vec<CutSourceRef> {
    CutSourceRef::parse_list(&serde_json::json!(numbers)).unwrap()
}

async fn resolve(fx: &Cut, numbers: &[&str]) -> Result<cut::ResolvedCut, String> {
    cut::resolve(&fx.orch, "project", &named(numbers), None, None, false).await
}

/// One sealed commit on the cut branch writing `file`, with `message`.
fn commit(fx: &Cut, file: &str, message: &str) -> String {
    let workspace = fx.root.path().join("cut");
    if !workspace.exists() {
        cairn_core_base::jj::add_workspace(&fx.jj, &fx.store, &workspace, BRANCH, BRANCH, None)
            .unwrap();
    }
    std::fs::write(workspace.join(file), "pub fn feature() {}\n").unwrap();
    cairn_core_base::jj::seal(&fx.jj, &workspace, message, None).unwrap();
    cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, BRANCH).unwrap()
}

async fn merge_requests(orch: &Orchestrator) -> i64 {
    orch.db
        .local
        .query_one(
            "SELECT COUNT(*) FROM merge_requests WHERE job_id NOT LIKE 'source-job-%'",
            (),
            |row| {
                use cairn_core_base::storage::RowExt;
                row.i64(0)
            },
        )
        .await
        .unwrap()
}

/// The acceptance path, through the PR node as the workflow runs it. The cut
/// resolves issue 2 to both its landings in first-parent order, and its
/// branch is minted at upstream's tip even though the issue has an earlier
/// ordinary branch at the fork's tip that plain `continuity: auto` would
/// otherwise adopt. The PR step refuses a commit with no trailer, then a
/// branch naming only one of the two landings; once both are named it
/// reaches the seam, the action run is held `blocked` and its publish
/// attempt settles as `contribution` with the seam's "not available yet".
/// At no point does a merge request exist, and neither origin nor upstream
/// moves.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_cut_reaches_the_contribution_seam_with_nothing_pushed_and_no_pull_request() {
    let Some(fx) = forked().await else {
        return;
    };
    let (origin_before, upstream_before) = (refs(&fx.origin), refs(&fx.upstream_git));
    let upstream_tip = git_stdout(&fx.checkout, &["rev-parse", "upstream/main"]);

    let resolved = resolve(&fx, &["#2"]).await.unwrap();
    assert_eq!(resolved.cut.upstream_branch, "main");
    let sources: Vec<(&str, &str, &str)> = resolved
        .cut
        .sources
        .iter()
        .map(|source| {
            (
                source.commit.as_str(),
                source.issue_ref.as_str(),
                source.title.as_str(),
            )
        })
        .collect();
    assert_eq!(
        sources,
        vec![
            (fx.landings[0].as_str(), "project/2", "Feature"),
            (fx.landings[1].as_str(), "project/2", "Feature"),
        ],
        "every landing of the issue, oldest first"
    );

    // The execution runs the bundled build recipe with its PR node kept.
    let recipe = crate::models::RecipeFile::from_yaml(include_str!(
        "../../../../../packs/core/recipes/build.yaml"
    ))
    .unwrap()
    .into_recipe(Some("default".into()), None);
    let mut snapshot = crate::models::ExecutionSnapshot::new(
        crate::models::RecipeSnapshot {
            id: recipe.id,
            name: recipe.name,
            description: recipe.description,
            trigger: recipe.trigger,
            nodes: recipe.nodes,
            edges: recipe.edges,
        },
        Default::default(),
        Default::default(),
        crate::models::TriggerContext {
            issue_id: Some("issue".to_string()),
            project_id: "project".to_string(),
            trigger_type: crate::models::TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    );
    crate::execution::branch_target::check_cut_shape(&snapshot).unwrap();
    let find = |kind: crate::models::RecipeNodeType, name: Option<&str>| {
        snapshot
            .recipe
            .nodes
            .iter()
            .find(|node| node.node_type == kind && name.is_none_or(|name| node.name == name))
            .unwrap()
            .clone()
    };
    let pr_node = find(crate::models::RecipeNodeType::Pr, None);
    let builder_node = find(crate::models::RecipeNodeType::Agent, Some("Builder"));
    snapshot.cut = Some(resolved.cut.clone());
    fx.orch
        .db
        .local
        .execute(
            "UPDATE executions SET snapshot=?1 WHERE id='execution'",
            (snapshot.to_json().unwrap(),),
        )
        .await
        .unwrap();
    sql(
        &fx.orch,
        "UPDATE jobs SET base_branch='main@upstream' WHERE id='job'",
    )
    .await;

    // An earlier, ordinary execution of the same issue left a branch at the
    // fork's tip. A cut never continues it.
    fx.jj
        .run(
            &fx.store,
            &["bookmark", "create", "agent/prior", "-r", &fx.landings[1]],
            "the prior ordinary branch",
        )
        .unwrap();
    fx.orch
        .db
        .local
        .execute_script(
            "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot,lifecycle)
               VALUES('prior','recipe','issue','project','failed',0,0,'{}','superseded');
             INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,branch,created_at,updated_at,uri_segment)
               VALUES('prior-job','prior','issue','project','Builder','failed','agent/prior',0,0,'builder');"
                .to_string(),
        )
        .await
        .unwrap();

    // The mint admits the upstream base for a cut and starts at its tip.
    let job = crate::execution::jobs::persistence::load_job(
        fx.orch.db.local.clone(),
        "job".to_string(),
        "the cut's job",
    )
    .await
    .unwrap();
    let behavior = crate::execution::step_behavior::StepBehavior {
        mints_branch: true,
        inherits_branch: false,
        requires_parent_head: false,
    };
    let prepared = std::thread::scope(|scope| {
        scope
            .spawn(|| {
                crate::execution::jobs::lifecycle::prepare_store_coordinate(
                    &fx.orch,
                    &fx.jj,
                    &fx.store,
                    &fx.checkout,
                    &job,
                    &behavior,
                    |_: &str| None,
                    |_: &str| unreachable!("a minting job reads no parent"),
                    || Ok(BRANCH.to_string()),
                )
                .map_err(|refusal| refusal.to_string())
            })
            .join()
            .unwrap()
    })
    .expect("the cut's branch is minted");
    assert_eq!(prepared.branch.as_deref(), Some(BRANCH));
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, BRANCH).as_deref(),
        Some(upstream_tip.as_str()),
        "the cut starts at upstream's tip, not the prior fork branch"
    );
    fx.orch
        .db
        .local
        .execute(
            "UPDATE jobs SET branch=?1, recipe_node_id=?2, status='complete' WHERE id='job'",
            (BRANCH.to_string(), builder_node.id.clone()),
        )
        .await
        .unwrap();
    fx.orch
        .db
        .local
        .execute(
            "INSERT INTO action_runs (id, execution_id, recipe_node_id, action_config_id, issue_id,
               project_id, status, parent_job_id, created_at)
             VALUES ('ar-cut','execution',?1,'builtin:pr','issue','project','running','job',1)",
            (pr_node.id.clone(),),
        )
        .await
        .unwrap();
    sql(
        &fx.orch,
        "INSERT INTO pr_publish_attempts(id,action_run_id,cycle,attempt,started_at)
           VALUES('attempt-cut','ar-cut',1,1,1)",
    )
    .await;
    let run_pr_node =
        || crate::execution::actions::execute_action_node(&fx.orch, "ar-cut", &pr_node);

    // A commit without provenance is refused at the PR step, naming the
    // trailer it needs and both landings.
    commit(&fx, "feature.rs", "Port the feature");
    let refused = run_pr_node().await.unwrap_err();
    assert!(
        refused.contains("carries no `Cairn-Fork-Commit` trailer"),
        "{refused}"
    );
    assert!(refused.contains(&fx.landings[0][..12]), "{refused}");
    assert_eq!(merge_requests(&fx.orch).await, 0);

    // Named for the first landing only, the branch is still refused: the
    // issue's second landing is not carried.
    let [first, second] = &resolved.cut.sources[..] else {
        panic!("two sources");
    };
    let workspace = fx.root.path().join("cut");
    fx.jj
        .run(
            &workspace,
            &[
                "describe",
                "-r",
                BRANCH,
                "-m",
                &format!("Port the feature\n\n{}", cut::fork_commit_trailer(first)),
            ],
            "name the first landing",
        )
        .unwrap();
    let refused = run_pr_node().await.unwrap_err();
    assert!(
        refused.contains(&format!(
            "no commit names project/2's landing {}",
            &fx.landings[1][..12]
        )),
        "{refused}"
    );

    // A new commit carrying the second landing changes the input, and the
    // step reaches the seam.
    commit(
        &fx,
        "fix.rs",
        &format!("Port the fix\n\n{}", cut::fork_commit_trailer(second)),
    );
    let output = run_pr_node().await.unwrap();
    assert_eq!(
        output,
        Some(serde_json::json!({
            "contribution": {"state": "unavailable", "detail": OPEN_UNAVAILABLE}
        }))
    );
    crate::execution::actions::complete_action_run(&fx.orch, "ar-cut", &pr_node, output)
        .await
        .unwrap();
    let status = fx
        .orch
        .db
        .local
        .query_opt_text("SELECT status FROM action_runs WHERE id='ar-cut'", ())
        .await
        .unwrap();
    assert_eq!(status.as_deref(), Some("blocked"));
    let attempt =
        cairn_workflow::pr_publish_attempts::latest_publish_attempt(&fx.orch.db.local, "ar-cut")
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        (attempt.outcome.as_deref(), attempt.detail.as_deref()),
        (Some("contribution"), Some(OPEN_UNAVAILABLE))
    );
    // Nothing reads it as a published pull request.
    let retry = cairn_workflow::pr_publish_attempts::validate_pr_publish_retry(
        &crate::workflow_host::runtime(&fx.orch),
        "ar-cut",
    )
    .await
    .unwrap_err();
    assert!(retry.contains("opened no pull request"), "{retry}");
    let output = fx
        .orch
        .db
        .local
        .query_opt_text("SELECT output FROM action_runs WHERE id='ar-cut'", ())
        .await
        .unwrap();
    let (state, detail) = cut::recorded_step(output.as_deref()).unwrap();
    let described = cut::describe_step(&state, &detail);
    assert!(described.contains("was not filed"), "{described}");
    assert!(!described.contains("published"), "{described}");

    assert_eq!(
        merge_requests(&fx.orch).await,
        0,
        "no merge request is seeded"
    );
    assert_eq!(
        refs(&fx.origin),
        origin_before,
        "nothing is pushed to origin"
    );
    assert_eq!(
        refs(&fx.upstream_git),
        upstream_before,
        "upstream never moves"
    );
}

/// Filing refuses, writing nothing, a source that is not a fork landing
/// upstream lacks, and a project that does not follow its upstream.
#[tokio::test]
#[serial_test::serial(jj)]
async fn filing_a_cut_refuses_what_it_cannot_carry() {
    let Some(fx) = forked().await else {
        return;
    };
    let no_landing = resolve(&fx, &["#1"]).await.unwrap_err();
    assert!(
        no_landing.contains("project/1 has no landing on `main`"),
        "{no_landing}"
    );
    let missing = resolve(&fx, &["#9"]).await.unwrap_err();
    assert!(missing.contains("does not exist"), "{missing}");
    let other = resolve(&fx, &["elsewhere/2"]).await.unwrap_err();
    assert!(
        other.contains("only this project's own landings"),
        "{other}"
    );

    // A recorded landing that is not in the fork's history is refused.
    sql(
        &fx.orch,
        "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch,
           target_branch, status, opened_at, updated_at, merged_at, merged_commit)
         VALUES ('mr-gone', 'gone', 'project', 'source', 'Gone', 'agent/z', 'main',
           'merged', 3, 3, 3, 'ffffffffffffffffffffffffffffffffffffffff')",
    )
    .await;
    let gone = resolve(&fx, &["#2"]).await.unwrap_err();
    assert!(gone.contains("is not reachable from `main`"), "{gone}");
    sql(&fx.orch, "DELETE FROM merge_requests WHERE id='mr-gone'").await;

    // Once upstream has the landing there is nothing to carry.
    git(&fx.checkout, &["push", "-q", "upstream", "main"]);
    git(&fx.checkout, &["fetch", "-q", "upstream"]);
    import_upstream(&fx);
    let upstreamed = resolve(&fx, &["#2"]).await.unwrap_err();
    assert!(
        upstreamed.contains("already reachable from upstream's `main`"),
        "{upstreamed}"
    );

    sql(&fx.orch, "UPDATE projects SET upstream_tracking=0").await;
    let off = resolve(&fx, &["#2"]).await.unwrap_err();
    assert!(off.contains("upstream tracking is off"), "{off}");
    for refusal in [no_landing, missing, other, gone, upstreamed, off] {
        assert!(refusal.ends_with("Nothing was filed."), "{refusal}");
    }
}

/// A live job on a read-only upstream base never makes the base-branch poll
/// track a branch of that name on origin, while an ordinary base is tracked.
#[tokio::test]
async fn an_upstream_base_is_never_tracked_on_origin() {
    let orch = fixture().await;
    sql(
        &orch,
        "UPDATE jobs SET base_branch='main@upstream' WHERE id='job'",
    )
    .await;
    sql(
        &orch,
        "UPDATE jobs SET base_branch='feature' WHERE id='child'",
    )
    .await;
    let tracked = crate::orchestrator::base_advance::load_tracked_base_branches(
        &orch.db.local,
        "project",
        "main",
    )
    .await
    .unwrap();
    assert_eq!(tracked, vec!["feature".to_string()]);
    assert_eq!(
        crate::orchestrator::base_branch_sync::bring_base_current_for_mint(
            &orch,
            "project",
            "main@upstream"
        ),
        None
    );
}

/// Continuity never crosses between a cut and an ordinary execution of the
/// same issue, in either direction, while ordinary executions still
/// continue each other.
#[tokio::test]
async fn a_cut_and_an_ordinary_execution_never_continue_each_other() {
    let orch = fixture().await;
    const CUT: &str = r#"{"cut":{"upstreamBranch":"main","sources":[]}}"#;
    let candidates = |current: &'static str, prior: &'static str| {
        let orch = orch.clone();
        async move {
            orch.db
                .local
                .execute_script(format!(
                    "DELETE FROM jobs WHERE id='prior-job'; DELETE FROM executions WHERE id='prior';
                     UPDATE executions SET snapshot='{current}' WHERE id='execution';
                     INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot,lifecycle)
                       VALUES('prior','recipe','issue','project','failed',0,0,'{prior}','superseded');
                     INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,branch,created_at,updated_at,uri_segment)
                       VALUES('prior-job','prior','issue','project','Builder','failed','agent/prior',0,0,'builder');"
                ))
                .await
                .unwrap();
            crate::execution::continuity::prior_branch_bearing_jobs(
                &orch.db.local,
                "issue",
                "execution",
            )
            .await
            .unwrap()
            .into_iter()
            .map(|candidate| candidate.job_id)
            .collect::<Vec<_>>()
        }
    };
    assert_eq!(candidates("{}", "{}").await, vec!["prior-job".to_string()]);
    assert!(
        candidates(CUT, "{}").await.is_empty(),
        "a cut adopts no fork branch"
    );
    assert!(
        candidates("{}", CUT).await.is_empty(),
        "an ordinary retry adopts no cut"
    );
    assert_eq!(candidates(CUT, CUT).await, vec!["prior-job".to_string()]);
}

/// A cut never runs on an issue that stewards an upstream pull request: the
/// filing refuses it by name before writing anything, and the launch's own
/// admission refuses it as a plain launch, since a cut holds no reservation.
#[tokio::test]
async fn a_cut_on_a_stewarded_issue_is_refused() {
    let orch = fixture().await;
    cut::refuse_stewarded_issue(&orch, "project", 1)
        .await
        .expect("an issue that stewards nothing takes a cut");
    sql(
        &orch,
        r#"UPDATE executions SET snapshot='{"contribution":{"contributionId":"c","upstreamFullName":"a/b","prNumber":7,"headRepository":"fork/b","headRef":"topic","baseRef":"main"}}' WHERE id='execution'"#,
    )
    .await;

    let filed = cut::refuse_stewarded_issue(&orch, "project", 1)
        .await
        .unwrap_err();
    assert!(
        filed.contains("stewards upstream pull request a/b#7"),
        "{filed}"
    );
    assert!(filed.ends_with("Nothing was filed."), "{filed}");

    let cut: crate::models::UpstreamCut =
        serde_json::from_str(r#"{"upstreamBranch":"main","sources":[]}"#).unwrap();
    let Err(launched) = crate::execution::recipe::start_recipe_execution_and_advance_attributed(
        &orch,
        "issue",
        Some("build"),
        "project",
        None,
        None,
        None,
        None,
        crate::models::TriggerType::Manual,
        crate::execution::recipe::LaunchIntent::NewAttempt,
        &[],
        None,
        crate::execution::recipe::FilingCapture::NoReply,
        Some(crate::upstream_contributions::UpstreamLaunch::Cut(cut)),
        Default::default(),
    )
    .await
    else {
        panic!("a cut launched on a stewarded issue");
    };
    assert!(
        launched.contains("stewards an upstream pull request"),
        "{launched}"
    );
}
