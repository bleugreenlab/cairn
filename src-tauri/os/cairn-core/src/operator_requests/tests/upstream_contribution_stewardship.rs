//! An upstream pull request whose head branch lives on the fork, stewarded end
//! to end against real repositories (cairn/9036): filed, adopted, worked on,
//! and pushed.
//!
//! `upstream` and `origin` are bare repositories in a tempdir. The project's
//! checkout reaches origin through a `url.<dir>.insteadOf` rewrite of a GitHub
//! URL, and the directory's own path ends `github.com/bleugreen/omlx.git`, so
//! every reader of origin's name (the configured URL and `git remote get-url`
//! alike) answers `bleugreen/omlx` while git talks to the directory. GitHub's
//! reads of the PR are served by a double that logs each call and reports the
//! PR's head as origin's branch tip, read live, as GitHub reports a fork PR.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use cairn_common::requests::{
    ContributionAct, FileOperatorRequest, OperatorRequest, RequestKind, RequestState,
};
use cairn_db::storage::upstream_contributions as rows;

use super::fenced_command_acceptance::{accept_as, device_owner};
use super::*;
use crate::jj::tests::{git, git_stdout, init_project, jj_bin};
use crate::upstream_contributions::filing::{self, ContributionRef};

const ORIGIN: &str = "bleugreen/omlx";
const HEAD_REF: &str = "perf/x";
const PR: i64 = 5780;
const BRANCH: &str = "agent/project-1-builder-1";

/// A round whose `adopt` act the operator accepted and whose branch is
/// minted, with everything a test reads afterwards.
struct Steward {
    orch: Orchestrator,
    root: tempfile::TempDir,
    checkout: PathBuf,
    origin: PathBuf,
    upstream_git: PathBuf,
    upstream_refs: BTreeMap<String, String>,
    /// `owner/name` of the upstream repository, unique to the test so its
    /// GitHub double is its own.
    upstream: String,
    gh_log: PathBuf,
    jj: crate::jj::JjEnv,
    store: PathBuf,
    contribution_id: String,
    adopt_id: String,
    /// The PR's head as filed: work on the fork that its default branch lacks.
    tip: String,
}

fn bare(path: &Path) {
    std::fs::create_dir_all(path).unwrap();
    git(path, &["init", "-q", "--bare", "-b", "main"]);
}

/// Every ref of a repository, by name.
fn refs(repo: &Path) -> BTreeMap<String, String> {
    git_stdout(repo, &["for-each-ref", "--format=%(refname) %(objectname)"])
        .lines()
        .filter_map(|line| line.split_once(' '))
        .map(|(name, sha)| (name.to_string(), sha.to_string()))
        .collect()
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// Register GitHub's read of the PR for `upstream`: a program run in place of
/// `gh` that logs its arguments and answers the PR open on `upstream` into
/// `main`, its head on origin at origin's current tip. Returns the log.
fn serve_pr_reads(root: &Path, upstream: &str, origin: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let log = root.join("gh.log");
    let pr = serde_json::json!({
        "number": PR,
        "title": "Prefill",
        "html_url": format!("https://github.com/{upstream}/pull/{PR}"),
        "state": "open",
        "draft": false,
        "merged": false,
        "merge_commit_sha": null,
        "base": {"ref": "main", "sha": "0".repeat(40), "repo": {"full_name": upstream}},
        "head": {"ref": HEAD_REF, "sha": "HEAD_SHA", "repo": {"full_name": ORIGIN}},
    })
    .to_string()
    .replace("HEAD_SHA", "$head");
    let script = root.join("gh-double");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{log}'\n\
             head=$(git --git-dir='{origin}' rev-parse refs/heads/{HEAD_REF})\n\
             cat <<EOF\n{pr}\nEOF\n",
            log = log.display(),
            origin = origin.display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    crate::github::cli::testing::serve_pr_reads(upstream, script);
    log
}

/// Through the round's preparation: the PR filed as `execution.contribution`
/// and imported, the `adopt` act accepted and done, and the round's branch
/// minted at the fork tip with merge catch-up mode set by the accepting
/// operator. `None` when jj is not resolvable here.
async fn adopted() -> Option<Steward> {
    let bin = jj_bin()?;
    let orch = fixture().await;
    crate::operator_requests::upstream_contribution::install(&orch).unwrap();
    let root = tempfile::tempdir().unwrap();
    let upstream = format!(
        "fixture-{}/omlx",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    );
    let origin = root.path().join("github.com/bleugreen/omlx.git");
    let upstream_git = root.path().join("upstream.git");
    let checkout = root.path().join("omlx");
    bare(&origin);
    bare(&upstream_git);
    std::fs::create_dir_all(&checkout).unwrap();
    init_project(&checkout);
    let github = format!("https://github.com/{ORIGIN}.git");
    git(&checkout, &["remote", "add", "origin", &github]);
    let rewrite = format!("url.{}.insteadOf", origin.display());
    git(&checkout, &["config", &rewrite, &github]);
    let upstream_url = upstream_git.to_string_lossy().to_string();
    git(&checkout, &["remote", "add", "upstream", &upstream_url]);
    git(&checkout, &["push", "-q", "origin", "main"]);
    git(&checkout, &["push", "-q", "upstream", "main"]);
    git(&checkout, &["checkout", "-q", "-b", HEAD_REF]);
    std::fs::write(checkout.join("prefill.rs"), "pub fn prefill() {}\n").unwrap();
    git(&checkout, &["add", "-A"]);
    git(&checkout, &["commit", "-q", "-m", "prefill"]);
    let tip = git_stdout(&checkout, &["rev-parse", "HEAD"]);
    git(&checkout, &["push", "-q", "origin", HEAD_REF]);
    // The fork branch exists only on origin, so the store has never seen the
    // tip and the mint must import it from the adopt act's observation.
    git(&checkout, &["checkout", "-q", "main"]);
    git(&checkout, &["branch", "-D", HEAD_REF]);
    let tracking = format!("refs/remotes/origin/{HEAD_REF}");
    git(&checkout, &["update-ref", "-d", &tracking]);
    let upstream_refs = refs(&upstream_git);
    let gh_log = serve_pr_reads(root.path(), &upstream, &origin);
    orch.db
        .local
        .execute(
            "UPDATE projects SET repo_path=?1, default_branch='main', upstream_full_name=?2,
                    upstream_default_branch='main', upstream_tracking=1
              WHERE id='project'",
            (checkout.to_string_lossy().to_string(), upstream.clone()),
        )
        .await
        .unwrap();
    let jj = crate::jj::environment(&bin, &orch.config_dir);
    let store = crate::jj::project_store_dir(&orch.config_dir, &checkout);
    // The store, and what upstream tracking imports into it: `main@upstream`,
    // untracked. Store work runs off the runtime's thread, as preparation's
    // does.
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                crate::jj::ensure_project_store(&jj, &store, &checkout).unwrap();
                crate::jj::import_remote_bookmark(&jj, &store, "upstream", "main").unwrap();
            })
            .join()
            .unwrap()
    });

    // Filing `execution.contribution: "#5780"` reads the PR on GitHub, records
    // it with its head as imported, and files `adopt` for the thread naming
    // it; the execution it starts stewards that row.
    let named = ContributionRef::parse(&serde_json::json!(format!("#{PR}"))).unwrap();
    let checked = filing::check(&orch, "project", Some(1), &named, None, None)
        .await
        .unwrap();
    assert_eq!(checked.head_sha, tip);
    let adopting = checked.adopting();
    assert!(
        adopting.starts_with(&format!(
            "Adopting {upstream}#{PR} 'Prefill': head bleugreen:{HEAD_REF} at {}",
            &tip[..12]
        )),
        "{adopting}"
    );
    let claimed = rows::claim(
        &orch.db.local,
        &rows::ImportedPr {
            id: checked.target.contribution_id.clone(),
            project_id: checked.project_id.clone(),
            upstream_full_name: checked.target.upstream_full_name.clone(),
            pr_number: checked.target.pr_number,
            head_repository: checked.target.head_repository.clone(),
            head_ref: checked.target.head_ref.clone(),
            base_ref: checked.target.base_ref.clone(),
            head_sha: checked.head_sha.clone(),
            state: rows::ContributionState::Open,
            filing_issue_id: "issue".into(),
            observed_at_ms: now_ms(),
        },
        "execution",
    )
    .await
    .unwrap();
    let rows::Claim::Reserved { row } = claimed else {
        panic!("the first filing reserves the PR: {claimed:?}");
    };
    assert!(rows::settle_claim(&orch.db.local, &row.id, "execution")
        .await
        .unwrap());
    assert_eq!(row.imported_head_sha.as_deref(), Some(tip.as_str()));
    assert_eq!(row.provenance, "imported");
    assert_eq!(row.head_repository, ORIGIN);
    let mut target = checked.target.clone();
    target.contribution_id = row.id.clone();
    // The round runs the bundled build recipe as a contribution launch shapes
    // it: its PR step pruned, its review and verdict kept.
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
    crate::execution::branch_target::prune_for_contribution(&mut snapshot).unwrap();
    snapshot.contribution = Some(target.clone());
    let node_id = |name: &str| {
        snapshot
            .recipe
            .nodes
            .iter()
            .find(|node| node.name == name)
            .unwrap()
            .id
            .clone()
    };
    let (builder_node, review_node) = (node_id("Builder"), node_id("Review"));
    orch.db
        .local
        .execute(
            "UPDATE executions SET snapshot=?1 WHERE id='execution'",
            (snapshot.to_json().unwrap(),),
        )
        .await
        .unwrap();
    sql(
        &orch,
        "UPDATE jobs SET base_branch='main@upstream' WHERE id='job'",
    )
    .await;
    let adopt = crate::operator_requests::upstream_contribution::file_adopt(
        &orch,
        &callback("thread-run"),
        &target,
        "execution",
    )
    .await
    .unwrap();

    // The operator accepts `adopt` with a fresh device-owner check; the act
    // fetches the tip again and journals it.
    let card = get(&orch, &adopt.id).await.unwrap().unwrap();
    assert_eq!(card.state, RequestState::Open);
    let accepted = accept_as(&orch, &card, device_owner(now_ms()))
        .await
        .unwrap();
    let act = accepted.attempts[0]
        .acceptance
        .upstream_contribution
        .clone()
        .unwrap();
    assert_eq!(
        (act.act, act.expected_old.as_str()),
        (ContributionAct::Adopt, tip.as_str())
    );
    dispatch_accepted(&orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap();
    let done = get(&orch, &adopt.id).await.unwrap().unwrap();
    assert_eq!(done.state, RequestState::Done);

    // The round's preparation mints its branch at the adopted tip and sets
    // merge catch-up mode as the accepting operator.
    let job = crate::execution::jobs::persistence::load_job(
        orch.db.local.clone(),
        "job".to_string(),
        "the round's job",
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
                    &orch,
                    &jj,
                    &store,
                    &checkout,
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
    .expect("the adopted round's branch is minted");
    assert_eq!(prepared.branch.as_deref(), Some(BRANCH));
    assert_eq!(
        crate::jj::bookmark_commit(&jj, &store, BRANCH).as_deref(),
        Some(tip.as_str()),
        "the round starts at the PR's fork tip"
    );
    let mode = crate::orchestrator::catch_up::mode_for(&orch.db.local, "project", &store, BRANCH)
        .await
        .unwrap()
        .expect("merge catch-up mode is in force for the round's branch");
    assert!(
        mode.set_by
            .contains(&format!("accepted adopt request {}", adopt.id)),
        "{}",
        mode.set_by
    );
    // The foreign branch never became a name: its observation is gone and no
    // ref of the backing repository names it.
    let backing = git_stdout(&checkout, &["for-each-ref", "--format=%(refname)"]);
    assert!(!backing.contains("contribution-observed"), "{backing}");
    assert!(!backing.contains(HEAD_REF), "{backing}");
    // The round's builder, and the review its recipe runs after it on the
    // same branch.
    orch.db
        .local
        .execute_script(format!(
            "UPDATE jobs SET branch='{BRANCH}', recipe_node_id='{builder_node}' WHERE id='job';
             INSERT INTO jobs(id,execution_id,recipe_node_id,parent_job_id,issue_id,project_id,node_name,status,branch,created_at,updated_at,uri_segment)
               VALUES('reviewer','execution','{review_node}','job','issue','project','Review','idle','{BRANCH}',1,1,'review');"
        ))
        .await
        .unwrap();
    Some(Steward {
        orch,
        root,
        checkout,
        origin,
        upstream_git,
        upstream_refs,
        upstream,
        gh_log,
        jj,
        store,
        contribution_id: row.id,
        adopt_id: adopt.id,
        tip,
    })
}

/// One sealed commit on the round's branch, writing `file`; returns the new
/// head.
fn commit(steward: &Steward, file: &str, contents: &str) -> String {
    let workspace = steward.root.path().join("round");
    if !workspace.exists() {
        crate::jj::add_workspace(
            &steward.jj,
            &steward.store,
            &workspace,
            BRANCH,
            BRANCH,
            None,
        )
        .unwrap();
    }
    std::fs::write(workspace.join(file), contents).unwrap();
    crate::jj::seal(&steward.jj, &workspace, &format!("write {file}"), None).unwrap();
    let head = crate::jj::bookmark_commit(&steward.jj, &steward.store, BRANCH).unwrap();
    assert_ne!(head, steward.tip);
    head
}

/// The agent's work this round: one sealed commit on the round's branch.
fn commit_round(steward: &Steward) -> String {
    commit(
        steward,
        "prefill.rs",
        "pub fn prefill() {}\npub fn chunked() {}\n",
    )
}

/// The round's review writes a verdict at `head`, as the newest version.
/// Inserted directly: the write path has its own tests, and these test the
/// gate that reads it.
async fn verdict(steward: &Steward, head: &str, approved: bool) {
    let data = if approved {
        r#"{"verdict":"approved"}"#
    } else {
        r#"{"verdict":"changes_requested","findings":[{"summary":"Bound the chunk","detail":"A long prompt allocates without limit"}]}"#
    };
    steward
        .orch
        .db
        .local
        .execute(
            "INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version,
                    output_name, created_at, updated_at, written_at_commit, written_by_job_id)
             SELECT ?1, 'reviewer', 'review-verdict', 1, ?2, COALESCE(MAX(version), 0) + 1,
                    'verdict', ?3, ?3, ?4, 'reviewer'
               FROM artifacts WHERE job_id = 'reviewer' AND output_name = 'verdict'",
            (
                uuid::Uuid::new_v4().to_string(),
                data.to_string(),
                now_ms(),
                head.to_string(),
            ),
        )
        .await
        .unwrap();
}

/// The round's job files `update`, naming only its act.
async fn file_update(steward: &Steward) -> Result<OperatorRequest, String> {
    file(
        &steward.orch,
        &callback("run"),
        FileOperatorRequest {
            kind: RequestKind::UpstreamContribution,
            target: None,
            act: Some(ContributionAct::Update),
            rationale: "Push this round's work to the PR.".into(),
            waiting: vec![],
            requirements: Default::default(),
        },
    )
    .await
    .map(|filed| filed.request)
}

/// How many `update` cards this round has.
async fn update_cards(steward: &Steward) -> i64 {
    steward
        .orch
        .db
        .local
        .query_one(
            "SELECT COUNT(*) FROM requests WHERE coalescing_key = ?1",
            ("upstream_contribution:update:execution".to_string(),),
            |row| {
                use crate::storage::RowExt;
                row.i64(0)
            },
        )
        .await
        .unwrap()
}

/// The card's review row and why it cannot be accepted, if it cannot.
fn review_of(card: &OperatorRequest) -> (serde_json::Value, Option<String>) {
    let facts = card.facts.as_ref().expect("the card has facts");
    (
        facts.document["document"]["review"].clone(),
        facts.unavailable.clone(),
    )
}

async fn reviewer_node(steward: &Steward) -> String {
    crate::jobs::queries::home_uri_for_job(&steward.orch.db.local, "reviewer")
        .await
        .unwrap()
        .unwrap()
}

/// The review approves `head`, the round's job files `update`, and the
/// operator accepts the card that freezes the fast-forward from the tip to
/// `head`.
async fn accepted_update(steward: &Steward, head: &str) -> OperatorRequest {
    verdict(steward, head, true).await;
    let filed = file_update(steward).await.unwrap();
    // A filing that joins an open card leaves its facts as last published.
    refresh_facts(&steward.orch, &filed.id).await.unwrap();
    let card = get(&steward.orch, &filed.id).await.unwrap().unwrap();
    let (review, unavailable) = review_of(&card);
    assert_eq!(unavailable, None);
    let reviewer = reviewer_node(steward).await;
    assert_eq!(review["commit"], head);
    assert_eq!(review["reviewerNode"], reviewer.as_str());
    assert_eq!(review["verdictUri"], format!("{reviewer}/verdict"));
    assert!(review["version"].as_i64().is_some(), "{review}");
    let accepted = accept_as(&steward.orch, &card, device_owner(now_ms()))
        .await
        .unwrap();
    let act = accepted.attempts[0]
        .acceptance
        .upstream_contribution
        .clone()
        .unwrap();
    assert_eq!(act.act, ContributionAct::Update);
    assert_eq!(act.expected_old, steward.tip);
    assert_eq!(act.new_head.as_deref(), Some(head));
    assert_eq!(
        act.refspec,
        Some(format!("{head}:refs/heads/{HEAD_REF}")),
        "one exact commit to one exact ref, with no `+`"
    );
    accepted
}

/// The whole path: filed, adopted, worked on, and pushed. Origin's PR branch
/// fast-forwards to the round's head and nothing else on origin moves,
/// upstream is untouched, GitHub is only read, and the act journal records
/// both acts with the heads they moved between.
#[tokio::test]
#[serial_test::serial(jj)]
async fn an_adopted_pr_is_pushed_as_a_fast_forward_of_its_head_branch_alone() {
    let Some(steward) = adopted().await else {
        return;
    };
    let head = commit_round(&steward);
    let origin_before = refs(&steward.origin);
    let accepted = accepted_update(&steward, &head).await;
    dispatch_accepted(&steward.orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap();
    let done = get(&steward.orch, &accepted.id).await.unwrap().unwrap();
    assert_eq!(done.state, RequestState::Done);

    let mut expected = origin_before;
    expected.insert(format!("refs/heads/{HEAD_REF}"), head.clone());
    assert_eq!(
        refs(&steward.origin),
        expected,
        "only the PR's head branch moved"
    );
    assert_eq!(
        refs(&steward.upstream_git),
        steward.upstream_refs,
        "upstream is untouched"
    );

    let db = &steward.orch.db.local;
    let acts = rows::acts(db, &steward.contribution_id).await.unwrap();
    let adopt = acts
        .iter()
        .find(|act| act.act == "adopt")
        .expect("the adopt act is journalled");
    assert_eq!(adopt.request_id, steward.adopt_id);
    assert_eq!(
        (
            adopt.old_head.as_deref(),
            adopt.new_head.as_deref(),
            adopt.outcome.as_deref()
        ),
        (None, Some(steward.tip.as_str()), Some("done"))
    );
    let update = acts
        .iter()
        .find(|act| act.act == "update")
        .expect("the update act is journalled");
    assert!(accepted.member_request_ids.contains(&update.request_id));
    assert_eq!(
        (
            update.old_head.as_deref(),
            update.new_head.as_deref(),
            update.outcome.as_deref()
        ),
        (
            Some(steward.tip.as_str()),
            Some(head.as_str()),
            Some("done")
        )
    );
    assert_eq!(
        update.credential.as_deref(),
        Some(crate::operator_requests::upstream_contribution::CREDENTIAL)
    );
    let row = rows::get(db, &steward.contribution_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.last_known_head_sha.as_deref(), Some(head.as_str()));
    assert_eq!(row.imported_head_sha.as_deref(), Some(steward.tip.as_str()));

    let calls = std::fs::read_to_string(&steward.gh_log).unwrap();
    let read = format!("api repos/{}/pulls/{PR}", steward.upstream);
    assert!(
        !calls.is_empty() && calls.lines().all(|call| call == read),
        "GitHub is only read: {calls}"
    );
}

/// Someone pushes to the PR's branch after the operator accepted: the claim
/// sees origin's tip moved, nothing is pushed, their commit stays, and the
/// card reopens on what stands now.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_head_branch_moved_after_acceptance_pushes_nothing_and_reopens_the_card() {
    let Some(steward) = adopted().await else {
        return;
    };
    let head = commit_round(&steward);
    let accepted = accepted_update(&steward, &head).await;
    let checkout = &steward.checkout;
    let tree = git_stdout(
        checkout,
        &["rev-parse", &format!("{}^{{tree}}", steward.tip)],
    );
    let theirs = git_stdout(
        checkout,
        &[
            "commit-tree",
            &tree,
            "-p",
            &steward.tip,
            "-m",
            "a reviewer's suggestion",
        ],
    );
    let refspec = format!("{theirs}:refs/heads/{HEAD_REF}");
    git(checkout, &["push", "-q", "origin", &refspec]);

    let refused = dispatch_accepted(&steward.orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap_err();
    assert!(
        refused.contains("moved") && refused.contains("nothing was pushed"),
        "{refused}"
    );
    let branch = format!("refs/heads/{HEAD_REF}");
    assert_eq!(
        git_stdout(&steward.origin, &["rev-parse", &branch]),
        theirs,
        "their commit stays on origin"
    );
    let reopened = get(&steward.orch, &accepted.id).await.unwrap().unwrap();
    assert_eq!(reopened.state, RequestState::Open);
    let db = &steward.orch.db.local;
    assert!(!rows::has_done_update(db, &steward.contribution_id)
        .await
        .unwrap());
}

/// An adoption whose verification fails leaves no observation behind: the
/// observed fork tip is not the one the operator accepted, so verification
/// refuses it and deletes `refs/cairn/contribution-observed/<id>`, and no
/// foreign tip outlives the act that fetched it.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_refused_adoption_verification_deletes_its_observation_ref() {
    use crate::operator_requests::upstream_contribution as contribution;

    let Some(steward) = adopted().await else {
        return;
    };
    let (store, id) = (steward.store.clone(), steward.contribution_id.clone());
    let observed = tokio::task::spawn_blocking(move || {
        crate::jj::fetch_contribution_observation(&store, &id, HEAD_REF)
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(observed.as_deref(), Some(steward.tip.as_str()));
    let observation = crate::jj::contribution_observation_ref(&steward.contribution_id);
    let backing = git_stdout(&steward.checkout, &["for-each-ref", "--format=%(refname)"]);
    assert!(backing.contains(&observation), "{backing}");

    let request = get(&steward.orch, &steward.adopt_id)
        .await
        .unwrap()
        .unwrap();
    let attempt = &request.attempts[0];
    let context = crate::operator_requests::AcceptedRequestContext {
        event_id: attempt.authorization_event_id.clone(),
        claim_id: "claim".into(),
        acceptance: attempt.acceptance.clone(),
        adapter: steward
            .orch
            .operator_requests
            .consumer(contribution::KIND)
            .unwrap(),
    };
    let (filing, act) = contribution::frozen(context.acceptance()).unwrap();
    let mut accepted = act.clone();
    accepted.expected_old = "0".repeat(40);
    let report = contribution::settled(
        cairn_common::requests::RequestAttemptOutcome::Done,
        serde_json::json!({"phase": "adopt"}),
    );
    let Err(refused) =
        contribution::adopt::verify(&steward.orch, &context, &filing, &accepted, report).await
    else {
        panic!("verifying against a tip other than the accepted one must refuse");
    };
    assert!(refused.contains("rather than the accepted"), "{refused}");
    let backing = git_stdout(&steward.checkout, &["for-each-ref", "--format=%(refname)"]);
    assert!(!backing.contains("contribution-observed"), "{backing}");
}

/// A later round's filing reserves the PR and files its `adopt` card, then its
/// launch stalls past the reservation's lifetime and another filing takes the
/// PR over. The stale card is refused at acceptance and at dispatch, and
/// neither the dispatch nor its verification fetches the observation ref or
/// journals an act for the round that never started.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_stale_adopt_card_whose_reservation_was_taken_over_adopts_nothing() {
    use crate::operator_requests::upstream_contribution as contribution;

    let Some(steward) = adopted().await else {
        return;
    };
    let (orch, db) = (&steward.orch, &steward.orch.db.local);
    let first = get(orch, &steward.adopt_id).await.unwrap().unwrap();
    let first_attempt = &first.attempts[0];
    let target = contribution::decode(first.target.as_deref())
        .unwrap()
        .contribution;
    // The first round has ended; the next filing reserves the PR for
    // `execution-2` and files its card.
    sql(
        orch,
        "UPDATE executions SET status='completed' WHERE id='execution'",
    )
    .await;
    let filed_at = now_ms();
    let reserve = |observed_at_ms: i64| rows::ImportedPr {
        id: steward.contribution_id.clone(),
        project_id: "project".into(),
        upstream_full_name: target.upstream_full_name.clone(),
        pr_number: PR,
        head_repository: ORIGIN.into(),
        head_ref: HEAD_REF.into(),
        base_ref: "main".into(),
        head_sha: steward.tip.clone(),
        state: rows::ContributionState::Open,
        filing_issue_id: "issue".into(),
        observed_at_ms,
    };
    let claimed = rows::claim(db, &reserve(filed_at), "execution-2")
        .await
        .unwrap();
    assert!(
        matches!(claimed, rows::Claim::Reserved { .. }),
        "{claimed:?}"
    );
    let stale = contribution::file_adopt(orch, &callback("thread-run"), &target, "execution-2")
        .await
        .unwrap();
    // Its launch stalls; past the reservation's lifetime another filing takes
    // the PR over, so `execution-2` can never be inserted. The tip the card's
    // facts fetched is cleared, to see whether anything fetches it again.
    let claimed = rows::claim(
        db,
        &reserve(filed_at + rows::RESERVATION_TTL_MS + 1),
        "execution-3",
    )
    .await
    .unwrap();
    assert!(
        matches!(claimed, rows::Claim::Reserved { .. }),
        "{claimed:?}"
    );
    crate::jj::delete_contribution_observation(&steward.store, &steward.contribution_id).unwrap();
    let observation = crate::jj::contribution_observation_ref(&steward.contribution_id);
    let acts_before = rows::acts(db, &steward.contribution_id).await.unwrap();

    let card = get(orch, &stale.id).await.unwrap().unwrap();
    let refused = accept_as(orch, &card, device_owner(now_ms()))
        .await
        .unwrap_err();
    let lost = "execution-2 was never started: its filing's reservation";
    assert!(
        refused.contains(lost) && refused.contains("decline it"),
        "{refused}"
    );

    // A dispatch and verification of the stale round, as if it had been
    // accepted before the takeover, refuse before fetching or journalling.
    let (mut filing, act) = contribution::frozen(&first_attempt.acceptance).unwrap();
    filing.execution_id = "execution-2".into();
    let act = act.clone();
    let report = contribution::adopt::dispatch(orch, &filing, &act).await;
    assert_eq!(
        report.outcome,
        cairn_common::requests::RequestAttemptOutcome::Failed
    );
    assert!(report.document["error"].as_str().unwrap().contains(lost));
    let context = crate::operator_requests::AcceptedRequestContext {
        event_id: first_attempt.authorization_event_id.clone(),
        claim_id: "claim".into(),
        acceptance: first_attempt.acceptance.clone(),
        adapter: orch.operator_requests.consumer(contribution::KIND).unwrap(),
    };
    let done = contribution::settled(
        cairn_common::requests::RequestAttemptOutcome::Done,
        serde_json::json!({"phase": "adopt"}),
    );
    let Err(refused) = contribution::adopt::verify(orch, &context, &filing, &act, done).await
    else {
        panic!("verifying a round that never started must refuse");
    };
    assert!(refused.contains(lost), "{refused}");
    let backing = git_stdout(&steward.checkout, &["for-each-ref", "--format=%(refname)"]);
    assert!(!backing.contains(&observation), "{backing}");
    assert_eq!(
        rows::acts(db, &steward.contribution_id).await.unwrap(),
        acts_before
    );
}

/// Filing `update` is refused, and nothing is filed, unless the latest review
/// approves the round's head: with no verdict the reviewer is named, and an
/// approval of an earlier head names both heads.
#[tokio::test]
#[serial_test::serial(jj)]
async fn an_update_the_latest_review_has_not_approved_files_nothing() {
    let Some(steward) = adopted().await else {
        return;
    };
    let first = commit_round(&steward);
    let refused = file_update(&steward).await.unwrap_err();
    let reviewer = reviewer_node(&steward).await;
    assert!(
        refused.contains("No review verdict was recorded")
            && refused.contains(&format!("Message {reviewer}"))
            && refused.contains("Nothing was filed"),
        "{refused}"
    );
    verdict(&steward, &first, true).await;
    let second = commit(&steward, "chunk.rs", "pub const CHUNK: usize = 512;\n");
    let refused = file_update(&steward).await.unwrap_err();
    assert!(
        refused.contains(&format!("approved `{first}`, not head `{second}`"))
            && refused.contains("Nothing was filed"),
        "{refused}"
    );
    assert_eq!(update_cards(&steward).await, 0);
}

/// An execution started before stewardship required a verdict, on a recipe
/// with no review that writes one, is told to start a new round rather than
/// to message a reviewer that cannot approve anything.
#[tokio::test]
#[serial_test::serial(jj)]
async fn an_update_from_a_round_whose_recipe_writes_no_verdict_is_refused() {
    let Some(steward) = adopted().await else {
        return;
    };
    let db = &steward.orch.db.local;
    let text = db
        .query_opt_text("SELECT snapshot FROM executions WHERE id = 'execution'", ())
        .await
        .unwrap()
        .unwrap();
    let mut snapshot: crate::models::ExecutionSnapshot = serde_json::from_str(&text).unwrap();
    snapshot.recipe.nodes.clear();
    snapshot.recipe.edges.clear();
    db.execute(
        "UPDATE executions SET snapshot = ?1 WHERE id = 'execution'",
        (snapshot.to_json().unwrap(),),
    )
    .await
    .unwrap();
    commit_round(&steward);
    let refused = file_update(&steward).await.unwrap_err();
    assert!(
        refused
            .contains("recipe has no single review of its builder that produces a review verdict")
            && refused.contains("Start a new round")
            && refused.contains("`build`")
            && refused.contains("Nothing was filed")
            && !refused.contains("Message"),
        "{refused}"
    );
    assert_eq!(update_cards(&steward).await, 0);
}

/// An approval carries to a head reached from it only through an accepted
/// replay whose comparison found the patch unchanged. Without that
/// comparison (as a merge-mode catch-up leaves it) it does not.
#[tokio::test]
#[serial_test::serial(jj)]
async fn an_approval_carries_only_across_a_replay_proven_unchanged() {
    let Some(steward) = adopted().await else {
        return;
    };
    let approved = commit_round(&steward);
    verdict(&steward, &approved, true).await;
    let replayed = commit(&steward, "replayed.rs", "// the same patch, replayed\n");
    let db = &steward.orch.db.local;
    db.execute(
        "INSERT INTO branch_advance_acceptances
           (id, project_id, store_path, branch, head_before, head_after, base_branch,
            base_commit, captured_operation, dropped_commits_json, inherited_drops_json,
            status, created_at)
         VALUES('replay','project','/store',?1,?2,?3,'main@upstream','base','op','[]','[]','accepted',?4)",
        (BRANCH.to_string(), approved.clone(), replayed.clone(), now_ms()),
    )
    .await
    .unwrap();
    let refused = file_update(&steward).await.unwrap_err();
    assert!(
        refused.contains(&format!("approved `{approved}`, not head `{replayed}`")),
        "{refused}"
    );
    db.execute(
        "INSERT INTO replay_comparisons
           (project_id, store_path, bookmark, before_commit, after_commit, outcome, reason, observed_ms)
         VALUES('project','/store',?1,?2,?3,'unchanged',NULL,?4)",
        (BRANCH.to_string(), approved.clone(), replayed.clone(), now_ms()),
    )
    .await
    .unwrap();
    let filed = file_update(&steward).await.unwrap();
    let card = get(&steward.orch, &filed.id).await.unwrap().unwrap();
    let (review, unavailable) = review_of(&card);
    assert_eq!(unavailable, None);
    assert_eq!(review["commit"], approved.as_str());
    let pushed = card.facts.as_ref().unwrap().document["upstreamContribution"]["newHead"].clone();
    assert_eq!(pushed, replayed.as_str());
}

/// A commit after the card was filed leaves the open card unacceptable with
/// the reason, and accepting it pushes nothing.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_head_moved_after_filing_leaves_the_card_unacceptable() {
    let Some(steward) = adopted().await else {
        return;
    };
    let first = commit_round(&steward);
    verdict(&steward, &first, true).await;
    let filed = file_update(&steward).await.unwrap();
    let second = commit(&steward, "chunk.rs", "pub const CHUNK: usize = 512;\n");
    let origin_before = refs(&steward.origin);
    refresh_facts(&steward.orch, &filed.id).await.unwrap();
    let card = get(&steward.orch, &filed.id).await.unwrap().unwrap();
    let (_, unavailable) = review_of(&card);
    let unavailable = unavailable.expect("the card cannot be accepted");
    assert!(
        unavailable.contains(&format!("approved `{first}`, not head `{second}`")),
        "{unavailable}"
    );
    assert!(accept_as(&steward.orch, &card, device_owner(now_ms()))
        .await
        .is_err());
    assert_eq!(refs(&steward.origin), origin_before, "nothing was pushed");
}

/// Changes requested after the card was presented void it: before
/// acceptance, acceptance is refused through the card's facts; after
/// acceptance, the claim refuses and nothing is pushed or journalled. The
/// `review` row is printed rather than material only because of these gates.
#[tokio::test]
#[serial_test::serial(jj)]
async fn changes_requested_after_presentation_void_the_card_and_push_nothing() {
    let Some(steward) = adopted().await else {
        return;
    };
    let head = commit_round(&steward);
    let origin_before = refs(&steward.origin);

    verdict(&steward, &head, true).await;
    let filed = file_update(&steward).await.unwrap();
    let card = get(&steward.orch, &filed.id).await.unwrap().unwrap();
    verdict(&steward, &head, false).await;
    assert!(accept_as(&steward.orch, &card, device_owner(now_ms()))
        .await
        .is_err());
    let card = get(&steward.orch, &filed.id).await.unwrap().unwrap();
    let (_, unavailable) = review_of(&card);
    assert!(
        unavailable
            .as_deref()
            .is_some_and(|why| why.contains("requested changes")),
        "{unavailable:?}"
    );

    let accepted = accepted_update(&steward, &head).await;
    verdict(&steward, &head, false).await;
    let refused = dispatch_accepted(&steward.orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap_err();
    assert!(
        refused.contains("requested changes") && refused.contains("Nothing was pushed"),
        "{refused}"
    );
    assert_eq!(refs(&steward.origin), origin_before, "nothing was pushed");
    let acts = rows::acts(&steward.orch.db.local, &steward.contribution_id)
        .await
        .unwrap();
    assert!(!acts.iter().any(|act| act.act == "update"), "{acts:?}");
}

/// A withdrawal written while the claim's recheck is in its remote reads is
/// seen: the approval is read after them, so the claim refuses and nothing is
/// pushed. The push reads the approval once more itself, immediately before it
/// starts.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_withdrawal_during_the_claims_remote_reads_pushes_nothing() {
    use crate::operator_requests::upstream_contribution as contribution;

    let Some(steward) = adopted().await else {
        return;
    };
    let head = commit_round(&steward);
    let origin_before = refs(&steward.origin);
    let accepted = accepted_update(&steward, &head).await;

    let (reached, resume) = contribution::update::recheck_pause::after_remote_reads("execution");
    let claim = cairn_common::task::spawn({
        let orch = steward.orch.clone();
        let event = accepted.attempts[0].authorization_event_id.clone();
        async move { dispatch_accepted(&orch, &event).await }
    });
    reached.notified().await;
    verdict(&steward, &head, false).await;
    resume.notify_one();
    let refused = claim.await.unwrap().unwrap_err();
    assert!(
        refused.contains("requested changes") && refused.contains("Nothing was pushed"),
        "{refused}"
    );
    assert_eq!(refs(&steward.origin), origin_before, "nothing was pushed");

    let (filing, act) = contribution::frozen(&accepted.attempts[0].acceptance).unwrap();
    let report = contribution::update::dispatch(&steward.orch, &filing, act).await;
    assert_eq!(
        report.outcome,
        cairn_common::requests::RequestAttemptOutcome::Failed
    );
    let error = report.document["error"].as_str().unwrap_or_default();
    assert!(error.contains("requested changes"), "{error}");
    assert_eq!(refs(&steward.origin), origin_before, "nothing was pushed");
}

/// A later round on the stewarded issue names no contribution: the issue
/// remembers its PR, and the round is filed held on a fresh `adopt` keyed to
/// its own execution, never on the earlier round's act. The fork moved on
/// since that act, so the new card freezes the tip as it stands now; once the
/// operator accepts it the release creates the round's jobs, and the builder's
/// branch is minted at that tip while its declared base stays the read-only
/// upstream branch.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_remembered_round_adopts_the_current_fork_tip_afresh_before_its_builder_starts() {
    use crate::execution::recipe::LaunchIntent;
    use crate::operator_requests::upstream_contribution as contribution;

    let Some(steward) = adopted().await else {
        return;
    };
    let (orch, db) = (&steward.orch, &steward.orch.db.local);
    // The round launches `build` from disk, as an agent's append does.
    for (path, body) in [
        (
            "recipes/build.yaml",
            include_str!("../../../../../packs/core/recipes/build.yaml"),
        ),
        (
            "agents/build.md",
            include_str!("../../../../../packs/core/agents/build.md"),
        ),
        (
            "agents/planner.md",
            include_str!("../../../../../packs/core/agents/planner.md"),
        ),
        (
            "agents/pr-review.md",
            include_str!("../../../../../packs/core/agents/pr-review.md"),
        ),
    ] {
        let path = orch.config_dir.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, body).unwrap();
    }
    // The first round has ended, and a reviewer pushed to the PR's branch
    // since its adopt act fixed the tip.
    sql(
        orch,
        "UPDATE executions SET status='complete' WHERE id='execution'",
    )
    .await;
    sql(
        orch,
        "UPDATE jobs SET status='complete' WHERE execution_id='execution'",
    )
    .await;
    let checkout = &steward.checkout;
    let tree = git_stdout(
        checkout,
        &["rev-parse", &format!("{}^{{tree}}", steward.tip)],
    );
    let moved = git_stdout(
        checkout,
        &[
            "commit-tree",
            &tree,
            "-p",
            &steward.tip,
            "-m",
            "a reviewer's suggestion",
        ],
    );
    git(
        checkout,
        &[
            "push",
            "-q",
            "origin",
            &format!("{moved}:refs/heads/{HEAD_REF}"),
        ],
    );
    let base = git_stdout(checkout, &["rev-parse", "main"]);
    assert_ne!(moved, steward.tip);
    assert_ne!(moved, base);
    // Upstream's main moved too, adding its own `prefill.rs`: the fork tip
    // and the followed branch have diverged and conflict, as omlx's did.
    git(checkout, &["checkout", "-q", "-b", "upstream-next", "main"]);
    std::fs::write(checkout.join("prefill.rs"), "pub fn upstream() {}\n").unwrap();
    git(checkout, &["add", "-A"]);
    git(checkout, &["commit", "-q", "-m", "upstream prefill"]);
    let upstream_next = git_stdout(checkout, &["rev-parse", "HEAD"]);
    git(checkout, &["push", "-q", "upstream", "upstream-next:main"]);
    git(checkout, &["checkout", "-q", "main"]);
    git(checkout, &["branch", "-D", "upstream-next"]);
    assert_eq!(
        git_stdout(checkout, &["merge-base", &moved, &upstream_next]),
        base,
        "the fork tip and upstream's main share only the old base"
    );
    let upstream_refs = refs(&steward.upstream_git);
    let (jj, store) = (&steward.jj, &steward.store);
    std::thread::scope(|scope| {
        scope
            .spawn(|| crate::jj::import_remote_bookmark(jj, store, "upstream", "main").unwrap())
            .join()
            .unwrap()
    });

    // Preparation names nothing and finds the PR the issue stewards, at its
    // current head; the preview says why the round adopts again.
    let prepared = filing::prepare_round(orch, "project", 1, None, "build", None, None, None)
        .await
        .unwrap()
        .expect("the issue remembers the PR it stewards");
    assert_eq!(prepared.target.contribution_id, steward.contribution_id);
    assert_eq!(prepared.head_sha, moved);
    // Naming the same PR explicitly prepares the same round.
    let named =
        ContributionRef::parse(&serde_json::json!(format!("{}#{PR}", steward.upstream))).unwrap();
    let explicit =
        filing::prepare_round(orch, "project", 1, Some(named), "build", None, None, None)
            .await
            .unwrap()
            .expect("an explicit reference prepares a round");
    assert_eq!(
        (explicit.target.contribution_id, explicit.head_sha),
        (steward.contribution_id.clone(), moved.clone())
    );
    let preview = prepared.would_adopt();
    assert!(
        preview.contains("Each round accepts its current fork tip"),
        "{preview}"
    );
    let requests_before = update_cards(&steward).await;
    let execution_filing = crate::mcp::handlers::executions::resolve_filing(
        orch,
        "project",
        1,
        Some("build"),
        Default::default(),
        None,
    )
    .await
    .unwrap();
    let started = filing::file(
        orch,
        &callback("thread-run"),
        "project",
        1,
        prepared,
        execution_filing,
        None,
        None,
        LaunchIntent::NewAttempt,
        vec![],
    )
    .await
    .unwrap();
    assert!(started.account.contains("HELD"), "{}", started.account);
    assert_eq!(update_cards(&steward).await, requests_before);

    // The round is held with no jobs, its snapshot names the same PR, and its
    // PR step is pruned.
    let round = db
        .query_opt_text(
            "SELECT id FROM executions WHERE issue_id='issue' ORDER BY seq DESC LIMIT 1",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert_ne!(round, "execution");
    let status = |sql: &'static str| {
        let round = round.clone();
        async move { db.query_opt_text(sql, (round,)).await.unwrap() }
    };
    assert_eq!(
        status("SELECT status FROM executions WHERE id=?1")
            .await
            .as_deref(),
        Some("held")
    );
    let jobs = |round: String| async move {
        db.query_opt_i64("SELECT COUNT(*) FROM jobs WHERE execution_id=?1", (round,))
            .await
            .unwrap()
            .unwrap()
    };
    assert_eq!(jobs(round.clone()).await, 0, "no jobs while held");
    let snapshot: crate::models::ExecutionSnapshot = serde_json::from_str(
        &status("SELECT snapshot FROM executions WHERE id=?1")
            .await
            .unwrap(),
    )
    .unwrap();
    let target = snapshot.contribution.as_ref().expect("the round stewards");
    assert_eq!(target.contribution_id, steward.contribution_id);
    assert_eq!((target.pr_number, target.head_ref.as_str()), (PR, HEAD_REF));
    assert!(
        !snapshot.recipe.nodes.iter().any(|node| node.name == "PR"),
        "the PR step is pruned"
    );

    // A fresh adopt card, keyed to this round's execution, freezes the tip
    // as it stands now rather than reusing the first round's act.
    let key = format!("{}:adopt:{round}", contribution::KIND);
    let adopt_id = db
        .query_opt_text("SELECT id FROM requests WHERE coalescing_key=?1", (key,))
        .await
        .unwrap()
        .expect("the round's adopt card");
    assert_ne!(adopt_id, steward.adopt_id);
    let card = get(orch, &adopt_id).await.unwrap().unwrap();
    assert_eq!(card.state, RequestState::Open);
    let accepted = accept_as(orch, &card, device_owner(now_ms()))
        .await
        .unwrap();
    let (frozen, act) = contribution::frozen(&accepted.attempts[0].acceptance).unwrap();
    assert_eq!(frozen.execution_id, round);
    assert_eq!(
        (act.act, act.expected_old.as_str()),
        (ContributionAct::Adopt, moved.as_str())
    );
    dispatch_accepted(orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap();
    assert_eq!(
        get(orch, &adopt_id).await.unwrap().unwrap().state,
        RequestState::Done
    );
    let adopts: Vec<_> = rows::acts(db, &steward.contribution_id)
        .await
        .unwrap()
        .into_iter()
        .filter(|act| act.act == "adopt")
        .map(|act| (act.request_id, act.new_head))
        .collect();
    assert_eq!(
        adopts,
        vec![
            (steward.adopt_id.clone(), Some(steward.tip.clone())),
            (adopt_id.clone(), Some(moved.clone())),
        ]
    );

    // The done act releases the round, and its release creates the jobs.
    crate::execution::gates::sweep::evaluate_execution(orch, &round)
        .await
        .unwrap();
    assert_ne!(
        status("SELECT status FROM executions WHERE id=?1")
            .await
            .as_deref(),
        Some("held")
    );
    assert!(jobs(round.clone()).await > 0, "the release creates jobs");
    let builder = status("SELECT id FROM jobs WHERE execution_id=?1 AND node_name='Builder'")
        .await
        .expect("the round's builder");
    let job = crate::execution::jobs::persistence::load_job(
        db.clone(),
        builder.clone(),
        "the round's builder",
    )
    .await
    .unwrap();
    assert_eq!(
        job.base_branch.as_deref(),
        Some("main@upstream"),
        "the declared base is the read-only upstream branch"
    );

    // Its branch is minted at the tip this round adopted, not the base and
    // not the first round's tip, in merge catch-up mode by this acceptance.
    let next_branch = "agent/project-1-builder-2";
    let behavior = crate::execution::step_behavior::StepBehavior {
        mints_branch: true,
        inherits_branch: false,
        requires_parent_head: false,
    };
    let prepared = std::thread::scope(|scope| {
        scope
            .spawn(|| {
                crate::execution::jobs::lifecycle::prepare_store_coordinate(
                    orch,
                    jj,
                    store,
                    checkout,
                    &job,
                    &behavior,
                    |_: &str| None,
                    |_: &str| unreachable!("a minting job reads no parent"),
                    || Ok(next_branch.to_string()),
                )
                .map_err(|refusal| refusal.to_string())
            })
            .join()
            .unwrap()
    })
    .expect("the remembered round's branch is minted");
    assert_eq!(prepared.branch.as_deref(), Some(next_branch));
    assert_eq!(
        crate::jj::bookmark_commit(jj, store, next_branch).as_deref(),
        Some(moved.as_str()),
        "the builder starts at the tip this round adopted, not upstream's diverged main"
    );
    assert_ne!(moved, upstream_next);
    let mode = crate::orchestrator::catch_up::mode_for(db, "project", store, next_branch)
        .await
        .unwrap()
        .expect("merge catch-up mode is in force for the new bookmark");
    assert!(
        mode.set_by
            .contains(&format!("accepted adopt request {adopt_id}")),
        "{}",
        mode.set_by
    );
    assert_eq!(
        refs(&steward.upstream_git),
        upstream_refs,
        "the round writes nothing upstream"
    );
}
