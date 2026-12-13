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
    let mut snapshot = crate::models::ExecutionSnapshot::new(
        crate::models::RecipeSnapshot {
            id: "build".to_string(),
            name: "Build".to_string(),
            description: None,
            trigger: crate::models::RecipeTrigger::Manual,
            nodes: vec![],
            edges: vec![],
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
    snapshot.contribution = Some(target.clone());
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
    orch.db
        .local
        .execute(
            "UPDATE jobs SET branch=?1 WHERE id='job'",
            (BRANCH.to_string(),),
        )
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

/// The agent's work this round: one sealed commit on the round's branch.
fn commit_round(steward: &Steward) -> String {
    let workspace = steward.root.path().join("round");
    crate::jj::add_workspace(
        &steward.jj,
        &steward.store,
        &workspace,
        BRANCH,
        BRANCH,
        None,
    )
    .unwrap();
    std::fs::write(
        workspace.join("prefill.rs"),
        "pub fn prefill() {}\npub fn chunked() {}\n",
    )
    .unwrap();
    crate::jj::seal(&steward.jj, &workspace, "prefill: chunk long prompts", None).unwrap();
    let head = crate::jj::bookmark_commit(&steward.jj, &steward.store, BRANCH).unwrap();
    assert_ne!(head, steward.tip);
    head
}

/// The round's job files `update`, naming only its act, and the operator
/// accepts the card that freezes the fast-forward from the tip to `head`.
async fn accepted_update(steward: &Steward, head: &str) -> OperatorRequest {
    let filed = file(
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
    .unwrap();
    let card = get(&steward.orch, &filed.request.id)
        .await
        .unwrap()
        .unwrap();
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
