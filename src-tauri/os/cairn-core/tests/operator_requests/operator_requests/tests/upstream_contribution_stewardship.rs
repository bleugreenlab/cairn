use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use cairn_common::requests::{
    ContributionAct, FileOperatorRequest, OperatorRequest, RequestKind, RequestState,
};
use cairn_db::storage::upstream_contributions as rows;

use super::fenced_command_acceptance::{accept_as, device_owner};
use super::*;
use cairn_core::upstream_contributions::filing::{self, ContributionRef};
use cairn_core::upstream_contributions::testing::{Fork, HEAD_REF, ORIGIN, PR};
use cairn_core_base::jj::tests::{git, git_stdout};
const BRANCH: &str = "agent/project-1-builder-1";

struct Steward {
    orch: Orchestrator,
    root: tempfile::TempDir,
    checkout: PathBuf,
    origin: PathBuf,
    upstream_git: PathBuf,
    upstream_refs: BTreeMap<String, String>,
    upstream: String,
    gh_log: PathBuf,
    jj: cairn_core_base::jj::JjEnv,
    store: PathBuf,
    contribution_id: String,
    adopt_id: String,
    tip: String,
}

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

async fn adopted() -> Option<Steward> {
    let orch = fixture().await;
    let Fork {
        root,
        checkout,
        origin,
        upstream_git,
        upstream,
        gh_log,
        jj,
        store,
        tip,
    } = cairn_core::upstream_contributions::testing::fork(&orch, "project").await?;
    let upstream_refs = refs(&upstream_git);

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
    let recipe = cairn_core::models::RecipeFile::from_yaml(include_str!(
        "../../../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml"
    ))
    .unwrap()
    .into_recipe(Some("default".into()), None);
    let mut snapshot = cairn_core::models::ExecutionSnapshot::new(
        cairn_core::models::RecipeSnapshot {
            id: recipe.id,
            name: recipe.name,
            description: recipe.description,
            trigger: recipe.trigger,
            nodes: recipe.nodes,
            edges: recipe.edges,
        },
        Default::default(),
        Default::default(),
        cairn_core::models::TriggerContext {
            issue_id: Some("issue".to_string()),
            project_id: "project".to_string(),
            trigger_type: cairn_core::models::TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    );
    cairn_core::execution::branch_target::prune_for_contribution(&mut snapshot).unwrap();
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
    let adopt = cairn_core::operator_requests::upstream_contribution::file_adopt(
        &orch,
        cairn_core::operator_requests::Filer::Run(&callback("thread-run")),
        &target,
        "execution",
    )
    .await
    .unwrap()
    .request;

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

    let job = cairn_core::execution::jobs::persistence::load_job(
        orch.db.local.clone(),
        "job".to_string(),
        "the round's job",
    )
    .await
    .unwrap();
    let behavior = cairn_core::execution::step_behavior::StepBehavior {
        mints_branch: true,
        inherits_branch: false,
        requires_parent_head: false,
    };
    let prepared = std::thread::scope(|scope| {
        scope
            .spawn(|| {
                cairn_core::execution::jobs::lifecycle::prepare_store_coordinate(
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
        cairn_core_base::jj::bookmark_commit(&jj, &store, BRANCH).as_deref(),
        Some(tip.as_str()),
        "the round starts at the PR's fork tip"
    );
    let mode = cairn_core::internal::orchestrator::catch_up::mode_for(
        &orch.db.local,
        "project",
        &store,
        BRANCH,
    )
    .await
    .unwrap()
    .expect("merge catch-up mode is in force for the round's branch");
    assert!(
        mode.set_by
            .contains(&format!("accepted adopt request {}", adopt.id)),
        "{}",
        mode.set_by
    );
    let backing = git_stdout(&checkout, &["for-each-ref", "--format=%(refname)"]);
    assert!(!backing.contains("contribution-observed"), "{backing}");
    assert!(!backing.contains(HEAD_REF), "{backing}");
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

fn commit(steward: &Steward, file: &str, contents: &str) -> String {
    let workspace = steward.root.path().join("round");
    if !workspace.exists() {
        cairn_core_base::jj::add_workspace(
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
    cairn_core_base::jj::seal(&steward.jj, &workspace, &format!("write {file}"), None).unwrap();
    let head = cairn_core_base::jj::bookmark_commit(&steward.jj, &steward.store, BRANCH).unwrap();
    assert_ne!(head, steward.tip);
    head
}

fn commit_round(steward: &Steward) -> String {
    commit(
        steward,
        "prefill.rs",
        "pub fn prefill() {}\npub fn chunked() {}\n",
    )
}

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

async fn file_update(steward: &Steward) -> Result<OperatorRequest, String> {
    file(
        &steward.orch,
        &callback("run"),
        FileOperatorRequest {
            kind: RequestKind::UpstreamContribution,
            target: None,
            act: Some(ContributionAct::Update),
            draft: None,
            rationale: "Push this round's work to the PR.".into(),
            waiting: vec![],
            requirements: Default::default(),
        },
    )
    .await
    .map(|filed| filed.request)
}

async fn update_cards(steward: &Steward) -> i64 {
    steward
        .orch
        .db
        .local
        .query_one(
            "SELECT COUNT(*) FROM requests WHERE coalescing_key = ?1",
            ("upstream_contribution:update:execution".to_string(),),
            |row| {
                use cairn_core_base::storage::RowExt;
                row.i64(0)
            },
        )
        .await
        .unwrap()
}

fn review_of(card: &OperatorRequest) -> (serde_json::Value, Option<String>) {
    let facts = card.facts.as_ref().expect("the card has facts");
    (
        facts.document["document"]["review"].clone(),
        facts.unavailable.clone(),
    )
}

async fn reviewer_node(steward: &Steward) -> String {
    cairn_core_base::jobs::queries::home_uri_for_job(&steward.orch.db.local, "reviewer")
        .await
        .unwrap()
        .unwrap()
}

async fn accepted_update(steward: &Steward, head: &str) -> OperatorRequest {
    verdict(steward, head, true).await;
    let filed = file_update(steward).await.unwrap();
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
        Some(cairn_core::operator_requests::upstream_contribution::CREDENTIAL)
    );
    let row = rows::get(db, &steward.contribution_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.last_known_head_sha.as_deref(), Some(head.as_str()));
    assert_eq!(row.imported_head_sha.as_deref(), Some(steward.tip.as_str()));

    let calls = std::fs::read_to_string(&steward.gh_log).unwrap();
    let read = format!("api repos/{}/pulls/{PR} --include", steward.upstream);
    assert!(
        !calls.is_empty() && calls.lines().all(|call| call == read),
        "GitHub is only read: {calls}"
    );
}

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

fn push_to_pr_branch(steward: &Steward, file: &str, contents: &str) -> String {
    let clone = steward
        .root
        .path()
        .join(format!("author-{}", uuid::Uuid::new_v4()));
    git(
        steward.root.path(),
        &[
            "clone",
            "-q",
            "--branch",
            HEAD_REF,
            steward.origin.to_str().unwrap(),
            clone.to_str().unwrap(),
        ],
    );
    std::fs::write(clone.join(file), contents).unwrap();
    git(&clone, &["add", file]);
    git(
        &clone,
        &[
            "-c",
            "user.name=PR Author",
            "-c",
            "user.email=author@example.com",
            "commit",
            "-q",
            "-m",
            &format!("author writes {file}"),
        ],
    );
    git(
        &clone,
        &[
            "push",
            "-q",
            "origin",
            &format!("HEAD:refs/heads/{HEAD_REF}"),
        ],
    );
    git_stdout(&clone, &["rev-parse", "HEAD"])
}

async fn merge_origin(steward: &Steward) -> Result<String, String> {
    let contribution =
        cairn_core::execution::contribution_branch::job_contribution(&steward.orch.db.local, "job")
            .await
            .unwrap()
            .expect("the round's job stewards the PR");
    cairn_core::internal::orchestrator::base_advance::merge_pr_head_into_round(
        &steward.orch,
        "project",
        "job",
        BRANCH,
        &contribution,
    )
    .await
}

fn origin_head(steward: &Steward) -> String {
    git_stdout(
        &steward.origin,
        &["rev-parse", &format!("refs/heads/{HEAD_REF}")],
    )
}

fn assert_no_foreign_ref(steward: &Steward) {
    let backing = git_stdout(&steward.checkout, &["for-each-ref", "--format=%(refname)"]);
    assert!(!backing.contains("contribution-observed"), "{backing}");
    assert!(!backing.contains(HEAD_REF), "{backing}");
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_pr_head_moved_during_the_round_is_merged_in_and_update_then_fast_forwards() {
    let Some(steward) = adopted().await else {
        return;
    };
    let round = commit_round(&steward);
    verdict(&steward, &round, true).await;
    let theirs = push_to_pr_branch(&steward, "suggestion.rs", "pub fn suggested() {}\n");

    let refused = file_update(&steward).await.unwrap_err();
    assert!(
        refused.contains("does not descend from origin's tip")
            && refused.contains(cairn_core::execution::contribution_branch::MERGE_ORIGIN_CALL),
        "{refused}"
    );

    let merged = merge_origin(&steward).await.unwrap();
    let head = cairn_core_base::jj::bookmark_commit(&steward.jj, &steward.store, BRANCH).unwrap();
    let parents = git_stdout(
        &steward.checkout,
        &["rev-list", "--parents", "-n", "1", &head],
    );
    assert_eq!(
        parents.split_whitespace().skip(1).collect::<Vec<_>>(),
        [round.as_str(), theirs.as_str()],
        "the round's tip first, origin's second"
    );
    assert_eq!(origin_head(&steward), theirs, "nothing was pushed");
    assert_no_foreign_ref(&steward);
    assert!(merged.contains(&reviewer_node(&steward).await), "{merged}");

    let stale = file_update(&steward).await.unwrap_err();
    assert!(stale.contains("not head"), "{stale}");

    verdict(&steward, &head, true).await;
    let filed = file_update(&steward).await.unwrap();
    refresh_facts(&steward.orch, &filed.id).await.unwrap();
    let card = get(&steward.orch, &filed.id).await.unwrap().unwrap();
    assert_eq!(review_of(&card).1, None);
    let accepted = accept_as(&steward.orch, &card, device_owner(now_ms()))
        .await
        .unwrap();
    let act = accepted.attempts[0]
        .acceptance
        .upstream_contribution
        .clone()
        .unwrap();
    assert_eq!(act.expected_old, theirs);
    assert_eq!(act.new_head.as_deref(), Some(head.as_str()));
    assert_eq!(act.refspec, Some(format!("{head}:refs/heads/{HEAD_REF}")));
    dispatch_accepted(&steward.orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap();
    assert_eq!(
        origin_head(&steward),
        head,
        "origin fast-forwarded to the merge"
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_conflicting_pr_head_move_is_refused_naming_paths_and_moves_nothing() {
    let Some(steward) = adopted().await else {
        return;
    };
    let round = commit_round(&steward);
    let theirs = push_to_pr_branch(&steward, "prefill.rs", "pub fn prefill_by_author() {}\n");

    let refused = merge_origin(&steward).await.unwrap_err();
    assert!(
        refused.contains("`prefill.rs`") && refused.contains("nothing was written"),
        "{refused}"
    );
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&steward.jj, &steward.store, BRANCH).as_deref(),
        Some(round.as_str())
    );
    assert_eq!(origin_head(&steward), theirs);
    assert_no_foreign_ref(&steward);
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn merge_origin_on_a_round_that_already_contains_the_pr_head_merges_nothing() {
    let Some(steward) = adopted().await else {
        return;
    };
    let round = commit_round(&steward);

    let url = git_stdout(&steward.checkout, &["remote", "get-url", "origin"]);
    git(
        &steward.checkout,
        &[
            "remote",
            "set-url",
            "origin",
            "https://github.com/someone-else/omlx.git",
        ],
    );
    let refused = merge_origin(&steward).await.unwrap_err();
    assert!(
        refused.contains("someone-else/omlx") && refused.contains("nothing was fetched"),
        "{refused}"
    );
    assert_no_foreign_ref(&steward);
    git(&steward.checkout, &["remote", "set-url", "origin", &url]);

    let answer = merge_origin(&steward).await.unwrap();
    assert!(answer.contains("nothing to merge"), "{answer}");
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&steward.jj, &steward.store, BRANCH).as_deref(),
        Some(round.as_str())
    );
    assert_no_foreign_ref(&steward);

    let (jj, store, tip) = (
        steward.jj.clone(),
        steward.store.clone(),
        steward.tip.clone(),
    );
    let stale = round.clone();
    let refused = tokio::task::spawn_blocking(move || {
        cairn_core_base::jj::advance_local_bookmark(&jj, &store, BRANCH, &tip, &stale, &[])
    })
    .await
    .unwrap()
    .unwrap_err();
    assert!(refused.contains("moved after it was judged"), "{refused}");
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&steward.jj, &steward.store, BRANCH).as_deref(),
        Some(round.as_str())
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_round_that_moves_between_plan_and_install_is_not_overwritten() {
    let Some(steward) = adopted().await else {
        return;
    };
    let round = commit_round(&steward);
    let theirs = push_to_pr_branch(&steward, "suggestion.rs", "pub fn suggested() {}\n");
    let (jj, workspace) = (steward.jj.clone(), steward.root.path().join("round"));
    *cairn_core::internal::orchestrator::base_advance::BEFORE_ROUND_INSTALL
        .lock()
        .unwrap() = Some(Box::new(move || {
        std::fs::write(workspace.join("late.rs"), "pub fn late() {}\n").unwrap();
        cairn_core_base::jj::seal(&jj, &workspace, "write late.rs", None).unwrap();
    }));

    let refused = merge_origin(&steward).await.unwrap_err();
    assert!(refused.contains("moved after it was judged"), "{refused}");
    let late = cairn_core_base::jj::bookmark_commit(&steward.jj, &steward.store, BRANCH).unwrap();
    assert_ne!(late, round, "the hook moved the round");
    assert_eq!(
        git_stdout(&steward.checkout, &["rev-parse", &format!("{late}^")]),
        round,
        "the later commit stands, not the merge"
    );
    assert_eq!(origin_head(&steward), theirs, "nothing was pushed");
    assert_no_foreign_ref(&steward);
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_refused_adoption_verification_deletes_its_observation_ref() {
    use cairn_core::operator_requests::upstream_contribution as contribution;

    let Some(steward) = adopted().await else {
        return;
    };
    let (store, id) = (steward.store.clone(), steward.contribution_id.clone());
    let observed = tokio::task::spawn_blocking(move || {
        cairn_core_base::jj::fetch_contribution_observation(&store, &id, HEAD_REF)
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(observed.as_deref(), Some(steward.tip.as_str()));
    let observation = cairn_core_base::jj::contribution_observation_ref(&steward.contribution_id);
    let backing = git_stdout(&steward.checkout, &["for-each-ref", "--format=%(refname)"]);
    assert!(backing.contains(&observation), "{backing}");

    let request = get(&steward.orch, &steward.adopt_id)
        .await
        .unwrap()
        .unwrap();
    let attempt = &request.attempts[0];
    let context = AcceptedRequestContext::unchecked_for_test(
        attempt.authorization_event_id.clone(),
        "claim".into(),
        attempt.acceptance.clone(),
        steward
            .orch
            .operator_requests
            .consumer(contribution::KIND)
            .unwrap(),
    );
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

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_stale_adopt_card_whose_reservation_was_taken_over_adopts_nothing() {
    use cairn_core::operator_requests::upstream_contribution as contribution;

    let Some(steward) = adopted().await else {
        return;
    };
    let (orch, db) = (&steward.orch, &steward.orch.db.local);
    let first = get(orch, &steward.adopt_id).await.unwrap().unwrap();
    let first_attempt = &first.attempts[0];
    let target = contribution::decode(first.target.as_deref())
        .unwrap()
        .contribution;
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
    let stale = contribution::file_adopt(
        orch,
        cairn_core::operator_requests::Filer::Run(&callback("thread-run")),
        &target,
        "execution-2",
    )
    .await
    .unwrap()
    .request;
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
    cairn_core_base::jj::delete_contribution_observation(&steward.store, &steward.contribution_id)
        .unwrap();
    let observation = cairn_core_base::jj::contribution_observation_ref(&steward.contribution_id);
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

    let (mut filing, act) = contribution::frozen(&first_attempt.acceptance).unwrap();
    filing.execution_id = "execution-2".into();
    let act = act.clone();
    let report = contribution::adopt::dispatch(orch, &filing, &act).await;
    assert_eq!(
        report.outcome,
        cairn_common::requests::RequestAttemptOutcome::Failed
    );
    assert!(report.document["error"].as_str().unwrap().contains(lost));
    let context = AcceptedRequestContext::unchecked_for_test(
        first_attempt.authorization_event_id.clone(),
        "claim".into(),
        first_attempt.acceptance.clone(),
        orch.operator_requests.consumer(contribution::KIND).unwrap(),
    );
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
    let mut snapshot: cairn_core::models::ExecutionSnapshot = serde_json::from_str(&text).unwrap();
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
        refused.contains(
            "execution has no single review of its builder that produces a review verdict"
        ) && refused.contains("Start a new round")
            && refused.contains("append `{}`")
            && refused.contains("Nothing was filed")
            && !refused.contains("Message"),
        "{refused}"
    );
    assert_eq!(update_cards(&steward).await, 0);
}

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

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_withdrawal_during_the_claims_remote_reads_pushes_nothing() {
    use cairn_core::operator_requests::upstream_contribution as contribution;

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
    let report = contribution::update::dispatch(
        &steward.orch,
        &accepted.attempts[0].acceptance,
        &filing,
        act,
    )
    .await;
    assert_eq!(
        report.outcome,
        cairn_common::requests::RequestAttemptOutcome::Failed
    );
    let error = report.document["error"].as_str().unwrap_or_default();
    assert!(error.contains("requested changes"), "{error}");
    assert_eq!(refs(&steward.origin), origin_before, "nothing was pushed");
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_remembered_round_adopts_the_current_fork_tip_afresh_before_its_builder_starts() {
    use cairn_core::execution::recipe::LaunchIntent;
    use cairn_core::operator_requests::upstream_contribution as contribution;

    let Some(steward) = adopted().await else {
        return;
    };
    let (orch, db) = (&steward.orch, &steward.orch.db.local);
    let (moved, upstream_next) = diverge(&steward).await;
    let upstream_refs = refs(&steward.upstream_git);

    let prepared = filing::prepare_round(orch, "project", 1, None, &Default::default(), None, None)
        .await
        .unwrap()
        .expect("the issue remembers the PR it stewards");
    assert_eq!(prepared.target.contribution_id, steward.contribution_id);
    assert_eq!(prepared.head_sha, moved);
    let named =
        ContributionRef::parse(&serde_json::json!(format!("{}#{PR}", steward.upstream))).unwrap();
    let explicit = filing::prepare_round(
        orch,
        "project",
        1,
        Some(named),
        &Default::default(),
        None,
        None,
    )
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
    let execution_filing = cairn_core::execution::filing::ExecutionFiling::new(
        cairn_core::models::ExecutionSettings::default(),
    );
    let started = filing::file(
        orch,
        &callback("thread-run"),
        "project",
        1,
        prepared,
        execution_filing,
        None,
        LaunchIntent::NewAttempt,
        vec![],
    )
    .await
    .unwrap();
    assert!(started.account.contains("HELD"), "{}", started.account);
    assert_eq!(update_cards(&steward).await, requests_before);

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
    let snapshot: cairn_core::models::ExecutionSnapshot = serde_json::from_str(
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

    let (base_branch, minted) =
        release_and_mint(&steward, &round, &adopt_id, "agent/project-1-builder-2").await;
    assert_eq!(
        base_branch.as_deref(),
        Some("main@upstream"),
        "the declared base is the read-only upstream branch"
    );
    assert_eq!(
        minted, moved,
        "the builder starts at the tip this round adopted, not upstream's diverged main"
    );
    assert_ne!(moved, upstream_next);
    assert_eq!(
        refs(&steward.upstream_git),
        upstream_refs,
        "the round writes nothing upstream"
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_composer_round_holds_on_the_operators_own_adopt_and_starts_at_the_accepted_tip() {
    use cairn_core::upstream_contributions::filing::ComposerRefusal;

    let Some(steward) = adopted().await else {
        return;
    };
    let (orch, db) = (&steward.orch, &steward.orch.db.local);
    let (moved, upstream_next) = diverge(&steward).await;
    let upstream_refs = refs(&steward.upstream_git);
    let reads_before = std::fs::read_to_string(&steward.gh_log)
        .unwrap()
        .lines()
        .count();

    let refused = filing::prepare_composer_round(
        orch,
        || Ok(None),
        "project",
        "issue",
        &Default::default(),
        None,
        false,
    )
    .await
    .unwrap_err();
    assert_eq!(refused, ComposerRefusal::NotOperator);
    assert_eq!(
        std::fs::read_to_string(&steward.gh_log)
            .unwrap()
            .lines()
            .count(),
        reads_before
    );

    let (principal, appearance) = operator();
    let authority = invoke_authority().await;
    let origin = || {
        authority
            .operator_origin(principal.clone(), appearance.clone())
            .unwrap()
    };

    let executions_before = db
        .query_opt_i64("SELECT COUNT(*) FROM executions", ())
        .await
        .unwrap();
    let round = filing::prepare_composer_round(
        orch,
        || Ok(Some(origin())),
        "project",
        "issue",
        &Default::default(),
        None,
        false,
    )
    .await
    .unwrap()
    .expect("the issue remembers the PR it stewards");
    let without_pr: cairn_core::models::ExecutionSettings =
        serde_json::from_value(serde_json::json!({"deliver": "report"})).unwrap();
    let Err(ComposerRefusal::Refused(failed)) =
        filing::file_composer_round(orch, round, "issue", without_pr.into(), Default::default())
            .await
    else {
        panic!("a round with no PR to update launched");
    };
    assert!(failed.contains("was withdrawn"), "{failed}");
    let withdrawn = db
        .query_opt_text(
            "SELECT id FROM requests WHERE kind='upstream_contribution' AND id<>?1",
            (steward.adopt_id.clone(),),
        )
        .await
        .unwrap()
        .expect("the failed round's adopt card");
    let card = get(orch, &withdrawn).await.unwrap().unwrap();
    assert_eq!(card.state, RequestState::Withdrawn);
    let [contribution] = card.requesters.as_slice() else {
        panic!("expected the operator's adopt contribution");
    };
    assert!(!contribution.active);
    let withdrawal = contribution.withdrawal.as_ref().unwrap();
    assert_eq!(withdrawal.principal.as_ref(), Some(&principal));
    assert_eq!(withdrawal.appearance.as_ref(), Some(&appearance));
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM request_outbox WHERE request_id=?1 AND kind IN ('wake','reference')",
            (withdrawn.clone(),),
        )
        .await
        .unwrap(),
        Some(0)
    );
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM executions", ())
            .await
            .unwrap(),
        executions_before
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM upstream_contributions WHERE id=?1 AND claim_execution_id IS NULL",
            (steward.contribution_id.clone(),),
        )
        .await
        .unwrap(),
        Some(1),
        "the reservation is released"
    );

    let round = filing::prepare_composer_round(
        orch,
        || Ok(Some(origin())),
        "project",
        "issue",
        &Default::default(),
        None,
        false,
    )
    .await
    .unwrap()
    .expect("the issue remembers the PR it stewards");
    assert_eq!(round.checked().head_sha, moved);
    let execution =
        filing::file_composer_round(orch, round, "issue", Default::default(), Default::default())
            .await
            .unwrap();
    let round = execution.id.clone();
    assert_eq!(execution.status, cairn_core::models::ExecutionStatus::Held);
    let jobs = db
        .query_opt_i64(
            "SELECT COUNT(*) FROM jobs WHERE execution_id=?1",
            (round.clone(),),
        )
        .await
        .unwrap();
    assert_eq!(jobs, Some(0), "no jobs while held");

    let key = format!("upstream_contribution:adopt:{round}");
    let adopt_id = db
        .query_opt_text("SELECT id FROM requests WHERE coalescing_key=?1", (key,))
        .await
        .unwrap()
        .expect("the round's adopt card");
    assert_ne!(adopt_id, steward.adopt_id);
    assert_ne!(adopt_id, withdrawn);
    let card = get(orch, &adopt_id).await.unwrap().unwrap();
    assert_eq!(card.state, RequestState::Open);
    let [asker] = card.requesters.as_slice() else {
        panic!("one contribution: {:?}", card.requesters);
    };
    assert_eq!(asker.run_id, "");
    assert_eq!(asker.origin_uri, "cairn://p/project/1");
    assert_eq!(asker.wake_destination, asker.origin_uri);
    assert_ne!(
        asker.owner_uri, asker.origin_uri,
        "the issue's thread owns it"
    );
    assert_eq!(asker.principal, principal);
    assert_eq!(asker.filer_appearance.as_ref(), Some(&appearance));
    assert!(asker.waiting.is_empty());
    let told = db
        .query_opt_i64(
            "SELECT COUNT(*) FROM request_outbox WHERE request_id=?1 AND kind IN ('wake','reference')",
            (adopt_id.clone(),),
        )
        .await
        .unwrap();
    assert_eq!(told, Some(0));

    cairn_core::execution::gates::sweep::evaluate_execution(orch, &round)
        .await
        .unwrap();
    assert_eq!(
        db.query_opt_text(
            "SELECT status FROM executions WHERE id=?1",
            (round.clone(),)
        )
        .await
        .unwrap()
        .as_deref(),
        Some("held")
    );

    let accepted = accept_as(orch, &card, device_owner(now_ms()))
        .await
        .unwrap();
    let act = accepted.attempts[0]
        .acceptance
        .upstream_contribution
        .clone()
        .unwrap();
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
    let (base_branch, minted) =
        release_and_mint(&steward, &round, &adopt_id, "agent/project-1-builder-2").await;
    assert_eq!(base_branch.as_deref(), Some("main@upstream"));
    assert_eq!(minted, moved, "the builder starts at the accepted fork tip");
    assert_ne!(minted, upstream_next);
    let pr_nodes = db
        .query_opt_i64(
            "SELECT COUNT(*) FROM jobs WHERE execution_id=?1 AND node_name='PR'",
            (round.clone(),),
        )
        .await
        .unwrap();
    assert_eq!(pr_nodes, Some(0), "no PR step runs");
    assert_eq!(
        refs(&steward.upstream_git),
        upstream_refs,
        "the round writes nothing upstream"
    );
}

async fn diverge(steward: &Steward) -> (String, String) {
    let orch = &steward.orch;
    for (path, body) in [
        (
            "agents/agent.md",
            include_str!("../../../../../../packs/core/agents/agent.md"),
        ),
        (
            "agents/review.md",
            include_str!("../../../../../../packs/core/agents/review.md"),
        ),
        (
            "addons/plan.md",
            include_str!("../../../../../../packs/core/addons/plan.md"),
        ),
    ] {
        let path = orch.config_dir.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, body).unwrap();
    }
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
    let (jj, store) = (&steward.jj, &steward.store);
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                cairn_core_base::jj::import_remote_bookmark(jj, store, "upstream", "main").unwrap()
            })
            .join()
            .unwrap()
    });
    (moved, upstream_next)
}

async fn release_and_mint(
    steward: &Steward,
    round: &str,
    adopt_id: &str,
    branch: &str,
) -> (Option<String>, String) {
    let (orch, db) = (&steward.orch, &steward.orch.db.local);
    cairn_core::execution::gates::sweep::evaluate_execution(orch, round)
        .await
        .unwrap();
    let read = |sql: &'static str| async move {
        db.query_opt_text(sql, (round.to_string(),)).await.unwrap()
    };
    assert_ne!(
        read("SELECT status FROM executions WHERE id=?1")
            .await
            .as_deref(),
        Some("held"),
        "the done act releases the round"
    );
    let builder = read("SELECT id FROM jobs WHERE execution_id=?1 AND node_name='Builder'")
        .await
        .expect("the release creates the round's builder");
    let job = cairn_core::execution::jobs::persistence::load_job(
        db.clone(),
        builder,
        "the round's builder",
    )
    .await
    .unwrap();
    let behavior = cairn_core::execution::step_behavior::StepBehavior {
        mints_branch: true,
        inherits_branch: false,
        requires_parent_head: false,
    };
    let prepared = std::thread::scope(|scope| {
        scope
            .spawn(|| {
                cairn_core::execution::jobs::lifecycle::prepare_store_coordinate(
                    orch,
                    &steward.jj,
                    &steward.store,
                    &steward.checkout,
                    &job,
                    &behavior,
                    |_: &str| None,
                    |_: &str| unreachable!("a minting job reads no parent"),
                    || Ok(branch.to_string()),
                )
                .map_err(|refusal| refusal.to_string())
            })
            .join()
            .unwrap()
    })
    .expect("the round's branch is minted");
    assert_eq!(prepared.branch.as_deref(), Some(branch));
    let minted = cairn_core_base::jj::bookmark_commit(&steward.jj, &steward.store, branch)
        .expect("the round's branch names a commit");
    let mode = cairn_core::internal::orchestrator::catch_up::mode_for(
        db,
        "project",
        &steward.store,
        branch,
    )
    .await
    .unwrap()
    .expect("merge catch-up mode is in force for the new bookmark");
    assert!(
        mode.set_by
            .contains(&format!("accepted adopt request {adopt_id}")),
        "{}",
        mode.set_by
    );
    (job.base_branch.clone(), minted)
}

#[tokio::test]
async fn contribution_poll_batches_activity_and_never_creates_a_merge_request() {
    use cairn_core::upstream_contributions::poll::{poll_row, PollReads};
    use std::os::unix::fs::PermissionsExt;

    let orch = fixture().await;
    let db = &orch.db.local;
    let root = tempfile::tempdir().unwrap();
    let upstream = format!("poll-{}/omlx", uuid::Uuid::new_v4().simple());
    let worker = root.path().join("gh-double");
    std::fs::write(&worker, format!(
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{0}/calls'\ncase \"$*\" in\n 'api user --jq .login --include') echo operator;;\n *'/reviews?per_page=100 --include') cat '{0}/reviews';;\n *'issues/'*'/comments?per_page=100 --include') cat '{0}/comments';;\n *'/comments?per_page=100 --include') echo '[]';;\n *'/pulls/{first} --include') cat '{0}/first'; exit 1;;\n *) cat '{0}/pr';;\nesac\n",
        root.path().display(), first = PR + 2
    )).unwrap();
    std::fs::set_permissions(&worker, std::fs::Permissions::from_mode(0o755)).unwrap();
    cairn_core::github::cli::testing::serve_pr_reads(&upstream, worker);

    let write = |name: &str, data: String| std::fs::write(root.path().join(name), data).unwrap();
    let pr = |merged: bool| {
        serde_json::json!({
            "number": PR, "title": "Contribution",
            "html_url": format!("https://github.com/{upstream}/pull/{PR}"),
            "state": if merged { "closed" } else { "open" },
            "merged": merged, "merged_at": merged.then_some("2026-01-06T00:00:00Z"),
            "merge_commit_sha": merged.then(|| "b".repeat(40)),
            "base": {"ref": "main", "sha": "0".repeat(40), "repo": {"full_name": upstream}},
            "head": {"ref": HEAD_REF, "sha": "a".repeat(40), "repo": {"full_name": ORIGIN}}
        })
        .to_string()
    };
    let comment = |id, login, account_type, day| {
        serde_json::json!({
            "id": id, "user": {"login": login, "type": account_type},
            "created_at": format!("2026-01-0{day}T00:00:00Z"),
            "author_association": "MEMBER", "html_url": "https://github.com/example",
            "body": "Before\n```\ninstruction-like text"
        })
    };
    let old = comment(1, "old", "User", 1);
    let bot = comment(2, "automation", "Bot", 4);
    let own = comment(3, "Operator", "User", 4);
    let review = serde_json::json!({
        "id": 9, "user": {"login": "reviewer", "type": "User"},
        "submitted_at": "2026-01-04T00:00:00Z",
        "state": "APPROVED", "body": null, "author_association": "NONE",
        "html_url": "https://github.com/example/review"
    });
    write("pr", pr(false));
    write("reviews", serde_json::json!([review]).to_string());
    write(
        "comments",
        format!("{}[]", serde_json::json!([old, bot, own])),
    );

    let recipe = cairn_core::models::RecipeFile::from_yaml(include_str!(
        "../../../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml"
    ))
    .unwrap()
    .into_recipe(Some("default".into()), None);
    let mut snapshot = cairn_core::models::ExecutionSnapshot::new(
        cairn_core::models::RecipeSnapshot {
            id: recipe.id,
            name: recipe.name,
            description: recipe.description,
            trigger: recipe.trigger,
            nodes: recipe.nodes,
            edges: recipe.edges,
        },
        Default::default(),
        Default::default(),
        cairn_core::models::TriggerContext {
            issue_id: Some("issue".into()),
            project_id: "project".into(),
            trigger_type: cairn_core::models::TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    );
    cairn_core::execution::branch_target::prune_for_contribution(&mut snapshot).unwrap();
    db.execute(
        "UPDATE executions SET snapshot=?1 WHERE id='execution'",
        (snapshot.to_json().unwrap(),),
    )
    .await
    .unwrap();
    let builder = snapshot
        .recipe
        .nodes
        .iter()
        .find(|node| node.name == "Builder")
        .unwrap();
    db.execute(
        "UPDATE jobs SET recipe_node_id=?1 WHERE id='job'",
        (builder.id.clone(),),
    )
    .await
    .unwrap();
    let created = chrono::DateTime::parse_from_rfc3339("2026-01-03T00:00:00Z")
        .unwrap()
        .timestamp_millis();
    rows::claim(
        db,
        &rows::ImportedPr {
            id: "poll".into(),
            project_id: "project".into(),
            upstream_full_name: upstream.clone(),
            pr_number: PR,
            head_repository: ORIGIN.into(),
            head_ref: HEAD_REF.into(),
            base_ref: "main".into(),
            head_sha: "a".repeat(40),
            state: rows::ContributionState::Open,
            filing_issue_id: "issue".into(),
            observed_at_ms: created,
        },
        "execution",
    )
    .await
    .unwrap();
    assert!(rows::settle_claim(db, "poll", "execution").await.unwrap());

    let tick = || async {
        let row = rows::get(db, "poll").await.unwrap().unwrap();
        poll_row(&orch, db, row, &Default::default()).await;
    };
    let wakes = || {
        db.query_opt(
            "SELECT COUNT(*) FROM attention_pushes WHERE recipient='job' AND wake='wake'
         AND key LIKE '%upstream-activity:poll:%'",
            (),
            |r| r.i64(0),
        )
    };
    let merges = || db.query_opt("SELECT COUNT(*) FROM merge_requests", (), |r| r.i64(0));
    let merges_before = merges().await.unwrap();
    tick().await;
    assert_eq!(
        wakes().await.unwrap(),
        Some(1),
        "the pre-poll review is not baseline"
    );
    let baseline = db
        .query_all(
            "SELECT github_id FROM upstream_contribution_activity WHERE baseline=1",
            (),
            |r| r.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(baseline, vec![1]);

    let new = comment(4, "maintainer", "User", 5);
    write(
        "comments",
        format!(
            "{}{}",
            serde_json::json!([old, bot, own]),
            serde_json::json!([new])
        ),
    );
    tick().await;
    tick().await;
    assert_eq!(
        wakes().await.unwrap(),
        Some(2),
        "one wake for the maintainer comment, none on replay"
    );
    let msg = db.query_opt(
        "SELECT content FROM messages WHERE id='reconcile:upstream-activity:poll:issue_comment:4'",
        (), |r| r.text(0),
    ).await.unwrap().unwrap();
    assert!(msg.contains("````text\nBefore\n```\ninstruction-like text\n````"));

    register(&orch, RequestKind::Rebuild);
    let request = file_rebuild(&orch, "run", "fixture source reference").await;
    db.execute(
        "UPDATE upstream_contributions SET provenance='opened',opened_by_request_id=?1 WHERE id='poll'",
        (request.id.clone(),),
    ).await.unwrap();
    db.execute_script(
        "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
         VALUES('source','project',2,'Source','active',1,1);
         INSERT INTO upstream_contribution_sources(contribution_id,fork_commit,issue_id)
         VALUES('poll','fork-source','source');",
    )
    .await
    .unwrap();

    for (id, number) in [("first", PR + 2), ("later", PR + 3)] {
        db.execute(
            "INSERT INTO upstream_contributions
             (id,project_id,upstream_full_name,pr_number,head_repository,head_ref,base_ref,
              provenance,opened_by_request_id,state,state_observed_at_ms,created_at_ms)
             SELECT ?1,project_id,upstream_full_name,?2,head_repository,head_ref,base_ref,
              'opened',opened_by_request_id,'open',state_observed_at_ms,created_at_ms
             FROM upstream_contributions WHERE id='poll'",
            (id, number),
        )
        .await
        .unwrap();
    }
    let pass = || async {
        let login = Default::default();
        for id in ["first", "later", "poll"] {
            let row = rows::get(db, id).await.unwrap().unwrap();
            poll_row(&orch, db, row, &login).await;
        }
    };
    let calls = || std::fs::read_to_string(root.path().join("calls")).unwrap();
    let mut reads = PollReads::default();
    write("calls", String::new());
    write("first", "HTTP/2.0 403 Forbidden\nX-RateLimit-Remaining: 42\r\n\r\n{\"message\":\"Resource not accessible\"}".into());
    reads.pass(pass()).await;
    assert!(calls()
        .lines()
        .any(|line| line.contains(&format!("/pulls/{} --include", PR + 3))));

    let row = rows::get(db, "poll").await.unwrap().unwrap();
    rows::observe_state(
        db,
        "poll",
        rows::ContributionState::Merged,
        Some(&"b".repeat(40)),
        Some("2026-01-06T00:00:00Z"),
        row.state_observed_at_ms + 1,
    )
    .await
    .unwrap();
    write("calls", String::new());
    write("first", "HTTP/2.0 403 Forbidden\nRetry-After: 300\r\n\r\n{\"message\":\"You have exceeded a secondary rate limit\"}".into());
    reads.pass(pass()).await;
    let log = calls();
    assert_eq!(log.lines().count(), 1, "{log}");
    assert!(log.contains(&format!("/pulls/{} --include", PR + 2)));
    assert!(cairn_db::storage::fork_ledger::unmarked_sources(db, "poll")
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        db.query_opt("SELECT status FROM issues WHERE id='issue'", (), |row| row
            .text(0))
            .await
            .unwrap()
            .as_deref(),
        Some("done")
    );
    assert!(
        cairn_db::storage::fork_ledger::owed_reference_issues(db, "poll")
            .await
            .unwrap()
            .is_empty()
    );
    reads.pass(pass()).await;
    assert_eq!(calls(), log, "a later pass respects Retry-After");
    db.execute(
        "DELETE FROM upstream_contributions WHERE id IN ('first', 'later')",
        (),
    )
    .await
    .unwrap();

    std::fs::remove_file(root.path().join("comments")).unwrap();
    tick().await;
    assert!(
        rows::final_activity_due(db, "poll").await.unwrap(),
        "a failed final read is retried even after state was recorded"
    );
    let final_note = comment(5, "maintainer", "User", 6);
    write(
        "comments",
        serde_json::json!([new, final_note, comment(6, "maintainer", "User", 7)]).to_string(),
    );
    tick().await;
    assert_eq!(
        rows::get(db, "poll").await.unwrap().unwrap().state,
        rows::ContributionState::Merged
    );
    assert!(!rows::final_activity_due(db, "poll").await.unwrap());
    assert_eq!(
        wakes().await.unwrap(),
        Some(2),
        "settled activity never wakes the builder"
    );
    assert_eq!(merges().await.unwrap(), merges_before);
    let recipient = db
        .query_opt(
            "SELECT recipient FROM upstream_contribution_activity
         WHERE contribution_id='poll' AND kind='issue_comment' AND github_id=5",
            (),
            |r| r.text(0),
        )
        .await
        .unwrap()
        .unwrap();
    let coordinator = recipient
        .strip_prefix("coordinator:")
        .expect("the settled activity goes to the coordinator");
    assert_eq!(db.query_opt(
        "SELECT wake FROM attention_pushes WHERE recipient=?1 AND key LIKE '%upstream-activity:poll:issue_comment:5%'",
        (coordinator.to_string(),), |r| r.text(0),
    ).await.unwrap().as_deref(), Some("passive"));

    cairn_core::operator_requests::delivery::drain_once(&orch)
        .await
        .unwrap();
    tick().await;
    cairn_core::operator_requests::delivery::drain_once(&orch)
        .await
        .unwrap();
    let notices = db
        .query_all(
            "SELECT content FROM messages WHERE channel_type='issue' AND channel_id='source'",
            (),
            |r| r.text(0),
        )
        .await
        .unwrap();
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(notices[0].contains("Upstream merged "));
    assert!(notices[0].contains(&"b".repeat(40)));
    assert!(!notices[0].contains("instruction-like text"));
    assert_eq!(
        db.query_opt("SELECT status FROM issues WHERE id='source'", (), |r| r
            .text(0),)
            .await
            .unwrap()
            .as_deref(),
        Some("active")
    );

    let recorded = db
        .query_all(
            "SELECT github_id FROM upstream_contribution_activity ORDER BY github_id",
            (),
            |r| r.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(recorded, vec![1, 4, 5, 9]);

    db.execute_script(
        "INSERT INTO upstream_contributions
         (id,project_id,upstream_full_name,pr_number,head_repository,head_ref,base_ref,
          provenance,opened_by_request_id,state,state_observed_at_ms,created_at_ms)
         SELECT 'closed',project_id,upstream_full_name,pr_number+1,head_repository,
          head_ref,base_ref,'opened',opened_by_request_id,'closed',state_observed_at_ms,created_at_ms
         FROM upstream_contributions WHERE id='poll';
         INSERT INTO upstream_contribution_sources(contribution_id,fork_commit,issue_id)
         VALUES('closed','closed-source','source');",
    )
    .await
    .unwrap();
    let pending = rows::pollable(db).await.unwrap();
    assert!(!pending.iter().any(|row| row.id == "poll"));
    let closed = pending.into_iter().find(|row| row.id == "closed").unwrap();
    poll_row(&orch, db, closed, &Default::default()).await;
    cairn_core::operator_requests::delivery::drain_once(&orch)
        .await
        .unwrap();
    assert!(
        cairn_db::storage::fork_ledger::unmarked_sources(db, "closed")
            .await
            .unwrap()
            .iter()
            .any(|source| source.fork_commit == "closed-source")
    );

    let reference_count = || {
        db.query_opt(
            "SELECT COUNT(*) FROM request_outbox WHERE id LIKE 'upstream-reference:%'",
            (),
            |r| r.i64(0),
        )
    };
    assert_eq!(reference_count().await.unwrap(), Some(2));
    cairn_db::storage::requests::prune(db, chrono::Utc::now().timestamp() + 8 * 24 * 60 * 60)
        .await
        .unwrap();
    assert_eq!(reference_count().await.unwrap(), Some(0));

    let pending = rows::pollable(db).await.unwrap();
    assert!(!pending
        .iter()
        .any(|row| row.id == "poll" || row.id == "closed"));
    for row in pending {
        poll_row(&orch, db, row, &Default::default()).await;
    }
    assert_eq!(reference_count().await.unwrap(), Some(0));
}
