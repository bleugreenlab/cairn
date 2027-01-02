use cairn_checks::run::result::ManualCheckProgressUpdate;
use cairn_common::executor_protocol::{CheckSelectorSource, ExecutorSelector};
use cairn_core::execution::check_placement::CheckPlacementOverride;
use cairn_core::execution::checks::manual::{ManualCheckError, ManualCheckRevision};
use cairn_core::execution::checks::requests::planned::WriteLanePhase;
pub use cairn_core::execution::checks::requests::testing::*;
use cairn_core::execution::checks::requests::{
    accept, accepted_revision, cancel_check_request, cancel_requests_of_stopped_job, conclude,
    delivery, drive_fresh, driving, file_check_request, forget_driver_for_test, load_request,
    now_ms, open_cadence_requests_of_issue, open_key, pending_carry, rearm, rearm_at_boot,
    record_progress, request_answer, request_at, request_placement_stop, request_uri,
    requests_of_requester, requests_pinned_to, revision_for_redrive, seat, settle,
    settle_requests_for_resolution, settle_row, standing, subscribe_settlements, watch_request,
    withdraw_requests_of_ended_tasks, CheckRequestAnswer, CheckRequestInput, CheckRequestRow,
    Coordinate, RequestDriver, RequestWatch, DRIVERS,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;
use cairn_fleet::check_declaration::RequestedSelection;
use cairn_fleet::execution_lifetime::{CancelCause, PlacementStop};
use cairn_fleet::handle::{ColocatedFleetExt as _, CoreFleetExt as _, DispatchFleetExt as _};
use std::sync::Arc;

mod reseat;

pub(super) async fn row_fixture() -> (tempfile::TempDir, Orchestrator) {
    let (root, orch) = cairn_core::execution::checks::requests::testing::row_fixture().await;
    (root, crate::execution::armed(orch))
}

const AGENT_BRANCH: &str = "agent/proj-7-builder-0";
const FOREIGN_NODE_URI: &str = "cairn://p/other/8/1/builder";
// WHY: Use the same branch name in both projects so name-only resolution cannot mask a cross-project lookup.
struct BranchFixture {
    _root: tempfile::TempDir,
    orch: Orchestrator,
    repo: std::path::PathBuf,
    store: std::path::PathBuf,
    main: String,
    agent: String,
}
impl BranchFixture {
    async fn tips(&self) -> Vec<String> {
        let mut tips = Vec::new();
        for branch in ["main", AGENT_BRANCH] {
            tips.push(
                cairn_vcs::resolve_coordinate(&self.store, branch)
                    .await
                    .unwrap(),
            );
        }
        tips
    }
}
async fn branch_fixture(bin: &str) -> BranchFixture {
    branch_fixture_with(bin, |_| {}, "").await
}
async fn branch_fixture_with(
    bin: &str,
    setup: impl FnOnce(&std::path::Path),
    extra_sql: &str,
) -> BranchFixture {
    branch_fixture_from(bin, |_| {}, setup, extra_sql).await
}
async fn branch_fixture_from(
    bin: &str,
    shared: impl FnOnce(&std::path::Path),
    setup: impl FnOnce(&std::path::Path),
    extra_sql: &str,
) -> BranchFixture {
    use cairn_core_base::jj::testing::{git, git_stdout, init_project};
    let root = tempfile::tempdir().unwrap();
    let repo = root.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    init_project(&repo);
    shared(&repo);
    git(&repo, &["checkout", "-q", "-b", AGENT_BRANCH]);
    std::fs::write(repo.join("shared.rs"), "agent\n").unwrap();
    git(&repo, &["commit", "-q", "-am", "agent work"]);
    let agent = git_stdout(&repo, &["rev-parse", "HEAD"]);
    git(&repo, &["checkout", "-q", "main"]);
    setup(&repo);
    let main = git_stdout(&repo, &["rev-parse", "main"]);

    let db = cairn_core_base::storage::migrated_test_db("check-request-branch.db").await;
    let repo_path = repo.to_string_lossy();
    db.execute_script(format!(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
           VALUES('p','w','P','proj','{repo_path}','main',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
           VALUES('q','w','Q','other','{repo_path}','main',1,1);
         INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
           VALUES('i','p',7,'I','active','active','none',1,1);
         INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
           VALUES('k','q',8,'K','active','active','none',1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
           VALUES('e','r','i','p','running',1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
           VALUES('f','r','k','q','running',1,1);
         INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
           VALUES('j','p','i','e','running','builder','builder','{AGENT_BRANCH}','main',1,1);
         INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
           VALUES('m','q','k','f','running','builder','builder','{AGENT_BRANCH}','main',1,1);
         INSERT INTO runs(id,issue_id,project_id,job_id,status,created_at,updated_at)
           VALUES('run-1','i','p','j','running',1,1);
         {extra_sql}"
    ))
    .await
    .unwrap();
    cairn_core::projects::library_trust::trust_for_test(&db, "p").await;

    let config_dir = root.path().join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(config_dir.join("search")).unwrap(),
    );
    let orch = crate::execution::armed(
        Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(Arc::new(db), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            config_dir,
            cairn_core::surface_testing::surface_ports(),
        )
        .fixture_compute_budgets()
        .jj_binary_path(bin.to_string())
        .build(),
    );
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
    cairn_core_base::jj::ensure_project_store(&jj, &store, &repo).unwrap();
    BranchFixture {
        _root: root,
        orch,
        repo,
        store,
        main,
        agent,
    }
}
async fn captured(
    orch: &Orchestrator,
    requested: &str,
) -> Result<cairn_core::runs::branch::CapturedRevision, String> {
    match cairn_core::execution::checks::manual::classify_manual_check_revision(
        orch,
        SUBJECT_JOB,
        requested,
    )
    .await?
    {
        ManualCheckRevision::Captured(captured) => Ok(*captured),
        ManualCheckRevision::Managed(revision) => {
            let store =
                cairn_core_base::jj::project_store_dir(&orch.config_dir, &revision.project_path);
            cairn_core::runs::branch::capture_revision(
                orch,
                *revision,
                store,
                cairn_core::runs::branch::CapturePurpose::Check,
            )
            .await
            .map_err(|error| error.to_string())
        }
        other => panic!("--branch {requested:?} classified as {other:?}"),
    }
}
#[tokio::test]
async fn branch_takes_a_branch_name_a_commit_id_and_a_node_uri() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = branch_fixture(&bin).await;
    for (requested, expected) in [
        ("main", &fixture.main),
        (AGENT_BRANCH, &fixture.agent),
        (fixture.agent.as_str(), &fixture.agent),
        (&fixture.agent[..12], &fixture.agent),
        (NODE_URI, &fixture.agent),
    ] {
        let resolved = captured(&fixture.orch, requested)
            .await
            .unwrap_or_else(|error| panic!("{requested:?} did not resolve: {error}"));
        assert_eq!(&resolved.commit_id, expected, "{requested:?}");
    }
}
#[tokio::test]
async fn only_a_managed_name_or_node_authorizes_preparation() {
    use cairn_checks::contract::{ExactRevisionKind, RevisionAuthority};
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = branch_fixture(&bin).await;
    let before = fixture.tips().await;
    for (requested, kind) in [
        ("main", ExactRevisionKind::IntegrationBaseline),
        (fixture.agent.as_str(), ExactRevisionKind::Commit),
    ] {
        let resolved = captured(&fixture.orch, requested).await.unwrap();
        assert!(
            resolved.prepared_for_test().is_none(),
            "{requested:?} was prepared"
        );
        assert!(
            matches!(resolved.revision.authority, RevisionAuthority::Exact { kind: k, .. } if k == kind),
            "{requested:?}: {:?}",
            resolved.revision.authority
        );
    }
    assert_eq!(
        fixture.tips().await,
        before,
        "an exact capture moved a branch"
    );
    for (requested, owner) in [(AGENT_BRANCH, None), (NODE_URI, Some("j"))] {
        let resolved = captured(&fixture.orch, requested).await.unwrap();
        assert_eq!(
            resolved.revision.authority,
            RevisionAuthority::Managed {
                branch: AGENT_BRANCH.into(),
                owner_job_id: owner.map(str::to_string),
            },
            "{requested:?}"
        );
        let prepared = resolved
            .prepared_for_test()
            .expect("a managed capture is prepared");
        assert_eq!(prepared.base_commit, fixture.main);
        assert_eq!(prepared.head_after, fixture.agent);
    }
}
#[tokio::test]
async fn an_unresolvable_branch_is_refused_before_anything_is_filed() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = branch_fixture(&bin).await;
    for requested in ["agent/proj-7-builder-1", "cairn://p/proj/7/1/coordinator"] {
        file_check_request(&fixture.orch, spec("rust-tests", Some(requested)))
            .await
            .unwrap_err();
    }
    let filed = fixture
        .orch
        .db
        .local
        .query_opt("SELECT COUNT(*) FROM check_requests", (), |row| row.i64(0))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(filed, 0, "a refused revision filed a request");
}
#[tokio::test]
async fn a_node_of_another_project_is_refused() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = branch_fixture(&bin).await;
    cairn_core::execution::checks::manual::classify_manual_check_revision(
        &fixture.orch,
        SUBJECT_JOB,
        FOREIGN_NODE_URI,
    )
    .await
    .unwrap_err();
}
#[tokio::test]
async fn an_exact_revision_is_resolved_at_acceptance() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = branch_fixture(&bin).await;
    let filed = file_check_request(&fixture.orch, spec("unit", Some(&fixture.main)))
        .await
        .unwrap();
    let row = load_request(&fixture.orch.db.local, "p", &filed.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.commit_sha.as_deref(), Some(fixture.main.as_str()));
    assert_eq!(row.consumer, "requested");
    assert_eq!(row.requester_ref, NODE_URI);
    assert_eq!(row.requester_job_id.as_deref(), Some(SUBJECT_JOB));
    assert_eq!(
        filed.uri,
        format!("cairn://p/proj/check-requests/{}", row.number)
    );
    assert_eq!(filed.uri, "cairn://p/proj/check-requests/1");
    let _ = &fixture.repo;
}
#[tokio::test]
async fn an_explicit_revision_is_marked_when_it_is_the_filers_head() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = branch_fixture(&bin).await;
    for (revision, at_head) in [(&fixture.agent, 1), (&fixture.main, 0)] {
        let filed = file_check_request(&fixture.orch, spec("unit", Some(revision)))
            .await
            .unwrap();
        let marked = fixture
            .orch
            .db
            .local
            .query_one(
                "SELECT filed_at_own_head FROM check_requests WHERE id=?1",
                (filed.id.clone(),),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(marked, at_head, "{revision}");
    }
}
const RECOVERY_CONTEXT: &str = r#"{"project_key":"proj","placement":{"selector":null,"verdict_platforms":[],"executor_name":null,"note":null},"runtime_instruments":[]}"#;
const RUNNER_REFUSED: &str = r#"{"state":"failed","error":"runner refused"}"#;
#[tokio::test]
async fn an_identical_open_request_is_joined_not_duplicated() {
    let (_root, orch) = row_fixture().await;
    let mut same = spec("rust-tests", None);
    same.subject_job_id = "j".into();
    let key = open_key(&same, "rust-tests", &Coordinate::Unresolved);
    let open = insert_request(
        &orch,
        "queued",
        &format!("open_key='{key}', filed_at_own_head=1"),
    )
    .await;
    let joined = file_check_request(&orch, same.clone()).await.unwrap();
    assert!(joined.joined);
    assert_eq!(joined.id, open);
    let mark = orch
        .db
        .local
        .query_one(
            "SELECT filed_at_own_head FROM check_requests WHERE id=?1",
            (open.clone(),),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(mark, 1, "joining leaves the original filing's mark intact");

    let mut other = same;
    other.requester_ref = "cairn://p/proj/9/1/builder".into();
    other.requester_job_id = Some("x".into());
    let fresh = file_check_request(&orch, other).await.unwrap();
    assert!(!fresh.joined);
    assert_ne!(fresh.id, open);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn identical_filings_racing_each_other_get_one_request() {
    let (_root, orch) = row_fixture().await;
    let same = spec("rust-tests", None);
    let head = Coordinate::Commit("head-a".into());
    let racers: Vec<_> = (0..8)
        .map(|_| {
            let db = orch.db.local.clone();
            let same = same.clone();
            let head = head.clone();
            cairn_common::task::spawn(async move {
                accept(&db, &same, "rust-tests", &head).await.unwrap()
            })
        })
        .collect();
    let mut ids = std::collections::HashSet::new();
    let mut accepted = 0;
    for racer in racers {
        let filed = racer.await.unwrap();
        accepted += usize::from(!filed.joined);
        ids.insert(filed.id);
    }
    assert_eq!(accepted, 1, "exactly one filing is accepted");
    assert_eq!(ids.len(), 1, "every other filing joins it");
    let id = ids.into_iter().next().unwrap();
    let first = row(&orch, &id).await;
    assert_eq!(first.commit_sha.as_deref(), Some("head-a"));
    settle(
        &orch,
        &orch.db.local,
        &first,
        CheckRequestAnswer::Failed {
            error: "done".into(),
        },
    )
    .await;
    let again = accept(&orch.db.local, &same, "rust-tests", &head)
        .await
        .unwrap();
    assert!(!again.joined, "a settled request is never joined");
    assert_ne!(again.id, id);
}
#[tokio::test]
async fn an_own_head_request_behind_its_base_judges_the_carried_head() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = behind_base_fixture(&bin).await;
    let orch = &fixture.orch;

    let (revision, coordinate) = accepted_revision(orch, SUBJECT_JOB, None).await.unwrap();
    assert!(
        matches!(revision, ManualCheckRevision::OwnHead),
        "an own managed head is not a snapshot: {revision:?}"
    );
    assert_eq!(coordinate, Coordinate::FiledAt(fixture.agent.clone()));

    let mut incompatible = spec("unit", None);
    incompatible.placement = Some(
        CheckPlacementOverride::new(
            ExecutorSelector {
                os: Some("macos".into()),
                ..Default::default()
            },
            CheckSelectorSource::Explicit,
        )
        .unwrap(),
    );
    let refusal = file_check_request(orch, incompatible).await.unwrap_err();
    assert!(refusal.contains("verdictPlatforms [linux]"), "{refusal}");
    assert!(
        refusal.contains("request `unit-macos` instead"),
        "{refusal}"
    );
    assert_eq!(
        fixture.tips().await,
        vec![fixture.main.clone(), fixture.agent.clone()]
    );
    assert!(requests_of_requester(orch, SUBJECT_JOB, 10)
        .await
        .unwrap()
        .is_empty());

    let clause = pending_carry(orch, SUBJECT_JOB, &revision).await;
    assert_eq!(
        clause.as_deref(),
        Some(
            "its branch `agent/proj-7-builder-0` is 1 commit behind `main`, so the check judges \
             it carried onto `main` and the branch head will move; no review wave is active on this head"
        ),
        "the filing reply says the head will move"
    );
    let accepted = accept(&orch.db.local, &spec("unit", None), "unit", &coordinate)
        .await
        .unwrap();
    assert_eq!(row(orch, &accepted.id).await.commit_sha, None);

    let contract = cairn_core::execution::checks::manual::resolve_manual_check_contract_snapshot(
        orch,
        SUBJECT_JOB,
        "unit",
        revision,
        None,
        Some(accepted.number),
        RequestedSelection::Related,
    )
    .await
    .unwrap();
    let capture = contract.capture.clone().expect("a managed capture");
    assert_eq!(capture.authority, "managed");
    assert!(capture.advanced, "the branch was behind its base");
    assert_eq!(capture.head_before.as_deref(), Some(fixture.agent.as_str()));
    assert_eq!(capture.base_commit.as_deref(), Some(fixture.main.as_str()));
    let carried = capture.head_after.clone();
    assert_ne!(carried, fixture.agent);
    assert_eq!(contract.context.commit_sha, carried);
    assert_eq!(
        fixture.tips().await,
        vec![fixture.main.clone(), carried.clone()],
        "the branch was carried onto its base, and nothing else moved"
    );
    assert_eq!(
        carry_notes(orch).await.len(),
        1,
        "an owner's own request leaves only the one carry note"
    );

    cairn_core::execution::checks::manual::record_request_resolution(
        &orch.db.local,
        &accepted.id,
        &contract,
        None,
    )
    .await
    .unwrap();
    let pinned = row(orch, &accepted.id).await;
    assert_eq!(pinned.commit_sha.as_deref(), Some(carried.as_str()));
    let tree = orch
        .db
        .local
        .query_opt_text(
            "SELECT tree_hash FROM check_requests WHERE id=?1",
            (accepted.id.clone(),),
        )
        .await
        .unwrap();
    assert_eq!(tree.as_deref(), Some(contract.context.tree_hash.as_str()));
    assert_eq!(
        cairn_core::execution::checks::manual::recorded_request_capture(
            &orch.db.local,
            "p",
            &accepted.id
        )
        .await,
        Some(capture)
    );

    orch.db
        .local
        .execute_script(
            "INSERT INTO artifacts (id,job_id,artifact_type,schema_version,data,version,
                                 output_name,confirmed,created_at,updated_at)
         VALUES ('pr','j','create-pr',1,'{}',1,'create-pr',1,1,1);",
        )
        .await
        .unwrap();
    let replay = revision_for_redrive(orch, &pinned, SUBJECT_JOB)
        .await
        .unwrap();
    for revision_spec in [None, Some(NODE_URI.into())] {
        let mut filed = pinned.clone();
        filed.revision_spec = revision_spec;
        assert_eq!(
            judged_reason(orch, &filed, &replay, true, &carried).await,
            seat::SeatReason::MissingVerdictOnHandedOffHead
        );
    }
    for (revision, judged, expected) in [
        (
            NODE_URI,
            &carried,
            seat::SeatReason::MissingVerdictOnHandedOffHead,
        ),
        (AGENT_BRANCH, &carried, seat::SeatReason::NotANodeHead),
        (
            carried.as_str(),
            &carried,
            seat::SeatReason::MissingVerdictOnHandedOffHead,
        ),
        (
            fixture.main.as_str(),
            &fixture.main,
            seat::SeatReason::NotANodeHead,
        ),
        ("main", &fixture.main, seat::SeatReason::NotANodeHead),
    ] {
        let (filed, _) = accepted_revision(orch, SUBJECT_JOB, Some(revision))
            .await
            .unwrap();
        assert_eq!(
            judged_reason(orch, &pinned, &filed, false, judged).await,
            expected,
            "{revision:?}"
        );
    }
    for (suite, expected) in [
        ("not-declared", seat::SeatReason::NotABranchReviewSuite),
        ("main-only", seat::SeatReason::NotABranchReviewSuite),
        ("outside-impact", seat::SeatReason::NotApplicable),
        (
            "windows-main",
            seat::SeatReason::MissingVerdictOnHandedOffHead,
        ),
        ("windows-elsewhere", seat::SeatReason::NotApplicable),
    ] {
        let mut filed = pinned.clone();
        filed.suite = suite.into();
        assert_eq!(
            judged_reason(orch, &filed, &replay, true, &carried).await,
            expected
        );
    }

    let moved = std::process::Command::new(&bin)
        .args(["--ignore-working-copy", "bookmark", "set", AGENT_BRANCH])
        .args(["-r", fixture.main.as_str(), "--allow-backwards", "-R"])
        .arg(&fixture.store)
        .env("JJ_CONFIG", fixture.store.join("no-such-config.toml"))
        .output()
        .unwrap();
    assert!(moved.status.success(), "{moved:?}");
    let head_now = cairn_core::execution::cache::resolve_job_logical_head(orch, SUBJECT_JOB)
        .await
        .unwrap();
    assert_ne!(head_now, carried, "the job's head moved on");
    assert_eq!(
        judged_reason(orch, &pinned, &replay, true, &carried).await,
        seat::SeatReason::NotANodeHead
    );
    orch.db
        .local
        .execute_script("UPDATE issues SET status='merged' WHERE id='i'")
        .await
        .unwrap();
    assert_eq!(
        judged_reason(
            orch,
            &pinned,
            &ManualCheckRevision::OwnHead,
            false,
            &head_now
        )
        .await,
        seat::SeatReason::NodeResolved
    );

    match revision_for_redrive(orch, &pinned, SUBJECT_JOB)
        .await
        .unwrap()
    {
        ManualCheckRevision::Captured(captured) => {
            assert_eq!(
                captured.commit_id, carried,
                "a re-drive judges the carried head"
            );
            assert!(
                captured.prepared_for_test().is_none(),
                "a re-drive prepares nothing"
            );
        }
        other => panic!("a re-drive did not judge the recorded commit: {other:?}"),
    }
}

#[tokio::test]
async fn an_exact_commit_on_a_handed_off_head_is_seated_without_a_carry() {
    use cairn_fleet::seat::CheckSeat;
    use seat::SeatReason::{MissingVerdictOnHandedOffHead, NotANodeHead};
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = declared_behind_base_fixture(&bin).await;
    let orch = &fixture.orch;
    hand_off(orch).await;
    let agent = fixture.agent.clone();

    let (revision, coordinate) = accepted_revision(orch, SUBJECT_JOB, Some(agent.as_str()))
        .await
        .unwrap();
    match &revision {
        ManualCheckRevision::Captured(captured) => {
            assert!(
                captured.prepared_for_test().is_none(),
                "an exact commit is never prepared"
            );
        }
        other => panic!("a commit id was not captured exactly: {other:?}"),
    }
    assert_eq!(coordinate, Coordinate::Commit(agent.clone()));
    assert_eq!(pending_carry(orch, SUBJECT_JOB, &revision).await, None);
    let accepted = accept(
        &orch.db.local,
        &spec("unit", Some(agent.as_str())),
        "unit",
        &coordinate,
    )
    .await
    .unwrap();
    let filed = row(orch, &accepted.id).await;
    let decision = seat::judge_for(orch, &filed, &revision, false)
        .await
        .decide(orch, &agent)
        .await;
    assert_eq!(
        (decision.reason, decision.seat),
        (MissingVerdictOnHandedOffHead, CheckSeat::Ordinary)
    );
    assert_eq!(
        fixture.tips().await,
        vec![fixture.main.clone(), agent.clone()],
        "nothing was carried"
    );

    let fork = cairn_core_base::jj::testing::git_stdout(
        &fixture.repo,
        &["rev-parse", &format!("{agent}~1")],
    );
    for other in [&fork, &fixture.main] {
        let (revision, _) = accepted_revision(orch, SUBJECT_JOB, Some(other.as_str()))
            .await
            .unwrap();
        assert_eq!(
            judged_reason(orch, &filed, &revision, false, other).await,
            NotANodeHead,
            "{other}"
        );
    }

    let short = &agent[..12];
    let (abbreviated, short_coordinate) = accepted_revision(orch, SUBJECT_JOB, Some(short))
        .await
        .unwrap();
    assert_eq!(short_coordinate, Coordinate::Commit(agent.clone()));
    let accepted = accept(
        &orch.db.local,
        &spec("unit", Some(short)),
        "unit",
        &short_coordinate,
    )
    .await
    .unwrap();
    let short_filing = row(orch, &accepted.id).await;
    assert_eq!(short_filing.revision_spec.as_deref(), Some(short));
    let short_replay = revision_for_redrive(orch, &short_filing, SUBJECT_JOB)
        .await
        .unwrap();
    for (revision, redrive) in [(&abbreviated, false), (&short_replay, true)] {
        let decision = seat::judge_for(orch, &short_filing, revision, redrive)
            .await
            .decide(orch, &agent)
            .await;
        assert_eq!(
            (decision.reason, decision.seat),
            (MissingVerdictOnHandedOffHead, CheckSeat::Ordinary),
            "an abbreviated id (redrive: {redrive})"
        );
    }
    use cairn_core::execution::checks::manual::{
        capture_manual_check_coordinate, load_manual_job_row,
    };
    let job = load_manual_job_row(&orch.db.local, SUBJECT_JOB)
        .await
        .unwrap();
    let before_shadow = capture_manual_check_coordinate(
        orch,
        &job,
        short_replay.clone(),
        "unit",
        Some(accepted.number),
    )
    .await
    .unwrap();
    assert!(before_shadow.attribution_commit.is_some());
    let hex_bookmark = short;
    let created = std::process::Command::new(&bin)
        .args(["--ignore-working-copy", "bookmark", "create", hex_bookmark])
        .args(["-r", agent.as_str(), "-R"])
        .arg(&fixture.store)
        .env("JJ_CONFIG", fixture.store.join("no-such-config.toml"))
        .output()
        .unwrap();
    assert!(created.status.success(), "{created:?}");
    let (by_bookmark, _) = accepted_revision(orch, SUBJECT_JOB, Some(hex_bookmark))
        .await
        .unwrap();
    match &by_bookmark {
        ManualCheckRevision::Captured(captured) => assert_eq!(captured.commit_id, agent),
        other => panic!("a hex bookmark was not captured exactly: {other:?}"),
    }
    assert_eq!(
        judged_reason(orch, &short_filing, &by_bookmark, false, &agent).await,
        NotANodeHead,
        "a hex-spelled bookmark names no node head"
    );
    assert_eq!(
        judged_reason(orch, &short_filing, &short_replay, true, &agent).await,
        NotANodeHead,
        "a bookmark shadows the recorded abbreviation on redrive"
    );
    for revision in [by_bookmark, short_replay] {
        let shadowed =
            capture_manual_check_coordinate(orch, &job, revision, "unit", Some(accepted.number))
                .await
                .unwrap();
        assert_eq!(shadowed.attribution_commit, None);
    }

    orch.db
        .local
        .execute_script(
            "INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('t','p','i','e','running','thread','thread',NULL,NULL,1,1);
             INSERT INTO artifacts (id,job_id,artifact_type,schema_version,data,version,
                                    output_name,confirmed,created_at,updated_at)
               VALUES ('pr-t','t','create-pr',1,'{}',1,'create-pr',1,1,1);",
        )
        .await
        .unwrap();
    let (thread_revision, _) = accepted_revision(orch, "t", Some(agent.as_str()))
        .await
        .unwrap();
    let mut on_thread = filed.clone();
    on_thread.subject_job_id = Some("t".into());
    assert_eq!(
        judged_reason(orch, &on_thread, &thread_revision, false, &agent).await,
        NotANodeHead
    );

    let mut pinned = filed.clone();
    pinned.commit_sha = Some(agent.clone());
    pinned.revision_spec = Some(agent.clone());
    let replay = revision_for_redrive(orch, &pinned, SUBJECT_JOB)
        .await
        .unwrap();
    assert_eq!(
        judged_reason(orch, &pinned, &replay, true, &agent).await,
        MissingVerdictOnHandedOffHead
    );
    let mut by_branch = pinned.clone();
    by_branch.revision_spec = Some(AGENT_BRANCH.into());
    assert_eq!(
        judged_reason(orch, &by_branch, &replay, true, &agent).await,
        NotANodeHead,
        "a bare branch names no node head"
    );

    let moved = std::process::Command::new(&bin)
        .args(["--ignore-working-copy", "bookmark", "set", AGENT_BRANCH])
        .args(["-r", fixture.main.as_str(), "--allow-backwards", "-R"])
        .arg(&fixture.store)
        .env("JJ_CONFIG", fixture.store.join("no-such-config.toml"))
        .output()
        .unwrap();
    assert!(moved.status.success(), "{moved:?}");
    assert_eq!(
        judged_reason(orch, &pinned, &replay, true, &agent).await,
        NotANodeHead
    );
}

async fn judged_reason(
    orch: &Orchestrator,
    row: &CheckRequestRow,
    revision: &ManualCheckRevision,
    redrive: bool,
    commit: &str,
) -> seat::SeatReason {
    seat::judge_for(orch, row, revision, redrive)
        .await
        .decide(orch, commit)
        .await
        .reason
}

#[tokio::test]
async fn an_os_bound_main_suite_fills_a_handed_off_heads_missing_verdict() {
    use seat::SeatReason::*;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = declared_behind_base_fixture(&bin).await;
    let orch = &fixture.orch;
    let agent = fixture.agent.as_str();
    let (revision, coordinate) = accepted_revision(orch, SUBJECT_JOB, Some(agent))
        .await
        .unwrap();
    let mut rows = Vec::new();
    for requester in ["first", "second"] {
        let mut filing = spec("windows-main", Some(agent));
        filing.requester_ref = requester.into();
        let accepted = accept(&orch.db.local, &filing, "windows-main", &coordinate)
            .await
            .unwrap();
        rows.push(row(orch, &accepted.id).await);
    }
    let (first, second) = (&rows[0], &rows[1]);
    let judge = |row: CheckRequestRow| {
        let revision = &revision;
        async move { judged_reason(orch, &row, revision, false, agent).await }
    };
    assert_eq!(judge(first.clone()).await, NodeNotHandedOff);
    hand_off(orch).await;

    let sql = |statement: String| async move {
        orch.db.local.execute_script(&statement).await.unwrap();
    };
    sql(format!(
        "UPDATE check_requests SET commit_sha='{agent}' WHERE suite='windows-main'"
    ))
    .await;
    assert_eq!(judge(first.clone()).await, MissingVerdictOnHandedOffHead);
    assert_eq!(
        judge(second.clone()).await,
        AnswerInFlight,
        "the earlier request answers, and does not defer to the later one"
    );
    for (change, expected) in [
        ("seat='deferred'", MissingVerdictOnHandedOffHead),
        ("state='running'", AnswerInFlight),
        ("state='cancelled'", MissingVerdictOnHandedOffHead),
    ] {
        sql(format!(
            "UPDATE check_requests SET {change} WHERE id='{}'",
            first.id
        ))
        .await;
        assert_eq!(judge(second.clone()).await, expected, "{change}");
    }

    sql(format!(
        "UPDATE check_requests SET state='queued', seat=NULL WHERE id='{}'",
        first.id
    ))
    .await;
    for (state, expected) in [
        ("granted", AnswerInFlight),
        ("running", AnswerInFlight),
        ("queued", MissingVerdictOnHandedOffHead),
    ] {
        sql(format!(
            "UPDATE check_requests SET state='{state}' WHERE id='{}'",
            second.id
        ))
        .await;
        assert_eq!(
            judge(first.clone()).await,
            expected,
            "the later one is {state}"
        );
    }
    sql(format!(
        "UPDATE check_requests SET state='cancelled' WHERE id='{}'",
        first.id
    ))
    .await;

    let mut by_thread = second.clone();
    by_thread.subject_job_id = Some("a-thread-job".into());
    assert_eq!(judge(by_thread.clone()).await, NotANodeHead);
    sql(format!(
        "INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,source_branch,target_branch,
                                    status,opened_at,updated_at,head_sha)
         SELECT 'mr',id,project_id,issue_id,'T','{AGENT_BRANCH}','main','open',1,1,'{agent}'
           FROM jobs WHERE id='{SUBJECT_JOB}'"
    ))
    .await;
    assert_eq!(
        judge(by_thread.clone()).await,
        MissingVerdictOnHandedOffHead,
        "a thread names the head by its commit"
    );
    let mut review_by_thread = by_thread.clone();
    review_by_thread.suite = "unit".into();
    assert_eq!(judge(review_by_thread).await, NotANodeHead);
    sql("UPDATE merge_requests SET status='closed'".into()).await;
    assert_eq!(judge(by_thread).await, NotANodeHead);
}

async fn submission_suites_fixture(bin: &str) -> BranchFixture {
    use cairn_core_base::jj::testing::git;
    branch_fixture_from(
        bin,
        |repo| {
            std::fs::create_dir_all(repo.join(".cairn")).unwrap();
            std::fs::write(
                repo.join(".cairn/config.yaml"),
                "checks:\n  late:\n    command: echo late\n    when: handoff\n  late-elsewhere:\n    command: echo elsewhere\n    when: handoff\n    impact: [outside/**]\n  heavy:\n    command: echo heavy\n    when: batch\n",
            )
            .unwrap();
            git(repo, &["add", "."]);
            git(repo, &["commit", "-q", "-m", "declare the suites"]);
        },
        |_| {},
        "",
    )
    .await
}

async fn filed_at(
    orch: &Orchestrator,
    suite: &str,
    cadence: &'static str,
    requester: &str,
    commit: &str,
) -> CheckRequestRow {
    let mut filing = spec(suite, Some(commit));
    filing.cadence = Some(cadence);
    filing.requester_ref = requester.into();
    let accepted = accept(
        &orch.db.local,
        &filing,
        suite,
        &Coordinate::Commit(commit.into()),
    )
    .await
    .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE check_requests SET commit_sha=?2 WHERE id=?1",
            (accepted.id.clone(), commit.to_string()),
        )
        .await
        .unwrap();
    row(orch, &accepted.id).await
}

async fn set_request(orch: &Orchestrator, id: &str, change: &str) {
    orch.db
        .local
        .execute_script(format!(
            "UPDATE check_requests SET {change} WHERE id='{id}'"
        ))
        .await
        .unwrap();
}

#[tokio::test]
async fn a_requested_handoff_suite_fills_a_handed_off_heads_missing_verdict() {
    use cairn_core::execution::checks::handoff::HANDOFF;
    use cairn_fleet::seat::CheckSeat;
    use seat::SeatReason::*;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = submission_suites_fixture(&bin).await;
    let orch = &fixture.orch;
    let agent = fixture.agent.as_str();
    let own_head = ManualCheckRevision::OwnHead;
    let judge = |row: &CheckRequestRow| {
        let (row, revision) = (row.clone(), &own_head);
        async move { judged_reason(orch, &row, revision, false, agent).await }
    };

    let before = filed_at(orch, "late", HANDOFF, "handoff:before", agent).await;
    set_request(orch, &before.id, "state='cancelled'").await;
    let first = filed_at(orch, "late", "requested", "first", agent).await;
    let second = filed_at(orch, "late", "requested", "second", agent).await;
    let elsewhere = filed_at(orch, "late-elsewhere", "requested", "first", agent).await;
    assert_eq!(judge(&first).await, NodeNotHandedOff);
    hand_off(orch).await;

    let decision = seat::judge_for(orch, &first, &own_head, false)
        .await
        .decide(orch, agent)
        .await;
    assert_eq!(
        (decision.reason, decision.seat),
        (MissingVerdictOnHandedOffHead, CheckSeat::Ordinary),
        "an earlier lane ended without a verdict"
    );
    assert_eq!(judge(&elsewhere).await, NotApplicable);

    for (change, expected) in [
        ("state='queued', seat=NULL", AnswerInFlight),
        ("seat='ordinary'", AnswerInFlight),
        ("seat='deferred'", MissingVerdictOnHandedOffHead),
        ("state='running'", AnswerInFlight),
        ("state='cancelled'", MissingVerdictOnHandedOffHead),
    ] {
        set_request(orch, &first.id, change).await;
        assert_eq!(judge(&second).await, expected, "earlier manual: {change}");
    }
    set_request(orch, &second.id, "state='cancelled'").await;

    let after = filed_at(orch, "late", HANDOFF, "handoff:after", agent).await;
    assert!(before.number < first.number && first.number < after.number);
    for lane in [&before, &after] {
        set_request(orch, &before.id, "state='cancelled'").await;
        set_request(orch, &after.id, "state='cancelled'").await;
        for (state, expected) in [
            ("queued", AnswerInFlight),
            ("granted", AnswerInFlight),
            ("running", AnswerInFlight),
            ("cancelled", MissingVerdictOnHandedOffHead),
            ("lost", MissingVerdictOnHandedOffHead),
        ] {
            set_request(orch, &lane.id, &format!("state='{state}'")).await;
            assert_eq!(
                judge(&first).await,
                expected,
                "handoff lane {} is {state}",
                lane.number
            );
        }
    }
    orch.db
        .local
        .execute_script("DELETE FROM check_requests WHERE cadence='handoff'")
        .await
        .unwrap();
    assert_eq!(
        judge(&first).await,
        MissingVerdictOnHandedOffHead,
        "no handoff lane was ever filed"
    );

    let keys = orch
        .node_check_status_cache
        .remembered_ranges()
        .pop()
        .unwrap();
    orch.db
        .local
        .execute(
            "INSERT INTO check_result_cache(project_id,tree_hash,input_hash,check_name,exit_code,passed,
                 output_tail,duration_ms,ran_at,target_results_json,verdict_platform)
               VALUES('p',?1,?2,'late',0,1,'',1,1,?3,?4)",
            (
                keys.tree_hash.clone().unwrap(),
                keys.input_hashes["late"].clone(),
                serde_json::json!({
                    "schemaVersion": 1, "parser": "vitest", "complete": true,
                    "selection": "unknown", "passed": 1, "failed": 0, "skipped": 0,
                    "failures": []
                })
                .to_string(),
                cairn_core::execution::check_identity::gating_platform().to_string(),
            ),
        )
        .await
        .unwrap();
    assert_eq!(judge(&first).await, VerdictOnHead);
}

#[tokio::test]
async fn a_requested_batch_suite_is_branch_review_only_where_the_branch_runs_it() {
    use cairn_config::project_settings::BatchCadenceContext;
    use cairn_core::execution::checks::{batch_context::testing::set_context, handoff::BATCH};
    use seat::SeatReason::*;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = submission_suites_fixture(&bin).await;
    let orch = &fixture.orch;
    let agent = fixture.agent.as_str();
    hand_off(orch).await;
    let request = filed_at(orch, "heavy", "requested", "first", agent).await;
    let judge = || judged_reason(orch, &request, &ManualCheckRevision::OwnHead, false, agent);
    for (batched_merge_enabled, is_batch_issue, expected) in [
        (false, false, MissingVerdictOnHandedOffHead),
        (true, false, NotABranchReviewSuite),
        (true, true, MissingVerdictOnHandedOffHead),
    ] {
        let context = BatchCadenceContext {
            batched_merge_enabled,
            is_batch_issue,
        };
        set_context(orch, SUBJECT_JOB, context);
        assert_eq!(judge().await, expected, "{context:?}");
    }
    filed_at(orch, "heavy", BATCH, "batch:lane", agent).await;
    assert_eq!(judge().await, AnswerInFlight);
}

#[derive(Debug, Clone, Copy)]
enum HeadBusy {
    Wave,
    Held,
}

impl HeadBusy {
    fn reason(self) -> seat::SeatReason {
        match self {
            Self::Wave => seat::SeatReason::AnswerInFlight,
            Self::Held => seat::SeatReason::VerdictOnHead,
        }
    }

    async fn seed(
        self,
        orch: &Orchestrator,
        head: &str,
        base: &str,
    ) -> Option<cairn_core::internal::orchestrator::TurnEndSlot> {
        let attempt = format!("{self:?}-{}", &head[..12]);
        let attempt_row = |state: &'static str| {
            orch.db.local.execute(
                "INSERT INTO turn_end_check_attempts(id, job_id, state, created_at, updated_at, sealed_commit)
                 VALUES (?1, 'j', ?2, 1, 1, ?3)",
                cairn_db::turso::params![attempt.as_str(), state, head],
            )
        };
        match self {
            Self::Wave => {
                let slot = orch
                    .try_begin_turn_end_checks("j", &attempt)
                    .expect("the slot is free");
                attempt_row("submitted").await.unwrap();
                orch.db
                    .local
                    .execute(
                        "UPDATE jobs SET turn_end_check_attempt_id = ?1 WHERE id = 'j'",
                        (attempt.clone(),),
                    )
                    .await
                    .unwrap();
                slot.cancel().set_runtime_status(
                    &attempt,
                    Arc::new(cairn_core::execution::checks_turn_end::WavePlan {
                        head: head.into(),
                        governing_revision: None,
                        base: base.into(),
                        tree_hash: "tree".into(),
                        checks: std::collections::HashMap::new(),
                        applicable_names: std::collections::HashSet::from(["unit".to_string()]),
                        whole_suite_hashes: Default::default(),
                        input_hashes: std::collections::HashMap::new(),
                        expected_toolchain: String::new(),
                        unsupported: Default::default(),
                        capture: None,
                        changed_paths: None,
                        base_lint: None,
                    }),
                );
                slot.cancel()
                    .set_wave_board(cairn_checks::board::CheckStatusBoard::observed(
                        "unit",
                        Arc::new(|_| {}),
                    ));
                Some(slot)
            }
            Self::Held => {
                use cairn_core::execution::checks_base_compile::store::{
                    self, HoldEvidence, HoldKey, HoldOrigin,
                };
                attempt_row("completed").await.unwrap();
                let key = HoldKey {
                    job_id: "j".into(),
                    sealed_commit: head.into(),
                    attempt_id: attempt.clone(),
                    check_name: "unit".into(),
                };
                let evidence = HoldEvidence {
                    project_id: "p".into(),
                    input_hash: "input-unit".into(),
                    origin: HoldOrigin::Admission,
                    merge_base: "base".into(),
                    observed_commit: "base".into(),
                    fingerprint_json: r#"{"crates":["cairn-core"],"diagnostics":[]}"#.into(),
                    observation_id: "obs".into(),
                    observation_uri: "cairn://p/proj/check-observations/obs".into(),
                    incident_uri: None,
                };
                assert!(store::settle(&orch.db.local, key, evidence, 10)
                    .await
                    .unwrap());
                None
            }
        }
    }
}

async fn hand_off(orch: &Orchestrator) {
    orch.db
        .local
        .execute_script(
            "INSERT INTO artifacts (id,job_id,artifact_type,schema_version,data,version,
                                 output_name,confirmed,created_at,updated_at)
         VALUES ('pr','j','create-pr',1,'{}',1,'create-pr',1,1,1);",
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn a_carried_request_is_seated_on_its_carried_head() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    for busy in [HeadBusy::Wave, HeadBusy::Held] {
        carried_request_seat(&bin, busy).await;
    }
}

async fn carried_request_seat(bin: &str, busy: HeadBusy) {
    use cairn_fleet::seat::CheckSeat;
    use seat::SeatReason::MissingVerdictOnHandedOffHead;
    let fixture = declared_behind_base_fixture(bin).await;
    let orch = &fixture.orch;
    hand_off(orch).await;
    let fork = cairn_core_base::jj::testing::git_stdout(
        &fixture.repo,
        &["rev-parse", &format!("{}~1", fixture.agent)],
    );
    let wave = busy.seed(orch, &fixture.agent, &fork).await;

    let (revision, coordinate) = accepted_revision(orch, SUBJECT_JOB, None).await.unwrap();
    let accepted = accept(&orch.db.local, &spec("unit", None), "unit", &coordinate)
        .await
        .unwrap();
    let judge = seat::judge_for(orch, &row(orch, &accepted.id).await, &revision, false).await;
    assert_eq!(
        judge.decide(orch, &fixture.agent).await.reason,
        busy.reason(),
        "{busy:?}: judged before the carry, the request would be deferred"
    );

    let contract = cairn_core::execution::checks::manual::resolve_manual_check_contract_snapshot(
        orch,
        SUBJECT_JOB,
        "unit",
        revision,
        None,
        Some(accepted.number),
        RequestedSelection::Related,
    )
    .await
    .unwrap();
    assert!(
        contract
            .capture
            .as_ref()
            .is_some_and(|capture| capture.advanced),
        "{busy:?}: the branch was behind its base"
    );
    let carried = contract.context.commit_sha.clone();
    assert_ne!(carried, fixture.agent);

    let (dispatched, decision) =
        cairn_core::execution::checks::manual::ManualSeat::Requested(&judge)
            .resolve(orch, &carried)
            .await;
    let decision = decision.expect("a requested seat is judged");
    assert_eq!(decision.reason, MissingVerdictOnHandedOffHead, "{busy:?}");
    assert_eq!(
        dispatched,
        CheckSeat::Ordinary,
        "{busy:?}: placement gets the recorded seat"
    );
    cairn_core::execution::checks::manual::record_request_resolution(
        &orch.db.local,
        &accepted.id,
        &contract,
        Some(&decision),
    )
    .await
    .unwrap();
    let seated = row(orch, &accepted.id).await;
    assert_eq!(
        (
            seated.commit_sha.as_deref(),
            seated.seat.as_deref(),
            seated.seat_reason.as_deref(),
            seated.state.as_str()
        ),
        (
            Some(carried.as_str()),
            Some("ordinary"),
            Some("missing-verdict-on-handed-off-head"),
            "queued"
        ),
        "{busy:?}"
    );

    let replay = revision_for_redrive(orch, &seated, SUBJECT_JOB)
        .await
        .unwrap();
    assert_eq!(
        judged_reason(orch, &seated, &replay, true, &carried).await,
        MissingVerdictOnHandedOffHead,
        "{busy:?}"
    );
    // WHY: Keep the slot held: releasing it would start a real successor wave.
    std::mem::forget(wave);
}

#[tokio::test]
async fn an_uncarried_request_is_seated_by_its_own_head() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    for busy in [HeadBusy::Wave, HeadBusy::Held] {
        uncarried_request_seat(&bin, busy).await;
    }
}

async fn uncarried_request_seat(bin: &str, busy: HeadBusy) {
    use cairn_fleet::seat::CheckSeat;
    let fixture = branch_fixture_from(
        bin,
        |repo| declare_suites(repo, "linux", "macos"),
        |_| {},
        "",
    )
    .await;
    let orch = &fixture.orch;
    hand_off(orch).await;
    let _wave = busy.seed(orch, &fixture.agent, &fixture.main).await;

    let (revision, coordinate) = accepted_revision(orch, SUBJECT_JOB, None).await.unwrap();
    let accepted = accept(&orch.db.local, &spec("unit", None), "unit", &coordinate)
        .await
        .unwrap();
    let judge = seat::judge_for(orch, &row(orch, &accepted.id).await, &revision, false).await;
    let contract = cairn_core::execution::checks::manual::resolve_manual_check_contract_snapshot(
        orch,
        SUBJECT_JOB,
        "unit",
        revision,
        None,
        Some(accepted.number),
        RequestedSelection::Related,
    )
    .await
    .unwrap();
    assert!(
        contract
            .capture
            .as_ref()
            .is_none_or(|capture| !capture.advanced),
        "{busy:?}: nothing to carry"
    );
    assert_eq!(contract.context.commit_sha, fixture.agent);
    let decision = judge.decide(orch, &fixture.agent).await;
    assert_eq!(
        (decision.reason, decision.seat.clone()),
        (busy.reason(), CheckSeat::Deferred),
        "{busy:?}"
    );

    orch.db
        .local
        .execute(
            "UPDATE check_requests SET state='cancelled' WHERE id=?1",
            (accepted.id.clone(),),
        )
        .await
        .unwrap();
    let refused = cairn_core::execution::checks::manual::record_request_resolution(
        &orch.db.local,
        &accepted.id,
        &contract,
        Some(&decision),
    )
    .await;
    assert!(
        matches!(refused, Err(ManualCheckError::RequestClosed)),
        "{busy:?}: {refused:?}"
    );
    let closed = row(orch, &accepted.id).await;
    assert_eq!(
        (closed.commit_sha, closed.seat, closed.seat_reason),
        (None, None, None),
        "{busy:?}"
    );
}

async fn behind_base_fixture(bin: &str) -> BranchFixture {
    behind_base_fixture_with_platforms(bin, "linux", "macos").await
}

async fn behind_base_fixture_with_platforms(bin: &str, first: &str, second: &str) -> BranchFixture {
    branch_fixture_with(bin, |repo| declare_suites(repo, first, second), "").await
}

fn declare_suites(repo: &std::path::Path, first: &str, second: &str) {
    use cairn_core_base::jj::testing::git;
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    std::fs::write(
        repo.join(".cairn/config.yaml"),
        format!("checks:\n  unit:\n    command: echo ok\n    when: review\n    verdictPlatforms: [{first}]\n  unit-macos:\n    command: STRICT=1 echo ok\n    when: review\n    verdictPlatforms: [{second}]\n  main-only:\n    command: echo main\n    when: main\n    mainCadence: {{platforms: [linux], notify: testing}}\n  windows-main:\n    command: echo windows\n    when: main\n    executor: {{os: windows}}\n    verdictPlatforms: [windows]\n    mainCadence: {{platforms: [windows], notify: testing}}\n  windows-elsewhere:\n    command: echo elsewhere\n    when: main\n    executor: {{os: windows}}\n    verdictPlatforms: [windows]\n    mainCadence: {{platforms: [windows], notify: testing}}\n    impact: [outside/**]\n  outside-impact:\n    command: echo outside\n    when: review\n    impact: [outside/**]\n"),
    )
    .unwrap();
    git(repo, &["add", "."]);
    git(repo, &["commit", "-q", "-m", "declare the suites"]);
}

async fn declared_behind_base_fixture(bin: &str) -> BranchFixture {
    use cairn_core_base::jj::testing::git;
    branch_fixture_from(
        bin,
        |repo| declare_suites(repo, "linux", "macos"),
        |repo| {
            std::fs::write(repo.join("base.rs"), "base\n").unwrap();
            git(repo, &["add", "."]);
            git(repo, &["commit", "-q", "-m", "advance main"]);
        },
        "",
    )
    .await
}

async fn carry_notes(orch: &Orchestrator) -> Vec<String> {
    orch.db
        .local
        .query_all(
            "SELECT content FROM messages WHERE content LIKE '[Base branch update]%'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn a_request_on_another_nodes_branch_tells_its_owner_and_its_requester() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = behind_base_fixture(&bin).await;
    let orch = &fixture.orch;
    const REQUESTER: &str = "cairn://p/proj/t/thread-x";

    let (revision, coordinate) = accepted_revision(orch, SUBJECT_JOB, Some(NODE_URI))
        .await
        .unwrap();
    assert!(
        matches!(revision, ManualCheckRevision::Managed(_)),
        "{revision:?}"
    );
    let clause = pending_carry(orch, SUBJECT_JOB, &revision)
        .await
        .expect("a branch behind its base will move");
    assert!(clause.contains("1 commit behind `main`"), "{clause}");
    assert!(clause.contains("the branch head will move"), "{clause}");

    orch.db.local.execute(
        "INSERT INTO turn_end_check_attempts(id, job_id, state, created_at, updated_at, sealed_commit)
         VALUES ('wave', 'j', 'submitted', 1, 1, ?1)",
        (fixture.agent.clone(),),
    ).await.unwrap();
    orch.db
        .local
        .execute(
            "UPDATE jobs SET turn_end_check_attempt_id = 'wave' WHERE id = 'j'",
            (),
        )
        .await
        .unwrap();
    let clause = pending_carry(orch, SUBJECT_JOB, &revision).await.unwrap();
    assert!(
        clause.contains("a review wave is active on this head"),
        "{clause}"
    );
    assert!(
        clause.contains("keep running against the original head"),
        "{clause}"
    );
    assert!(clause.contains("cancellation is requested"), "{clause}");
    orch.db
        .local
        .execute(
            "UPDATE jobs SET turn_end_check_attempt_id = NULL WHERE id = 'j'",
            (),
        )
        .await
        .unwrap();

    let mut filing = spec("unit", Some(NODE_URI));
    filing.requester_ref = REQUESTER.into();
    filing.requester_job_id = None;
    let accepted = accept(&orch.db.local, &filing, "unit", &coordinate)
        .await
        .unwrap();
    let uri = request_uri("proj", accepted.number);
    let contract = cairn_core::execution::checks::manual::resolve_manual_check_contract_snapshot(
        orch,
        SUBJECT_JOB,
        "unit",
        revision,
        None,
        Some(accepted.number),
        RequestedSelection::Related,
    )
    .await
    .unwrap();
    let capture = contract.capture.clone().expect("a managed capture");
    assert!(capture.advanced);
    let (before, after) = (fixture.agent.clone(), capture.head_after.clone());
    cairn_core::execution::checks::manual::record_request_resolution(
        &orch.db.local,
        &accepted.id,
        &contract,
        None,
    )
    .await
    .unwrap();

    let notes = carry_notes(orch).await;
    assert_eq!(notes.len(), 1, "{notes:?}");
    for named in [
        uri.as_str(),
        "`unit`",
        REQUESTER,
        &before[..12],
        &after[..12],
    ] {
        assert!(
            notes[0].contains(named),
            "the note lacks {named}: {}",
            notes[0]
        );
    }

    let pinned = row(orch, &accepted.id).await;
    let notice = cairn_core::execution::checks::requests::delivery::settled_notice(
        &orch.db.local,
        &uri,
        &pinned,
        &CheckRequestAnswer::Failed {
            error: "done".into(),
        },
    )
    .await;
    assert!(
        notice.contains(&format!(
            "head `{}` became `{}`",
            &before[..12],
            &after[..12]
        )),
        "{notice}"
    );

    let again = revision_for_redrive(orch, &pinned, SUBJECT_JOB)
        .await
        .unwrap();
    let redriven = cairn_core::execution::checks::manual::resolve_manual_check_contract_snapshot(
        orch,
        SUBJECT_JOB,
        "unit",
        again,
        None,
        Some(accepted.number),
        RequestedSelection::Related,
    )
    .await
    .unwrap();
    assert_eq!(redriven.context.commit_sha, after);
    assert_eq!(
        carry_notes(orch).await.len(),
        1,
        "a re-drive tells nobody again"
    );
}

#[tokio::test]
async fn an_own_head_request_at_its_base_rewrites_nothing() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = branch_fixture(&bin).await;
    let orch = &fixture.orch;
    let before = fixture.tips().await;
    let (revision, coordinate) = accepted_revision(orch, SUBJECT_JOB, None).await.unwrap();
    assert!(
        matches!(revision, ManualCheckRevision::OwnHead),
        "{revision:?}"
    );
    assert_eq!(
        pending_carry(orch, SUBJECT_JOB, &revision).await,
        None,
        "a branch level with its base says nothing new"
    );
    assert_eq!(coordinate, Coordinate::FiledAt(fixture.agent.clone()));
    let job =
        cairn_core::execution::checks::manual::load_manual_job_row(&orch.db.local, SUBJECT_JOB)
            .await
            .unwrap();
    let captured = cairn_core::execution::checks::manual::capture_manual_check_coordinate(
        orch,
        &job,
        revision,
        "unit",
        Some(1),
    )
    .await
    .unwrap();
    assert_eq!(captured.commit, fixture.agent);
    let capture = captured.capture.expect("a managed capture");
    assert_eq!(capture.authority, "managed");
    assert!(!capture.advanced);
    assert_eq!(capture.head_before.as_deref(), Some(fixture.agent.as_str()));
    assert_eq!(
        fixture.tips().await,
        before,
        "a capture at base moved a branch"
    );
    assert!(carry_notes(orch).await.is_empty(), "nothing was carried");
}
#[tokio::test]
async fn a_lane_left_running_at_shutdown_keeps_its_request_open() {
    let (_root, orch) = row_fixture().await;
    let recorded = insert_request(&orch, "running", "").await;
    put_payload(&orch.db.local, &recorded, "context", RECOVERY_CONTEXT).await;
    cairn_core::execution::cache::attach_manual_check_observation(
        &orch.db.local,
        "p",
        &recorded,
        "source",
        "evaluated-commit",
        "evaluated-tree",
        "input",
        "fresh",
    )
    .await
    .unwrap();
    let CheckRequestAnswer::Complete { mut result } =
        request_answer(&orch, orch.db.local.clone(), &row(&orch, &recorded).await)
            .await
            .unwrap()
    else {
        panic!("an attached observation reads as complete");
    };
    result.left_running = Some(cairn_fleet::execution_lifetime::LeftRunningAttempt {
        machine: "bginf-sp2".into(),
        request_id: "fleet-left".into(),
        attempt_id: "attempt-left".into(),
        executor_id: "executor-left".into(),
        stopped_at_ms: 1_700_000_000_000,
    });
    let id = insert_request(&orch, "running", "executor='bginf-sp2'").await;
    let before = row(&orch, &id).await;
    conclude(
        &orch,
        &orch.db.local,
        &id,
        before,
        CheckRequestAnswer::Complete { result },
    )
    .await;
    let after = row(&orch, &id).await;
    assert_eq!(after.state, "running");
    assert!(after.outcome_json.is_none(), "no answer was written");
    assert_eq!(after.request_id.as_deref(), Some("fleet-left"));
}
#[tokio::test]
async fn a_settled_answer_reads_from_its_row_and_is_project_fenced() {
    let (_root, orch) = row_fixture().await;
    let id = insert_request(&orch, "failed", "evidence='runner refused'").await;
    put_payload(&orch.db.local, &id, "outcome", RUNNER_REFUSED).await;
    assert_eq!(answer(&orch, &id).await["error"], "runner refused");
    assert!(load_request(&orch.db.local, "q", &id)
        .await
        .unwrap()
        .is_none());
}
#[tokio::test]
async fn an_attached_ledger_source_recovers_without_a_written_answer() {
    let (_root, orch) = row_fixture().await;
    for disposition in ["fresh", "cached"] {
        let id = insert_request(&orch, "running", "").await;
        put_payload(&orch.db.local, &id, "context", RECOVERY_CONTEXT).await;
        cairn_core::execution::cache::attach_manual_check_observation(
            &orch.db.local,
            "p",
            &id,
            "source",
            "evaluated-commit",
            "evaluated-tree",
            "input",
            disposition,
        )
        .await
        .unwrap();
        let value = answer(&orch, &id).await;
        assert_eq!(value["state"], "complete", "{value}");
        let result = &value["result"];
        assert_eq!(result["commitSha"], "evaluated-commit");
        assert_eq!(result["disposition"], disposition);
        assert_eq!(
            result["observationRef"],
            "cairn://p/proj/check-observations/1"
        );
        assert_eq!(result["tier"], "fast tier: 9 ran, 3 deferred");
    }
}
#[tokio::test]
async fn a_pinned_queued_request_names_its_machine_and_its_latest_refusal() {
    let (_root, orch) = row_fixture().await;
    let refusal = "declined by bgsrv-ub (pressure: memory short: available 9.2 GiB less 6.1 GiB owed by 2 running commands (parity in slot-32: 6.5 GiB charged), under the 6.4 GiB floor)";
    let id = insert_request(
        &orch,
        "queued",
        "pinned_executor='bgsrv-ub',queued_at_ms=1700000000000",
    )
    .await;
    for _ in 0..3 {
        record_progress(
            &orch.db.local,
            &id,
            &ManualCheckProgressUpdate {
                state: "parked".into(),
                diagnostic: format!("queued; parked since 22:13:20Z; {refusal}"),
                executor: None,
                since_unix_ms: Some(1_700_000_000_000),
                request_id: Some("fleet-request".into()),
                held_by: Some(refusal.into()),
            },
        )
        .await
        .unwrap();
    }
    let current = row(&orch, &id).await;
    assert_eq!(current.state, "queued");
    assert_eq!(current.request_id.as_deref(), Some("fleet-request"));
    assert_eq!(current.held_count, 1, "an unchanged refusal is one refusal");
    let value = answer(&orch, &id).await;
    assert_eq!(value["state"], "parked");
    assert_eq!(value["heldBy"], refusal);
    assert_eq!(value["executor"], "bgsrv-ub");
    let pinned = requests_pinned_to(&orch, "bgsrv-ub").await.unwrap();
    assert_eq!(pinned.len(), 1);
    assert!(requests_pinned_to(&orch, "fedora")
        .await
        .unwrap()
        .is_empty());
}
#[tokio::test]
async fn boot_rearm_bounds_preparation_across_requests_and_recovered_waves() {
    use cairn_core::execution::checks::requests::probe_preparation_for_test;
    use std::time::Duration;

    const SLOTS: usize = 4;
    const ROWS: i64 = 56;
    const WAVE: &str = "write:x:boot-wave";
    const COMPLETED: &str = "write:x:completed-wave";
    let (_root, orch) = row_fixture().await;
    let db = &orch.db.local;
    let mut expected = Vec::new();
    for index in (0..ROWS).rev() {
        let write = index % 2 == 0;
        let cadence = if write { "write" } else { "review" };
        let id = insert_request(
            &orch,
            "accepted",
            &format!("cadence='{cadence}',accepted_at_ms={index},requester_job_id=NULL"),
        )
        .await;
        expected.push((write, index, id));
    }
    expected.sort_unstable();

    db.execute_script(
        "INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('boot-run','x','exited',1,1);",
    )
    .await
    .unwrap();
    let run = cairn_core_base::run_context::lookup_run_by_id(db, "boot-run")
        .await
        .unwrap();
    let snapshot = serde_json::json!({
        "run": run,
        "cwd": "/unused",
        "logical": cairn_core::runs::branch::BranchResolution {
            project_id: "p".into(),
            repository_path: "/unused".into(),
            object_repository_path: "/unused".into(),
            rev: "commit".into(),
            commit_id: "commit".into(),
            default_commit_id: "base".into(),
            default_branch: "main".into(),
        },
        "base": "base",
        "planned": {
            "keyed": [],
            "tree_hash": "tree",
            "sealed_commit": "commit",
        },
        "misses": [],
        "split": cairn_checks::write_wave::lanes::WriteWaveSplit::default(),
        "opened_at_ms": ROWS + 1,
    });
    db.execute(
        "INSERT INTO write_check_waves(id,project_id,job_id,driven_by,snapshot_json,created_at_ms,run_id,tool_use_id,completed)
         VALUES(?1,'p','x',?2,?3,?4,'boot-run','boot-wave',0),
               (?5,'p','x',?2,?3,?4+1,'boot-run','completed-wave',1)",
        (
            WAVE,
            std::env::var("CAIRN_RUNNER_ID").unwrap_or_else(|_| "local-runner".into()),
            snapshot.to_string(),
            ROWS + 1,
            COMPLETED,
        ),
    )
    .await
    .unwrap();

    let mut probe = probe_preparation_for_test(&orch);
    rearm_at_boot(&orch).await;
    assert!(
        orch.write_checks_in_flight("x"),
        "unfinished recovered waves are in flight even before preparation"
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let delivered = db
                .query_one(
                    "SELECT delivered FROM write_check_waves WHERE id=?1",
                    (COMPLETED,),
                    |row| row.i64(0),
                )
                .await
                .unwrap();
            if delivered == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a completed wave can deliver without a preparation slot");
    let first: Vec<_> = std::iter::from_fn(|| probe.admitted.try_recv().ok()).collect();
    assert_eq!(
        first.len(),
        SLOTS,
        "no fifth preparation while the first four are held"
    );
    for (position, (id, active)) in first.iter().enumerate() {
        assert_eq!(id, &expected[position].2);
        assert_eq!(*active, position + 1);
    }
    assert!(
        expected[SLOTS..]
            .iter()
            .all(|(_, _, id)| !DRIVERS.lock().unwrap().contains_key(id)),
        "pending boot requests have no spawned drivers"
    );

    let cancelled = &expected[SLOTS].2;
    cancel_check_request(
        &orch,
        db,
        &row(&orch, cancelled).await,
        "operator",
        CancelCause::OperatorRetracted,
    )
    .await
    .unwrap();
    assert_eq!(row(&orch, cancelled).await.state, "cancelled");

    let mut peak = first.iter().map(|(_, active)| *active).max().unwrap();
    for id in expected[SLOTS..]
        .iter()
        .map(|(_, _, id)| id.as_str())
        .chain([WAVE])
    {
        probe.pause.add_permits(1);
        let (admitted, active) =
            tokio::time::timeout(Duration::from_secs(10), probe.admitted.recv())
                .await
                .expect("each released slot advances the boot backlog")
                .expect("the preparation probe is open");
        assert_eq!(admitted, id);
        peak = peak.max(active);
    }
    assert_eq!(peak, SLOTS);
    drop(probe);

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let open = db.query_one(
                "SELECT count(*) FROM check_requests WHERE state IN ('accepted','queued','granted','running')",
                (),
                |row| row.i64(0),
            ).await.unwrap();
            let completed = db.query_one(
                "SELECT completed FROM write_check_waves WHERE id=?1",
                (WAVE,),
                |row| row.i64(0),
            ).await.unwrap();
            if open == 0 && completed == 1 && expected.iter().all(|(_, _, id)| !driving(id)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("boot drains the request backlog and runs the recovered wave");
    assert_eq!(row(&orch, cancelled).await.state, "cancelled");
}

#[tokio::test]
async fn a_cancel_issued_before_a_restart_is_honoured_after_it() {
    let (_root, orch) = row_fixture().await;
    let id = insert_request(&orch, "queued", "cancel_requested_by='operator'").await;
    let mut settled = subscribe_settlements();
    rearm_at_boot(&orch).await;
    let _ = tokio::time::timeout(std::time::Duration::from_secs(5), settled.changed()).await;
    let current = row(&orch, &id).await;
    assert_eq!(current.state, "cancelled");
    assert!(!driving(&id), "a cancelled request was re-driven");
}
#[tokio::test]
async fn cancel_settles_queued_before_placement_and_running_as_incomplete() {
    let (_root, orch) = row_fixture().await;
    let queued = insert_request(&orch, "accepted", "").await;
    cancel_check_request(
        &orch,
        &orch.db.local,
        &row(&orch, &queued).await,
        "operator",
        CancelCause::OperatorRetracted,
    )
    .await
    .unwrap();
    let settled = row(&orch, &queued).await;
    assert_eq!(settled.state, "cancelled");
    cancel_check_request(
        &orch,
        &orch.db.local,
        &settled,
        "operator",
        CancelCause::OperatorRetracted,
    )
    .await
    .unwrap_err();

    let running = insert_request(
        &orch,
        "running",
        "executor='bginf-sp2',request_id='fleet-running'",
    )
    .await;
    cancel_check_request(
        &orch,
        &orch.db.local,
        &row(&orch, &running).await,
        "operator",
        CancelCause::OperatorRetracted,
    )
    .await
    .unwrap();
    let settled = row(&orch, &running).await;
    assert_eq!(settled.state, "cancelled");
}
#[tokio::test]
async fn a_named_lane_is_cancelled_before_fleet_registration() {
    let (_root, orch) = row_fixture().await;
    let id = insert_request(&orch, "queued", "request_id='not-yet-registered'").await;
    let stop = Arc::new(PlacementStop::default());
    let driver = cairn_common::task::spawn(std::future::pending::<()>());
    DRIVERS.lock().unwrap().insert(
        id.clone(),
        RequestDriver {
            abort: driver.abort_handle(),
            stop: stop.clone(),
        },
    );

    let queued = row(&orch, &id).await;
    let result = cancel_check_request(
        &orch,
        &orch.db.local,
        &queued,
        "operator",
        CancelCause::Superseded,
    )
    .await;
    forget_driver_for_test(&id);
    result.unwrap();

    assert!(stop.is_stopped());
    assert_eq!(stop.cause(), CancelCause::Superseded);
    let settled = row(&orch, &id).await;
    assert_eq!(settled.state, "cancelled");
    assert!(settled.observation_id.is_none());
}

#[tokio::test]
async fn a_driver_snapshot_cannot_settle_over_a_durable_cancel() {
    let (_root, orch) = row_fixture().await;
    let id = insert_request(&orch, "queued", "observation_id='source'").await;
    let queued = row(&orch, &id).await;
    orch.db
        .local
        .execute(
            "UPDATE check_requests SET cancel_requested_by='operator' WHERE id=?1",
            (id.clone(),),
        )
        .await
        .unwrap();
    let outcome = cairn_checks::outcome::CheckOutcome::base_compile_held(
        "rust-tests".into(),
        "base compile held".into(),
    );
    let result = cairn_checks::run::result::manual_configured_check_result(
        "rust-tests",
        "proj",
        "commit".into(),
        "tree".into(),
        "input".into(),
        None,
        outcome,
    );
    assert!(result.no_verdict.is_some());
    settle(
        &orch,
        &orch.db.local,
        &queued,
        CheckRequestAnswer::Complete {
            result: Box::new(result),
        },
    )
    .await;
    let cancelling = row(&orch, &id).await;
    assert!(cancelling.is_open());
    cancel_check_request(
        &orch,
        &orch.db.local,
        &cancelling,
        "operator",
        CancelCause::OperatorRetracted,
    )
    .await
    .unwrap();
    let settled = row(&orch, &id).await;
    assert_eq!(settled.state, "cancelled");
    assert!(settled.observation_id.is_none());
    assert_eq!(
        orch.db
            .local
            .query_opt_text(
                "SELECT id FROM check_result_observations WHERE id='source'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
        Some("source")
    );
}

#[tokio::test]
async fn an_operator_stop_cancels_its_requesters_queued_request() {
    let (_root, orch) = row_fixture().await;
    seed_waiting_node(&orch).await;
    let id = insert_request(&orch, "queued", "cadence='requested'").await;
    let settle_spawned = || async {
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    };

    let _ = cairn_core::internal::orchestrator::lifecycle::stop_session_internal(
        &orch,
        "j-run",
        cairn_core::internal::orchestrator::lifecycle::StopReason::OperatorStop,
    );
    settle_spawned().await;
    let stopped = row(&orch, &id).await;
    assert_eq!(stopped.state, "cancelled");
    assert!(
        stopped
            .evidence
            .as_deref()
            .is_some_and(|evidence| evidence.contains("the stop of its requester")),
        "{:?}",
        stopped.evidence
    );
}

#[tokio::test]
async fn a_request_the_fleet_cancelled_settles_cancelled() {
    let (_root, orch) = row_fixture().await;
    let id = insert_request(&orch, "queued", "cadence='requested'").await;
    let outcome = cairn_checks::run::unrun::record_cancelled_check(
        "j",
        "rust-tests",
        cairn_fleet::execution_lifetime::CancelCause::JobStopped,
    );
    assert!(
        !outcome.output_tail.contains("runs again"),
        "{}",
        outcome.output_tail
    );
    let result = cairn_checks::run::result::manual_configured_check_result(
        "rust-tests",
        "proj",
        "commit".into(),
        "tree".into(),
        "input".into(),
        None,
        outcome,
    );
    settle(
        &orch,
        &orch.db.local,
        &row(&orch, &id).await,
        CheckRequestAnswer::Complete {
            result: Box::new(result),
        },
    )
    .await;
    let settled = row(&orch, &id).await;
    assert_eq!(settled.state, "cancelled");
    assert_eq!(
        settled.evidence.as_deref(),
        Some("cancelled by Cairn (job stopped) before placement; no verdict")
    );
}

#[tokio::test]
async fn a_request_recorded_before_a_restart_takes_its_observation_and_runs_nothing() {
    let (_root, orch) = row_fixture().await;
    let id = insert_request(
        &orch,
        "running",
        "observation_id='source',commit_sha='source-commit',tree_hash='source-tree',input_hash='input',disposition='fresh'",
    )
    .await;
    put_payload(&orch.db.local, &id, "context", RECOVERY_CONTEXT).await;
    let mut settled = subscribe_settlements();
    rearm_at_boot(&orch).await;
    let _ = tokio::time::timeout(std::time::Duration::from_secs(5), settled.changed()).await;
    let current = row(&orch, &id).await;
    assert_eq!(current.state, "recorded");
    assert_eq!(current.observation_id.as_deref(), Some("source"));
    assert!(current.request_id.is_none(), "nothing was submitted");
    assert!(!driving(&id));
}
#[tokio::test]
async fn a_request_settles_exactly_once() {
    let (_root, orch) = row_fixture().await;
    let id = insert_request(&orch, "queued", "").await;
    let first = row(&orch, &id).await;
    settle(
        &orch,
        &orch.db.local,
        &first,
        CheckRequestAnswer::Failed {
            error: "first".into(),
        },
    )
    .await;
    settle(
        &orch,
        &orch.db.local,
        &first,
        CheckRequestAnswer::Lost {
            evidence: "second".into(),
        },
    )
    .await;
    let current = row(&orch, &id).await;
    assert_eq!(current.state, "failed");
    assert_eq!(current.evidence.as_deref(), Some("first"));
}
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SessionAct {
    Edit,
    Interrupt,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum LaneAt {
    Offered,
    Granted,
}

#[test]
#[serial_test::serial(jj)]
fn an_edit_or_an_interrupt_leaves_a_request_to_its_verdict() {
    for act in [SessionAct::Edit, SessionAct::Interrupt] {
        for at in [LaneAt::Offered, LaneAt::Granted] {
            request_survives_session_act(act, at);
        }
    }
}
fn request_survives_session_act(act: SessionAct, at: LaneAt) {
    use cairn_common::executor_protocol::ExecutorMessage;
    use cairn_core::execution::checks::requests::testing::{commit, passed_batch};
    use cairn_core_base::jj::tests::{init_project, jj_bin};
    let Some(bin) = jj_bin() else {
        return;
    };
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let repo = project.path().to_path_buf();
    init_project(&repo);
    commit(
        &repo,
        &[(
            ".cairn/config.yaml",
            "checks:\n  unit:\n    command: echo ok\n    when: review\n",
        )],
        "declare unit",
    );
    cairn_core::stack_headroom::within_budget(
        "check request across a session act",
        move || async move {
            let config_dir = home.path().to_path_buf();
            let local = Arc::new(
                cairn_core_base::storage::LocalDb::open_migrated_for_test(
                    config_dir.join("checks.db"),
                )
                .await
                .unwrap(),
            );
            local
            .execute_script(format!(
                "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('ws','w',1,1);
                 INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
                   VALUES('p','ws','P','proj','{}','main',1,1);
                 INSERT INTO jobs(id,project_id,branch,status,created_at,updated_at)
                   VALUES('j','p','agent/requester','running',1,1);",
                repo.to_string_lossy()
            ))
            .await
            .unwrap();
            cairn_core::projects::library_trust::trust_for_test(&local, "p").await;
            let search = Arc::new(
                cairn_core_base::storage::SearchIndex::open_or_create(config_dir.join("search"))
                    .unwrap(),
            );
            let orch = crate::execution::armed(
                Orchestrator::builder(
                    Arc::new(cairn_core_base::db::DbState::new(local.clone(), search)),
                    Arc::new(
                        cairn_core_base::services::testing::TestServicesBuilder::new().build(),
                    ),
                    config_dir.clone(),
                    cairn_core::surface_testing::surface_ports(),
                )
                .fixture_compute_budgets()
                .jj_binary_path(bin.clone())
                .build(),
            );
            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            let generation = orch.fleet.attach_announced_executor(sender);
            seed_waiting_node(&orch).await;
            let filed = file_check_request(&orch, spec("unit", Some("main")))
                .await
                .unwrap();
            let entry_id = tokio::time::timeout(std::time::Duration::from_secs(60), async {
                loop {
                    if let Some(ExecutorMessage::Offer { entry_id, .. }) = machine.recv().await {
                        return entry_id;
                    }
                }
            })
            .await
            .expect("the request is offered to a machine");
            macro_rules! claim {
                () => {{
                    orch.fleet.handle_executor_message(
                        cairn_config::fleet::COLOCATED_EXECUTOR_ID,
                        generation,
                        ExecutorMessage::Claim {
                            entry_id: entry_id.clone(),
                        },
                    );
                    tokio::time::timeout(std::time::Duration::from_secs(30), async {
                        loop {
                            if let Some(ExecutorMessage::Granted {
                                request,
                                batch: Some(batch),
                                ..
                            }) = machine.recv().await
                            {
                                return (request, batch);
                            }
                        }
                    })
                    .await
                    .expect("the claimed lane is granted")
                }};
            }
            let mut granted = None;
            if at == LaneAt::Granted {
                granted = Some(claim!());
            }

            let _ = match act {
                SessionAct::Edit => {
                    cairn_core::internal::orchestrator::lifecycle::stop_session_with_confirmed_call_settlement(
                        &orch, "j-run", None,
                    )
                }
                SessionAct::Interrupt => cairn_core::internal::orchestrator::lifecycle::stop_session_internal(
                    &orch,
                    "j-run",
                    cairn_core::internal::orchestrator::lifecycle::StopReason::Message,
                ),
            };
            let mut cancels = Vec::new();
            while let Ok(Some(frame)) =
                tokio::time::timeout(std::time::Duration::from_millis(500), machine.recv()).await
            {
                if let ExecutorMessage::Cancel { request_id, .. } = frame {
                    cancels.push(request_id);
                }
            }
            assert_eq!(
                cancels,
                Vec::<String>::new(),
                "{act:?} {at:?}: the lane was cancelled"
            );
            let open = load_request(&local, "p", &filed.id).await.unwrap().unwrap();
            assert!(
                open.is_open(),
                "{act:?} {at:?}: settled {:?}",
                open.evidence
            );
            assert_eq!(open.cancel_requested_by, None, "{act:?} {at:?}");

            let (request, batch) = match granted {
                Some(granted) => granted,
                None => claim!(),
            };
            orch.fleet.handle_executor_message(
                cairn_config::fleet::COLOCATED_EXECUTOR_ID,
                generation,
                ExecutorMessage::Result {
                    request_id: request.request_id.clone(),
                    attempt_id: request.attempt_id.clone(),
                    outcome: passed_batch(&request, &batch.items[0].header, generation),
                },
            );
            tokio::time::timeout(std::time::Duration::from_secs(60), async {
                while driving(&filed.id) {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("the request's driver returns");
            let recorded = load_request(&local, "p", &filed.id).await.unwrap().unwrap();
            assert_eq!(
                recorded.state, "recorded",
                "{act:?} {at:?}: {:?}",
                recorded.evidence
            );
            assert!(
                recorded.observation_id.is_some(),
                "{act:?} {at:?}: its observation"
            );
            assert_eq!(
                local
                    .query_one(
                        "SELECT COUNT(*) FROM check_result_observations WHERE check_name='unit'",
                        (),
                        |row| row.i64(0)
                    )
                    .await
                    .unwrap(),
                1,
                "{act:?} {at:?}: recorded once"
            );
            assert_eq!(
                settle_notices(&orch).await.len(),
                1,
                "{act:?} {at:?}: the requester hears once"
            );
        },
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_placement_stop_that_beats_the_withdrawal_retires_the_run_with_its_cause() {
    filed_request_restart_before_grant_for(
        cairn_checks::run::batch::CheckConsumer::Write,
        RunnerEnd::PlacementStopFirst,
    );
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum RunnerEnd {
    Crash,
    Stop,
    StopWhileGranted,
    StopAfterCancel,
    PlacementStopFirst,
}

#[test]
#[serial_test::serial(jj)]
fn a_filed_request_places_one_lane_and_survives_a_restart_before_its_grant() {
    use cairn_checks::run::batch::CheckConsumer::{Requested, Write};
    for (consumer, end) in [
        (Requested, RunnerEnd::Crash),
        (Write, RunnerEnd::Crash),
        (Requested, RunnerEnd::Stop),
        (Write, RunnerEnd::Stop),
        (Requested, RunnerEnd::StopWhileGranted),
        (Write, RunnerEnd::StopWhileGranted),
        (Requested, RunnerEnd::StopAfterCancel),
        (Write, RunnerEnd::StopAfterCancel),
    ] {
        filed_request_restart_before_grant_for(consumer, end);
    }
}
fn filed_request_restart_before_grant_for(
    consumer: cairn_checks::run::batch::CheckConsumer,
    end: RunnerEnd,
) {
    use cairn_common::executor_protocol::ExecutorMessage;
    use cairn_core::execution::checks::requests::testing::{commit, passed_batch};
    use cairn_core_base::jj::tests::{init_project, jj_bin};
    let Some(bin) = jj_bin() else {
        return;
    };
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let repo = project.path().to_path_buf();
    init_project(&repo);
    commit(
        &repo,
        &[(
            ".cairn/config.yaml",
            if consumer == cairn_checks::run::batch::CheckConsumer::Requested {
                "checks:\n  unit:\n    command: echo ok\n    when: main\n    mainCadence: {platforms: [linux], notify: testing, minInterval: 2h}\n"
            } else {
                "checks:\n  unit:\n    command: echo ok\n    when: review\n"
            },
        )],
        "declare unit",
    );
    let previous = cairn_core_base::jj::tests::git_stdout(&repo, &["rev-parse", "HEAD"]);
    if consumer == cairn_checks::run::batch::CheckConsumer::Requested {
        commit(&repo, &[("new.txt", "new head")], "advance main");
    }
    cairn_core::stack_headroom::within_budget("check request end to end", move || async move {
        let config_dir = home.path().to_path_buf();
        let local = Arc::new(
            cairn_core_base::storage::LocalDb::open_migrated_for_test(config_dir.join("checks.db"))
                .await
                .unwrap(),
        );
        local
            .execute_script(format!(
                "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('ws','w',1,1);
                 INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
                   VALUES('p','ws','P','proj','{}','main',1,1);
                 INSERT INTO jobs(id,project_id,branch,status,created_at,updated_at)
                   VALUES('j','p','agent/requester','running',1,1);",
                repo.to_string_lossy()
            ))
            .await
            .unwrap();
        cairn_core::projects::library_trust::trust_for_test(&local, "p").await;
        let runner = |search: &str| {
            let search = Arc::new(
                cairn_core_base::storage::SearchIndex::open_or_create(config_dir.join(search))
                    .unwrap(),
            );
            crate::execution::armed(
                Orchestrator::builder(
                    Arc::new(cairn_core_base::db::DbState::new(local.clone(), search)),
                    Arc::new(
                        cairn_core_base::services::testing::TestServicesBuilder::new().build(),
                    ),
                    config_dir.clone(),
                    cairn_core::surface_testing::surface_ports(),
                )
                .fixture_compute_budgets()
                .jj_binary_path(bin.clone())
                .build(),
            )
        };

        if consumer == cairn_checks::run::batch::CheckConsumer::Requested {
            let now = chrono::Utc::now().timestamp_millis();
            local
                .execute_script(format!(
                    "INSERT INTO check_result_observations
                 (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
                  exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,
                  duration_ms,job_id,cadence,output_tail,verdict_platform,selection)
                 VALUES('previous-pass','p','{previous}','tree','unit','inputs','env',
                        0,'passed',1,0,1,1,{now},5,'main:p','main','','linux','full');"
                ))
                .await
                .unwrap();
        }
        let first = runner("search-1");
        let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
        let first_generation = first.fleet.attach_announced_executor(sender);
        seed_waiting_node(&first).await;
        let filed = if consumer == cairn_checks::run::batch::CheckConsumer::Requested {
            file_check_request(&first, spec("unit", Some("main")))
                .await
                .unwrap()
        } else {
            let contract =
                cairn_core::execution::checks::manual::resolve_manual_check_contract_snapshot(
                    &first,
                    SUBJECT_JOB,
                    "unit",
                    accepted_revision(&first, SUBJECT_JOB, Some("main"))
                        .await
                        .unwrap()
                        .0,
                    None,
                    None,
                    RequestedSelection::Related,
                )
                .await
                .unwrap();
            let producer = cairn_checks::run::batch::CheckProducer::new(
                cairn_checks::run::batch::CheckConsumer::Write,
                "never-granted-wave",
            );
            let mut item = cairn_checks::run::snapshot::manual_check_batch_item(
                "unit",
                &contract.context.input_hash,
                &contract.configured_check,
                &contract.placement,
                &contract.plan,
                contract.timeout_ms,
                cairn_core::execution::cache::InfraScopes::head_only(
                    SUBJECT_JOB,
                    &contract.context.commit_sha,
                ),
                Default::default(),
            );
            item.recording_plan = Some(cairn_checks::run::batch::CheckAdoptionRecordingPlan::new(
                &contract.plan,
                &contract.sealed_coordinate,
                SUBJECT_JOB,
                "never-granted-write",
                &[],
                &producer,
            ));
            let planned = cairn_checks::run::batch::PlannedCheckRequest {
                producer,
                project_id: "p".into(),
                repository: contract.repository_path.clone(),
                store_dir: cairn_core_base::jj::project_store_dir(
                    &first.config_dir,
                    std::path::Path::new(&contract.repository_path),
                ),
                sealed_commit: contract.context.commit_sha.clone(),
                requesting_job_id: SUBJECT_JOB.into(),
                owner: cairn_common::executor_protocol::CellOwnerRef {
                    project_id: "p".into(),
                    project_key: Some("proj".into()),
                    issue_number: Some(7),
                    job_id: Some(SUBJECT_JOB.into()),
                    execution_seq: Some(1),
                    node_kind: Some("builder".into()),
                },
                priority: cairn_common::wire_vocabulary::CellPriority::WriteCheck,
                env: Vec::new(),
                item,
                run_context: None,
                status_board: None,
                on_complete: None,
                seat: cairn_fleet::seat::CheckSeat::Ordinary,
                publication: None,
            };
            file_check_request(
                &first,
                CheckRequestInput::Planned {
                    key: "never-granted-write".into(),
                    request: Box::new(planned),
                    phase: WriteLanePhase::Verifier,
                },
            )
            .await
            .unwrap()
        };
        let mut offers = 0;
        let offered = tokio::time::timeout(std::time::Duration::from_secs(60), async {
            loop {
                if let Some(ExecutorMessage::Offer { entry_id, .. }) = machine.recv().await {
                    offers += 1;
                    return entry_id;
                }
            }
        })
        .await
        .expect("the request is offered to a machine");
        while let Ok(Some(frame)) =
            tokio::time::timeout(std::time::Duration::from_millis(500), machine.recv()).await
        {
            if matches!(frame, ExecutorMessage::Offer { .. }) {
                offers += 1;
            }
        }
        assert_eq!(offers, 1, "one request, one lane offered");
        let count = |sql: &'static str| {
            let local = local.clone();
            async move {
                local
                    .query_opt(sql, (), |row| row.i64(0))
                    .await
                    .unwrap()
                    .unwrap()
            }
        };
        assert_eq!(count("SELECT COUNT(*) FROM run_batch_detached").await, 0);
        assert_eq!(count("SELECT COUNT(*) FROM agent_waits").await, 0);
        let queued = load_request(&local, "p", &filed.id).await.unwrap().unwrap();
        assert_eq!(queued.state, "queued");
        assert!(queued.request_id.is_some(), "the lane it was submitted as");
        assert!(queued.commit_sha.is_some());

        if end == RunnerEnd::PlacementStopFirst {
            first.fleet.handle_executor_message(
                cairn_config::fleet::COLOCATED_EXECUTOR_ID,
                first_generation,
                ExecutorMessage::Claim { entry_id: offered },
            );
            tokio::time::timeout(std::time::Duration::from_secs(30), async {
                let mut granted = None;
                loop {
                    match machine.recv().await.expect("the machine stays attached") {
                        ExecutorMessage::Granted { request, .. } => {
                            assert_eq!(Some(&request.request_id), queued.request_id.as_ref());
                            granted = Some((request.request_id, request.attempt_id));
                            request_placement_stop(&filed.id)
                                .expect("the request is driven")
                                .stop_because(CancelCause::Superseded);
                        }
                        ExecutorMessage::Cancel {
                            request_id,
                            attempt_id,
                        } => {
                            let run = (request_id, attempt_id);
                            assert_eq!(granted.as_ref(), Some(&run));
                            assert_eq!(
                                first.fleet.cancel_causes.lock().unwrap().take(&run),
                                Some(CancelCause::Superseded),
                                "nothing but the placement stop has cancelled this run"
                            );
                            return;
                        }
                        _ => {}
                    }
                }
            })
            .await
            .expect("the stopped request's run is cancelled on its machine");
            forget_driver_for_test(&filed.id);
            return;
        }
        if end == RunnerEnd::StopWhileGranted {
            first.fleet.handle_executor_message(
                cairn_config::fleet::COLOCATED_EXECUTOR_ID,
                first_generation,
                ExecutorMessage::Claim { entry_id: offered },
            );
            tokio::time::timeout(std::time::Duration::from_secs(30), async {
                while !matches!(machine.recv().await, Some(ExecutorMessage::Granted { .. })) {}
            })
            .await
            .expect("the claimed lane is granted");
        }
        if end == RunnerEnd::StopAfterCancel {
            local
                .execute(
                    "UPDATE check_requests SET cancel_requested_by='operator' WHERE id=?1",
                    (filed.id.clone(),),
                )
                .await
                .unwrap();
        }
        if end != RunnerEnd::Crash {
            first.fleet.begin_runner_shutdown();
            tokio::time::timeout(std::time::Duration::from_secs(30), async {
                while driving(&filed.id) {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("the driver returns when its runner stops");
            let cut = load_request(&local, "p", &filed.id).await.unwrap().unwrap();
            if end == RunnerEnd::StopAfterCancel {
                assert_eq!(
                    cut.state, "cancelled",
                    "{consumer:?}: a cancel made before the stop settles in the stopping runner"
                );
                if consumer == cairn_checks::run::batch::CheckConsumer::Requested {
                    assert_eq!(
                        settle_notices(&first).await.len(),
                        1,
                        "the cancel is announced once"
                    );
                }
                return;
            }
            assert!(
                cut.is_open(),
                "{consumer:?} {end:?}: the stop settled the request {}: {:?}",
                cut.state,
                cut.outcome_json
            );
            assert!(cut.outcome_json.is_none(), "no answer was stored");
            assert_eq!(
                settle_notices(&first).await,
                Vec::<String>::new(),
                "{consumer:?} {end:?}: the requester hears nothing at the stop"
            );
            assert_eq!(cut.commit_sha, queued.commit_sha);
        }

        forget_driver_for_test(&filed.id);
        drop(machine);
        let second = runner("search-2");
        let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
        let generation = second.fleet.attach_announced_executor(sender);
        let fleet = second.fleet.clone();
        let executor = cairn_common::task::spawn(async move {
            let entry_id = loop {
                match machine.recv().await {
                    Some(ExecutorMessage::Offer { entry_id, .. }) => break entry_id,
                    Some(_) => continue,
                    None => panic!("the re-driven request is offered again"),
                }
            };
            fleet.handle_executor_message(
                cairn_config::fleet::COLOCATED_EXECUTOR_ID,
                generation,
                ExecutorMessage::Claim { entry_id },
            );
            let (request, batch) = loop {
                match machine.recv().await {
                    Some(ExecutorMessage::Granted {
                        request,
                        batch: Some(batch),
                        ..
                    }) => break (request, batch),
                    Some(_) => continue,
                    None => panic!("the claimed request is granted"),
                }
            };
            let outcome = passed_batch(&request, &batch.items[0].header, generation);
            fleet.handle_executor_message(
                cairn_config::fleet::COLOCATED_EXECUTOR_ID,
                generation,
                ExecutorMessage::Result {
                    request_id: request.request_id.clone(),
                    attempt_id: request.attempt_id.clone(),
                    outcome,
                },
            );
        });
        rearm_at_boot(&second).await;
        tokio::time::timeout(std::time::Duration::from_secs(120), async {
            loop {
                let mut settled = subscribe_settlements();
                let row = load_request(&local, "p", &filed.id).await.unwrap().unwrap();
                if !row.is_open() {
                    return;
                }
                let _ =
                    tokio::time::timeout(std::time::Duration::from_millis(500), settled.changed())
                        .await;
            }
        })
        .await
        .expect("the re-driven request settles");
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while driving(&filed.id) {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the re-driven request's driver returns");
        let recorded = load_request(&local, "p", &filed.id).await.unwrap().unwrap();
        assert_eq!(recorded.state, "recorded", "{:?}", recorded.evidence);
        executor.await.unwrap();
        assert_eq!(recorded.commit_sha, queued.commit_sha, "the same commit");
        let observation = recorded.observation_id.clone().expect("its observation");
        assert_eq!(
            count("SELECT COUNT(*) FROM check_result_observations WHERE check_name='unit' AND id <> 'previous-pass'").await,
            1,
            "recorded once"
        );
        assert!(!observation.is_empty());
        assert_eq!(count("SELECT COUNT(*) FROM run_batch_detached").await, 0);
        if consumer == cairn_checks::run::batch::CheckConsumer::Requested {
            assert_eq!(
                settle_notices(&second).await.len(),
                1,
                "{end:?}: the requester hears once, when the re-driven request settles"
            );
        }
    });
}
#[tokio::test]
async fn resolution_cancels_completed_producers_queued_requests_idempotently() {
    use cairn_core::issues::status::SettlementOutcome;
    use cairn_core::transitions::Resolution;

    let (_root, orch) = row_fixture().await;
    orch.db
        .local
        .execute("UPDATE jobs SET status='completed' WHERE id='j'", ())
        .await
        .unwrap();
    let queued = insert_request(&orch, "queued", "").await;
    let unrelated = insert_request(&orch, "queued", "requester_job_id='x'").await;
    let jobs = vec!["j".to_string(), "j".to_string()];
    let report = settle_requests_for_resolution(&orch, &orch.db.local, &jobs, Resolution::Merged)
        .await
        .unwrap();
    assert_eq!(report.len(), 1);
    assert_eq!(report[0].uri, row(&orch, &queued).await.uri("proj"));
    assert_eq!(report[0].outcome, SettlementOutcome::Cancelled);
    let cancelled = row(&orch, &queued).await;
    assert_eq!(cancelled.state, "cancelled");
    assert!(cancelled
        .cancel_requested_by
        .as_deref()
        .unwrap()
        .contains("merge"));
    let other = row(&orch, &unrelated).await;
    assert_eq!(other.state, "queued");
    assert_eq!(other.cancel_requested_by, None);
    assert!(
        settle_requests_for_resolution(&orch, &orch.db.local, &jobs, Resolution::Merged)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(row(&orch, &queued).await, cancelled);
    assert_eq!(row(&orch, &unrelated).await, other);
}
#[tokio::test]
async fn resolution_withdraws_only_uncaptured_requests_targeting_the_child() {
    use cairn_core::transitions::Resolution;

    let Some(jj) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = branch_fixture_with(
        &jj,
        |repo| {
            commit(repo, &[("main-only.rs", "new base\n")], "advance main");
        },
        "",
    )
    .await;
    let orch = &fixture.orch;
    let db = &orch.db.local;
    db.execute_script(
        "INSERT INTO threads(id,project_id,name,created_at,updated_at)
             VALUES('request-thread','p','requester',1,1);
         INSERT INTO jobs(id,project_id,thread_id,status,created_at,updated_at)
             VALUES('request-job','p','request-thread','running',1,1);
         INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
             VALUES('request-run','p','request-job','running',1,1);
         UPDATE issues SET parent_thread_id='request-thread' WHERE id='i';",
    )
    .await
    .unwrap();
    let tips = fixture.tips().await;
    let request = |suite, revision| {
        let mut request = spec(suite, Some(revision));
        request.requester_ref = "cairn://p/proj/t/requester".into();
        request.requester_job_id = Some("request-job".into());
        request
    };
    let node = request("node-target", NODE_URI);
    let branch = request("branch-target", AGENT_BRANCH);
    let mut addressed = request("addressed-target", NODE_URI);
    addressed.revision = None;
    let addressed_before = accept(db, &addressed, "addressed-target", &Coordinate::Unresolved)
        .await
        .unwrap();
    let exact = request("exact-target", fixture.agent.as_str());
    let granted = request("granted-target", NODE_URI);
    let node_before = accept(db, &node, "node-target", &Coordinate::Unresolved)
        .await
        .unwrap();
    let branch_before = accept(db, &branch, "branch-target", &Coordinate::Unresolved)
        .await
        .unwrap();
    let exact_before = accept(
        db,
        &exact,
        "exact-target",
        &Coordinate::Commit(fixture.agent.clone()),
    )
    .await
    .unwrap();
    let granted_before = accept(db, &granted, "granted-target", &Coordinate::Unresolved)
        .await
        .unwrap();
    db.execute(
        "UPDATE check_requests SET state='granted' WHERE id=?1",
        (granted_before.id.clone(),),
    )
    .await
    .unwrap();
    cairn_core::internal::orchestrator::wakes::hand_settle_wake_to(
        orch,
        "request-job",
        &request_uri("proj", node_before.number),
    )
    .await
    .unwrap();

    cairn_core::issues::crud::resolve_recording(
        db,
        &*orch.services.clock,
        "i",
        Resolution::Merged,
        None,
        "test",
    )
    .await
    .unwrap();
    let open_count = || async {
        db.query_opt(
            "SELECT open_check_requests FROM jobs WHERE id=?1",
            ("request-job",),
            |row| row.i64(0),
        )
        .await
        .unwrap()
    };
    assert_eq!(open_count().await, Some(2));
    let node_after = accept(db, &node, "node-target", &Coordinate::Unresolved)
        .await
        .unwrap();
    assert_ne!(node_after.id, node_before.id);

    for _ in 0..2 {
        cairn_core::execution::teardown::settle_issue_resources(orch, db, "i", Resolution::Merged)
            .await;
    }

    assert_eq!(open_count().await, Some(3));
    for id in [&node_before.id, &branch_before.id, &addressed_before.id] {
        let withdrawn = row(orch, id).await;
        assert_eq!(withdrawn.state, "cancelled");
        assert!(withdrawn.evidence.unwrap().contains("proj/7 merged"));
        assert!(withdrawn.request_id.is_none());
    }
    assert_eq!(row(orch, &node_after.id).await.state, "accepted");
    assert_eq!(
        row(orch, &exact_before.id).await.commit_sha.as_deref(),
        Some(fixture.agent.as_str())
    );
    assert_eq!(row(orch, &exact_before.id).await.state, "accepted");
    assert_eq!(row(orch, &granted_before.id).await.state, "granted");
    let notices = settle_notices(orch).await;
    assert_eq!(
        notices
            .iter()
            .filter(|notice| notice.contains("node-target"))
            .count(),
        1
    );
    assert!(notices
        .iter()
        .any(|notice| notice.contains("node-target") && notice.contains("proj/7 merged")));
    assert_eq!(fixture.tips().await, tips);
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum FiledTarget {
    Node,
    Branch,
    ChildChecks,
    ExactCommit,
}

#[test]
#[serial_test::serial(jj)]
fn resolution_withdraws_a_submitted_unclaimed_request_naming_the_child() {
    submitted_request_across_resolution(FiledTarget::Node, LaneAt::Offered);
    submitted_request_across_resolution(FiledTarget::Branch, LaneAt::Offered);
}

#[test]
#[serial_test::serial(jj)]
fn resolution_withdraws_a_submitted_unclaimed_request_filed_on_the_childs_checks() {
    submitted_request_across_resolution(FiledTarget::ChildChecks, LaneAt::Offered);
}

#[test]
#[serial_test::serial(jj)]
fn resolution_leaves_a_submitted_unclaimed_exact_commit_request_to_its_verdict() {
    submitted_request_across_resolution(FiledTarget::ExactCommit, LaneAt::Offered);
}

#[test]
#[serial_test::serial(jj)]
fn a_claim_that_beats_resolution_keeps_the_childs_request_to_its_verdict() {
    submitted_request_across_resolution(FiledTarget::Node, LaneAt::Granted);
    submitted_request_across_resolution(FiledTarget::ChildChecks, LaneAt::Granted);
}

fn submitted_request_across_resolution(target: FiledTarget, at: LaneAt) {
    use cairn_common::executor_protocol::ExecutorMessage;
    use cairn_core::transitions::Resolution;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    cairn_core::stack_headroom::within_budget(
        "resolve the target of a submitted check request",
        move || async move {
            let case = format!("{target:?} {at:?}");
            let os = std::env::consts::OS;
            let other = if os == "linux" { "macos" } else { "linux" };
            let fixture = branch_fixture_from(
                &bin,
                |repo| declare_suites(repo, os, other),
                |repo| {
                    commit(repo, &[("base.rs", "base\n")], "advance main");
                },
                "INSERT INTO threads(id,project_id,name,created_at,updated_at)
                   VALUES('request-thread','p','requester',1,1);
                 INSERT INTO jobs(id,project_id,thread_id,status,created_at,updated_at)
                   VALUES('request-job','p','request-thread','running',1,1);
                 INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
                   VALUES('request-run','p','request-job','running',1,1);
                 UPDATE issues SET parent_thread_id='request-thread' WHERE id='i';",
            )
            .await;
            let orch = &fixture.orch;
            let db = &orch.db.local;
            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            let generation = orch.fleet.attach_announced_executor(sender);
            let open_count = || async {
                db.query_one(
                    "SELECT open_check_requests FROM jobs WHERE id='request-job'",
                    (),
                    |row| row.i64(0),
                )
                .await
                .unwrap()
            };
            macro_rules! offered {
                ($id:expr) => {
                    match tokio::time::timeout(std::time::Duration::from_secs(60), async {
                        loop {
                            if let ExecutorMessage::Offer { entry_id, .. } =
                                machine.recv().await.unwrap()
                            {
                                break entry_id;
                            }
                        }
                    })
                    .await
                    {
                        Ok(entry_id) => entry_id,
                        Err(_) => panic!(
                            "{case}: the request was never offered: {:?}",
                            row(orch, $id).await
                        ),
                    }
                };
            }
            macro_rules! queued {
                ($id:expr) => {
                    tokio::time::timeout(std::time::Duration::from_secs(30), async {
                        loop {
                            let current = row(orch, $id).await;
                            assert!(current.is_open(), "{case}: {current:?}");
                            if current.state == "queued" && current.request_id.is_some() {
                                break current;
                            }
                            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                        }
                    })
                    .await
                    .expect("the submitted request records its lane")
                };
            }
            macro_rules! claim {
                ($entry_id:expr) => {
                    orch.fleet.handle_executor_message(
                        cairn_config::fleet::COLOCATED_EXECUTOR_ID,
                        generation,
                        ExecutorMessage::Claim {
                            entry_id: $entry_id.clone(),
                        },
                    )
                };
            }
            macro_rules! granted {
                () => {
                    tokio::time::timeout(std::time::Duration::from_secs(30), async {
                        loop {
                            if let ExecutorMessage::Granted {
                                request,
                                batch: Some(batch),
                                ..
                            } = machine.recv().await.unwrap()
                            {
                                break (request, batch);
                            }
                        }
                    })
                    .await
                    .expect("the claimed lane is granted")
                };
            }

            let filing = || {
                let revision = match target {
                    FiledTarget::Node => Some(NODE_URI),
                    FiledTarget::Branch => Some(AGENT_BRANCH),
                    FiledTarget::ChildChecks => None,
                    FiledTarget::ExactCommit => Some(fixture.agent.as_str()),
                };
                let mut filing = spec("unit", revision);
                filing.requester_ref = "cairn://p/proj/t/requester".into();
                filing.requester_job_id = Some("request-job".into());
                filing
            };
            let filed = file_check_request(orch, filing()).await.unwrap();
            let entry_id = offered!(&filed.id);
            let submitted = queued!(&filed.id);
            assert!(submitted.commit_sha.is_some(), "{case}: captured");
            assert_eq!(submitted.executor, None, "{case}: unplaced");
            assert_eq!(open_count().await, 1, "{case}");

            let mut lane = None;
            if at == LaneAt::Granted {
                claim!(entry_id);
                lane = Some(granted!());
                tokio::time::timeout(std::time::Duration::from_secs(30), async {
                    while row(orch, &filed.id).await.state == "queued" {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("the grant reaches the request's row");
                // WHY: Progress is written behind the grant, so resolution can read a claimed lane as queued.
                db.execute(
                    "UPDATE check_requests SET state='queued',executor=NULL WHERE id=?1",
                    (filed.id.clone(),),
                )
                .await
                .unwrap();
            }
            if target == FiledTarget::Branch {
                // WHY: Check progress reports `running` before any machine takes the lane.
                db.execute(
                    "UPDATE check_requests SET state='running',executor=NULL WHERE id=?1",
                    (filed.id.clone(),),
                )
                .await
                .unwrap();
            }
            let tips = fixture.tips().await;

            cairn_core::issues::crud::resolve_recording(
                db,
                &*orch.services.clock,
                "i",
                Resolution::Merged,
                None,
                "test",
            )
            .await
            .unwrap();
            for _ in 0..2 {
                cairn_core::execution::teardown::settle_issue_resources(
                    orch,
                    db,
                    "i",
                    Resolution::Merged,
                )
                .await;
            }

            if target != FiledTarget::ExactCommit && at == LaneAt::Offered {
                tokio::time::timeout(std::time::Duration::from_secs(10), async {
                    while row(orch, &filed.id).await.is_open() || driving(&filed.id) {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("{case}: the unclaimed request was not withdrawn"));
                let withdrawn = row(orch, &filed.id).await;
                assert_eq!(withdrawn.state, "cancelled", "{case}");
                assert!(withdrawn.observation_id.is_none(), "{case}");
                let evidence = withdrawn.evidence.unwrap();
                assert!(evidence.contains("proj/7 merged"), "{case}: {evidence}");
                assert_eq!(open_count().await, 0, "{case}");

                claim!(entry_id);
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    loop {
                        match machine.recv().await.unwrap() {
                            ExecutorMessage::Lost { entry_id: lost } if lost == entry_id => break,
                            ExecutorMessage::Granted { .. } => {
                                panic!("{case}: the withdrawn offer was granted")
                            }
                            _ => {}
                        }
                    }
                })
                .await
                .expect("the stale claim is rejected");

                let refiled = file_check_request(orch, filing()).await.unwrap();
                assert!(!refiled.joined, "{case}");
                offered!(&refiled.id);
                queued!(&refiled.id);
                cairn_core::execution::teardown::settle_issue_resources(
                    orch,
                    db,
                    "i",
                    Resolution::Merged,
                )
                .await;
                let kept = row(orch, &refiled.id).await;
                assert!(kept.is_open(), "{case}: {:?}", kept.evidence);
                assert_eq!(kept.cancel_requested_by, None, "{case}");
                assert_eq!(open_count().await, 1, "{case}");
                forget_driver_for_test(&refiled.id);
            } else {
                while let Ok(Some(frame)) =
                    tokio::time::timeout(std::time::Duration::from_millis(500), machine.recv())
                        .await
                {
                    assert!(
                        !matches!(
                            frame,
                            ExecutorMessage::Cancel { .. } | ExecutorMessage::Lost { .. }
                        ),
                        "{case}: resolution took the lane back"
                    );
                }
                let kept = row(orch, &filed.id).await;
                assert!(kept.is_open(), "{case}: {:?}", kept.evidence);
                assert_eq!(kept.cancel_requested_by, None, "{case}");
                assert_eq!(open_count().await, 1, "{case}");
                assert!(settle_notices(orch).await.is_empty(), "{case}");

                let (request, batch) = match lane {
                    Some(lane) => lane,
                    None => {
                        claim!(entry_id);
                        granted!()
                    }
                };
                orch.fleet.handle_executor_message(
                    cairn_config::fleet::COLOCATED_EXECUTOR_ID,
                    generation,
                    ExecutorMessage::Result {
                        request_id: request.request_id.clone(),
                        attempt_id: request.attempt_id.clone(),
                        outcome: passed_batch(&request, &batch.items[0].header, generation),
                    },
                );
                tokio::time::timeout(std::time::Duration::from_secs(60), async {
                    while driving(&filed.id) {
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                })
                .await
                .expect("the request's driver returns");
                let recorded = row(orch, &filed.id).await;
                assert_eq!(
                    recorded.state, "recorded",
                    "{case}: {:?}",
                    recorded.evidence
                );
                assert!(recorded.observation_id.is_some(), "{case}");
                assert_eq!(open_count().await, 0, "{case}");
            }

            let notices = settle_notices(orch).await;
            assert_eq!(notices.len(), 1, "{case}: {notices:?}");
            assert!(notices[0].contains(&filed.uri), "{case}: {}", notices[0]);
            assert_eq!(
                notices[0].contains("proj/7 merged"),
                target != FiledTarget::ExactCommit && at == LaneAt::Offered,
                "{case}: {}",
                notices[0]
            );
            assert_eq!(
                fixture.tips().await,
                tips,
                "{case}: the branches stayed put"
            );
        },
    );
}

#[tokio::test]
async fn resolution_cancels_a_request_without_waiting_for_its_driver() {
    use cairn_core::issues::status::SettlementOutcome;
    use cairn_core::transitions::Resolution;

    let (_root, orch) = row_fixture().await;
    let id = insert_request(&orch, "running", "request_id='resolution-lane'").await;
    let driver = cairn_common::task::spawn(std::future::pending::<()>());
    DRIVERS.lock().unwrap().insert(
        id.clone(),
        RequestDriver {
            abort: driver.abort_handle(),
            stop: Arc::new(PlacementStop::default()),
        },
    );
    let jobs = vec!["j".to_string()];
    let report =
        settle_requests_for_resolution(&orch, &orch.db.local, &jobs, Resolution::Closed).await;
    forget_driver_for_test(&id);
    let report = report.unwrap();
    assert_eq!(report.len(), 1);
    assert_eq!(report[0].outcome, SettlementOutcome::Cancelled);
    assert_eq!(row(&orch, &id).await.state, "cancelled");
}
#[tokio::test]
async fn requested_checks_keep_the_running_machine_link_and_slot() {
    let (_root, orch) = row_fixture().await;
    let id = insert_request(&orch, "running", "").await;
    let diagnostic = "running on [fedora](cairn://executors/fedora), slot-43 since 09:01:00Z";
    record_progress(
        &orch.db.local,
        &id,
        &ManualCheckProgressUpdate {
            state: "running".into(),
            diagnostic: diagnostic.into(),
            executor: Some("fedora".into()),
            since_unix_ms: Some(1),
            request_id: Some("fleet-request".into()),
            held_by: None,
        },
    )
    .await
    .unwrap();
    let current = row(&orch, &id).await;
    assert_eq!(standing(&current), diagnostic);
}
#[tokio::test]
async fn issue_resolution_only_selects_handoff_and_carried_requests() {
    let db = cairn_core_base::storage::migrated_test_db("cadence-cancellation.db").await;
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('p','w','P','proj','/unused',1,1);
         INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
           VALUES('i','p',7,'I','active','active','none',1,1);
         INSERT INTO jobs(id,project_id,issue_id,status,created_at,updated_at)
           VALUES('j','p','i','running',1,1);",
    )
    .await
    .unwrap();
    for cadence in ["requested", "write", "main_cadence", "handoff", "carried"] {
        let mut request = spec("smoke", Some("commit"));
        request.cadence = Some(cadence);
        request.requester_ref = "misleading:write".into();
        accept(&db, &request, "smoke", &Coordinate::Commit("commit".into()))
            .await
            .unwrap();
    }
    let mut cadences: Vec<_> = open_cadence_requests_of_issue(&db, "i")
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.cadence.unwrap())
        .collect();
    cadences.sort();
    assert_eq!(cadences, ["carried", "handoff"]);
}

async fn seed_waiting_node(orch: &Orchestrator) {
    orch.db
        .local
        .execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',7,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             UPDATE jobs SET issue_id='i',execution_id='e',node_name='builder',uri_segment='builder' WHERE id='j';
             INSERT INTO runs(id,project_id,job_id,issue_id,created_at,updated_at) VALUES('j-run','p','j','i',1,1);",
        )
        .await
        .unwrap();
}

async fn wait_on_requests(
    orch: &Orchestrator,
    uri: &str,
    ids: &[String],
    armed_ago_ms: i64,
    patience: std::time::Duration,
) -> Option<serde_json::Value> {
    use cairn_core::runs::durable_suspend::{Condition, Record};
    let record = Record {
        id: "wait-1".into(),
        job_id: "j".into(),
        run_id: "j-run".into(),
        session_id: "s".into(),
        turn_id: "t".into(),
        tool_use_id: "tool".into(),
        condition: Condition::CheckRequests {
            uri: uri.into(),
            project_id: "p".into(),
            ids: ids.to_vec(),
        },
        deadline: None,
        created: now_ms() - armed_ago_ms,
    };
    let answer = tokio::time::timeout(
        patience,
        cairn_core::runs::owned_wait::trigger(orch.clone(), orch.db.local.clone(), record),
    )
    .await
    .ok()?;
    Some(serde_json::from_str(&answer.unwrap()).unwrap())
}

async fn settle_wakes_told(orch: &Orchestrator) -> i64 {
    orch.db
        .local
        .query_one(
            "SELECT COUNT(*) FROM messages WHERE content LIKE '[Check request settled]%'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn an_unplaced_request_resumes_its_waiter_and_its_verdict_still_wakes_it_once() {
    use cairn_core::execution::checks::requests::answered::NOT_PLACED_BOUND_MS;
    let (_root, orch) = row_fixture().await;
    seed_waiting_node(&orch).await;
    let id = insert_request(
        &orch,
        "queued",
        "held_by='placement of request r1 (attempt a1): declined by bgsrv-ub (full: 3 cells running), fedora (low disk); not offered to bgsrv-win (wrong platform)',
         held_count=827, held_at_ms=1, queued_at_ms=1",
    )
    .await;
    let uri = row(&orch, &id).await.uri("proj");
    let ids = [id.clone()];
    let past_the_bound = NOT_PLACED_BOUND_MS + 1_000;
    let patience = std::time::Duration::from_secs(10);

    let told = wait_on_requests(&orch, &uri, &ids, past_the_bound, patience)
        .await
        .expect("a wait past the bound on an unplaced request answers");
    assert_eq!(told["outcome"], "not_placed", "{told}");
    let unplaced = &told["unplaced"][0];
    assert_eq!(unplaced["uri"], uri.as_str(), "{told}");
    assert_eq!(unplaced["refusals"], 827, "{told}");
    assert_eq!(
        unplaced["reasons"],
        serde_json::json!([
            "declined by bgsrv-ub (full: 3 cells running), fedora (low disk)",
            "not offered to bgsrv-win (wrong platform)"
        ]),
        "{told}"
    );
    let next = told["next"].as_str().unwrap();
    assert!(
        next.contains("still queued") && next.contains("wake"),
        "{next}"
    );
    assert!(
        next.contains(&format!("target:\"{uri}\"")) && next.contains("cancel"),
        "{next}"
    );
    assert_eq!(
        row(&orch, &id).await.state,
        "queued",
        "nothing was withdrawn"
    );

    assert!(
        wait_on_requests(
            &orch,
            &uri,
            &ids,
            0,
            std::time::Duration::from_millis(1_500)
        )
        .await
        .is_none(),
        "a fresh wait gets the whole bound before it is told again"
    );
    orch.db
        .local
        .execute(
            "UPDATE check_requests SET held_by='declined by bgsrv-ub2 (host pressure: cpu 97%)', held_count=828 WHERE id=?1",
            (id.clone(),),
        )
        .await
        .unwrap();
    let again = wait_on_requests(&orch, &uri, &ids, past_the_bound, patience)
        .await
        .expect("a second wait past its bound answers again");
    assert_eq!(again["outcome"], "not_placed", "{again}");
    assert_eq!(again["unplaced"][0]["refusals"], 828, "{again}");
    assert_eq!(
        again["unplaced"][0]["reasons"],
        serde_json::json!(["declined by bgsrv-ub2 (host pressure: cpu 97%)"]),
        "fresh reasons, from the record as it stands now: {again}"
    );

    let settled = CheckRequestAnswer::Failed {
        error: "done".into(),
    };
    settle(
        &orch,
        &orch.db.local,
        &row(&orch, &id).await,
        settled.clone(),
    )
    .await;
    assert_eq!(
        settle_wakes_told(&orch).await,
        1,
        "the verdict wakes the waiter"
    );
    settle(&orch, &orch.db.local, &row(&orch, &id).await, settled).await;
    assert_eq!(settle_wakes_told(&orch).await, 1, "and only once");
}

#[tokio::test]
async fn a_running_request_never_resumes_its_waiter_early() {
    use cairn_core::execution::checks::requests::answered::NOT_PLACED_BOUND_MS;
    let (_root, orch) = row_fixture().await;
    seed_waiting_node(&orch).await;
    let id = insert_request(&orch, "running", "executor='bgsrv-ub', held_count=3").await;
    let uri = row(&orch, &id).await.uri("proj");
    assert!(wait_on_requests(
        &orch,
        &uri,
        &[id],
        10 * NOT_PLACED_BOUND_MS,
        std::time::Duration::from_millis(1_500)
    )
    .await
    .is_none());
    assert_eq!(settle_wakes_told(&orch).await, 0);
}

async fn settle_notices(orch: &Orchestrator) -> Vec<String> {
    orch.db
        .local
        .query_all(
            "SELECT content FROM messages WHERE content LIKE '[Check request settled]%'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
}

async fn seed_watching_node(orch: &Orchestrator) {
    orch.db
        .local
        .execute_script(
            "UPDATE jobs SET issue_id='i',execution_id='e',node_name='reviewer',uri_segment='reviewer' WHERE id='x';
             INSERT INTO runs(id,project_id,job_id,issue_id,created_at,updated_at) VALUES('x-run','p','x','i',1,1);",
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn a_requester_that_ends_its_turn_is_woken_once_with_the_outcome() {
    let (_root, orch) = row_fixture().await;
    seed_waiting_node(&orch).await;
    let filing = spec("rust-tests", None);
    let key = open_key(&filing, "rust-tests", &Coordinate::Unresolved);
    let id = insert_request(
        &orch,
        "running",
        &format!("open_key='{key}', cadence='requested'"),
    )
    .await;
    put_payload(&orch.db.local, &id, "context", RECOVERY_CONTEXT).await;
    let filed = file_check_request(&orch, filing).await.unwrap();
    assert_eq!(filed.id, id, "joined, so no driver races the test");
    let armed = orch
        .db
        .local
        .query_opt_text(
            "SELECT created_by FROM wake_subscriptions WHERE job_id='j' AND source_ref=?1 AND one_shot=1",
            (filed.uri.clone(),),
        )
        .await
        .unwrap();
    assert_eq!(
        armed.as_deref(),
        Some("system"),
        "filing armed the requester"
    );

    cairn_core::execution::cache::attach_manual_check_observation(
        &orch.db.local,
        "p",
        &id,
        "source",
        "evaluated-commit",
        "evaluated-tree",
        "input",
        "fresh",
    )
    .await
    .unwrap();
    let open = row(&orch, &id).await;
    let recorded = request_answer(&orch, orch.db.local.clone(), &open)
        .await
        .unwrap();
    settle(&orch, &orch.db.local, &open, recorded.clone()).await;
    let notices = settle_notices(&orch).await;
    assert_eq!(notices.len(), 1, "{notices:?}");
    let notice = &notices[0];
    for expected in [
        "`rust-tests`",
        "at `evaluated-co`",
        "\u{2014} passed:",
        "Tests: 9 passed, 0 failed, 0 skipped.",
        "Observation: cairn://p/proj/check-observations/1.",
        filed.uri.as_str(),
    ] {
        assert!(
            notice.contains(expected),
            "{expected} missing from {notice}"
        );
    }

    settle(&orch, &orch.db.local, &open, recorded).await;
    delivery::announce_cut_off_settlements(&orch).await;
    cairn_core::internal::orchestrator::wakes::hand_settle_wake_to(&orch, "j", &filed.uri)
        .await
        .unwrap();
    delivery::announce_cut_off_settlements(&orch).await;
    assert_eq!(settle_notices(&orch).await.len(), 1, "told once");
}

#[tokio::test]
async fn a_parked_requester_is_answered_by_its_wait_and_a_subscriber_by_the_notice() {
    let (_root, orch) = row_fixture().await;
    seed_waiting_node(&orch).await;
    seed_watching_node(&orch).await;
    let id = insert_request(
        &orch,
        "queued",
        "cadence='requested', held_count=2, held_by='declined by bgsrv-ub (full: 3 cells running)'",
    )
    .await;
    let uri = row(&orch, &id).await.uri("proj");
    cairn_core::internal::orchestrator::wakes::hand_settle_wake_to(&orch, "j", &uri)
        .await
        .unwrap();
    let condition = serde_json::json!({
        "kind": "check_requests", "uri": uri, "project_id": "p", "ids": [id],
    })
    .to_string();
    orch.db
        .local
        .execute_script(
            "INSERT INTO sessions(id,job_id,status,sequence,created_at,updated_at) VALUES('s','j','open',1,1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
               VALUES('t','s','j-run','j',1,'yielded','initial',1,1,1);",
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind)
             VALUES('w','j','j-run','s','t','tool',?1,'pending',1,'check_requests')",
            (condition,),
        )
        .await
        .unwrap();
    let request = request_at(&orch, &uri).await.unwrap().unwrap();
    assert_eq!(
        watch_request(&orch, "x", "agent", &request).await.unwrap(),
        RequestWatch::Armed
    );

    let cancelled = CheckRequestAnswer::Cancelled {
        reason: "cancelled by operator before placement; no verdict".into(),
    };
    settle(
        &orch,
        &orch.db.local,
        &row(&orch, &id).await,
        cancelled.clone(),
    )
    .await;
    let notices = settle_notices(&orch).await;
    assert_eq!(notices.len(), 1, "the subscriber alone: {notices:?}");
    assert!(
        notices[0].contains("cancelled, no verdict"),
        "{}",
        notices[0]
    );
    for expected in [
        "No machine had taken it: 2 refusals.",
        "Nothing runs it again unless it is filed again.",
    ] {
        assert!(notices[0].contains(expected), "{}", notices[0]);
    }
    for absent in ["bgsrv-ub", "runs again the next time"] {
        assert!(!notices[0].contains(absent), "{}", notices[0]);
    }
    let requester_wakes = orch
        .db
        .local
        .query_one(
            "SELECT COUNT(*) FROM wake_subscriptions WHERE job_id='j' AND source_ref=?1",
            (uri.clone(),),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(requester_wakes, 0, "the wait took the requester's wake");
    settle(&orch, &orch.db.local, &row(&orch, &id).await, cancelled).await;
    assert_eq!(settle_notices(&orch).await.len(), 1, "and only once");
}

#[tokio::test]
async fn a_subscription_to_a_settled_request_fires_at_once() {
    let (_root, orch) = row_fixture().await;
    seed_waiting_node(&orch).await;
    seed_watching_node(&orch).await;
    let id = insert_request(&orch, "failed", "evidence='runner refused'").await;
    put_payload(&orch.db.local, &id, "outcome", RUNNER_REFUSED).await;
    let uri = row(&orch, &id).await.uri("proj");
    let request = request_at(&orch, &uri).await.unwrap().unwrap();
    assert_eq!(
        watch_request(&orch, "x", "agent", &request).await.unwrap(),
        RequestWatch::AlreadySettled
    );
    let notices = settle_notices(&orch).await;
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(
        notices[0].contains("no verdict: failed without a verdict: runner refused"),
        "{}",
        notices[0]
    );

    let missing = request_at(&orch, "cairn://p/proj/check-requests/999")
        .await
        .err()
        .expect("no such request");
    assert!(
        missing.contains("no check request 999 in proj"),
        "{missing}"
    );
    assert!(request_at(&orch, "cairn://p/proj/7/1/builder/checks")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn an_ending_requester_leaves_no_settle_wake_behind() {
    use cairn_core::transitions::Resolution;
    let (_root, orch) = row_fixture().await;
    seed_waiting_node(&orch).await;
    let armed = |uri: String| {
        let orch = orch.clone();
        async move {
            orch.db
                .local
                .query_one(
                    "SELECT COUNT(*) FROM wake_subscriptions WHERE job_id='j' AND source_ref=?1",
                    (uri,),
                    |row| row.i64(0),
                )
                .await
                .unwrap()
        }
    };

    let merged = insert_request(&orch, "queued", "cadence='requested'").await;
    let merged_uri = row(&orch, &merged).await.uri("proj");
    cairn_core::internal::orchestrator::wakes::hand_settle_wake_to(&orch, "j", &merged_uri)
        .await
        .unwrap();
    orch.db
        .local
        .execute("UPDATE issues SET status='merged' WHERE id='i'", ())
        .await
        .unwrap();
    settle_requests_for_resolution(&orch, &orch.db.local, &["j".into()], Resolution::Merged)
        .await
        .unwrap();
    assert_eq!(row(&orch, &merged).await.state, "cancelled");
    assert_eq!(armed(merged_uri).await, 0, "the merge took the wake back");

    let stopped = insert_request(&orch, "queued", "cadence='requested'").await;
    let stopped_uri = row(&orch, &stopped).await.uri("proj");
    cairn_core::internal::orchestrator::wakes::hand_settle_wake_to(&orch, "j", &stopped_uri)
        .await
        .unwrap();
    cancel_requests_of_stopped_job(&orch, "j").await;
    assert_eq!(row(&orch, &stopped).await.state, "cancelled");
    assert_eq!(armed(stopped_uri).await, 0, "the stop took the wake back");
    assert!(settle_notices(&orch).await.is_empty(), "nothing was told");
}

#[test]
#[serial_test::serial(jj)]
fn exact_and_managed_requests_never_share_a_different_input_hash() {
    use cairn_common::executor_protocol::ExecutorMessage;
    use cairn_core::execution::checks::requests::testing::commit;
    use cairn_core_base::jj::tests::{git, init_project, jj_bin};
    let Some(bin) = jj_bin() else {
        return;
    };
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let repo = project.path().to_path_buf();
    init_project(&repo);
    let main = commit(
        &repo,
        &[(
            ".cairn/config.yaml",
            "checks:\n  unit:\n    command: echo {changedFiles}\n    fullCommand: echo all\n    when: review\n",
        )],
        "declare unit",
    );
    git(&repo, &["checkout", "-q", "-b", "agent/requester"]);
    let head = commit(&repo, &[("shared.rs", "change")], "change");
    git(&repo, &["checkout", "-q", "main"]);
    cairn_core::stack_headroom::within_budget(
        "check request against the record",
        move || async move {
            let config_dir = home.path().to_path_buf();
            let local = Arc::new(
                cairn_core_base::storage::LocalDb::open_migrated_for_test(
                    config_dir.join("checks.db"),
                )
                .await
                .unwrap(),
            );
            local
            .execute_script(format!(
                "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('ws','w',1,1);
                 INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
                   VALUES('p','ws','P','proj','{}','main',1,1);
                 INSERT INTO jobs(id,project_id,branch,status,created_at,updated_at)
                   VALUES('j','p','agent/requester','running',1,1);",
                repo.to_string_lossy(),
            ))
            .await
            .unwrap();
            cairn_core::projects::library_trust::trust_for_test(&local, "p").await;
            let search = Arc::new(
                cairn_core_base::storage::SearchIndex::open_or_create(config_dir.join("search"))
                    .unwrap(),
            );
            let orch = crate::execution::armed(
                Orchestrator::builder(
                    Arc::new(cairn_core_base::db::DbState::new(local.clone(), search)),
                    Arc::new(
                        cairn_core_base::services::testing::TestServicesBuilder::new().build(),
                    ),
                    config_dir.clone(),
                    cairn_core::surface_testing::surface_ports(),
                )
                .fixture_compute_budgets()
                .jj_binary_path(bin.clone())
                .build(),
            );
            let exact =
                cairn_core::execution::checks::manual::resolve_manual_check_contract_snapshot(
                    &orch,
                    "j",
                    "unit",
                    cairn_core::execution::checks::manual::classify_manual_check_revision(
                        &orch, "j", &head,
                    )
                    .await
                    .unwrap(),
                    None,
                    None,
                    RequestedSelection::Related,
                )
                .await
                .unwrap();
            let input_hash = &exact.context.input_hash;
            local
            .execute_script(format!(
                "INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                     environment_fingerprint,exit_code,verdict,failure_kind,complete,reusable,parser_version,
                     result_schema_version,ran_at,duration_ms,cadence,output_tail,verdict_platform,selection)
                   VALUES('turn-end-red','p','{head}','tree','unit','{input_hash}','env',1,'failed',
                     NULL,1,1,1,1,1000,10,'review','unit failed','{}','filtered');",
                cairn_core::execution::check_identity::gating_platform(),
            ))
            .await
            .unwrap();
            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            orch.fleet.attach_announced_executor(sender);
            let mut request = spec("unit", Some("agent/requester"));
            request.selection = RequestedSelection::Full;
            let filed = file_check_request(&orch, request).await.unwrap();
            {
                tokio::time::timeout(std::time::Duration::from_secs(120), async {
                    loop {
                        if let Some(ExecutorMessage::Offer { .. }) = machine.recv().await {
                            return;
                        }
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("the managed request runs the suite afresh"));
                let open = load_request(&local, "p", &filed.id).await.unwrap().unwrap();
                assert!(open.is_open(), "{:?}", open.evidence);
                assert!(open.observation_id.is_none());
                {
                    let (hash, context) = local
                        .query_one(
                            format!(
                                "SELECT input_hash, {} FROM check_requests WHERE id=?1",
                                cairn_db::storage::check_request_payloads::context_base(
                                    "check_requests"
                                )
                            ),
                            (filed.id.clone(),),
                            |row| Ok((row.text(0)?, row.text(1)?)),
                        )
                        .await
                        .unwrap();
                    assert_ne!(hash, exact.context.input_hash);
                    assert!(exact.capture.unwrap().base_commit.is_none());
                    let context: serde_json::Value = serde_json::from_str(&context).unwrap();
                    assert_eq!(
                        context["capture"]["baseCommit"].as_str(),
                        Some(main.as_str())
                    );
                    assert_eq!(open.commit_sha.as_deref(), Some(head.as_str()));

                    let mut exact_request = spec("unit", Some(&head));
                    exact_request.retry = true;
                    let exact_filed = file_check_request(&orch, exact_request).await.unwrap();
                    assert!(!exact_filed.joined);
                    assert_ne!(exact_filed.id, filed.id);
                    let queued_identity = |id: String| {
                        let local = local.clone();
                        async move {
                            tokio::time::timeout(std::time::Duration::from_secs(30), async {
                            loop {
                                let row = local.query_one(
                                    "SELECT input_hash,publication_id,observation_id FROM check_requests WHERE id=?1",
                                    (id.clone(),),
                                    |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
                                ).await.unwrap();
                                assert!(row.2.is_none());
                                if let (Some(hash), Some(publication)) = (row.0, row.1) {
                                    return (hash, publication);
                                }
                                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                            }
                        }).await.expect("the overlapping request registers a publication")
                        }
                    };
                    let (exact_identity, managed_identity) = tokio::join!(
                        queued_identity(exact_filed.id.clone()),
                        queued_identity(filed.id.clone())
                    );
                    assert_eq!(exact_identity.0, exact.context.input_hash);
                    assert_eq!(managed_identity.0, hash);
                    assert_ne!(exact_identity.1, managed_identity.1);

                    cairn_core::execution::cache::attach_manual_check_observation(
                        &local,
                        "p",
                        &exact_filed.id,
                        "turn-end-red",
                        &head,
                        &exact.context.tree_hash,
                        &exact_identity.0,
                        "recorded",
                    )
                    .await
                    .unwrap();
                    let exact_row = row(&orch, &exact_filed.id).await;
                    let exact_answer = request_answer(&orch, local.clone(), &exact_row)
                        .await
                        .unwrap();
                    assert!(
                        matches!(&exact_answer, CheckRequestAnswer::Complete { result }
                    if result.observation_id.as_deref() == Some("turn-end-red"))
                    );
                    assert!(!settle_row(&orch, &local, &open, exact_answer.clone()).await);
                    let managed_row = row(&orch, &filed.id).await;
                    assert!(managed_row.is_open());
                    conclude(&orch, &local, &filed.id, managed_row, exact_answer.clone()).await;
                    let managed_row = row(&orch, &filed.id).await;
                    assert!(!managed_row.is_open());
                    assert!(managed_row.observation_id.is_none());
                    assert!(managed_row.evidence.unwrap().contains("did not match"));
                    settle(&orch, &local, &exact_row, exact_answer).await;
                    assert_eq!(row(&orch, &exact_filed.id).await.state, "recorded");
                }
            }
        },
    );
}

#[test]
#[serial_test::serial(jj)]
fn newer_own_head_filing_withdraws_an_unclaimed_offer() {
    use cairn_common::executor_protocol::ExecutorMessage;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    cairn_core::stack_headroom::within_budget(
        "supersede a queued check request",
        move || async move {
            let os = std::env::consts::OS;
            let other = if os == "linux" { "macos" } else { "linux" };
            let fixture = behind_base_fixture_with_platforms(&bin, os, other).await;
            let orch = &fixture.orch;
            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            let generation = orch.fleet.attach_announced_executor(sender);

            let old = file_check_request(orch, spec("unit", None)).await.unwrap();
            let (entry_id, queued) =
                tokio::time::timeout(std::time::Duration::from_secs(60), async {
                    let entry = loop {
                        if let ExecutorMessage::Offer { entry_id, .. } =
                            machine.recv().await.unwrap()
                        {
                            break entry_id;
                        }
                    };
                    loop {
                        let queued = row(orch, &old.id).await;
                        assert!(queued.is_open(), "{queued:?}");
                        if queued.state == "queued" && queued.request_id.is_some() {
                            break (entry, queued);
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("an unclaimed offer and durable queued progress");
            assert_eq!(queued.filing_sha.as_deref(), Some(fixture.agent.as_str()));
            let judged = queued.commit_sha.unwrap();
            assert_ne!(judged, fixture.agent, "the check carried the head");

            orch.db
                .local
                .execute(
                    "UPDATE check_requests SET state='accepted',request_id=NULL WHERE id=?1",
                    (old.id.clone(),),
                )
                .await
                .unwrap();

            let next = file_check_request(orch, spec("unit", None)).await.unwrap();
            assert_eq!(next.replacements.len(), 1);
            assert_eq!(next.replacements[0].uri, old.uri);
            assert_eq!(next.replacements[0].filing_sha, fixture.agent);
            let joined = file_check_request(orch, spec("unit", None)).await.unwrap();
            assert!(joined.joined);
            assert_eq!(joined.uri, next.uri);
            assert!(joined.replacements.is_empty());

            let cancelled = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                let mut settlements = subscribe_settlements();
                loop {
                    let current = row(orch, &old.id).await;
                    if !current.is_open() {
                        break request_answer(orch, orch.db.local.clone(), &current)
                            .await
                            .unwrap();
                    }
                    settlements.changed().await.unwrap();
                }
            })
            .await
            .unwrap();
            assert!(matches!(cancelled, CheckRequestAnswer::Cancelled { reason }
            if reason.contains(&next.uri)));
            assert_eq!(
                orch.db
                    .local
                    .query_opt(
                        "SELECT open_check_requests FROM jobs WHERE id=?1",
                        (SUBJECT_JOB,),
                        |row| row.i64(0),
                    )
                    .await
                    .unwrap(),
                Some(1)
            );

            orch.fleet.handle_executor_message(
                cairn_config::fleet::COLOCATED_EXECUTOR_ID,
                generation,
                ExecutorMessage::Claim {
                    entry_id: entry_id.clone(),
                },
            );
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    match machine.recv().await.unwrap() {
                        ExecutorMessage::Lost { entry_id: lost } if lost == entry_id => break,
                        ExecutorMessage::Granted { .. } => panic!("the obsolete offer was granted"),
                        _ => {}
                    }
                }
            })
            .await
            .expect("the stale claim is rejected");
            forget_driver_for_test(&next.id);
        },
    );
}

#[tokio::test]
async fn a_durable_queued_replacement_settles_without_redriving_after_restart() {
    let (_root, orch) = row_fixture().await;
    let reason = "superseded by cairn://p/proj/check-requests/99 before placement; no verdict";
    let id = insert_request(
        &orch,
        "queued",
        &format!("request_id='retired-fleet-id',queued_replacement_reason='{reason}'"),
    )
    .await;
    rearm(&orch, &orch.db.local, row(&orch, &id).await).await;
    let settled = row(&orch, &id).await;
    assert_eq!(settled.state, "cancelled");
    assert_eq!(settled.evidence.as_deref(), Some(reason));
    assert!(settled.observation_id.is_none());
    assert!(!driving(&id));
}

#[tokio::test]
async fn a_retried_check_replays_the_original_name_authority() {
    let (_root, orch) = row_fixture().await;
    let db = &orch.db.local;
    let check = serde_yaml::from_str("command: echo ok\nverdictPlatforms: [linux]").unwrap();
    let mut request = spec("unit", None);
    request.retry = true;
    for source in [
        CheckSelectorSource::Inherited,
        CheckSelectorSource::Explicit,
    ] {
        request.placement = Some(
            CheckPlacementOverride::new(
                ExecutorSelector {
                    name: Some("h100-burst".into()),
                    ..Default::default()
                },
                source,
            )
            .unwrap(),
        );
        let accepted = accept(db, &request, "unit", &Coordinate::Unresolved)
            .await
            .unwrap();
        let restored = row(&orch, &accepted.id).await;
        assert!(restored.retry);
        let placement = cairn_core::execution::check_placement::resolve_check_placement(
            "unit",
            &check,
            restored.placement().as_ref(),
            |_| Some("linux".into()),
        )
        .unwrap();
        assert_eq!(
            placement.explicit_executor_name(),
            (source == CheckSelectorSource::Explicit).then_some("h100-burst")
        );
        assert_eq!(placement.verdict_platforms, ["linux"]);
    }
}

#[tokio::test]
async fn replacement_intent_is_scoped_to_earlier_own_head_requests() {
    let (_root, orch) = row_fixture().await;
    let db = &orch.db.local;
    let same = spec("unit", None);
    let old_sha = "a".repeat(40);
    let new_sha = "b".repeat(40);
    let old = Coordinate::FiledAt(old_sha.clone());
    let new = Coordinate::FiledAt(new_sha);
    let mut retry = same.clone();
    retry.retry = true;
    let mut full = same.clone();
    full.selection = RequestedSelection::Full;
    let mut branch = same.clone();
    branch.revision = Some("main".into());
    let mut exact = same.clone();
    exact.revision = Some(old_sha.clone());
    let mut another_requester = same.clone();
    another_requester.requester_job_id = Some("x".into());
    let mut another_subject = same.clone();
    another_subject.subject_job_id = "x".into();
    let another_suite = spec("other", None);

    let mut expected = Vec::new();
    for (spec, coordinate, replaces) in [
        (&retry, &old, true),
        (&full, &old, true),
        (&branch, &Coordinate::Unresolved, false),
        (&exact, &Coordinate::Commit(old_sha), false),
        (&another_requester, &old, false),
        (&another_subject, &old, false),
        (&another_suite, &old, false),
        (&same, &new, false),
    ] {
        let accepted = accept(db, spec, &spec.suite, coordinate).await.unwrap();
        db.execute(
            "UPDATE check_requests SET state='queued',request_id=id WHERE id=?1",
            (accepted.id.clone(),),
        )
        .await
        .unwrap();
        if replaces {
            expected.push(accepted.id);
        }
    }
    let successor = accept(db, &retry, "unit", &new).await.unwrap();
    let candidates = db
        .query_all(
            "SELECT id FROM check_requests WHERE replacement_candidate_for=?1 ORDER BY number",
            (successor.id.clone(),),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(candidates, expected);
    let older_join = accept(db, &retry, "unit", &old).await.unwrap();
    assert!(older_join.joined);
    let retained = db
        .query_all(
            "SELECT id FROM check_requests WHERE replacement_candidate_for=?1 ORDER BY number",
            (successor.id,),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(retained, expected);
}

#[tokio::test]
async fn ordinary_demand_joining_a_paced_request_makes_it_ordinary() {
    let (_root, orch) = row_fixture().await;
    let paced_origin = |id: String| {
        let orch = orch.clone();
        async move {
            orch.db
                .local
                .query_one(
                    "SELECT paced_origin FROM check_requests WHERE id=?1",
                    (id,),
                    |row| row.i64(0),
                )
                .await
                .unwrap()
        }
    };
    let db = orch.db.local.clone();
    let head = Coordinate::Commit("head-a".into());
    let mut paced = spec("rust-tests", None);
    paced.paced_origin = true;
    let filed = accept(&db, &paced, "rust-tests", &head).await.unwrap();
    assert_eq!(paced_origin(filed.id.clone()).await, 1);
    let joined = accept(&db, &spec("rust-tests", None), "rust-tests", &head)
        .await
        .unwrap();
    assert!(joined.joined && joined.id == filed.id);
    assert_eq!(
        paced_origin(filed.id.clone()).await,
        0,
        "ordinary demand wins"
    );
    let again = accept(&db, &paced, "rust-tests", &head).await.unwrap();
    assert!(again.joined && again.id == filed.id);
    assert_eq!(
        paced_origin(filed.id).await,
        0,
        "paced never demotes ordinary"
    );
}

#[tokio::test]
async fn check_request_drive_futures_stay_small() {
    use cairn_core::stack_headroom::assert_state;

    // WHY: Linux debug state, measured: 3,920 drive_fresh, 736 filing,
    // 1,760 file_requested, 7,784 manual run (24,288 / 9,952 / 9,240 / 21,592 uncut).
    const DRIVE_FRESH_STATE: usize = 4096;
    const FILE_STATE: usize = 768;
    const FILE_REQUESTED_STATE: usize = 1856;
    const MANUAL_STATE: usize = 8192;
    let (_root, orch) = row_fixture().await;
    let db = orch.db.local.clone();
    assert_state(
        "drive_fresh",
        DRIVE_FRESH_STATE,
        &drive_fresh(&orch, db, "size-only", None, &PlacementStop::default()),
    );
    assert_state(
        "file_check_request",
        FILE_STATE,
        &file_check_request(&orch, spec("unit", None)),
    );
    assert_state(
        "file_requested",
        FILE_REQUESTED_STATE,
        &file_requested_without_caller(&orch, spec("unit", None), "unit".to_string()),
    );
    let progress: cairn_checks::run::result::ManualCheckProgress = Arc::new(|_| {});
    assert_state(
        "run_manual_configured_check_with_progress",
        MANUAL_STATE,
        &cairn_core::execution::checks::manual::run_manual_configured_check_with_progress(
            &orch,
            SUBJECT_JOB,
            cairn_core::execution::checks::manual::ManualCheckRequest {
                check_name: "unit",
                revision: ManualCheckRevision::OwnHead,
                placement: None,
                retry: false,
                selection: RequestedSelection::Related,
                check_request: None,
                seat: cairn_core::execution::checks::manual::ManualSeat::Chosen(
                    cairn_fleet::seat::CheckSeat::Ordinary,
                ),
            },
            progress,
        ),
    );
}

#[tokio::test]
async fn requested_cache_provenance_survives_exact_commit_redrive() {
    use cairn_common::executor_protocol::ProjectCacheScope;
    use cairn_common::identity::PrincipalRef;
    use cairn_core_base::jj::testing::git;
    use cairn_core_base::jj::tests::jj_bin;

    let Some(bin) = jj_bin() else { return };
    let fixture = branch_fixture_with(&bin, |repo| {
        declare_suites(repo, "linux", "macos");
        let path = repo.join(".cairn/config.yaml");
        let mut yaml = std::fs::read_to_string(&path).unwrap();
        yaml.push_str("caches:\n  deps:\n    mode: cow\n    path: deps\n    key: [shared.rs]\n    populate: mkdir deps\n");
        std::fs::write(path, yaml).unwrap();
        git(repo, &["commit", "-qam", "declare cache"]);
    }, "").await;
    let orch = &fixture.orch;
    let (revision, coordinate) = accepted_revision(orch, SUBJECT_JOB, Some("main"))
        .await
        .unwrap();
    let ManualCheckRevision::Captured(captured) = revision else {
        panic!("expected an exact base capture");
    };
    let db = &orch.db.local;
    let filing = spec("unit", Some("main"));
    let legacy = accept(db, &filing, "unit", &coordinate).await.unwrap();
    let authenticated = accept_filed_by_operator(
        db,
        &filing,
        "unit",
        &coordinate,
        "filing-device",
        Some(cairn_core::execution::checks::manual::capture_of(&captured)),
    )
    .await
    .unwrap();
    assert_ne!(legacy.id, authenticated.id);

    for (accepted, authenticated) in [(legacy, false), (authenticated, true)] {
        let stored = row(orch, &accepted.id).await;
        let raw = revision_for_redrive(orch, &stored, SUBJECT_JOB)
            .await
            .unwrap();
        let result = cairn_core::execution::checks::manual::resolve_manual_check_contract_snapshot(
            orch,
            SUBJECT_JOB,
            "unit",
            raw,
            None,
            Some(accepted.number),
            RequestedSelection::Related,
        )
        .await;
        if authenticated {
            let contract = result.unwrap();
            let descriptor = contract.project_caches.unwrap();
            assert_eq!(descriptor.revision, fixture.main);
            assert_eq!(
                descriptor.principal,
                PrincipalRef::Machine {
                    device_id: "filing-device".into()
                }
            );
            assert_eq!(descriptor.caches[0].producer, ProjectCacheScope::Base);
        } else {
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("authenticated check caller"));
        }
    }
}

const ENDED_TASK: &str = "parent_job_id='x',recipe_node_id='delegated-pkt-agent'";

async fn unplaced(orch: &Orchestrator, name: &str, set: &str) -> String {
    let extra = if set.is_empty() {
        String::new()
    } else {
        format!(",{set}")
    };
    insert_request(
        orch,
        "queued",
        &format!("cadence='requested',open_key='{name}'{extra}"),
    )
    .await
}

async fn set_job(orch: &Orchestrator, set: &str) {
    orch.db
        .local
        .execute(format!("UPDATE jobs SET {set} WHERE id='j'"), ())
        .await
        .unwrap();
}

async fn count(orch: &Orchestrator, sql: &'static str) -> i64 {
    orch.db
        .local
        .query_one(sql, (), |row| row.i64(0))
        .await
        .unwrap()
}

async fn park(orch: &Orchestrator, job: &str, request: &str) {
    let condition = serde_json::json!({
        "kind": "check_requests", "uri": "unused", "project_id": "p", "ids": [request],
    })
    .to_string();
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO sessions(id,job_id,status,sequence,created_at,updated_at) VALUES('s-{job}','{job}','open',1,1,1);
             INSERT INTO runs(id,project_id,job_id,created_at,updated_at) VALUES('parked-{job}','p','{job}',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
               VALUES('t-{job}','s-{job}','parked-{job}','{job}',1,'yielded','initial',1,1,1);
             INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind)
               VALUES('w-{job}','{job}','parked-{job}','s-{job}','t-{job}','tool','{condition}','pending',1,'check_requests');"
        ))
        .await
        .unwrap();
}

#[tokio::test]
async fn an_ended_tasks_unplaced_request_is_withdrawn_without_waking_the_task() {
    for status in ["complete", "failed", "cancelled"] {
        let (_root, orch) = row_fixture().await;
        seed_waiting_node(&orch).await;
        set_job(&orch, ENDED_TASK).await;
        let queued = unplaced(&orch, "queued", "").await;
        let placed = insert_request(
            &orch,
            "running",
            "cadence='requested',open_key='placed',executor='bgsrv-ub',request_id='fleet'",
        )
        .await;
        let sibling = unplaced(&orch, "sibling", "requester_job_id='x'").await;
        let uri = row(&orch, &queued).await.uri("proj");
        cairn_core::internal::orchestrator::wakes::hand_settle_wake_to(&orch, "j", &uri)
            .await
            .unwrap();

        assert_eq!(
            withdraw_requests_of_ended_tasks(&orch).await,
            0,
            "still running"
        );
        assert_eq!(row(&orch, &queued).await.state, "queued");

        set_job(&orch, &format!("status='{status}'")).await;
        assert_eq!(withdraw_requests_of_ended_tasks(&orch).await, 1, "{status}");
        let settled = row(&orch, &queued).await;
        assert_eq!(settled.state, "cancelled");
        let evidence = settled.evidence.unwrap();
        assert!(
            evidence.contains(&format!(
                "cancelled: requester task job {NODE_URI} settled as {status}"
            )),
            "{evidence}"
        );
        assert_eq!(
            count(&orch, "SELECT COUNT(*) FROM wake_subscriptions WHERE job_id='j' AND source_ref LIKE '%/check-requests/%'").await,
            0
        );
        assert!(settle_notices(&orch).await.is_empty());
        assert_eq!(
            count(&orch, "SELECT open_check_requests FROM jobs WHERE id='j'").await,
            1,
            "only the placed check is still open"
        );
        assert_eq!(row(&orch, &placed).await.state, "running");
        assert_eq!(row(&orch, &sibling).await.state, "queued");
        assert_eq!(
            withdraw_requests_of_ended_tasks(&orch).await,
            0,
            "idempotent"
        );
    }
}

#[tokio::test]
async fn only_an_ended_task_loses_its_unplaced_request() {
    let (_root, orch) = row_fixture().await;
    let id = unplaced(&orch, "kept", "").await;
    for keeper in [
        "status='complete'",
        "status='idle'",
        "status='complete',parent_job_id='x',recipe_node_id='review-node'",
        "status='idle',parent_job_id='x',recipe_node_id='delegated-pkt-agent'",
        "status='running',parent_job_id='x',recipe_node_id=NULL",
    ] {
        set_job(&orch, keeper).await;
        assert_eq!(withdraw_requests_of_ended_tasks(&orch).await, 0, "{keeper}");
        assert_eq!(row(&orch, &id).await.state, "queued", "{keeper}");
    }
}

#[tokio::test]
async fn a_request_another_job_awaits_outlives_its_task() {
    let (_root, orch) = row_fixture().await;
    seed_waiting_node(&orch).await;
    seed_watching_node(&orch).await;
    set_job(&orch, &format!("status='complete',{ENDED_TASK}")).await;
    let awaited = unplaced(&orch, "awaited", "").await;
    let watched = unplaced(&orch, "watched", "").await;
    park(&orch, "x", &awaited).await;
    let uri = row(&orch, &watched).await.uri("proj");
    let request = request_at(&orch, &uri).await.unwrap().unwrap();
    watch_request(&orch, "x", "agent", &request).await.unwrap();

    assert_eq!(withdraw_requests_of_ended_tasks(&orch).await, 0);
    assert_eq!(row(&orch, &awaited).await.state, "queued");
    assert_eq!(row(&orch, &watched).await.state, "queued");
}

#[tokio::test]
async fn boot_withdraws_an_ended_tasks_request_instead_of_driving_it() {
    let (_root, orch) = row_fixture().await;
    seed_waiting_node(&orch).await;
    set_job(&orch, &format!("status='complete',{ENDED_TASK}")).await;
    let id = unplaced(&orch, "zombie", "commit_sha='old-commit'").await;
    rearm_at_boot(&orch).await;
    assert!(!driving(&id));
    let settled = row(&orch, &id).await;
    assert_eq!(settled.state, "cancelled");
    assert!(settled.evidence.unwrap().contains("settled as complete"));
}

#[tokio::test]
async fn a_task_reduced_to_complete_withdraws_its_request_live() {
    let (_root, orch) = row_fixture().await;
    seed_waiting_node(&orch).await;
    set_job(&orch, "parent_job_id='x'").await;
    let packet = cairn_core::execution::delegation::create_call_packet(
        cairn_core::execution::delegation::CreateCallPacketInput {
            parent_job_id: "x",
            parent_turn_id: None,
            parent_tool_use_id: None,
            title: "task",
            problem_statement: "task",
            agent_config_id: "agent",
            read_only: None,
            cwd: "/unused",
            output_contract: cairn_core::execution::delegation::resolve_delegated_output_contract(
                None,
            )
            .unwrap(),
            result_artifact_job_id: "j",
            task_index: None,
            models: None,
            background: false,
        },
    );
    cairn_workflow::delegated_packets::insert_db(&orch.db.local, "e", &packet)
        .await
        .unwrap();
    orch.db
        .local
        .execute_script(
            "INSERT INTO sessions(id,job_id,created_at,updated_at) VALUES('s','j',1,1);
             INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t','s','j',1,'complete','initial',1,1);
             UPDATE runs SET session_id='s',status='exited' WHERE id='j-run';
             INSERT INTO artifacts(id,job_id,artifact_type,data,version,output_name,created_at,updated_at)
               VALUES('a','j','return','{}',1,'return',1,1);",
        )
        .await
        .unwrap();
    let id = unplaced(&orch, "live", "").await;
    cairn_core::ended_jobs::spawn_ended_job_sweeps(orch.clone());
    assert_eq!(
        cairn_core::execution::advancement::reduce_delegated_child_job(&orch, "j").unwrap(),
        Some(cairn_core::models::JobStatus::Complete)
    );
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while row(&orch, &id).await.state != "cancelled" {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the job-end hint withdrew the task's request");
}

fn race_pause(
    orch: &Orchestrator,
    point: &'static str,
) -> cairn_core::execution::checks::requests::BranchRacePause {
    let pause = cairn_core::execution::checks::requests::BranchRacePause {
        reached: Arc::new(tokio::sync::Semaphore::new(0)),
        resume: Arc::new(tokio::sync::Semaphore::new(0)),
    };
    cairn_core::execution::checks::requests::BRANCH_RACE_PAUSES
        .lock()
        .unwrap()
        .insert((orch.config_dir.clone(), point), pause.clone());
    pause
}

async fn reached(pause: &cairn_core::execution::checks::requests::BranchRacePause) {
    tokio::time::timeout(std::time::Duration::from_secs(30), pause.reached.acquire())
        .await
        .expect("the race point was reached")
        .unwrap()
        .forget();
}

fn agent_commits(repo: &std::path::Path, names: &[&str]) {
    use cairn_core_base::jj::testing::git;
    git(repo, &["checkout", "-q", AGENT_BRANCH]);
    for name in names {
        git(repo, &["checkout", "-q", "-b", name]);
        commit(repo, &[(&format!("{name}.rs"), "next\n")], name);
    }
    git(repo, &["checkout", "-q", "main"]);
}

async fn advance_agent(bin: &str, fixture: &BranchFixture, name: &str) -> String {
    let target = cairn_vcs::resolve_coordinate(&fixture.store, name)
        .await
        .unwrap();
    let moved = std::process::Command::new(bin)
        .args(["--ignore-working-copy", "bookmark", "set", AGENT_BRANCH])
        .args(["-r", target.as_str(), "--allow-backwards", "-R"])
        .arg(&fixture.store)
        .env("JJ_CONFIG", fixture.store.join("no-such-config.toml"))
        .output()
        .unwrap();
    assert!(moved.status.success(), "{moved:?}");
    assert_eq!(fixture.tips().await[1], target);
    target
}

#[tokio::test]
async fn a_capture_overtaken_before_it_is_recorded_never_reaches_placement() {
    for swept_first in [true, false] {
        overtaken_capture(swept_first).await;
    }
}

async fn overtaken_capture(swept_first: bool) {
    use cairn_core::execution::checks::{cancel_stale_review_on_branch_advance, BranchAdvance};
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = branch_fixture_from(
        &bin,
        |repo| declare_suites(repo, "linux", "macos"),
        |repo| agent_commits(repo, &["second"]),
        "",
    )
    .await;
    let orch = &fixture.orch;
    let pause = race_pause(orch, "captured");
    let filed = file_check_request(orch, spec("unit", None)).await.unwrap();
    reached(&pause).await;
    let head = advance_agent(&bin, &fixture, "second").await;
    if swept_first {
        cancel_stale_review_on_branch_advance(orch, "j", BranchAdvance::Commit).await;
    }
    let captured = row(orch, &filed.id).await;
    assert!(captured.is_open());
    assert_eq!(
        captured.commit_sha, None,
        "the head moved before the commit was recorded"
    );

    pause.resume.add_permits(1);
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while driving(&filed.id) || row(orch, &filed.id).await.is_open() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the overtaken request settled");
    let settled = row(orch, &filed.id).await;
    assert_eq!(settled.state, "cancelled", "{:?}", settled.evidence);
    assert_eq!(settled.commit_sha.as_deref(), Some(fixture.agent.as_str()));
    assert!(settled.evidence.unwrap().contains(&head[..12]));
    assert_eq!(settled.request_id, None, "nothing was submitted");
}

#[tokio::test]
async fn a_delayed_advance_keeps_a_request_filed_for_a_newer_head() {
    use cairn_core::execution::checks::{cancel_stale_review_on_branch_advance, BranchAdvance};
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture =
        branch_fixture_with(&bin, |repo| agent_commits(repo, &["second", "third"]), "").await;
    let orch = fixture.orch.clone();
    let old = &fixture.agent;
    let stale = unplaced(
        &orch,
        "stale",
        &format!("revision_spec='{old}',filed_at_own_head=1,commit_sha='{old}'"),
    )
    .await;
    advance_agent(&bin, &fixture, "second").await;
    let pause = race_pause(&orch, "sweep");
    let delayed = cairn_common::task::spawn({
        let orch = orch.clone();
        async move { cancel_stale_review_on_branch_advance(&orch, "j", BranchAdvance::Commit).await }
    });
    reached(&pause).await;
    let head = advance_agent(&bin, &fixture, "third").await;
    let fresh = unplaced(
        &orch,
        "fresh",
        &format!("revision_spec='{head}',filed_at_own_head=1,commit_sha='{head}'"),
    )
    .await;
    pause.resume.add_permits(1);
    delayed.await.unwrap();

    assert_eq!(row(&orch, &stale).await.state, "cancelled");
    let fresh = row(&orch, &fresh).await;
    assert_eq!(fresh.state, "queued", "{:?}", fresh.evidence);
    assert_eq!(fresh.cancel_requested_by, None);
}

#[tokio::test]
async fn a_commit_that_moves_an_edit_between_identical_blocks_supersedes_the_request() {
    use cairn_core::execution::checks::{cancel_stale_review_on_branch_advance, BranchAdvance};
    use cairn_core::internal::orchestrator::base_advance::{read_replayed_patch, ReplayComparison};
    use cairn_core_base::jj::testing::git;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let blocks = |first: &str, second: &str| {
        let pad = "same\n".repeat(8);
        format!("{pad}{first}\n{pad}{second}\n{pad}")
    };
    let (seed, first, second) = (
        blocks("old", "old"),
        blocks("new", "old"),
        blocks("old", "new"),
    );
    let fixture = branch_fixture_from(
        &bin,
        |repo| {
            commit(repo, &[("blocks.txt", &seed)], "identical blocks");
        },
        |repo| {
            git(repo, &["checkout", "-q", "-b", "first", AGENT_BRANCH]);
            commit(repo, &[("blocks.txt", &first)], "edit the first block");
            git(repo, &["checkout", "-q", "-b", "second"]);
            commit(repo, &[("blocks.txt", &second)], "edit the second block");
            git(repo, &["checkout", "-q", "main"]);
        },
        "",
    )
    .await;
    let orch = &fixture.orch;
    let old = advance_agent(&bin, &fixture, "first").await;
    let id = unplaced(
        orch,
        "moved",
        &format!("revision_spec='{old}',filed_at_own_head=1,commit_sha='{old}'"),
    )
    .await;
    let head = advance_agent(&bin, &fixture, "second").await;
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    assert_eq!(
        read_replayed_patch(
            &jj,
            &fixture.store,
            Some(&old),
            Some(&head),
            &fixture.main,
            Default::default
        )
        .0,
        ReplayComparison::Unchanged,
        "the patch text alone cannot tell the two edits apart"
    );
    cancel_stale_review_on_branch_advance(orch, "j", BranchAdvance::Commit).await;
    assert_eq!(row(orch, &id).await.state, "cancelled");
}

#[test]
#[serial_test::serial(jj)]
fn a_request_overtaken_at_the_submission_boundary_is_never_offered() {
    overtaken_submission(false);
    overtaken_submission(true);
}

fn overtaken_submission(joined: bool) {
    use cairn_checks::run::submit::SUBMISSION_GATES;
    use cairn_common::executor_protocol::ExecutorMessage;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    cairn_core::stack_headroom::within_budget(
        "overtake a check request as it is submitted",
        move || async move {
            let os = std::env::consts::OS;
            let other = if os == "linux" { "macos" } else { "linux" };
            let fixture = branch_fixture_from(
                &bin,
                |repo| declare_suites(repo, os, other),
                |repo| agent_commits(repo, &["second"]),
                "",
            )
            .await;
            let orch = &fixture.orch;
            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            orch.fleet.attach_announced_executor(sender);
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            SUBMISSION_GATES
                .lock()
                .unwrap()
                .insert(orch.config_dir.clone(), gate.clone());
            let filed = file_check_request(orch, spec("unit", None)).await.unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(60), async {
                while row(orch, &filed.id).await.request_id.is_none() {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the request reached the submission boundary");
            let ready = row(orch, &filed.id).await;
            assert_eq!(ready.commit_sha.as_deref(), Some(fixture.agent.as_str()));
            assert!(ready.is_open());
            let admitted = race_pause(orch, "admitted");
            let in_flight = || {
                orch.fleet
                    .in_flight
                    .lock()
                    .unwrap()
                    .subscriber_for_request(ready.request_id.as_deref().unwrap())
                    .0
                    .is_some()
            };
            assert!(!in_flight());
            let head = if joined {
                gate.add_permits(1);
                reached(&admitted).await;
                assert!(
                    in_flight(),
                    "the head is read only after the check has joined"
                );
                advance_agent(&bin, &fixture, "second").await
            } else {
                let head = advance_agent(&bin, &fixture, "second").await;
                gate.add_permits(1);
                head
            };
            admitted.resume.add_permits(1);
            tokio::time::timeout(std::time::Duration::from_secs(60), async {
                while driving(&filed.id) || row(orch, &filed.id).await.is_open() {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the overtaken request settled");
            SUBMISSION_GATES.lock().unwrap().remove(&orch.config_dir);
            let settled = row(orch, &filed.id).await;
            assert_eq!(settled.state, "cancelled", "{:?}", settled.evidence);
            assert!(settled.evidence.unwrap().contains(&head[..12]));
            assert!(!in_flight(), "the refused check left the fleet");
            while let Ok(message) = machine.try_recv() {
                assert!(
                    !matches!(message, ExecutorMessage::Offer { .. }),
                    "the superseded check was offered to a machine"
                );
            }
        },
    );
}

#[tokio::test]
async fn a_delayed_advance_keeps_a_request_whose_patch_a_carry_preserved() {
    use cairn_core::execution::checks::{cancel_stale_review_on_branch_advance, BranchAdvance};
    use cairn_core::internal::orchestrator::base_advance::ReplayComparison;
    use cairn_core_base::jj::testing::git;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = branch_fixture_with(
        &bin,
        |repo| {
            agent_commits(repo, &["second"]);
            commit(repo, &[("base.rs", "base\n")], "advance main");
            git(repo, &["checkout", "-q", "-b", "carried"]);
            git(repo, &["cherry-pick", AGENT_BRANCH, "second"]);
            git(repo, &["checkout", "-q", "main"]);
        },
        "",
    )
    .await;
    let orch = fixture.orch.clone();
    let at = |commit: &str| {
        format!("revision_spec='{commit}',filed_at_own_head=1,commit_sha='{commit}'")
    };
    let stale = unplaced(&orch, "stale", &at(&fixture.agent)).await;
    let second = advance_agent(&bin, &fixture, "second").await;
    let pause = race_pause(&orch, "sweep");
    let delayed = cairn_common::task::spawn({
        let orch = orch.clone();
        async move { cancel_stale_review_on_branch_advance(&orch, "j", BranchAdvance::Commit).await }
    });
    reached(&pause).await;
    let preserved = unplaced(&orch, "preserved", &at(&second)).await;
    let carried = advance_agent(&bin, &fixture, "carried").await;
    assert_ne!(carried, second);
    cancel_stale_review_on_branch_advance(
        &orch,
        "j",
        BranchAdvance::BaseReplay {
            comparison: ReplayComparison::Unchanged,
        },
    )
    .await;
    pause.resume.add_permits(1);
    delayed.await.unwrap();

    assert_eq!(row(&orch, &stale).await.state, "cancelled");
    let preserved = row(&orch, &preserved).await;
    assert_eq!(preserved.state, "queued", "{:?}", preserved.evidence);
    assert_eq!(preserved.cancel_requested_by, None);
}

#[tokio::test]
async fn only_an_edit_outside_declared_regenerated_paths_supersedes_a_request() {
    use cairn_core::execution::checks::{cancel_stale_review_on_branch_advance, BranchAdvance};
    use cairn_core_base::jj::testing::git;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = branch_fixture_from(
        &bin,
        |repo| {
            std::fs::create_dir_all(repo.join(".cairn")).unwrap();
            commit(
                repo,
                &[
                    (
                        ".cairn/config.yaml",
                        "landing:\n  regenerate:\n  - paths: [\"*.gen\"]\n    regenerate: echo generate\n    check: echo check\n",
                    ),
                    ("out.gen", "seed\n"),
                ],
                "declare a generated file",
            );
        },
        |repo| {
            let branch = |name: &str, from: &str, files: &[(&str, &str)]| {
                git(repo, &["checkout", "-q", "-b", name, from]);
                commit(repo, files, name);
            };
            branch("regenerated", AGENT_BRANCH, &[("out.gen", "agent\n")]);
            branch("resealed", "regenerated", &[("out.gen", "again\n")]);
            branch("edited", "resealed", &[("edit.rs", "edit\n")]);
            branch("clashing", "regenerated", &[("base.rs", "agent\n")]);
            git(repo, &["checkout", "-q", "main"]);
            commit(
                repo,
                &[("out.gen", "main\n"), ("base.rs", "base\n")],
                "advance main",
            );
            git(repo, &["checkout", "-q", "-b", "carried"]);
            git(repo, &["cherry-pick", AGENT_BRANCH]);
            branch("carried-regenerated", "carried", &[("out.gen", "both\n")]);
            branch("carried-edited", "carried", &[("edit.rs", "edit\n")]);
            branch("carried-resolved", "carried", &[("base.rs", "both\n")]);
            git(repo, &["checkout", "-q", "main"]);
        },
        "",
    )
    .await;
    let orch = &fixture.orch;
    for (filed, advanced, state) in [
        ("regenerated", "resealed", "queued"),
        ("regenerated", "edited", "cancelled"),
        ("regenerated", "carried", "queued"),
        ("regenerated", "carried-regenerated", "queued"),
        ("carried", "carried-regenerated", "queued"),
        ("resealed", "carried-edited", "cancelled"),
        ("clashing", "carried-resolved", "cancelled"),
    ] {
        let old = advance_agent(&bin, &fixture, filed).await;
        let mut ids = Vec::new();
        for (form, set) in [
            ("implicit", format!("filing_sha='{old}',commit_sha='{old}'")),
            (
                "explicit",
                format!("revision_spec='{old}',filed_at_own_head=1,commit_sha='{old}'"),
            ),
        ] {
            let name = format!("{filed} to {advanced}, {form}");
            ids.push((unplaced(orch, &name, &set).await, name));
        }
        advance_agent(&bin, &fixture, advanced).await;
        cancel_stale_review_on_branch_advance(orch, "j", BranchAdvance::Commit).await;
        for (id, name) in ids {
            let row = row(orch, &id).await;
            assert_eq!(row.state, state, "{name}: {:?}", row.evidence);
            assert_eq!(
                row.cancel_requested_by.is_some(),
                state == "cancelled",
                "{name}"
            );
        }
    }

    orch.db
        .local
        .execute(
            "UPDATE projects SET config_source='workspace' WHERE id='p'",
            (),
        )
        .await
        .unwrap();
    assert!(
        cairn_core_base::project_source_context::ProjectSourceContext::load_in(
            &orch.db.local,
            &orch.config_dir,
            "p",
        )
        .await
        .is_err(),
        "the workspace config store is unavailable"
    );
    let old = advance_agent(&bin, &fixture, "resealed").await;
    let id = unplaced(
        orch,
        "edited without a readable config",
        &format!("filing_sha='{old}',commit_sha='{old}'"),
    )
    .await;
    advance_agent(&bin, &fixture, "edited").await;
    cancel_stale_review_on_branch_advance(orch, "j", BranchAdvance::Commit).await;
    let row = row(orch, &id).await;
    assert_eq!(row.state, "cancelled", "{:?}", row.evidence);
}

#[tokio::test]
async fn a_commit_withdraws_only_unplaced_requests_for_the_superseded_own_head() {
    use cairn_core::execution::checks::{cancel_stale_review_on_branch_advance, BranchAdvance};
    use cairn_core_base::jj::testing::git;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = branch_fixture_with(
        &bin,
        |repo| {
            git(repo, &["checkout", "-q", AGENT_BRANCH]);
            commit(repo, &[("next.rs", "next\n")], "next agent commit");
            git(repo, &["checkout", "-q", "main"]);
        },
        "",
    )
    .await;
    let orch = &fixture.orch;
    let (old, main) = (&fixture.agent, &fixture.main);
    let head = fixture.tips().await.remove(1);
    assert_ne!(&head, old);

    let implicit = unplaced(
        orch,
        "implicit",
        &format!("filing_sha='{old}',commit_sha='{old}'"),
    )
    .await;
    let explicit = unplaced(
        orch,
        "explicit",
        &format!("revision_spec='{old}',filed_at_own_head=1,commit_sha='{old}'"),
    )
    .await;
    let mut kept = Vec::new();
    for (name, set) in [
        (
            "base sha",
            format!("revision_spec='{main}',commit_sha='{main}'"),
        ),
        (
            "base from an empty branch",
            format!("revision_spec='main',filed_at_own_head=1,commit_sha='{main}'"),
        ),
        (
            "older on purpose",
            format!("revision_spec='{old}',commit_sha='{old}'"),
        ),
        ("not captured", format!("filing_sha='{old}'")),
        (
            "current",
            format!("filing_sha='{head}',commit_sha='{head}'"),
        ),
        (
            "placed",
            format!("filing_sha='{old}',commit_sha='{old}',state='running',executor='bgsrv-ub'"),
        ),
        ("parked", format!("filing_sha='{old}',commit_sha='{old}'")),
    ] {
        kept.push((name, unplaced(orch, name, &set).await));
    }
    park(orch, "j", &kept.last().unwrap().1).await;
    let uri = row(orch, &implicit).await.uri("proj");
    cairn_core::internal::orchestrator::wakes::hand_settle_wake_to(orch, "j", &uri)
        .await
        .unwrap();

    cancel_stale_review_on_branch_advance(orch, "j", BranchAdvance::MergePreserved).await;
    assert!(
        row(orch, &implicit).await.is_open(),
        "the patch is unchanged"
    );

    cancel_stale_review_on_branch_advance(orch, "j", BranchAdvance::Commit).await;
    for id in [&implicit, &explicit] {
        let settled = row(orch, id).await;
        assert_eq!(settled.state, "cancelled");
        let evidence = settled.evidence.unwrap();
        assert!(evidence.contains(&head[..12]), "{evidence}");
    }
    for (name, id) in &kept {
        let row = row(orch, id).await;
        assert!(row.is_open(), "{name}: {:?}", row.evidence);
        assert_eq!(row.cancel_requested_by, None, "{name}");
    }
    let notices = settle_notices(orch).await;
    assert!(
        notices.iter().any(|notice| notice.contains(&uri)),
        "the filer is told: {notices:?}"
    );
}
