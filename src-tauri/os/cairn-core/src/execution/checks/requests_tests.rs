pub use super::testing::*;
use super::*;
use cairn_core_base::storage::RowExt;
const AGENT_BRANCH: &str = "agent/proj-7-builder-0";
const FOREIGN_NODE_URI: &str = "cairn://p/other/8/1/builder";
/// A project whose managed store holds `main` and one agent branch a commit
/// ahead of it, a builder node recording that branch, and a run of it:
/// everything `--branch` can name. A second project's node records the
/// same branch name, so a node URI resolving across projects would be
/// indistinguishable from one resolving correctly.
struct BranchFixture {
    _root: tempfile::TempDir,
    orch: Orchestrator,
    repo: std::path::PathBuf,
    store: std::path::PathBuf,
    main: String,
    agent: String,
}
impl BranchFixture {
    /// Where each branch points in the managed store right now.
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
/// [`branch_fixture`], with `setup` run on the checkout (on `main`) before
/// the managed store imports it, and `extra_sql` run after the base rows.
async fn branch_fixture_with(
    bin: &str,
    setup: impl FnOnce(&std::path::Path),
    extra_sql: &str,
) -> BranchFixture {
    branch_fixture_from(bin, |_| {}, setup, extra_sql).await
}
/// [`branch_fixture_with`], with `shared` run on `main` before the agent
/// branch forks from it.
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
    crate::projects::library_trust::trust_for_test(&db, "p").await;

    let config_dir = root.path().join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(config_dir.join("search")).unwrap(),
    );
    let orch = Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(Arc::new(db), search)),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        config_dir,
        crate::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(bin.to_string())
    .build();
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
/// Classify `requested` as filing does, then capture it as the driver does:
/// an exact revision is already captured, a managed one is prepared.
async fn captured(
    orch: &Orchestrator,
    requested: &str,
) -> Result<crate::runs::branch::CapturedRevision, String> {
    match crate::execution::checks::classify_manual_check_revision(orch, SUBJECT_JOB, requested)
        .await?
    {
        ManualCheckRevision::Captured(captured) => Ok(*captured),
        ManualCheckRevision::Managed(revision) => {
            let store =
                cairn_core_base::jj::project_store_dir(&orch.config_dir, &revision.project_path);
            crate::runs::branch::capture_revision(
                orch,
                *revision,
                store,
                crate::runs::branch::CapturePurpose::Check,
            )
            .await
            .map_err(|error| error.to_string())
        }
        other => panic!("--branch {requested:?} classified as {other:?}"),
    }
}
/// `--branch` takes every form `read ?branch=` and `run branch:` take, and
/// each lands on the commit that form names.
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
/// The form decides authority, never where a commit sits: the managed
/// branch's name and its node prepare, while its head's commit id, the
/// default branch, and a name no live job owns are exact snapshots. None
/// of the exact forms touches the store's branches.
#[tokio::test]
async fn only_a_managed_name_or_node_authorizes_preparation() {
    use crate::runs::branch::{ExactRevisionKind, RevisionAuthority};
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
        assert!(resolved.prepared.is_none(), "{requested:?} was prepared");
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
            .prepared
            .as_ref()
            .expect("a managed capture is prepared");
        assert_eq!(prepared.base_commit, fixture.main);
        assert_eq!(prepared.head_after, fixture.agent);
    }
}
/// A revision that names nothing is refused before a request exists, so the
/// requester never sees a queued check turn into a failure, and the refusal
/// names the forms `--branch` takes.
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
/// A node of another project is refused rather than resolved, even when
/// its branch name happens to exist here.
#[tokio::test]
async fn a_node_of_another_project_is_refused() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = branch_fixture(&bin).await;
    crate::execution::checks::classify_manual_check_revision(
        &fixture.orch,
        SUBJECT_JOB,
        FOREIGN_NODE_URI,
    )
    .await
    .unwrap_err();
}
/// An exact revision's commit is on the row from the moment it is accepted,
/// so nothing that moves afterwards can change what the request judges.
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
/// An explicit revision that is the filer's own head as it files is marked as
/// such; one naming an older commit is not.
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
/// The same requester asking for the same suite on the same revision and
/// placement while one is open gets that request back, not a second one. A
/// different requester gets its own row (both later join one physical lane).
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
/// Identical filings racing each other get one request: one is accepted and
/// every other joins it. Once it settles, its identity is free again.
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
/// A request on a builder's own head, filed while its branch is behind its
/// base, judges that branch carried onto its base: acceptance pins nothing,
/// the driver's one capture carries the branch, and the row records the
/// carried commit, its tree and the capture. A re-drive after a restart judges
/// that carried commit, without preparing again, even once the head moved on.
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

    // The driver's one capture.
    let contract = super::super::manual::resolve_manual_check_contract_snapshot(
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

    super::super::manual::record_request_resolution(&orch.db.local, &accepted.id, &contract, None)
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
        super::super::manual::recorded_request_capture(&orch.db.local, "p", &accepted.id).await,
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
    ] {
        let mut filed = pinned.clone();
        filed.suite = suite.into();
        assert_eq!(
            judged_reason(orch, &filed, &replay, true, &carried).await,
            expected
        );
    }

    // The head moves on after the capture.
    let moved = std::process::Command::new(&bin)
        .args(["--ignore-working-copy", "bookmark", "set", AGENT_BRANCH])
        .args(["-r", fixture.main.as_str(), "--allow-backwards", "-R"])
        .arg(&fixture.store)
        .env("JJ_CONFIG", fixture.store.join("no-such-config.toml"))
        .output()
        .unwrap();
    assert!(moved.status.success(), "{moved:?}");
    let head_now = crate::execution::cache::resolve_job_logical_head(orch, SUBJECT_JOB)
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
            assert!(captured.prepared.is_none(), "a re-drive prepares nothing");
        }
        other => panic!("a re-drive did not judge the recorded commit: {other:?}"),
    }
}

/// A commit filed on a handed-off node's own checks that is that node's
/// current head is seated as branch review and judged exactly as it stands:
/// a branch behind its base is not carried, so verdicts on that head stay
/// valid. Any other commit, a commit on a branchless node's checks, and a
/// re-drive whose head moved on do not name a node head.
#[tokio::test]
async fn an_exact_commit_on_a_handed_off_head_is_seated_without_a_carry() {
    use crate::fleet::seat::CheckSeat;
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
                captured.prepared.is_none(),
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

    // A short id resolves through bookmarks first, so only a full id names
    // the head: an abbreviation of it, or an unmanaged bookmark spelled as
    // that abbreviation and pointing at the head, is not one.
    let short = &agent[..12];
    let (abbreviated, _) = accepted_revision(orch, SUBJECT_JOB, Some(short))
        .await
        .unwrap();
    assert_eq!(
        judged_reason(orch, &filed, &abbreviated, false, &agent).await,
        NotANodeHead,
        "an abbreviated id"
    );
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
        judged_reason(orch, &filed, &by_bookmark, false, &agent).await,
        NotANodeHead,
        "a hex-spelled bookmark names no node head"
    );

    // A branchless node that has handed off: the branch gate, not the
    // handoff gate, decides it.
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

    // A re-drive reads the filed form back from its spec.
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

    // The head moves on after the capture.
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

/// The reason a request is seated for when its capture fixed `commit`.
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

/// What occupies a branch head and would defer a request judged on it.
#[derive(Debug, Clone, Copy)]
enum HeadBusy {
    /// A review wave planned at the head has published its board, with
    /// `unit` queued.
    Wave,
    /// The head's `unit` lane is held by a main compile break.
    Held,
}

impl HeadBusy {
    fn reason(self) -> seat::SeatReason {
        match self {
            Self::Wave => seat::SeatReason::AnswerInFlight,
            Self::Held => seat::SeatReason::VerdictOnHead,
        }
    }

    /// Occupy `head`, whose change is measured from `base`. A wave stays live
    /// for as long as the returned slot is held.
    async fn seed(
        self,
        orch: &Orchestrator,
        head: &str,
        base: &str,
    ) -> Option<crate::orchestrator::TurnEndSlot> {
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
                    Arc::new(crate::execution::checks_turn_end::WavePlan {
                        head: head.into(),
                        governing_revision: None,
                        base: base.into(),
                        tree_hash: "tree".into(),
                        checks: std::collections::HashMap::new(),
                        applicable_names: std::collections::HashSet::from(["unit".to_string()]),
                        input_hashes: std::collections::HashMap::new(),
                        expected_toolchain: String::new(),
                        unsupported: Default::default(),
                        capture: None,
                        changed_paths: None,
                        base_lint: None,
                    }),
                );
                // The board the wave publishes once it submits: `unit` waits
                // for its machine.
                slot.cancel()
                    .set_wave_board(crate::execution::checks::CheckStatusBoard::observed(
                        "unit",
                        Arc::new(|_| {}),
                    ));
                Some(slot)
            }
            Self::Held => {
                use crate::execution::checks_base_compile::store::{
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

/// Mark job `j` as having handed off a pull request.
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

/// A request that carries its branch onto an advanced base is seated on the
/// carried head, whatever occupied the head before the carry, and the row
/// records that seat with the carried commit.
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
    use crate::fleet::seat::CheckSeat;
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

    let contract = super::super::manual::resolve_manual_check_contract_snapshot(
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

    let (dispatched, decision) = super::super::ManualSeat::Requested(&judge)
        .resolve(orch, &carried)
        .await;
    let decision = decision.expect("a requested seat is judged");
    assert_eq!(decision.reason, MissingVerdictOnHandedOffHead, "{busy:?}");
    assert_eq!(
        dispatched,
        CheckSeat::Ordinary,
        "{busy:?}: placement gets the recorded seat"
    );
    super::super::manual::record_request_resolution(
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

    // A restart re-judges the recorded carried commit, never the head before it.
    let replay = revision_for_redrive(orch, &seated, SUBJECT_JOB)
        .await
        .unwrap();
    assert_eq!(
        judged_reason(orch, &seated, &replay, true, &carried).await,
        MissingVerdictOnHandedOffHead,
        "{busy:?}"
    );
    // The wave the carry asked to stop never finishes here, and releasing its
    // slot would arm a real successor wave on the carried head.
    std::mem::forget(wave);
}

/// A request on a branch already on its base carries nothing, so whatever
/// occupies the head seats it, and a request closed before its resolution
/// is neither seated nor resolved.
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
    use crate::fleet::seat::CheckSeat;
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
    let contract = super::super::manual::resolve_manual_check_contract_snapshot(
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
    let refused = super::super::manual::record_request_resolution(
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

/// The branch fixture with one commit on `main` the agent branch lacks, which
/// also declares the `unit` suite: a branch behind its base.
async fn behind_base_fixture(bin: &str) -> BranchFixture {
    behind_base_fixture_with_platforms(bin, "linux", "macos").await
}

async fn behind_base_fixture_with_platforms(bin: &str, first: &str, second: &str) -> BranchFixture {
    branch_fixture_with(bin, |repo| declare_suites(repo, first, second), "").await
}

/// Commit the `unit`, `unit-macos`, `main-only` and `outside-impact` suites.
fn declare_suites(repo: &std::path::Path, first: &str, second: &str) {
    use cairn_core_base::jj::testing::git;
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    std::fs::write(
        repo.join(".cairn/config.yaml"),
        format!("checks:\n  unit:\n    command: echo ok\n    when: review\n    verdictPlatforms: [{first}]\n  unit-macos:\n    command: STRICT=1 echo ok\n    when: review\n    verdictPlatforms: [{second}]\n  main-only:\n    command: echo main\n    when: main\n    mainCadence: {{platforms: [linux], notify: testing}}\n  outside-impact:\n    command: echo outside\n    when: review\n    impact: [outside/**]\n"),
    )
    .unwrap();
    git(repo, &["add", "."]);
    git(repo, &["commit", "-q", "-m", "declare the suites"]);
}

/// The suites declared where the agent branch forks, and `main` one commit
/// past that: a branch behind its base whose own head declares `unit`.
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

/// Every carry note the branch owner has been sent, by content.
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

/// A request by one principal on another node's branch, behind its base,
/// carries that branch. Its owner gets one passive note naming the request,
/// its suite and filer, and the heads before and after; the filing reply says
/// the head will move, and the requester's settle notice names the carry. A
/// re-drive judges the carried commit and tells the owner nothing more.
#[tokio::test]
async fn a_request_on_another_nodes_branch_tells_its_owner_and_its_requester() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = behind_base_fixture(&bin).await;
    let orch = &fixture.orch;
    const REQUESTER: &str = "cairn://p/proj/thread-x";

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
    let contract = super::super::manual::resolve_manual_check_contract_snapshot(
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
    super::super::manual::record_request_resolution(&orch.db.local, &accepted.id, &contract, None)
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
    let notice = super::delivery::settled_notice(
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
    let redriven = super::super::manual::resolve_manual_check_contract_snapshot(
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

/// An own-head request on a branch that already contains its base is the
/// managed revision too, and its capture rewrites nothing.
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
    let job = super::super::manual::load_manual_job_row(&orch.db.local, SUBJECT_JOB)
        .await
        .unwrap();
    let captured = super::super::manual::capture_manual_check_coordinate(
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
/// A lane left running on its machine because the runner is shutting down is
/// not an answer: the request stays open and `running`, says so, and keeps
/// the fleet request a restart adopts. It is never settled `recorded`.
#[tokio::test]
async fn a_lane_left_running_at_shutdown_keeps_its_request_open() {
    let (_root, orch) = row_fixture().await;
    let recorded = insert_request(
        &orch,
        "running",
        &format!("context_json='{RECOVERY_CONTEXT}'"),
    )
    .await;
    crate::execution::cache::attach_manual_check_observation(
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
    result.left_running = Some(crate::fleet::LeftRunningAttempt {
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
/// A recorded answer is read from the row alone, and only in its own
/// project: an opaque id is not authority to read another project's request.
#[tokio::test]
async fn a_settled_answer_reads_from_its_row_and_is_project_fenced() {
    let (_root, orch) = row_fixture().await;
    let id = insert_request(
        &orch,
        "failed",
        r#"outcome_json='{"state":"failed","error":"runner refused"}',evidence='runner refused'"#,
    )
    .await;
    assert_eq!(answer(&orch, &id).await["error"], "runner refused");
    assert!(load_request(&orch.db.local, "q", &id)
        .await
        .unwrap()
        .is_none());
}
/// A row whose recorder attached its ledger source before the driver wrote
/// the answer (the restart window) recovers that verdict from the ledger.
#[tokio::test]
async fn an_attached_ledger_source_recovers_without_a_written_answer() {
    let (_root, orch) = row_fixture().await;
    for disposition in ["fresh", "cached"] {
        let id = insert_request(
            &orch,
            "running",
            &format!("context_json='{RECOVERY_CONTEXT}'"),
        )
        .await;
        crate::execution::cache::attach_manual_check_observation(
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
/// A queued request explains itself from its row: since when, the machine it
/// is pinned to, and that machine's latest refusal verbatim, which names the
/// running commands it waits behind (the 78a872da shape).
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
/// A cancel recorded before a restart is honoured after it: the request is
/// settled cancelled, never re-driven, and never reads as a verdict.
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
/// Cancelling a queued request that was never submitted settles it at once
/// as cancelled before placement; a running one names its machine and is
/// incomplete. Neither is a verdict, and a second cancel says it settled.
#[tokio::test]
async fn cancel_settles_queued_before_placement_and_running_as_incomplete() {
    let (_root, orch) = row_fixture().await;
    let queued = insert_request(&orch, "accepted", "").await;
    cancel_check_request(
        &orch,
        &orch.db.local,
        &row(&orch, &queued).await,
        "operator",
    )
    .await
    .unwrap();
    let settled = row(&orch, &queued).await;
    assert_eq!(settled.state, "cancelled");
    cancel_check_request(&orch, &orch.db.local, &settled, "operator")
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
    )
    .await
    .unwrap();
    let settled = row(&orch, &running).await;
    assert_eq!(settled.state, "cancelled");
}
/// The control for [`an_edit_or_an_interrupt_leaves_a_request_to_its_verdict`]:
/// an operator Stop of the requester cancels its queued request, durably.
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

    let _ = crate::orchestrator::lifecycle::stop_session_internal(
        &orch,
        "j-run",
        crate::orchestrator::lifecycle::StopReason::OperatorStop,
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

/// The fleet's cancel reaches a request's driver as a lane result with no
/// observation. The request settles `cancelled`, naming Cairn and the cause,
/// and never `recorded`.
#[tokio::test]
async fn a_request_the_fleet_cancelled_settles_cancelled() {
    let (_root, orch) = row_fixture().await;
    let id = insert_request(&orch, "queued", "cadence='requested'").await;
    let outcome = super::super::planning::record_cancelled_check(
        "j",
        "rust-tests",
        crate::fleet::CancelCause::JobStopped,
    );
    assert!(
        !outcome.output_tail.contains("runs again"),
        "{}",
        outcome.output_tail
    );
    let result = super::super::manual::manual_configured_check_result(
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

/// A merge-queue lane is refused by every cancel path but the coordinator's
/// abort, which cancels it once and leaves it settled on a second call.
#[tokio::test]
async fn only_the_merge_queue_abort_cancels_a_merge_queue_lane() {
    let (_root, orch) = row_fixture().await;
    let lane = insert_request(
        &orch,
        "queued",
        "consumer='merge_queue',requester_job_id=NULL,merge_queue_batch_id='b1',
         merge_queue_lane='rust-tests',merge_queue_recovery=1,merge_queue_isolation='batch'",
    )
    .await;
    let open = row(&orch, &lane).await;
    assert_eq!(
        open.merge_queue,
        Some(MergeQueueRowLane {
            batch_id: "b1".into(),
            lane: "rust-tests".into(),
            recovery: true,
            isolation: MergeQueueIsolation::Batch,
        })
    );
    for by in ["operator", "the merge of its requester's issue"] {
        assert_eq!(
            cancel_check_request(&orch, &orch.db.local, &open, by).await,
            Err(MERGE_QUEUE_CANCEL_REFUSAL.to_string())
        );
    }
    cancel_requests_of_stopped_job(&orch, "j").await;
    assert!(
        row(&orch, &lane).await.is_open(),
        "no requester stop reaches it"
    );

    let aborted = abort_merge_queue_batch(&orch, "b1", "ejected")
        .await
        .unwrap();
    assert_eq!(aborted, vec![lane.clone()]);
    let settled = row(&orch, &lane).await;
    assert_eq!(settled.state, "cancelled");
    assert!(settled
        .evidence
        .as_deref()
        .is_some_and(|evidence| evidence.contains("merge-queue:ejected")));
    assert!(abort_merge_queue_batch(&orch, "b1", "ejected")
        .await
        .unwrap()
        .is_empty());
}

/// A merge-queue lane's settlement wakes readiness only once the row has
/// left the open states, so a probe woken by that change alone finds the
/// lane free.
#[tokio::test]
async fn a_merge_queue_settlement_wakes_readiness_once_the_lane_is_free() {
    let (_root, orch) = row_fixture().await;
    insert_request(
        &orch,
        "queued",
        "consumer='merge_queue',requester_job_id=NULL,merge_queue_batch_id='b2',
         merge_queue_lane='rust-lint',merge_queue_recovery=0,merge_queue_isolation='shared'",
    )
    .await;
    let mut wake = orch.fleet.merge_queue_room_changes();
    wake.borrow_and_update();
    abort_merge_queue_batch(&orch, "b2", "ejected")
        .await
        .unwrap();
    assert!(
        wake.has_changed().unwrap(),
        "the settlement wakes readiness"
    );
    let open = orch
        .db
        .local
        .query_opt_text(
            format!(
                "SELECT id FROM check_requests
                  WHERE merge_queue_lane='rust-lint' AND state IN {OPEN_STATES}"
            ),
            (),
        )
        .await
        .unwrap();
    assert_eq!(open, None, "on that wake alone, the lane reads free");
}

/// A project whose `main` declares the compile suites `tests` and `lint`.
async fn readiness_fixture(bin: &str) -> BranchFixture {
    readiness_fixture_with(bin, "").await
}

/// [`readiness_fixture`], with `policy` (more `.cairn/config.yaml` keys)
/// declared beside the suites.
async fn readiness_fixture_with(bin: &str, policy: &str) -> BranchFixture {
    let policy = policy.to_string();
    branch_fixture_with(
        bin,
        move |repo| {
            use cairn_core_base::jj::testing::git;
            std::fs::create_dir_all(repo.join(".cairn")).unwrap();
            std::fs::write(
                repo.join(".cairn/config.yaml"),
                format!("checks:\n  tests:\n    command: cargo test\n    when: review\n  lint:\n    command: cargo clippy\n    when: review\n{policy}"),
            )
            .unwrap();
            git(repo, &["add", "-A"]);
            git(repo, &["commit", "-q", "-m", "declare suites"]);
        },
        "",
    )
    .await
}

/// Sealed `lanes` given as (lane key, suite, the machine an explicit selector
/// names).
fn sealed(lanes: &[(&str, &str, Option<&str>)]) -> Vec<SealedLane> {
    lanes
        .iter()
        .map(|(key, suite, machine)| SealedLane {
            lane_key: key.to_string(),
            suite: suite.to_string(),
            selection: RequestedSelection::Full,
            executor: machine.map(|name| cairn_common::executor_protocol::ExecutorSelector {
                name: Some(name.into()),
                ..Default::default()
            }),
        })
        .collect()
}

/// Readiness asks about the lanes submission would file: every suite of a
/// multi-suite batch, a lane its explicit selector routes to one machine
/// (ready only when that machine has room, however much room another has),
/// and an open batch found under the lane key its row was filed with.
#[tokio::test]
async fn readiness_models_each_sealed_lane_as_submission_files_it() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = readiness_fixture(&bin).await;
    let orch = &fixture.orch;
    let _alpha = orch.fleet.attach_reported_remote_for_test("alpha", "p");
    let _beta = orch.fleet.attach_reported_remote_for_test("beta", "p");
    let routed = sealed(&[
        ("tests", "tests", None),
        ("lint@beta", "lint", Some("beta")),
    ]);
    let unrouted = sealed(&[("tests", "tests", None), ("lint", "lint", None)]);
    let main = fixture.main.as_str();
    let ready = |lanes: Vec<SealedLane>| async move {
        merge_queue_pool_ready(orch, "p", main, MergeQueueIsolation::Shared, &lanes)
            .await
            .unwrap()
    };
    assert!(ready(routed.clone()).await);

    orch.fleet.announce_memory_for_test("beta", 1);
    assert!(
        !ready(routed.clone()).await,
        "the routed lane waits for beta, though alpha has room for it"
    );
    assert!(ready(unrouted.clone()).await);

    orch.fleet.announce_memory_for_test("beta", 512);
    orch.fleet.set_update_hold_for_test("beta", true);
    assert!(
        !ready(routed.clone()).await,
        "dispatch offers an updating beta nothing, however much room it announced"
    );
    assert!(ready(unrouted.clone()).await);
    orch.fleet.set_update_hold_for_test("beta", false);
    assert!(ready(routed.clone()).await);

    insert_request(
        orch,
        "queued",
        "consumer='merge_queue',requester_job_id=NULL,merge_queue_batch_id='earlier',
         merge_queue_lane='lint@beta',merge_queue_recovery=0,merge_queue_isolation='shared'",
    )
    .await;
    assert!(!ready(routed).await, "a batch is open on lint@beta");
    assert!(ready(unrouted).await);
}

/// Asking readiness records nothing about the project: a revision that sets
/// up and populates its worktree leaves the fleet's known requirements and
/// colocated routing as they were, since no lane may ever be filed.
#[tokio::test]
async fn readiness_records_nothing_a_revisions_policy_would_route_by() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = readiness_fixture_with(
        &bin,
        "setupCommands:\n  - bun install\nmaterialization:\n  populate:\n    copy: [.env]\n",
    )
    .await;
    let orch = &fixture.orch;
    let _alpha = orch.fleet.attach_reported_remote_for_test("alpha", "p");
    let lanes = sealed(&[("tests", "tests", None), ("lint", "lint", None)]);
    merge_queue_pool_ready(
        orch,
        "p",
        &fixture.main,
        MergeQueueIsolation::Shared,
        &lanes,
    )
    .await
    .unwrap();
    assert_eq!(
        orch.fleet.recorded_preparation_for_test("p"),
        (false, false),
        "no known requirements and no colocated population were recorded"
    );
}

/// A lane is priced as its execution would price it: by what its suite has
/// been learned to need on the machine, with a batch-isolated lane's
/// exclusive admission within its batch applied over that learned need.
#[tokio::test]
async fn readiness_prices_a_lane_by_its_learned_need_and_batch_admission() {
    const GIB: u64 = 1 << 30;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fixture = readiness_fixture(&bin).await;
    let orch = &fixture.orch;
    let _alpha = orch.fleet.attach_reported_remote_for_test("alpha", "p");
    orch.fleet.announce_memory_for_test("alpha", 48);
    let lanes = sealed(&[("tests", "tests", None)]);
    let batch = MergeQueueIsolation::Batch;
    let needs = || async {
        let wires =
            super::merge_queue::merge_queue_lane_wires(orch, "p", &fixture.main, batch, &lanes)
                .await
                .unwrap()
                .expect("no batch is open");
        let identity = wires[0].items[0]
            .process
            .command_resource_identity
            .clone()
            .expect("a configured suite names its identity");
        let mut needs = orch
            .fleet
            .merge_queue_lane_needs(orch, wires)
            .await
            .unwrap();
        (
            identity,
            needs.remove(0).remove("alpha").expect("alpha is offered"),
        )
    };
    let (identity, prior) = needs().await;
    let group = Some(super::merge_queue::companion_group("p", "readiness"));
    assert!(prior.exclusive && prior.companion_group == group);
    assert!(prior.memory_bytes < 48 * GIB);
    let ready = || async {
        merge_queue_pool_ready(orch, "p", &fixture.main, batch, &lanes)
            .await
            .unwrap()
    };
    assert!(ready().await);

    orch.fleet
        .seed_learned_peak_for_test(orch.db.local.clone(), "alpha", &identity, 64 * GIB)
        .await;
    let (_, learned) = needs().await;
    assert!(learned.memory_bytes >= 64 * GIB, "{}", learned.memory_bytes);
    assert!(
        learned.exclusive && learned.companion_group == group,
        "the batch's admission stands over the learned need"
    );
    assert!(!ready().await);
}

/// A row whose lane recorded before the restart takes that observation at
/// re-arm and runs nothing.
#[tokio::test]
async fn a_request_recorded_before_a_restart_takes_its_observation_and_runs_nothing() {
    let (_root, orch) = row_fixture().await;
    let id = insert_request(
        &orch,
        "running",
        &format!(
            "observation_id='source',commit_sha='source-commit',tree_hash='source-tree',input_hash='input',disposition='fresh',context_json='{RECOVERY_CONTEXT}'"
        ),
    )
    .await;
    let mut settled = subscribe_settlements();
    rearm_at_boot(&orch).await;
    let _ = tokio::time::timeout(std::time::Duration::from_secs(5), settled.changed()).await;
    let current = row(&orch, &id).await;
    assert_eq!(current.state, "recorded");
    assert_eq!(current.observation_id.as_deref(), Some("source"));
    assert!(current.request_id.is_none(), "nothing was submitted");
    assert!(!driving(&id));
}
/// The terminal guard writes an answer once: a second settlement of the same
/// request changes nothing.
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
/// What the operator or an agent does to the requester's session while its
/// request is in flight.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SessionAct {
    /// The operator edits a sent message: the replacement driver's stop.
    Edit,
    /// A message at `interrupt` urgency ends a generating turn.
    Interrupt,
}

/// Where the request's lane stands when the act lands.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum LaneAt {
    /// Offered to the machine, not yet claimed.
    Offered,
    /// Claimed and granted: the machine is running it.
    Granted,
}

/// Editing a sent message or interrupting a turn changes the conversation,
/// not the commit: a requested check filed before either act, whether its lane
/// is still offered or already granted, is never told to cancel, runs on the
/// machine, and settles `recorded` with its observation, told to the requester
/// once.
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
    use crate::execution::checks::write_check_stack_headroom::{commit, passed_batch};
    use cairn_common::executor_protocol::ExecutorMessage;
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
    crate::stack_headroom::within_budget(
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
            crate::projects::library_trust::trust_for_test(&local, "p").await;
            let search = Arc::new(
                cairn_core_base::storage::SearchIndex::open_or_create(config_dir.join("search"))
                    .unwrap(),
            );
            let orch = Orchestrator::builder(
                Arc::new(cairn_core_base::db::DbState::new(local.clone(), search)),
                Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
                config_dir.clone(),
                crate::surface_testing::surface_ports(),
            )
            .fixture_compute_budgets()
            .jj_binary_path(bin.clone())
            .build();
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
            // The machine claims the offered lane and is granted it.
            macro_rules! claim {
                () => {{
                    orch.fleet.handle_executor_message(
                        crate::fleet::COLOCATED_EXECUTOR_ID,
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

            // The act itself; whether the provider interrupt lands is not the
            // question, so its result is not.
            let _ = match act {
                SessionAct::Edit => {
                    crate::orchestrator::lifecycle::stop_session_with_confirmed_call_settlement(
                        &orch, "j-run", None,
                    )
                }
                SessionAct::Interrupt => crate::orchestrator::lifecycle::stop_session_internal(
                    &orch,
                    "j-run",
                    crate::orchestrator::lifecycle::StopReason::Message,
                ),
            };
            // A Stop's request cancel runs on a spawned task: give one the time
            // to land, and read every frame the machine was sent meanwhile.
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
                crate::fleet::COLOCATED_EXECUTOR_ID,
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

/// How the first runner ends in
/// [`a_filed_request_places_one_lane_and_survives_a_restart_before_its_grant`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum RunnerEnd {
    /// The process dies: its driver is gone without settling anything.
    Crash,
    /// The runner stops in order while the lane waits for a machine.
    Stop,
    /// The runner stops in order after the colocated machine was granted the
    /// lane and before it reported.
    StopWhileGranted,
    /// The runner stops in order after someone cancelled the request.
    StopAfterCancel,
}

/// Filing from an agent places exactly one thing on the fleet, the lane, and
/// no run batch. A runner restart before the lane produces a verdict, a crash
/// or an orderly stop, leaves the same request open, and the next boot
/// re-drives it, which then runs and records exactly once. A request someone
/// cancelled still settles cancelled.
#[test]
#[serial_test::serial(jj)]
fn a_filed_request_places_one_lane_and_survives_a_restart_before_its_grant() {
    use super::super::CheckConsumer::{Requested, Write};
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
fn filed_request_restart_before_grant_for(consumer: super::super::CheckConsumer, end: RunnerEnd) {
    use crate::execution::checks::write_check_stack_headroom::{commit, passed_batch};
    use cairn_common::executor_protocol::ExecutorMessage;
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
    crate::stack_headroom::within_budget("check request end to end", move || async move {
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
        crate::projects::library_trust::trust_for_test(&local, "p").await;
        let runner = |search: &str| {
            let search = Arc::new(
                cairn_core_base::storage::SearchIndex::open_or_create(config_dir.join(search))
                    .unwrap(),
            );
            Orchestrator::builder(
                Arc::new(cairn_core_base::db::DbState::new(local.clone(), search)),
                Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
                config_dir.clone(),
                crate::surface_testing::surface_ports(),
            )
            .fixture_compute_budgets()
            .jj_binary_path(bin.clone())
            .build()
        };

        // The first runner: the colocated machine is offered the lane and
        // never claims it.
        let first = runner("search-1");
        let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
        let first_generation = first.fleet.attach_announced_executor(sender);
        // The requester is a node, so filing arms its settle wake and every
        // settlement it hears is a `[Check request settled]` notice.
        seed_waiting_node(&first).await;
        let filed = if consumer == super::super::CheckConsumer::Requested {
            file_check_request(&first, spec("unit", Some("main")))
                .await
                .unwrap()
        } else {
            let contract = super::super::manual::resolve_manual_check_contract_snapshot(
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
            let producer = super::super::CheckProducer::new(
                super::super::CheckConsumer::Write,
                "never-granted-wave",
            );
            let mut item = super::super::manual::manual_check_batch_item(
                "unit",
                &contract.context.input_hash,
                &contract.configured_check,
                &contract.placement,
                contract.plan.resource_class,
                contract.plan.memory_class,
                contract.timeout_ms,
                crate::execution::cache::InfraScopes::head_only(
                    SUBJECT_JOB,
                    &contract.context.commit_sha,
                ),
                Vec::new(),
            );
            item.recording_plan = Some(super::super::CheckAdoptionRecordingPlan::new(
                &contract.plan,
                &contract.sealed_coordinate,
                SUBJECT_JOB,
                "never-granted-write",
                &[],
                &producer,
            ));
            let planned = super::super::PlannedCheckRequest {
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
                priority: crate::fleet::CellPriority::WriteCheck,
                env: Vec::new(),
                item,
                run_context: None,
                status_board: None,
                on_complete: None,
                seat: crate::fleet::seat::CheckSeat::Ordinary,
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

        if end == RunnerEnd::StopWhileGranted {
            first.fleet.handle_executor_message(
                crate::fleet::COLOCATED_EXECUTOR_ID,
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
                if consumer == super::super::CheckConsumer::Requested {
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

        // The runner is gone: its driver and its in-memory fleet with it.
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
                crate::fleet::COLOCATED_EXECUTOR_ID,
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
                crate::fleet::COLOCATED_EXECUTOR_ID,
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
        // The notice is routed after the terminal write; the driver returns
        // once it has been.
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
            count("SELECT COUNT(*) FROM check_result_observations WHERE check_name='unit'").await,
            1,
            "recorded once"
        );
        assert!(!observation.is_empty());
        assert_eq!(count("SELECT COUNT(*) FROM run_batch_detached").await, 0);
        if consumer == super::super::CheckConsumer::Requested {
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
    use crate::issues::status::SettlementOutcome;
    use crate::transitions::Resolution;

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
async fn resolution_reports_pending_until_the_request_driver_closes_its_lane() {
    use crate::issues::status::SettlementOutcome;
    use crate::transitions::Resolution;

    let (_root, orch) = row_fixture().await;
    let id = insert_request(&orch, "running", "request_id='resolution-lane'").await;
    let driver = cairn_common::task::spawn(std::future::pending::<()>());
    DRIVERS
        .lock()
        .unwrap()
        .insert(id.clone(), driver.abort_handle());
    let jobs = vec!["j".to_string()];
    let report = settle_requests_for_resolution(&orch, &orch.db.local, &jobs, Resolution::Closed)
        .await
        .unwrap();
    assert_eq!(report.len(), 1);
    assert_eq!(report[0].outcome, SettlementOutcome::CleanupPending);
    assert!(row(&orch, &id).await.is_open());
    forget_driver_for_test(&id);
    let report = settle_requests_for_resolution(&orch, &orch.db.local, &jobs, Resolution::Closed)
        .await
        .unwrap();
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
        // Attribution deliberately gives no clue to filing cadence.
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

/// The requester node of `row_fixture`'s requests, with a run a wake can reach.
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

/// Run job `j`'s checks wait on `ids`, armed `armed_ago_ms` ago, for at most
/// `patience`: its answer, or `None` while it is still waiting.
async fn wait_on_requests(
    orch: &Orchestrator,
    uri: &str,
    ids: &[String],
    armed_ago_ms: i64,
    patience: std::time::Duration,
) -> Option<serde_json::Value> {
    use crate::runs::durable_suspend::{Condition, Record};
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
        crate::runs::owned_wait::trigger(orch.clone(), orch.db.local.clone(), record),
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

/// cairn/8286, from the 12-05 specimen (check-requests/49219: 827 refusals,
/// its builder parked six and a half hours). A wait on a request no machine
/// takes answers `not_placed` once the bound passes, with the request's own
/// refusal count and per-machine reasons, and leaves the request queued. A
/// fresh wait on it is not answered at once however long it has queued, and
/// answers again after the bound with the reasons as they stand then. The
/// verdict that finally comes wakes the agent exactly once.
#[tokio::test]
async fn an_unplaced_request_resumes_its_waiter_and_its_verdict_still_wakes_it_once() {
    use super::NOT_PLACED_BOUND_MS;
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

    // Waiting again restarts the bound: queued for hours, still not answered now.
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

/// A request a machine is running is never answered `not_placed`, however
/// long its suite takes.
#[tokio::test]
async fn a_running_request_never_resumes_its_waiter_early() {
    use super::NOT_PLACED_BOUND_MS;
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

/// Every settle notice delivered so far, by content.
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

/// A second node, `x`, a wake can reach: the subscriber that is not the
/// requester.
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

/// cairn/8322: a requester that files a check and ends its turn is woken with
/// the outcome, once. Filing arms the wake; the notice carries the suite, the
/// verdict, the test counts and the observation; replaying the settlement, or
/// the boot pass that recovers a settlement a restart cut off, tells nothing
/// more.
#[tokio::test]
async fn a_requester_that_ends_its_turn_is_woken_once_with_the_outcome() {
    let (_root, orch) = row_fixture().await;
    seed_waiting_node(&orch).await;
    let filing = spec("rust-tests", None);
    let key = open_key(&filing, "rust-tests", &Coordinate::Unresolved);
    let id = insert_request(
        &orch,
        "running",
        &format!("open_key='{key}', cadence='requested', context_json='{RECOVERY_CONTEXT}'"),
    )
    .await;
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

    crate::execution::cache::attach_manual_check_observation(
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
    // A restart between the settle write and its routing leaves the wake
    // armed; the boot pass routes it, and the receipt keeps it one notice.
    crate::orchestrator::wakes::hand_settle_wake_to(&orch, "j", &filed.uri)
        .await
        .unwrap();
    delivery::announce_cut_off_settlements(&orch).await;
    assert_eq!(settle_notices(&orch).await.len(), 1, "told once");
}

/// A requester parked in a `waitFor` on its request when it settles is
/// answered by the wait, so it gets no notice; another node that subscribed
/// to the request is told once. A cancelled request says it has no verdict.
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
    crate::orchestrator::wakes::hand_settle_wake_to(&orch, "j", &uri)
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
    // Why no machine took a request that is cancelled is nothing its reader
    // can act on: the count stands, the reasons do not.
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

/// Subscribing to a request that has already settled fires at once, and an
/// address that names no request is refused, naming it.
#[tokio::test]
async fn a_subscription_to_a_settled_request_fires_at_once() {
    let (_root, orch) = row_fixture().await;
    seed_waiting_node(&orch).await;
    seed_watching_node(&orch).await;
    let id = insert_request(
        &orch,
        "failed",
        r#"outcome_json='{"state":"failed","error":"runner refused"}',evidence='runner refused'"#,
    )
    .await;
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

/// A requester that ends while its request is still open (its issue merges,
/// or it is stopped) is told nothing, and no settle wake outlives it: the
/// resolution and the stop take it back after cancelling the request.
#[tokio::test]
async fn an_ending_requester_leaves_no_settle_wake_behind() {
    use crate::transitions::Resolution;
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
    crate::orchestrator::wakes::hand_settle_wake_to(&orch, "j", &merged_uri)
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
    crate::orchestrator::wakes::hand_settle_wake_to(&orch, "j", &stopped_uri)
        .await
        .unwrap();
    cancel_requests_of_stopped_job(&orch, "j").await;
    assert_eq!(row(&orch, &stopped).await.state, "cancelled");
    assert_eq!(armed(stopped_uri).await, 0, "the stop took the wake back");
    assert!(settle_notices(&orch).await.is_empty(), "nothing was told");
}

/// What is already recorded for the requested suite at the exact commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Recorded {
    /// A complete code red from a turn-end lane's filtered selection.
    Red,
    /// The same red, with the request filed `retry:true`.
    RedWithRetry,
    /// An infrastructure stop: not a verdict.
    InfrastructureStop,
}

/// A request for a suite and exact commit whose newest complete verdict is a
/// code red is answered with that observation, whatever selection it ran, and
/// nothing is placed. `retry:true` runs the suite afresh, and a recorded
/// infrastructure stop is no verdict, so it runs too.
#[test]
#[serial_test::serial(jj)]
fn a_recorded_red_at_the_exact_commit_answers_a_request_unless_retried_or_infrastructure() {
    for recorded in [
        Recorded::Red,
        Recorded::RedWithRetry,
        Recorded::InfrastructureStop,
    ] {
        request_against_recorded(recorded);
    }
}

fn request_against_recorded(recorded: Recorded) {
    use crate::execution::checks::write_check_stack_headroom::commit;
    use cairn_common::executor_protocol::ExecutorMessage;
    use cairn_core_base::jj::tests::{init_project, jj_bin};
    let Some(bin) = jj_bin() else {
        return;
    };
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let repo = project.path().to_path_buf();
    init_project(&repo);
    let head = commit(
        &repo,
        &[(
            ".cairn/config.yaml",
            "checks:\n  unit:\n    command: echo ok\n    when: review\n",
        )],
        "declare unit",
    );
    crate::stack_headroom::within_budget("check request against the record", move || async move {
        let config_dir = home.path().to_path_buf();
        let local = Arc::new(
            cairn_core_base::storage::LocalDb::open_migrated_for_test(config_dir.join("checks.db"))
                .await
                .unwrap(),
        );
        let failure_kind = match recorded {
            Recorded::InfrastructureStop => "'infrastructure'",
            Recorded::Red | Recorded::RedWithRetry => "NULL",
        };
        local
            .execute_script(format!(
                "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('ws','w',1,1);
                 INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
                   VALUES('p','ws','P','proj','{}','main',1,1);
                 INSERT INTO jobs(id,project_id,branch,status,created_at,updated_at)
                   VALUES('j','p','agent/requester','running',1,1);
                 INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                     environment_fingerprint,exit_code,verdict,failure_kind,complete,reusable,parser_version,
                     result_schema_version,ran_at,duration_ms,cadence,output_tail,verdict_platform,selection)
                   VALUES('turn-end-red','p','{head}','tree','unit','filtered-selection-key','env',1,'failed',
                     {failure_kind},1,1,1,1,1000,10,'review','unit failed','{}','filtered');",
                repo.to_string_lossy(),
                crate::execution::check_identity::gating_platform(),
            ))
            .await
            .unwrap();
        crate::projects::library_trust::trust_for_test(&local, "p").await;
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(config_dir.join("search"))
                .unwrap(),
        );
        let orch = Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(local.clone(), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            config_dir.clone(),
            crate::surface_testing::surface_ports(),
        )
        .fixture_compute_budgets()
        .jj_binary_path(bin.clone())
        .build();
        let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
        orch.fleet.attach_announced_executor(sender);
        let mut request = spec("unit", Some("main"));
        request.retry = recorded == Recorded::RedWithRetry;
        let filed = file_check_request(&orch, request).await.unwrap();

        if recorded != Recorded::Red {
            tokio::time::timeout(std::time::Duration::from_secs(120), async {
                loop {
                    if let Some(ExecutorMessage::Offer { .. }) = machine.recv().await {
                        return;
                    }
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{recorded:?}: the request runs the suite afresh"));
            let open = load_request(&local, "p", &filed.id).await.unwrap().unwrap();
            assert!(open.is_open(), "{recorded:?}: {:?}", open.evidence);
            assert!(open.observation_id.is_none(), "{recorded:?}");
            return;
        }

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
        .expect("the request settles from the record");
        let answered = load_request(&local, "p", &filed.id).await.unwrap().unwrap();
        assert_eq!(answered.state, "recorded", "{:?}", answered.evidence);
        assert_eq!(answered.commit_sha.as_deref(), Some(head.as_str()));
        assert_eq!(answered.observation_id.as_deref(), Some("turn-end-red"));
        assert!(answered.request_id.is_none(), "nothing was submitted");
        while let Ok(Some(frame)) =
            tokio::time::timeout(std::time::Duration::from_millis(500), machine.recv()).await
        {
            assert!(
                !matches!(frame, ExecutorMessage::Offer { .. }),
                "nothing is placed for a request the record answers"
            );
        }
        let answer = request_answer(&orch, local.clone(), &answered)
            .await
            .unwrap();
        let words = verdict_words(&answer);
        assert!(
            words.starts_with("answered from the record: unit already failed"),
            "{words}"
        );
        assert!(
            words.contains("cairn://p/proj/check-observations/"),
            "{words}"
        );
        assert!(words.contains("retry:true"), "{words}");
        assert_eq!(
            local
                .query_one(
                    "SELECT COUNT(*) FROM check_result_observations WHERE check_name='unit'",
                    (),
                    |row| row.i64(0),
                )
                .await
                .unwrap(),
            1,
            "no new observation"
        );
    });
}

/// What is already recorded for the suite at the request's tree.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WholeSuite {
    /// A whole-suite green of a check whose related run filters its whole.
    Green,
    /// The same green, but with tests deferred: not the whole suite.
    Deferred,
    /// A whole-suite row that executed no test: never green.
    NoTests,
    /// A whole-suite green of a check outside the list.
    OutsideTheList,
}

/// A related request at a tree whose whole suite already passed is answered
/// from that row and places nothing, for a check whose related selection is a
/// filter of its whole suite. A row with tests deferred, a row that ran no
/// test, and a check outside the list each run afresh.
#[test]
#[serial_test::serial(jj)]
fn a_whole_suite_green_at_the_tree_answers_a_related_request() {
    for recorded in [
        WholeSuite::Green,
        WholeSuite::Deferred,
        WholeSuite::NoTests,
        WholeSuite::OutsideTheList,
    ] {
        related_request_against_whole_suite(recorded);
    }
}

fn related_request_against_whole_suite(recorded: WholeSuite) {
    use crate::execution::checks::write_check_stack_headroom::commit;
    use cairn_common::executor_protocol::ExecutorMessage;
    use cairn_core_base::jj::tests::{git, init_project, jj_bin};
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
            "checks:\n  rust-tests:\n    command: echo {changedFiles}\n    fullCommand: echo all\n    executor: {requiredToolchains: [bun]}\n    when: review\n  unit:\n    command: echo {changedFiles}\n    fullCommand: echo all\n    executor: {requiredToolchains: [bun]}\n    when: review\n",
        )],
        "declare the suites",
    );
    git(&repo, &["checkout", "-q", "-b", "agent/requester"]);
    let head = commit(&repo, &[("shared.rs", "changed\n")], "change");
    git(&repo, &["checkout", "-q", "main"]);
    let suite = match recorded {
        WholeSuite::OutsideTheList => "unit",
        _ => "rust-tests",
    };
    crate::stack_headroom::within_budget(
        "related request against a whole-suite green",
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
            crate::projects::library_trust::trust_for_test(&local, "p").await;
            let search = Arc::new(
                cairn_core_base::storage::SearchIndex::open_or_create(config_dir.join("search"))
                    .unwrap(),
            );
            let orch = Orchestrator::builder(
                Arc::new(cairn_core_base::db::DbState::new(local.clone(), search)),
                Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
                config_dir.clone(),
                crate::surface_testing::surface_ports(),
            )
            .fixture_compute_budgets()
            .jj_binary_path(bin.clone())
            .build();
            // The whole-suite row carries what the planner keys this request's
            // contract with: its tree and its verdict environment.
            let contract = super::super::manual::resolve_manual_check_contract_snapshot(
                &orch,
                "j",
                suite,
                super::super::classify_manual_check_revision(&orch, "j", &head)
                    .await
                    .unwrap(),
                None,
                None,
                RequestedSelection::Related,
            )
            .await
            .unwrap();
            assert!(
                contract.related.is_some(),
                "the request runs a related selection"
            );
            let tree = contract.context.tree_hash.clone();
            let environment =
                super::super::planning::effective_verdict_environment_hash(&contract.plan, &[]);
            let (passed, deferred) = match recorded {
                WholeSuite::NoTests => (0, 0),
                WholeSuite::Deferred => (9, 3),
                _ => (9, 0),
            };
            local
                .execute_script(format!(
                    "INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                         environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,
                         result_schema_version,ran_at,duration_ms,cadence,output_tail,verdict_platform,selection,
                         deferred_count,runner_build_id,check_semantics_id,verdict_environment_hash,config_source,defined_by_commit_sha,verdict_result_json)
                       VALUES('main-full','p','main-commit','{tree}','{suite}','whole-suite-key','env',0,'passed',
                         1,1,1,1,1000,10,'main','all passed','{}','full',{deferred},'{}','{}','{environment}','in_tree','main-commit',
                         '{{\"parser\":\"nextest\",\"complete\":true,\"selection\":\"full\",\"passed\":{passed},\"failed\":0,\"skipped\":0,\"failures\":[]}}');",
                    crate::execution::check_identity::gating_platform(),
                    // Recorded by another build with this build's check
                    // semantics, which must still answer.
                    "source-v1:another-build",
                    cairn_checkenv::check_semantics_identity(),
                ))
                .await
                .unwrap();
            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            let generation = orch.fleet.attach_executor_with_toolchains(sender, &["bun"]);
            orch.fleet
                .announce_room_for_test(crate::fleet::COLOCATED_EXECUTOR_ID, generation);
            let filed = file_check_request(&orch, spec(suite, Some(&head)))
                .await
                .unwrap();

            if recorded != WholeSuite::Green {
                tokio::time::timeout(std::time::Duration::from_secs(120), async {
                    loop {
                        if let Some(ExecutorMessage::Offer { .. }) = machine.recv().await {
                            return;
                        }
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("{recorded:?}: the request runs its selection afresh"));
                let open = load_request(&local, "p", &filed.id).await.unwrap().unwrap();
                assert!(open.is_open(), "{recorded:?}: {:?}", open.evidence);
                assert!(open.observation_id.is_none(), "{recorded:?}");
                // The resolution that gave the row its key gave it, in the same
                // write, the environment a landing verdict is reused under.
                let (key, reuse_environment) = local
                    .query_one(
                        "SELECT input_hash, reuse_environment_hash FROM check_requests WHERE id=?1",
                        (filed.id.clone(),),
                        |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
                    )
                    .await
                    .unwrap();
                assert!(key.is_some(), "{recorded:?}: resolved");
                assert_eq!(
                    reuse_environment.as_deref(),
                    Some(environment.as_str()),
                    "{recorded:?}"
                );
                return;
            }

            tokio::time::timeout(std::time::Duration::from_secs(120), async {
                loop {
                    let mut settled = subscribe_settlements();
                    let row = load_request(&local, "p", &filed.id).await.unwrap().unwrap();
                    if !row.is_open() {
                        return;
                    }
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_millis(500),
                        settled.changed(),
                    )
                    .await;
                }
            })
            .await
            .expect("the request settles from the whole-suite record");
            let answered = load_request(&local, "p", &filed.id).await.unwrap().unwrap();
            assert_eq!(answered.state, "recorded", "{:?}", answered.evidence);
            assert_eq!(answered.observation_id.as_deref(), Some("main-full"));
            assert!(answered.request_id.is_none(), "nothing was submitted");
            while let Ok(Some(frame)) =
                tokio::time::timeout(std::time::Duration::from_millis(500), machine.recv()).await
            {
                assert!(
                    !matches!(frame, ExecutorMessage::Offer { .. }),
                    "nothing is placed for a request the whole suite answers"
                );
            }
            let answer = request_answer(&orch, local.clone(), &answered)
                .await
                .unwrap();
            let words = verdict_words(&answer);
            assert!(
                words.starts_with(
                    "answered from the record: rust-tests passed the whole suite at this tree"
                ),
                "{words}"
            );
            assert!(
                words.contains("not a run of this request's selection"),
                "{words}"
            );
            assert!(words.contains("retry:true"), "{words}");
        },
    );
}

#[test]
fn newer_own_head_filing_withdraws_an_unclaimed_offer() {
    use cairn_common::executor_protocol::ExecutorMessage;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    crate::stack_headroom::within_budget("supersede a queued check request", move || async move {
        let os = std::env::consts::OS;
        let other = if os == "linux" { "macos" } else { "linux" };
        let fixture = behind_base_fixture_with_platforms(&bin, os, other).await;
        let orch = &fixture.orch;
        let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
        let generation = orch.fleet.attach_announced_executor(sender);

        let old = file_check_request(orch, spec("unit", None)).await.unwrap();
        let (entry_id, queued) = tokio::time::timeout(std::time::Duration::from_secs(60), async {
            let entry = loop {
                if let ExecutorMessage::Offer { entry_id, .. } = machine.recv().await.unwrap() {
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

        // The fleet has the consumer even if its asynchronous progress
        // writer has not yet committed the submission ID or queued state.
        orch.db
            .local
            .execute(
                "UPDATE check_requests SET state='accepted',request_id=NULL WHERE id=?1",
                (old.id.clone(),),
            )
            .await
            .unwrap();

        // The carried head is already the branch's new logical head.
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
            crate::fleet::COLOCATED_EXECUTOR_ID,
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
    });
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

/// A paced filing's mark does not hold an ordinary filer that joins it
/// deferred; a paced filing joining an ordinary request does not demote it.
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
    use crate::execution::checks::write_check_stack_headroom::assert_state;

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
        &drive_fresh(&orch, db, "size-only", None),
    );
    assert_state(
        "file_check_request",
        FILE_STATE,
        &file_check_request(&orch, spec("unit", None)),
    );
    assert_state(
        "file_requested",
        FILE_REQUESTED_STATE,
        &file_requested(&orch, spec("unit", None), "unit".to_string()),
    );
    let progress: super::super::manual::ManualCheckProgress = Arc::new(|_| {});
    assert_state(
        "run_manual_configured_check_with_progress",
        MANUAL_STATE,
        &super::super::run_manual_configured_check_with_progress(
            &orch,
            SUBJECT_JOB,
            super::super::ManualCheckRequest {
                check_name: "unit",
                revision: ManualCheckRevision::OwnHead,
                placement: None,
                retry: false,
                selection: RequestedSelection::Related,
                check_request: None,
                seat: super::super::ManualSeat::Chosen(crate::fleet::seat::CheckSeat::Ordinary),
            },
            progress,
        ),
    );
}
