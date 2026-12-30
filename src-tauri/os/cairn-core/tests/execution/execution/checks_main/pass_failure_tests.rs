use cairn_config::project_source::ConfigRevision;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use std::sync::Arc;

use super::{count_rows, notifying_orchestrator};
use cairn_checks::cadence_rows::*;
use cairn_checks::incident_evidence::{persist_incident_intents, IncidentDraft};
use cairn_checks::main_cadence::pass_failure::*;
use cairn_checks::main_cadence::*;
use cairn_checks::main_report::*;

const MESSAGES: &str =
    "SELECT COUNT(*) FROM messages WHERE channel_type='thread' AND sender_name='main cadence'";
const OPEN_ISSUES: &str = "SELECT COUNT(*) FROM issues WHERE closed_at IS NULL";

fn lane(check: &str, notify: &str) -> CadenceLane {
    CadenceLane {
        counts: Vec::new(),
        compile_evidence: false,
        check: check.into(),
        platform: "linux".into(),
        notify: notify.into(),
        verdict: LaneVerdict::Exit,
    }
}

fn lanes() -> Vec<CadenceLane> {
    vec![
        lane("api", "testing"),
        lane("lint", "testing"),
        lane("site", "web"),
        lane("typecheck", "testing"),
    ]
}

async fn fixture(root: &tempfile::TempDir) -> (Orchestrator, Arc<LocalDb>) {
    let (orch, db) = notifying_orchestrator(root).await;
    db.execute_script(
        "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
           VALUES('web','p','web','active','none',1,1);",
    )
    .await
    .unwrap();
    (orch, db)
}

async fn fail(orch: &Orchestrator, db: &LocalDb, cause: &str) {
    report(&orch.checks_host(), db, "p", "cairn", &lanes(), cause, None).await;
}

async fn told(db: &LocalDb, thread: &str) -> Vec<String> {
    db.query_all(
        "SELECT content FROM messages WHERE channel_type='thread' AND channel_id=?1
           AND sender_name='main cadence' ORDER BY rowid",
        (thread.to_string(),),
        |row| row.text(0),
    )
    .await
    .unwrap()
}

async fn child_thread_fixture(root: &tempfile::TempDir) -> (Orchestrator, Arc<LocalDb>) {
    let (orch, db) = fixture(root).await;
    db.execute_script(
        "INSERT INTO threads(id,project_id,parent_thread_id,name,status,attention,created_at,updated_at)
           VALUES('child','p','web','uptime','active','none',1,1),
                 ('namesake','p',NULL,'uptime','active','none',1,1);",
    )
    .await
    .unwrap();
    (orch, db)
}

async fn only_the_child_was_told(db: &LocalDb) -> String {
    let mut child = told(db, "child").await;
    assert_eq!(child.len(), 1, "{child:#?}");
    for other in ["web", "namesake", "testing"] {
        assert_eq!(told(db, other).await, Vec::<String>::new(), "{other}");
    }
    assert_eq!(
        db.query_all("SELECT parent_thread_id FROM issues", (), |row| row
            .opt_text(0))
            .await
            .unwrap(),
        [Some("child".to_string())]
    );
    child.remove(0)
}

#[tokio::test]
async fn a_lane_that_notifies_a_child_thread_tells_and_files_under_that_child() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = child_thread_fixture(&root).await;
    report(
        &orch.checks_host(),
        &db,
        "p",
        "cairn",
        &[lane("site", "web/uptime")],
        "config.yaml failed to parse",
        None,
    )
    .await;
    let notice = only_the_child_was_told(&db).await;
    assert!(
        notice.contains("- Incident: cairn://p/cairn/1\n"),
        "{notice}"
    );
}

#[tokio::test]
async fn a_resumed_filing_tells_the_child_thread_that_owns_the_issue() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = child_thread_fixture(&root).await;
    db.execute("UPDATE projects SET repo_path='' WHERE id='p'", ())
        .await
        .unwrap();
    persist_incident_intents(
        &db,
        "p",
        &[IncidentDraft {
            fingerprint: "fingerprint".into(),
            identity: "cadence-pass".into(),
            signature: "signature".into(),
            class: "infrastructure".into(),
            title: "Main infrastructure".into(),
            body: "evidence".into(),
            owner_uri: Some("cairn://p/cairn/t/web/uptime".into()),
            existing_issue_uri: None,
            event_key: "event".into(),
            observation_id: None,
            observed_at: Some(1),
        }],
        &cairn_core_base::issues::authorship::installation_machine_authorship("fixture-device", 1)
            .unwrap(),
        1,
    )
    .await
    .unwrap();
    arm_all_current(&orch.checks_host(), Trigger::ScheduledBackstop.into())
        .await
        .unwrap();
    let notice = only_the_child_was_told(&db).await;
    assert!(notice.contains("- cairn://p/cairn/1"), "{notice}");
}

#[tokio::test]
async fn a_failed_pass_is_one_notice_per_thread_and_one_incident() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = fixture(&root).await;
    fail(&orch, &db, "config.yaml failed to parse at line 7").await;

    let testing = told(&db, "testing").await;
    let web = told(&db, "web").await;
    assert_eq!((testing.len(), web.len()), (1, 1), "{testing:#?} {web:#?}");
    assert!(
        testing[0].starts_with("🚨 **MAIN CADENCE DID NOT COMPLETE · whole pass · 3 lanes**")
            && testing[0]
                .contains("- Affected lanes (3): api · linux, lint · linux, typecheck · linux\n"),
        "{}",
        testing[0]
    );
    assert_eq!(testing[0].matches("failed to parse at line 7").count(), 1);
    assert!(
        web[0].contains("- Affected lanes (1): site · linux\n"),
        "{}",
        web[0]
    );
    for notice in [&testing[0], &web[0]] {
        assert!(
            notice.contains("- Incident: cairn://p/cairn/1\n"),
            "{notice}"
        );
    }
    for (table, expected) in [
        ("issues", 1),
        ("main_incidents", 1),
        ("main_incident_evidence", 1),
        ("main_incident_sources", 0),
    ] {
        assert_eq!(
            count_rows(&db, &format!("SELECT COUNT(*) FROM {table}")).await,
            expected,
            "{table}"
        );
    }
    let outcomes = last_outcomes(&orch.checks_host(), "p");
    assert_eq!(outcomes.len(), 4);
    assert!(outcomes.iter().all(|outcome| {
        outcome.summary == "did not complete (death)"
            && outcome.row.is_none()
            && outcome.tip.is_none()
    }));
    assert_eq!(orch.main_cadence.lock().unwrap().standing.len(), 4);

    fail(&orch, &db, "config.yaml failed to parse at line 7").await;
    assert_eq!(
        count_rows(&db, MESSAGES).await,
        2,
        "an unchanged cause is quiet"
    );
    fail(&orch, &db, "default head 'main' is unresolvable").await;
    assert_eq!(
        count_rows(&db, MESSAGES).await,
        4,
        "a changed cause is news"
    );
    assert_eq!(count_rows(&db, "SELECT COUNT(*) FROM issues").await, 1);
    assert_eq!(
        count_rows(&db, "SELECT COUNT(*) FROM main_incidents").await,
        1
    );
    assert_eq!(
        count_rows(&db, "SELECT COUNT(*) FROM main_incident_evidence").await,
        3,
        "every failure is kept as evidence"
    );
}

#[tokio::test]
async fn an_unchanged_failure_reminds_each_thread_once_an_hour() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = fixture(&root).await;
    fail(&orch, &db, "broken").await;
    for standing in orch.main_cadence.lock().unwrap().standing.values_mut() {
        standing.woke_ms -= SILENCE_BOUND_MS;
    }
    fail(&orch, &db, "broken").await;
    for thread in ["testing", "web"] {
        let told = told(&db, thread).await;
        assert_eq!(told.len(), 2, "{told:#?}");
        assert!(told[1].contains("MAIN CADENCE STILL HELD · whole pass"));
    }
}

#[tokio::test]
async fn an_undelivered_notice_leaves_its_lanes_owed() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = fixture(&root).await;
    db.execute("UPDATE threads SET name='elsewhere' WHERE id='web'", ())
        .await
        .unwrap();
    fail(&orch, &db, "broken").await;
    assert_eq!(told(&db, "testing").await.len(), 1);
    let standing: Vec<String> = orch
        .main_cadence
        .lock()
        .unwrap()
        .standing
        .keys()
        .map(|(_, (check, _))| check.clone())
        .collect();
    assert!(!standing.contains(&"site".to_string()), "{standing:?}");
    assert_eq!(standing.len(), 3);
}

#[tokio::test]
async fn a_pass_cancelled_by_restart_files_nothing_and_tells_each_thread_once() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = fixture(&root).await;
    report(
        &orch.checks_host(),
        &db,
        "p",
        "cairn",
        &lanes(),
        "the runner is stopping",
        Some(1),
    )
    .await;
    for thread in ["testing", "web"] {
        let told = told(&db, thread).await;
        assert_eq!(told.len(), 1, "{told:#?}");
        assert!(told[0].contains("CANCELLED BY RESTART"), "{}", told[0]);
    }
    for table in ["issues", "main_incidents", "main_incident_evidence"] {
        assert_eq!(
            count_rows(&db, &format!("SELECT COUNT(*) FROM {table}")).await,
            0,
            "{table}"
        );
    }
}

#[tokio::test]
async fn recovery_closes_the_incident_without_turning_lanes_green() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = fixture(&root).await;
    fail(&orch, &db, "broken").await;
    let issue = db
        .query_opt_text("SELECT id FROM issues", ())
        .await
        .unwrap()
        .unwrap();
    db.execute(
        "INSERT INTO jobs(id,project_id,issue_id,node_name,status,created_at,updated_at)
         VALUES('fixer','p',?1,'builder','pending',1,1)",
        (issue.clone(),),
    )
    .await
    .unwrap();
    recovered(&orch.checks_host(), "p").await;
    assert_eq!(
        count_rows(&db, OPEN_ISSUES).await,
        1,
        "live work keeps it open"
    );
    db.execute("UPDATE jobs SET status='complete' WHERE id='fixer'", ())
        .await
        .unwrap();

    recovered(&orch.checks_host(), "p").await;
    assert_eq!(count_rows(&db, OPEN_ISSUES).await, 0);
    assert_eq!(
        count_rows(
            &db,
            "SELECT COUNT(*) FROM comments WHERE content LIKE '%Cairn closed it%'"
        )
        .await,
        1
    );
    assert!(last_outcomes(&orch.checks_host(), "p")
        .iter()
        .all(|outcome| outcome.summary == "did not complete (death)"));
    assert_eq!(
        orch.main_cadence.lock().unwrap().standing.len(),
        4,
        "each lane stays unobserved until its own row"
    );

    db.execute("UPDATE issues SET closed_at=closed_at-60", ())
        .await
        .unwrap();
    fail(&orch, &db, "broken again").await;
    assert_eq!(count_rows(&db, "SELECT COUNT(*) FROM issues").await, 2);
    assert_eq!(count_rows(&db, OPEN_ISSUES).await, 1, "a recurrence is new");
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn live_cadence_reads_recorded_origin_and_reports_unavailable_config() {
    use cairn_core::projects::default_branch::testing::git;

    let mut fixture = cairn_core::projects::default_branch::testing::fixture().await;
    fixture.orch.jj_binary_path =
        cairn_vcs::jj::testing::resolve_jj().expect("real jj is required");
    let (orch, repo) = (&fixture.orch, &fixture.repo);
    let db = &orch.db.local;
    for name in ["testing", "web"] {
        db.execute(
            "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
             VALUES(?1,'p',?1,'active','none',1,1)",
            (name,),
        )
        .await
        .unwrap();
    }
    cairn_core::projects::library_trust::trust_for_test(db, "p").await;
    let platform = if std::env::consts::OS == "linux" {
        "macos"
    } else {
        "linux"
    };
    let check = |name: &str, notify: &str| {
        format!("  {name}:\n    command: 'true'\n    verdictPlatforms: [{platform}]\n    mainCadence:\n      platforms: [{platform}]\n      notify: {notify}\n")
    };
    let good = format!(
        "checks:\n{}{}{}",
        check("api", "testing"),
        check("lint", "testing"),
        check("site", "web")
    );
    let remote = tempfile::tempdir().unwrap();
    git(&["init", "-q", "--bare", "-b", "main"], remote.path());
    git(
        &["remote", "add", "origin", remote.path().to_str().unwrap()],
        repo,
    );
    let config = repo.join(".cairn/config.yaml");
    std::fs::create_dir_all(config.parent().unwrap()).unwrap();
    let stale = format!("defaultBranch: stale\nchecks:\n{}", check("stale", "web"));
    std::fs::write(&config, &stale).unwrap();
    git(&["add", ".cairn/config.yaml"], repo);
    git(&["commit", "-qm", "stale local config"], repo);
    git(&["push", "-q", "origin", "main"], repo);
    git(&["switch", "-qc", "operator-feature"], repo);
    git(
        &["commit", "-q", "--allow-empty", "-m", "operator work"],
        repo,
    );
    let local_refs = || {
        let output = std::process::Command::new("git")
            .args(["rev-parse", "HEAD", "refs/heads/main"])
            .current_dir(repo)
            .output()
            .unwrap();
        assert!(output.status.success());
        output.stdout
    };
    let before = local_refs();

    let writer = remote.path().join("writer");
    git(
        &[
            "clone",
            "-q",
            remote.path().to_str().unwrap(),
            writer.to_str().unwrap(),
        ],
        repo,
    );
    git(&["config", "user.email", "t@e.com"], &writer);
    git(&["config", "user.name", "T"], &writer);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let land = |text: Option<&str>| {
        if let Some(text) = text {
            std::fs::write(writer.join(".cairn/config.yaml"), text).unwrap();
            git(&["add", ".cairn/config.yaml"], &writer);
        } else {
            git(&["rm", "-q", ".cairn/config.yaml"], &writer);
        }
        git(&["commit", "-qm", "merged config"], &writer);
        git(&["push", "-q", "origin", "main"], &writer);
        git(&["fetch", "-q", "origin"], repo);
        cairn_core_base::jj::ensure_project_store_with_default(
            &jj,
            &fixture.store(),
            repo,
            Some("main"),
        )
        .unwrap();
    };
    let host = &orch.checks_host();
    let pass = || {
        attempt_pass(
            host,
            "p",
            repo.to_str().unwrap(),
            "main",
            Trigger::Merge.into(),
            &LaneScope::All,
        )
    };
    let open = || {
        count_rows(
            db,
            "SELECT COUNT(*) FROM main_incidents m JOIN issues i ON i.id=m.issue_id
              WHERE m.identity='cadence-pass' AND i.closed_at IS NULL",
        )
    };

    let attempt = || {
        run_pass(
            host,
            "p",
            repo.to_str().unwrap(),
            "stale",
            Trigger::Merge.into(),
            &LaneScope::All,
        )
    };
    assert!(matches!(
        attempt().await,
        Err(PassFailure { cause, .. }) if cause.contains("main@origin") && cause.contains("store unavailable")
    ));

    land(Some(&good));
    let healthy_commit = cairn_core_base::jj::recorded_default_base(&fixture.store(), "main")
        .unwrap()
        .commit;
    announce(
        &orch.checks_host(),
        "p",
        &LaneScope::All,
        "failed before reaching lanes",
    )
    .await;
    for (thread, lanes) in [("testing", "(2)"), ("web", "(1)")] {
        let told = told(db, thread).await;
        assert_eq!(told.len(), 1, "{told:#?}");
        assert!(
            told[0].contains(&format!("Affected lanes {lanes}")) && !told[0].contains("stale"),
            "{}",
            told[0]
        );
    }
    assert_eq!(count_rows(db, "SELECT COUNT(*) FROM issues").await, 1);
    assert_eq!(open().await, 1);

    land(Some("checks: ["));
    cairn_core::internal::orchestrator::check_config_boot::scan(orch, "recorded-cadence-fixture")
        .await;
    assert_eq!(
        count_rows(
            db,
            "SELECT COUNT(*) FROM project_config_boot_observations
             WHERE project_id='p' AND diagnostics != '[]'"
        )
        .await,
        1,
        "boot diagnostics saw malformed origin, not the readable local config"
    );
    let pinned = cairn_core::execution::checks::load_checks_contract_at_revision(
        db,
        &orch.config_dir,
        "p",
        repo,
        &healthy_commit,
        &ConfigRevision::InTreeCommit(healthy_commit.clone()),
    )
    .await
    .unwrap();
    assert!(pinned.contract.checks.contains_key("api"));
    assert!(!pinned.contract.checks.contains_key("stale"));
    assert!(matches!(
        attempt().await,
        Err(PassFailure { cause, .. }) if cause.contains("main@origin") && cause.contains("failed to parse")
    ));
    pass().await;
    assert_eq!(open().await, 1, "an unreadable tip is not a recovery");
    assert_eq!(
        count_rows(db, MESSAGES).await,
        2,
        "no guessed lane notifications"
    );
    assert_eq!(
        count_rows(
            db,
            "SELECT COUNT(*) FROM main_incident_evidence
             WHERE body LIKE '%Affected lanes: unknown%main@origin%'"
        )
        .await,
        1
    );

    land(Some(&good));
    assert!(matches!(attempt().await, Ok(PassReach::Lanes)));
    pass().await;
    assert_eq!(open().await, 0, "a pass that reached its lanes closes it");

    land(None);
    assert!(matches!(attempt().await, Ok(PassReach::NoLanes)));
    assert_eq!(local_refs(), before, "neither HEAD nor local main moved");
    assert_eq!(std::fs::read_to_string(config).unwrap(), stale);
}
