use std::time::Duration;

use cairn_attention::wakes::rebuild::*;
use cairn_core::internal::orchestrator::wakes::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

use crate::wakes_fixtures::*;

fn rebuilt_boot() -> RunnerBoot {
    RunnerBoot {
        build_change: Some(BuildChange {
            from_version: "0.13.8".to_string(),
            from_build_id: "content-v1:test".to_string(),
            to_version: "0.13.9".to_string(),
            to_build_id: "content-v2:test".to_string(),
            booted_at: 1_800_000_000,
        }),
        ..boot(Some(CONTAINING))
    }
}

async fn pass_on(orch: &Orchestrator, boot: &RunnerBoot) -> RebuildPass {
    evaluate_rebuild_wakes(
        &cairn_core::attention_host::measurements(orch),
        boot,
        &Graph,
        Duration::ZERO,
    )
    .await
    .unwrap()
}

async fn pass(orch: &Orchestrator, commit: Option<&str>) -> RebuildPass {
    pass_on(orch, &boot(commit)).await
}

async fn armed(orch: &Orchestrator, job_id: &str) -> usize {
    list_subscriptions_for_job(&orch.db.local, job_id)
        .await
        .unwrap()
        .iter()
        .filter(|subscription| RebuildClause::from_subscription(subscription).is_some())
        .count()
}

async fn delivered(orch: &Orchestrator, run_id: &str) -> Vec<String> {
    cairn_routes::drain_fact_log(orch).await;
    orch.db
            .local
            .query_all(
                "SELECT content FROM messages WHERE channel_type='direct' AND id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = ?1)",
                params![run_id],
                |row| row.text(0),
            )
            .await
            .unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn a_printed_commit_id_is_stored_whole_and_wakes_when_a_containing_build_boots() {
    let db = migrated_db().await;
    let fixture = seed_queueable_node(&db).await;
    let orch = queueable_orchestrator(db);
    let printed = &TARGET[..12];
    let (clause, adjustment) = resolve_rebuild_clause(&Graph, printed, "p").await.unwrap();
    assert_eq!(clause, commit_clause(), "the clause stores the full id");
    let adjusted = adjustment.expect("a short form is adjusted").to_string();
    assert!(
        adjusted.contains(&format!(
            "Adjusted: `subscribe.contains` `{printed}` \u{2192} `{TARGET}`"
        )),
        "{adjusted}"
    );
    let (upper, _) = resolve_rebuild_clause(&Graph, &printed.to_ascii_uppercase(), "p")
        .await
        .unwrap();
    assert_eq!(upper, commit_clause(), "uppercase hex is an id");
    let (full, none) = resolve_rebuild_clause(&Graph, TARGET, "p").await.unwrap();
    assert_eq!(
        (full, none),
        (commit_clause(), None),
        "a full id is as written"
    );
    let (branch, _) = resolve_rebuild_clause(&Graph, "main", "p").await.unwrap();
    assert_eq!(
        branch.target,
        RebuildTarget::Commit(CONTAINING.to_string()),
        "a branch names the commit it is at when subscribed"
    );

    let outcome = subscribe_rebuild_once(
        &cairn_core::attention_host::measurements(&orch),
        fixture.job_id,
        &clause,
        "agent",
        Some(&boot(Some(OLDER))),
        &Graph,
    )
    .await
    .unwrap();
    assert!(matches!(outcome, RebuildSubscribeOutcome::Waiting(_)));
    assert_eq!(pass(&orch, Some(CONTAINING)).await.fired, 1);
    let messages = delivered(&orch, fixture.run_id).await;
    assert_eq!(messages.len(), 1);
    assert!(messages[0].contains(TARGET), "{}", messages[0]);
}

#[tokio::test(flavor = "current_thread")]
async fn fires_once_on_the_first_boot_that_contains_the_target_and_never_on_unknown() {
    let db = migrated_db().await;
    let fixture = seed_queueable_node(&db).await;
    let orch = queueable_orchestrator(db);
    let outcome = subscribe_rebuild_once(
        &cairn_core::attention_host::measurements(&orch),
        fixture.job_id,
        &commit_clause(),
        "agent",
        Some(&boot(Some(OLDER))),
        &Graph,
    )
    .await
    .unwrap();
    assert_eq!(
        outcome,
        RebuildSubscribeOutcome::Waiting(RebuildWait::NotContained {
            boot_commit: OLDER.to_string()
        })
    );

    assert_eq!(
        pass(&orch, None).await,
        RebuildPass {
            waiting: 1,
            ..RebuildPass::default()
        },
        "a boot whose commit is unknown satisfies nothing"
    );
    assert_eq!(
        pass(&orch, Some(OLDER)).await,
        RebuildPass {
            waiting: 1,
            ..RebuildPass::default()
        },
        "a boot that does not contain the target leaves it waiting"
    );
    assert!(delivered(&orch, fixture.run_id).await.is_empty());
    assert_eq!(armed(&orch, fixture.job_id).await, 1);

    assert_eq!(
        pass(&orch, Some(CONTAINING)).await,
        RebuildPass {
            fired: 1,
            ..RebuildPass::default()
        }
    );
    assert_eq!(
        armed(&orch, fixture.job_id).await,
        0,
        "the firing spends it as its receipt is written"
    );
    let messages = delivered(&orch, fixture.run_id).await;
    assert_eq!(messages.len(), 1);
    assert!(
        !messages[0].contains(" \u{b7} rebuild] "),
        "a boot with no project notice is not framed as one: {}",
        messages[0]
    );
    for fact in [
        "booted with a build that contains",
        TARGET,
        CONTAINING,
        "0.13.9",
        "content-v2:test",
    ] {
        assert!(
            messages[0].contains(fact),
            "{fact} missing: {}",
            messages[0]
        );
    }
    assert_eq!(armed(&orch, fixture.job_id).await, 0, "firing spends it");

    assert_eq!(pass(&orch, Some(CONTAINING)).await, RebuildPass::default());
    assert_eq!(
        delivered(&orch, fixture.run_id).await.len(),
        1,
        "a later containing boot does not fire it again"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn fires_at_once_when_the_current_boot_already_contains_the_target() {
    let db = migrated_db().await;
    let fixture = seed_queueable_node(&db).await;
    let orch = queueable_orchestrator(db);
    let outcome = subscribe_rebuild_once(
        &cairn_core::attention_host::measurements(&orch),
        fixture.job_id,
        &commit_clause(),
        "agent",
        Some(&boot(Some(CONTAINING))),
        &Graph,
    )
    .await
    .unwrap();
    assert_eq!(outcome, RebuildSubscribeOutcome::FiredNow);
    let messages = delivered(&orch, fixture.run_id).await;
    assert_eq!(messages.len(), 1);
    assert_eq!(armed(&orch, fixture.job_id).await, 0);
}

#[tokio::test(flavor = "current_thread")]
async fn an_issue_target_waits_for_its_merge_then_resolves_through_the_merge_commit() {
    let db = migrated_db().await;
    let fixture = seed_queueable_node(&db).await;
    db.execute_script(
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES('i2','p',2,'Target','active','active','none',1,1);",
        )
        .await
        .unwrap();
    let orch = queueable_orchestrator(db);

    let missing = RebuildClause::new(RebuildTarget::from_stored("cairn://p/p/99").unwrap(), "p");
    assert!(
        subscribe_rebuild_once(
            &cairn_core::attention_host::measurements(&orch),
            fixture.job_id,
            &missing,
            "agent",
            None,
            &Graph
        )
        .await
        .is_err(),
        "an issue that does not exist is refused, not waited on forever"
    );

    let clause = RebuildClause::new(
        RebuildTarget::from_stored("cairn://p/p/2").unwrap(),
        "other",
    );
    assert_eq!(clause.project, "p", "an issue's own project answers");
    let outcome = subscribe_rebuild_once(
        &cairn_core::attention_host::measurements(&orch),
        fixture.job_id,
        &clause,
        "agent",
        Some(&boot(Some(CONTAINING))),
        &Graph,
    )
    .await
    .unwrap();
    assert_eq!(
        outcome,
        RebuildSubscribeOutcome::Waiting(RebuildWait::IssueNotMerged),
        "a not-yet-merged issue is accepted and waits"
    );

    orch.db
        .local
        .execute(
            "INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
                                            target_branch, status, opened_at, updated_at,
                                            merged_commit, merged_at)
                 VALUES ('mr', 'j', 'p', 'i2', 'Target', 'agent/b', 'main', 'merged', 1, 5, ?1, 5)",
            params![TARGET],
        )
        .await
        .unwrap();
    assert_eq!(
        pass(&orch, Some(OLDER)).await.waiting,
        1,
        "merged, but this boot does not contain the merge commit"
    );
    assert_eq!(pass(&orch, Some(CONTAINING)).await.fired, 1);
    let messages = delivered(&orch, fixture.run_id).await;
    assert!(
        messages[0].contains(&format!("cairn://p/p/2 (merged as `{TARGET}`)")),
        "{}",
        messages[0]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_closed_thread_s_firing_waits_queued_and_is_delivered_once_on_reopen() {
    let db = migrated_db().await;
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','P','P','/tmp',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('thread','p','general','active','none',1,1);",
    )
    .await
    .unwrap();
    let job_id = cairn_core::threads::ensure_thread_session(&db, "thread")
        .await
        .unwrap();
    seed_run(&db, &job_id).await;
    let run_id = format!("{job_id}-run");
    let orch = queueable_orchestrator(db);
    subscribe_rebuild_once(
        &cairn_core::attention_host::measurements(&orch),
        &job_id,
        &commit_clause(),
        "agent",
        None,
        &Graph,
    )
    .await
    .unwrap();

    set_thread_status(&orch.db.local, "closed").await;
    assert_eq!(pass(&orch, Some(CONTAINING)).await.fired, 1);
    assert_eq!(armed(&orch, &job_id).await, 0, "never re-armed");
    let now = || chrono::Utc::now().timestamp_millis();
    assert_eq!(
        cairn_routes::worker::flush_due_wakes(&orch, now())
            .await
            .unwrap(),
        1
    );
    assert!(delivered_now(&orch, &run_id).await.is_empty());
    assert_eq!(
        cairn_routes::worker::flush_due_wakes(&orch, now())
            .await
            .unwrap(),
        0,
        "held, it is parked until its horizon, not polled"
    );
    let parked = orch
        .db
        .local
        .query_opt_i64(
            "SELECT deliver_after FROM fact_log_wakes WHERE delivered_at IS NULL",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        parked >= now() + cairn_core::routes::HELD_HORIZON_MS - 60_000,
        "{parked}"
    );
    let thread = cairn_attention::wakes::StableRecipient::Thread("thread".into());
    let held = cairn_attention::wakes::overdue_receipts(
        &orch.db.local,
        &thread,
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .unwrap();
    assert_eq!(held.len(), 1, "the held firing is visible on /wakes");
    assert!(held[0].fact_key.starts_with(REBUILD_WAKE_KEY_PREFIX));

    reopen(&orch, "thread").await;
    assert_eq!(pass(&orch, Some(CONTAINING)).await, RebuildPass::default());
    assert_eq!(
        cairn_routes::worker::flush_due_wakes(&orch, now())
            .await
            .unwrap(),
        1,
        "reopening re-arms the held wake"
    );
    let messages = delivered_now(&orch, &run_id).await;
    assert_eq!(messages.len(), 1, "delivered once it can be");
    cairn_core_base::storage::recover_fact_log(&orch.db.local, i64::MAX / 2, 0)
        .await
        .unwrap();
    assert_eq!(delivered(&orch, &run_id).await.len(), 1, "and never again");
}

async fn delivered_now(orch: &Orchestrator, run_id: &str) -> Vec<String> {
    orch.db
            .local
            .query_all(
                "SELECT content FROM messages WHERE channel_type='direct' AND id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = ?1)",
                params![run_id],
                |row| row.text(0),
            )
            .await
            .unwrap()
}

async fn reopen(orch: &Orchestrator, thread_id: &str) {
    cairn_core::threads::crud::update_with_lifecycle(
        orch,
        &orch.db.local,
        cairn_core::models::UpdateThread {
            id: thread_id.to_string(),
            name: None,
            jurisdiction: None,
            definition: None,
            status: Some(cairn_core::models::ThreadStatus::Active),
            model: None,
        },
        cairn_core::threads::crud::ThreadEditor::Agent,
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn a_held_firing_is_dropped_at_its_horizon_and_stays_listed() {
    let db = migrated_db().await;
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','P','P','/tmp',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('thread','p','general','active','none',1,1);",
    )
    .await
    .unwrap();
    let job_id = cairn_core::threads::ensure_thread_session(&db, "thread")
        .await
        .unwrap();
    seed_run(&db, &job_id).await;
    let run_id = format!("{job_id}-run");
    let orch = queueable_orchestrator(db);
    subscribe_rebuild_once(
        &cairn_core::attention_host::measurements(&orch),
        &job_id,
        &commit_clause(),
        "agent",
        None,
        &Graph,
    )
    .await
    .unwrap();
    set_thread_status(&orch.db.local, "closed").await;
    assert_eq!(pass(&orch, Some(CONTAINING)).await.fired, 1);
    let now = || chrono::Utc::now().timestamp_millis();
    cairn_routes::worker::flush_due_wakes(&orch, now())
        .await
        .unwrap();

    orch.db
        .local
        .execute_batch(&format!(
            "UPDATE delivery_receipts SET created_at = created_at - {};
                 UPDATE fact_log_wakes SET deliver_after = 0 WHERE delivered_at IS NULL;",
            cairn_core::routes::HELD_HORIZON_MS + 1_000
        ))
        .await
        .unwrap();
    assert_eq!(
        cairn_routes::worker::flush_due_wakes(&orch, now())
            .await
            .unwrap(),
        1
    );
    let (state, why) = orch
        .db
        .local
        .query_opt(
            "SELECT state, last_refusal FROM delivery_receipts",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state, "dropped");
    assert_eq!(
        why.as_deref(),
        Some("held 7 days and never deliverable (the thread is closed); dropped")
    );
    let listed = cairn_attention::wakes::dropped_receipts(
        &orch.db.local,
        &cairn_attention::wakes::StableRecipient::Thread("thread".into()),
        REBUILD_WAKE_KEY_PREFIX,
        now() - cairn_core::routes::HELD_HORIZON_MS,
    )
    .await
    .unwrap();
    assert_eq!(listed.len(), 1, "the drop stays visible on /wakes");

    reopen(&orch, "thread").await;
    assert!(
        delivered(&orch, &run_id).await.is_empty(),
        "never delivered"
    );
}

async fn told(db: &LocalDb, run: &str) -> Vec<(String, String)> {
    db.query_all(
            "SELECT sender_name, content FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = ?1) ORDER BY rowid",
            params![run],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
}

async fn n0_wakes(db: &LocalDb) -> Vec<(String, Option<String>)> {
    db.query_all(
            "SELECT level, delivered_action FROM fact_log_wakes WHERE recipient_key = 'thread:n0' ORDER BY id",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap()
}

async fn count(db: &LocalDb, sql: &str) -> i64 {
    db.query_opt_i64(sql, ()).await.unwrap().unwrap_or_default()
}

async fn nothing_more_for_n0(orch: &Orchestrator, db: &LocalDb, subscription_id: &str) {
    assert_eq!(pass_on(orch, &rebuilt_boot()).await, RebuildPass::default());
    cairn_core_base::storage::recover_fact_log(db, i64::MAX / 2, 0)
        .await
        .unwrap();
    cairn_routes::drain_fact_log(orch).await;
    db.execute(
            "INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, fact_kinds_json, state, created_by, created_at, updated_at, one_shot)
             VALUES(?1, 'n0-job', ?2, ?3, ?4, 'active', 'agent', 1, 1, 1)",
            params![
                subscription_id,
                SOURCE_KIND_FACT,
                project_clause().clause_ref().unwrap(),
                fact_kinds_json(Some(&[RUNNER_BOOTED.to_string()]))
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        pass_on(orch, &rebuilt_boot()).await,
        RebuildPass::default(),
        "the unique firing key refuses a second receipt"
    );
    cairn_routes::drain_fact_log(orch).await;
    assert_eq!(told(db, "n0-run").await.len(), 1, "nothing more");
}

#[tokio::test]
async fn boot_scan_notifies_only_projects_with_config_refusals_and_survives_replay() {
    use cairn_core::internal::orchestrator::check_config_boot::scan;
    use sha2::{Digest, Sha256};

    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = notice_fixture(temp.path()).await;
    let checkout = temp.path().join("checkout");
    let malformed = temp.path().join("malformed");
    let ignored = temp.path().join("ignored");
    let lanes: Vec<_> = (0..64)
        .map(|i| format!("retired-runtime-check-lane-{i:02}"))
        .collect();
    let mut config = String::from("checks:\n  healthy: { command: d }\n  already-refused: { command: a, when: unknown-cadence }\n");
    for lane in &lanes {
        config.push_str(&format!("  {lane}: {{ command: a, runtime: [] }}\n"));
    }
    let retired = config.as_bytes();
    for (path, content) in [
        (&checkout, retired),
        (&malformed, b"checks: [\n".as_slice()),
        (&ignored, retired),
    ] {
        std::fs::create_dir_all(path.join(".cairn")).unwrap();
        std::fs::write(path.join(".cairn/config.yaml"), content).unwrap();
    }
    db.execute(
        "UPDATE projects SET repo_path = ?1, config_source = 'in_tree' WHERE id = 'p'",
        params![checkout.to_string_lossy().into_owned()],
    )
    .await
    .unwrap();
    for (id, path, source) in [
        ("malformed", &malformed, "in_tree"),
        ("ignored", &ignored, "workspace"),
    ] {
        db.execute(
                "INSERT INTO projects(id, workspace_id, name, key, repo_path, config_source, created_at, updated_at)
                 SELECT ?1, workspace_id, ?1, ?1, ?2, ?3, 1, 1 FROM projects WHERE id = 'p'",
                params![id, path.to_string_lossy().into_owned(), source],
            )
            .await
            .unwrap();
    }
    cairn_core_base::project_config_store::ProjectConfigStore::initialize(
        &orch.config_dir,
        "ignored",
        &cairn_common::identity::PrincipalRef::Machine {
            device_id: "test-device".into(),
        },
    )
    .unwrap();
    let config_digest = format!("{:x}", Sha256::digest(retired));
    let identity = serde_json::json!(["already-refused", "when", "unknown-cadence"]);
    let signature = format!("{:x}", Sha256::digest(identity.to_string()));
    let baseline = serde_json::json!([signature]).to_string();
    db.execute(
            "INSERT INTO project_config_boot_observations(project_id, build_id, config_digest, diagnostics)
             VALUES ('p', 'old-build', ?1, ?2)",
            params![config_digest.as_str(), baseline.as_str()],
        )
        .await
        .unwrap();

    scan(&orch, "new-build").await;
    db.execute(
            "UPDATE project_config_boot_observations SET build_id = 'old-build', diagnostics = ?1 WHERE project_id = 'p'",
            params![baseline.as_str()],
        )
        .await
        .unwrap();
    scan(&orch, "new-build").await;
    scan(&orch, "new-build").await;
    scan(&orch, "later-build").await;
    cairn_routes::drain_fact_log(&orch).await;

    let notices = db
            .query_all(
                "SELECT project_id, fields_json FROM fact_log WHERE source = 'project_notice' ORDER BY project_id",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
    assert_eq!(notices.len(), 3, "{notices:?}");
    assert_eq!(notices[0].0, "malformed");
    assert!(notices[0].1.contains("Configuration could not be parsed"));
    assert!(notices[1..].iter().all(|(id, _)| id == "p"));
    let messages = told(&db, "n0-run").await;
    let notice = messages
        .into_iter()
        .map(|(_, text)| text)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(notice.contains(
        "`runtime` is retired; declare host toolchains in `executor.requiredToolchains`"
    ));
    for lane in &lanes {
        assert!(
            notice.contains(&format!("`{lane}`")),
            "missing {lane}: {notice}"
        );
    }
    assert!(!notice.contains("already-refused"), "{notice}");
    assert!(!notice.contains("healthy"), "{notice}");
    assert_eq!(
        std::fs::read(checkout.join(".cairn/config.yaml")).unwrap(),
        retired
    );
    let (settings, _) = cairn_config::project_settings::parse_project_settings(
        std::str::from_utf8(retired).unwrap(),
    )
    .unwrap();
    assert_eq!(
        settings.checks.unwrap().into_keys().collect::<Vec<_>>(),
        ["healthy"]
    );
}

#[tokio::test]
async fn a_rebuild_notice_reaches_open_top_level_threads_passively() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = notice_fixture(temp.path()).await;
    db.execute_batch(
            "INSERT INTO threads(id,project_id,name,status,parent_thread_id,created_at,updated_at) VALUES('kid','p','kid','active','n0',2,2),('gone','p','gone','closed',NULL,2,2);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('kid-job','kid','p','idle','thread',2,2),('gone-job','gone','p','idle','thread',2,2);",
        )
        .await
        .unwrap();
    let change = rebuilt_boot().build_change.unwrap();
    cairn_core::internal::orchestrator::build_change::announce_project(
        &orch, &change, "p", "cairn",
    )
    .await
    .unwrap()
    .expect("the notice is new");
    cairn_routes::drain_fact_log(&orch).await;

    let wakes = db
            .query_all(
                "SELECT recipient_key, level, clause_ref FROM fact_log_wakes WHERE source = 'project_notice' ORDER BY recipient_key",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .unwrap();
    let reached: Vec<&str> = wakes.iter().map(|(key, _, _)| key.as_str()).collect();
    assert_eq!(reached, ["thread:n0", "thread:t"], "{wakes:?}");
    assert!(
        wakes.iter().all(|(_, level, clause)| level == "passive"
            && clause == "project-passive:project_notice.audience"),
        "{wakes:?}"
    );
    let messages = told(&db, "n0-run").await;
    assert_eq!(messages.len(), 1, "{messages:?}");
    assert_eq!(messages[0].0, "system");
    assert!(
        messages[0].1.starts_with("[cairn \u{b7} rebuild] "),
        "{}",
        messages[0].1
    );
}

#[tokio::test]
async fn a_matching_standing_trigger_never_wakes_on_a_project_notice() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = notice_fixture(temp.path()).await;
    db.execute(
            "INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, fact_kinds_json, state, created_by, created_at, updated_at)
             VALUES('trigger', 'n0-job', 'fact', '{\"fact\":\"project_notice\"}', '[\"project_notice\"]', 'active', 'agent', 1, 1)",
            (),
        )
        .await
        .unwrap();
    let change = rebuilt_boot().build_change.unwrap();
    cairn_core::internal::orchestrator::build_change::announce_project(
        &orch, &change, "p", "cairn",
    )
    .await
    .unwrap()
    .expect("the notice is new");
    cairn_routes::drain_fact_log(&orch).await;
    assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM delivery_receipts WHERE fact_key LIKE 'fact_log:project_notice:%' AND level != 'passive'"
            )
            .await,
            0,
            "every receipt for the notice is passive"
        );
    assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM fact_log_wakes WHERE source = 'project_notice' AND level != 'passive'"
            )
            .await,
            0,
            "no thread is woken"
        );
    assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM delivery_receipts WHERE recipient_id = 'n0' AND fact_key LIKE 'fact_log:project_notice:%'"
            )
            .await,
            1,
            "the triggered thread is still told, once"
        );
}

#[tokio::test]
async fn a_matching_trigger_outside_the_census_receives_no_project_notice() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = notice_fixture(temp.path()).await;
    db.execute_batch(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('q','w','Other','other','/tmp/other',1,1);
             INSERT INTO threads(id,project_id,name,status,parent_thread_id,created_at,updated_at) VALUES('kid','p','kid','active','n0',2,2),('far','q','far','active',NULL,2,2);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('kid-job','kid','p','running','thread',2,2),('far-job','far','q','running','thread',2,2);
             INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, fact_kinds_json, state, created_by, created_at, updated_at)
               VALUES('kid-trigger', 'kid-job', 'fact', '{\"fact\":\"project_notice\"}', '[\"project_notice\"]', 'active', 'agent', 2, 2),
                     ('far-trigger', 'far-job', 'fact', '{\"fact\":\"project_notice\",\"project\":\"cairn\"}', '[\"project_notice\"]', 'active', 'agent', 2, 2);",
        )
        .await
        .unwrap();
    let change = rebuilt_boot().build_change.unwrap();
    cairn_core::internal::orchestrator::build_change::announce_project(
        &orch, &change, "p", "cairn",
    )
    .await
    .unwrap()
    .expect("the notice is new");
    cairn_routes::drain_fact_log(&orch).await;
    let reached = db
        .query_all(
            "SELECT recipient_id FROM delivery_receipts
                 WHERE fact_key LIKE 'fact_log:project_notice:%' ORDER BY recipient_id",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        reached,
        ["n0", "t"],
        "only the census hears it; the child and the other project's thread do not"
    );
}

#[tokio::test]
async fn a_retired_camp_notice_row_is_settled_unmatched() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = notice_fixture(temp.path()).await;
    db.execute(
            "INSERT INTO fact_log(project_id, source, identity, record_ref, fields_json, summary, presence, minted_at)
             VALUES('p', 'camp_notice', 'build-change:a:b:p', 'cairn://p/cairn/camps/base',
                    '{\"project\":\"cairn\",\"camp\":\"cairn://p/cairn/camps/base\",\"kind\":\"rebuild\",\"text\":\"Rebuilt.\"}',
                    'Rebuilt.', 'away', 1)",
            (),
        )
        .await
        .unwrap();
    cairn_routes::drain_fact_log(&orch).await;
    assert_eq!(
        db.query_opt_text(
            "SELECT route_state FROM fact_log WHERE source = 'camp_notice'",
            ()
        )
        .await
        .unwrap()
        .as_deref(),
        Some(cairn_core_base::storage::route_state::UNMATCHED)
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM fact_log_wakes").await, 0);
}

#[tokio::test]
async fn a_boot_firing_beside_an_indexed_notice_is_one_notice_message_at_wake() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = notice_fixture(temp.path()).await;
    let subscription = subscribe_n0(&orch, None).await;
    let change = rebuilt_boot().build_change.unwrap();
    cairn_core::internal::orchestrator::build_change::announce_project(
        &orch, &change, "p", "cairn",
    )
    .await
    .unwrap()
    .expect("the notice is new");
    cairn_routes::worker::index_pass(&orch, &cairn_routes::worker::EventLogPolicy::default())
        .await
        .unwrap();

    assert_eq!(pass_on(&orch, &rebuilt_boot()).await.fired, 1);
    cairn_routes::drain_fact_log(&orch).await;
    let messages = told(&db, "n0-run").await;
    assert_eq!(messages.len(), 1, "{messages:?}");
    assert_eq!(messages[0].0, "system");
    assert!(
        messages[0].1.starts_with("[cairn \u{b7} rebuild] "),
        "{}",
        messages[0].1
    );
    assert_eq!(
        n0_wakes(&db).await,
        [("wake".to_string(), Some("delivered".to_string()))]
    );
    nothing_more_for_n0(&orch, &db, &subscription).await;
}

#[tokio::test]
async fn a_boot_firing_delivered_before_its_notice_is_indexed_is_still_one_message() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = notice_fixture(temp.path()).await;
    let subscription = subscribe_n0(&orch, None).await;

    assert_eq!(pass_on(&orch, &rebuilt_boot()).await.fired, 1);
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM fact_log WHERE source = 'project_notice'"
        )
        .await,
        1,
        "the subscriber's project is told though it took no turns"
    );
    cairn_routes::worker::flush_due_wakes(&orch, i64::MAX)
        .await
        .unwrap();
    cairn_routes::drain_fact_log(&orch).await;
    let messages = told(&db, "n0-run").await;
    assert_eq!(messages.len(), 1, "{messages:?}");
    assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM delivery_receipts WHERE recipient_id = 'n0' AND state = 'delivered'"
            )
            .await,
            2,
            "the notice's receipt was carried by the firing's message"
        );
    nothing_more_for_n0(&orch, &db, &subscription).await;
}

#[tokio::test]
async fn a_subscribe_time_firing_after_a_passive_notice_line_is_one_notice_message_at_wake() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = notice_fixture(temp.path()).await;
    let change = rebuilt_boot().build_change.unwrap();
    cairn_core::internal::orchestrator::build_change::announce_project(
        &orch, &change, "p", "cairn",
    )
    .await
    .unwrap();
    cairn_routes::drain_fact_log(&orch).await;
    let passive = told(&db, "n0-run").await;
    assert_eq!(passive.len(), 1);

    let subscription = subscribe_n0(&orch, Some(&rebuilt_boot())).await;
    cairn_routes::drain_fact_log(&orch).await;
    let messages = told(&db, "n0-run").await;
    assert_eq!(messages.len(), 2, "{messages:?}");
    assert_eq!(
        n0_wakes(&db).await,
        [
            ("passive".to_string(), Some("suppressed".to_string())),
            ("wake".to_string(), Some("delivered".to_string()))
        ]
    );
    let after = told(&db, "n0-run").await.len();
    assert_eq!(
        pass_on(&orch, &rebuilt_boot()).await,
        RebuildPass::default()
    );
    cairn_core_base::storage::recover_fact_log(&db, i64::MAX / 2, 0)
        .await
        .unwrap();
    cairn_routes::drain_fact_log(&orch).await;
    assert_eq!(told(&db, "n0-run").await.len(), after);
    assert!(!subscription.is_empty());
}

#[tokio::test]
async fn a_subscribe_time_firing_with_no_notice_is_one_message_in_its_own_words() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = notice_fixture(temp.path()).await;
    subscribe_n0(&orch, Some(&boot(Some(CONTAINING)))).await;
    cairn_routes::drain_fact_log(&orch).await;
    let messages = told(&db, "n0-run").await;
    assert_eq!(messages.len(), 1, "{messages:?}");
    assert_eq!(messages[0].0, "system");
    let sentinel = db
            .query_opt(
                "SELECT source, first_row_id, last_row_id FROM fact_log_wakes WHERE recipient_key = 'thread:n0'",
                (),
                |row| Ok((row.text(0)?, row.i64(1)?, row.i64(2)?)),
            )
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        sentinel,
        (REBUILD_WAKE_SOURCE.to_string(), NO_FACT_ROW, NO_FACT_ROW)
    );
    assert_eq!(
        n0_wakes(&db).await,
        [("wake".to_string(), Some("delivered".to_string()))]
    );
    assert_eq!(
        pass_on(&orch, &boot(Some(CONTAINING))).await,
        RebuildPass::default()
    );
    cairn_routes::drain_fact_log(&orch).await;
    assert_eq!(told(&db, "n0-run").await.len(), 1);
}

#[tokio::test]
async fn a_rebuild_is_one_notice_beside_its_firings_at_any_size() {
    for threads in [1usize, 3, 25] {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
        let mut seed = String::new();
        for n in 0..threads {
            seed.push_str(&format!(
                    "INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('n{n}','p','n{n}','active',1,1);
                     INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('n{n}-job','n{n}','p','running','thread',1,1);
                     INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('n{n}-run','n{n}-job','running',1,1);"
                ));
        }
        db.execute_batch(&seed).await.unwrap();
        for n in 0..threads {
            subscribe_rebuild_once(
                &cairn_core::attention_host::measurements(&orch),
                &format!("n{n}-job"),
                &project_clause(),
                "agent",
                None,
                &Graph,
            )
            .await
            .unwrap();
        }
        assert_eq!(pass_on(&orch, &rebuilt_boot()).await.fired, threads);
        cairn_routes::drain_fact_log(&orch).await;
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM fact_log WHERE source = 'project_notice'"
            )
            .await,
            1,
            "{threads} threads"
        );
        for n in 0..threads {
            let messages = told(&db, &format!("n{n}-run")).await;
            assert_eq!(messages.len(), 1, "n{n} of {threads}: {messages:?}");
        }
    }
}
