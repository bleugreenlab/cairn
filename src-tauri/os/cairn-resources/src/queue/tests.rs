use super::*;

fn row(id: &str, seq: i64, rank: Option<usize>, runs: bool, activity: Activity) -> QueueRow {
    let place = match (runs, activity) {
        (true, _) => Some(QueuePlace::Seat { place: 1, of: 25 }),
        (false, Activity::Wanting) => Some(QueuePlace::Line { place: 1 }),
        _ => None,
    };
    let item = QueueItem {
        execution_id: id.into(),
        issue_id: format!("issue-{id}"),
        thread_id: Some("t".into()),
        rank,
        runs,
        paced: false,
        parked: rank.is_none(),
        activity,
        external_wait: (activity == Activity::Dormant).then_some("review"),
        place: place.filter(|_| rank.is_some()),
    };
    QueueRow {
        state: item.state((activity == Activity::Dormant).then_some("review")),
        wait_label: (activity == Activity::Dormant).then(|| "review".into()),
        seated_external: runs && activity == Activity::Dormant,
        item,
        project_id: Some("p".into()),
        project_key: Some("prj".into()),
        issue_number: Some(1),
        issue_title: Some("Issue".into()),
        thread_name: Some("alpha".into()),
        seq: Some(seq),
        pinned: false,
        placement_reason: None,
        demand_threads: None,
        endorsed_by: Vec::new(),
        head_of_line: None,
    }
}

#[test]
fn wait_states_are_plain_labels_not_queue_mechanisms() {
    for (reason, label) in [
        ("provider_limit", Some("provider limit")),
        ("checks", Some("check")),
        ("user_input", Some("person")),
        ("dependency_wait", Some("task work")),
        ("run_queue", None),
        ("run_batch", None),
        ("mcp_continuation", None),
    ] {
        assert_eq!(wait_label(reason), label);
    }
}

#[test]
fn presentation_keeps_authority_order_and_says_what_each_entry_is_doing() {
    let view = QueueView {
        items: vec![
            row("a", 1, Some(1), false, Activity::Dormant),
            row("b", 2, Some(2), false, Activity::Wanting),
            row("c", 3, Some(3), true, Activity::Active),
            row("d", 4, Some(4), true, Activity::Wanting),
            row("e", 5, None, false, Activity::Dormant),
        ],
        global_cap: 2,
    };
    let text = render(&view);
    assert!(text.contains("Running 2 of 2; 1 queued\n"), "{text}");
    assert!(!text.contains("paced"), "no paced count when none: {text}");
    let a = "cairn://p/prj/1/executions/1";
    let b = "cairn://p/prj/1/executions/2";
    let c = "cairn://p/prj/1/executions/3";
    let d = "cairn://p/prj/1/executions/4";
    let e = "cairn://p/prj/1/executions/5";
    assert!(text.contains(&format!(
        "- position 1 · [prj/1 — Issue](cairn://p/prj/1) · alpha · waiting on review · {a}\n"
    )));
    assert!(text.contains(&format!(
        "- position 2 · [prj/1 — Issue](cairn://p/prj/1) · alpha · queued 1 · {b}\n"
    )));
    assert!(text.contains(&format!("running 1/25 · {c}\n")));
    assert!(
        text.contains("- [prj/1 — Issue](cairn://p/prj/1) · alpha · parked ·"),
        "a parked row has no position: {text}"
    );
    assert!(!text.contains("execution a"), "{text}");
    assert!(!text.contains("waiting\n"), "no entry is demanded: {text}");
    let at = |needle: &str| text.find(needle).unwrap();
    assert!(at("## Running") < at(c) && at(c) < at(d));
    assert!(at("## Queued") < at(b) && at(b) < at("## Waiting"));
    assert!(at("## Waiting") < at(a));
    assert!(at("## Parked") < at(e));
    for old in [
        "running line",
        "focus slot",
        "fleet slot",
        "re-entry ahead",
        "Start now",
    ] {
        assert!(!text.contains(old));
    }
}

#[test]
fn every_unparked_row_prints_the_position_a_move_names() {
    let mut queued_two = row("queued-two", 4, Some(4), false, Activity::Wanting);
    queued_two.item.place = Some(QueuePlace::Line { place: 2 });
    let rows = vec![
        row("seat", 1, Some(1), true, Activity::Active),
        row("queued-one", 2, Some(2), false, Activity::Wanting),
        row("waiting", 3, Some(3), false, Activity::Dormant),
        queued_two,
        row("parked", 5, None, false, Activity::Dormant),
    ];
    let state = queue::QueueState {
        items: rows.iter().map(|row| row.item.clone()).collect(),
        global_cap: 1,
    };
    let text = render(&QueueView {
        items: rows,
        global_cap: 1,
    });
    assert!(text.contains("Move to position:\"front\""), "{text}");
    for (id, seq) in [
        ("seat", 1),
        ("queued-one", 2),
        ("waiting", 3),
        ("queued-two", 4),
    ] {
        let position = state.shown_position(id).unwrap();
        let line = text
            .lines()
            .find(|line| line.ends_with(&format!("/executions/{seq}")))
            .unwrap();
        assert!(
            line.starts_with(&format!("- position {position} · ")),
            "{id}: {line}"
        );
    }
    let at = |needle: &str| text.find(needle).unwrap();
    assert!(at("/executions/4\n") < at("/executions/3\n"));
    let parked = text
        .lines()
        .find(|line| line.ends_with("/executions/5"))
        .unwrap();
    assert!(!parked.contains("position"), "{parked}");
}

#[test]
fn a_demanded_entry_says_how_many_threads_wait_on_it() {
    let mut seated = row("seated", 1, Some(1), true, Activity::Active);
    seated.demand_threads = Some(1);
    seated.endorsed_by = vec!["harness".into()];
    let mut waiting = row("waiting", 2, Some(2), false, Activity::Wanting);
    waiting.demand_threads = Some(2);
    waiting.placement_reason = Some("ranking pending".into());
    let mut endorsed = row("endorsed", 3, Some(3), false, Activity::Wanting);
    endorsed.endorsed_by = vec!["harness".into()];
    let text = render(&QueueView {
        items: vec![seated, waiting, endorsed],
        global_cap: 1,
    });
    assert!(
        text.contains("/executions/3\n  endorsed by harness\n"),
        "{text}"
    );
    assert_eq!(text.matches("endorsed by harness").count(), 1, "{text}");
    assert!(
        text.contains("/executions/1\n  1 thread waiting\n"),
        "{text}"
    );
    assert!(
        text.contains("/executions/2\n  2 threads waiting; ranking pending\n"),
        "{text}"
    );
}

#[test]
fn a_head_of_line_entry_says_why_first() {
    let mut fix = row("fix", 1, Some(1), false, Activity::Wanting);
    fix.head_of_line = Some("fixes main compile break cairn/9544 (rust-tests:linux)".into());
    fix.demand_threads = Some(1);
    let text = render(&QueueView {
        items: vec![fix],
        global_cap: 0,
    });
    assert!(
            text.contains("/executions/1\n  head of line: fixes main compile break cairn/9544 (rust-tests:linux); 1 thread waiting\n"),
            "{text}"
        );
}

#[test]
fn running_and_waiting_work_reads_with_no_rank() {
    let view = QueueView {
        items: vec![
            row("review", 1, Some(42), false, Activity::Dormant),
            row("run", 2, Some(50), true, Activity::Active),
        ],
        global_cap: 25,
    };
    let text = render(&view);
    assert!(text.contains("0 queued"));
    assert!(!text.contains("## Queued"));
    for rank in ["42", "50"] {
        assert!(!text.contains(rank), "{rank} leaked into:\n{text}");
    }
    assert!(text
        .lines()
        .all(|line| !line.starts_with(|c: char| c.is_ascii_digit())));
}

#[tokio::test]
async fn a_view_fills_every_field_in_reads_that_do_not_grow_with_the_queue() {
    use cairn_core::internal::execution::queue::testing::{seed_execution, seed_job, seed_project};
    let orch = crate::test_support::test_orchestrator(
        cairn_core_base::storage::migrated_test_db("queue-view-fields.db").await,
    );
    let db = &orch.db.local;
    seed_project(db).await;
    let ids = [
        "active",
        "asked",
        "permission",
        "timer",
        "two-status",
        "two-age",
        "supply",
        "queue-hold",
        "approval",
        "pr",
        "complete",
        "dormant",
    ];
    for (n, id) in ids.iter().enumerate() {
        seed_execution(db, n + 1, id).await;
    }
    for (execution, job, status, turn, reason) in [
        ("active", "active-1", "running", "yielded", "user_input"),
        ("active", "active-2", "running", "running", ""),
        ("asked", "asked", "running", "yielded", "user_input"),
        (
            "permission",
            "permission",
            "running",
            "yielded",
            "permission",
        ),
        ("timer", "timer", "running", "yielded", "wait"),
        ("two-status", "z-running", "running", "yielded", "duration"),
        ("two-status", "a-pending", "pending", "yielded", "checks"),
        ("two-age", "z-older", "running", "yielded", "duration"),
        ("two-age", "a-newer", "running", "yielded", "checks"),
        ("supply", "supply", "running", "yielded", "run_batch"),
        (
            "queue-hold",
            "queue-hold",
            "running",
            "yielded",
            "run_queue",
        ),
        ("approval", "approval", "blocked", "complete", ""),
        ("pr", "pr", "blocked", "complete", ""),
    ] {
        seed_job(db, execution, job, status).await;
        db.execute_script(format!(
                "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,yield_reason,start_reason,created_at,updated_at)
                   VALUES('t-{job}','s-{job}','r-{job}','{job}',1,'{turn}',NULLIF('{reason}',''),'initial',1,1);
                 UPDATE jobs SET current_turn_id='t-{job}' WHERE id='{job}';"
            ))
            .await
            .unwrap();
    }
    db.execute_script(
            r#"INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('th','p','alpha',1,1);
             UPDATE issues SET parent_thread_id='th' WHERE id IN ('i-asked','i-permission','i-pr');
             UPDATE executions SET status='complete' WHERE id='complete';
             INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind) VALUES
               ('w-old','timer','r-timer','s-timer','t-timer','c1','{"kind":"checks"}','pending',1,'checks'),
               ('w-new','timer','r-timer','s-timer','t-timer','c2','{"kind":"duration"}','pending',2,'duration'),
               ('w-done','timer','r-timer','s-timer','t-timer','c3','{"kind":"checks"}','resolved',3,'checks');
             INSERT INTO provider_limit_holds(id,job_id,run_id,turn_id,backend,boundary_source,state,created_at,updated_at) VALUES
               ('h-supply','supply','r-supply','t-supply','claude','unknown','active',1,1),
               ('h-queue','queue-hold','r-queue-hold','t-queue-hold','claude','queue','active',1,1);
             INSERT INTO artifacts(id,job_id,artifact_type,data,version,output_name,confirmed,created_at,updated_at)
               VALUES('plan','approval','plan','{}',1,'plan',0,1,1);
             INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,source_branch,target_branch,status,merge_method,opened_at,updated_at)
               VALUES('mr','pr','p','i-pr','PR','b','main','open','squash',1,1);
             INSERT INTO run_queue(execution_id,issue_id,rank,added_at,membership_id,demand,endorsed_by,head_of_line) VALUES
               ('active','i-active',1,1,'m-active',2,'["th","ghost"]','{"kind":"main_break_fix","incident":"cairn/9","class":"compile_break","lane":"rust-tests","link":"stamped"}'),
               ('asked','i-asked',2,1,'m-asked',0,'',''),
               ('permission','i-permission',3,1,'m-permission',0,'',''),
               ('timer','i-timer',4,1,'m-timer',0,'','');
             INSERT INTO queue_position_locks(execution_id,membership_id,actor_json,created_at) VALUES
               ('active','m-active','{}',1),('asked','m-former','{}',1);
             INSERT INTO queue_placement_jobs(id,kind,execution_id,membership_id,state) VALUES
               ('q1','insertion','asked','m-asked','leased'),
               ('q2','insertion','permission','m-former','pending');
             INSERT INTO queue_placements(id,execution_id,membership_id,status,scorer,reason) VALUES
               ('1','active','m-active','applied','pairwise','older'),
               ('2','active','m-active','applied','pairwise','newest'),
               ('3','active','m-active','applied','demand','a fact'),
               ('4','active','m-active','provisional','pairwise','unapplied'),
               ('5','active','m-former','applied','pairwise','former'),
               ('6','asked','m-asked','applied','pairwise','hidden by its pending job'),
               ('7','permission','m-permission','applied','pairwise','kept'),
               ('8','timer','m-timer','applied','pairwise','older'),
               ('9','timer','m-timer','applied','pairwise','');"#,
        )
        .await
        .unwrap();

    let item = |id: &str| QueueItem {
        execution_id: id.into(),
        issue_id: format!("i-{id}"),
        thread_id: None,
        rank: Some(1),
        runs: false,
        paced: false,
        parked: false,
        activity: Activity::Active,
        external_wait: None,
        place: None,
    };
    let mut source: Vec<QueueItem> = ids.iter().map(|id| item(id)).collect();
    let dormant = source.last_mut().unwrap();
    dormant.activity = Activity::Dormant;
    dormant.runs = true;
    dormant.external_wait = Some("review");
    source.insert(1, item("missing"));

    let row = |id: &str, set: serde_json::Value| {
        let number = ids.iter().position(|known| *known == id).map(|n| n + 1);
        let mut row = serde_json::json!({
            "executionId": id, "issueId": format!("i-{id}"), "threadId": null, "rank": 1,
            "runs": false, "paced": false, "parked": false, "activity": "active",
            "externalWait": null, "place": null,
            "projectId": number.map(|_| "p"), "projectKey": number.map(|_| "p"),
            "issueNumber": number, "issueTitle": number.map(|_| "I"), "threadName": null,
            "seq": number.map(|_| 1), "state": "idle", "waitLabel": null,
            "seatedExternal": false, "pinned": false, "placementReason": null,
            "demandThreads": null, "endorsedBy": [], "headOfLine": null,
        });
        for (key, value) in set.as_object().unwrap() {
            row[key] = value.clone();
        }
        if let (Some(label), None) = (row["waitLabel"].as_str(), set.get("state")) {
            row["state"] = format!("waiting on {label}").into();
        }
        row
    };
    let expected = vec![
        row(
            "active",
            serde_json::json!({
                "pinned": true, "placementReason": "newest", "demandThreads": 2,
                "endorsedBy": ["alpha", "ghost"],
                "headOfLine": "fixes main compile break cairn/9 (rust-tests)",
            }),
        ),
        row("missing", serde_json::json!({})),
        row(
            "asked",
            serde_json::json!({
                "threadName": "alpha", "waitLabel": "alpha", "placementReason": "ranking pending",
            }),
        ),
        row(
            "permission",
            serde_json::json!({
                "threadName": "alpha", "waitLabel": "person", "placementReason": "kept",
            }),
        ),
        row("timer", serde_json::json!({"waitLabel": "timer"})),
        row("two-status", serde_json::json!({"waitLabel": "check"})),
        row("two-age", serde_json::json!({"waitLabel": "timer"})),
        row("supply", serde_json::json!({"waitLabel": "provider limit"})),
        row("queue-hold", serde_json::json!({})),
        row("approval", serde_json::json!({"waitLabel": "review"})),
        row(
            "pr",
            serde_json::json!({"threadName": "alpha", "waitLabel": "alpha"}),
        ),
        row("complete", serde_json::json!({"waitLabel": "review"})),
        row(
            "dormant",
            serde_json::json!({
                "activity": "dormant", "runs": true, "externalWait": "review",
                "waitLabel": "review", "seatedExternal": true,
            }),
        ),
    ];
    let view = view_items(&orch, source, 3).await.unwrap();
    let shown = serde_json::to_value(&view).unwrap();
    for (shown, expected) in shown["items"].as_array().unwrap().iter().zip(&expected) {
        assert_eq!(shown, expected);
    }
    assert_eq!(
        shown,
        serde_json::json!({"items": expected, "globalCap": 3})
    );

    let bulk: Vec<String> = (0..50).map(|n| format!("bulk-{n}")).collect();
    for (n, id) in bulk.iter().enumerate() {
        seed_execution(db, n + 100, id).await;
    }
    db.execute_script(
            "INSERT INTO turns(id,session_id,sequence,state,yield_reason,created_at,updated_at)
               SELECT 't-' || id, 's-' || id, 1, 'yielded', 'run_batch', 1, 1
                 FROM executions WHERE id LIKE 'bulk-%';
             INSERT INTO jobs(id,execution_id,issue_id,project_id,status,current_turn_id,created_at,updated_at)
               SELECT 'j-' || id, id, issue_id, 'p', 'running', 't-' || id, 1, 1
                 FROM executions WHERE id LIKE 'bulk-%';
             INSERT INTO run_queue(execution_id,issue_id,rank,added_at,membership_id,endorsed_by)
               SELECT id, issue_id, 9, 1, 'm-' || id, '[\"th\"]'
                 FROM executions WHERE id LIKE 'bulk-%';",
        )
        .await
        .unwrap();
    let reads = |count: usize| {
        let source = bulk[..count].iter().map(|id| item(id)).collect();
        let orch = &orch;
        async move {
            let (view, reads) = orch.db.local.own_reads(view_items(orch, source, 3)).await;
            assert_eq!(view.unwrap().items.len(), count);
            reads
        }
    };
    let (few, many) = (reads(5).await, reads(50).await);
    assert_eq!(many.checkouts, 2, "one local read and one per database");
    assert!(many.statements > 0);
    assert_eq!(few, many, "the cost follows the queue's length");
}

#[tokio::test]
async fn an_operator_drop_stores_a_waiter_for_its_wake_and_names_who_fills_a_freed_seat() {
    use cairn_core::internal::execution::placement::protection::{Actor, Mutation};
    use cairn_core::internal::execution::queue::testing::{
        seed_execution, seed_job, seed_project, seed_stored_status,
    };
    let orch = crate::test_support::test_orchestrator(
        cairn_core_base::storage::migrated_test_db("queue-operator-drops.db").await,
    );
    let db = &orch.db.local;
    seed_project(db).await;
    let ids = ["d1", "d2", "w1", "w2", "w3", "q1"];
    for (n, id) in ids.iter().enumerate() {
        seed_execution(db, n + 1, id).await;
    }
    for (id, status) in [
        ("d1", "complete"),
        ("d2", "complete"),
        ("w1", "running"),
        ("w2", "running"),
        ("w3", "running"),
        ("q1", "pending"),
    ] {
        seed_job(db, id, &format!("job-{id}"), status).await;
    }
    db.execute_script(
            "INSERT INTO merge_requests
               (id,job_id,project_id,issue_id,title,source_branch,target_branch,status,merge_method,opened_at,updated_at)
             VALUES('pr-d1','job-d1','p','i-d1','PR','d1','main','open','squash',1,1),
                   ('pr-d2','job-d2','p','i-d2','PR','d2','main','open','squash',1,1);
             INSERT INTO run_queue(execution_id,issue_id,rank,added_at,seat_place) VALUES
               ('d1','i-d1',1,1,1),('d2','i-d2',2,1,2),('w1','i-w1',3,1,3),
               ('w2','i-w2',4,1,4),('w3','i-w3',5,1,5),('q1','i-q1',6,1,0);",
        )
        .await
        .unwrap();
    seed_stored_status(db).await;
    orch.update_settings(cairn_core::models::UpdateSettings {
        max_concurrent_executions: Some(5),
        ..Default::default()
    })
    .unwrap();
    let shown = |state: &queue::QueueState| -> Vec<String> {
        state
            .items
            .iter()
            .filter(|item| !item.parked)
            .map(|item| item.execution_id.clone())
            .collect()
    };
    let stored = || async {
        queue::stored_rows(db)
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.execution_id)
            .collect::<Vec<_>>()
    };
    let operator_move = |id: &str, beside: &'static str, after: bool| {
        let id = id.to_owned();
        let orch = &orch;
        async move {
            let change = queue::apply_override_with_delta(
                orch,
                Actor {
                    provenance: serde_json::json!({"source": "desktop"}),
                    project_id: None,
                    thread_id: None,
                },
                Mutation::Move {
                    execution_id: id.clone(),
                    position: 1,
                },
                Some((beside, after)),
            )
            .await
            .unwrap();
            let message = move_message(orch, &id, &change).await;
            (change, message)
        }
    };
    let before = queue::read(&orch).await.unwrap();
    assert_eq!(shown(&before), ["w1", "w2", "w3", "d1", "d2", "q1"]);

    let (change, message) = operator_move("d2", "w2", false).await;
    assert_eq!(shown(&change), ["w1", "w2", "w3", "d1", "d2", "q1"]);
    assert_eq!(message, "Moved to position 5; no seat changed hands.");
    assert_eq!(
        stored().await,
        ["d1", "w1", "d2", "w2", "w3", "q1"],
        "stored just before w2, not at the top"
    );
    assert!(change.lost_seats.is_empty() && change.gained_seats.is_empty());

    let (change, message) = operator_move("w3", "q1", true).await;
    assert_eq!(shown(&change), ["w1", "w2", "q1", "d1", "d2", "w3"]);
    assert_eq!(
            message,
            "Moved to position 6, 1st in line for a seat. It gave up its seat, and eligible running work will yield \
             at its next safe boundary. It runs at the next free seat. p/6 took the freed seat."
        );

    db.execute("UPDATE jobs SET status='running' WHERE id='job-d2'", ())
        .await
        .unwrap();
    seed_stored_status(db).await;
    let woken = queue::read(&orch).await.unwrap();
    assert_eq!(&shown(&woken)[..3], ["w1", "d2", "w2"]);
}
