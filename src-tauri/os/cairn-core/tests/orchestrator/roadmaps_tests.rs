use std::sync::Arc;

use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core::roadmaps::*;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::{CapturingEmitter, TestServicesBuilder};
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
use serde_json::{json, Value};

const IDLE: i64 = 3_600;

async fn fixture(name: &str) -> (Orchestrator, Arc<LocalDb>) {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db(name).await);
    let mut seed = String::from(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES('p','default','P','p','/tmp/p',1,1), ('q','default','Q','q','/tmp/q',1,1);
         INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
           VALUES('t-lead','p','lead','active','none',1,1), ('t-a','p','a','active','none',1,1),
                 ('t-b','p','b','active','none',1,1), ('t-shut','p','shut','closed','none',1,1),
                 ('t-q','q','far','active','none',1,1);
         INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
           VALUES('i-q','q',1,'Far issue','backlog','backlog','none',1,1);",
    );
    for number in 1..=4 {
        seed.push_str(&format!(
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES('i{number}','p',{number},'Issue {number}','backlog','backlog','none',1,1);"
        ));
    }
    db.execute_script(seed).await.unwrap();
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(db.clone(), search)),
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    (orch, db)
}

fn thread(name: &str) -> Actor {
    Actor::Thread {
        id: format!("t-{name}"),
        name: name.to_string(),
    }
}

async fn make(orch: &Orchestrator, actor: &Actor, slices: Value) -> Result<String, String> {
    let spec = parse_create(&json!({
        "slug": "r", "title": "Pairing", "goal": "Machines join by themselves",
        "lead": "lead", "idle_after_hours": 1, "slices": slices,
    }))?;
    create(orch, "p", actor, spec, false).await
}

async fn edit(orch: &Orchestrator, actor: &Actor, payload: Value) -> Result<String, String> {
    patch(orch, "p", "r", actor, parse_patch(&payload)?, false).await
}

async fn roadmap(db: &LocalDb) -> Roadmap {
    load_by_slug(db, "p", "r").await.unwrap().unwrap()
}

async fn states(db: &LocalDb) -> Vec<(String, SliceState)> {
    roadmap(db)
        .await
        .slices
        .into_iter()
        .map(|slice| (slice.slug, slice.state))
        .collect()
}

async fn set(db: &LocalDb, issue: &str, status: &str) {
    db.execute(
        "UPDATE issues SET status = ?1 WHERE id = ?2",
        (status.to_string(), issue.to_string()),
    )
    .await
    .unwrap();
}

async fn told(db: &LocalDb) -> Vec<String> {
    db.query_all(
        "SELECT t.name, m.id, m.urgency FROM messages m
           JOIN message_recipients r ON r.message_id = m.id
           JOIN jobs j ON j.id = r.recipient_job_id
           JOIN threads t ON t.id = j.thread_id
          WHERE m.id LIKE 'reconcile:roadmap:%' ORDER BY m.rowid"
            .to_string(),
        (),
        |row| {
            let id = row.text(1)?;
            let kind = id.split(':').nth(3).unwrap_or_default().to_string();
            Ok(format!("{} {kind} {}", row.text(0)?, row.text(2)?))
        },
    )
    .await
    .unwrap()
}

async fn last_text(db: &LocalDb) -> String {
    db.query_opt_text(
        "SELECT content FROM messages WHERE id LIKE 'reconcile:roadmap:%' ORDER BY rowid DESC LIMIT 1",
        (),
    )
    .await
    .unwrap()
    .unwrap()
}

#[tokio::test]
async fn creation_wakes_other_owners_of_ready_slices_and_not_the_creator() {
    let (orch, db) = fixture("roadmap-create.db").await;
    let summary = make(
        &orch,
        &thread("a"),
        json!([
            {"slug": "mine", "title": "Mine", "owner": "a"},
            {"slug": "theirs", "title": "Theirs", "owner": "cairn://p/p/t/b",
             "description": "Do the boot half", "issues": ["cairn://p/p/1"]},
            {"slug": "later", "title": "Later", "owner": "b", "after": ["mine"]},
        ]),
    )
    .await
    .unwrap();
    assert!(
        summary.contains("0/3 done, 2 ready, 1 blocked"),
        "{summary}"
    );
    assert_eq!(told(&db).await, ["b ready steer"]);
    let text = last_text(&db).await;
    for part in [
        "cairn://p/p/roadmaps/r",
        "Machines join by themselves",
        "Do the boot half",
        "cairn://p/p/1 (backlog)",
        "it waits on no other slice",
    ] {
        assert!(text.contains(part), "{part} in {text}");
    }
    let slices = roadmap(&db).await.slices;
    assert!(slices[0].ready_since.is_some() && slices[0].ready_notified_at.is_some());
    assert_eq!(slices[2].ready_since, None);

    let now = slices[0].ready_since.unwrap();
    for pass in 0..3 {
        sweep_at(&orch, now + pass).await;
    }
    assert_eq!(told(&db).await.len(), 1, "one wake per ready episode");
}

#[tokio::test]
async fn a_bare_owner_names_the_thread_even_where_a_project_resource_shares_its_name() {
    let (orch, db) = fixture("roadmap-noun-owner.db").await;
    let slices = json!([{"slug": "one", "title": "One", "owner": "issues"}]);
    let refused = make(&orch, &thread("lead"), slices.clone())
        .await
        .unwrap_err();
    assert!(refused.contains("names no thread"), "{refused}");
    db.execute_script(
        "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
           VALUES('t-issues','p','issues','active','none',1,1);",
    )
    .await
    .unwrap();
    make(&orch, &thread("lead"), slices).await.unwrap();
    assert_eq!(told(&db).await, ["issues ready steer"]);
}

#[tokio::test]
async fn a_landed_upstream_readies_the_next_slice_once_and_the_last_completes_the_roadmap() {
    let (orch, db) = fixture("roadmap-progress.db").await;
    make(
        &orch,
        &thread("lead"),
        json!([
            {"slug": "one", "title": "One", "owner": "lead", "issues": ["cairn://p/p/1", "cairn://p/p/2"]},
            {"slug": "two", "title": "Two", "owner": "a", "after": ["one"], "issues": ["cairn://p/p/3"]},
        ]),
    )
    .await
    .unwrap();
    let now = roadmap(&db).await.created_at;
    set(&db, "i1", "merged").await;
    set(&db, "i2", "closed").await;
    sweep_at(&orch, now + 1).await;
    assert_eq!(
        states(&db).await,
        [
            ("one".into(), SliceState::Ready),
            ("two".into(), SliceState::Blocked)
        ],
        "a closed issue does not land a slice"
    );
    assert!(told(&db).await.is_empty());

    set(&db, "i2", "done").await;
    sweep_at(&orch, now + 2).await;
    sweep_at(&orch, now + 3).await;
    assert_eq!(told(&db).await, ["a ready steer"]);
    assert!(last_text(&db).await.contains("done upstream: `one`"));

    set(&db, "i3", "merged").await;
    sweep_at(&orch, now + 4).await;
    sweep_at(&orch, now + 5).await;
    let done = roadmap(&db).await;
    assert_eq!(
        (done.status, done.ended_at),
        (RoadmapStatus::Done, Some(now + 4))
    );
    assert_eq!(told(&db).await, ["a ready steer", "lead done steer"]);

    set(&db, "i3", "active").await;
    sweep_at(&orch, now + 6).await;
    assert_eq!(roadmap(&db).await.status, RoadmapStatus::Done);
    let refused = edit(
        &orch,
        &thread("lead"),
        json!({"slices": [{"slug": "three", "title": "Three", "owner": "a"}]}),
    )
    .await
    .unwrap_err();
    assert!(refused.contains("status:\"active\""), "{refused}");
}

#[tokio::test]
async fn an_idle_slice_reminds_its_owner_then_its_lead_then_nobody() {
    let (orch, db) = fixture("roadmap-stall.db").await;
    make(
        &orch,
        &thread("lead"),
        json!([
            {"slug": "theirs", "title": "Theirs", "owner": "a", "issues": ["cairn://p/p/1"]},
            {"slug": "own", "title": "Own", "owner": "lead"},
        ]),
    )
    .await
    .unwrap();
    let start = roadmap(&db).await.created_at;
    sweep_at(&orch, start + IDLE - 1).await;
    assert_eq!(told(&db).await, ["a ready steer"]);

    sweep_at(&orch, start + IDLE).await;
    let reminded = ["a ready steer", "a stall steer", "lead stall steer"];
    assert_eq!(told(&db).await, reminded);
    sweep_at(&orch, start + 2 * IDLE - 1).await;
    assert_eq!(told(&db).await, reminded);

    for later in [2 * IDLE, 3 * IDLE, 90 * IDLE] {
        sweep_at(&orch, start + later).await;
    }
    let all = [
        "a ready steer",
        "a stall steer",
        "lead stall steer",
        "lead escalation steer",
    ];
    assert_eq!(
        told(&db).await,
        all,
        "the lead hears once, and never as its own escalation"
    );
    assert!(last_text(&db).await.contains("was reminded"));

    set(&db, "i1", "active").await;
    sweep_at(&orch, start + 91 * IDLE).await;
    let slice = roadmap(&db).await.slices[0].clone();
    assert_eq!(
        (
            slice.ready_since,
            slice.ready_notified_at,
            slice.owner_stalled_at,
            slice.lead_escalated_at
        ),
        (None, None, None, None)
    );
    set(&db, "i1", "failed").await;
    sweep_at(&orch, start + 92 * IDLE).await;
    assert_eq!(told(&db).await.last().unwrap(), "a ready steer");
    assert_eq!(told(&db).await.len(), all.len() + 1);
}

#[tokio::test]
async fn a_closed_owner_is_not_woken_and_does_not_keep_the_lead_from_hearing() {
    let (orch, db) = fixture("roadmap-closed-owner.db").await;
    make(
        &orch,
        &thread("lead"),
        json!([
            {"slug": "gate", "title": "Gate", "owner": "lead", "issues": ["cairn://p/p/1"]},
            {"slug": "theirs", "title": "Theirs", "owner": "a", "after": ["gate"]},
        ]),
    )
    .await
    .unwrap();
    let start = roadmap(&db).await.created_at;
    db.execute("UPDATE threads SET status = 'closed' WHERE id = 't-a'", ())
        .await
        .unwrap();
    set(&db, "i1", "merged").await;
    sweep_at(&orch, start).await;
    let slice = roadmap(&db).await.slices[1].clone();
    assert_eq!(
        (slice.ready_since, slice.ready_notified_at),
        (Some(start), None)
    );
    sweep_at(&orch, start + IDLE).await;
    assert!(told(&db).await.is_empty());
    sweep_at(&orch, start + 2 * IDLE).await;
    sweep_at(&orch, start + 3 * IDLE).await;
    assert_eq!(told(&db).await, ["lead escalation steer"]);
    assert!(last_text(&db).await.contains("cairn://p/p/t/a is closed"));
    let slice = roadmap(&db).await.slices[1].clone();
    assert_eq!(slice.owner_stalled_at, Some(start + IDLE));
    assert_eq!(slice.lead_escalated_at, Some(start + 2 * IDLE));

    db.execute("UPDATE threads SET status = 'active' WHERE id = 't-a'", ())
        .await
        .unwrap();
    sweep_at(&orch, start + 4 * IDLE).await;
    assert_eq!(
        told(&db).await,
        ["lead escalation steer", "a ready steer"],
        "the held ready wake arrives on reopening"
    );
}

#[tokio::test]
async fn pausing_silences_tells_the_lead_and_resuming_starts_again() {
    let (orch, db) = fixture("roadmap-pause.db").await;
    make(
        &orch,
        &thread("lead"),
        json!([
            {"slug": "one", "title": "One", "owner": "a"},
            {"slug": "two", "title": "Two", "owner": "b"},
        ]),
    )
    .await
    .unwrap();
    let start = roadmap(&db).await.created_at;
    let refused = edit(&orch, &thread("b"), json!({"status": "paused"}))
        .await
        .unwrap_err();
    assert!(refused.contains("reason"), "{refused}");
    assert_eq!(roadmap(&db).await.status, RoadmapStatus::Active);

    edit(
        &orch,
        &thread("b"),
        json!({"status": "paused", "reason": "hardware is late"}),
    )
    .await
    .unwrap();
    let notice = last_text(&db).await;
    assert!(
        notice.contains("cairn://p/p/t/b paused") && notice.contains("hardware is late"),
        "{notice}"
    );
    assert_eq!(told(&db).await.last().unwrap(), "lead paused passive");
    let quiet = told(&db).await.len();
    sweep_at(&orch, start + 50 * IDLE).await;
    assert_eq!(told(&db).await.len(), quiet);
    assert!(roadmap(&db)
        .await
        .slices
        .iter()
        .all(|slice| slice.ready_since.is_none()));

    edit(&orch, &thread("b"), json!({"status": "active"}))
        .await
        .unwrap();
    assert_eq!(
        told(&db).await[quiet..],
        ["a ready steer"],
        "the thread that resumed it is not woken about its own slice"
    );
    edit(&orch, &thread("lead"), json!({"status": "closed"}))
        .await
        .unwrap();
    sweep_at(&orch, start + 99 * IDLE).await;
    assert_eq!(told(&db).await.len(), quiet + 1);
}

#[tokio::test]
async fn dropping_reassigning_and_finishing_by_patch_follow_the_derived_state() {
    let (orch, db) = fixture("roadmap-patch.db").await;
    make(
        &orch,
        &thread("lead"),
        json!([
            {"slug": "one", "title": "One", "owner": "lead"},
            {"slug": "two", "title": "Two", "owner": "a", "after": ["one"]},
        ]),
    )
    .await
    .unwrap();
    let refused = edit(&orch, &thread("lead"), json!({"status": "done"}))
        .await
        .unwrap_err();
    assert!(refused.contains("0/2 slices"), "{refused}");

    edit(
        &orch,
        &thread("lead"),
        json!({"slices": [{"slug": "one", "dropped": true, "reason": "not needed"}]}),
    )
    .await
    .unwrap();
    assert_eq!(
        states(&db).await,
        [
            ("one".into(), SliceState::Dropped),
            ("two".into(), SliceState::Ready)
        ]
    );
    assert_eq!(told(&db).await, ["a ready steer"]);

    edit(
        &orch,
        &thread("lead"),
        json!({"slices": [{"slug": "two", "owner": "b"}]}),
    )
    .await
    .unwrap();
    assert_eq!(told(&db).await, ["a ready steer", "b ready steer"]);

    edit(
        &orch,
        &thread("lead"),
        json!({"slices": [{"slug": "one", "dropped": false}]}),
    )
    .await
    .unwrap();
    assert_eq!(states(&db).await[1].1, SliceState::Blocked);

    for issue in ["i1", "i2"] {
        set(&db, issue, "merged").await;
    }
    edit(
        &orch,
        &thread("a"),
        json!({"slices": [
            {"slug": "one", "attach": ["cairn://p/p/1"]},
            {"slug": "two", "attach": ["cairn://p/p/2"]},
        ]}),
    )
    .await
    .unwrap();
    assert_eq!(roadmap(&db).await.status, RoadmapStatus::Done);
    assert_eq!(told(&db).await.last().unwrap(), "lead done steer");
}

#[tokio::test]
async fn a_patch_that_asks_for_done_tells_the_lead_from_active_and_from_paused() {
    for paused in [false, true] {
        let (orch, db) = fixture("roadmap-explicit-done.db").await;
        make(
            &orch,
            &thread("lead"),
            json!([{"slug": "one", "title": "One", "owner": "lead"}]),
        )
        .await
        .unwrap();
        if paused {
            edit(&orch, &thread("lead"), json!({"status": "paused"}))
                .await
                .unwrap();
        }
        set(&db, "i1", "merged").await;
        edit(
            &orch,
            &thread("a"),
            json!({"status": "done", "slices": [{"slug": "one", "attach": ["cairn://p/p/1"]}]}),
        )
        .await
        .unwrap();
        let done = roadmap(&db).await;
        assert_eq!(done.status, RoadmapStatus::Done, "paused: {paused}");
        assert!(done.ended_at.is_some() && done.completion_notified_at.is_some());
        sweep_at(&orch, done.created_at + IDLE).await;
        assert_eq!(told(&db).await, ["lead done steer"], "paused: {paused}");
    }
}

#[tokio::test]
async fn a_lead_closed_at_completion_hears_once_on_reopening() {
    let (orch, db) = fixture("roadmap-done-closed-lead.db").await;
    make(
        &orch,
        &thread("lead"),
        json!([{"slug": "one", "title": "One", "owner": "lead", "issues": ["cairn://p/p/1"]}]),
    )
    .await
    .unwrap();
    let now = roadmap(&db).await.created_at;
    db.execute(
        "UPDATE threads SET status = 'closed' WHERE id = 't-lead'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM jobs WHERE thread_id = 't-lead'", ())
            .await
            .unwrap(),
        Some(0),
        "the lead has no session to hold a message"
    );
    set(&db, "i1", "merged").await;
    sweep_at(&orch, now + 1).await;
    sweep_at(&orch, now + 2).await;
    let done = roadmap(&db).await;
    assert_eq!(
        (done.status, done.ended_at, done.completion_notified_at),
        (RoadmapStatus::Done, Some(now + 1), None)
    );
    assert!(told(&db).await.is_empty());

    db.execute(
        "UPDATE threads SET status = 'active' WHERE id = 't-lead'",
        (),
    )
    .await
    .unwrap();
    sweep_at(&orch, now + 3).await;
    sweep_at(&orch, now + 4).await;
    assert_eq!(told(&db).await, ["lead done steer"]);
    assert_eq!(roadmap(&db).await.completion_notified_at, Some(now + 3));
}

#[tokio::test]
async fn a_slice_sequence_is_bounded_and_a_stored_extreme_can_still_be_edited() {
    let (orch, db) = fixture("roadmap-seq.db").await;
    let slice = |seq: i64| json!([{"slug": "one", "title": "One", "owner": "lead", "seq": seq}]);
    for seq in [-1, 1_000_001, i64::MAX] {
        let error = make(&orch, &thread("lead"), slice(seq)).await.unwrap_err();
        assert!(error.contains("seq is a whole number from 0"), "{error}");
    }
    make(&orch, &thread("lead"), slice(1_000_000))
        .await
        .unwrap();
    db.execute("UPDATE roadmap_slices SET seq = ?1", (i64::MAX,))
        .await
        .unwrap();
    edit(
        &orch,
        &thread("lead"),
        json!({"slices": [{"slug": "one", "seq": 1}, {"slug": "two", "title": "Two", "owner": "lead"}]}),
    )
    .await
    .unwrap();
    let slugs: Vec<String> = roadmap(&db)
        .await
        .slices
        .into_iter()
        .map(|slice| slice.slug)
        .collect();
    assert_eq!(slugs, ["one", "two"]);
}

#[tokio::test]
async fn a_bare_name_is_a_thread_even_when_a_project_resource_has_that_name() {
    let (orch, db) = fixture("roadmap-bare-names.db").await;
    db.execute_script(
        "INSERT INTO threads(id, project_id, parent_thread_id, name, status, attention, created_at, updated_at)
           VALUES('t-metrics','p',NULL,'metrics','active','none',1,1),
                 ('t-kid','p','t-metrics','kid','active','none',1,1),
                 ('t-far-metrics','q',NULL,'metrics','active','none',1,1);"
            .to_string(),
    )
    .await
    .unwrap();
    make(
        &orch,
        &thread("lead"),
        json!([
            {"slug": "bare", "title": "Bare", "owner": "metrics"},
            {"slug": "child", "title": "Child", "owner": "metrics/kid"},
            {"slug": "full", "title": "Full", "owner": "cairn://p/p/t/metrics/kid"},
            {"slug": "flat", "title": "Flat", "owner": "cairn://p/p/a"},
        ]),
    )
    .await
    .unwrap();
    edit(&orch, &thread("lead"), json!({"lead": "metrics"}))
        .await
        .unwrap();
    let roadmap = roadmap(&db).await;
    assert_eq!(roadmap.lead.id, "t-metrics");
    let owners: Vec<_> = roadmap
        .slices
        .iter()
        .map(|slice| slice.owner.id.as_str())
        .collect();
    assert_eq!(owners, ["t-metrics", "t-kid", "t-kid", "t-a"]);

    let refused = edit(
        &orch,
        &thread("lead"),
        json!({"lead": "cairn://p/q/t/metrics"}),
    )
    .await
    .unwrap_err();
    assert!(refused.contains("another project"), "{refused}");
}

#[tokio::test]
async fn a_refused_write_leaves_nothing_behind() {
    let (orch, db) = fixture("roadmap-refusals.db").await;
    let slice = |extra: Value| {
        let mut slice = json!({"slug": "one", "title": "One", "owner": "a"});
        for (key, value) in extra.as_object().unwrap() {
            slice[key] = value.clone();
        }
        json!([slice])
    };
    for (slices, says) in [
        (slice(json!({"after": ["one"]})), "wait on itself"),
        (slice(json!({"after": ["none"]})), "not a slice"),
        (slice(json!({"owner": "nobody"})), "names no thread"),
        (slice(json!({"owner": "shut"})), "is closed"),
        (
            slice(json!({"owner": "cairn://p/q/t/far"})),
            "another project",
        ),
        (
            slice(json!({"issues": ["cairn://p/p/99"]})),
            "names no issue",
        ),
        (
            slice(json!({"issues": ["cairn://p/q/1"]})),
            "another project",
        ),
        (slice(json!({"state": "done"})), "never written"),
        (slice(json!({"slug": "Bad Slug"})), "lowercase"),
        (
            json!([
                {"slug": "one", "title": "One", "owner": "a", "after": ["three"]},
                {"slug": "two", "title": "Two", "owner": "a", "after": ["one"]},
                {"slug": "three", "title": "Three", "owner": "a", "after": ["two"]},
            ]),
            "wait on each other",
        ),
    ] {
        let error = make(&orch, &thread("lead"), slices).await.unwrap_err();
        assert!(error.contains(says), "{says}: {error}");
    }
    let bare = parse_create(&json!({"slug": "r", "title": "T", "goal": "G"})).unwrap();
    let error = create(&orch, "p", &Actor::Operator, bare.clone(), false)
        .await
        .unwrap_err();
    assert!(error.contains("name the lead thread"), "{error}");
    let preview = create(&orch, "p", &thread("a"), bare.clone(), true)
        .await
        .unwrap();
    assert!(preview.starts_with("Would create"), "{preview}");
    for table in ["roadmaps", "roadmap_slices", "messages"] {
        assert_eq!(
            db.query_opt_i64(format!("SELECT COUNT(*) FROM {table}"), ())
                .await
                .unwrap(),
            Some(0),
            "{table}"
        );
    }

    create(&orch, "p", &thread("a"), bare.clone(), false)
        .await
        .unwrap();
    assert_eq!(
        roadmap(&db).await.lead.id,
        "t-a",
        "the creator leads by default"
    );
    let error = create(&orch, "p", &thread("a"), bare, false)
        .await
        .unwrap_err();
    assert!(error.contains("already exists"), "{error}");
    let error = edit(
        &orch,
        &thread("a"),
        json!({"slices": [{"slug": "typo", "attach": ["cairn://p/p/1"]}]}),
    )
    .await
    .unwrap_err();
    assert!(error.contains("has no slice `typo`"), "{error}");
}

#[test]
fn two_patches_that_each_add_half_a_cycle_never_both_land() {
    let runtime = cairn_core_base::storage::race_runtime();
    let (orch, db) = runtime.block_on(fixture("roadmap-race.db"));
    runtime
        .block_on(make(
            &orch,
            &thread("lead"),
            json!([
                {"slug": "one", "title": "One", "owner": "lead"},
                {"slug": "two", "title": "Two", "owner": "lead"},
            ]),
        ))
        .unwrap();
    for round in 0..20 {
        runtime
            .block_on(edit(
                &orch,
                &thread("lead"),
                json!({"slices": [{"slug": "one", "after": []}, {"slug": "two", "after": []}]}),
            ))
            .unwrap();
        let (rt, orch) = (&runtime, &orch);
        let landed = cairn_core_base::storage::race_on_threads(
            [("one", "two"), ("two", "one")].map(|(slug, after)| {
                move || {
                    rt.block_on(edit(
                        orch,
                        &thread("lead"),
                        json!({"slices": [{"slug": slug, "after": [after]}]}),
                    ))
                    .is_ok()
                }
            }),
        );
        assert_eq!(
            landed.iter().filter(|landed| **landed).count(),
            1,
            "round {round}"
        );
        let edges: usize = runtime
            .block_on(roadmap(&db))
            .slices
            .iter()
            .map(|slice| slice.upstream.len())
            .sum();
        assert_eq!(edges, 1, "round {round}");
    }
}

#[tokio::test]
async fn deleting_threads_and_issues_leaves_every_slice_owned() {
    let (orch, db) = fixture("roadmap-delete.db").await;
    make(
        &orch,
        &thread("lead"),
        json!([
            {"slug": "one", "title": "One", "owner": "a", "issues": ["cairn://p/p/1"]},
            {"slug": "two", "title": "Two", "owner": "b"},
        ]),
    )
    .await
    .unwrap();
    cairn_core::issues::crud::delete_db(&db, "i1", "device")
        .await
        .unwrap();
    assert!(roadmap(&db).await.slices[0].issues.is_empty());
    let delete = |id: &'static str| {
        let db = db.clone();
        async move {
            let _ = cairn_core::threads::crud::delete(
                &db,
                &CapturingEmitter::new(),
                &Arc::default(),
                id,
                "device",
            )
            .await
            .unwrap();
        }
    };
    delete("t-a").await;
    assert_eq!(roadmap(&db).await.slices[0].owner.id, "t-lead");
    delete("t-lead").await;
    let left = roadmap(&db).await;
    assert_eq!(left.lead.id, "t-b");
    assert!(left.slices.iter().all(|slice| slice.owner.id == "t-b"));
    delete("t-b").await;
    assert!(load_by_slug(&db, "p", "r").await.unwrap().is_none());
}

#[tokio::test]
async fn resolving_an_issue_wakes_the_next_owner_through_the_gate_sweep() {
    let (orch, db) = fixture("roadmap-gate-sweep.db").await;
    make(
        &orch,
        &thread("lead"),
        json!([
            {"slug": "one", "title": "One", "owner": "lead", "issues": ["cairn://p/p/1"]},
            {"slug": "two", "title": "Two", "owner": "a", "after": ["one"]},
        ]),
    )
    .await
    .unwrap();
    cairn_core::issues::status::update_status(
        &orch,
        "i1",
        "merged",
        cairn_core::issues::status::ResolutionActor::Agent,
    )
    .await
    .unwrap();
    let now = roadmap(&db).await.created_at + 1;
    cairn_core::execution::gates::sweep::sweep_at(&orch, now)
        .await
        .unwrap();
    assert_eq!(told(&db).await, ["a ready steer"]);
}
