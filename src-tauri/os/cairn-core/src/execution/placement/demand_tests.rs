//! Derived demand on a migrated database, through the settle pass: what
//! counts, what each transition does to the count, how a count moves an entry
//! and never a seat, and what the pass records for it.

use std::collections::HashMap;
use std::sync::Arc;

use cairn_db::turso::params;

use super::*;
use crate::execution::placement::projection::FactTier;
use crate::execution::queue::{self, Activity};
use crate::orchestrator::Orchestrator;
use crate::storage::{LocalDb, RowExt};

const THREADS: &[(&str, &str)] = &[
    ("ta", "alpha"),
    ("tb", "beta"),
    ("tc", "gamma"),
    ("td", "delta"),
    ("t1", "one"),
    ("t2", "two"),
    ("t3", "three"),
    ("t4", "four"),
    ("t5", "five"),
    ("t6", "six"),
    ("t7", "seven"),
    ("t8", "eight"),
];

async fn seed_project(db: &LocalDb, project: &str) {
    let threads: Vec<String> = THREADS
        .iter()
        .map(|(id, name)| format!("('{project}-{id}','{project}','{name}',1,1)"))
        .collect();
    db.execute_script(format!(
        "INSERT OR IGNORE INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('{project}','w','{project}','{project}','/tmp/{project}',1,1);
         INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES {};",
        threads.join(",")
    ))
    .await
    .unwrap();
}

async fn fixture(cap: i64) -> Orchestrator {
    let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
    orch.update_settings(crate::models::UpdateSettings {
        max_concurrent_executions: Some(cap as _),
        ..Default::default()
    })
    .unwrap();
    seed_project(&orch.db.local, "p").await;
    orch
}

/// `ta` as project `p`'s thread id.
fn thread(short: Option<&str>) -> String {
    short.map_or("NULL".into(), |short| format!("'p-{short}'"))
}

/// Runnable entry `id` on issue `i-{id}`, number `n`, in `thread`.
async fn entry(db: &LocalDb, n: usize, id: &str, short: Option<&str>) {
    db.execute_script(format!(
        "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at)
           VALUES('i-{id}','p',{n},'Issue {id}','active',{},1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
           VALUES('{id}','recipe-default','i-{id}','p','running',{n},1);",
        thread(short)
    ))
    .await
    .unwrap();
}

/// The canonical clause waiting on issue `number` of project `p`.
fn on(number: usize) -> String {
    format!(r#"{{"fact":"issue_resolution","issue":"cairn://p/p/{number}","resolution":"merged"}}"#)
}

async fn gate(db: &LocalDb, execution: &str, predicates: Vec<String>) -> Vec<String> {
    let execution = execution.to_string();
    db.write(move |conn| {
        let (execution, predicates) = (execution.clone(), predicates.clone());
        Box::pin(async move {
            cairn_workflow::gates::store::insert_gates_conn(conn, &execution, &predicates, 1).await
        })
    })
    .await
    .unwrap()
}

/// Held execution `id` on its own issue (number `n`, in `thread`, or under
/// `parent`), gated on `predicates`. Seeded under the queue lock so no pass
/// sees it before its gates.
async fn held(
    db: &LocalDb,
    n: usize,
    id: &str,
    short: Option<&str>,
    parent: Option<&str>,
    predicates: Vec<String>,
) -> Vec<String> {
    queue::seeded_under_lock(async {
        db.execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,parent_issue_id,created_at,updated_at)
               VALUES('i-{id}','p',{n},'Waiter {id}','active',{},{},1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,gate_standing)
               VALUES('{id}','recipe-default','i-{id}','p','held',{n},1,'held');",
            thread(short),
            parent.map_or("NULL".into(), |p| format!("'{p}'"))
        ))
        .await
        .unwrap();
        gate(db, id, predicates).await
    })
    .await
}

async fn settle(orch: &Orchestrator) -> queue::QueueState {
    queue::settle(orch).await.unwrap()
}

async fn demand_of(db: &LocalDb, id: &str) -> i64 {
    db.query_opt_i64(
        "SELECT demand FROM run_queue WHERE execution_id = ?1",
        params![id],
    )
    .await
    .unwrap()
    .unwrap_or(-1)
}

async fn listed(db: &LocalDb) -> Vec<String> {
    db.query_all(
        "SELECT execution_id FROM run_queue WHERE parked_at IS NULL ORDER BY rank, execution_id",
        (),
        |row| row.text(0),
    )
    .await
    .unwrap()
}

/// `(reason, payload)` of each demand receipt for `id`, oldest first.
async fn receipts(db: &LocalDb, id: &str) -> Vec<(String, serde_json::Value)> {
    db.query_all(
        "SELECT reason, payload FROM queue_placements
          WHERE execution_id = ?1 AND scorer = 'demand' AND status = 'applied'
            AND job_id = 'demand' AND scorer_version = 1
          ORDER BY sequence",
        params![id],
        |row| Ok((row.text(0)?, serde_json::from_str(&row.text(1)?).unwrap())),
    )
    .await
    .unwrap()
}

async fn write(db: &LocalDb, sql: &str) {
    db.execute_script(sql).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn demand_counts_distinct_other_root_threads() {
    let orch = fixture(1).await;
    let db = orch.db.local.clone();
    entry(&db, 1, "x", Some("ta")).await;
    settle(&orch).await;
    assert_eq!(demand_of(&db, "x").await, 0);

    held(&db, 11, "w1", Some("tb"), None, vec![on(1)]).await;
    held(&db, 12, "w2", Some("tb"), None, vec![on(1)]).await;
    settle(&orch).await;
    assert_eq!(demand_of(&db, "x").await, 1, "two gates from one thread");

    held(&db, 13, "w3", Some("tc"), None, vec![on(1)]).await;
    settle(&orch).await;
    assert_eq!(demand_of(&db, "x").await, 2, "gates from two threads");

    held(&db, 14, "own", Some("ta"), None, vec![on(1)]).await;
    held(&db, 15, "unthreaded", None, None, vec![on(1)]).await;
    settle(&orch).await;
    assert_eq!(
        demand_of(&db, "x").await,
        2,
        "the blocker's own thread and an unthreaded waiter count nothing"
    );

    // A sub-issue's waiter counts under its root thread.
    write(
        &db,
        "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at)
           VALUES('i-parent','p',16,'Parent','active','p-td',1,1);",
    )
    .await;
    held(&db, 17, "sub", None, Some("i-parent"), vec![on(1)]).await;
    settle(&orch).await;
    assert_eq!(demand_of(&db, "x").await, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn demand_is_one_hop() {
    let orch = fixture(1).await;
    let db = orch.db.local.clone();
    entry(&db, 1, "y", Some("ta")).await;
    // x (thread tb) waits on y; w (thread tc) waits on x.
    held(&db, 2, "x", Some("tb"), None, vec![on(1)]).await;
    held(&db, 3, "w", Some("tc"), None, vec![on(2)]).await;
    settle(&orch).await;
    assert_eq!(demand_of(&db, "y").await, 1, "only x's thread waits on y");
    assert_eq!(demand_of(&db, "x").await, -1, "held work is not listed");
}

/// Each transition that ends an edge writes the fact the read joins on, so
/// the next settle's count follows it with no edge bookkeeping of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_transition_ends_or_restores_an_edge() {
    let orch = fixture(1).await;
    let db = orch.db.local.clone();
    entry(&db, 1, "x", Some("ta")).await;
    entry(&db, 2, "z", Some("ta")).await;
    let mut gates = HashMap::new();
    for (n, name) in [
        "satisfied",
        "foreclosed",
        "released",
        "withdrawn",
        "superseded",
        "resolved",
        "replaced",
        "reparented",
    ]
    .iter()
    .enumerate()
    {
        let short = format!("t{}", n + 1);
        let ids = held(&db, 10 + n, name, Some(&short), None, vec![on(1)]).await;
        gates.insert(*name, ids[0].clone());
    }
    settle(&orch).await;
    assert_eq!(demand_of(&db, "x").await, 8);

    let mut expected = 8;
    let step = |sql: String| {
        let db = db.clone();
        let orch = &orch;
        async move {
            if !sql.is_empty() {
                write(&db, &sql).await;
            }
            settle(orch).await;
            demand_of(&db, "x").await
        }
    };
    expected -= 1;
    let satisfied = gates["satisfied"].clone();
    db.write(move |conn| {
        let gate = satisfied.clone();
        Box::pin(async move {
            cairn_workflow::gates::store::record_outcome_conn(conn, &gate, "satisfied", Some(5))
                .await
        })
    })
    .await
    .unwrap();
    assert_eq!(step(String::new()).await, expected, "satisfied");

    expected -= 1;
    let foreclosed = gates["foreclosed"].clone();
    db.write(move |conn| {
        let gate = foreclosed.clone();
        Box::pin(async move {
            cairn_workflow::gates::store::latch_foreclosure_conn(conn, &gate, 5, "closed").await
        })
    })
    .await
    .unwrap();
    assert_eq!(step(String::new()).await, expected, "foreclosed");

    expected -= 1;
    assert_eq!(
        step(
            "UPDATE executions SET released_at = 5, gate_standing = NULL WHERE id = 'released';"
                .into()
        )
        .await,
        expected,
        "released"
    );

    expected -= 1;
    assert_eq!(
        step(
            "UPDATE executions SET lifecycle = 'withdrawn', status = 'withdrawn', gate_standing = NULL WHERE id = 'withdrawn';
             DELETE FROM execution_gates WHERE execution_id = 'withdrawn';"
                .into()
        )
        .await,
        expected,
        "withdrawn"
    );

    expected -= 1;
    db.write(|conn| {
        Box::pin(async move {
            conn.execute(
                "UPDATE executions SET lifecycle = 'superseded' WHERE id = 'superseded'",
                (),
            )
            .await?;
            let written = cairn_db::stored_status::executions::set_superseded(
                conn,
                "superseded",
                Some("p"),
                Some(2),
            )
            .await?;
            assert!(written.changed());
            Ok(())
        })
    })
    .await
    .unwrap();
    assert_eq!(step(String::new()).await, expected, "superseded");

    expected -= 1;
    db.write(|conn| {
        Box::pin(async move {
            let written = cairn_db::stored_status::executions::set_issue_resolved(
                conn,
                "i-resolved",
                Some("p"),
                cairn_db::stored_status::executions::IssueResolution::Closed,
            )
            .await?;
            assert!(written.changed());
            Ok(())
        })
    })
    .await
    .unwrap();
    assert_eq!(step(String::new()).await, expected, "waiter issue resolved");
    expected += 1;
    db.write(|conn| {
        Box::pin(async move {
            let written = cairn_db::stored_status::executions::set_issue_reopened(
                conn,
                "i-resolved",
                Some("p"),
            )
            .await?;
            assert!(written.changed());
            Ok(())
        })
    })
    .await
    .unwrap();
    assert_eq!(step(String::new()).await, expected, "waiter issue reopened");

    // A gate replaced by one on another blocker moves its demand there.
    expected -= 1;
    let replaced = gates["replaced"].clone();
    db.write(move |conn| {
        let gate = replaced.clone();
        Box::pin(async move { cairn_workflow::gates::store::delete_gate_conn(conn, &gate).await })
    })
    .await
    .unwrap();
    gate(&db, "replaced", vec![on(2)]).await;
    assert_eq!(step(String::new()).await, expected, "replaced");
    assert_eq!(demand_of(&db, "z").await, 1, "the new blocker gains it");

    expected -= 1;
    assert_eq!(
        step("UPDATE issues SET parent_thread_id = 'p-ta' WHERE id = 'i-reparented';".into()).await,
        expected,
        "reparented into the blocker's thread"
    );
    expected += 1;
    assert_eq!(
        step("UPDATE issues SET parent_thread_id = 'p-t8' WHERE id = 'i-reparented';".into()).await,
        expected,
        "reparented out again"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seated_blocker_shows_its_count_and_its_owner_gets_a_note() {
    let orch = fixture(1).await;
    let db = orch.db.local.clone();
    entry(&db, 1, "s", Some("ta")).await;
    entry(&db, 2, "a", Some("tb")).await;
    entry(&db, 3, "d", Some("tb")).await;
    settle(&orch).await;
    held(&db, 10, "w", Some("tc"), None, vec![on(1)]).await;
    let state = settle(&orch).await;
    assert!(state.runs("s"));
    assert_eq!(demand_of(&db, "s").await, 1);
    assert_eq!(listed(&db).await, ["s", "a", "d"], "its rank is unchanged");
    let receipt = receipts(&db, "s").await;
    assert_eq!(receipt.len(), 1);
    assert_eq!(receipt[0].0, "1 thread waiting");
    assert_eq!(receipt[0].1["seated"], true);
    assert_eq!(receipt[0].1["from_rank"], 1);
    assert_eq!(receipt[0].1["to_rank"], 1);
    let owner = Owner {
        project_id: "p".into(),
        thread_id: Some("p-ta".into()),
    };
    let notes = db
        .query_opt_text(
            "SELECT json_extract(payload, '$.queue_notes') FROM queue_placement_jobs WHERE id = ?1",
            params![format!("rescore:{}", owner.key())],
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Vec<String>>(&notes).unwrap(),
        ["p/1: 1 thread waiting (gamma); running 1/1"]
    );
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM queued_messages", ())
            .await
            .unwrap(),
        Some(0),
        "a note is passive: nothing is woken"
    );

    // d becomes demanded below the line, then takes the seat s frees; the
    // seat does not write its count back to zero.
    held(&db, 11, "wd", Some("tc"), None, vec![on(3)]).await;
    settle(&orch).await;
    assert_eq!(listed(&db).await, ["s", "d", "a"]);
    let before = receipts(&db, "d").await.len();
    write(
        &db,
        "UPDATE executions SET lifecycle = 'withdrawn', status = 'withdrawn' WHERE id = 's';",
    )
    .await;
    let state = settle(&orch).await;
    assert!(state.runs("d"));
    assert_eq!(demand_of(&db, "d").await, 1);
    let after = receipts(&db, "d").await;
    assert_eq!(after.len(), before, "seating it writes no receipt");
    assert!(after.iter().all(|(_, payload)| payload["count"] != 0));
}

/// The measurement's 'lost demand while still queued' predicate, as the PR's
/// query states it: the receipts for `id` it matches.
async fn lost_demand(db: &LocalDb, id: &str) -> i64 {
    db.query_opt_i64(
        "SELECT COUNT(*) FROM queue_placements WHERE scorer = 'demand' AND execution_id = ?1
            AND json_extract(payload, '$.from_count') > 0 AND json_extract(payload, '$.count') = 0
            AND json_extract(payload, '$.seated_after') = 0",
        params![id],
    )
    .await
    .unwrap()
    .unwrap_or(0)
}

/// A passed entry and an entry that lost its demand both write a count-0
/// receipt; `from_count` tells them apart, so only the second reads as lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_passed_entry_does_not_read_as_lost_demand() {
    let orch = fixture(1).await;
    let db = orch.db.local.clone();
    entry(&db, 1, "s", Some("ta")).await;
    entry(&db, 2, "a", Some("tb")).await;
    entry(&db, 3, "b", Some("tb")).await;
    entry(&db, 4, "d", Some("tc")).await;
    settle(&orch).await;
    held(&db, 10, "w", Some("td"), None, vec![on(4)]).await;
    settle(&orch).await;
    assert_eq!(listed(&db).await, ["s", "d", "a", "b"]);
    let mut written = 0;
    for id in ["d", "a", "b"] {
        written += receipts(&db, id).await.len();
        assert_eq!(lost_demand(&db, id).await, 0, "{id} lost nothing");
    }
    assert_eq!(
        written, 3,
        "one receipt for the mover, one per passed entry"
    );
    for passed in ["a", "b"] {
        let receipt = &receipts(&db, passed).await[0].1;
        assert_eq!(receipt["from_count"], receipt["count"]);
        assert!(receipt["to_rank"].as_i64() > receipt["from_rank"].as_i64());
    }

    // Its only waiter withdraws: d's count falls to zero while it waits.
    write(
        &db,
        "UPDATE executions SET lifecycle = 'withdrawn', status = 'withdrawn', gate_standing = NULL WHERE id = 'w';
         DELETE FROM execution_gates WHERE execution_id = 'w';",
    )
    .await;
    settle(&orch).await;
    assert_eq!(demand_of(&db, "d").await, 0);
    assert_eq!(lost_demand(&db, "d").await, 1);
    for passed in ["a", "b"] {
        assert_eq!(lost_demand(&db, passed).await, 0);
    }
}

/// At the freed-seat boundary an entry that first gains demand in the pass
/// that frees a seat takes that seat, and its receipt says demand placed it:
/// not seated before the pass, seated after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_freed_seat_taken_by_new_demand_is_not_recorded_as_already_seated() {
    let orch = fixture(1).await;
    let db = orch.db.local.clone();
    entry(&db, 1, "s", Some("ta")).await;
    entry(&db, 2, "a", Some("tb")).await;
    entry(&db, 3, "b", Some("tc")).await;
    settle(&orch).await;
    queue::seeded_under_lock(async {
        write(
            &db,
            "UPDATE executions SET lifecycle = 'withdrawn', status = 'withdrawn' WHERE id = 's';",
        )
        .await;
    })
    .await;
    held(&db, 10, "w", Some("td"), None, vec![on(3)]).await;
    let state = settle(&orch).await;
    assert!(state.runs("b") && !state.runs("a"));
    let first = receipts(&db, "b").await;
    assert_eq!(first.len(), 1);
    let payload = &first[0].1;
    assert_eq!(payload["count"], 1);
    assert_eq!(payload["seated"], false, "demand placed it in the seat");
    assert_eq!(payload["seated_after"], true);
    assert_eq!(
        (payload["from_rank"].clone(), payload["to_rank"].clone()),
        (2.into(), 1.into())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn demand_moves_waiting_work_ahead_and_records_its_evidence() {
    let orch = fixture(1).await;
    let db = orch.db.local.clone();
    entry(&db, 1, "s", Some("ta")).await;
    entry(&db, 2, "a", Some("tb")).await;
    entry(&db, 3, "b", Some("tb")).await;
    entry(&db, 4, "sibling", Some("tc")).await;
    entry(&db, 5, "d", Some("tc")).await;
    settle(&orch).await;
    assert_eq!(listed(&db).await, ["s", "a", "b", "sibling", "d"]);
    let gates = held(&db, 10, "w", Some("td"), None, vec![on(5)]).await;
    settle(&orch).await;
    assert_eq!(
        listed(&db).await,
        ["s", "d", "a", "b", "sibling"],
        "past the other thread's waiting work and its own undemanded sibling, never past the seat"
    );
    let moved = receipts(&db, "d").await;
    assert_eq!(moved.len(), 1);
    let (reason, payload) = &moved[0];
    assert_eq!(reason, "1 thread waiting");
    assert_eq!(payload["count"], 1);
    assert_eq!(payload["threads"], serde_json::json!(["p-td"]));
    assert_eq!(
        payload["edges"],
        serde_json::json!([{"gate_id": gates[0], "execution_id": "w", "fact": "issue_resolution"}])
    );
    assert_eq!(payload["seated"], false);
    assert_eq!(
        (payload["from_rank"].clone(), payload["to_rank"].clone()),
        (5.into(), 2.into())
    );
    for passed in ["a", "b", "sibling"] {
        let receipt = receipts(&db, passed).await;
        assert_eq!(receipt.len(), 1, "{passed} was passed");
        assert_eq!(receipt[0].0, "");
        assert!(receipt[0].1["to_rank"].as_i64() > receipt[0].1["from_rank"].as_i64());
    }
    // The value-reason reader ignores demand receipts.
    let (_, placement) = queue::filing_snapshot(&orch, "d").await.unwrap();
    assert!(placement.is_some_and(|placement| !placement.id.starts_with("demand:")));
    // A settle that changes nothing records nothing.
    settle(&orch).await;
    assert_eq!(receipts(&db, "d").await.len(), 1);
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM queued_messages", ())
            .await
            .unwrap(),
        Some(0)
    );

    // More threads go first: two threads on the sibling put it ahead of d.
    held(&db, 11, "ws", Some("td"), None, vec![on(4)]).await;
    held(&db, 12, "ws2", Some("tb"), None, vec![on(4)]).await;
    settle(&orch).await;
    assert_eq!(listed(&db).await, ["s", "sibling", "d", "a", "b"]);
}

/// Authoring a cross-thread gate settles, so the blocker's count and place
/// are recorded by the time the call returns, with no sweep in between.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authoring_a_gate_records_its_demand_without_a_sweep() {
    let orch = fixture(1).await;
    let db = orch.db.local.clone();
    entry(&db, 1, "s", Some("ta")).await;
    entry(&db, 2, "a", Some("tb")).await;
    entry(&db, 3, "d", Some("tc")).await;
    held(
        &db,
        10,
        "w",
        Some("td"),
        None,
        vec![r#"{"fact":"clock","notBefore":"2099-01-01T00:00:00Z"}"#.into()],
    )
    .await;
    settle(&orch).await;
    assert_eq!(listed(&db).await, ["s", "a", "d"]);
    crate::execution::gates::authoring::replace_gates(&orch, "w", &[on(3)], "execution w")
        .await
        .unwrap();
    assert_eq!(demand_of(&db, "d").await, 1);
    assert_eq!(listed(&db).await, ["s", "d", "a"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tier_change_requests_reinsertion_and_placement_stays_in_its_band() {
    let orch = fixture(1).await;
    let db = orch.db.local.clone();
    // One unthreaded owner (project p) holds a1..a3, so its placement context
    // opens no thread store.
    entry(&db, 1, "s", Some("ta")).await;
    entry(&db, 2, "a1", None).await;
    entry(&db, 3, "a2", None).await;
    entry(&db, 4, "a3", None).await;
    settle(&orch).await;
    let generation = |id: &'static str| {
        let db = db.clone();
        async move {
            db.query_opt_i64(
                "SELECT generation FROM queue_placement_jobs WHERE kind = 'insertion' AND execution_id = ?1",
                params![id],
            )
            .await
            .unwrap()
            .unwrap()
        }
    };
    let (g1, g3) = (generation("a1").await, generation("a3").await);
    held(&db, 10, "w1", Some("tc"), None, vec![on(2)]).await;
    settle(&orch).await;
    assert_eq!(
        generation("a1").await,
        g1,
        "alone in its new band: nothing to rank it against"
    );
    held(&db, 11, "w3", Some("td"), None, vec![on(4)]).await;
    settle(&orch).await;
    assert_eq!(listed(&db).await, ["s", "a1", "a3", "a2"]);
    assert_eq!(
        generation("a3").await,
        g3 + 1,
        "joins a1's band: reranked there"
    );
    assert_eq!(
        db.query_opt_text(
            "SELECT json_extract(payload, '$.cause') FROM queue_placement_jobs WHERE kind = 'insertion' AND execution_id = 'a3'",
            (),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("demand")
    );
    // The placement bracket carries each entry's tier, so a pairwise ranking
    // permutes one band and never moves an entry across it.
    let owner = Owner {
        project_id: "p".into(),
        thread_id: None,
    };
    let snapshot = queue::placement_snapshot(&orch, &owner).await.unwrap();
    let tiers: Vec<(&str, FactTier)> = snapshot
        .projection
        .entries
        .iter()
        .map(|e| (e.execution_id.as_str(), e.tier))
        .collect();
    assert_eq!(
        tiers,
        [
            ("s", FactTier(0)),
            ("a1", FactTier(1)),
            ("a3", FactTier(1)),
            ("a2", FactTier(0))
        ]
    );
    let band = |tier| -> Vec<&str> {
        snapshot
            .projection
            .movable_positions(&owner, tier)
            .into_iter()
            .map(|at| snapshot.projection.entries[at].execution_id.as_str())
            .collect()
    };
    assert_eq!(band(FactTier(1)), ["a1", "a3"]);
    assert_eq!(band(FactTier(0)), ["a2"]);
    assert_eq!(snapshot.projection.lease_tier(Some("a3")), FactTier(1));
    assert!(snapshot
        .projection
        .permute(&owner, FactTier(1), &["a2".into(), "a1".into()])
        .is_err());
}

/// A waiter in one database demands a blocker listed from another.
#[tokio::test]
async fn a_waiter_in_another_database_counts() {
    let temp = tempfile::tempdir().unwrap();
    let private = Arc::new(
        LocalDb::open_migrated_for_test(&temp.path().join("private.db"))
            .await
            .unwrap(),
    );
    let team = Arc::new(
        LocalDb::open_migrated_for_test(&temp.path().join("team.db"))
            .await
            .unwrap(),
    );
    seed_project(&private, "p").await;
    seed_project(&team, "q").await;
    entry(&private, 1, "x", Some("ta")).await;
    team.execute_script(
        "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at)
           VALUES('i-w','q',1,'Waiter','active','q-tb',1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,gate_standing)
           VALUES('w','recipe-default','i-w','q','held',1,1,'held');",
    )
    .await
    .unwrap();
    gate(&team, "w", vec![on(1)]).await;
    let rows = vec![StoredRow {
        execution_id: "x".into(),
        issue_id: "i-x".into(),
        rank: 1,
        parked: false,
        demand: 0,
    }];
    let mut fact = queue::testing::fact("i-x", Some("p-ta"), false, 1);
    fact.project_id = "p".into();
    fact.activity = Activity::Dormant;
    let facts = HashMap::from([("x".to_string(), fact)]);
    let located = HashMap::from([("x".to_string(), (private.clone(), None))]);
    let found = read(&[private.clone(), team.clone()], &rows, &facts, &located)
        .await
        .unwrap();
    let demand = &found.demand["x"];
    assert_eq!(demand.count(), 1);
    assert_eq!(demand.threads.get("q-tb").map(String::as_str), Some("beta"));
    assert_eq!(demand.edges[0].execution_id, "w");
    // An empty list reads nothing.
    let none = read(&[private, team], &[], &facts, &located).await.unwrap();
    assert!(none.demand.is_empty());
}

/// The query plans the demand step relies on, from the migrated schema. Each
/// is printed for the record; the assertions hold the seeks.
#[tokio::test]
async fn the_demand_reads_seek() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(&temp.path().join("plans.db"))
        .await
        .unwrap();
    let plan = |sql: String, binds: usize| {
        let db = &db;
        async move {
            db.read(move |conn| {
                let sql = format!("EXPLAIN QUERY PLAN {sql}");
                Box::pin(async move {
                    let bound: Vec<cairn_db::turso::Value> =
                        vec![cairn_db::turso::Value::Text("x".into()); binds];
                    let mut rows = conn.query(&sql, bound).await?;
                    let mut plan = Vec::new();
                    while let Some(row) = rows.next().await? {
                        plan.push(row.text(3)?);
                    }
                    Ok(plan)
                })
            })
            .await
            .unwrap()
        }
    };
    let demand = plan(demand_sql(2), 2).await;
    println!("DEMAND READ EXPLAIN: {demand:?}");
    assert!(
        demand
            .iter()
            .any(|line| line.contains("idx_execution_gates_waits_on_issue")),
        "{demand:?}"
    );
    assert!(
        !demand.iter().any(|line| line.starts_with("SCAN")),
        "{demand:?}"
    );
    let refs = plan(refs_sql(2), 2).await;
    println!("REFS EXPLAIN: {refs:?}");
    assert!(
        !refs.iter().any(|line| line.starts_with("SCAN")),
        "{refs:?}"
    );
    let walk = plan(root_threads_sql(2), 2).await;
    println!("ROOT THREAD WALK EXPLAIN: {walk:?}");
    assert!(
        !walk
            .iter()
            .any(|line| line.starts_with("SCAN issues") || line.starts_with("SCAN p")),
        "{walk:?}"
    );
    let backfill = backfill_sql();
    let backfill_plan = plan(backfill.clone(), 0).await;
    println!("BACKFILL EXPLAIN: {backfill_plan:?}");
}

/// The migration's backfill statement, read from the migration file (whose
/// number is bound when it lands).
fn backfill_sql() -> String {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../turso_migrations");
    let file = std::fs::read_dir(&dir)
        .unwrap()
        .flatten()
        .find(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .ends_with("_execution_gates_waits_on_issue.sql")
        })
        .expect("the waits_on_issue migration");
    let sql = std::fs::read_to_string(file.path()).unwrap();
    let body: String = sql
        .lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    body.split(';')
        .map(str::trim)
        .find(|statement| statement.starts_with("UPDATE"))
        .expect("a backfill UPDATE")
        .to_string()
}

/// The backfill sets every issue-naming gate row, satisfied and foreclosed
/// included, and leaves `tenet_verdict` and `clock` rows NULL.
#[tokio::test]
async fn the_backfill_covers_every_issue_naming_gate() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(&temp.path().join("backfill.db"))
        .await
        .unwrap();
    seed_project(&db, "p").await;
    held(&db, 1, "w", Some("ta"), None, vec![]).await;
    let rows = [
        ("open", on(7), "NULL", "NULL"),
        ("satisfied", on(8), "5", "NULL"),
        ("foreclosed", on(9), "NULL", "5"),
        (
            "pr",
            r#"{"fact":"pr_state","issue":"cairn://p/p/10","state":"merged"}"#.into(),
            "NULL",
            "NULL",
        ),
        (
            "artifact",
            r#"{"fact":"artifact_confirmed","issue":"cairn://p/p/11","output":"plan"}"#.into(),
            "NULL",
            "NULL",
        ),
        (
            "check",
            r#"{"fact":"check_verdict","issue":"cairn://p/p/12","check":"x","verdict":"passed"}"#
                .into(),
            "NULL",
            "NULL",
        ),
        (
            "tenet",
            r#"{"fact":"tenet_verdict","tenet":"cairn://p/p/tenets/1"}"#.into(),
            "NULL",
            "NULL",
        ),
        (
            "clock",
            r#"{"fact":"clock","notBefore":"2099-01-01T00:00:00Z"}"#.into(),
            "NULL",
            "NULL",
        ),
    ];
    for (seq, (id, predicate, satisfied, foreclosed)) in rows.iter().enumerate() {
        db.execute(
            format!(
                "INSERT INTO execution_gates(id, execution_id, seq, predicate_json, satisfied_at, foreclosed_at, created_at)
                 VALUES(?1, 'w', ?2, ?3, {satisfied}, {foreclosed}, 1)"
            ),
            params![*id, seq as i64, predicate.as_str()],
        )
        .await
        .unwrap();
    }
    db.execute(backfill_sql(), ()).await.unwrap();
    let edges = db
        .query_all(
            "SELECT id, waits_on_issue FROM execution_gates ORDER BY seq",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap();
    let issue = |n: usize| Some(format!("cairn://p/p/{n}"));
    assert_eq!(
        edges,
        [
            ("open".to_string(), issue(7)),
            ("satisfied".into(), issue(8)),
            ("foreclosed".into(), issue(9)),
            ("pr".into(), issue(10)),
            ("artifact".into(), issue(11)),
            ("check".into(), issue(12)),
            ("tenet".into(), None),
            ("clock".into(), None),
        ]
    );
    // The one writer agrees with the backfill on every row.
    for (_, predicate, _, _) in &rows {
        let written = cairn_workflow::gates::store::waited_edge(predicate).map(|(_, issue)| issue);
        let backfilled = db
            .query_opt_text(
                "SELECT waits_on_issue FROM execution_gates WHERE predicate_json = ?1",
                params![predicate.as_str()],
            )
            .await
            .unwrap();
        assert_eq!(written, backfilled, "{predicate}");
    }
}
