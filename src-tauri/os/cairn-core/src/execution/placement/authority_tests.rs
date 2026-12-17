//! Acceptance for placement through the one queue authority, on a migrated
//! database: `queue::apply_placement` permutes only one owner's movable
//! positions, refuses anything a stale snapshot or a dead lease proposes, and
//! applies a lease's permutation at most once; first membership creates its
//! insertion obligation in the same private transaction as the row.
//!
//! Owners are unthreaded (project `p` against project `q`), so direction is
//! the explicit empty project block and no thread store is opened.

use std::collections::HashMap;

use cairn_db::turso::params;

use super::projection::{FactTier, Owner};
use super::store::{self, Lease};
use crate::execution::queue::{self, Activity, ExecutionFact, PlacementSnapshot, StoredRow};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

fn owner(project: &str) -> Owner {
    Owner {
        project_id: project.into(),
        thread_id: None,
    }
}

async fn fixture() -> Orchestrator {
    let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
    seed_projects(&orch).await;
    orch
}

async fn seed_projects(orch: &Orchestrator) {
    set_cap(orch, 1);
    orch.db
        .local
        .execute_script(
            "INSERT OR IGNORE INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','p','/tmp/p',1,1), ('q','w','Q','q','/tmp/q',1,1);",
        )
        .await
        .unwrap();
}

/// Stores the cap without `update_settings`'s spawned settle. On a bare
/// orchestrator that pass runs on its own detached thread, which a loaded
/// machine can start at any later point of the test: between a hand-written
/// row and the executions filed after it, or right after a reparent, where it
/// reinserts the moved subject and reopens a job the test holds leased. Every
/// pass these tests depend on, they run themselves.
fn set_cap(orch: &Orchestrator, cap: i64) {
    orch.store_settings_unchecked_for_test(crate::models::UpdateSettings {
        max_concurrent_executions: Some(cap as _),
        ..Default::default()
    });
}

/// Runnable execution `id` on issue `i-{id}` in `project`; `n` is both its
/// issue number and when it became runnable, so it orders joiners.
async fn file(db: &LocalDb, n: usize, id: &str, project: &str) {
    db.execute_script(format!(
        "INSERT INTO issues(id,project_id,number,title,description,status,created_at,updated_at)
           VALUES('i-{id}','{project}',{n},'Issue {id}','What {id} changes.','active',1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
           VALUES('{id}','recipe-default','i-{id}','{project}','running',{n},1);"
    ))
    .await
    .unwrap();
}

/// The unparked list in stored order.
async fn listed(db: &LocalDb) -> Vec<String> {
    db.query_all(
        "SELECT execution_id FROM run_queue WHERE parked_at IS NULL ORDER BY rank, execution_id",
        (),
        |row| row.text(0),
    )
    .await
    .unwrap()
}

async fn membership(db: &LocalDb, id: &str) -> String {
    db.query_opt_text(
        "SELECT membership_id FROM run_queue WHERE execution_id = ?1",
        params![id],
    )
    .await
    .unwrap()
    .expect("listed")
}

async fn job_state(db: &LocalDb, job: &str) -> Option<String> {
    db.query_opt_text(
        "SELECT state FROM queue_placement_jobs WHERE id = ?1",
        params![job],
    )
    .await
    .unwrap()
}

async fn insertion_job(db: &LocalDb, id: &str) -> String {
    format!("insertion:{id}:{}", membership(db, id).await)
}

async fn lease(orch: &Orchestrator, id: &str) -> Lease {
    let job = insertion_job(&orch.db.local, id).await;
    store::claim(&orch.db.local, &job, orch.services.clock.now(), 30)
        .await
        .unwrap()
        .expect("a pending insertion job is claimable")
}

fn movable(snapshot: &PlacementSnapshot) -> Vec<String> {
    snapshot
        .projection
        .movable_positions(&snapshot.owner, FactTier::default())
        .into_iter()
        .map(|at| snapshot.projection.entries[at].execution_id.clone())
        .collect()
}

fn reversed(ids: &[String]) -> Vec<String> {
    ids.iter().rev().cloned().collect()
}

/// Protect `id` where the list shows it: an operator's move before the entry
/// shown after it, or after the one shown before it when it is last. A move
/// names a shown place, so a stored rank would not pin it in place.
async fn pin_in_place(orch: &Orchestrator, id: &str) {
    let shown: Vec<String> = queue::read(orch)
        .await
        .unwrap()
        .items
        .into_iter()
        .filter(|item| !item.parked)
        .map(|item| item.execution_id)
        .collect();
    let at = shown.iter().position(|x| x == id).expect("listed");
    let beside = match shown.get(at + 1) {
        Some(next) => (next.as_str(), false),
        None => (shown[at - 1].as_str(), true),
    };
    queue::apply_override_with_delta(
        orch,
        super::protection::Actor {
            provenance: serde_json::json!({"source":"runner"}),
            project_id: None,
            thread_id: None,
        },
        super::protection::Mutation::Move {
            execution_id: id.into(),
            position: at + 1,
        },
        Some(beside),
    )
    .await
    .unwrap();
}

/// Interleaved owners with a seat, an unknown row, a pin, a parked entry and
/// a displaced (active, unseated) entry: the owner's dormant and displaced
/// entries trade places among their own positions, and every other index,
/// the seated set and the protection stay exactly where they were.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn placement_permutes_only_the_owners_movable_positions() {
    let orch = fixture().await;
    let db = orch.db.local.clone();
    let (a, b) = (owner("p"), owner("q"));
    for (n, id, project) in [
        (1, "seat", "p"),
        (2, "a1", "p"),
        (3, "b1", "q"),
        (4, "a2", "p"),
    ] {
        file(&db, n, id, project).await;
    }
    crate::execution::queue::tests::seed_job(&db, "a2", "j-a2", "running").await;
    crate::execution::queue::tests::seed_stored_status(&db).await;
    queue::read(&orch).await.unwrap();
    // A row no open database knows, recorded under owner p: never movable.
    db.execute(
        "INSERT INTO run_queue(execution_id,issue_id,rank,added_at,project_id,owner_key,membership_id)
         VALUES('ghost','i-ghost',100,1,'p',?1,'m-ghost')",
        params![a.key()],
    )
    .await
    .unwrap();
    for (n, id, project) in [
        (6, "b2", "q"),
        (7, "a3", "p"),
        (8, "pin", "p"),
        (9, "b3", "q"),
        (10, "parked", "p"),
        (11, "new", "p"),
    ] {
        file(&db, n, id, project).await;
    }
    queue::read(&orch).await.unwrap();
    pin_in_place(&orch, "pin").await;
    queue::set_parked(&orch, "parked", true).await.unwrap();

    let before = listed(&db).await;
    assert_eq!(
        before,
        ["seat", "a1", "b1", "a2", "ghost", "b2", "a3", "pin", "b3", "new"]
    );
    let state = queue::read(&orch).await.unwrap();
    let displaced = state.item("a2").unwrap();
    assert_eq!(displaced.activity, Activity::Active);
    assert!(!displaced.runs, "a2 is displaced below the line");
    let seats_before: Vec<_> = state
        .items
        .iter()
        .filter(|i| i.runs)
        .map(|i| i.execution_id.clone())
        .collect();
    assert_eq!(seats_before, ["seat"]);

    let snapshot = queue::placement_snapshot(&orch, &a).await.unwrap();
    assert_eq!(
        movable(&snapshot),
        ["a1", "a2", "a3", "new"],
        "seated, unknown, pinned, parked and other owners' entries are frozen"
    );
    assert_eq!(snapshot.context.direction_source, "empty:project:p");
    let lease = lease(&orch, "new").await;
    let ordered = reversed(&movable(&snapshot));
    assert!(
        queue::apply_placement(&orch, &snapshot, &lease, &ordered, "inverted")
            .await
            .unwrap()
    );

    let after = listed(&db).await;
    assert_eq!(
        after,
        ["seat", "new", "b1", "a3", "ghost", "b2", "a2", "pin", "b3", "a1"]
    );
    for (index, id) in before.iter().enumerate() {
        if !ordered.contains(id) {
            assert_eq!(&after[index], id, "{id} keeps index {index}");
        }
    }
    let state = queue::read(&orch).await.unwrap();
    let seats_after: Vec<_> = state
        .items
        .iter()
        .filter(|i| i.runs)
        .map(|i| i.execution_id.clone())
        .collect();
    assert_eq!(
        seats_after, seats_before,
        "ranking seats and unseats no one"
    );
    assert!(state.item("parked").unwrap().parked);
    // Owner q's own view is untouched by p's ranking.
    let other = queue::placement_snapshot(&orch, &b).await.unwrap();
    assert_eq!(movable(&other), ["b1", "b2", "b3"]);
    assert_eq!(
        db.query_opt_text(
            "SELECT execution_id FROM queue_position_locks WHERE execution_id='pin'",
            ()
        )
        .await
        .unwrap()
        .as_deref(),
        Some("pin")
    );
    assert_eq!(
        job_state(&db, &lease.id).await.as_deref(),
        Some("completed")
    );
    let (status, reason) = db
        .query_opt(
            "SELECT status, reason FROM queue_placements WHERE job_id = ?1 AND status = 'applied'",
            params![lease.id.as_str()],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
        .expect("the application is recorded");
    assert_eq!((status.as_str(), reason.as_str()), ("applied", "inverted"));
    let eligible = queue::placement_context_owners(&orch).await.unwrap();
    assert_eq!(
        eligible.iter().map(|(o, _)| o.key()).collect::<Vec<_>>(),
        [a.key(), b.key()]
    );
    for id in ["a1", "a2", "a3", "new"] {
        pin_in_place(&orch, id).await;
    }
    // p now has only a seat, pins, a parked row and an unknown identity.
    // None warrants even a direction read; q is returned once, not per row.
    let eligible = queue::placement_context_owners(&orch).await.unwrap();
    assert_eq!(
        eligible.iter().map(|(o, _)| o.key()).collect::<Vec<_>>(),
        [b.key()]
    );
}

/// Dropping out of the list ends a membership: its job is cancelled, the
/// rejoin gets a new incarnation and a new obligation, and a lease from the
/// old incarnation cannot apply even to a fresh, valid snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lease_from_a_prior_membership_cannot_apply_after_drop_and_rejoin() {
    let orch = fixture().await;
    let db = orch.db.local.clone();
    for (n, id) in [(1, "seat"), (2, "a1"), (3, "a2")] {
        file(&db, n, id, "p").await;
    }
    queue::read(&orch).await.unwrap();
    let first = membership(&db, "a1").await;
    let old = lease(&orch, "a1").await;

    db.execute(
        "UPDATE executions SET lifecycle='withdrawn' WHERE id='a1'",
        (),
    )
    .await
    .unwrap();
    queue::read(&orch).await.unwrap();
    assert_eq!(listed(&db).await, ["seat", "a2"]);
    assert_eq!(job_state(&db, &old.id).await.as_deref(), Some("cancelled"));

    db.execute(
        "UPDATE executions SET lifecycle='canonical' WHERE id='a1'",
        (),
    )
    .await
    .unwrap();
    queue::read(&orch).await.unwrap();
    assert_eq!(listed(&db).await, ["seat", "a2", "a1"]);
    let second = membership(&db, "a1").await;
    assert_ne!(first, second, "a rejoin is a new incarnation");
    let fresh_job = insertion_job(&db, "a1").await;
    assert_eq!(job_state(&db, &fresh_job).await.as_deref(), Some("pending"));
    assert!(
        store::claim(&db, &old.id, orch.services.clock.now(), 30)
            .await
            .unwrap()
            .is_none(),
        "the cancelled obligation cannot be reclaimed"
    );

    let snapshot = queue::placement_snapshot(&orch, &owner("p")).await.unwrap();
    assert_eq!(movable(&snapshot), ["a2", "a1"]);
    let ordered = vec!["a1".to_string(), "a2".to_string()];
    assert!(
        !queue::apply_placement(&orch, &snapshot, &old, &ordered, "")
            .await
            .unwrap()
    );
    assert_eq!(listed(&db).await, ["seat", "a2", "a1"]);

    let current = lease(&orch, "a1").await;
    assert!(
        queue::apply_placement(&orch, &snapshot, &current, &ordered, "")
            .await
            .unwrap()
    );
    assert_eq!(listed(&db).await, ["seat", "a1", "a2"]);
}

/// Two concurrent applications of one leased proposal move the list once,
/// and replaying the same lease against a fresh snapshot is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leased_proposal_applies_exactly_once() {
    let orch = fixture().await;
    let db = orch.db.local.clone();
    for (n, id) in [(1, "seat"), (2, "a1"), (3, "a2")] {
        file(&db, n, id, "p").await;
    }
    queue::read(&orch).await.unwrap();
    let lease = lease(&orch, "a2").await;
    let snapshot = queue::placement_snapshot(&orch, &owner("p")).await.unwrap();
    let ordered = reversed(&movable(&snapshot));
    let (first, second) = tokio::join!(
        queue::apply_placement(&orch, &snapshot, &lease, &ordered, ""),
        queue::apply_placement(&orch, &snapshot, &lease, &ordered, ""),
    );
    assert_eq!(
        [first.unwrap(), second.unwrap()]
            .iter()
            .filter(|applied| **applied)
            .count(),
        1
    );
    assert_eq!(listed(&db).await, ["seat", "a2", "a1"]);

    let fresh = queue::placement_snapshot(&orch, &owner("p")).await.unwrap();
    let back = reversed(&movable(&fresh));
    assert!(!queue::apply_placement(&orch, &fresh, &lease, &back, "")
        .await
        .unwrap());
    assert_eq!(listed(&db).await, ["seat", "a2", "a1"]);
    assert_eq!(
        db.query_all(
            "SELECT id FROM queue_placements WHERE job_id = ?1 AND status = 'applied'",
            params![lease.id.as_str()],
            |row| row.text(0),
        )
        .await
        .unwrap()
        .len(),
        1
    );
}

/// A proposal computed before a cap change, an issue text edit, a reparent
/// or a manual move is refused without touching any rank, while the same
/// lease applies a proposal computed afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stale_snapshot_is_refused_after_cap_text_reparent_or_move() {
    let orch = fixture().await;
    let db = orch.db.local.clone();
    let a = owner("p");
    for (n, id, project) in [
        (1, "seat", "p"),
        (2, "a1", "p"),
        (3, "b1", "q"),
        (4, "a2", "p"),
        (5, "a3", "p"),
        (6, "a4", "p"),
    ] {
        file(&db, n, id, project).await;
    }
    let thread_id = format!("placement-{}", uuid::Uuid::new_v4());
    db.execute("INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES(?1,'p','direction',1,1)",
        params![thread_id.as_str()]).await.unwrap();
    let thread_dir = tempfile::tempdir().unwrap();
    cairn_core_base::threads::store::use_test_path(&thread_id, thread_dir.path().join("thread.db"));
    queue::read(&orch).await.unwrap();
    let lease = lease(&orch, "a4").await;

    // A fresh snapshot of the former owner is not authority to complete an
    // insertion whose subject has just moved to another owner.
    db.execute(
        "UPDATE issues SET parent_thread_id=?1 WHERE id='i-a4'",
        params![thread_id.as_str()],
    )
    .await
    .unwrap();
    let former_owner = queue::placement_snapshot(&orch, &a).await.unwrap();
    assert!(
        !queue::apply_placement(&orch, &former_owner, &lease, &movable(&former_owner), "")
            .await
            .unwrap()
    );
    assert_eq!(job_state(&db, &lease.id).await.as_deref(), Some("leased"));
    db.execute(
        "UPDATE issues SET parent_thread_id=NULL WHERE id='i-a4'",
        (),
    )
    .await
    .unwrap();

    async fn stale_after<F, Fut>(
        orch: &Orchestrator,
        lease: &Lease,
        a: &Owner,
        label: &str,
        change: F,
    ) where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        let snapshot = queue::placement_snapshot(orch, a).await.unwrap();
        let ordered = reversed(&movable(&snapshot));
        change().await;
        let before = listed(&orch.db.local).await;
        assert!(
            !queue::apply_placement(orch, &snapshot, lease, &ordered, "")
                .await
                .unwrap(),
            "{label} invalidates the proposal"
        );
        assert_eq!(
            listed(&orch.db.local).await,
            before,
            "{label}: no rank moved"
        );
    }

    stale_after(&orch, &lease, &a, "a cap change", || async {
        set_cap(&orch, 2)
    })
    .await;
    set_cap(&orch, 1);
    stale_after(&orch, &lease, &a, "an issue text edit", || async {
        db.execute(
            "UPDATE issues SET description='Rewritten.' WHERE id='i-a2'",
            (),
        )
        .await
        .unwrap();
    })
    .await;
    stale_after(&orch, &lease, &a, "a reparent", || async {
        db.execute(
            "UPDATE issues SET parent_thread_id=?1 WHERE id='i-a1'",
            params![thread_id.as_str()],
        )
        .await
        .unwrap();
    })
    .await;
    stale_after(&orch, &lease, &a, "a manual move", || async {
        pin_in_place(&orch, "a3").await;
    })
    .await;

    // a1 now belongs to thread t and a3 is pinned: only a2 and a4 move.
    let snapshot = queue::placement_snapshot(&orch, &a).await.unwrap();
    assert_eq!(movable(&snapshot), ["a2", "a4"]);
    let ordered = reversed(&movable(&snapshot));
    assert!(
        queue::apply_placement(&orch, &snapshot, &lease, &ordered, "")
            .await
            .unwrap()
    );
    assert_eq!(listed(&db).await, ["seat", "a1", "b1", "a4", "a3", "a2"]);

    // Reuse this fixture for the real committed context sources. A thread's
    // working notes and touch timestamps are not its direction.
    use crate::threads::db_store::{self, WriteScope, WriteStatement};
    let scope = WriteScope {
        thread_id: thread_id.clone(),
        project_id: "p".into(),
        project: "p".into(),
        home: cairn_uri::ThreadHome::top("direction"),
        attribution: None,
    };
    async fn write_direction(
        orch: &Orchestrator,
        scope: &WriteScope,
        sql: &[&str],
    ) -> Result<(), String> {
        db_store::apply_write(
            scope,
            sql.iter()
                .map(|sql| WriteStatement {
                    sql: (*sql).into(),
                    params: vec![],
                    row: None,
                })
                .collect(),
            orch.services.emitter.as_ref(),
            &orch.db.local,
        )
        .await
        .map(|_| ())
    }
    db.execute(
        "UPDATE issues SET parent_thread_id=?1 WHERE id IN ('i-a2','i-a4')",
        params![thread_id.as_str()],
    )
    .await
    .unwrap();
    queue::read(&orch).await.unwrap();
    let thread_owner = Owner {
        project_id: "p".into(),
        thread_id: Some(thread_id.clone()),
    };
    write_direction(
        &orch,
        &scope,
        &["UPDATE intent SET current_intent='Remove duplicate queue authorities' WHERE id=1"],
    )
    .await
    .unwrap();
    let initial = queue::placement_snapshot(&orch, &thread_owner)
        .await
        .unwrap();
    assert_eq!(
        initial.context.direction,
        "Remove duplicate queue authorities"
    );
    assert_eq!(
        initial.context.direction_source,
        "cairn://p/p/direction/db/intent/1.current_intent"
    );
    write_direction(
        &orch,
        &scope,
        &[
            "UPDATE intent SET working='Investigating a failure' WHERE id=1",
            "UPDATE intent SET current_intent=current_intent WHERE id=1",
        ],
    )
    .await
    .unwrap();
    assert_eq!(
        queue::placement_snapshot(&orch, &thread_owner)
            .await
            .unwrap()
            .context
            .version,
        initial.context.version
    );
    write_direction(
        &orch,
        &scope,
        &[
            "UPDATE intent SET current_intent='Temporary' WHERE id=1",
            "UPDATE intent SET current_intent='Remove duplicate queue authorities' WHERE id=1",
        ],
    )
    .await
    .unwrap();
    assert_eq!(
        queue::placement_snapshot(&orch, &thread_owner)
            .await
            .unwrap()
            .context
            .version,
        initial.context.version
    );
    assert!(write_direction(
        &orch,
        &scope,
        &[
            "UPDATE intent SET current_intent='Rolled back' WHERE id=1",
            "INSERT INTO absent_context_test_table VALUES(1)",
        ]
    )
    .await
    .is_err());
    assert_eq!(
        queue::placement_snapshot(&orch, &thread_owner)
            .await
            .unwrap()
            .context
            .version,
        initial.context.version
    );

    let now = orch.services.clock.now();
    store::request_rescore(&db, &thread_owner, &initial.context.version, now)
        .await
        .unwrap();
    let rescore = store::claim(&db, &format!("rescore:{}", thread_owner.key()), now, 120)
        .await
        .unwrap()
        .unwrap();
    let ordered = reversed(&movable(&initial));
    let unchanged = listed(&db).await;
    write_direction(
        &orch,
        &scope,
        &["UPDATE intent SET current_intent='Make queue state directly explainable' WHERE id=1"],
    )
    .await
    .unwrap();
    let directed = queue::placement_snapshot(&orch, &thread_owner)
        .await
        .unwrap();
    assert_ne!(directed.context.version, initial.context.version);
    assert!(
        !queue::apply_placement(&orch, &initial, &rescore, &ordered, "")
            .await
            .unwrap()
    );
    assert_eq!(listed(&db).await, unchanged);

    use crate::tenets::{self, Answer, Proposal, Proposer, TenetOrigin, Verdict};
    use cairn_common::identity::PrincipalRef;
    let proposer = Proposer {
        project_id: "p".into(),
        thread_id: thread_id.clone(),
        principal: PrincipalRef::Agent {
            node: "cairn://p/p/direction".into(),
            run_id: None,
        },
    };
    let proposed = tenets::propose(
        &db,
        orch.services.emitter.as_ref(),
        now,
        &proposer,
        Proposal {
            statement: "Keep one queue authority.".into(),
            rationale: None,
            supersedes: vec![],
            origin: TenetOrigin::Standing,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        queue::placement_snapshot(&orch, &thread_owner)
            .await
            .unwrap()
            .context
            .version,
        directed.context.version
    );
    tenets::answer(
        &db,
        orch.services.emitter.as_ref(),
        now + 1,
        "p",
        proposed.number,
        Answer {
            verdict: Verdict::Yes,
            comment: None,
            principal: PrincipalRef::Machine {
                device_id: "fixture".into(),
            },
            revision: 1,
        },
    )
    .await
    .unwrap();
    let approved = queue::placement_snapshot(&orch, &thread_owner)
        .await
        .unwrap();
    assert_ne!(approved.context.version, directed.context.version);
    assert_eq!(
        approved.context.tenets[0].statement,
        "Keep one queue authority."
    );
    assert!(
        !queue::apply_placement(&orch, &directed, &rescore, &ordered, "")
            .await
            .unwrap()
    );
    assert_eq!(listed(&db).await, unchanged);

    // The cross-store window is intentional: a commit after the final read
    // may race the rank transaction, but its applied version cannot hide the
    // newer direction from the next sweep.
    let ranked = reversed(&movable(&approved));
    assert!(queue::apply_placement_with_precommit(&orch,&approved,&rescore,&ranked,async {
        write_direction(&orch,&scope,&["UPDATE intent SET current_intent='Persist every recovery obligation before acting' WHERE id=1"]).await.unwrap();
    }).await.unwrap());
    let latest = queue::placement_snapshot(&orch, &thread_owner)
        .await
        .unwrap();
    assert_ne!(latest.context.version, approved.context.version);
    let rescore_id = format!("rescore:{}", thread_owner.key());
    let applied=db.query_opt_text("SELECT context_version FROM queue_placements WHERE job_id=?1 AND status='applied' ORDER BY sequence DESC LIMIT 1",
        params![rescore_id.as_str()]).await.unwrap().unwrap();
    assert_eq!(applied, approved.context.version);
    super::jobs::reconcile_contexts(&orch).await.unwrap();
    let pending=db.query_opt("SELECT state,context_version,next_attempt_at,last_rescore_started_at FROM queue_placement_jobs WHERE id=?1",
        params![rescore_id.as_str()],|r|Ok((r.text(0)?,r.text(1)?,r.i64(2)?,r.i64(3)?))).await.unwrap().unwrap();
    assert_eq!(
        (pending.0.as_str(), pending.1.as_str()),
        ("pending", latest.context.version.as_str())
    );
    assert_eq!(pending.2, pending.3 + 1800);
    // A source change observed on one sweep and reverted on another must
    // withdraw the desired ranking, rather than spending at the throttle edge.
    write_direction(
        &orch,
        &scope,
        &["UPDATE intent SET current_intent='Make queue state directly explainable' WHERE id=1"],
    )
    .await
    .unwrap();
    super::jobs::reconcile_contexts(&orch).await.unwrap();
    assert_eq!(
        job_state(&db, &rescore_id).await.as_deref(),
        Some("cancelled")
    );
    assert!(store::claim(&db, &rescore_id, pending.2, 30)
        .await
        .unwrap()
        .is_none());
    // Re-observing a later committed version schedules normally again.
    write_direction(
        &orch, &scope,
        &["UPDATE intent SET current_intent='Persist every recovery obligation before acting' WHERE id=1"],
    ).await.unwrap();
    super::jobs::reconcile_contexts(&orch).await.unwrap();
    assert!(
        store::claim(&db, &rescore_id, orch.services.clock.now(), 30)
            .await
            .unwrap()
            .is_none()
    );

    write_direction(
        &orch,
        &scope,
        &["UPDATE intent SET current_intent='One durable owner for every recovery' WHERE id=1"],
    )
    .await
    .unwrap();
    let newest = queue::placement_snapshot(&orch, &thread_owner)
        .await
        .unwrap();
    super::jobs::reconcile_contexts(&orch).await.unwrap();
    assert_eq!(
        db.query_opt_text(
            "SELECT context_version FROM queue_placement_jobs WHERE id=?1",
            params![rescore_id.as_str()]
        )
        .await
        .unwrap()
        .as_deref(),
        Some(newest.context.version.as_str())
    );
    assert!(
        store::claim(&db, &rescore_id, pending.2, 30)
            .await
            .unwrap()
            .is_some(),
        "the throttle deferred the newest trigger, never dropped it"
    );
}

/// A crash inside the membership transaction leaves neither the row nor its
/// obligation; the next pass recreates both. After a restart an expired lease
/// is reclaimed under a new generation, and the stale holder can neither
/// apply nor release.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn membership_and_its_obligation_commit_together_and_expired_leases_are_reclaimed() {
    let orch = fixture().await;
    let db = orch.db.local.clone();
    // The executions are filed only after the rollback is checked: the
    // fixture's cap change spawns a settle, which must find nothing to join
    // while the crashed transaction's absence is being asserted.
    let now = orch.services.clock.now();
    let rows: Vec<StoredRow> = ["seat", "a1", "a2"]
        .iter()
        .enumerate()
        .map(|(at, id)| StoredRow {
            execution_id: (*id).into(),
            issue_id: format!("i-{id}"),
            rank: at as i64 + 1,
            parked: false,
            seat_place: -1,
            move_intent: false,
            admitted_at: None,
            external_wait: None,
            observed_group: None,
            demand: 0,
            support: Default::default(),
            endorsed_by: Vec::new(),
            head_of_line: None,
        })
        .collect();
    let facts: HashMap<String, ExecutionFact> = rows
        .iter()
        .map(|row| {
            (
                row.execution_id.clone(),
                ExecutionFact {
                    project_id: "p".into(),
                    issue_id: row.issue_id.clone(),
                    thread_id: None,
                    joinable: true,
                    since: row.rank,
                    activity: Activity::Dormant,
                    external_wait: None,
                },
            )
        })
        .collect();
    let crashed = db
        .write(move |conn| {
            let (rows, facts) = (rows.clone(), facts.clone());
            Box::pin(async move {
                queue::write_rows_conn(conn, &rows, &[], &HashMap::new(), &facts, now).await?;
                let mut jobs = conn
                    .query("SELECT COUNT(*) FROM queue_placement_jobs", ())
                    .await?;
                let written = jobs.next().await?.map(|row| row.i64(0)).transpose()?;
                drop(jobs);
                Err::<(), _>(cairn_db::storage::DbError::Internal(format!(
                    "crash before commit after {written:?} obligations"
                )))
            })
        })
        .await;
    assert!(
        crashed
            .unwrap_err()
            .to_string()
            .contains("crash before commit after Some(3) obligations"),
        "each membership wrote its obligation inside the transaction"
    );
    for table in ["run_queue", "queue_placement_jobs", "queue_placements"] {
        assert_eq!(
            db.query_all(format!("SELECT 1 FROM {table}"), (), |row| row.i64(0))
                .await
                .unwrap()
                .len(),
            0,
            "{table} rolled back with the membership"
        );
    }

    file(&db, 1, "seat", "p").await;
    file(&db, 2, "a1", "p").await;
    file(&db, 3, "a2", "p").await;
    queue::read(&orch).await.unwrap();
    assert_eq!(listed(&db).await, ["seat", "a1", "a2"]);
    let job = insertion_job(&db, "a2").await;
    assert_eq!(job_state(&db, &job).await.as_deref(), Some("pending"));
    assert_eq!(
        db.query_opt_text(
            "SELECT status FROM queue_placements WHERE job_id = ?1",
            params![job.as_str()]
        )
        .await
        .unwrap()
        .as_deref(),
        Some("provisional")
    );

    let now = orch.services.clock.now();
    assert!(store::due(&db, now, 8).await.unwrap().contains(&job));
    let crashed_holder = store::claim(&db, &job, now, 30).await.unwrap().unwrap();
    assert!(
        store::claim(&db, &job, now, 30).await.unwrap().is_none(),
        "a live lease is exclusive"
    );
    let later = now + 31;
    assert!(
        store::due(&db, later, 8).await.unwrap().contains(&job),
        "an expired lease is due again"
    );
    let recovered = store::claim(&db, &job, later, 30).await.unwrap().unwrap();
    assert_eq!(
        recovered.lease_generation,
        crashed_holder.lease_generation + 1
    );

    let snapshot = queue::placement_snapshot(&orch, &owner("p")).await.unwrap();
    let ordered = reversed(&movable(&snapshot));
    assert!(
        !queue::apply_placement(&orch, &snapshot, &crashed_holder, &ordered, "")
            .await
            .unwrap()
    );
    store::release(&db, &crashed_holder, now, 0, "{}")
        .await
        .unwrap();
    assert_eq!(
        job_state(&db, &job).await.as_deref(),
        Some("leased"),
        "a stale release is a no-op"
    );
    assert!(
        queue::apply_placement(&orch, &snapshot, &recovered, &ordered, "")
            .await
            .unwrap()
    );
    assert_eq!(listed(&db).await, ["seat", "a2", "a1"]);
}

async fn count(
    db: &LocalDb,
    sql: &str,
    values: impl cairn_db::turso::IntoParams + Send + 'static,
) -> i64 {
    db.query_opt(sql, values, |row| row.i64(0))
        .await
        .unwrap()
        .unwrap()
}

/// Each listed row's identity and version, by execution.
async fn identities(db: &LocalDb) -> Vec<String> {
    db.query_all(
        "SELECT execution_id||' '||membership_id||' '||owner_key||' '||version
           FROM run_queue ORDER BY execution_id",
        (),
        |row| row.text(0),
    )
    .await
    .unwrap()
}

/// The rollout and steady state of membership identity. Rows listed before
/// placement existed (membership `''`) gain identity on their next pass with
/// no ranking work, no movement and no first-sweep rescore; a pass that
/// changes nothing opens no write; a reparent refreshes identity and pin in
/// place; a rerun inherits its sibling's place and protection as an applied
/// receipt on a completed carrier, never as pending ranking work.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upgraded_rows_and_reruns_take_identity_without_ranking_work() {
    let orch = fixture().await;
    let db = orch.db.local.clone();
    // Listed by an earlier build, by hand out of filing order.
    db.execute_script(
        "INSERT INTO run_queue(execution_id,issue_id,rank,added_at)
           VALUES('seat','i-seat',1,1),('a2','i-a2',2,1),('a1','i-a1',3,1);",
    )
    .await
    .unwrap();
    for (n, id) in [(1, "seat"), (2, "a1"), (3, "a2")] {
        file(&db, n, id, "p").await;
    }
    queue::read(&orch).await.unwrap();
    super::jobs::sweep(&orch).await.unwrap();
    assert_eq!(listed(&db).await, ["seat", "a2", "a1"]);
    let p = owner("p").key();
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM run_queue WHERE membership_id<>'' AND project_id='p' AND owner_key=?1",
            params![p.as_str()],
        )
        .await,
        3,
        "every upgraded row carries its identity"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM queue_placement_jobs WHERE kind='insertion' OR state IN ('pending','leased')",
            (),
        )
        .await,
        0,
        "an upgrade is not ranking work"
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM queue_placements", ()).await,
        0
    );

    // Nothing changed: the pass reads and decides, and opens no write.
    let before = identities(&db).await;
    crate::execution::jobs::parked_writes::journal_startup_writes_landed(&orch);
    let writes = db.write_transaction_count();
    queue::read(&orch).await.unwrap();
    assert_eq!(
        db.write_transaction_count(),
        writes,
        "an unchanged pass writes nothing"
    );
    assert_eq!(identities(&db).await, before);

    // A pinned entry reparented to another project keeps its membership; its
    // identity and its pin follow the new owner.
    let a1 = membership(&db, "a1").await;
    pin_in_place(&orch, "a1").await;
    pin_in_place(&orch, "a2").await;
    db.execute_script(
        "UPDATE issues SET project_id='q' WHERE id='i-a1';
         UPDATE executions SET project_id='q' WHERE id='a1';",
    )
    .await
    .unwrap();
    queue::read(&orch).await.unwrap();
    assert_eq!(
        membership(&db, "a1").await,
        a1,
        "a reparent is not a new membership"
    );
    let q = owner("q").key();
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM run_queue r JOIN queue_position_locks l
               ON l.execution_id=r.execution_id AND l.membership_id=r.membership_id
              WHERE r.execution_id='a1' AND r.project_id='q' AND r.owner_key=?1
                AND l.project_id='q' AND l.owner_key=?1",
            params![q.as_str()],
        )
        .await,
        1,
        "row and pin carry the new owner: {:?}",
        identities(&db).await
    );
    assert_eq!(listed(&db).await, ["seat", "a2", "a1"]);

    // A rerun of a2's issue (its pending successor, beside the canonical
    // run) joins directly behind it and inherits its place and its pin; the
    // sibling keeps its own.
    db.execute_script(
        "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,lifecycle,started_at,seq)
           VALUES('a2r','recipe-default','i-a2','p','running','pending',4,2);",
    )
    .await
    .unwrap();
    queue::read(&orch).await.unwrap();
    assert_eq!(listed(&db).await, ["seat", "a2", "a2r", "a1"]);
    let job = insertion_job(&db, "a2r").await;
    let carrier = db
        .query_opt(
            "SELECT state, json_extract(payload,'$.cause'), json_extract(payload,'$.inherited_from')
               FROM queue_placement_jobs WHERE id=?1",
            params![job.as_str()],
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .unwrap()
        .expect("an inherited rerun keeps an accounting carrier");
    assert_eq!(
        (carrier.0.as_str(), carrier.1.as_str(), carrier.2.as_str()),
        ("completed", "inherited", "a2")
    );
    assert_eq!(
        db.query_all(
            "SELECT id||' '||status FROM queue_placements WHERE job_id=?1",
            params![job.as_str()],
            |row| row.text(0),
        )
        .await
        .unwrap(),
        [format!("inherited:{job} applied")],
        "one applied receipt, no provisional ranking"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM queue_placements p JOIN run_queue r ON r.execution_id=p.execution_id
              WHERE p.job_id=?1 AND r.rank=3 AND json_extract(p.payload,'$.rank')=r.rank",
            params![job.as_str()],
        )
        .await,
        1,
        "the receipt records the one-based stored rank at insertion"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM queue_placement_jobs WHERE state IN ('pending','leased')",
            (),
        )
        .await,
        0
    );
    let rerun = membership(&db, "a2r").await;
    assert_eq!(
        db.query_opt_text(
            "SELECT json_extract(payload,'$.inherited_from') FROM queue_position_locks
              WHERE execution_id='a2r' AND membership_id=?1",
            params![rerun.as_str()],
        )
        .await
        .unwrap()
        .as_deref(),
        Some("a2"),
        "the rerun's own membership carries the inherited pin"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM queue_overrides
              WHERE execution_id='a2r' AND membership_id=?1 AND operation='inherited'",
            params![rerun.as_str()],
        )
        .await,
        1,
        "inheriting protection is an audited override"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM queue_position_locks WHERE execution_id='a2'",
            (),
        )
        .await,
        1,
        "protection is membership-local: the sibling keeps its pin"
    );

    // An unpinned sibling passes on its place and nothing else, and a sweep
    // leaves both inherited places where they are.
    db.execute_script(
        "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,lifecycle,started_at,seq)
           VALUES('seatr','recipe-default','i-seat','p','running','pending',5,2);",
    )
    .await
    .unwrap();
    queue::read(&orch).await.unwrap();
    super::jobs::sweep(&orch).await.unwrap();
    assert_eq!(listed(&db).await, ["seat", "seatr", "a2", "a2r", "a1"]);
    let job = insertion_job(&db, "seatr").await;
    assert_eq!(job_state(&db, &job).await.as_deref(), Some("completed"));
    for table in ["queue_position_locks", "queue_overrides"] {
        assert_eq!(
            count(
                &db,
                &format!("SELECT COUNT(*) FROM {table} WHERE execution_id='seatr'"),
                (),
            )
            .await,
            0,
            "no protection to inherit, none recorded in {table}"
        );
    }
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM queue_placement_jobs WHERE state IN ('pending','leased')",
            (),
        )
        .await,
        0,
        "an inherited place is not ranking work, before or after a sweep"
    );
}

// ---------------------------------------------------------------------------
// The worker through the production scorer, over an injected decide transport
// ---------------------------------------------------------------------------

use cairn_models::interface::complete::{
    Complete, CompletionCall, CompletionError, CompletionReply,
};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::{Duration, Instant};

/// Answers each pairwise question for the issue filed later, whichever side
/// of the prompt it is on: the inverse of filing order, so any movement is
/// the scorer's doing. Only placement prompts are scripted.
struct Inverted {
    filed: HashMap<String, i64>,
    blocked: std::sync::Mutex<bool>,
    released: std::sync::Condvar,
    calls: AtomicUsize,
    started: tokio::sync::Notify,
    on_call: std::sync::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// The provider answers every placement prompt with an error.
    failing: std::sync::atomic::AtomicBool,
}

/// Unblocks the scripted provider when dropped, so a failing test cannot
/// leave its calls parked.
struct ReleaseProvider(Arc<Inverted>);
impl Drop for ReleaseProvider {
    fn drop(&mut self) {
        *self.0.blocked.lock().unwrap() = false;
        self.0.released.notify_all();
    }
}

impl Inverted {
    fn new(filed: &[(&str, i64)]) -> Arc<Self> {
        Arc::new(Self {
            filed: filed
                .iter()
                .map(|(id, n)| ((*id).to_string(), *n))
                .collect(),
            blocked: std::sync::Mutex::new(false),
            released: std::sync::Condvar::new(),
            calls: AtomicUsize::new(0),
            started: tokio::sync::Notify::new(),
            on_call: std::sync::Mutex::new(None),
            failing: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// The ids behind `A:` and `B:` in the rendered placement prompt.
    fn pair(body: &serde_json::Value) -> Option<(String, String)> {
        fn input(value: &serde_json::Value) -> Option<&str> {
            match value {
                serde_json::Value::String(s) if s.contains("\n\nA:\n") => Some(s),
                serde_json::Value::Array(items) => items.iter().find_map(input),
                serde_json::Value::Object(map) => map.values().find_map(input),
                _ => None,
            }
        }
        let input = input(body)?;
        let id = |marker: &str| {
            input
                .split(marker)
                .nth(1)?
                .lines()
                .next()?
                .strip_prefix("Issue ")
                .map(str::to_owned)
        };
        Some((id("\n\nA:\n")?, id("\n\nB:\n")?))
    }
}

impl Complete for Inverted {
    fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
        let Some((a, b)) = Self::pair(&call.body) else {
            return Err(CompletionError::Upstream(
                "only placement is scripted".into(),
            ));
        };
        let on_call = self.on_call.lock().unwrap().clone();
        if let Some(on_call) = on_call {
            on_call();
        }
        self.calls.fetch_add(1, SeqCst);
        self.started.notify_one();
        if self.failing.load(SeqCst) {
            return Err(CompletionError::Upstream("the provider is down".into()));
        }
        let blocked = self.blocked.lock().unwrap();
        drop(
            self.released
                .wait_while(blocked, |blocked| *blocked)
                .unwrap(),
        );
        let (choice, pa, pb) = if self.filed[&a] > self.filed[&b] {
            ("A first", 0.8, 0.1)
        } else {
            ("B first", 0.1, 0.8)
        };
        Ok(CompletionReply::SystemOne(
            serde_json::from_value(serde_json::json!({
                "answers": {"priority": {"type": "choice", "choice": choice, "confidence": 0.8,
                    "probabilities": {"A first": pa, "B first": pb, "no meaningful difference": 0.1}}},
                "id": "gen-placement",
                "model": "typesafe/jev-1.14-20261014",
                "provider": "TypeSafe",
                "usage": {"cost": 0.00001, "input_tokens": 17, "output_tokens": 0}
            }))
            .unwrap(),
        ))
    }
}

use std::sync::Arc;

/// Records each placement prompt as the provider received it, then answers
/// through the wrapped transport.
struct Recorder {
    inner: Arc<Inverted>,
    prompts: std::sync::Mutex<Vec<String>>,
}

impl Complete for Recorder {
    fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
        fn prompt(value: &serde_json::Value) -> Option<&str> {
            match value {
                serde_json::Value::String(s) if s.contains("\n\nA:\n") => Some(s),
                serde_json::Value::Array(items) => items.iter().find_map(prompt),
                serde_json::Value::Object(map) => map.values().find_map(prompt),
                _ => None,
            }
        }
        if let Some(prompt) = prompt(&call.body) {
            self.prompts.lock().unwrap().push(prompt.to_owned());
        }
        self.inner.complete(call)
    }
}

async fn transport_fixture(scorer: Arc<Inverted>) -> Orchestrator {
    let orch = crate::orchestrator::decide_fixtures::with_openrouter_complete(scorer).await;
    seed_projects(&orch).await;
    orch
}

/// A held launch of `id`: below the line it wants a seat, so it has a place
/// in the one line.
async fn want(db: &LocalDb, id: &str) {
    db.execute_script(format!(
        "INSERT INTO jobs(id,execution_id,project_id,status,created_at,updated_at)
           VALUES('j-{id}','{id}','p','pending',1,1);
         INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
           VALUES('t-{id}','s-{id}','j-{id}',1,'complete','initial',1,1);
         UPDATE jobs SET current_turn_id='t-{id}' WHERE id='j-{id}';
         INSERT INTO provider_limit_holds(id,job_id,turn_id,backend,boundary_source,kind,created_at,updated_at)
           VALUES('h-{id}','j-{id}','t-{id}','claude','queue','launch',1,1);"
    ))
    .await
    .unwrap();
}

/// `held` were placed before this test begins; `new` is the filing.
async fn lane(orch: &Orchestrator, held: &[(&str, usize)], new: (&str, usize)) {
    let db = &orch.db.local;
    file(db, 1, "seat", "p").await;
    for (id, n) in held {
        file(db, *n, id, "p").await;
        want(db, id).await;
    }
    crate::execution::queue::tests::seed_stored_status(db).await;
    queue::read(orch).await.unwrap();
    db.execute(
        "UPDATE queue_placement_jobs SET state='completed' WHERE kind='insertion'",
        (),
    )
    .await
    .unwrap();
    file(db, new.1, new.0, "p").await;
    want(db, new.0).await;
    crate::execution::queue::tests::seed_stored_status(db).await;
    queue::read(orch).await.unwrap();
}

/// The deadline for a foreground placement whose outcome, not its timing, is
/// under test: the production budget, injected and never fired. Every budget
/// miss in placement returns `Ok` with the order unapplied, so a clock expiry
/// on a loaded machine reads as a wrong order. An injected bound survives
/// `earlier` (the reply reserve and the worker `SLICE`) without regaining a
/// clock, so ranking cannot expire; only the forecast keeps `at` as its clock.
/// Expiry itself is tested by firing this bound under a scorer that never
/// answers.
fn unexpiring() -> crate::deadline::Deadline {
    let (deadline, _never_fired) = crate::deadline::Deadline::injected(
        Instant::now() + super::filing::BUDGET,
        super::filing::BUDGET,
    );
    deadline
}

/// Polls `probe` until `done` holds. A condition that can never hold fails
/// here with its last observation instead of spinning to the harness timeout.
async fn settles<T, Fut>(what: &str, mut probe: impl FnMut() -> Fut, done: impl Fn(&T) -> bool) -> T
where
    T: std::fmt::Debug,
    Fut: std::future::Future<Output = T>,
{
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        let seen = probe().await;
        if done(&seen) {
            return seen;
        }
        assert!(
            Instant::now() < until,
            "{what} never settled; last saw {seen:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// One gate sweep with every job it dispatches run to the end. Each job's
/// slice is `unexpiring()`: dispatch and the throttle are under test, and a
/// wall-clock slice on a loaded machine would defer the job instead.
async fn sweep_to_completion(orch: &Orchestrator) {
    for worker in super::jobs::sweep_within(orch, unexpiring).await.unwrap() {
        worker.await.unwrap();
    }
}

/// The production scorer over an inverted transport: the filing lands first
/// among the lane's held work and the reply names that place; a rescore
/// through the sweep re-sorts the unpinned entries and leaves the pin at its
/// index; every evidence table reads through `cairn://db`.
/// Both transport tests share the process-wide placement permits
/// (`jobs::permits`); one's background sweep must not starve the other's
/// foreground attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(placement_permits)]
async fn an_inverted_scorer_places_a_filing_and_a_rescore_moves_all_but_the_pin() {
    let scorer = Inverted::new(&[("a1", 2), ("a2", 3), ("a3", 4), ("new", 5)]);
    let sent = Arc::new(Recorder {
        inner: scorer.clone(),
        prompts: std::sync::Mutex::new(Vec::new()),
    });
    let orch = crate::orchestrator::decide_fixtures::with_openrouter_complete(sent.clone()).await;
    seed_projects(&orch).await;
    let db = orch.db.local.clone();
    lane(&orch, &[("a1", 2), ("a2", 3), ("a3", 4)], ("new", 5)).await;
    assert_eq!(listed(&db).await, ["seat", "a1", "a2", "a3", "new"]);

    let filed = super::filing::enrich(&orch, "new", "p", unexpiring())
        .await
        .unwrap();
    assert_eq!(listed(&db).await, ["seat", "new", "a1", "a2", "a3"]);
    assert_eq!((filed.queued, filed.owner_ordinal), (Some(1), Some(1)));
    assert!(!filed.ranking_pending);
    assert_eq!(filed.reason.as_deref(), Some("Ranked by pairwise v1"));
    eprintln!("automatic filing line: {}", filed.line());
    assert!(
        filed.line().starts_with("Queued 1; 1st of p's 4 queued"),
        "{}",
        filed.line()
    );
    // Binary search over three held entries: two comparisons, each asked in
    // both orders.
    assert_eq!(scorer.calls.load(SeqCst), 4);
    let job = insertion_job(&db, "new").await;
    let (calls, status) = db
        .query_opt(
            "SELECT j.decide_calls, p.status FROM queue_placement_jobs j
               JOIN queue_placements p ON p.job_id = j.id AND p.status = 'applied'
              WHERE j.id = ?1",
            params![job.as_str()],
            |row| Ok((row.i64(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
        .expect("the applied placement matches the reply");
    assert_eq!((calls, status.as_str()), (4, "applied"));
    assert_eq!(
        db.query_opt(
            "SELECT reason FROM queue_placements WHERE job_id=?1 AND status=\'applied\'",
            params![job.as_str()],
            |r| r.text(0)
        )
        .await
        .unwrap()
        .as_deref(),
        Some("Ranked by pairwise v1")
    );
    // The evidence replays exactly what reached the provider: each stored
    // comparison's sanitized inputs, in both orders, were sent.
    let stored = db
        .query_all(
            "SELECT json_extract(payload,'$.forward_input'), json_extract(payload,'$.reverse_input')
               FROM queue_comparisons WHERE job_id = ?1",
            params![job.as_str()],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(stored.len(), 2);
    let prompts = sent.prompts.lock().unwrap().clone();
    assert_eq!(prompts.len(), 4);
    for (forward, reverse) in &stored {
        for input in [forward, reverse] {
            assert!(
                prompts.iter().any(|prompt| prompt.contains(input.as_str())),
                "stored input was never sent: {input}"
            );
        }
    }
    // The forecast half of the same filing reply, through all three outcomes.
    super::filing::assert_forecast_roundtrip(&orch, &filed, "p").await;

    pin_in_place(&orch, "a1").await;
    let open_rescores = || {
        db.query_all(
            "SELECT id FROM queue_placement_jobs WHERE kind='rescore' AND state IN ('pending','leased')",
            (),
            |row| row.text(0),
        )
    };
    // First observation establishes a baseline without moving existing work.
    let before_baseline = listed(&db).await;
    let calls_before_baseline = scorer.calls.load(SeqCst);
    super::jobs::reconcile_contexts(&orch).await.unwrap();
    super::jobs::reconcile_contexts(&orch).await.unwrap();
    assert_eq!(listed(&db).await, before_baseline);
    assert_eq!(scorer.calls.load(SeqCst), calls_before_baseline);
    assert!(open_rescores().await.unwrap().is_empty());
    // An actual later approved tenet triggers the first ranking around the pin.
    approve_direction(&orch, "Rank by value within factual equals.").await;
    sweep_to_completion(&orch).await;
    assert_eq!(listed(&db).await, ["seat", "new", "a1", "a3", "a2"]);
    assert!(open_rescores().await.unwrap().is_empty());
    sweep_to_completion(&orch).await;
    assert!(
        open_rescores().await.unwrap().is_empty(),
        "an unchanged context schedules no rescore"
    );

    // Out of order by hand, then released: only a context change re-sorts it.
    queue::move_to(&orch, "a2", 3).await.unwrap();
    queue::apply_override(
        &orch,
        super::protection::Actor {
            provenance: serde_json::json!({"source": "fixture"}),
            project_id: None,
            thread_id: None,
        },
        super::protection::Mutation::Unpin {
            execution_ids: vec!["a2".into()],
            membership_ids: None,
        },
    )
    .await
    .unwrap();
    let disturbed = ["seat", "new", "a2", "a1", "a3"];
    assert_eq!(listed(&db).await, disturbed);

    // A committed project tenet changes the unthreaded owner's context; the
    // sweep finds it by comparison and schedules the re-sort under the
    // thirty-minute bound.
    let now = orch.services.clock.now();
    approve_direction(&orch, "Newer work matters more.").await;
    sweep_to_completion(&orch).await;
    let rescore = format!("rescore:{}", owner("p").key());
    let (state, next) = db
        .query_opt(
            "SELECT state, next_attempt_at FROM queue_placement_jobs WHERE id = ?1",
            params![rescore.as_str()],
            |row| Ok((row.text(0)?, row.i64(1)?)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state, "pending", "the approved tenet schedules a rescore");
    assert!(next >= now + 1_700, "deferred to the thirty-minute bound");
    assert_eq!(listed(&db).await, disturbed);
    // The bound passes.
    db.execute(
        "UPDATE queue_placement_jobs SET next_attempt_at = 0 WHERE id = ?1",
        params![rescore.as_str()],
    )
    .await
    .unwrap();
    sweep_to_completion(&orch).await;
    assert_eq!(listed(&db).await, ["seat", "new", "a3", "a1", "a2"]);
    for subject in ["seat", "a1", "new", "a3", "a2"] {
        let reason = db.query_opt(
            "SELECT reason FROM queue_placements WHERE job_id=?1 AND execution_id=?2 ORDER BY sequence DESC LIMIT 1",
            params![rescore.as_str(), subject], |r| r.text(0),
        ).await.unwrap().unwrap();
        assert_eq!(
            reason,
            if matches!(subject, "seat" | "a1") {
                ""
            } else {
                "Ranked by pairwise v1"
            }
        );
    }

    for table in [
        "queue_placements",
        "queue_comparisons",
        "queue_overrides",
        "queue_placement_jobs",
        "queue_position_locks",
    ] {
        let n = db
            .query_all(format!("SELECT 1 FROM {table}"), (), |row| row.i64(0))
            .await
            .unwrap()
            .len();
        // That each table reads through cairn://db is proven at the surface:
        // cairn-resources `placement_evidence_tables_read_through_the_db_resource`.
        assert!(n > 0, "{table} holds evidence");
    }

    // Membership also creates obligations for subjects that cannot move.
    for subject in ["seat", "a1"] {
        let job = insertion_job(&db, subject).await;
        db.execute(
            "UPDATE queue_placement_jobs SET state='pending',next_attempt_at=0 WHERE id=?1",
            params![job.as_str()],
        )
        .await
        .unwrap();
        let snapshot = queue::placement_snapshot(&orch, &owner("p")).await.unwrap();
        assert!(!movable(&snapshot).iter().any(|id| id == subject));
        let before = listed(&db).await;
        let calls = scorer.calls.load(SeqCst);
        let receipts = |db: Arc<LocalDb>, job: String| async move {
            db.query_all(
                "SELECT id FROM queue_placements WHERE job_id=?1 AND status='applied'",
                params![job],
                |row| row.text(0),
            )
            .await
            .unwrap()
            .len()
        };
        let applied_before = receipts(db.clone(), job.clone()).await;
        for _ in 0..2 {
            super::jobs::enrich(&orch, subject, unexpiring())
                .await
                .unwrap();
            assert_eq!(job_state(&db, &job).await.as_deref(), Some("completed"));
            assert_eq!(db.query_opt("SELECT reason FROM queue_placements WHERE job_id=?1 AND status=\'applied\' ORDER BY sequence DESC LIMIT 1", params![job.as_str()], |r| r.text(0)).await.unwrap().as_deref(), Some(""));
            assert_eq!(listed(&db).await, before, "{subject} displaces no member");
            let current = queue::placement_snapshot(&orch, &owner("p")).await.unwrap();
            assert_eq!(
                current.projection, snapshot.projection,
                "seats and protections are unchanged"
            );
            assert_eq!(
                scorer.calls.load(SeqCst),
                calls,
                "no comparison for a frozen subject"
            );
            assert_eq!(
                receipts(db.clone(), job.clone()).await,
                applied_before + 1,
                "one receipt settles the obligation exactly once"
            );
        }
    }
}

/// A scorer slower than the filing budget: the reply returns inside the
/// deadline at the tail with `ranking pending`; the sweep later applies the
/// ranking once, a repeated sweep or foreground attempt applies nothing more,
/// and the late request's usage is recorded, not counted as zero.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(placement_permits)]
async fn a_slow_scorer_falls_back_at_the_deadline_and_completes_once_later() {
    let scorer = Inverted::new(&[("a1", 2), ("a2", 3), ("new", 4)]);
    *scorer.blocked.lock().unwrap() = true;
    let release = ReleaseProvider(scorer.clone());
    let orch = transport_fixture(scorer.clone()).await;
    let db = orch.db.local.clone();
    lane(&orch, &[("a1", 2), ("a2", 3)], ("new", 4)).await;
    let queue_reads = Arc::new(AtomicUsize::new(0));
    let reads = queue_reads.clone();
    let callback_orch = orch.clone();
    let runtime = tokio::runtime::Handle::current();
    *scorer.on_call.lock().unwrap() = Some(Arc::new(move || {
        let orch = callback_orch.clone();
        let runtime = runtime.clone();
        // A real settle must finish before this transport call can return.
        // A helper thread also works when the transport runs on a runtime thread.
        std::thread::spawn(move || runtime.block_on(queue::read(&orch)).unwrap())
            .join()
            .unwrap();
        reads.fetch_add(1, SeqCst);
    }));

    // Fire all derived bounds together. This tests cancellation and accounting,
    // not the relative ordering of the reply reserve and the worker slice.
    let (deadline, expire) = crate::deadline::Deadline::injected(
        Instant::now() + super::filing::BUDGET,
        super::filing::BUDGET,
    );
    let pending = super::filing::enrich(&orch, "new", "p", deadline);
    tokio::pin!(pending);
    let started = async {
        while scorer.calls.load(SeqCst) < 2 {
            scorer.started.notified().await;
        }
    };
    tokio::select! {
        biased;
        _ = started => {},
        result = &mut pending => panic!("filing returned before provider start: {result:?}"),
        _ = tokio::time::sleep(Duration::from_secs(30)) => panic!(
            "only {} of both orders reached the transport",
            scorer.calls.load(SeqCst)
        ),
    }
    expire.fire();
    let filed = pending.await.unwrap();
    assert!(
        *scorer.blocked.lock().unwrap(),
        "filing returned before transport was released"
    );
    assert_eq!(
        scorer.calls.load(SeqCst),
        2,
        "both orders reached the blocked transport"
    );
    assert_eq!(
        queue_reads.load(SeqCst),
        2,
        "queue authority completed inside both provider calls"
    );
    *scorer.on_call.lock().unwrap() = None;
    assert_eq!(listed(&db).await, ["seat", "a1", "a2", "new"]);
    assert_eq!((filed.queued, filed.owner_ordinal), (Some(3), Some(3)));
    assert!(filed.ranking_pending);
    assert!(
        filed.line().contains("; ranking pending"),
        "{}",
        filed.line()
    );
    let job = insertion_job(&db, "new").await;
    assert_eq!(job_state(&db, &job).await.as_deref(), Some("pending"));

    // The cancelled decision records its evidence before its blocked transport
    // returns; provider completion may update usage, never that answer. The
    // deadline cut it off, so the record says so rather than blaming the
    // provider, and the job is due again at the next sweep rather than after
    // the provider backoff.
    let next = db
        .query_one(
            "SELECT next_attempt_at FROM queue_placement_jobs WHERE id=?1",
            params![job.as_str()],
            |r| r.i64(0),
        )
        .await
        .unwrap();
    assert!(
        next <= orch.services.clock.now() + 1,
        "a slice expiry retries at the next sweep, not after {} s",
        next - orch.services.clock.now()
    );
    let (rows, job_id) = (&db, job.as_str());
    let unavailable = settles(
        "the cancelled comparison's evidence",
        move || async move {
            rows.query_all(
                "SELECT payload FROM queue_comparisons WHERE job_id=?1",
                params![job_id],
                |row| row.text(0),
            )
            .await
            .unwrap()
        },
        |payloads: &Vec<String>| !payloads.is_empty(),
    )
    .await;
    for payload in unavailable {
        let payload: serde_json::Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(payload["outcome"], "slice_expired");
        for order in ["forward", "reverse"] {
            assert!(payload[order]["unavailable"]
                .as_str()
                .unwrap()
                .contains("deadline"));
        }
    }
    // At the next sweep, with a prompt provider.
    drop(release);
    db.execute(
        "UPDATE queue_placement_jobs SET next_attempt_at = 0 WHERE id = ?1",
        params![job.as_str()],
    )
    .await
    .unwrap();
    // The durable job, claimed on its own before any sweep.
    super::jobs::enrich(&orch, "new", unexpiring())
        .await
        .unwrap();
    assert_eq!(listed(&db).await, ["seat", "new", "a1", "a2"]);
    assert_eq!(job_state(&db, &job).await.as_deref(), Some("completed"));

    // One late comparison (two requests) and two prompt ones (four). The
    // late pair settles while its first accounting write may be in flight;
    // its tokens must still land.
    settles(
        "late usage on the insertion job's account",
        move || async move {
            rows.query_opt(
                "SELECT decide_calls, input_tokens FROM queue_placement_jobs WHERE id = ?1",
                params![job_id],
                |row| Ok((row.i64(0)?, row.i64(1)?)),
            )
            .await
            .unwrap()
            .unwrap()
        },
        |accounted: &(i64, i64)| *accounted == (6, 6 * 17),
    )
    .await;
    assert_eq!(scorer.calls.load(SeqCst), 6);
    let records = db
        .query_all(
            "SELECT payload FROM queue_comparisons WHERE job_id=?1",
            params![job.as_str()],
            |row| row.text(0),
        )
        .await
        .unwrap();
    let records: Vec<serde_json::Value> = records
        .iter()
        .flat_map(|payload| {
            let payload: serde_json::Value = serde_json::from_str(payload).unwrap();
            payload["accounting"].as_array().unwrap().clone()
        })
        .collect();
    assert_eq!(records.len(), 6);
    assert_eq!(
        records
            .iter()
            .filter(|record| record["late"] == true)
            .count(),
        2
    );
    for record in records {
        assert_eq!(record["category"], "pairwise");
        assert_eq!(record["input_tokens"], 17);
        assert_eq!(record["completed"], true);
    }

    // The first sweep baselines this owner's context instead of ranking it:
    // no provider call, no movement, no open rescore. Sweeps never re-apply
    // the completed insertion, and every provider call is on some account.
    super::jobs::sweep(&orch).await.unwrap();
    let calls = &scorer.calls;
    let (open, sent, accounted) = settles(
        "the swept owner's open work and the call ledger",
        move || async move {
            let open = rows
                .query_opt(
                    "SELECT COUNT(*) FROM queue_placement_jobs
                      WHERE state IN ('pending','leased') AND kind='rescore'",
                    (),
                    |row| row.i64(0),
                )
                .await
                .unwrap()
                .unwrap();
            let accounted = rows
                .query_opt(
                    "SELECT SUM(decide_calls) FROM queue_placement_jobs",
                    (),
                    |row| row.i64(0),
                )
                .await
                .unwrap()
                .unwrap();
            (open, calls.load(SeqCst) as i64, accounted)
        },
        |(open, sent, accounted): &(i64, i64, i64)| *open == 0 && sent == accounted,
    )
    .await;
    assert_eq!(
        (open, sent, accounted),
        (0, 6, 6),
        "baselining asks nothing"
    );
    assert_eq!(listed(&db).await, ["seat", "new", "a1", "a2"]);
    super::jobs::sweep(&orch).await.unwrap();
    assert_eq!(scorer.calls.load(SeqCst), 6);
    let applied = db
        .query_all(
            "SELECT id FROM queue_placements WHERE job_id = ?1 AND status = 'applied'",
            params![job.as_str()],
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(applied.len(), 1, "the insertion applied exactly once");
}

#[tokio::test]
async fn passive_summaries_merge_disjoint_pending_moves() {
    let orch = fixture().await;
    let db = orch.db.local.clone();
    for (n, id) in [(1, "seat"), (2, "a"), (3, "b"), (4, "c"), (5, "d")] {
        file(&db, n, id, "p").await;
        queue::testing::seed_job(&db, id, &format!("j-{id}"), "pending").await;
        db.execute(
            "UPDATE jobs SET hold_standing='queue' WHERE id=?1",
            params![format!("j-{id}")],
        )
        .await
        .unwrap();
    }
    queue::read(&orch).await.unwrap();
    let first = queue::placement_snapshot(&orch, &owner("p")).await.unwrap();
    let first_lease = lease(&orch, "a").await;
    let order = ["b", "a", "c", "d"].map(String::from);
    assert!(
        queue::apply_placement(&orch, &first, &first_lease, &order, "")
            .await
            .unwrap()
    );
    let second = queue::placement_snapshot(&orch, &owner("p")).await.unwrap();
    let second_lease = lease(&orch, "c").await;
    let order = ["b", "a", "d", "c"].map(String::from);
    assert!(
        queue::apply_placement(&orch, &second, &second_lease, &order, "")
            .await
            .unwrap()
    );
    let carrier = format!("rescore:{}", owner("p").key());
    let summary = db
        .query_opt_text(
            "SELECT json_extract(payload,'$.queue_summary') FROM queue_placement_jobs WHERE id=?1",
            params![carrier.as_str()],
        )
        .await
        .unwrap()
        .unwrap();
    let summary: serde_json::Value = serde_json::from_str(&summary).unwrap();
    let items = summary["items"].as_object().unwrap();
    assert_eq!(
        items.len(),
        4,
        "the second application must not discard a or b"
    );
    let state = queue::read(&orch).await.unwrap();
    for id in ["a", "b", "c", "d"] {
        assert_eq!(
            items[id]["position"].as_u64(),
            state
                .item(id)
                .unwrap()
                .in_line()
                .map(|position| position as u64)
        );
    }
}

/// Approve a standing tenet for project `p`: a real direction change, which
/// the next context reconciliation turns into a rescore obligation.
async fn approve_direction(orch: &Orchestrator, statement: &str) {
    use crate::tenets::{self, Answer, Proposal, Proposer, TenetOrigin, Verdict};
    use cairn_common::identity::PrincipalRef;
    let db = &orch.db.local;
    db.execute_script(
        "INSERT OR IGNORE INTO threads(id,project_id,name,created_at,updated_at) VALUES('dir','p','direction',1,1);",
    )
    .await
    .unwrap();
    let now = orch.services.clock.now();
    let proposed = tenets::propose(
        db,
        orch.services.emitter.as_ref(),
        now,
        &Proposer {
            project_id: "p".into(),
            thread_id: "dir".into(),
            principal: PrincipalRef::Agent {
                node: "cairn://p/p/direction".into(),
                run_id: None,
            },
        },
        Proposal {
            statement: statement.into(),
            rationale: None,
            supersedes: vec![],
            origin: TenetOrigin::Standing,
        },
    )
    .await
    .unwrap();
    tenets::answer(
        db,
        orch.services.emitter.as_ref(),
        now + 1,
        "p",
        proposed.number,
        Answer {
            verdict: Verdict::Yes,
            comment: None,
            principal: PrincipalRef::Machine {
                device_id: "fixture".into(),
            },
            revision: 1,
        },
    )
    .await
    .unwrap();
}

/// An owner-wide rescore value-ranks every fact tier, each on its own: two
/// waiting entries in demand band 1 are reordered by the scorer, the band-0
/// entries are reordered among themselves, and no comparison crosses bands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(placement_permits)]
async fn a_rescore_value_ranks_every_demand_band_on_its_own() {
    let scorer = Inverted::new(&[("a1", 2), ("a2", 3), ("a3", 4), ("a4", 5)]);
    let orch = transport_fixture(scorer.clone()).await;
    let db = orch.db.local.clone();
    lane(&orch, &[("a1", 2), ("a2", 3), ("a3", 4)], ("a4", 5)).await;
    // Other threads' held work waits on a1 and on a2, so both join band 1.
    queue::seeded_under_lock(async {
        db.execute_script(
            "INSERT INTO threads(id,project_id,name,created_at,updated_at)
               VALUES('tx','p','x',1,1),('ty','p','y',1,1);
             INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at)
               VALUES('i-wx','p',20,'Waiter x','active','tx',1,1),('i-wy','p',21,'Waiter y','active','ty',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,gate_standing)
               VALUES('wx','recipe-default','i-wx','p','held',20,1,'held'),
                     ('wy','recipe-default','i-wy','p','held',21,1,'held');",
        )
        .await
        .unwrap();
        for (waiter, number) in [("wx", 2), ("wy", 3)] {
            let predicate = format!(
                r#"{{"fact":"issue_resolution","issue":"cairn://p/p/{number}","resolution":"merged"}}"#
            );
            db.write(move |conn| {
                let predicate = predicate.clone();
                Box::pin(async move {
                    cairn_workflow::gates::store::insert_gates_conn(conn, waiter, &[predicate], 1)
                        .await
                })
            })
            .await
            .unwrap();
        }
    })
    .await;
    queue::settle(&orch).await.unwrap();
    // Placement jobs run only when a test sweeps or runs one: a bare
    // orchestrator never starts the gate sweep loop that dispatches them. So
    // the band change's reinsertions wait here, and the order changes only
    // through the job this test runs below.
    let unranked = ["seat", "a1", "a2", "a3", "a4"];
    assert_eq!(listed(&db).await, unranked);
    // Only the rescore ranks here: retire the band change's reinsertions.
    db.execute(
        "UPDATE queue_placement_jobs SET state='completed' WHERE kind='insertion'",
        (),
    )
    .await
    .unwrap();
    // The first observation records the context baseline and requests nothing.
    super::jobs::reconcile_contexts(&orch).await.unwrap();
    let calls_before = scorer.calls.load(SeqCst);
    let comparisons = || {
        db.query_all(
            "SELECT id, job_id, issue_a, issue_b FROM queue_comparisons",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?)),
        )
    };
    let compared_before: std::collections::HashSet<_> = comparisons()
        .await
        .unwrap()
        .into_iter()
        .map(|(id, ..)| id)
        .collect();
    approve_direction(&orch, "Rank by value within factual equals.").await;
    // The approved tenet changes the owner's context, which requests the
    // rescore. Run that one job directly: a sweep shares its two permits with
    // the filings' other due work and cuts each job into wall-clock slices,
    // and a slice that expires mid-comparison defers the job to a later sweep.
    super::jobs::reconcile_contexts(&orch).await.unwrap();
    let rescore = format!("rescore:{}", owner("p").key());
    assert_eq!(job_state(&db, &rescore).await.as_deref(), Some("pending"));
    assert_eq!(
        listed(&db).await,
        unranked,
        "nothing ranks before the rescore runs"
    );
    super::jobs::run_job(&orch, &rescore, unexpiring())
        .await
        .unwrap();
    assert_eq!(job_state(&db, &rescore).await.as_deref(), Some("completed"));
    // Inverted: the later filing goes first within each band.
    assert_eq!(listed(&db).await, ["seat", "a2", "a1", "a4", "a3"]);
    let pairs: Vec<_> = comparisons()
        .await
        .unwrap()
        .into_iter()
        .filter(|(id, ..)| !compared_before.contains(id))
        .collect();
    assert!(!pairs.is_empty());
    assert!(
        pairs.iter().all(|(_, job, ..)| job == &rescore),
        "every comparison since the direction changed is the rescore's: {pairs:?}"
    );
    assert_eq!(
        scorer.calls.load(SeqCst) - calls_before,
        2 * pairs.len(),
        "every provider call since is one of the rescore's comparisons, asked in both orders"
    );
    let band = |issue: &str| matches!(issue, "i-a1" | "i-a2");
    assert!(
        pairs.iter().all(|(_, _, a, b)| band(a) == band(b)),
        "no comparison crosses a demand band: {pairs:?}"
    );
}

/// The job's retry time, its run of slice expiries, and its backoff reason.
async fn retry_record(db: &LocalDb, job: &str) -> (i64, Option<i64>, Option<String>) {
    db.query_one(
        "SELECT next_attempt_at, json_extract(payload,'$.slice_expiries'), json_extract(payload,'$.backoff_reason')
           FROM queue_placement_jobs WHERE id=?1",
        params![job],
        |r| Ok((r.i64(0)?, r.opt_i64(1)?, r.opt_text(2)?)),
    )
    .await
    .unwrap()
}

/// A provider that fails keeps `unavailable` evidence and the provider
/// backoff. A slice its own deadline cuts off mid-comparison is retried at the
/// next sweep, until enough slices in a row land no answer; then the job backs
/// off under a reason that names its slow comparisons, not the provider. A
/// slice that lands an answer ends the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(placement_permits)]
async fn only_a_provider_failure_or_repeated_slice_expiries_back_a_job_off() {
    use super::jobs::{run_job, SLICE_EXPIRY_LIMIT, SLOW_COMPARISONS};
    let scorer = Inverted::new(&[("a1", 2), ("a2", 3), ("new", 4)]);
    let orch = transport_fixture(scorer.clone()).await;
    let db = orch.db.local.clone();
    lane(&orch, &[("a1", 2), ("a2", 3)], ("new", 4)).await;
    let job = insertion_job(&db, "new").await;
    let due_now = || {
        db.execute(
            "UPDATE queue_placement_jobs SET next_attempt_at=0 WHERE id=?1",
            params![job.as_str()],
        )
    };

    scorer.failing.store(true, SeqCst);
    let now = orch.services.clock.now();
    run_job(&orch, &job, unexpiring()).await.unwrap();
    scorer.failing.store(false, SeqCst);
    let (next, expiries, reason) = retry_record(&db, &job).await;
    assert!(next >= now + 60, "a provider failure keeps its backoff");
    assert_eq!((expiries, reason), (None, None));

    // Each slice's comparison is cut off with both orders at the provider.
    // Blocked calls hold decision permits (eight process-wide) until released.
    *scorer.blocked.lock().unwrap() = true;
    let release = ReleaseProvider(scorer.clone());
    for expiry in 1..=SLICE_EXPIRY_LIMIT {
        due_now().await.unwrap();
        let (deadline, expire) = crate::deadline::Deadline::injected(
            Instant::now() + super::filing::BUDGET,
            super::filing::BUDGET,
        );
        let calls = scorer.calls.load(SeqCst);
        let slice = run_job(&orch, &job, deadline);
        tokio::pin!(slice);
        tokio::select! {
            biased;
            _ = async {
                while scorer.calls.load(SeqCst) < calls + 2 {
                    scorer.started.notified().await;
                }
            } => {},
            result = &mut slice => panic!("slice {expiry} ended before its comparison reached the provider: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(30)) => panic!("slice {expiry}'s comparison never reached the provider"),
        }
        let now = orch.services.clock.now();
        expire.fire();
        slice.await.unwrap();
        let (next, expiries, reason) = retry_record(&db, &job).await;
        assert_eq!(expiries, Some(expiry));
        if expiry < SLICE_EXPIRY_LIMIT {
            assert!(
                next <= orch.services.clock.now() + 1,
                "expiry {expiry} retries at the next sweep"
            );
            assert_eq!(reason, None);
        } else {
            assert!(next >= now + 60, "expiry {expiry} backs the job off");
            assert_eq!(reason.as_deref(), Some(SLOW_COMPARISONS));
        }
    }
    // A cut-off comparison may record after its slice has returned.
    let (rows, job_id) = (&db, job.as_str());
    let mut outcomes = settles(
        "every comparison's evidence",
        move || async move {
            rows.query_all(
                "SELECT json_extract(payload,'$.outcome') FROM queue_comparisons WHERE job_id=?1",
                params![job_id],
                |r| r.text(0),
            )
            .await
            .unwrap()
        },
        |outcomes: &Vec<String>| outcomes.len() as i64 == 1 + SLICE_EXPIRY_LIMIT,
    )
    .await;
    outcomes.sort();
    let mut expected = vec!["slice_expired"; SLICE_EXPIRY_LIMIT as usize];
    expected.push("unavailable");
    assert_eq!(outcomes, expected);

    drop(release);
    due_now().await.unwrap();
    run_job(&orch, &job, unexpiring()).await.unwrap();
    assert_eq!(job_state(&db, &job).await.as_deref(), Some("completed"));
    assert_eq!(listed(&db).await, ["seat", "new", "a1", "a2"]);
    let (_, expiries, reason) = retry_record(&db, &job).await;
    assert_eq!((expiries, reason), (None, None));
}

/// A slice that runs out while its apply's write transaction is open does not
/// cut the write off: the apply commits, the job records it as applied, and no
/// transaction is left behind for the next AUTOINCREMENT insert to wait on.
#[tokio::test]
async fn a_slice_that_runs_out_mid_apply_leaves_the_apply_to_commit_and_be_recorded() {
    let orch = transport_fixture(Inverted::new(&[("a1", 2), ("a2", 3), ("new", 4)])).await;
    let db = orch.db.local.clone();
    lane(&orch, &[("a1", 2), ("a2", 3)], ("new", 4)).await;
    let job = insertion_job(&db, "new").await;
    let (entered, has_entered) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel::<()>();
    crate::execution::queue::mid_apply::pause(
        &job,
        Box::pin(async move {
            let _ = entered.send(());
            let _ = resumed.await;
        }),
    );
    let (deadline, expire) = crate::deadline::Deadline::injected(
        Instant::now() + super::filing::BUDGET,
        super::filing::BUDGET,
    );
    let slice = super::jobs::run_job(&orch, &job, deadline);
    tokio::pin!(slice);
    tokio::select! {
        biased;
        _ = has_entered => {},
        result = &mut slice => panic!("the slice ended before its apply began writing: {result:?}"),
        _ = tokio::time::sleep(Duration::from_secs(30)) => panic!("the apply never began writing"),
    }
    expire.fire();
    // Before the fix the slice dropped the apply here, mid-transaction, and
    // released the job as an expired slice.
    let ended_mid_write = tokio::time::timeout(Duration::from_millis(200), &mut slice)
        .await
        .is_ok();
    let _ = resume.send(());
    if !ended_mid_write {
        slice.await.unwrap();
    }
    assert_eq!(job_state(&db, &job).await.as_deref(), Some("completed"));
    assert_eq!(listed(&db).await, ["seat", "new", "a1", "a2"]);
    let applied = db
        .query_one(
            "SELECT COUNT(*) FROM queue_placements WHERE job_id=?1 AND status='applied'",
            params![job.as_str()],
            |r| r.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(applied, 1);
    db.execute(
        "CREATE TABLE after_apply (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT)",
        (),
    )
    .await
    .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        db.execute("INSERT INTO after_apply (body) VALUES ('next')", ()),
    )
    .await
    .expect("an insert into another AUTOINCREMENT table waited on the apply")
    .unwrap();
}
