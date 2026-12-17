pub use super::testing::*;
use super::*;

use std::collections::HashMap;

fn joined(facts: &HashMap<String, ExecutionFact>) -> Vec<StoredRow> {
    plan_membership(Vec::new(), facts, &known(facts)).rows
}
fn seated(rows: &[StoredRow], facts: &HashMap<String, ExecutionFact>) -> Vec<String> {
    seated_under(rows, facts, CAP)
}
fn seated_under(
    rows: &[StoredRow],
    facts: &HashMap<String, ExecutionFact>,
    cap: usize,
) -> Vec<String> {
    decide(rows, facts, cap)
        .items
        .into_iter()
        .filter(|item| item.runs)
        .map(|item| item.execution_id)
        .collect()
}
use Activity::{Active, Dormant, Wanting};
#[test]
fn an_ordinary_arrival_and_wake_cannot_take_an_incumbent_seat() {
    let mut facts = facts(&[
        ("review", None, Dormant),
        ("running", None, Active),
        ("ready", Some("C"), Wanting),
    ]);
    let mut rows = joined(&facts);
    for row in &mut rows {
        row.seat_place = -1;
    }
    bootstrap(&mut rows, &facts, CAP);
    let state = update_seats(&mut rows, &facts, CAP);
    assert_eq!(
        state.item("review").unwrap().state(Some("review")),
        "waiting on review 2/2"
    );
    assert_eq!(state.item("ready").unwrap().queued_label(), "Queued 1");

    plan_shown_move(
        &mut rows,
        &facts,
        CAP,
        "ready",
        ShownTarget::Position(1),
        false,
    )
    .unwrap();
    assert_eq!(seated(&rows, &facts), ["running", "review"]);
    plan_shown_move(
        &mut rows,
        &facts,
        CAP,
        "ready",
        ShownTarget::Position(1),
        true,
    )
    .unwrap();
    let state = update_seats(&mut rows, &facts, CAP);
    assert!(state.runs("ready") && state.runs("running"));
    assert!(!state.runs("review"));
    assert_eq!(
        state.item("review").unwrap().state(Some("review")),
        "waiting on review"
    );

    facts.get_mut("review").unwrap().activity = Wanting;
    assert_eq!(seated(&rows, &facts), ["ready", "running"]);
    assert_eq!(
        decide(&rows, &facts, CAP).item("review").unwrap().in_line(),
        Some(1)
    );
    assert!(plan_park(&mut rows, "running", true));
    assert_eq!(seated(&rows, &facts), ["ready", "review"]);
}
/// Rows whose seats the decision itself has granted, as a settle leaves them.
fn seated_rows(facts: &HashMap<String, ExecutionFact>, cap: usize) -> Vec<StoredRow> {
    let mut rows = joined(facts);
    update_seats(&mut rows, facts, cap);
    rows
}
/// An explicit non-slice move, planned and seated as the override applies it.
fn shown_move(
    rows: &mut Vec<StoredRow>,
    facts: &HashMap<String, ExecutionFact>,
    cap: usize,
    id: &str,
    target: ShownTarget<'_>,
    claim: bool,
) -> QueueState {
    plan_shown_move(rows, facts, cap, id, target, claim).unwrap();
    update_seats(rows, facts, cap)
}
fn shown_ids(state: &QueueState) -> Vec<&str> {
    state
        .items
        .iter()
        .filter(|item| !item.parked)
        .map(|item| item.execution_id.as_str())
        .collect()
}
fn sorted(mut ids: Vec<String>) -> Vec<String> {
    ids.sort();
    ids
}
#[test]
fn an_active_wait_keeps_its_seat_and_gives_it_up_only_when_moved_below_the_shown_seats() {
    let mut facts = facts(&[
        ("checking", None, Active),
        ("other", None, Active),
        ("due", None, Wanting),
    ]);
    let mut rows = seated_rows(&facts, CAP);
    assert_eq!(seated(&rows, &facts), ["checking", "other"]);
    // Its checks finish and it waits on review: it keeps its seat, so the
    // wake that follows is not an arrival and costs nobody theirs.
    facts.get_mut("checking").unwrap().activity = Dormant;
    update_seats(&mut rows, &facts, CAP);
    assert_eq!(seated(&rows, &facts), ["other", "checking"]);
    facts.get_mut("checking").unwrap().activity = Active;
    update_seats(&mut rows, &facts, CAP);
    assert_eq!(seated(&rows, &facts), ["checking", "other"]);
    // A drop on the last shown seat keeps it ...
    let kept = shown_move(
        &mut rows,
        &facts,
        CAP,
        "checking",
        ShownTarget::Position(2),
        true,
    );
    assert_eq!(shown_ids(&kept), ["other", "checking", "due"]);
    assert!(kept.runs("checking"));
    // ... and only a drop below the shown seats gives it up.
    let released = shown_move(
        &mut rows,
        &facts,
        CAP,
        "checking",
        ShownTarget::Position(3),
        true,
    );
    assert_eq!(shown_ids(&released), ["other", "due", "checking"]);
    assert_eq!(seated(&rows, &facts), ["other", "due"]);
}
#[test]
fn a_claimed_move_above_a_full_working_line_unseats_exactly_the_lowest_working_one() {
    let facts = facts(&[
        ("a1", Some("A"), Active),
        ("b1", Some("B"), Active),
        ("c1", Some("C"), Wanting),
    ]);
    let mut rows = seated_rows(&facts, CAP);
    assert_eq!(seated(&rows, &facts), ["a1", "b1"]);
    // Without a claim the same drop only reorders: c1 heads the backlog.
    let mut unclaimed = rows.clone();
    let state = shown_move(
        &mut unclaimed,
        &facts,
        CAP,
        "c1",
        ShownTarget::Position(1),
        false,
    );
    assert_eq!(shown_ids(&state), ["a1", "b1", "c1"]);
    assert!(!unclaimed[0].move_intent);
    let state = shown_move(&mut rows, &facts, CAP, "c1", ShownTarget::Position(1), true);
    assert_eq!(shown_ids(&state), ["c1", "a1", "b1"]);
    assert_eq!(seated(&rows, &facts), ["c1", "a1"]);
}
#[test]
fn lowering_the_cap_unseats_waiters_first_then_from_the_bottom() {
    let facts = facts(&[
        ("waiter", None, Dormant),
        ("a", None, Active),
        ("b", None, Active),
        ("c", None, Active),
    ]);
    let mut rows = seated_rows(&facts, 4);
    assert_eq!(seated_under(&rows, &facts, 4), ["a", "b", "c", "waiter"]);
    update_seats(&mut rows, &facts, 2);
    assert_eq!(seated_under(&rows, &facts, 2), ["a", "b"]);
    update_seats(&mut rows, &facts, 1);
    assert_eq!(seated_under(&rows, &facts, 1), ["a"]);
}
/// The live shape the review measured: thirty seats, fifteen entries waiting
/// on review ranked first, fifteen working, and twenty-four queued, settled
/// from the legacy list. Then one claimed move to the top, after which stored
/// rank and the shown order disagree.
fn mixed_full_line_after_a_claim() -> (HashMap<String, ExecutionFact>, Vec<StoredRow>) {
    let ids: Vec<String> = (1..=15)
        .map(|n| format!("r{n:02}"))
        .chain((1..=15).map(|n| format!("w{n:02}")))
        .chain((1..=24).map(|n| format!("q{n:02}")))
        .collect();
    let spec: Vec<(&str, Option<&str>, Activity)> = ids
        .iter()
        .map(|id| {
            let activity = match &id[..1] {
                "r" => Dormant,
                "w" => Active,
                _ => Wanting,
            };
            (id.as_str(), Some("T"), activity)
        })
        .collect();
    let mut facts = facts(&spec);
    for id in ids.iter().filter(|id| id.starts_with('r')) {
        facts.get_mut(id).unwrap().external_wait = Some("review");
    }
    let mut rows = joined(&facts);
    for row in &mut rows {
        row.seat_place = -1;
    }
    bootstrap(&mut rows, &facts, 30);
    let settled = update_seats(&mut rows, &facts, 30);
    assert_eq!(settled.items.iter().filter(|item| item.runs).count(), 30);

    let claimed = shown_move(&mut rows, &facts, 30, "q24", ShownTarget::Position(1), true);
    let shown = shown_ids(&claimed);
    assert_eq!(shown[0], "q24");
    assert!(!claimed.runs("r15"), "the lowest waiter gives up its seat");
    assert_eq!(shown[30], "r15", "and heads the shown backlog");
    let raw = order(&rows);
    let at = |id: &str| raw.iter().position(|row| *row == id).unwrap();
    assert!(at("r15") < 30, "yet its stored rank is inside the line");
    assert!(at("w15") >= 30, "while a working seat's is below it");
    (facts, rows)
}
#[test]
fn a_drop_at_the_head_of_the_shown_backlog_reorders_without_a_claim() {
    let (facts, mut rows) = mixed_full_line_after_a_claim();
    let seats = sorted(seated_under(&rows, &facts, 30));
    let moved = shown_move(
        &mut rows,
        &facts,
        30,
        "q23",
        ShownTarget::Beside {
            execution_id: "r15",
            after: false,
        },
        true,
    );
    assert_eq!(
        sorted(seated_under(&rows, &facts, 30)),
        seats,
        "no waiter is unseated"
    );
    assert!(!moved.runs("q23"));
    assert!(
        !rows
            .iter()
            .find(|row| row.execution_id == "q23")
            .unwrap()
            .move_intent
    );
    assert_eq!(&shown_ids(&moved)[30..32], ["q23", "r15"]);
    assert_eq!(moved.item("q23").unwrap().in_line(), Some(1));
}
#[test]
fn a_drop_inside_the_shown_seats_keeps_a_seated_entrys_seat() {
    let (facts, mut rows) = mixed_full_line_after_a_claim();
    let seats = sorted(seated_under(&rows, &facts, 30));
    // Just after the last working seat, whose stored rank is below the line.
    let moved = shown_move(
        &mut rows,
        &facts,
        30,
        "w01",
        ShownTarget::Beside {
            execution_id: "w15",
            after: true,
        },
        true,
    );
    assert!(moved.runs("w01"));
    assert_eq!(&shown_ids(&moved)[14..17], ["w15", "w01", "r01"]);
    // A seated waiter dropped there heads the waiting seats and keeps its own.
    let moved = shown_move(
        &mut rows,
        &facts,
        30,
        "r14",
        ShownTarget::Beside {
            execution_id: "w01",
            after: true,
        },
        true,
    );
    assert!(moved.runs("r14"));
    assert_eq!(&shown_ids(&moved)[15..18], ["w01", "r14", "r01"]);
    assert_eq!(sorted(seated_under(&rows, &facts, 30)), seats);
}
/// What any surface says comes from [`QueueItem::state`]: every seated entry,
/// whatever it waits on, carries its seat against the fleet cap, and the
/// wanting entries below the line share one line.
#[test]
fn the_state_shown_numbers_every_seat_and_one_line() {
    let filed_facts = facts(&[
        ("review-0", Some("T"), Dormant),
        ("review-1", Some("T"), Dormant),
        ("filed", Some("T"), Wanting),
    ]);
    let started = decide(&joined(&filed_facts), &filed_facts, 25);
    let filed = started.item("filed").unwrap();
    assert_eq!(filed.rank, Some(3));
    assert_eq!(filed.in_line(), None);
    assert_eq!(filed.state(None), "running 3/25");
    assert_eq!(
        started.item("review-0").unwrap().state(Some("review")),
        "waiting on review 1/25"
    );

    let full = facts(&[
        ("r1", None, Dormant),
        ("a1", Some("A"), Active),
        ("h1", None, Wanting),
        ("r2", Some("C"), Dormant),
        ("h2", Some("A"), Wanting),
        ("h3", Some("D"), Wanting),
    ]);
    let held = decide(&joined(&full), &full, CAP);
    let state = |id: &str, waiting| held.item(id).unwrap().state(waiting);
    assert_eq!(state("r1", Some("review")), "waiting on review 1/2");
    assert_eq!(state("a1", Some("check")), "waiting on check 2/2");
    assert_eq!(state("h1", None), "queued 1");
    // Below the line with nothing due: no number.
    assert_eq!(held.item("r2").unwrap().place, None);
    assert_eq!(state("r2", Some("review")), "waiting on review");
    // One line across threads, whatever sorts between.
    assert_eq!(state("h2", None), "queued 2");
    assert_eq!(state("h3", None), "queued 3");
}
#[test]
fn park_removes_an_entry_and_unpark_returns_it_to_the_end() {
    let facts = facts(&[
        ("a1", Some("A"), Wanting),
        ("b1", Some("B"), Wanting),
        ("c1", Some("C"), Wanting),
    ]);
    let mut rows = joined(&facts);
    assert_eq!(seated(&rows, &facts), ["a1", "b1"]);
    assert!(plan_park(&mut rows, "a1", true));
    assert_eq!(order(&rows), ["b1", "c1"]);
    assert_eq!(seated(&rows, &facts), ["b1", "c1"], "its seat goes to c1");
    let state = decide(&rows, &facts, CAP);
    let a1 = state.item("a1").unwrap();
    assert!(a1.parked && a1.rank.is_none() && a1.place.is_none() && !a1.runs);
    // A parked execution is never added back by membership.
    let again = plan_membership(rows.clone(), &facts, &known(&facts));
    assert_eq!(order(&again.rows), ["b1", "c1"]);
    assert!(
        plan_shown_move(&mut rows, &facts, CAP, "a1", ShownTarget::Position(1), true).is_err(),
        "a parked entry has no place to move"
    );
    assert!(plan_park(&mut rows, "a1", false));
    assert_eq!(
        order(&rows),
        ["b1", "c1", "a1"],
        "unpark returns it to the end"
    );
}
#[test]
fn membership_follows_liveness_and_an_unknown_row_keeps_its_place() {
    let mut facts = facts(&[("a1", Some("A"), Wanting), ("b1", Some("B"), Wanting)]);
    let rows = joined(&facts);
    // b1's issue merges: its database knows it and no longer reads it live.
    facts.remove("b1");
    let mut known_ids = known(&facts);
    known_ids.insert("b1".into());
    let left = plan_membership(rows.clone(), &facts, &known_ids);
    assert_eq!(left.dropped, ["b1"]);
    assert_eq!(order(&left.rows), ["a1"]);
    // A team database that is offline knows nothing: the row stays, but is
    // never seated.
    let offline = plan_membership(rows, &facts, &known(&facts));
    assert!(offline.dropped.is_empty());
    assert_eq!(order(&offline.rows), ["a1", "b1"]);
    assert_eq!(seated(&offline.rows, &facts), ["a1"]);
}
#[test]
fn joiners_append_in_order_and_a_rerun_takes_its_issues_place() {
    let mut facts = facts(&[("a1", Some("A"), Wanting), ("b1", Some("B"), Wanting)]);
    let rows = joined(&facts);
    facts.insert("z".into(), fact("issue-z", None, true, 100));
    // A rerun of a1's issue files a new execution.
    facts.insert("a1-rerun".into(), fact("issue-a1", Some("A"), true, 50));
    let grown = plan_membership(rows, &facts, &known(&facts));
    assert_eq!(order(&grown.rows), ["a1", "a1-rerun", "b1", "z"]);
    assert_eq!(
        grown.inherited,
        HashMap::from([("a1-rerun".into(), "a1".into())])
    );
    // A held (`after:`-gated) execution is not joinable and does not join.
    facts.insert("held".into(), fact("issue-held", None, false, 0));
    let held = plan_membership(grown.rows, &facts, &known(&facts));
    assert!(!order(&held.rows).contains(&"held"));
    assert!(
        held.inherited.is_empty(),
        "inheritance is recorded only when joining"
    );
}
#[tokio::test]
async fn legacy_bootstrap_and_move_survive_an_actual_database_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue-reopen.db");
    let facts = facts(&[
        ("review", None, Dormant),
        ("running", None, Active),
        ("ready", None, Wanting),
    ]);
    let db = LocalDb::open_migrated_for_test(&path).await.unwrap();
    db.execute_script(
        "INSERT INTO run_queue(execution_id,issue_id,rank,added_at,seat_place) VALUES
         ('review','issue-review',1,1,-1), ('running','issue-running',2,1,-1),
         ('ready','issue-ready',3,1,-1);",
    )
    .await
    .unwrap();
    let mut rows = stored_rows(&db).await.unwrap();
    bootstrap(&mut rows, &facts, CAP);
    assert_eq!(seated(&rows, &facts), ["running", "review"]);
    plan_shown_move(
        &mut rows,
        &facts,
        CAP,
        "ready",
        ShownTarget::Position(1),
        true,
    )
    .unwrap();
    let committed = update_seats(&mut rows, &facts, CAP);
    write_rows(
        &db,
        rows,
        Vec::new(),
        HashMap::new(),
        facts.clone(),
        super::super::placement::demand::Effects::default(),
        None,
        2,
    )
    .await
    .unwrap();
    drop(db);

    let db = LocalDb::open_migrated_for_test(&path).await.unwrap();
    let mut reopened = stored_rows(&db).await.unwrap();
    assert!(reopened.iter().all(|row| row.seat_place >= 0));
    bootstrap(&mut reopened, &facts, CAP);
    assert_eq!(decide(&reopened, &facts, CAP).items, committed.items);
    assert_eq!(seated(&reopened, &facts), ["ready", "running"]);
    assert!(
        !reopened
            .iter()
            .find(|row| row.execution_id == "review")
            .unwrap()
            .move_intent
    );
}
#[tokio::test]
async fn queue_measurements_record_loss_and_wake_once() {
    let db = cairn_core_base::storage::migrated_test_db("queue-measurements.db").await;
    let mut facts = facts(&[
        ("review", Some("thread"), Dormant),
        ("running", Some("thread"), Active),
        ("moved", Some("thread"), Wanting),
    ]);
    facts.get_mut("review").unwrap().external_wait = Some("review");
    let mut rows = joined(&facts);
    let before = update_seats(&mut rows, &facts, CAP);
    for now in [10, 11] {
        write_rows(
            &db,
            rows.clone(),
            Vec::new(),
            HashMap::new(),
            facts.clone(),
            super::super::placement::demand::Effects::default(),
            Some(DecisionStamp {
                runner_id: "test".into(),
                cause: "settle",
                state: before.clone(),
                moved: None,
            }),
            now,
        )
        .await
        .unwrap();
    }
    plan_shown_move(
        &mut rows,
        &facts,
        CAP,
        "moved",
        ShownTarget::Position(1),
        true,
    )
    .unwrap();
    let moved = update_seats(&mut rows, &facts, CAP);
    assert!(moved.runs("moved") && !moved.runs("review"));
    write_rows(
        &db,
        rows.clone(),
        Vec::new(),
        HashMap::new(),
        facts.clone(),
        super::super::placement::demand::Effects::default(),
        Some(DecisionStamp {
            runner_id: "test".into(),
            cause: "move",
            state: moved,
            moved: Some("moved".into()),
        }),
        12,
    )
    .await
    .unwrap();
    let victim = db
        .query_opt_text(
            "SELECT execution_id FROM queue_seat_losses WHERE old_group='external'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(victim.as_deref(), Some("review"));
    let latest_pressure = db.query_opt_i64(
        "SELECT seated_external FROM queue_thread_pressure WHERE thread_id='thread' ORDER BY seq DESC LIMIT 1", (),
    ).await.unwrap();
    assert_eq!(latest_pressure, Some(0));

    let review = facts.get_mut("review").unwrap();
    review.external_wait = None;
    review.activity = Wanting;
    for now in [13, 14] {
        let state = update_seats(&mut rows, &facts, CAP);
        write_rows(
            &db,
            rows.clone(),
            Vec::new(),
            HashMap::new(),
            facts.clone(),
            super::super::placement::demand::Effects::default(),
            Some(DecisionStamp {
                runner_id: "test".into(),
                cause: "settle",
                state,
                moved: None,
            }),
            now,
        )
        .await
        .unwrap();
    }
    let cohort = db.query_opt_i64(
        "SELECT count(*) FROM queue_unseated_wakes WHERE ready_at=13 AND seated_at IS NULL AND closed_at IS NULL", (),
    ).await.unwrap();
    assert_eq!(cohort, Some(1));
}

/// One decision through the real writer, stamped as a settle or a move is.
async fn journal(
    db: &LocalDb,
    rows: &mut [StoredRow],
    facts: &HashMap<String, ExecutionFact>,
    cause: &'static str,
    moved: Option<&str>,
    now: i64,
) -> QueueState {
    let state = update_seats(rows, facts, CAP);
    write_rows(
        db,
        rows.to_vec(),
        Vec::new(),
        HashMap::new(),
        facts.clone(),
        super::super::placement::demand::Effects::default(),
        Some(DecisionStamp {
            runner_id: "test".into(),
            cause,
            state: state.clone(),
            moved: moved.map(str::to_owned),
        }),
        now,
    )
    .await
    .unwrap();
    state
}

async fn count(db: &LocalDb, sql: &str) -> i64 {
    db.query_opt_i64(sql, ()).await.unwrap().unwrap_or(0)
}

/// Seat numbers follow activity, so a seated entry flipping between running
/// and idle renumbers the seats on every pass; that alone journals nothing.
/// A seated entry starting to wait on someone changes its thread's pressure:
/// one decision, one pressure row for that thread. What it waits on changing
/// is not journaled again.
#[tokio::test]
async fn only_seat_membership_and_waiter_counts_journal_a_decision() {
    let db = cairn_core_base::storage::migrated_test_db("queue-journal.db").await;
    let mut facts = facts(&[
        ("a", Some("ta"), Active),
        ("b", Some("tb"), Dormant),
        ("c", Some("tc"), Wanting),
    ]);
    let mut rows = joined(&facts);
    journal(&db, &mut rows, &facts, "settle", None, 10).await;
    let decisions = "SELECT count(*) FROM queue_decisions";
    let pressure = "SELECT count(*) FROM queue_thread_pressure";
    assert_eq!(count(&db, decisions).await, 1);
    assert_eq!(
        count(&db, pressure).await,
        3,
        "the first decision records every known thread"
    );
    let place = |rows: &[StoredRow], id: &str| {
        rows.iter()
            .find(|row| row.execution_id == id)
            .unwrap()
            .seat_place
    };
    assert_eq!((place(&rows, "a"), place(&rows, "b")), (1, 2));

    facts.get_mut("a").unwrap().activity = Dormant;
    facts.get_mut("b").unwrap().activity = Active;
    journal(&db, &mut rows, &facts, "settle", None, 11).await;
    assert_eq!(
        (place(&rows, "a"), place(&rows, "b")),
        (2, 1),
        "the seats were renumbered"
    );
    assert_eq!(
        count(&db, decisions).await,
        1,
        "a renumbering is no decision"
    );

    facts.get_mut("a").unwrap().external_wait = Some("review");
    journal(&db, &mut rows, &facts, "settle", None, 12).await;
    assert_eq!(count(&db, decisions).await, 2);
    assert_eq!(count(&db, pressure).await, 4, "only thread ta changed");
    assert_eq!(
        count(
            &db,
            "SELECT seated_external FROM queue_thread_pressure WHERE thread_id='ta' ORDER BY seq DESC LIMIT 1"
        )
        .await,
        1
    );

    facts.get_mut("a").unwrap().external_wait = Some("thread");
    journal(&db, &mut rows, &facts, "settle", None, 13).await;
    assert_eq!(count(&db, decisions).await, 2);
}

/// A stop's evidence is its losing decision's. The mover's own entry moved
/// below the line is a self-demotion, even with a waiter seated. A claim into
/// an all-working line leaves no waiter seated, so it stays uncounted when a
/// seated entry starts waiting before the displaced turn reaches its boundary.
#[tokio::test]
async fn a_stop_takes_its_cause_and_waiters_from_the_losing_decision() {
    let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
    let db = orch.db.local.clone();
    let mut facts = facts(&[
        ("waiter", Some("t"), Dormant),
        ("self", Some("t"), Active),
        ("ready", Some("t"), Wanting),
    ]);
    facts.get_mut("waiter").unwrap().external_wait = Some("review");
    let mut rows = joined(&facts);
    journal(&db, &mut rows, &facts, "settle", None, 10).await;
    // Dropped below the shown seats, it gives its own seat up.
    plan_shown_move(
        &mut rows,
        &facts,
        CAP,
        "self",
        ShownTarget::Position(3),
        true,
    )
    .unwrap();
    let demoted = journal(&db, &mut rows, &facts, "move", Some("self"), 11).await;
    assert!(demoted.runs("waiter") && demoted.runs("ready") && !demoted.runs("self"));
    let stop = verified_stop(&orch, "self").await.unwrap().unwrap();
    assert_eq!((stop.cause.as_str(), stop.waiters), ("self_demotion", 1));

    let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
    let db = orch.db.local.clone();
    let mut facts = super::testing::facts(&[
        ("one", Some("t"), Active),
        ("two", Some("t"), Active),
        ("claim", Some("t"), Wanting),
    ]);
    let mut rows = joined(&facts);
    journal(&db, &mut rows, &facts, "settle", None, 10).await;
    plan_shown_move(
        &mut rows,
        &facts,
        CAP,
        "claim",
        ShownTarget::Position(1),
        true,
    )
    .unwrap();
    let claimed = journal(&db, &mut rows, &facts, "move", Some("claim"), 11).await;
    assert!(claimed.runs("claim") && claimed.runs("one") && !claimed.runs("two"));
    let one = facts.get_mut("one").unwrap();
    one.activity = Dormant;
    one.external_wait = Some("review");
    let later = journal(&db, &mut rows, &facts, "settle", None, 12).await;
    assert!(later.runs("one"), "the new waiter keeps its seat");
    let stop = verified_stop(&orch, "two").await.unwrap().unwrap();
    assert_eq!(
        (stop.cause.as_str(), stop.waiters),
        ("seat_displacement", 0)
    );
}

/// Passes up to the sweeper's stall threshold apart extend one coverage
/// interval; a longer gap is an outage and starts another.
#[tokio::test]
async fn coverage_spans_gaps_up_to_the_stall_threshold() {
    let db = cairn_core_base::storage::migrated_test_db("queue-coverage.db").await;
    let stall = super::super::gates::pulse::STALL_AFTER_S;
    let resumed = 1_060 + 2 * stall + 1;
    for now in [1_000, 1_060, 1_060 + stall, resumed] {
        observe_coverage(&db, "r".into(), now).await.unwrap();
    }
    let spans = db
        .query_all(
            "SELECT started_at, observed_through FROM queue_coverage ORDER BY started_at",
            (),
            |row| Ok((row.i64(0)?, row.i64(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(spans, [(1_000, 1_060 + stall), (resumed, resumed)]);
}

#[test]
fn an_own_slice_can_trade_only_the_seats_it_releases() {
    let facts = facts(&[
        ("own-top", Some("own"), Active),
        ("foreign-waiter", Some("foreign"), Dormant),
        ("own-up", Some("own"), Wanting),
        ("foreign-runner", Some("foreign"), Active),
    ]);
    let actor = super::super::placement::protection::Actor {
        project_id: Some("project".into()),
        thread_id: Some("own".into()),
        provenance: serde_json::json!({}),
    };
    for trade in [true, false] {
        let mut rows = joined(&facts);
        rows[0].seat_place = i64::from(trade);
        rows[1].seat_place = 2;
        rows[3].seat_place = i64::from(!trade);
        let before = decide(&rows, &facts, CAP);
        // Where `own-top` shows: first when it holds the seat, behind both
        // foreign seats when it does not.
        let target = shown_ids(&shown(&rows, &facts, CAP))
            .iter()
            .position(|id| *id == "own-top")
            .unwrap()
            + 1;
        assert_eq!(target, if trade { 1 } else { 3 });
        let owns = actor_owns(&actor, &facts);
        let goal = SliceGoal::Position(target);
        if trade {
            // Taking `own-top`'s seat is refused unless the move says so, and
            // the refusal names the entry the trial found would pay.
            let mut untouched = rows.clone();
            let refused = plan_slice_move(
                &mut untouched,
                &facts,
                CAP,
                &owns,
                "own-up",
                &goal,
                true,
                false,
            )
            .unwrap();
            let SliceOutcome::WouldTakeSeat {
                holders, positions, ..
            } = refused
            else {
                panic!("{refused:?}")
            };
            assert_eq!(holders.len(), 1);
            assert_eq!(holders[0].execution_id, "own-top");
            assert_eq!(positions.front(), Some(3), "own-up's own place");
            assert_eq!(untouched, rows);
        }
        assert_eq!(
            plan_slice_move(&mut rows, &facts, CAP, &owns, "own-up", &goal, false, true)
                .map(|outcome| outcome.planned().map(|plan| plan.place)),
            Ok(Some(target))
        );
        let after = update_seats(&mut rows, &facts, CAP);
        assert_eq!(after.runs("own-up"), trade);
        assert!(!after.runs("own-top"));
        assert!(!rows[0].move_intent);
        for id in ["foreign-waiter", "foreign-runner"] {
            let old = before.item(id).unwrap();
            let new = after.item(id).unwrap();
            assert_eq!((new.rank, new.runs), (old.rank, old.runs));
        }
    }
}

/// The front is where a seat-free move lands, not the number it aims at.
/// Stored ranks interleave with the seats here: `wait` is stored ahead of the
/// thread's seated `run` but shows behind it, so a move aimed at `run`'s
/// position 2 lands back at 3. The front is 3, never `run`'s seat. The front
/// is per entry: every slot ahead of `next` unseats `run`, so `next`'s front is
/// its own place and a front move leaves it there.
#[test]
fn the_front_is_where_a_seat_free_move_lands() {
    let facts = facts(&[
        ("foreign", Some("foreign"), Active),
        ("wait", Some("own"), Wanting),
        ("run", Some("own"), Active),
        ("next", Some("own"), Wanting),
    ]);
    let mut rows = joined(&facts);
    rows[0].seat_place = 1;
    rows[2].seat_place = 2;
    assert_eq!(
        shown_ids(&shown(&rows, &facts, CAP)),
        ["foreign", "run", "wait", "next"]
    );
    let positions = slice_positions(&rows, &facts, CAP, "wait").unwrap();
    assert_eq!(positions.front(), Some(3), "{positions:?}");
    let actor = super::super::placement::protection::Actor {
        project_id: Some("project".into()),
        thread_id: Some("own".into()),
        provenance: serde_json::json!({}),
    };
    let owns = actor_owns(&actor, &facts);
    let mut same = rows.clone();
    assert_eq!(
        plan_slice_move(
            &mut same,
            &facts,
            CAP,
            &owns,
            "wait",
            &SliceGoal::Front,
            false,
            false
        ),
        Ok(SliceOutcome::AlreadyFront { position: 3 })
    );
    assert_eq!(same, rows);
    let from_back = slice_positions(&rows, &facts, CAP, "next").unwrap();
    assert_eq!(from_back.front(), Some(4), "{from_back:?}");
    assert!(
        from_back
            .seat_taking
            .iter()
            .all(|taking| taking.holders[0].execution_id == "run"),
        "{from_back:?}"
    );
    let mut stays = rows.clone();
    assert_eq!(
        plan_slice_move(
            &mut stays,
            &facts,
            CAP,
            &owns,
            "next",
            &SliceGoal::Front,
            false,
            false,
        ),
        Ok(SliceOutcome::AlreadyFront { position: 4 })
    );
    assert_eq!(stays, rows);
}

/// A thread's number names a shown place on its own-slice path too, never a
/// stored slot. `own-run` is stored third but shows first, ahead of both
/// seated waiters; stored slot 2 is the thread's own `own-wait`, which shows
/// third. Each number is read where the list shows it.
#[test]
fn an_own_slice_move_reads_its_position_in_the_shown_list() {
    const SEATS: usize = 3;
    let facts = facts(&[
        ("foreign-wait", Some("foreign"), Dormant),
        ("own-wait", Some("own"), Dormant),
        ("own-run", Some("own"), Active),
        ("foreign-next", Some("foreign"), Wanting),
        ("own-next", Some("own"), Wanting),
    ]);
    let actor = super::super::placement::protection::Actor {
        project_id: Some("project".into()),
        thread_id: Some("own".into()),
        provenance: serde_json::json!({}),
    };
    let start = seated_rows(&facts, SEATS);
    let start_state = shown(&start, &facts, SEATS);
    assert_eq!(
        shown_ids(&start_state),
        [
            "own-run",
            "foreign-wait",
            "own-wait",
            "foreign-next",
            "own-next"
        ]
    );
    assert_eq!(start_state.item("own-run").unwrap().rank, Some(3));
    // 1 is where it already shows. 2 and 4 show foreign entries, so they are
    // not own-slice moves, though stored slot 2 is the thread's own. 3 shows
    // `own-wait`, but no own slot shows `own-run` nearer than where it is. 5
    // shows `own-next`, whose slot puts it there.
    let owns = actor_owns(&actor, &facts);
    for (position, expected) in [
        (1, Some(1)),
        (2, None),
        (3, Some(1)),
        (4, None),
        (5, Some(5)),
    ] {
        let mut rows = start.clone();
        let place = plan_slice_move(
            &mut rows,
            &facts,
            SEATS,
            &owns,
            "own-run",
            &SliceGoal::Position(position),
            false,
            false,
        )
        .unwrap()
        .planned()
        .map(|plan| plan.place);
        assert_eq!(place, expected, "position {position}");
        let after = update_seats(&mut rows, &facts, SEATS);
        match place {
            Some(place) => assert_eq!(
                shown_ids(&after).iter().position(|id| *id == "own-run"),
                Some(place - 1),
                "position {position}: the reply's place is where it shows"
            ),
            None => assert_eq!(order(&rows), order(&start), "position {position}"),
        }
        for id in ["foreign-wait", "foreign-next"] {
            let old = start_state.item(id).unwrap();
            let new = after.item(id).unwrap();
            assert_eq!(
                (new.rank, new.runs),
                (old.rank, old.runs),
                "{id} at {position}"
            );
        }
    }
    // The free positions are 1, 3 and 5. A position that is not free aims at
    // the nearest free one when retargeted, the earlier on a tie.
    assert_eq!(
        start_state.free_positions(|item| item.thread_id.as_deref() == Some("own")),
        [1, 3, 5]
    );
    for (position, target) in [(2, 1), (4, 3), (9, 5)] {
        let mut rows = start.clone();
        let plan = plan_slice_move(
            &mut rows,
            &facts,
            SEATS,
            &owns,
            "own-run",
            &SliceGoal::Position(position),
            true,
            false,
        )
        .unwrap()
        .planned()
        .unwrap();
        assert_eq!(plan.target, target, "position {position}");
    }
}

#[test]
fn a_move_clamps_to_the_list() {
    let facts = facts(&[
        ("a", None, Wanting),
        ("b", None, Wanting),
        ("c", None, Wanting),
    ]);
    let mut rows = joined(&facts);
    let to = |rows: &mut Vec<StoredRow>, id: &str, position: usize| {
        plan_shown_move(
            rows,
            &facts,
            CAP,
            id,
            ShownTarget::Position(position),
            false,
        )
    };
    assert_eq!(to(&mut rows, "a", 99), Ok(3));
    assert_eq!(order(&rows), ["b", "c", "a"]);
    assert!(to(&mut rows, "a", 0).is_err(), "positions are one-based");
    assert_eq!(to(&mut rows, "a", 1), Ok(1));
    assert_eq!(order(&rows), ["a", "b", "c"]);
    assert!(to(&mut rows, "missing", 1).is_err());
}
/// The stored-status migration's backfill statements.
fn backfill_sql() -> &'static str {
    let migration = cairn_db::storage::TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == "job_stored_status")
        .expect("the stored-status migration is registered");
    let sql = migration.sql();
    &sql[sql
        .find("UPDATE jobs SET head_turn")
        .expect("the migration carries its backfill")..]
}
/// One execution with a single job in one shape, and what it is doing.
struct Case {
    id: &'static str,
    status: &'static str,
    turn: Option<&'static str>,
    wait: Option<&'static str>,
    hold: Option<&'static str>,
    attempt: Option<&'static str>,
    request: Option<&'static str>,
    /// A claimed `dependency_unblock` marker heads the job, over a yielded
    /// anchor, with this SQL `end_reason`.
    marker: Option<&'static str>,
    expected: &'static str,
}
const fn case(id: &'static str, status: &'static str, expected: &'static str) -> Case {
    Case {
        id,
        status,
        turn: None,
        wait: None,
        hold: None,
        attempt: None,
        request: None,
        marker: None,
        expected,
    }
}
/// Every arm of the rule, each on and off, including the closed-job arms the
/// read-time rule never had a test for.
fn cases() -> Vec<Case> {
    vec![
        Case {
            turn: Some("running"),
            ..case("turn-running", "running", "active")
        },
        Case {
            turn: Some("pending"),
            ..case("turn-due", "pending", "active")
        },
        case("between-turns", "running", "active"),
        case("pending-no-turn", "pending", "dormant"),
        Case {
            turn: Some("yielded"),
            wait: Some("checks"),
            ..case("waits-on-check", "running", "active")
        },
        Case {
            turn: Some("yielded"),
            wait: Some("duration"),
            ..case("waits-on-timer", "running", "active")
        },
        Case {
            turn: Some("yielded"),
            wait: Some("operator_request"),
            ..case("asks-operator", "running", "dormant")
        },
        Case {
            turn: Some("yielded"),
            wait: Some("checks"),
            ..case("closed-waits", "complete", "dormant")
        },
        Case {
            turn: Some("yielded"),
            ..case("question", "running", "dormant")
        },
        Case {
            turn: Some("interrupted"),
            ..case("crashed", "running", "dormant")
        },
        Case {
            turn: Some("running"),
            ..case("idle-job", "idle", "dormant")
        },
        Case {
            turn: Some("yielded"),
            hold: Some("queue"),
            ..case("held", "pending", "wanting")
        },
        Case {
            turn: Some("complete"),
            hold: Some("queue"),
            ..case("closed-held", "complete", "wanting")
        },
        Case {
            turn: Some("yielded"),
            hold: Some("rate_limit_event"),
            ..case("limit-reset", "running", "active")
        },
        Case {
            turn: Some("yielded"),
            hold: Some("rate_limit_event"),
            ..case("closed-limit", "complete", "dormant")
        },
        Case {
            turn: Some("yielded"),
            hold: Some("unknown"),
            ..case("limit-unknown", "running", "active")
        },
        Case {
            turn: Some("complete"),
            attempt: Some("claimed"),
            ..case("closed-attempt", "complete", "active")
        },
        Case {
            turn: Some("complete"),
            attempt: Some("completed"),
            ..case("attempt-done", "complete", "dormant")
        },
        Case {
            turn: Some("complete"),
            request: Some("queued"),
            ..case("closed-request", "complete", "active")
        },
        Case {
            turn: Some("complete"),
            request: Some("recorded"),
            ..case("request-done", "complete", "dormant")
        },
        // A parent parked on blocking tasks whose last task settled: its
        // job's head is the claimed `dependency_unblock` marker. Its resume
        // is a turn due until it launches; once a launch is refused the
        // marker says so and pins no seat.
        Case {
            marker: Some("NULL"),
            ..case("unblock-owed", "running", "active")
        },
        Case {
            marker: Some("'launch_refused'"),
            ..case("unblock-refused", "running", "dormant")
        },
        Case {
            marker: Some("NULL"),
            ..case("unblock-closed", "complete", "dormant")
        },
    ]
}
/// Seed every case's rows with raw inserts, as an older database holds them,
/// leaving each job's stored activity at its default.
async fn seed_cases(db: &LocalDb, cases: &[Case]) {
    seed_project(db).await;
    for (n, c) in cases.iter().enumerate() {
        let (id, job) = (c.id, format!("j-{}", c.id));
        seed_execution(db, n, id).await;
        seed_job(db, id, &job, c.status).await;
        if let Some(state) = c.turn {
            db.execute_script(format!(
                "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
                   VALUES('t-{id}','s-{job}','r-{job}','{job}',1,'{state}','initial',1,1);
                 UPDATE jobs SET current_turn_id='t-{id}' WHERE id='{job}';"
            ))
            .await
            .unwrap();
        }
        if let Some(end_reason) = c.marker {
            db.execute_script(format!(
                "INSERT INTO turns(id,session_id,job_id,sequence,state,yield_reason,start_reason,created_at,updated_at)
                   VALUES('a-{id}','s-{job}','{job}',1,'yielded','dependency_wait','initial',1,1);
                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,predecessor_id,state,start_reason,end_reason,created_at,updated_at)
                   VALUES('t-{id}','s-{job}',NULL,'{job}',2,'a-{id}','complete','dependency_unblock',{end_reason},1,1);
                 UPDATE jobs SET current_turn_id='t-{id}' WHERE id='{job}';"
            ))
            .await
            .unwrap();
        }
        if let Some(kind) = c.wait {
            db.execute_script(format!(
                "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind)
                   VALUES('w-{id}','{job}','r-{job}','s-{job}','t-{id}','call','{{\"kind\":\"{kind}\"}}','pending',1,'{kind}');"
            ))
            .await
            .unwrap();
        }
        if let Some(source) = c.hold {
            let reset = if source == "rate_limit_event" {
                "99"
            } else {
                "NULL"
            };
            db.execute_script(format!(
                "INSERT INTO provider_limit_holds(id,job_id,run_id,turn_id,backend,boundary_source,retry_not_before,created_at,updated_at)
                   VALUES('h-{id}','{job}','r-{job}','t-{id}','claude','{source}',{reset},1,1);"
            ))
            .await
            .unwrap();
        }
        if let Some(state) = c.attempt {
            db.execute_script(format!(
                "INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
                   VALUES('a-{id}','{job}','{state}',1,1);
                 UPDATE jobs SET turn_end_check_attempt_id='a-{id}' WHERE id='{job}';"
            ))
            .await
            .unwrap();
        }
        if let Some(state) = c.request {
            db.execute_script(format!(
                "INSERT INTO check_requests(id,project_id,suite,consumer,requester_ref,requester_job_id,priority,state,accepted_at_ms,state_since_ms,updated_ms)
                   VALUES('cr-{id}','p','rust','requested','node','{job}','review_check','{state}',1,1,1);"
            ))
            .await
            .unwrap();
        }
    }
}
/// Every shape an existing database can hold: the migration's backfill gives
/// each job its facts from its source rows, and the queue's `CASE` over those
/// facts reads what the read-time rule derived, through the partial index.
#[tokio::test(flavor = "current_thread")]
async fn the_stored_facts_read_as_the_read_time_rule_derived() {
    let db = cairn_core_base::storage::migrated_test_db("run-queue-backfill.db").await;
    let cases = cases();
    seed_cases(&db, &cases).await;
    db.execute_script(backfill_sql()).await.unwrap();
    for c in &cases {
        assert_activity(&db, c.id, c.expected, c.id).await;
    }
}
/// The read names the index's predicate verbatim, so the planner uses it.
#[test]
fn the_partial_index_is_the_queues_predicate() {
    let migration = cairn_db::storage::TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == "job_stored_status")
        .unwrap();
    assert!(migration.sql().contains(&format!(
        "CREATE INDEX idx_jobs_queue_activity ON jobs(execution_id) WHERE {};",
        cairn_db::stored_status::jobs::QUEUE_LISTED_SQL
    )));
}
/// Execution `e{n}` with job `j{n}` in `status`, its session and run, and a
/// current turn `t{n}` in `turn`, each job's activity settled.
pub(crate) async fn seed_turn_job(db: &LocalDb, n: usize, status: &str, turn: &str) {
    let (execution, job) = (format!("e{n}"), format!("j{n}"));
    seed_execution(db, n, &execution).await;
    seed_job(db, &execution, &job, status).await;
    db.execute_script(format!(
        "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
           VALUES('t{n}','s-{job}','r-{job}','{job}',1,'{turn}','initial',1,1);
         UPDATE jobs SET current_turn_id='t{n}' WHERE id='{job}';"
    ))
    .await
    .unwrap();
    seed_stored_status(db).await;
}
/// The run reaper: a host restart yields a running turn that holds a `run`
/// call open (its inline wait keeps it active), and an in-session reap
/// interrupts one and cancels that wait (dormant).
#[tokio::test(flavor = "current_thread")]
async fn the_reapers_settlements_store_the_activity_they_leave() {
    use cairn_session::runs::queries::{settle_stranded_turns, StaleRunSettlement};
    let db = cairn_core_base::storage::migrated_test_db("run-queue-reaper.db").await;
    seed_project(&db).await;
    for n in [1, 2] {
        seed_turn_job(&db, n, "running", "running").await;
        db.execute_script(format!(
            "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind,hold)
               VALUES('w{n}','j{n}','r-j{n}','s-j{n}','t{n}','call','{{\"kind\":\"checks\"}}','pending',1,'checks','inline');"
        ))
        .await
        .unwrap();
        seed_stored_status(&db).await;
        assert_activity(&db, &format!("e{n}"), "active", "seeding").await;
    }
    for (n, settlement, expected) in [
        (1, StaleRunSettlement::HostRestart, "active"),
        (2, StaleRunSettlement::Reaped, "dormant"),
    ] {
        let run = format!("r-j{n}");
        db.write(move |conn| {
            let run = run.clone();
            Box::pin(async move { settle_stranded_turns(conn, &run, settlement, 50).await })
        })
        .await
        .unwrap();
        assert_activity(&db, &format!("e{n}"), expected, &format!("{settlement:?}")).await;
    }
}
/// A failed write leaves the stored facts as they were: each setter runs in
/// its writer's transaction, so it rolls back with it.
#[tokio::test(flavor = "current_thread")]
async fn a_rolled_back_write_leaves_the_stored_activity_unchanged() {
    let db = cairn_core_base::storage::migrated_test_db("run-queue-rollback.db").await;
    seed_project(&db).await;
    seed_execution(&db, 1, "e").await;
    seed_job(&db, "e", "j", "pending").await;
    seed_stored_status(&db).await;
    assert_eq!(stored(&db, "e").await, "dormant");
    let failed = db
        .write(|conn| {
            Box::pin(async move {
                cairn_workflow::advancement::recompute::write_job_status(
                    conn,
                    "j",
                    &crate::models::JobStatus::Pending,
                    &crate::models::JobStatus::Running,
                )
                .await?;
                conn.execute("INSERT INTO no_such_table VALUES (1)", ())
                    .await?;
                Ok(())
            })
        })
        .await;
    assert!(failed.is_err());
    assert_eq!(stored(&db, "e").await, "dormant");
    assert_eq!(oracle(&db, "e").await, "dormant");
}
/// Counts are deltas with no reconciler, so each writer must move them only
/// by what its own write changed: a repeated settle, a cancel after
/// resolution, and a wait that never transferred move nothing. Deleting an
/// issue's jobs takes their facts with them and leaves every other job's
/// facts exact; that is the one production path that deletes the runs,
/// sessions and turns waits and holds cascade from (the `source_structure`
/// scan holds that).
#[tokio::test(flavor = "current_thread")]
async fn counts_survive_double_settles_cancels_after_resolution_and_job_deletion() {
    use crate::runs::durable_suspend;
    let db = cairn_core_base::storage::migrated_test_db("run-queue-counts.db").await;
    seed_project(&db).await;
    for n in [1, 2] {
        seed_turn_job(&db, n, "running", "yielded").await;
        db.execute_script(format!(
            "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind)
               VALUES('w{n}','j{n}','r-j{n}','s-j{n}','t{n}','call','{{\"kind\":\"checks\"}}','pending',1,'checks');
             INSERT INTO provider_limit_holds(id,job_id,run_id,turn_id,backend,boundary_source,kind,created_at,updated_at)
               VALUES('h{n}','j{n}','r-j{n}','t{n}','claude','queue','resume',1,1);
             INSERT INTO check_requests(id,project_id,suite,consumer,requester_ref,requester_job_id,priority,state,accepted_at_ms,state_since_ms,updated_ms)
               VALUES('cr{n}','p','rust','requested','node','j{n}','review_check','queued',1,1,1);"
        ))
        .await
        .unwrap();
    }
    seed_stored_status(&db).await;
    assert_activity(&db, "e1", "active", "seeding").await;

    let wait_write = |which: u8| {
        let db = &db;
        async move {
            db.write(move |conn| {
                Box::pin(async move {
                    match which {
                        0 => durable_suspend::relinquish_to_inner_wait(conn, "r-j1", "call")
                            .await
                            .map(drop),
                        1 => durable_suspend::reclaim_from_inner_wait(conn, "r-j1", "call")
                            .await
                            .map(drop),
                        _ => durable_suspend::cancel_run_waits_conn(conn, "r-j1", "test", 5).await,
                    }
                })
            })
            .await
            .unwrap();
        }
    };
    for (step, which) in [
        ("transfer", 0),
        ("transfer again", 0),
        ("reclaim", 1),
        ("reclaim again", 1),
        ("cancel", 2),
        ("cancel again", 2),
        ("reclaim after cancel", 1),
        ("transfer after cancel", 0),
    ] {
        wait_write(which).await;
        assert_job_facts(&db, "e1", step).await;
    }
    for step in ["cancel holds", "cancel holds again"] {
        crate::orchestrator::wakes::cancel_provider_limit_holds_for_job(&db, "j1")
            .await
            .unwrap();
        assert_job_facts(&db, "e1", step).await;
    }

    db.write(|conn| {
        Box::pin(async move {
            cairn_core_base::jobs::cleanup::delete_owned_jobs(
                conn,
                cairn_core_base::jobs::cleanup::JobOwner::Issue,
                "i-e2",
            )
            .await
        })
    })
    .await
    .unwrap();
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM jobs WHERE id = 'j2'", ())
            .await
            .unwrap(),
        Some(0)
    );
    assert_activity(&db, "e2", "dormant", "deleting the issue's jobs").await;
    // e1 keeps its open check request, so it stays active.
    assert_activity(&db, "e1", "active", "another issue's jobs deleted").await;
}

/// A parent that an earlier build held behind the queue the moment its last
/// task settled (a queue resume hold resting on its `dependency_unblock`
/// marker) keeps the seat its place gives it, so the next settle releases its
/// held resume ahead of wanting work below it; it never reads as queued.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settle_seats_a_parent_held_behind_the_queue_on_its_unblock_marker() {
    let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
    orch.update_settings(crate::models::UpdateSettings {
        max_concurrent_executions: Some(1),
        ..Default::default()
    })
    .unwrap();
    let db = orch.db.local.clone();
    seed_project(&db).await;
    // `parent` holds the one seat by its place; `due` wants one below it.
    for (n, id, job_status, turn_state) in [
        (1, "parent", "running", "yielded"),
        (2, "due", "pending", "complete"),
    ] {
        db.execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i-{id}','p',{n},'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('{id}','recipe-default','i-{id}','p','running',{n},1);
             INSERT INTO jobs(id,execution_id,project_id,status,created_at,updated_at)
               VALUES('j-{id}','{id}','p','{job_status}',1,1);
             INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t-{id}','s-{id}','j-{id}',1,'{turn_state}','initial',1,1);
             UPDATE jobs SET current_turn_id='t-{id}' WHERE id='j-{id}';"
        ))
        .await
        .unwrap();
    }
    db.execute_script(
        "INSERT INTO turns(id,session_id,run_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at)
           VALUES('marker','s-parent',NULL,'j-parent',2,'t-parent','complete','dependency_unblock',2,2);
         UPDATE jobs SET current_turn_id='marker' WHERE id='j-parent';
         INSERT INTO provider_limit_holds(id,job_id,turn_id,backend,boundary_source,kind,created_at,updated_at)
           VALUES('h-due','j-due','t-due','claude','queue','launch',1,1),
                 ('h-parent','j-parent','marker','claude','queue','resume',2,2);",
    )
    .await
    .unwrap();
    seed_stored_status(&db).await;

    let state = settle(&orch).await.unwrap();
    let parent = state.item("parent").unwrap();
    assert_eq!(parent.activity, Activity::Active);
    assert!(parent.runs, "the owed resume holds its seat");
    assert_eq!(recorded_state(parent), None, "never reads as queued");
    assert!(!state.runs("due"), "nothing else takes the full cap");
    assert_eq!(
        db.query_opt_text("SELECT queue_state FROM executions WHERE id = 'parent'", ())
            .await
            .unwrap(),
        None
    );
}

/// Tenet 1521 on the shape a delivery builder rests in between turns: its PR
/// open, its last turn complete, nothing pending, its job Idle. The queue reads
/// it Dormant, waiting on review, and it keeps the seat it holds: work queued
/// below it does not take it, a restart's settle reproduces it, and the
/// review's wake is admitted on it while the queued work stays queued.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clean_idle_delivery_builder_is_a_dormant_incumbent_waiting_on_review() {
    use crate::runs::queries::restart_resume_tests::{
        host, reboot, reconcile, seed_idle_delivery_builder, seed_node_job, seed_turn, status,
    };
    let one_seat = |orch: &crate::orchestrator::Orchestrator| {
        orch.update_settings(crate::models::UpdateSettings {
            max_concurrent_executions: Some(1),
            ..Default::default()
        })
        .unwrap();
    };
    let (orch, db, prompts, _backend) = host("queue-idle-delivery").await;
    seed_idle_delivery_builder(&db, "jd", 1).await;
    seed_stored_status(&db).await;
    assert_activity(&db, "exec-jd", "dormant", "seeding").await;
    one_seat(&orch);
    settle(&orch).await.unwrap();
    assert_a_seated_review_waiter(&orch, "exec-jd", "at rest").await;

    // Another issue's launch is held behind the queue, wanting a seat.
    seed_node_job(&db, "jq", 2, "active").await;
    seed_turn(
        &db,
        "turn-jq",
        "jq",
        Some("r-jq"),
        1,
        "complete",
        "initial",
        None,
    )
    .await;
    db.execute_script(
        "UPDATE jobs SET status = 'pending' WHERE id = 'jq';
         UPDATE runs SET status = 'exited' WHERE job_id = 'jq';
         INSERT INTO provider_limit_holds(id,job_id,turn_id,backend,boundary_source,kind,created_at,updated_at)
           VALUES('h-jq','jq','turn-jq','claude','queue','launch',1,1);",
    )
    .await
    .unwrap();
    seed_stored_status(&db).await;
    assert_activity(&db, "exec-jq", "wanting", "queueing").await;
    let state = settle(&orch).await.unwrap();
    assert!(!state.runs("exec-jq"), "{state:?}");
    assert_a_seated_review_waiter(&orch, "exec-jd", "with work queued below it").await;

    let (orch, _restarted) = reboot(&orch, prompts.clone());
    one_seat(&orch);
    reconcile(&orch).await;
    assert_eq!(status(&db, "jd").await, "idle");
    assert_activity(&db, "exec-jd", "dormant", "the restart").await;
    let state = settle(&orch).await.unwrap();
    assert!(!state.runs("exec-jq"), "{state:?}");
    assert_a_seated_review_waiter(&orch, "exec-jd", "after the restart").await;

    // The review's wake passes the launch gate every wake goes through: it is
    // admitted on the builder's own seat, and the queued work stays queued.
    admit(&orch, "jd").await;
    assert_eq!(
        crate::orchestrator::wakes::queue_job_refusal(&orch, &db, "jq")
            .await
            .unwrap()
            .as_deref(),
        Some("Queued 1")
    );
}

/// The launch seam every wake goes through: with the one seat taken by running
/// work, a dormant execution's launch is held as queued, unless it carries the
/// operator's own message, which runs the addressed agent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_launch_with_no_seat_is_held_unless_it_carries_the_operators_message() {
    let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
    orch.update_settings(crate::models::UpdateSettings {
        max_concurrent_executions: Some(1),
        ..Default::default()
    })
    .unwrap();
    let db = orch.db.local.clone();
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('p','w','P','p','/tmp/p',1,1);",
    )
    .await
    .unwrap();
    for (n, id, turn_state) in [(1, "busy", "running"), (2, "idle", "complete")] {
        db.execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i-{id}','p',{n},'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('{id}','recipe-default','i-{id}','p','running',{n},1);
             INSERT INTO jobs(id,execution_id,project_id,status,created_at,updated_at)
               VALUES('j-{id}','{id}','p','running',1,1);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('s-{id}','j-{id}','claude','native-{id}','open',1,1,1);
             INSERT INTO runs(id,job_id,session_id,status,created_at,updated_at)
               VALUES('r-{id}','j-{id}','s-{id}','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t-{id}','s-{id}','r-{id}','j-{id}',1,'{turn_state}','initial',1,1);
             UPDATE jobs SET current_turn_id='t-{id}' WHERE id='j-{id}';"
        ))
        .await
        .unwrap();
    }
    // Raw inserts are not writers: give the seeded rows their stored facts.
    seed_stored_status(&db).await;
    let refusal = crate::orchestrator::wakes::queue_job_refusal(&orch, &db, "j-idle")
        .await
        .unwrap();
    assert_eq!(refusal.as_deref(), Some("Queued 1"));
    assert_eq!(
        crate::orchestrator::wakes::queue_job_refusal(&orch, &db, "j-busy")
            .await
            .unwrap(),
        None,
        "the first entry holds the seat"
    );
    db.execute_script(
        "INSERT INTO queued_messages(id,job_id,content,delivery,created_at,kind)
           VALUES('m','j-idle','?','queue',2,'operator');",
    )
    .await
    .unwrap();
    assert_eq!(
        crate::orchestrator::wakes::queue_job_refusal(&orch, &db, "j-idle")
            .await
            .unwrap(),
        None,
        "the operator's own message runs the addressed agent"
    );
    let admitted: Vec<String> = db
        .query_all(
            "SELECT execution_id FROM run_queue WHERE admitted_at IS NOT NULL",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        admitted,
        ["busy"],
        "only the admitted launch records admission"
    );
}

/// The executions' jobs that hold the queue's displacement intent (an active
/// queue yield), sorted.
async fn displaced_jobs(db: &LocalDb) -> Vec<String> {
    let mut jobs = db
        .query_all(
            "SELECT job_id FROM provider_limit_holds
              WHERE state='active' AND kind='yield' AND boundary_source='queue'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    jobs.sort();
    jobs
}

/// A lowered cap displaces from the bottom: every running job of each
/// execution pushed below the line (a sub-agent task, which shares its
/// parent's execution, included) gets its boundary displacement intent, while
/// a turn serving the operator's own message, delivered before it started, is
/// spared even below the line. A settle repeated after that arms nothing new.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lowered_cap_displaces_from_the_bottom_and_spares_the_operators_turn() {
    let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
    orch.update_settings(crate::models::UpdateSettings {
        max_concurrent_executions: Some(3),
        ..Default::default()
    })
    .unwrap();
    let db = orch.db.local.clone();
    seed_project(&db).await;
    for (n, id) in [(1, "top"), (2, "addressed"), (3, "bottom")] {
        db.execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i-{id}','p',{n},'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('{id}','recipe-default','i-{id}','p','running',{n},1);
             INSERT INTO jobs(id,execution_id,project_id,status,created_at,updated_at)
               VALUES('j-{id}','{id}','p','running',1,1);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('s-{id}','j-{id}','claude','native-{id}','open',1,1,1);
             INSERT INTO runs(id,job_id,session_id,status,created_at,updated_at)
               VALUES('r-{id}','j-{id}','s-{id}','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at)
               VALUES('t0-{id}','s-{id}','r-{id}','j-{id}',1,'complete','initial',1,5,5);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at)
               VALUES('t-{id}','s-{id}','r-{id}','j-{id}',2,'t0-{id}','running','follow_up',7,7);
             UPDATE jobs SET current_turn_id='t-{id}' WHERE id='j-{id}';"
        ))
        .await
        .unwrap();
    }
    // `bottom` has a sub-agent task running under the same execution.
    db.execute_script(
        "INSERT INTO jobs(id,execution_id,parent_job_id,project_id,status,created_at,updated_at)
           VALUES('j-task','bottom','j-bottom','p','running',1,1);
         INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
           VALUES('s-task','j-task','claude','native-task','open',1,1,1);
         INSERT INTO runs(id,job_id,session_id,status,created_at,updated_at)
           VALUES('r-task','j-task','s-task','live',1,1);
         INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
           VALUES('t-task','s-task','r-task','j-task',1,'running','initial',7,7);
         UPDATE jobs SET current_turn_id='t-task' WHERE id='j-task';
         INSERT INTO queued_messages(id,job_id,content,delivery,created_at,delivered_at,kind)
           VALUES('m','j-addressed','?','queue',6,6,'operator');",
    )
    .await
    .unwrap();
    seed_stored_status(&db).await;

    let wide = settle(&orch).await.unwrap();
    assert!(["top", "addressed", "bottom"]
        .iter()
        .all(|id| wide.runs(id)));
    assert!(displaced_jobs(&db).await.is_empty());

    orch.update_settings(crate::models::UpdateSettings {
        max_concurrent_executions: Some(1),
        ..Default::default()
    })
    .unwrap();
    let narrow = settle(&orch).await.unwrap();
    assert!(narrow.runs("top"));
    assert!(!narrow.runs("addressed") && !narrow.runs("bottom"));
    assert_eq!(
        displaced_jobs(&db).await,
        ["j-bottom", "j-task"],
        "the bottom execution and its task stop; the operator's turn runs on"
    );
    settle(&orch).await.unwrap();
    assert_eq!(displaced_jobs(&db).await, ["j-bottom", "j-task"]);
}

/// The facts read as it stood before cairn/7718: every live execution on the
/// runner, unbounded by the list or by status. The oracle for the bounded read.
const UNBOUNDED_LIVE_EXECUTIONS_SQL: &str = concat!(
    "SELECT e.id, e.issue_id, i.parent_thread_id,
            CASE WHEN e.status IN ('running', 'paused') AND NOT (",
    cairn_db::gated_unreleased_sql!(),
    ") THEN 1 ELSE 0 END,
            COALESCE(e.released_at, e.started_at), e.queue_state, i.project_id
       FROM executions e JOIN issues i ON i.id = e.issue_id
      WHERE e.lifecycle IN ('canonical', 'pending')
        AND COALESCE(e.runner_device_id, ?1) = ?1 AND ",
    cairn_db::live_execution_sql!()
);

/// What the unbounded read gave: facts, the known ids, and each live
/// execution's recorded queue state.
async fn unbounded_facts(
    db: &LocalDb,
    device: &str,
    stored: &[StoredRow],
) -> (
    HashMap<String, ExecutionFact>,
    HashSet<String>,
    HashMap<String, Option<String>>,
) {
    let rows = db
        .query_all(
            UNBOUNDED_LIVE_EXECUTIONS_SQL,
            (device.to_string(),),
            |row| {
                Ok((
                    row.text(0)?,
                    ExecutionFact {
                        issue_id: row.text(1)?,
                        project_id: row.text(6)?,
                        thread_id: row.opt_text(2)?,
                        joinable: row.i64(3)? != 0,
                        since: row.opt_i64(4)?.unwrap_or(0),
                        activity: Activity::Dormant,
                        external_wait: None,
                    },
                    row.opt_text(5)?,
                ))
            },
        )
        .await
        .unwrap();
    let doing = db
        .read(|conn| {
            Box::pin(
                async move { cairn_db::stored_status::jobs::non_dormant_executions(conn).await },
            )
        })
        .await
        .unwrap();
    let mut facts = HashMap::new();
    let mut states = HashMap::new();
    let mut known: HashSet<String> = HashSet::new();
    for (id, mut fact, state) in rows {
        if let Some(activity) = doing.get(&id) {
            fact.activity = *activity;
        }
        known.insert(id.clone());
        states.insert(id.clone(), state);
        facts.insert(id, fact);
    }
    for row in stored {
        let present = db
            .query_opt_text(
                "SELECT id FROM executions WHERE id = ?1",
                (row.execution_id.clone(),),
            )
            .await
            .unwrap();
        known.extend(present);
    }
    (facts, known, states)
}

/// Execution `id` on its own issue number `n`, in `status` and `lifecycle`,
/// started at `n`; its issue merged when `resolved`.
async fn seed_shaped(
    db: &LocalDb,
    n: usize,
    id: &str,
    status: &str,
    lifecycle: &str,
    resolved: bool,
) {
    let merged = if resolved { "5" } else { "NULL" };
    db.execute_script(format!(
        "INSERT INTO issues(id,project_id,number,title,status,merged_at,created_at,updated_at)
           VALUES('i-{id}','p',{n},'I','active',{merged},1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,lifecycle,started_at,seq)
           VALUES('{id}','recipe-default','i-{id}','p','{status}','{lifecycle}',{n},1);"
    ))
    .await
    .unwrap();
}

/// cairn/7718: the facts read takes only the list's own rows and the
/// executions that can join it, never history, and the queue it decides is the
/// one the unbounded read decided. History here is every finished shape, on
/// resolved and unresolved issues; beside it are runnable, held, listed and
/// foreign executions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_facts_read_skips_history_and_decides_what_the_unbounded_read_did() {
    use crate::execution::approvals::tests::{assert_index_only, query_plan, steps_reaching};
    use cairn_db::turso::Value;

    let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
    let db = orch.db.local.clone();
    let device = orch.anon_device_manager.device_id();
    seed_project(&db).await;

    let mut n = 100;
    for status in ["complete", "failed", "cancelled"] {
        for lifecycle in ["canonical", "superseded", "withdrawn"] {
            for resolved in [true, false] {
                for copy in 0..4 {
                    n += 1;
                    let id = format!("history-{status}-{lifecycle}-{resolved}-{copy}");
                    seed_shaped(&db, n, &id, status, lifecycle, resolved).await;
                }
            }
        }
    }
    for (n, id, status, lifecycle, resolved) in [
        (3, "run-b", "paused", "canonical", false),
        (5, "run-a", "running", "canonical", false),
        (6, "run-pending", "running", "pending", false),
        (1, "run-released", "running", "canonical", false),
        (7, "run-merged", "running", "canonical", true),
        (8, "run-superseded", "running", "superseded", false),
        (9, "run-foreign", "running", "canonical", false),
        (10, "held", "held", "canonical", false),
        (11, "member-complete", "complete", "canonical", false),
        (12, "member-failed", "failed", "canonical", false),
        (13, "member-merged", "complete", "canonical", true),
        (14, "member-cancelled", "cancelled", "canonical", false),
    ] {
        seed_shaped(&db, n, id, status, lifecycle, resolved).await;
    }
    db.execute_script(
        "UPDATE issues SET parent_thread_id = NULL WHERE id = 'i-run-a';
         UPDATE executions SET released_at = 7, queue_state = 'queued' WHERE id = 'run-released';
         INSERT INTO execution_gates(id, execution_id, seq, predicate_json, created_at)
           VALUES('g-released', 'run-released', 0, '{\"fact\":\"clock\"}', 1),
                 ('g-held', 'held', 0, '{\"fact\":\"clock\"}', 1);
         UPDATE executions SET runner_device_id = 'elsewhere' WHERE id = 'run-foreign';
         UPDATE executions SET queue_state = 'parked' WHERE id = 'member-failed';
         INSERT INTO run_queue(execution_id, issue_id, rank, parked_at, added_at)
           VALUES('member-complete', 'i-member-complete', 1, NULL, 1),
                 ('ghost', 'i-ghost', 2, NULL, 1),
                 ('member-merged', 'i-member-merged', 3, NULL, 1),
                 ('member-cancelled', 'i-member-cancelled', 4, NULL, 1),
                 ('member-failed', 'i-member-failed', 5, 1, 1);",
    )
    .await
    .unwrap();
    seed_job(&db, "run-a", "j-run-a", "running").await;
    seed_job(&db, "member-complete", "j-member-complete", "complete").await;
    seed_stored_status(&db).await;

    let stored = stored_rows(&db).await.unwrap();
    let (facts, known, located) = execution_facts(&orch, &stored).await.unwrap();
    let (old_facts, old_known, old_states) = unbounded_facts(&db, &device, &stored).await;

    // Not one history row is read, live or not.
    assert!(
        facts.keys().all(|id| !id.starts_with("history-")),
        "{facts:?}"
    );
    let ours = plan_membership(stored.clone(), &facts, &known);
    let theirs = plan_membership(stored.clone(), &old_facts, &old_known);
    assert_eq!(ours, theirs);
    assert_eq!(ours.dropped, ["member-merged"]);
    assert_eq!(
        order(&ours.rows),
        [
            "member-complete",
            "ghost",
            "member-cancelled",
            "run-b",
            "run-a",
            "run-pending",
            "run-released"
        ]
    );
    let state = decide(&ours.rows, &facts, CAP);
    assert_eq!(state, decide(&theirs.rows, &old_facts, CAP));
    for item in &state.items {
        assert_eq!(
            located
                .get(&item.execution_id)
                .map(|(_, recorded)| recorded.clone()),
            old_states.get(&item.execution_id).cloned(),
            "{}",
            item.execution_id
        );
    }

    // The plans: the runnable half scans only the partial live index, and the
    // listed half and the presence probe seek each listed id, so both cost the
    // list's length. Turso takes the primary key for that seek.
    let runnable = query_plan(
        &db,
        RUNNABLE_EXECUTIONS_SQL.to_string(),
        vec![Value::Text(device.clone())],
    )
    .await;
    assert_index_only(&runnable, &["e"]);
    assert!(
        steps_reaching(&runnable, "e")
            .iter()
            .all(|step| step.contains("USING COVERING INDEX idx_executions_live")),
        "{runnable}"
    );
    let values = vec![
        Value::Text(device.clone()),
        Value::Text("member-complete".into()),
        Value::Text("ghost".into()),
    ];
    for sql in [LISTED_EXECUTIONS_SQL, PRESENT_EXECUTIONS_SQL] {
        let sql = format!("{sql}{}", listed_ids(2));
        let plan = query_plan(&db, sql.clone(), values.clone()).await;
        let steps = steps_reaching(&plan, "e");
        assert!(!steps.is_empty(), "{sql}:\n{plan}");
        assert!(
            steps
                .iter()
                .all(|step| step.starts_with("SEARCH ") && step.contains("(id=?)")),
            "{sql}:\n{plan}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_queue_protection_is_atomic_and_membership_scoped() {
    use crate::execution::placement::protection::{Actor, Mutation};
    let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
    let db = orch.db.local.clone();
    seed_project(&db).await;
    seed_execution(&db, 1, "a").await;
    seed_execution(&db, 2, "b").await;
    read(&orch).await.unwrap();
    let actor = Actor {
        provenance: serde_json::json!({"operator":"test"}),
        project_id: None,
        thread_id: None,
    };
    let move_a = Mutation::Move {
        execution_id: "a".into(),
        position: 1,
    };
    apply_override(&orch, actor.clone(), move_a.clone())
        .await
        .unwrap();
    let membership = db
        .query_text(
            "SELECT membership_id FROM run_queue WHERE execution_id='a'",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    apply_override(&orch, actor.clone(), move_a.clone())
        .await
        .unwrap();
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM queue_overrides WHERE execution_id='a' AND operation='move'",
            ()
        )
        .await
        .unwrap(),
        Some(2)
    );
    let version = db
        .query_opt_i64("SELECT version FROM run_queue WHERE execution_id='a'", ())
        .await
        .unwrap()
        .unwrap();
    assert!(version >= 2);
    for parked in [true, false] {
        let state = apply_override(
            &orch,
            actor.clone(),
            Mutation::Park {
                execution_id: "a".into(),
                parked,
            },
        )
        .await
        .unwrap();
        assert_eq!(state.item("a").unwrap().parked, parked);
        if parked {
            let after = db
                .query_text(
                    "SELECT after_json FROM queue_overrides WHERE execution_id='a' AND operation='park'",
                    (),
                )
                .await
                .unwrap()
                .unwrap();
            let after: serde_json::Value = serde_json::from_str(&after).unwrap();
            assert_eq!(
                (after["rank"].clone(), after["listed_rank"].clone()),
                (2.into(), serde_json::Value::Null),
                "a parked entry keeps a stored rank at the tail but has no listed rank"
            );
        }
        assert_eq!(
            db.query_text(
                "SELECT membership_id FROM queue_position_locks WHERE execution_id='a'",
                ()
            )
            .await
            .unwrap(),
            Some(membership.clone())
        );
    }
    assert_eq!(read(&orch).await.unwrap().item("a").unwrap().rank, Some(2));
    let foreign = Actor {
        provenance: serde_json::json!({"run":"foreign"}),
        project_id: Some("not-p".into()),
        thread_id: None,
    };
    assert!(apply_override(&orch, foreign, move_a).await.is_err());
    assert!(apply_override(
        &orch,
        actor.clone(),
        Mutation::Unpin {
            execution_ids: vec!["a".into()],
            membership_ids: Some(vec!["stale".into()])
        }
    )
    .await
    .is_err());
    apply_override(
        &orch,
        actor,
        Mutation::Unpin {
            execution_ids: vec!["a".into()],
            membership_ids: Some(vec![membership]),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM queue_position_locks WHERE execution_id='a'",
            ()
        )
        .await
        .unwrap(),
        Some(0)
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM queue_overrides WHERE execution_id='a'",
            ()
        )
        .await
        .unwrap(),
        Some(5)
    );

    // A stored member with no live fact models an unavailable owning database.
    db.execute_script(
        "INSERT INTO run_queue(execution_id,issue_id,rank,added_at,membership_id,project_id,owner_key)
         VALUES('offline','offline-issue',3,0,'offline-membership','offline-project','offline-owner');",
    ).await.unwrap();
    let move_offline = Mutation::Move {
        execution_id: "offline".into(),
        position: 1,
    };
    for (project_id, thread_id) in [
        (Some("offline-project".into()), None),
        (None, Some("offline-owner".into())),
    ] {
        assert!(apply_override(
            &orch,
            Actor {
                provenance: serde_json::json!({"run":"scoped"}),
                project_id,
                thread_id,
            },
            move_offline.clone()
        )
        .await
        .unwrap_err()
        .contains("not available"));
    }
    let operator = Actor {
        provenance: serde_json::json!({"operator":"offline-test"}),
        project_id: None,
        thread_id: None,
    };
    let state = apply_override(&orch, operator.clone(), move_offline)
        .await
        .unwrap();
    assert_eq!(state.item("offline").unwrap().rank, Some(1));
    assert!(!state.item("offline").unwrap().runs);
    for parked in [true, false] {
        let state = apply_override(
            &orch,
            operator.clone(),
            Mutation::Park {
                execution_id: "offline".into(),
                parked,
            },
        )
        .await
        .unwrap();
        assert_eq!(state.item("offline").unwrap().parked, parked);
        assert!(!state.item("offline").unwrap().runs);
    }
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM queue_overrides WHERE execution_id='offline'
         AND membership_id='offline-membership' AND project_id='offline-project'
         AND owner_key='offline-owner' AND actor_json='{\"operator\":\"offline-test\"}'
         AND protection_after=1",
            (),
        )
        .await
        .unwrap(),
        Some(3)
    );
    assert_eq!(
        db.query_text(
            "SELECT membership_id FROM queue_position_locks WHERE execution_id='offline'",
            (),
        )
        .await
        .unwrap(),
        Some("offline-membership".into())
    );
    assert!(apply_override(
        &orch,
        operator,
        Mutation::Move {
            execution_id: "absent".into(),
            position: 1,
        }
    )
    .await
    .is_err());
}
