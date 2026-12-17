//! The legacy bootstrap through the seat migration's own `UPDATE`, on the line
//! that motivated it: 30 seats holding 15 running entries and 15 waiting on
//! review, interleaved by rank, with 24 queued behind them.

use super::*;
use cairn_core_base::storage::{MigrationRunner, TURSO_MIGRATIONS};

/// The migrations that introduce seats, by name. Every other migration
/// applies first, so the rows below are written to the legacy schema.
const SEAT_MIGRATIONS: [&str; 2] = ["run_queue_seats", "queue_stop_outbox"];
const SEATS: usize = 30;
const QUEUED: usize = 24;

fn id(rank: usize) -> String {
    format!("e{rank:02}")
}

/// Odd ranks inside the line run a turn; even ones wait on review.
fn running(rank: usize) -> bool {
    rank <= SEATS && rank % 2 == 1
}

/// The legacy list at the 20:55 PST shape, written before the seat columns
/// exist: workspace, project, and per rank an issue, execution, job and
/// queue row, with a running turn, a finished turn and an open pull request,
/// or a job not yet started.
fn legacy_line() -> String {
    let mut script = String::from(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('p','w','P','p','/tmp/p',1,1);",
    );
    for rank in 1..=SEATS + QUEUED {
        let e = id(rank);
        let status = if rank > SEATS { "pending" } else { "running" };
        script.push_str(&format!(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i-{e}','p',{rank},'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('{e}','recipe-default','i-{e}','p','running',{rank},1);
             INSERT INTO run_queue(execution_id,issue_id,rank,added_at)
               VALUES('{e}','i-{e}',{rank},1);
             INSERT INTO jobs(id,execution_id,issue_id,project_id,status,created_at,updated_at)
               VALUES('j-{e}','{e}','i-{e}','p','{status}',1,1);"
        ));
        if rank > SEATS {
            continue;
        }
        let turn = if running(rank) { "running" } else { "complete" };
        script.push_str(&format!(
            "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('s-{e}','j-{e}','claude','native-{e}','open',1,1,1);
             INSERT INTO runs(id,job_id,session_id,status,created_at,updated_at)
               VALUES('r-{e}','j-{e}','s-{e}','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t-{e}','s-{e}','r-{e}','j-{e}',1,'{turn}','initial',1,1);
             UPDATE jobs SET current_turn_id='t-{e}' WHERE id='j-{e}';"
        ));
        if !running(rank) {
            script.push_str(&format!(
                "INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,source_branch,target_branch,status,opened_at,updated_at)
                   VALUES('mr-{e}','j-{e}','p','i-{e}','T','agent/{e}','main','open',1,1);"
            ));
        }
    }
    script
}

/// Each entry's seat, or its place in the line, as one settle decided it.
fn places(state: &QueueState) -> Vec<(String, Option<QueuePlace>)> {
    (1..=SEATS + QUEUED)
        .map(|rank| {
            let item = state.item(&id(rank)).expect("every legacy row is listed");
            (item.execution_id.clone(), item.place)
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_seat_migration_bootstraps_a_full_mixed_line_into_its_legacy_seats() {
    for name in SEAT_MIGRATIONS {
        assert!(
            TURSO_MIGRATIONS
                .iter()
                .any(|migration| migration.name() == name),
            "{name} is composed"
        );
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue-seat-migration.db");
    let legacy = LocalDb::open(&path).await.unwrap();
    let before: Vec<_> = TURSO_MIGRATIONS
        .iter()
        .filter(|migration| !SEAT_MIGRATIONS.contains(&migration.name()))
        .cloned()
        .collect();
    MigrationRunner::new(before).run(&legacy).await.unwrap();
    legacy.execute_script(legacy_line()).await.unwrap();
    drop(legacy);

    // Boot: the runner applies what is pending, the seat migration included.
    let db = LocalDb::open_migrated_without_archive_for_test(&path)
        .await
        .unwrap();
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM run_queue WHERE seat_place = -1", ())
            .await
            .unwrap(),
        Some((SEATS + QUEUED) as i64),
        "the migration's UPDATE marks every legacy row for the bootstrap"
    );
    testing::seed_stored_status(&db).await;
    let orch = crate::execution::jobs::lifecycle::testing::test_orchestrator(db);
    orch.update_settings(crate::models::UpdateSettings {
        max_concurrent_executions: Some(SEATS as i32),
        ..Default::default()
    })
    .unwrap();
    let db = orch.db.local.clone();
    // The queued entries' launches were refused by the full line.
    for rank in SEATS + 1..=SEATS + QUEUED {
        crate::orchestrator::wakes::arm_queue_hold(
            &db,
            &format!("j-{}", id(rank)),
            crate::orchestrator::wakes::HoldKind::Launch,
            None,
            1,
        )
        .await
        .unwrap();
    }

    let state = settle(&orch).await.unwrap();
    for rank in 1..=SEATS + QUEUED {
        let item = state.item(&id(rank)).unwrap();
        assert_eq!(
            item.runs,
            rank <= SEATS,
            "{} keeps its legacy seat",
            id(rank)
        );
        let expected = if rank > SEATS {
            (Activity::Wanting, None)
        } else if running(rank) {
            (Activity::Active, None)
        } else {
            (Activity::Dormant, Some("review"))
        };
        assert_eq!(
            (item.activity, item.external_wait),
            expected,
            "{}",
            id(rank)
        );
        // Seats number working entries first, each group in rank order.
        let place = match rank {
            r if r > SEATS => QueuePlace::Line { place: r - SEATS },
            r if running(r) => QueuePlace::Seat {
                place: r.div_ceil(2),
                of: SEATS,
            },
            r => QueuePlace::Seat {
                place: SEATS / 2 + r / 2,
                of: SEATS,
            },
        };
        assert_eq!(item.place, Some(place), "{}", id(rank));
    }
    let stored = stored_rows(&db).await.unwrap();
    assert_eq!(
        stored.iter().filter(|row| row.seat_place > 0).count(),
        SEATS
    );
    assert!(
        stored.iter().all(|row| row.seat_place >= 0),
        "the bootstrap consumed every mark"
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM provider_limit_holds WHERE kind = 'yield'",
            ()
        )
        .await
        .unwrap(),
        Some(0),
        "reproducing the legacy seats displaces nobody"
    );

    // A second pass finds nothing left to bootstrap and decides the same.
    let again = settle(&orch).await.unwrap();
    assert_eq!(places(&again), places(&state));
}
