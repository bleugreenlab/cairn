use super::*;
use crate::storage::{migrated_test_db, race_on_threads, race_runtime};
use crate::turso::Value;

const NOW: i64 = 1_800_000_000_000;

fn transport(base: &str) -> Transport {
    vec![
        (
            "CAIRN_CHECK_CHANGED_FILES_CONTENT".into(),
            "a.rs\nb/ü.rs".into(),
        ),
        ("CAIRN_CHECK_BASE_CONTENT_CONTENT".into(), base.into()),
        ("CAIRN_LINT_BASELINE_CONTENT".into(), String::new()),
    ]
}

async fn attach_in(
    db: &LocalDb,
    kind: OwnerKind,
    owner: &str,
    slot: i64,
    payload: &TransportPayload,
) -> Attached {
    let (owner, payload) = (owner.to_string(), payload.clone());
    db.write(move |conn| {
        let (owner, payload) = (owner.clone(), payload.clone());
        Box::pin(async move { attach(conn, "p", kind, &owner, slot, &payload, NOW).await })
    })
    .await
    .unwrap()
}

async fn release_in(db: &LocalDb, kind: OwnerKind, owner: &str) -> u64 {
    let owner = owner.to_string();
    db.write(move |conn| {
        let owner = owner.clone();
        Box::pin(async move { release(conn, "p", kind, &owner).await })
    })
    .await
    .unwrap()
}

async fn count(db: &LocalDb, table: &str) -> i64 {
    db.query_one(format!("SELECT count(*) FROM {table}"), (), |row| {
        row.i64(0)
    })
    .await
    .unwrap()
}

/// Every edge names a payload that exists, and every pin its payload.
async fn assert_no_dangling(db: &LocalDb) {
    let dangling = db
        .query_one(
            "SELECT (SELECT count(*) FROM check_transport_owners o WHERE NOT EXISTS (
                    SELECT 1 FROM check_transport_payloads p
                     WHERE p.project_id = o.project_id AND p.digest = o.digest))
                  + (SELECT count(*) FROM check_transport_pins n WHERE NOT EXISTS (
                    SELECT 1 FROM check_transport_payloads p
                     WHERE p.project_id = n.project_id AND p.digest = n.digest))",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(dangling, 0, "an edge or pin names a missing payload");
}

#[tokio::test]
async fn a_payload_reads_back_its_exact_pairs_in_order() {
    let db = migrated_test_db("transport-roundtrip.db").await;
    for entries in [
        transport(&"x".repeat(1 << 20)),
        transport("ünïcødé ✓ \u{0}\n\"quoted\""),
        Vec::new(),
        vec![
            ("B".into(), "2".into()),
            ("A".into(), "1".into()),
            ("B".into(), "3".into()),
        ],
    ] {
        let payload = TransportPayload::encode(&entries);
        assert_eq!(payload, TransportPayload::encode(&entries.clone()));
        attach_in(&db, OwnerKind::Request, payload.digest(), 0, &payload).await;
        assert_eq!(load(&db, "p", payload.digest()).await.unwrap(), entries);
    }
}

#[tokio::test]
async fn one_payload_serves_every_owner_and_goes_with_the_last() {
    let db = migrated_test_db("transport-owners.db").await;
    let payload = TransportPayload::encode(&transport(&"b".repeat(64 << 10)));
    for (kind, owner, slot) in [
        (OwnerKind::Request, "r1", 0),
        (OwnerKind::Request, "r2", 0),
        (OwnerKind::Wave, "w", 0),
        (OwnerKind::Wave, "w", rekey_slot(0)),
    ] {
        assert_eq!(
            attach_in(&db, kind, owner, slot, &payload).await,
            Attached::New
        );
    }
    assert_eq!(
        attach_in(&db, OwnerKind::Request, "r1", 0, &payload).await,
        Attached::Held,
        "a repeated filing is idempotent"
    );
    assert_eq!(count(&db, "check_transport_payloads").await, 1);
    assert_eq!(count(&db, "check_transport_pins").await, 1);
    assert_eq!(count(&db, "check_transport_owners").await, 4);

    let other = TransportPayload::encode(&transport("other"));
    assert_eq!(
        attach_in(&db, OwnerKind::Request, "r1", 0, &other).await,
        Attached::Conflict {
            held: payload.digest().to_string()
        },
        "sealed bytes are never replaced"
    );
    assert_eq!(count(&db, "check_transport_payloads").await, 1);

    assert_eq!(release_in(&db, OwnerKind::Request, "r1").await, 0);
    assert_eq!(release_in(&db, OwnerKind::Wave, "w").await, 0);
    assert_eq!(load(&db, "p", payload.digest()).await.unwrap().len(), 3);
    assert_eq!(release_in(&db, OwnerKind::Request, "r2").await, 1);
    assert_eq!(count(&db, "check_transport_payloads").await, 0);
    assert_eq!(count(&db, "check_transport_pins").await, 0);
    assert!(matches!(
        load(&db, "p", payload.digest()).await,
        Err(TransportReadError::Missing { .. })
    ));
}

#[tokio::test]
async fn a_payload_whose_bytes_changed_is_refused() {
    let db = migrated_test_db("transport-corrupt.db").await;
    let payload = TransportPayload::encode(&transport("base"));
    attach_in(&db, OwnerKind::Request, "r", 0, &payload).await;
    db.execute(
        "UPDATE check_transport_payloads SET payload_json = '[]' WHERE digest = ?1",
        (payload.digest(),),
    )
    .await
    .unwrap();
    assert!(matches!(
        load(&db, "p", payload.digest()).await,
        Err(TransportReadError::Corrupt { .. })
    ));
}

/// An attachment to a payload that already exists, racing the release that
/// collects that payload, never leaves an edge naming a deleted payload.
///
/// Without the pin each transaction writes a different row (the attachment
/// its new edge, the release the old edge and the payload), so under
/// `BEGIN CONCURRENT` both commit; the pin is the row they share.
#[test]
fn an_attachment_racing_a_collection_never_dangles() {
    let runtime = race_runtime();
    let payload = TransportPayload::encode(&transport(&"z".repeat(4 << 10)));
    for round in 0..20 {
        let db = runtime.block_on(migrated_test_db(&format!("transport-race-{round}.db")));
        runtime.block_on(attach_in(&db, OwnerKind::Request, "old", 0, &payload));
        let (rt, db, payload) = (&runtime, &db, &payload);
        let attach_racer = move || {
            rt.block_on(attach_in(db, OwnerKind::Request, "new", 0, payload));
        };
        let release_racer = move || {
            rt.block_on(release_in(db, OwnerKind::Request, "old"));
        };
        let racers: [Box<dyn FnOnce() + Send>; 2] =
            [Box::new(attach_racer), Box::new(release_racer)];
        race_on_threads(racers);
        runtime.block_on(assert_no_dangling(db));
        assert_eq!(
            runtime
                .block_on(load(db, "p", payload.digest()))
                .unwrap()
                .len(),
            3,
            "round {round}: the new owner's transport was collected"
        );
    }
}

async fn seed_owners(db: &LocalDb) {
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('p','w','P','proj','/unused',1,1);
         INSERT INTO jobs(id,project_id,status,created_at,updated_at) VALUES('j','p','running',1,1);
         INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('r','j','exited',1,1);
         INSERT INTO check_requests(id,project_id,suite,consumer,requester_ref,priority,state,
             accepted_at_ms,state_since_ms,updated_ms)
           VALUES('open','p','s','write','w','write_check','running',1,1,1),
                 ('settled','p','s','write','w','write_check','recorded',1,1,1);
         INSERT INTO write_check_waves(id,project_id,job_id,run_id,tool_use_id,driven_by,
             snapshot_json,delivered,created_at_ms)
           VALUES('pending','p','j','r','t1','me','{}',0,1),
                 ('delivered','p','j','r','t2','me','{}',1,2);",
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn the_sweeps_reclaim_only_what_no_live_owner_holds() {
    let db = migrated_test_db("transport-sweep.db").await;
    seed_owners(&db).await;
    let live = TransportPayload::encode(&transport("live"));
    let dead = TransportPayload::encode(&transport("dead"));
    let orphan = TransportPayload::encode(&transport("orphan"));
    attach_in(&db, OwnerKind::Request, "open", 0, &live).await;
    attach_in(&db, OwnerKind::Wave, "pending", 1, &live).await;
    for (kind, owner) in [
        (OwnerKind::Request, "settled"),
        (OwnerKind::Request, "vanished"),
        (OwnerKind::Wave, "delivered"),
        (OwnerKind::Wave, "vanished"),
    ] {
        attach_in(&db, kind, owner, 0, &dead).await;
    }
    // A payload whose only owner was released while another release kept it.
    attach_in(&db, OwnerKind::Request, "gone", 0, &orphan).await;
    db.execute(
        "DELETE FROM check_transport_owners WHERE owner_id = 'gone'",
        (),
    )
    .await
    .unwrap();

    let mut after = 0;
    let mut edges = 0;
    loop {
        let page = sweep_stale_edges(&db, after).await.unwrap();
        edges += page.rows;
        after = page.last;
        if page.finished {
            break;
        }
    }
    assert_eq!(edges, 4);
    assert_eq!(count(&db, "check_transport_owners").await, 2);
    let mut after = 0;
    let mut payloads = 0;
    loop {
        let page = sweep_unowned_payloads(&db, after).await.unwrap();
        payloads += page.rows;
        after = page.last;
        if page.finished {
            break;
        }
    }
    assert_eq!(
        payloads, 1,
        "the orphan; the dead payload went with its last edge"
    );
    assert_eq!(count(&db, "check_transport_payloads").await, 1);
    assert_eq!(load(&db, "p", live.digest()).await.unwrap().len(), 3);
    assert_no_dangling(&db).await;
}

#[tokio::test]
async fn a_payload_larger_than_a_sweep_page_still_goes() {
    let db = migrated_test_db("transport-sweep-bytes.db").await;
    let size = SWEEP_PAGE_BYTES as usize + 1;
    for owner in ["a", "b", "c"] {
        let payload = TransportPayload::encode(&transport(&owner.repeat(size)));
        attach_in(&db, OwnerKind::Request, owner, 0, &payload).await;
    }
    db.execute("DELETE FROM check_transport_owners", ())
        .await
        .unwrap();
    let mut after = 0;
    let mut pages = Vec::new();
    loop {
        let page = sweep_unowned_payloads(&db, after).await.unwrap();
        pages.push(page.rows);
        after = page.last;
        if page.finished {
            break;
        }
    }
    assert_eq!(pages, vec![1, 1, 1], "one oversized payload a page");
    assert_eq!(count(&db, "check_transport_payloads").await, 0);
}

/// Releasing stale edges frees their payloads in the same write, so that
/// walk is bounded by payload bytes too: distinct oversized payloads go one a
/// page, and the cursor carries the walk to the end.
#[tokio::test]
async fn the_stale_edge_sweep_frees_at_most_a_page_of_payload_bytes() {
    let db = migrated_test_db("transport-stale-bytes.db").await;
    let size = SWEEP_PAGE_BYTES as usize / 2 + 1;
    for owner in ["a", "b", "c", "d"] {
        let payload = TransportPayload::encode(&transport(&owner.repeat(size)));
        attach_in(&db, OwnerKind::Request, owner, 0, &payload).await;
    }
    let mut after = 0;
    let mut pages = Vec::new();
    loop {
        let page = sweep_stale_edges(&db, after).await.unwrap();
        assert!(
            page.bytes <= SWEEP_PAGE_BYTES as u64 || page.rows == 1,
            "{page:?}"
        );
        pages.push(page.rows);
        after = page.last;
        if page.finished {
            break;
        }
    }
    assert_eq!(pages.iter().sum::<usize>(), 4);
    assert!(pages.iter().all(|rows| *rows <= 1), "{pages:?}");
    assert_eq!(count(&db, "check_transport_payloads").await, 0);
}

// --- plan pins: every statement here seeks, and none sorts. ---

async fn query_plan(db: &LocalDb, sql: &str, binds: usize) -> Vec<String> {
    let sql = format!("EXPLAIN QUERY PLAN {sql}");
    db.read(move |conn| {
        let sql = sql.clone();
        Box::pin(async move {
            let mut rows = conn.query(&sql, vec![Value::Integer(1); binds]).await?;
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

#[tokio::test]
async fn every_transport_statement_seeks() {
    let db = migrated_test_db("transport-plans.db").await;
    const ROWID: &str = "USING INTEGER PRIMARY KEY";
    const OWNERS_KEY: &str = "sqlite_autoindex_check_transport_owners_1";
    const PAYLOADS_KEY: &str = "sqlite_autoindex_check_transport_payloads_1";
    const PINS_KEY: &str = "sqlite_autoindex_check_transport_pins_1";
    for (sql, binds, using) in [
        (PAYLOAD_EXISTS, 2, PAYLOADS_KEY),
        (PAYLOAD_READ, 2, PAYLOADS_KEY),
        (PAYLOAD_DELETE, 2, PAYLOADS_KEY),
        (
            "SELECT byte_len FROM check_transport_payloads WHERE project_id = ?1 AND digest = ?2",
            2,
            PAYLOADS_KEY,
        ),
        (PIN_TOUCH, 3, PINS_KEY),
        (PIN_DELETE, 2, PINS_KEY),
        (OWNER_SLOT, 4, OWNERS_KEY),
        (OWNER_EDGES, 3, OWNERS_KEY),
        (OWNER_RELEASE, 3, OWNERS_KEY),
        (DIGEST_OWNED, 2, "idx_check_transport_owners_digest"),
        (STALE_EDGE_WALK, 2, ROWID),
        (PAYLOAD_WALK, 2, ROWID),
        (EDGE_DELETE, 1, ROWID),
        (REQUEST_OWNER_OPEN, 1, "sqlite_autoindex_check_requests_1"),
        (
            WAVE_OWNER_PENDING,
            1,
            "sqlite_autoindex_write_check_waves_1",
        ),
        (
            "SELECT id, project_id FROM check_requests WHERE rowid = ?1",
            1,
            ROWID,
        ),
        (
            "SELECT id, project_id FROM write_check_waves WHERE rowid = ?1",
            1,
            ROWID,
        ),
    ] {
        let plan = query_plan(&db, sql, binds).await;
        assert!(
            plan.iter().any(|line| line.contains(using)),
            "expected `{using}` in the plan of {sql}: {plan:#?}"
        );
        assert!(
            !plan
                .iter()
                .any(|line| line.starts_with("SCAN") || line.contains("SORTER")),
            "{sql} scans or sorts: {plan:#?}"
        );
    }
}
