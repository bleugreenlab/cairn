use cairn_core::internal::orchestrator::unlanded_default::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::notifications::HoldSource;
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::RowExt;
use std::sync::Arc;

#[tokio::test(flavor = "current_thread")]
async fn reporter_notice_uses_peer_identity_and_respects_its_mute() {
    use cairn_core::internal::orchestrator::wakes::{mute, subscribe};
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::{RecordingProcessSpawner, TestServicesBuilder};
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;

    let db = Arc::new(
        cairn_core_base::storage::migrated_test_db("default-branch-watch-sender.db").await,
    );
    let config_dir = tempfile::tempdir().unwrap();
    let state = Arc::new(DbState::new(
        db.clone(),
        Arc::new(SearchIndex::open_or_create(config_dir.path().join("search-index.db")).unwrap()),
    ));
    let services = Arc::new(
        TestServicesBuilder::new()
            .with_process(RecordingProcessSpawner::new())
            .build(),
    );
    let orch = Orchestrator::builder(
        state,
        services,
        config_dir.path().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','default','P','prj','/tmp/p',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('t','p','execution','active','none',1,1);
             INSERT INTO jobs(id, thread_id, project_id, node_name, uri_segment, status, created_at, updated_at)
               VALUES ('j','t','p','thread','thread','idle',1,1);
             INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
               VALUES ('r','p','j','live',1,1);",
        ).await.unwrap();
    const REPORTER: &str = "cairn://reporters/default-branch-watch";
    mute(&db, "j", "peer", None, None, None, None, "agent")
        .await
        .unwrap();
    subscribe(&db, "j", "peer", Some(REPORTER), None, "agent")
        .await
        .unwrap();
    let incident = Incident::sighted("p", "main", "stray".into(), "origin".into(), 1);
    notify_threads(&orch, &db, &incident).await;
    let pushes = db
        .query_all(
            "SELECT key, wake, boundary FROM attention_pushes WHERE recipient='j'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        pushes.len(),
        1,
        "the exact reporter reference enables delivery"
    );
    assert!(
        !pushes[0].0.contains(":operator_message:"),
        "a machine notice is not the user's word"
    );
    let urgency = db
        .query_one(
            "SELECT urgency FROM messages WHERE channel_type='direct'",
            (),
            |row| row.opt_text(0),
        )
        .await
        .unwrap();
    assert_eq!(urgency.as_deref(), Some("steer"));
    assert_eq!(pushes[0].1, "wake");
    assert_eq!(pushes[0].2, "event", "the incident retains steer urgency");

    mute(&db, "j", "peer", Some(REPORTER), None, None, None, "agent")
        .await
        .unwrap();
    notify_threads(&orch, &db, &incident).await;
    let messages = db
        .query_one(
            "SELECT COUNT(*) FROM messages WHERE channel_type='thread' AND channel_id='t'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(messages, 2, "muting retains the thread conversation record");
    let pushes_after = db
        .query_one(
            "SELECT COUNT(*) FROM attention_pushes WHERE recipient='j'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(pushes_after, 1, "the reporter mute prevents another wake");
    assert_a_landings_own_commit_is_not_unlanded(&db).await;
}

fn ahead(local: &str) -> Comparison {
    Comparison::Ahead {
        local: local.into(),
        origin: "origin-tip".into(),
    }
}

#[test]
fn an_incident_no_landing_waits_on_is_no_operator_entry() {
    let sightings = Arc::new(Sightings::default());
    let notices = Notices {
        sightings: Arc::downgrade(&sightings),
    };
    sightings.note("p", "main", ahead("579f20af"), 10);
    assert!(matches!(
        sightings.note("p", "main", ahead("579f20af"), 70),
        Change::Raised(_)
    ));
    assert!(sightings.reported("p", 80).is_empty());
    assert!(notices.holds("p").is_empty());
}

#[test]
fn a_refused_landing_lists_the_incident_until_it_stops_waiting() {
    let sightings = Arc::new(Sightings::default());
    let notices = Notices {
        sightings: Arc::downgrade(&sightings),
    };
    let now = chrono::Utc::now().timestamp();
    sightings.note("p", "main", ahead("stray"), now - 100);
    sightings.note("p", "main", ahead("stray"), now - 90);

    assert!(sightings.note_refused_landing("p", "main", "mr-1", now - 80));
    assert!(
        !sightings.note_refused_landing("p", "main", "mr-2", now - 75),
        "already waited on"
    );
    let holds = notices.holds("p");
    assert_eq!(holds.len(), 1);
    let first = holds[0].clone();
    assert_eq!(first.override_label, None, "no do-nothing button");
    assert_eq!(first.opened_at, now - 80);
    assert_eq!(first.released_at, None);
    assert!(first.reason.contains("cairn:@/vcs/log?to=main"));
    assert!(notices.holds("other").is_empty());

    let open = |ids: &[&str]| ids.iter().map(|id| id.to_string()).collect();
    assert!(!sightings.settle_refused("p", "main", &open(&["mr-2"]), now - 60));
    assert_eq!(notices.holds("p")[0].released_at, None);
    assert!(sightings.settle_refused("p", "main", &open(&[]), now - 50));
    assert_eq!(notices.holds("p")[0].released_at, Some(now - 50));

    assert!(sightings.note_refused_landing("p", "main", "mr-3", now - 40));
    let again = notices.holds("p");
    assert_eq!(again.len(), 1);
    assert_ne!(again[0].id, first.id);
    assert_eq!(again[0].released_at, None);

    assert!(matches!(
        sightings.note("p", "main", Comparison::NotAhead, now - 30),
        Change::Cleared(_)
    ));
    assert_eq!(notices.holds("p")[0].released_at, Some(now - 30));
    assert!(
        sightings.refused_landings("p", "main").is_empty(),
        "landings go through once the store agrees with origin"
    );
}

#[test]
fn a_landing_refused_before_the_raise_is_waiting_from_the_raise() {
    let sightings = Sightings::default();
    sightings.note("p", "main", ahead("stray"), 10);
    assert!(!sightings.note_refused_landing("p", "main", "mr-1", 20));
    let Change::Raised(incident) = sightings.note("p", "main", ahead("stray"), 70) else {
        panic!("the second sighting raises");
    };
    assert_eq!(incident.waiting_since, Some(70));
    assert_eq!(sightings.reported("p", 80).len(), 1);
}

#[test]
fn a_head_ahead_of_origin_is_raised_once_when_it_persists() {
    let sightings = Sightings::default();
    assert_eq!(
        sightings.note("p", "main", ahead("stray"), 10),
        Change::None
    );
    let Change::Raised(incident) = sightings.note("p", "main", ahead("stray"), 70) else {
        panic!("the second sighting raises");
    };
    assert_eq!((incident.first_seen, incident.raised_at), (10, Some(70)));
    assert!(incident.describe().contains("no landing produced"));

    assert_eq!(
        sightings.note("p", "main", ahead("stray-2"), 130),
        Change::None
    );
    assert_eq!(
        sightings.note("p", "main", Comparison::Unknown, 190),
        Change::None
    );
    assert!(sightings.note_refused_landing("p", "main", "mr", 190));
    let reported = sightings.reported("p", 190);
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0].local, "stray-2");
    assert!(sightings.reported("other", 190).is_empty());

    let Change::Cleared(cleared) = sightings.note("p", "main", Comparison::NotAhead, 250) else {
        panic!("agreeing with origin clears it");
    };
    assert_eq!(cleared.cleared_at, Some(250));
    assert_eq!(
        sightings.reported("p", 260)[0].cleared_at,
        Some(250),
        "a cleared incident stays visible as resolved"
    );

    assert_eq!(
        sightings.note("p", "main", ahead("again"), 300),
        Change::None
    );
    assert!(matches!(
        sightings.note("p", "main", ahead("again"), 360),
        Change::Raised(_)
    ));
}

#[test]
fn a_head_seen_ahead_once_is_not_an_incident() {
    let sightings = Sightings::default();
    assert_eq!(sightings.note("p", "main", ahead("a"), 10), Change::None);
    assert_eq!(sightings.note("p", "main", ahead("b"), 70), Change::None);
    assert_eq!(
        sightings.note("p", "main", Comparison::NotAhead, 130),
        Change::None
    );
    assert_eq!(sightings.note("p", "main", ahead("c"), 190), Change::None);
    assert!(sightings.reported("p", 190).is_empty());
}

async fn assert_a_landings_own_commit_is_not_unlanded(db: &LocalDb) {
    db.execute_script(
            "INSERT INTO merge_requests(id, job_id, project_id, title, source_branch, target_branch,
                                        status, merged_commit, opened_at, updated_at, is_local)
               VALUES ('mr','j','p','T','agent/prj-1-builder-0','main','merged','landed',1,1,1),
                      ('mr-open','j2','p','T','agent/prj-2-builder-0','main','open','pending',1,1,1);",
        )
        .await
        .unwrap();
    assert!(landed_by_a_merge(db, "p", "main", "landed").await.unwrap());
    assert!(!landed_by_a_merge(db, "p", "main", "stray").await.unwrap());
    assert!(
        !landed_by_a_merge(db, "p", "main", "pending").await.unwrap(),
        "only a merged request's commit counts"
    );
    assert!(
        !landed_by_a_merge(db, "p", "release", "landed")
            .await
            .unwrap(),
        "a landing counts only for the branch it landed on"
    );
}
