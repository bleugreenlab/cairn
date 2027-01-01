use cairn_common::executor_protocol::{
    NodeScratchReplica, ScratchRefusal, ScratchSyncReport, ScratchWriteBackOutcome,
    ScratchWriteBackReport,
};
use cairn_core::internal::node_scratch::lifecycle::testing::reconcile_advertised;
use cairn_core::internal::node_scratch::owner::{self, NodeScratch, Replica, ScratchOwner};
use cairn_core::internal::node_scratch::report::settle;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use std::sync::Arc;

const MACHINE: &str = "machine-a";
const REFUSED: u64 = 2 * 1024 * 1024 + 5;

async fn world() -> (tempfile::TempDir, Orchestrator, NodeScratch) {
    let temp = tempfile::tempdir().unwrap();
    let local = LocalDb::open_migrated_for_test(temp.path().join("db.turso.db"))
        .await
        .unwrap();
    let checkout = temp.path().join("checkout");
    std::fs::create_dir(&checkout).unwrap();
    local
        .execute(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('p', 'default', 'P', 'nsc', ?1, 1, 1)",
            (checkout.to_string_lossy().into_owned(),),
        )
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        temp.path().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    let scratch = owner::open_for_owner(
        &orch.db.local,
        &ScratchOwner {
            job_id: "job".into(),
            uri: "cairn://p/nsc/1/1/builder".into(),
            project_id: "p".into(),
            thread_id: None,
            issue_id: Some("issue".into()),
        },
    )
    .await
    .unwrap();
    (temp, orch, scratch)
}

fn refused() -> ScratchSyncReport {
    ScratchSyncReport {
        write_back: Some(ScratchWriteBackReport {
            bytes: 0,
            ms: 12,
            outcome: ScratchWriteBackOutcome::Refused(ScratchRefusal {
                owner_uri: "cairn://p/nsc/1/1/builder".into(),
                merged_bytes: REFUSED,
                ceiling_bytes: 1024 * 1024,
                largest: Vec::new(),
                largest_directories: Vec::new(),
                oversized: Vec::new(),
            }),
        }),
        bytes: REFUSED,
        dirty: true,
        ..ScratchSyncReport::default()
    }
}

fn shrunk() -> ScratchSyncReport {
    ScratchSyncReport::default()
}

async fn advertise_clean(orch: &Orchestrator, scratch: &NodeScratch) {
    reconcile_advertised(
        orch,
        MACHINE,
        1,
        &[NodeScratchReplica {
            scratch_id: scratch.id.clone(),
            synced_commit: None,
            bytes: 5,
            dirty: false,
            in_use: false,
        }],
    )
    .await;
}

async fn mine(orch: &Orchestrator, scratch: &NodeScratch) -> Replica {
    owner::replicas(&orch.db.local, &scratch.id)
        .await
        .unwrap()
        .into_iter()
        .find(|replica| replica.executor_id == MACHINE)
        .expect("the machine's replica is recorded")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_clean_advertisement_before_settle_leaves_the_refusal_for_settle_to_clear_once() {
    let (_temp, orch, scratch) = world().await;
    settle(&orch, &scratch, &refused(), MACHINE).await.unwrap();
    assert_eq!(mine(&orch, &scratch).await.refused_bytes, Some(REFUSED));

    advertise_clean(&orch, &scratch).await;
    let advertised = mine(&orch, &scratch).await;
    assert!(!advertised.dirty, "the advertisement moves current state");
    assert_eq!(
        advertised.refused_bytes,
        Some(REFUSED),
        "an advertisement never erases an unreported refusal"
    );

    settle(&orch, &scratch, &shrunk(), MACHINE).await.unwrap();
    assert_eq!(mine(&orch, &scratch).await.refused_bytes, None);
    assert_eq!(
        settle(&orch, &scratch, &shrunk(), MACHINE).await,
        None,
        "cleared is reported once"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stale_clean_advertisement_after_settle_cleared_brings_nothing_back() {
    let (_temp, orch, scratch) = world().await;
    settle(&orch, &scratch, &refused(), MACHINE).await.unwrap();
    settle(&orch, &scratch, &shrunk(), MACHINE).await.unwrap();

    advertise_clean(&orch, &scratch).await;
    assert_eq!(mine(&orch, &scratch).await.refused_bytes, None);
    assert_eq!(settle(&orch, &scratch, &shrunk(), MACHINE).await, None);
    advertise_clean(&orch, &scratch).await;
    assert_eq!(mine(&orch, &scratch).await.refused_bytes, None);
    assert_eq!(settle(&orch, &scratch, &shrunk(), MACHINE).await, None);
}
