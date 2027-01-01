use cairn_attention::wakes::rebuild::BuildChange;
use cairn_core::internal::orchestrator::build_change::{record_boot, settle};

fn ends(change: &BuildChange) -> (&str, &str) {
    (change.from_build_id.as_str(), change.to_build_id.as_str())
}

#[tokio::test]
async fn an_owed_notice_survives_reboots_until_it_is_settled() {
    let db = cairn_core_base::storage::migrated_test_db("build-change.db").await;
    assert_eq!(record_boot(&db, "1.0.0", "a", 100).await.unwrap(), None);
    assert_eq!(record_boot(&db, "1.0.0", "a", 110).await.unwrap(), None);
    let change = record_boot(&db, "1.0.1", "c", 130).await.unwrap().unwrap();
    assert_eq!(ends(&change), ("a", "c"));

    let again = record_boot(&db, "1.0.1", "c", 140).await.unwrap().unwrap();
    assert_eq!(ends(&again), ("a", "c"));
    let later = record_boot(&db, "1.0.2", "d", 150).await.unwrap().unwrap();
    assert_eq!(ends(&later), ("a", "d"));
    settle(&db, &change).await.unwrap();
    assert_eq!(
        ends(&record_boot(&db, "1.0.2", "d", 160).await.unwrap().unwrap()),
        ("a", "d")
    );
    settle(&db, &later).await.unwrap();
    assert_eq!(record_boot(&db, "1.0.2", "d", 170).await.unwrap(), None);
}

#[tokio::test]
async fn a_rebuild_back_to_the_owed_start_owes_nothing() {
    let db = cairn_core_base::storage::migrated_test_db("build-change-back.db").await;
    record_boot(&db, "1", "a", 1).await.unwrap();
    assert!(record_boot(&db, "2", "b", 2).await.unwrap().is_some());
    assert_eq!(record_boot(&db, "1", "a", 3).await.unwrap(), None);
}
