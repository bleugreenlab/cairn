use cairn_config::storage::StorageSettings;
use cairn_core::object_storage::{testing::eligible_backend_slots_in, EligibleSlots};
use cairn_core_base::object_storage::request_origin;
use cairn_core_base::storage::LocalDb;
use std::sync::Arc;

#[test]
fn the_settings_and_the_signer_derive_one_origin() {
    for path_style in [true, false] {
        let settings = settings(path_style);
        assert_eq!(
            settings.backend.location().unwrap().request_origin().ok(),
            request_origin(&settings).unwrap()
        );
    }
}

fn settings(path_style: bool) -> StorageSettings {
    serde_json::from_value(serde_json::json!({"backend": {
        "kind": "s3", "endpoint": "http://s3.bglab.lan:9000", "region": "bglab",
        "bucket": "cairn", "pathStyle": path_style,
        "credentials": {"slot": "s3.cairn"}
    }}))
    .unwrap()
}

#[tokio::test]
async fn an_unavailable_store_is_never_an_empty_list() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(
        LocalDb::open_migrated_for_test(dir.path().join("slots.db"))
            .await
            .unwrap(),
    );
    assert_eq!(
        eligible_backend_slots_in(&db, None, Some("locked".into()))
            .await
            .unwrap(),
        EligibleSlots::Unavailable("locked".into())
    );
    assert_eq!(
        eligible_backend_slots_in(&db, None, None).await.unwrap(),
        EligibleSlots::Ready(Vec::new())
    );
}

// WHY: a virtual-hosted bucket is addressed at the bucket's own host, not the endpoint.
#[test]
fn the_reported_origin_is_where_requests_go() {
    assert_eq!(
        request_origin(&settings(true)).unwrap().as_deref(),
        Some("http://s3.bglab.lan:9000")
    );
    assert_eq!(
        request_origin(&settings(false)).unwrap().as_deref(),
        Some("http://cairn.s3.bglab.lan:9000")
    );
    assert_eq!(request_origin(&StorageSettings::default()).unwrap(), None);
}
