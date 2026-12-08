//! Moved from cairn-core `security/remediation/inventory.rs` (`tests`).

use cairn_core::security::remediation::inventory::testing::*;
use cairn_core::security::remediation::inventory::*;
use cairn_core::security::remediation::sink::SinkKind;

/// A packed copy of a leaked event is a second record, found by event id,
/// and a quarantine under the pack's key alone withholds it from a
/// pack-sourced read.
#[tokio::test]
async fn a_secret_in_a_history_pack_is_found_by_event_id_and_withheld() {
    use cairn_db::storage::events::history::HistorySource;
    use cairn_db::storage::quarantine::{quarantine, QuarantineSet, HISTORY_PACK_SINK};

    let (registry, secret) = registry_with("pack-key", VALUE);
    let snapshot = registry.snapshot();
    let db = cairn_db::storage::migrated_test_db("remediation-history-pack.db").await;
    let leaked = packed_leak(&db, "inv").await;

    let found = take_inventory_in(&db, &snapshot, &secret, &empty_roots())
        .await
        .unwrap();
    let by_sink = |sink: SinkKind| -> Vec<(String, usize)> {
        found
            .records
            .iter()
            .filter(|record| record.sink == sink)
            .map(|record| (record.locator.clone(), record.occurrences))
            .collect()
    };
    assert_eq!(by_sink(SinkKind::HistoryPack), [(leaked.clone(), 1)]);
    assert_eq!(by_sink(SinkKind::TranscriptEvent), [(leaked.clone(), 1)]);

    quarantine().install_for(
        db.path(),
        QuarantineSet::from_entries([(
            HISTORY_PACK_SINK.to_string(),
            leaked.clone(),
            "incident-pack".to_string(),
        )]),
    );
    db.set_history_source_override(Some(HistorySource::Pack));
    let served = cairn_resources::testing::render_job_chat_raw_json(&db, "job-1")
        .await
        .unwrap();
    db.set_history_source_override(None);
    quarantine().install_for(db.path(), QuarantineSet::from_entries(Vec::new()));
    assert!(!served.contains(VALUE), "withheld on a pack read");
    assert!(served.contains("incident-pack"), "{served}");
}
