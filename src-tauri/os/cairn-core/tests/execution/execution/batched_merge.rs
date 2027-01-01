use cairn_common::identity::PrincipalRef;
use cairn_core::config::project_settings::BatchedMergeSettings;
use cairn_core::execution::batched_merge::batched_merge_settings;
use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect};

#[tokio::test]
async fn the_setting_in_force_follows_the_selected_source() {
    let fixture = cairn_core::projects::default_branch::testing::unversioned_fixture().await;
    let orch = &fixture.orch;
    crate::execution::arm(orch);
    assert_eq!(
        batched_merge_settings(orch, "p").await.unwrap(),
        BatchedMergeSettings::default()
    );

    let tree = cairn_config::project_source::live_config_path(&fixture.repo);
    std::fs::create_dir_all(tree.parent().unwrap()).unwrap();
    std::fs::write(&tree, "batchedMerge: {enabled: true, min: 3}\n").unwrap();
    assert_eq!(
        batched_merge_settings(orch, "p").await.unwrap(),
        BatchedMergeSettings {
            enabled: true,
            min: 3,
            ..Default::default()
        }
    );

    let principal = PrincipalRef::Machine {
        device_id: "test".into(),
    };
    let store = ProjectConfigStore::initialize(&orch.config_dir, "p", &principal).unwrap();
    orch.db
        .local
        .execute(
            "UPDATE projects SET config_source = 'workspace' WHERE id = 'p'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        batched_merge_settings(orch, "p").await.unwrap(),
        BatchedMergeSettings::default()
    );
    store
        .publish_file_effects(
            &store.snapshot().unwrap(),
            &principal,
            "Turn on batching",
            vec![StoreEffect::Write {
                path: "config.yaml".into(),
                bytes: b"batchedMerge: {enabled: true, everyMinutes: 5}\n".to_vec(),
            }],
        )
        .unwrap();
    assert_eq!(
        batched_merge_settings(orch, "p").await.unwrap(),
        BatchedMergeSettings {
            enabled: true,
            every_minutes: 5,
            ..Default::default()
        }
    );

    batched_merge_settings(orch, "missing").await.unwrap_err();
}
