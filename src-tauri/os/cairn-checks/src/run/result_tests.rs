use super::*;

#[test]
fn manual_recovery_context_preserves_workspace_revision_and_legacy_unknown() {
    let revision = ConfigRevision::WorkspaceCommit {
        project_id: "project".into(),
        sha: "sealed-store-sha".into(),
    };
    let context = ManualCheckRecoveryContext {
        governing_revision: Some(revision.clone()),
        project_key: "project".into(),
        command: Some("echo checked".into()),
        placement: crate::check_placement::EffectiveCheckPlacement {
            selector: None,
            verdict_platforms: vec![],
            executor_name: None,
            explicit_name_override: false,
            note: None,
        },
        capture: None,
        related: None,
        runtime_instruments: vec![],
    };
    let mut stored = serde_json::to_value(&context).unwrap();
    let restored: ManualCheckRecoveryContext = serde_json::from_value(stored.clone()).unwrap();
    assert_eq!(restored.governing_revision, Some(revision));
    stored.as_object_mut().unwrap().remove("governing_revision");
    let legacy: ManualCheckRecoveryContext = serde_json::from_value(stored).unwrap();
    assert_eq!(legacy.governing_revision, None);
}
