use cairn_config::storage::{self as config, DestinationEditKind, StorageSection};
use cairn_core::storage_settings::testing::write_settings;

#[tokio::test]
async fn stalled_verified_marker_does_not_lock_settings_and_cannot_commit_stale_storage() {
    use cairn_core_base::backup::destination::{read_marker, write_marker, Marker, PROBE_TIMEOUT};

    let dir = tempfile::tempdir().unwrap();
    let folder = tempfile::tempdir().unwrap();
    let root = folder.path().canonicalize().unwrap();
    let current = config::load_saved_storage(dir.path());
    let destination = config::destination_from_json(serde_json::json!({
        "id": "test",
        "label": "Test",
        "target": {"kind": "directory", "path": root.to_str().unwrap()}
    }))
    .unwrap();
    let edit = config::destination_edit(
        &current,
        &config::StorageBackendSettings::Local,
        &destination,
    )
    .unwrap();
    assert_eq!(edit.kind, DestinationEditKind::Add);
    let next = StorageSection::Destination(destination);
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, stalled) = std::sync::mpsc::channel();
    let config_dir = dir.path().to_owned();
    let save = write_settings(
        dir.path(),
        &current,
        next.clone(),
        Some(&edit),
        true,
        move |root, id| {
            entered.send(()).unwrap();
            stalled
                .recv_timeout(PROBE_TIMEOUT)
                .map_err(|error| error.to_string())?;
            write_marker(root, id)
        },
    );
    let competing = async move {
        let result = tokio::time::timeout(PROBE_TIMEOUT, async {
            waiting.await.unwrap();
            tokio::task::spawn_blocking(move || {
                cairn_config::settings::mutate_workspace_settings(
                    &config_dir,
                    "test: unrelated settings edit",
                    |settings| {
                        settings.insert("markerStallTest".into(), true.into());
                        Ok(())
                    },
                )
                .unwrap();
                config::set_storage_settings(
                    &config_dir,
                    Some(&config::StorageSettings::default()),
                )
                .unwrap();
                std::fs::read(cairn_config::settings::get_settings_path(&config_dir)).unwrap()
            })
            .await
            .unwrap()
        })
        .await;
        if result.is_ok() {
            let _ = release.send(());
        }
        result
    };
    let (saved, competing_bytes) = tokio::join!(save, competing);
    let competing_bytes =
        competing_bytes.expect("settings writes finished while marker was stalled");
    assert_eq!(saved.unwrap_err(), config::STORAGE_CHANGED);
    assert_eq!(
        read_marker(&root),
        Marker::Names {
            destination: "test".into()
        }
    );
    assert_eq!(
        write_settings(dir.path(), &current, next, Some(&edit), true, |_, _| {
            panic!("a known-stale save must not reach the marker worker")
        })
        .await
        .unwrap_err(),
        config::STORAGE_CHANGED
    );
    assert_eq!(
        std::fs::read(cairn_config::settings::get_settings_path(dir.path())).unwrap(),
        competing_bytes
    );
}
