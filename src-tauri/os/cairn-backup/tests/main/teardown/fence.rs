use cairn_backup::teardown::fence::{
    append_outcome, fence_path, read_fence, write_fence, write_receipt_files, OutcomeLine,
    TeardownFence, RECEIPT_STEM,
};
use cairn_common::workspace_teardown::TeardownMode;

use std::os::unix::fs::PermissionsExt;

#[test]
fn the_fence_is_owner_only_and_refuses_a_symlink_or_loose_mode() {
    let home = tempfile::tempdir().unwrap();
    assert_eq!(read_fence(home.path()).unwrap(), None);
    let fence = TeardownFence::new([7; 32], TeardownMode::FullUninstall, 1);
    write_fence(home.path(), &fence).unwrap();
    let path = fence_path(home.path());
    assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    assert_eq!(read_fence(home.path()).unwrap(), Some(fence.clone()));
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(read_fence(home.path()).is_err());
    std::fs::remove_file(&path).unwrap();
    let elsewhere = home.path().join("elsewhere.json");
    std::fs::write(&elsewhere, serde_json::to_vec(&fence).unwrap()).unwrap();
    std::fs::set_permissions(&elsewhere, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::os::unix::fs::symlink(&elsewhere, &path).unwrap();
    assert!(read_fence(home.path()).is_err());
}

#[test]
fn receipts_pick_a_free_stem_refuse_overlap_and_share_one_outcome_log() {
    let root = tempfile::tempdir().unwrap();
    let desktop = root.path().join("Desktop");
    let home = root.path().join("workspace-home");
    std::fs::create_dir_all(&desktop).unwrap();
    std::fs::create_dir_all(home.join("exports")).unwrap();
    assert!(write_receipt_files(
        &home.join("exports"),
        std::slice::from_ref(&home),
        "{}",
        "",
        9
    )
    .is_err());

    let first = write_receipt_files(&desktop, std::slice::from_ref(&home), "{}", "#", 9).unwrap();
    assert_eq!(first.stem, RECEIPT_STEM);
    let second = write_receipt_files(&desktop, std::slice::from_ref(&home), "{}", "#", 9).unwrap();
    assert_eq!(second.stem, format!("{RECEIPT_STEM}-9"));
    assert_eq!(
        second.json.metadata().unwrap().permissions().mode() & 0o777,
        0o600
    );
    append_outcome(
        &second.outcome_path(),
        &OutcomeLine::KeychainWiped {
            deleted: 3,
            failed: 0,
        },
    )
    .unwrap();
    append_outcome(&second.outcome_path(), &OutcomeLine::HelperFinished).unwrap();
    let lines = std::fs::read_to_string(second.outcome_path()).unwrap();
    let parsed: Vec<OutcomeLine> = lines
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(parsed.len(), 2);
    assert!(!first.outcome_path().exists());

    let target = root.path().join("target.json");
    std::fs::write(&target, "x").unwrap();
    let linked = root.path().join("linked");
    std::fs::create_dir(&linked).unwrap();
    std::os::unix::fs::symlink(
        &target,
        linked.join(format!("{RECEIPT_STEM}.outcome.jsonl")),
    )
    .unwrap();
    assert!(append_outcome(
        &linked.join(format!("{RECEIPT_STEM}.outcome.jsonl")),
        &OutcomeLine::HelperFinished
    )
    .is_err());
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "x");
}
