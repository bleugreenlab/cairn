use cairn_common::executor_protocol::StorageStopEvidence;

use super::recovery::terminal_storage_reason;
use super::session::delivery_completes_a_command;

#[test]
fn storage_attempt_does_not_claim_a_verified_exit() {
    let evidence: StorageStopEvidence = serde_json::from_value(serde_json::json!({
        "stage": "runtimeGuard",
        "kind": "runtimeFloor",
        "volumeId": "home-device",
        "sampledRoot": "/volume/sample",
        "freeBytes": 80,
        "thresholdBytes": 100,
        "attribution": "protectiveUnknown",
        "survivors": [],
        "unobservableDescendants": true
    }))
    .unwrap();

    let attempted = terminal_storage_reason(&evidence, false);
    let verified = terminal_storage_reason(&evidence, true);
    assert!(attempted.contains("could not verify its exit"));
    assert!(!attempted.contains("Terminal exit verified"));
    assert!(verified.contains("Terminal exit verified"));
    for reason in [attempted, verified] {
        assert!(reason.contains("filesystem sampled at \"/volume/sample\""));
        assert!(reason.contains("80 bytes free, 100 bytes required"));
        assert!(reason.contains("could not verify that the workload was quiet"));
        assert!(reason.contains("free space on that filesystem"));
    }
}

#[test]
fn a_submitted_append_delivers_a_command_whatever_it_ends_with() {
    assert!(delivery_completes_a_command("cargo check", true));
}

#[test]
fn raw_input_that_closes_the_line_itself_delivers_a_command() {
    assert!(delivery_completes_a_command("cargo check\n", false));
    assert!(delivery_completes_a_command("cargo check\r", false));
}

#[test]
fn a_paste_whose_last_line_is_partial_still_delivers_its_complete_lines() {
    assert!(delivery_completes_a_command("cargo check\npartial", false));
}

#[test]
fn a_partial_line_delivers_nothing_and_resolves_no_head() {
    assert!(!delivery_completes_a_command("cargo che", false));
}
