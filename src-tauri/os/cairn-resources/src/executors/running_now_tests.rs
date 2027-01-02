use super::running::render_running_now;
use cairn_common::executor_protocol::{
    BuildJobs, CellCommandClass, ExecutingCellRequest, FleetSnapshot,
};

#[test]
fn same_suite_lanes_carry_their_own_runner_identities() {
    use super::attribution::{RunningAttribution, RunningAttributions};
    let mut snapshot = running(None);
    let mut other = snapshot.executing_requests[0].clone();
    other.cell_id = "slot-104".into();
    other.request_id = "other-request".into();
    other.attempt_id = "other-attempt".into();
    snapshot.executing_requests.push(other);
    let mut attributions = RunningAttributions::new();
    for (request, attempt, issue, commit, handle) in [
        ("request", "attempt", 6151, "aaaaaaaaaaaa1111", 11_u64),
        (
            "other-request",
            "other-attempt",
            6411,
            "bbbbbbbbbbbb2222",
            12,
        ),
    ] {
        attributions.insert(
            (request.into(), attempt.into()),
            RunningAttribution {
                owner: Some(format!("cairn://p/cairn/{issue}/1/builder")),
                project: Some("cairn".into()),
                commit: Some(commit.into()),
                suites: vec!["rust-tests".into()],
                handles: vec![handle],
            },
        );
    }
    let mut executor = super::tests::inspection("fedora", false);
    executor.occupancy = snapshot.clone();
    let rendered = super::machine::render_executor_with_kills(
        &executor,
        None,
        &cairn_fleet::Fleet::default(),
        &[],
        &attributions,
    );
    for (slot, issue, commit, short, handle, other_handle) in [
        ("slot-103", 6151, "aaaaaaaaaaaa1111", "aaaaaaaaaaaa", 11, 12),
        ("slot-104", 6411, "bbbbbbbbbbbb2222", "bbbbbbbbbbbb", 12, 11),
    ] {
        let row = rendered
            .lines()
            .find(|line| line.starts_with(&format!("- {slot}:")))
            .unwrap();
        assert!(row.contains(&format!("[rust-tests@{short}](cairn://p/cairn/check-results/{commit}?suite=rust-tests&environment=current)")), "{row}");
        let owner = format!("cairn://p/cairn/{issue}/1/builder");
        assert!(row.contains(&format!("[{owner}]({owner})")), "{row}");
        assert!(
            row.contains(&format!(
                "[{handle}](cairn://p/cairn/check-requests/{handle})"
            )),
            "{row}"
        );
        assert!(
            !row.contains(&format!("check-requests/{other_handle}")),
            "{row}"
        );
    }
    snapshot.executing_requests[0].attempt_id = "new-attempt".into();
    let rendered = super::running::render_running_now_with_attribution(
        &snapshot,
        None,
        60_000,
        &cairn_fleet::Fleet::default(),
        &attributions,
    );
    assert!(!rendered
        .lines()
        .find(|line| line.starts_with("- slot-103:"))
        .unwrap()
        .contains("check-a"));
}

const GIB: u64 = 1 << 30;

pub(super) fn running(build_jobs: Option<BuildJobs>) -> FleetSnapshot {
    FleetSnapshot {
        executing_requests: vec![ExecutingCellRequest {
            executor_id: String::new(),
            cell_id: "slot-103".into(),
            request_id: "request".into(),
            attempt_id: "attempt".into(),
            owner: None,
            command_class: CellCommandClass::CargoTest,
            command: "bun run test:rust:tiered".into(),
            started_at_unix_ms: 0,
            process_ids: vec![1],
            priority: None,
            subscriber_count: 1,
            resource_reservation: Default::default(),
            learned_estimate: None,
            command_resource_identity: None,
            live_usage: None,
            build_jobs,
            adopted: None,
            memory_phase: None,
            standalone: false,
        }],
        ..FleetSnapshot::default()
    }
}

#[test]
fn a_request_finishing_after_its_commands_is_listed_with_its_phase() {
    use cairn_common::executor_protocol::{FinishingCellRequest, FinishingPhase};
    let snapshot = FleetSnapshot {
        finishing_requests: vec![FinishingCellRequest {
            cell_id: "slot-7".into(),
            request_id: "e891a0ee".into(),
            attempt_id: "53b6178b".into(),
            command: "bun run check:rust".into(),
            phase: FinishingPhase::ScratchWriteBack,
            commands_exited_at_unix_ms: 0,
            phase_since_unix_ms: 30_000,
        }],
        ..FleetSnapshot::default()
    };
    let rendered = render_running_now(&snapshot, None, 60_000, &cairn_fleet::Fleet::default());
    assert!(
            rendered.contains(
                "- slot-7: `bun run check:rust` (request e891a0ee): finishing: node scratch write-back for "
            ),
            "{rendered}"
        );
}

#[test]
fn running_rows_carry_their_class_and_an_adopted_build_names_its_label() {
    use cairn_common::executor_protocol::{AdoptedTree, LiveUsageSample, MeasurementQuality};
    let mut snapshot = running(None);
    let build = &mut snapshot.executing_requests[0];
    build.cell_id = String::new();
    build.request_id = "rebuild:attempt-9:build".into();
    build.attempt_id = "attempt-9".into();
    build.command_class = CellCommandClass::ReleaseBuild;
    build.command = "rebuild build: bun run tauri build --bundles app".into();
    build.adopted = Some(AdoptedTree {
        label: "computer.cairn.rebuild".into(),
        leader_pid: 4242,
    });
    build.live_usage = Some(LiveUsageSample {
        window_cpu_ms: 49_000,
        window_ms: 5_000,
        resident_bytes: Some(14 * GIB),
        measured_at_unix_ms: 58_000,
        quality: MeasurementQuality::Sampled,
        quiet_window: None,
        windows_quiet_tree: None,
        scheduling: None,
    });
    let rendered = render_running_now(&snapshot, None, 60_000, &cairn_fleet::Fleet::default());
    assert!(
            rendered.contains(
                "- computer.cairn.rebuild, pid 4242 (adopted, not a cell): `rebuild build: bun run tauri build --bundles app` [releaseBuild] (attempt attempt-9, started"
            ),
            "{rendered}"
        );
}
