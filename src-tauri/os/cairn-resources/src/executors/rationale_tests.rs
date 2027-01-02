use cairn_common::executor_protocol::{
    DeclineReason, ReservationRationale, MIN_CONFIDENT_RESERVATION_SAMPLES,
};

use super::placement::describe_rationale;
use super::placement_journal::render_queued_account;
use cairn_common::executor_protocol::{ReservationFallback, ResourceReservation};

fn rationale(sample_count: u64, declared: Option<u32>) -> ReservationRationale {
    ReservationRationale {
        stated_admission: None,
        declared_concurrency_units: declared,
        profile_key: Some("check:rust".into()),
        profile_context: "device:executor on macos/aarch64 with toolchains [rust]".into(),
        sample_count,
        upper_peak_rss_bytes: Some(1_600),
        upper_disk_growth_bytes: Some(3_200),
        upper_duration_ms: Some(5_000),
        prior: ResourceReservation::default(),
        headroom_percent: 25,
        fallback: (sample_count < MIN_CONFIDENT_RESERVATION_SAMPLES)
            .then_some(ReservationFallback::BelowConfidenceFloor),
        memory_kill: None,
        slot_price: None,
        class_prior: None,
        unreadable_memory: Vec::new(),
    }
}

#[test]
fn placement_rationale_names_unreadable_memory_evidence() {
    let mut rationale = rationale(0, None);
    rationale
        .unreadable_memory
        .push(cairn_common::executor_protocol::MemoryEvidenceFailure {
            query: "fleet_prior".into(),
            error_class: "schema".into(),
            error: "no such column: upper_disk_delta_bytes".into(),
        });
    let rendered = describe_rationale(&rationale);
    assert!(
        rendered.contains("memory evidence unreadable: fleet_prior (schema:"),
        "{rendered}"
    );
}

#[test]
fn a_queued_requests_account_names_this_machines_refusal_and_its_room() {
    let mut executor = super::tests::inspection("bgsrv-ub", false);
    executor.captured_at_unix_ms = 60_000;
    let refusal = "memory short: owed 6.5 GiB + 2.0 GiB for this request > available 6.4 GiB";
    let refused = cairn_fleet::placement_state::CheckDispatchPhase::Placing {
        since_unix_ms: 0,
        declines: vec![cairn_fleet::placement_state::CheckDispatchDecline {
            executor_name: "bgsrv-ub".into(),
            reason: DeclineReason::Pressure,
            detail: Some(refusal.into()),
            at_unix_ms: 30_000,
            room_seq: Some(41),
        }],
        placement: None,
        turn: None,
    };
    let rendered = render_queued_account(&executor, "78a872da", &refused);
    assert!(
            rendered.contains(&format!(
                "- Its latest refusal here, 30s ago: bgsrv-ub (host pressure: {refusal}; under its room #41)\n"
            )),
            "{rendered}"
        );
}
