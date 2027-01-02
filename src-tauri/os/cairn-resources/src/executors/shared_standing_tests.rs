use super::memory::render_standing_memory;
use super::text::bytes;
use cairn_common::executor_protocol::{MachineMemory, SharedHostMemory};
use cairn_common::wire_vocabulary::{Measurement, ServiceBounds};
#[test]
fn rendered_effective_standing_uses_the_placement_capacity_and_bound() {
    const GIB: u64 = 1 << 30;
    let mut executor = super::tests::inspection("publisher", false);
    executor.health.machine.memory = Measurement::measured(
        1,
        MachineMemory {
            total_bytes: 128 * GIB,
            available_bytes: 100 * GIB,
        },
    );
    executor.health.memory_record.standing_bytes = Some(110 * GIB);
    executor.health.advertisement.capabilities.service_bounds = Some(ServiceBounds {
        memory_max_bytes: Some(64 * GIB),
        ..Default::default()
    });
    executor.shared_host_memory = Some(SharedHostMemory {
        group_id: "host".into(),
        member_executor_ids: vec!["general-id".into(), "publisher-id".into()],
        member_names: std::collections::BTreeMap::from([
            ("general-id".into(), "general".into()),
            ("publisher-id".into(), "publisher".into()),
        ]),
        effective_standing_bytes: Some(10 * GIB),
        coverage_ms: 3_600_000,
        newest_sample_age_ms: Some(20),
        basis: "private anonymous sampled".into(),
        fallback_reason: None,
    });
    let rendered = render_standing_memory(&executor);
    let capacity = cairn_fleet::placement_facts::single_process_capacity(
        128 * GIB,
        Some(10 * GIB),
        None,
        Some(64 * GIB),
    );
    assert!(
        rendered.contains(&format!("One process can have: {}", bytes(capacity))),
        "{rendered}"
    );
    assert!(rendered.contains("110.0 GiB"), "{rendered}");
    assert!(
        rendered.contains("[general](cairn://executors/general)"),
        "{rendered}"
    );
    assert!(
        rendered.contains("may include sibling Cairn work"),
        "{rendered}"
    );
    let shared = executor.shared_host_memory.as_mut().unwrap();
    shared.effective_standing_bytes = Some(110 * GIB);
    shared.fallback_reason = Some("member disconnected".into());
    let rendered = render_standing_memory(&executor);
    assert!(rendered.contains("member disconnected"), "{rendered}");
    assert!(rendered.contains(&bytes(18 * GIB)), "{rendered}");
    for platform in ["macos", "windows"] {
        let reason = format!(
            "member publisher-id uses {platform}; the shared-memory collector is Linux-only"
        );
        executor
            .shared_host_memory
            .as_mut()
            .unwrap()
            .fallback_reason = Some(reason.clone());
        let rendered = render_standing_memory(&executor);
        assert!(rendered.contains(&reason), "{rendered}");
    }
}

#[test]
fn ungrouped_standing_keeps_its_meaning_without_a_sibling_clause() {
    const GIB: u64 = 1 << 30;
    let mut executor = super::tests::inspection("solo", false);
    executor.health.machine.memory = Measurement::measured(
        1,
        MachineMemory {
            total_bytes: 64 * GIB,
            available_bytes: 40 * GIB,
        },
    );
    executor.health.memory_record.standing_bytes = Some(12 * GIB);
    executor.shared_host_memory = None;
    let rendered = render_standing_memory(&executor);
    assert!(
        rendered.contains(&format!("One process can have: {}", bytes(52 * GIB))),
        "{rendered}"
    );
    assert!(
        rendered.contains("12.0 GiB (the most over the last"),
        "{rendered}"
    );
    assert!(
        rendered.contains("neither Cairn's work nor the executor"),
        "{rendered}"
    );
    assert!(!rendered.contains("sibling"), "{rendered}");
}
