use super::super::sanitize::Sanitizer;
use super::profiles::{add_profile_evidence, index_profile_sources, warmth_classes, ProfileSource};
use cairn_common::executor_protocol::PlacementWorkClass;
use cairn_db::turso::Value;

fn source(at: u64, finished: u64, duration: u64, warm: bool) -> ProfileSource {
    ProfileSource {
        identity: "identity".into(),
        context: "device:executor".into(),
        os: "linux".into(),
        arch: "x86_64".into(),
        toolchain: "rust".into(),
        class: PlacementWorkClass::ReviewChecks,
        at,
        finished,
        duration,
        warm: Some(warm),
    }
}
fn profile(warm: &str, updated: u64, durations: &str) -> Vec<Value> {
    vec![
        Value::Text("identity".into()),
        Value::Text("device:executor".into()),
        Value::Text(warm.into()),
        Value::Integer(updated as i64),
        Value::Text(durations.into()),
        Value::Text("linux".into()),
        Value::Text("x86_64".into()),
        Value::Text("rust".into()),
    ]
}
#[test]
fn only_fully_attributed_profile_windows_supply_warmth() {
    let sources = [
        source(1900, 2000, 100, true),
        source(3800, 4000, 200, false),
    ];
    let sources = index_profile_sources(&sources);
    let profiles = vec![
        profile("preparedWarmSlot", 2000, "[100]"),
        profile("cold", 4000, "[200]"),
    ];
    let mut sanitizer = Sanitizer::new([1; 32], "v".into(), "sha".into());
    let mut evidence = Vec::new();
    add_profile_evidence(
        &profiles,
        1000,
        5000,
        &sources,
        &mut evidence,
        &mut sanitizer,
    )
    .unwrap();
    assert!(warmth_classes(&evidence).contains("reviewChecks"));
    assert_eq!(evidence.len(), 2);
    let mut crossing = Vec::new();
    add_profile_evidence(
        &profiles,
        3000,
        5000,
        &sources,
        &mut crossing,
        &mut sanitizer,
    )
    .unwrap();
    assert!(warmth_classes(&crossing).is_empty());
    let mut unattributed = Vec::new();
    add_profile_evidence(
        &[profile("preparedWarmSlot", 2000, "[50,100]")],
        1000,
        5000,
        &sources,
        &mut unattributed,
        &mut sanitizer,
    )
    .unwrap();
    assert!(
        unattributed.is_empty(),
        "newest timestamp must not admit undated old samples"
    );
}
