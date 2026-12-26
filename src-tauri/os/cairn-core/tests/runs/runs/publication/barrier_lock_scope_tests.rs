// WHY: The source-order test covers batch settlement's lock boundary without
// requiring a settlement harness.
#[test]
fn the_barrier_releases_the_store_lock_before_any_routed_arm_finalizes() {
    let source = include_str!("../../../../src/runs/publication.rs");
    let start = source
        .find("async fn prepared_barrier(")
        .expect("the prepared barrier");
    let body = &source[start..];
    let body = &body[..body.find("\n}\n").expect("the barrier's body ends")];
    let landing = body
        .find("land_prepared_slot_delta(")
        .expect("the barrier lands a prepared delta under its guard");
    let release = landing
        + body[landing..]
            .find("drop(guard);")
            .expect("the barrier releases its guard after landing");
    let returned = release
        + body[release..]
            .find("PreparedBarrier {")
            .expect("and only then returns");
    assert!(landing < release && release < returned);
    assert!(!body.contains("finalize_delta_receipt("));
    assert!(!body.contains("climb_landing_rungs("));
    let settlement = include_str!("../../../../src/runs/batches/settlement.rs");
    let settle = settlement
        .find("let (routed, barrier_drained, barrier_sealed) = logical_commit_barrier(")
        .expect("settlement publishes through the prepared barrier");
    let arms = settle
        + settlement[settle..]
            .find("match routed {")
            .expect("the routed arms follow the barrier");
    let finalize = arms
        + settlement[arms..]
            .find("finalize_delta_receipt(")
            .expect("routed arms finalize receipts");
    assert!(settle < arms && arms < finalize);
}
