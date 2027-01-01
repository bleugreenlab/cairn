use cairn_core::internal::node_scratch::holders::{affinity_among, by_machine, ScratchHolder};

fn holder(process: &str, executor_id: &str) -> ScratchHolder {
    ScratchHolder {
        process: process.into(),
        executor_id: executor_id.into(),
        job_id: "job".into(),
    }
}

fn name(id: &str) -> String {
    format!("**{id}**")
}

fn machines() -> Vec<(String, Vec<ScratchHolder>)> {
    by_machine(vec![
        holder("terminal `dev`", "a"),
        holder("terminal `test`", "b"),
        holder("REPL `py`", "a"),
    ])
}

#[test]
fn the_warmer_holder_wins_when_both_can_take_the_batch() {
    let machines = machines();
    let price = |id: &str| if id == "a" { 900 } else { 0 };
    let chosen = affinity_among(&machines, |_| true, price, None, name).unwrap();
    assert_eq!(chosen.executor_id.as_deref(), Some("b"));
}

#[test]
fn equally_warm_holders_prefer_the_batchs_own_environment_then_the_first_found() {
    let machines = machines();
    let own = affinity_among(&machines, |_| true, |_| 0, Some("b"), name).unwrap();
    assert_eq!(own.executor_id.as_deref(), Some("b"));
    let first = affinity_among(&machines, |_| true, |_| 0, None, name).unwrap();
    assert_eq!(first.executor_id.as_deref(), Some("a"));
}
