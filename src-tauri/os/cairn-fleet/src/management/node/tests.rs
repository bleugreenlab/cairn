use super::*;

#[test]
fn node_approval_summary_discloses_tool_store_activation() {
    let target = NodeTarget {
        executor_id: "executor-id".into(),
        device_id: "device-id".into(),
        name: "node".into(),
        host: "node.example".into(),
        ssh_user: "dev".into(),
    };
    let options = NodeOptions {
        tool_store: true,
        ..Default::default()
    };
    assert!(node_approval_summary(&target, &options).contains("quota-bound package store"));
    assert!(!node_approval_summary(&target, &NodeOptions::default()).contains("package store"));
}

#[test]
fn node_approval_summary_describes_explicit_gpu_memory_reserve() {
    let target = NodeTarget {
        executor_id: "executor-id".into(),
        device_id: "device-id".into(),
        name: "cohost".into(),
        host: "cohost.example".into(),
        ssh_user: "dev".into(),
    };
    let summary = |gpu_memory_reserve_gib| {
        node_approval_summary(
            &target,
            &NodeOptions {
                gpu_memory_reserve_gib,
                ..Default::default()
            },
        )
    };
    assert!(!summary(None).contains("GPU"));
    assert!(summary(Some(96)).contains(
        "This keeps 96 GiB of system RAM outside the co-host's resource partition for GPU use."
    ));
    assert!(summary(Some(0)).contains("This clears the GPU memory reserve (0 GiB)."));
}
