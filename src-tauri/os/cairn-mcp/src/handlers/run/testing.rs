use super::placement::BatchPlacement;
use cairn_common::executor_protocol::{ExecutorSelector, MutationPolicy};
use cairn_core::internal::runs::batches::occupancy;
use cairn_core::internal::runs::batches::records::BatchResidence;
use cairn_core::internal::runs::batches::types::RunSpec;

pub fn named(name: &str) -> ExecutorSelector {
    ExecutorSelector {
        name: Some(name.into()),
        ..ExecutorSelector::default()
    }
}

pub fn test_placement(commit_present: bool) -> BatchPlacement {
    let mut template =
        cairn_core::internal::runs::publication::testing::identity_request("project", "project");
    template.mutation_policy = MutationPolicy::AllowDelta;
    template.executor = Some(named("local"));
    BatchPlacement {
        template,
        environment: None,
        residence: BatchResidence::Home,
        commit_present,
        capacity_wait_budget: None,
        ceiling_horizon_unix_ms: u64::MAX,
        node_default: false,
        home_selector: None,
        hermetic_pin: None,
        hosted_work: cairn_fleet::candidate::HostedWork::floor(),
    }
}

pub fn shell(timeout: Option<u32>) -> (String, Result<RunSpec, String>) {
    (
        "shell".into(),
        Ok(RunSpec::Shell {
            admission: None,
            command: "true".into(),
            args: Vec::new(),
            timeout,
        }),
    )
}

pub fn busy_home() -> occupancy::Occupant {
    occupancy::Occupant {
        request_id: "batch-uuid-1".into(),
        handle: "cairn:~/batches/1".into(),
        executor_id: Some("bgsrv-mac".into()),
    }
}
