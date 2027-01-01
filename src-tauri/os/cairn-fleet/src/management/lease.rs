use super::*;
use crate::leases::Holder;

pub fn machine_of(orch: &dyn ManagementHost, reference: &str) -> Result<(String, String), String> {
    let executor_id = resolve_executor_reference(orch, reference)?;
    let machine = public_name(orch, &executor_id);
    Ok((executor_id, machine))
}

pub fn lease_request(
    orch: &dyn ManagementHost,
    executor_id: &str,
    machine: &str,
    asker: &Holder,
    run_id: &str,
    reason: &str,
) -> cairn_common::authorization::AuthorityRequest {
    use cairn_common::authorization::{
        ActDigest, AuthorityAction, AuthorityMutation, AuthorityPlace, AuthorityRequest,
        AuthorityScope,
    };
    let runner = orch.runner_device_id();
    let device = executor_device_id(orch, executor_id);
    let act = ActDigest::of("executor.lease", |encoder| {
        encoder.field("runner", &runner);
        encoder.field("executor", executor_id);
        encoder.field("device", &device);
        encoder.field("node", &asker.node_uri);
        encoder.field("reason", reason);
    });
    let project = asker
        .node_uri
        .strip_prefix("cairn://p/")
        .and_then(|rest| rest.split('/').next())
        .unwrap_or(&asker.project_id)
        .to_string();
    AuthorityRequest::new(
        AuthorityScope::new(
            AuthorityPlace::Executor {
                runner_device_id: runner,
                executor_id: executor_id.to_string(),
                device_id: device,
            },
            AuthorityAction::Lease,
        ),
        AuthorityMutation::Create,
        format!(
            "{project} wants {machine} to itself: {reason} (asked by {})",
            asker.node_uri
        ),
    )
    .with_act(act)
    .with_holder(cairn_common::standing_grant::HolderFacts {
        project_id: asker.project_id.clone(),
        run_id: run_id.to_string(),
        thread_id: asker.thread_id.clone(),
        issue: None,
    })
}
