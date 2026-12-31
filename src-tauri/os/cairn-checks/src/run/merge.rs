use super::*;

#[doc(hidden)]
pub fn merge_batch_executor(
    items: &[PlannedCheckBatchItem],
) -> Result<Option<ExecutorSelector>, String> {
    crate::check_placement::merge_executor_selectors(
        &mut items.iter().filter_map(|item| item.executor.as_ref()),
    )
}

pub fn merge_batch_verdict_platforms(
    items: &[PlannedCheckBatchItem],
) -> Result<Vec<String>, String> {
    let mut merged: Option<Vec<String>> = None;
    for item in items {
        if item.verdict_platforms.is_empty() {
            continue;
        }
        merged = Some(match merged {
            None => item.verdict_platforms.clone(),
            Some(current) => cairn_common::wire_vocabulary::intersect_platforms(
                &current,
                &item.verdict_platforms,
            ),
        });
        if merged.as_ref().is_some_and(|merged| merged.is_empty()) {
            return Err(format!(
                "checks batched together count their verdicts from disjoint platforms: {} counts only {}, which no other check in this batch shares",
                item.name,
                item.verdict_platforms.join(", ")
            ));
        }
    }
    Ok(merged.unwrap_or_default())
}

pub fn merge_batch_selector(
    items: &[PlannedCheckBatchItem],
) -> Result<(Option<ExecutorSelector>, Vec<String>), String> {
    let verdict_platforms = merge_batch_verdict_platforms(items)?;
    let executor = merge_batch_executor(items)?
        .map(|mut selector| {
            if !verdict_platforms.is_empty()
                && !verdict_platforms
                    .iter()
                    .any(|platform| platform.eq_ignore_ascii_case("macos"))
                && !items.iter().any(|item| {
                    crate::run::wire::item_cross_verdict_targets(item)
                        .iter()
                        .any(|target| target.host_os.eq_ignore_ascii_case("macos"))
                })
            {
                selector.requires_macos_nested_sandbox_write = false;
            }
            selector
        })
        .filter(|selector| !selector.is_empty());
    Ok((executor, verdict_platforms))
}

pub fn merge_batch_avoid(items: &[PlannedCheckBatchItem]) -> Result<Vec<String>, String> {
    let items: Vec<_> = items
        .iter()
        .map(|item| {
            (
                item.name.as_str(),
                item.infra_scopes.environments.as_slice(),
                item.avoid_executor_ids.as_slice(),
            )
        })
        .collect();
    crate::check_placement::merge_batch_avoid(&items)
}

pub enum BatchWireRefusal {
    Configuration(String),
    NoSingleMachine(String),
}

impl std::fmt::Display for BatchWireRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Configuration(error) | Self::NoSingleMachine(error) => f.write_str(error),
        }
    }
}

pub fn planned_batch_wire(
    batch: &PlannedCheckBatchRequest,
    request_id: String,
    attempt_id: String,
) -> Result<crate::run::wire::CheckBatchWire, BatchWireRefusal> {
    if batch.mutation_policy == MutationPolicy::PureVerdict && batch.items.len() != 1 {
        return Err(BatchWireRefusal::Configuration(format!(
            "a verdict request carries exactly one suite, not {}",
            batch.items.len()
        )));
    }
    let sealed_workspace_check = batch
        .items
        .first()
        .and_then(|item| item.sealed_workspace_check.clone());
    if batch
        .items
        .iter()
        .any(|item| item.sealed_workspace_check != sealed_workspace_check)
    {
        return Err(BatchWireRefusal::Configuration(
            "checks in one batch name different sealed configurations".into(),
        ));
    }
    let (executor, verdict_platforms) =
        merge_batch_selector(&batch.items).map_err(BatchWireRefusal::Configuration)?;
    let avoided_executor_ids =
        merge_batch_avoid(&batch.items).map_err(BatchWireRefusal::NoSingleMachine)?;
    let mut wire = build_check_batch_wire(
        batch,
        request_id,
        attempt_id,
        executor,
        verdict_platforms,
        avoided_executor_ids,
    );
    wire.request.sealed_workspace_check = sealed_workspace_check;
    Ok(wire)
}
