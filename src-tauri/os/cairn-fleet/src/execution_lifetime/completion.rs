use super::BatchPace;
use crate::connection::SelectedExecutor;
use crate::resource_profiles;
use crate::runtime::FleetRuntime;
use cairn_common::executor_protocol::CellOutcome;
use std::sync::Arc;

pub struct CompletionObservation<'a> {
    pub db: Arc<cairn_core_base::storage::LocalDb>,
    pub selected: &'a SelectedExecutor,
    pub request: &'a cairn_common::executor_protocol::CellRequest,
    pub source_store: Option<&'a std::path::Path>,
    pub profile_identity: Option<&'a cairn_common::executor_protocol::CommandResourceIdentity>,
    pub profile_context: &'a crate::resource_profiles::ProfileContext,
    pub request_suite: Option<&'a str>,
    pub batch_suites: &'a [crate::reservation_plan::BatchSuite],
    pub batch_items_share_the_machine: bool,
}

impl<H> FleetRuntime<H> {
    pub(super) async fn learn_command_completion(
        &self,
        input: CompletionObservation<'_>,
        outcome: &CellOutcome,
    ) -> Option<BatchPace> {
        let CompletionObservation {
            db,
            selected,
            request,
            source_store,
            profile_identity,
            profile_context,
            request_suite,
            batch_suites,
            batch_items_share_the_machine,
        } = input;
        let mut pace = None;
        if let CellOutcome::Completed { .. } = outcome {
            self.learn_resident_kills(db.clone(), &selected.executor_id, profile_context)
                .await;
        }
        if let CellOutcome::Completed {
            output,
            metadata,
            exit_code,
            timed_out,
            ..
        } = outcome
        {
            let committed_at_unix_ms = Box::pin(crate::resource_profiles::source_committed_at(
                source_store,
                &request.base_commit,
            ))
            .await;
            use crate::check_declaration::SuiteLearning;
            let source = |began_on_the_cell, learning| crate::resource_profiles::CompletedSource {
                committed_at_unix_ms,
                began_on_the_cell,
                representative_class_compile: learning == SuiteLearning::Representative,
            };
            if batch_suites.is_empty() {
                if let Some(identity) = profile_identity {
                    record_command_outcome(
                        db.clone(),
                        identity,
                        &profile_context.os,
                        &selected.executor_id,
                        crate::reliability::CommandOutcome::classify(
                            *exit_code,
                            *timed_out,
                            metadata.stop.as_ref(),
                            crate::check_declaration::declared_empty_selection(output),
                        ),
                        metadata.duration_ms,
                        metadata.finished_at_unix_ms,
                    )
                    .await;
                }
                crate::resource_profiles::observe_memory_kill(
                    db.clone(),
                    profile_identity,
                    profile_context,
                    metadata,
                )
                .await;
                let kind = crate::resource_profiles::CompletionKind::classify(
                    *exit_code == Some(0) && !*timed_out,
                    output,
                );
                let (learned_identity, learned_suite) = crate::resource_profiles::learned_as(
                    &request.project_id,
                    profile_identity,
                    request_suite,
                    request.command_class,
                    output,
                );
                let learning = if learned_identity
                    .as_ref()
                    .is_some_and(|identity| identity.suite.is_some())
                {
                    SuiteLearning::Attributable
                } else {
                    SuiteLearning::for_shell(
                        &request.command,
                        request.command_class,
                        None,
                        &request.env,
                    )
                };
                crate::resource_profiles::observe_suite_with_budget(
                    db.clone(),
                    learning.suite(learned_suite.as_deref()),
                    request.command_class,
                    profile_context,
                    metadata,
                    kind,
                    resource_profiles::MachineAdmission {
                        memory_brake: selected.memory_brake,
                        batch_siblings: 0,
                    },
                    source(true, learning),
                    selected.capabilities.memory_budget_bytes,
                )
                .await;
                crate::resource_profiles::observe_completed(
                    db,
                    learned_identity.as_ref(),
                    request.command_class,
                    profile_context,
                    metadata,
                    kind,
                    source(true, SuiteLearning::Attributable),
                )
                .await;
            } else if let Ok(items) = serde_json::from_str::<
                Vec<cairn_common::executor_protocol::ProcessBatchItemOutcome>,
            >(output)
            {
                // WHY: Snapshot predictions before this completion can train their profiles.
                let mut expected_ms = Vec::with_capacity(items.len());
                for (suite, item) in batch_suites.iter().zip(&items) {
                    expected_ms.push(match &suite.identity {
                        Some(identity) => {
                            crate::resource_profiles::learned_expectation(
                                db.clone(),
                                identity,
                                profile_context,
                                &metadata.for_batch_item(item),
                            )
                            .await
                        }
                        None => None,
                    });
                }
                if batch_suites.iter().any(|suite| suite.identity.is_some()) {
                    pace = Some(BatchPace {
                        lowered: selected.colocated,
                        expected_ms,
                    });
                }
                let machine = resource_profiles::MachineAdmission {
                    memory_brake: selected.memory_brake,
                    batch_siblings: if batch_items_share_the_machine {
                        items.len().saturating_sub(1) as u32
                    } else {
                        0
                    },
                };
                let began_on_the_cell = |index: usize| index == 0 && !batch_items_share_the_machine;
                let learned: Vec<_> = items
                    .iter()
                    .zip(batch_suites)
                    .map(|(item, suite)| {
                        crate::resource_profiles::learned_as(
                            &request.project_id,
                            suite.identity.as_ref(),
                            suite.suite.as_deref(),
                            suite.class,
                            &item.body,
                        )
                    })
                    .collect();
                for (index, (item, suite)) in items.iter().zip(batch_suites).enumerate() {
                    if item.suspended {
                        continue;
                    }
                    let learning = suite.learning;
                    crate::resource_profiles::observe_suite_with_budget(
                        db.clone(),
                        learning.suite(learned[index].1.as_deref()),
                        suite.class,
                        profile_context,
                        &metadata.for_batch_item(item),
                        crate::resource_profiles::CompletionKind::classify(
                            item.succeeded && !item.timed_out,
                            &item.body,
                        ),
                        machine,
                        source(began_on_the_cell(index), learning),
                        selected.capabilities.memory_budget_bytes,
                    )
                    .await;
                }
                for (index, (suite, item)) in batch_suites.iter().zip(items).enumerate() {
                    let Some(identity) = &suite.identity else {
                        continue;
                    };
                    let item_meta = metadata.for_batch_item(&item);
                    if !item.suspended {
                        record_command_outcome(
                            db.clone(),
                            identity,
                            &profile_context.os,
                            &selected.executor_id,
                            crate::reliability::CommandOutcome::classify(
                                item.exit_code,
                                item.timed_out,
                                item.stop.as_ref(),
                                crate::check_declaration::declared_empty_selection(&item.body),
                            ),
                            Some(item.duration_ms),
                            item.finished_at_unix_ms,
                        )
                        .await;
                    }
                    let kind = crate::resource_profiles::CompletionKind::classify(
                        item.succeeded && !item.timed_out && !item.suspended,
                        &item.body,
                    );
                    crate::resource_profiles::observe_memory_kill(
                        db.clone(),
                        Some(identity),
                        profile_context,
                        &item_meta,
                    )
                    .await;
                    crate::resource_profiles::observe_completed(
                        db.clone(),
                        learned[index].0.as_ref(),
                        suite.class,
                        profile_context,
                        &item_meta,
                        kind,
                        source(began_on_the_cell(index), SuiteLearning::Attributable),
                    )
                    .await;
                }
            }
        }
        pace
    }
}

#[allow(clippy::too_many_arguments)]
async fn record_command_outcome(
    db: Arc<cairn_core_base::storage::LocalDb>,
    identity: &cairn_common::executor_protocol::CommandResourceIdentity,
    os: &str,
    executor_id: &str,
    outcome: Option<crate::reliability::CommandOutcome>,
    duration_ms: Option<u64>,
    finished_at_unix_ms: u64,
) {
    let Some(outcome) = outcome else {
        return;
    };
    if let Err(error) = crate::reliability::record(
        db,
        identity,
        os,
        executor_id,
        &outcome,
        duration_ms,
        finished_at_unix_ms,
    )
    .await
    {
        tracing::warn!(%executor_id, %error, "could not record a command outcome");
    }
}
