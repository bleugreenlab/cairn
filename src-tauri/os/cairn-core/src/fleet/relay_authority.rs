#[cfg(any(test, feature = "test-utils"))]
use super::output_guard;
use super::Fleet;
use crate::fleet::*;
#[cfg(feature = "test-utils")]
use cairn_common::executor_protocol::CellRequest;
#[cfg(any(test, feature = "test-utils"))]
use cairn_fleet::callback_sink::BatchLink;
#[cfg(any(test, feature = "test-utils"))]
use cairn_fleet::callback_sink::RunnerContextExecutorBinding;
#[cfg(any(test, feature = "test-utils"))]
use cairn_fleet::callback_sink::{RunnerCallbackContext, RunnerContextEntry};

pub trait RelayAuthorityFleetExt {
    #[cfg(feature = "test-utils")]
    fn send_linked_launch_for_test(
        &self,
        executor_id: &str,
        generation: u64,
        request: &CellRequest,
        message: cairn_common::executor_protocol::ExecutorMessage,
    ) -> Result<(), String>;
    #[cfg(any(test, feature = "test-utils"))]
    fn admit_bound_batch_context_for_test(
        &self,
        runner_context_id: &str,
        executor_id: &str,
        generation: u64,
        request_id: &str,
        attempt_id: &str,
        run_id: &str,
    );
    fn reports_resident_output_end(
        &self,
        holder: &cairn_common::executor_protocol::ResidencyHolder,
    ) -> bool;
}

impl RelayAuthorityFleetExt for Fleet {
    #[cfg(feature = "test-utils")]
    fn send_linked_launch_for_test(
        &self,
        executor_id: &str,
        generation: u64,
        request: &CellRequest,
        message: cairn_common::executor_protocol::ExecutorMessage,
    ) -> Result<(), String> {
        let selected = {
            let connections = self.lock_connections();
            let entry = connections.get(executor_id).ok_or("executor missing")?;
            if entry.generation != generation {
                return Err("executor generation changed".into());
            }
            cairn_fleet::connection::selected_executor(entry)
        };
        self.send_new_admission(&selected, request, true, message)
            .map_err(|error| error.diagnostic)
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn admit_bound_batch_context_for_test(
        &self,
        runner_context_id: &str,
        executor_id: &str,
        generation: u64,
        request_id: &str,
        attempt_id: &str,
        run_id: &str,
    ) {
        self.runner_contexts.lock().unwrap().insert(
            runner_context_id.to_string(),
            RunnerContextEntry::new(
                runner_context_id,
                &format!("{request_id}:{attempt_id}"),
                RunnerCallbackContext {
                    request: Some(cairn_common::protocol::CallbackRequest {
                        run_id: Some(run_id.to_string()),
                        ..Default::default()
                    }),
                    run_context: None,
                    check_status_board: None,
                    run_batch_request_id: None,
                    live_checkout: false,
                    executor_binding: Some(RunnerContextExecutorBinding {
                        executor_id: executor_id.to_string(),
                        link: BatchLink::Bound(generation),
                        request_id: request_id.to_string(),
                        attempt_id: attempt_id.to_string(),
                    }),
                    output: output_guard::RelayedOutput::shared(),
                },
            ),
        );
    }

    fn reports_resident_output_end(
        &self,
        holder: &cairn_common::executor_protocol::ResidencyHolder,
    ) -> bool {
        let Some(id) = self.holder_executor(holder) else {
            return false;
        };
        self.lock_connections()
            .get(&id)
            .is_some_and(|connection| connection.advertisement.capabilities.resident_output_end)
    }
}

pub(crate) trait RelayAuthorityFleetInternal {
    fn holder_executor(
        &self,
        holder: &cairn_common::executor_protocol::ResidencyHolder,
    ) -> Option<String>;
    fn holds_refresh_for_terminal_command(
        &self,
        holder: &cairn_common::executor_protocol::ResidencyHolder,
    ) -> Option<bool>;
}

impl RelayAuthorityFleetInternal for Fleet {
    fn holder_executor(
        &self,
        holder: &cairn_common::executor_protocol::ResidencyHolder,
    ) -> Option<String> {
        let routed = self.residency_route_executor(holder);
        let connections = self.lock_connections();
        routed
            .filter(|id| connections.contains_key(id))
            .or_else(|| {
                connections
                    .iter()
                    .find(|(_, connection)| {
                        connection.snapshot.cells.iter().any(|cell| {
                            cell.residency
                                .as_ref()
                                .is_some_and(|residency| residency.holder == *holder)
                        })
                    })
                    .map(|(id, _)| id.clone())
            })
    }

    fn holds_refresh_for_terminal_command(
        &self,
        holder: &cairn_common::executor_protocol::ResidencyHolder,
    ) -> Option<bool> {
        let id = self.holder_executor(holder)?;
        self.lock_connections()
            .get(&id)
            .map(|connection| connection.advertisement.capabilities.terminal_command_hold)
    }
}
