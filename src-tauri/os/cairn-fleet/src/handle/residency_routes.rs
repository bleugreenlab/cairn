use super::{
    Arc, CellRequest, Fleet, PathBuf, RepositoryLocator, ResidencyAcquireRequest, ResidencyHolder,
    ResidencyOperation, ResidencyResult, SelectedExecutor,
};
use crate::handle::*;
use crate::host::{FleetHost, ResidencyHost};
use crate::residency_store::{RouteAnswer, Unanswered, UnansweredCause};

use crate::residency_store::ResidencyRoute;

pub const REATTACH_REFUSED_PACE_MS: u64 = 250;

#[doc(hidden)]
pub enum Reattached {
    Answered(Box<ResidencyResult>),
    RouteForgotten,
    DevSetupAdmissionRequired,
}

use crate::residency_store::HomePrices;

pub fn naming_earlier_refusals(result: ResidencyResult, refused: &[String]) -> ResidencyResult {
    match result {
        ResidencyResult::Failed {
            kind,
            diagnostic,
            cell_outcome,
            contended,
        } if !refused.is_empty() => ResidencyResult::Failed {
            kind,
            diagnostic: format!("{}. {diagnostic}", refused.join(". ")),
            cell_outcome,
            contended,
        },
        other => other,
    }
}

#[doc(hidden)]
pub trait ResidencyRoutesFleetInternal {
    fn with_residency_route_path(path: PathBuf) -> Self;
}

impl ResidencyRoutesFleetInternal for Fleet {
    fn with_residency_route_path(path: PathBuf) -> Self {
        let mut runtime = crate::runtime::FleetRuntime::with_residency_route_path(path);
        // WHY: Coalesced work answers for every joiner, so it cannot use an opener's temporary runtime.
        runtime.host_runtime = tokio::runtime::Handle::try_current().ok();
        Arc::new(runtime)
    }
}

#[doc(hidden)]
pub trait ResidencyRoutesFleetInternal2 {
    fn residency_acquisition_repository(
        &self,
        submitted: &RepositoryLocator,
        colocated: bool,
    ) -> RepositoryLocator;
    fn acquire_priced_home(
        &self,
        orch: &dyn ResidencyHost,
        request: ResidencyAcquireRequest,
        prices: HomePrices,
    ) -> impl std::future::Future<Output = ResidencyResult> + Send;
    fn acquire_residency(
        &self,
        orch: &dyn ResidencyHost,
        original: ResidencyAcquireRequest,
        prices: HomePrices,
    ) -> impl std::future::Future<Output = ResidencyResult> + Send;
    fn reattach_residency(
        &self,
        orch: &dyn ResidencyHost,
        acquisition: ResidencyAcquireRequest,
        executor_id: &str,
        original: &ResidencyAcquireRequest,
    ) -> impl std::future::Future<Output = Reattached> + Send;
    fn acquire_residency_attempt(
        &self,
        orch: &dyn ResidencyHost,
        original: &ResidencyAcquireRequest,
        prices: &HomePrices,
        retry: &mut Option<String>,
    ) -> impl std::future::Future<Output = ResidencyResult> + Send;
    fn operate_residency_rpc(
        &self,
        orch: &dyn ResidencyHost,
        operation: ResidencyOperation,
        scratch_host: Option<&dyn FleetHost>,
    ) -> impl std::future::Future<Output = ResidencyResult> + Send;
    #[cfg(any(test, feature = "test-utils"))]
    fn stage_link_absent(&self, executor_id: &str, ago_ms: u64);
    #[allow(clippy::result_large_err)]
    fn resolve_residency_acquire_route(
        &self,
        request: &mut ResidencyAcquireRequest,
    ) -> Result<Option<SelectedExecutor>, ResidencyResult>;
    #[allow(clippy::result_large_err)]
    fn evict_lost_environment(
        &self,
        holder: &ResidencyHolder,
        lost: &[(ResidencyRoute, Unanswered)],
    ) -> Result<(), ResidencyResult>;
    fn refresh_project_setup(
        &self,
        orch: &dyn ResidencyHost,
        acquisition: &ResidencyAcquireRequest,
    ) -> impl std::future::Future<Output = ()> + Send;
}

mod acquisition;
#[cfg(test)]
mod tests;

tokio::task_local! {
    pub static CALLER_JOB: Option<String>;
}

#[doc(hidden)]
pub fn current_caller() -> Option<String> {
    CALLER_JOB.try_with(Clone::clone).ok().flatten()
}

pub trait ResidencyRoutesFleetExt {
    fn operate_residency(
        &self,
        orch: &dyn ResidencyHost,
        operation: ResidencyOperation,
    ) -> impl std::future::Future<Output = ResidencyResult> + Send;
    fn update_alternative(&self, home: &str, request: &CellRequest) -> Option<String>;
    fn home_unavailable_for_rejoin(
        &self,
        holder: &ResidencyHolder,
        job_id: &str,
    ) -> Option<(String, String)>;
}

impl ResidencyRoutesFleetExt for Fleet {
    async fn operate_residency(
        &self,
        orch: &dyn ResidencyHost,
        operation: ResidencyOperation,
    ) -> ResidencyResult {
        // WHY: boxed, because these futures are large and a caller awaiting this under
        // `block_on` overflowed its stack at terminal start.
        match operation {
            ResidencyOperation::Acquire { request } => {
                self.acquire_priced_home(orch, *request, HomePrices::default())
                    .await
            }
            operation => Box::pin(self.operate_residency_rpc(orch, operation, None)).await,
        }
    }

    fn update_alternative(&self, home: &str, request: &CellRequest) -> Option<String> {
        self.machine_other_than(home, request.clone())
    }

    fn home_unavailable_for_rejoin(
        &self,
        holder: &ResidencyHolder,
        job_id: &str,
    ) -> Option<(String, String)> {
        let executor_id = self.residency_route_executor(holder)?;
        let name = self.executor_name_for_text(&executor_id);
        if let RouteAnswer::Unanswered(unanswered) =
            self.route_answer(&executor_id, crate::unix_time_ms())
        {
            let how = match unanswered.cause {
                UnansweredCause::Disconnected => "is not connected",
                UnansweredCause::Silent { .. } => "has stopped answering",
            };
            return Some((executor_id, format!("{name} {how}")));
        }
        let connections = self.lock_connections();
        let entry = connections.get(&executor_id)?;
        let refusal = if crate::connection::entry_refuses(entry, true) {
            Some(crate::connection::drain_rejection(entry))
        } else {
            crate::connection::lease_rejection(
                entry,
                cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
                [Some(job_id), None],
            )
        };
        refusal.map(|reason| {
            (
                executor_id.clone(),
                format!("{name}: {}", reason.describe()),
            )
        })
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn residency_placement_request_for_test(request: &ResidencyAcquireRequest) -> CellRequest {
    residency_placement_request(request)
}

#[cfg(any(test, feature = "test-utils"))]
use crate::residency_store::residency_placement_request;

fn residency_offer_repository(
    repository: &RepositoryLocator,
    colocated: bool,
) -> RepositoryLocator {
    if colocated || matches!(repository, RepositoryLocator::ScratchOnly { .. }) {
        return repository.clone();
    }
    let identity = repository.identity();
    RepositoryLocator::ManagedObjects {
        project_id: identity.project_id,
        repository_id: identity.repository_id,
        object_format: identity.object_format,
    }
}
