use super::{
    executor_names_match, executor_public_name, matches_selector, project_placement_requirements,
    ActivePlacementPolicy, CellOutcome, CellRequest, ExecutorSelector, Fleet, KnownMachinePlatform,
    OfferAnswer, Path, PlacementDecision, PlacementRejection, ProjectPlacementRequirements,
    EXECUTOR_PROGRESS_FRESHNESS_MS, LOCAL_EXECUTOR_NAME,
};
use super::{occupancy, queue};
use crate::fleet::*;
use cairn_fleet::connection::SelectedExecutor;
use cairn_fleet::eligibility::{OfferSilence, PlacementScope};
use cairn_fleet::placement_dispatch::{PlacementOffer, PlacementOfferObserver};
use cairn_fleet::placement_state::CheckDispatchPhase;
use cairn_fleet::unix_time_ms;

use cairn_config::fleet::COLOCATED_EXECUTOR_ID;

use cairn_fleet::placement_dispatch::OFFER_ANSWER_TIMEOUT_MS;

// WHY: two failovers fit inside every short wait horizon, so a request offered first to a machine
// that never answers still reaches a second and a third.
const _: () = assert!(
    2 * OFFER_ANSWER_TIMEOUT_MS < super::service_placement::ACQUIRE_WAIT.as_millis() as u64
);
const _: () =
    assert!(2 * OFFER_ANSWER_TIMEOUT_MS < cairn_fleet::residency_store::RUNTIME_CONFIG_WAIT_MS);
const _: () = assert!(OFFER_ANSWER_TIMEOUT_MS < EXECUTOR_PROGRESS_FRESHNESS_MS);

#[doc(hidden)]
pub trait SelectionFleetInternal {
    fn occupancy_for(&self, scope: PlacementScope<'_>) -> occupancy::MachineOccupancy;
    fn known_machine_platforms(&self) -> Vec<KnownMachinePlatform>;
    fn check_candidates_intentionally_held(
        &self,
        selector: Option<&ExecutorSelector>,
        verdict_platforms: &[String],
        cross_verdict_targets: &[cairn_common::executor_protocol::CrossVerdictTarget],
    ) -> bool;
    #[cfg(any(test, feature = "test-utils"))]
    fn placements_naming(&self, executor_id: &str) -> Vec<PlacementDecision>;
    fn offer_once(
        &self,
        entry_id: &str,
        attempt_request: &CellRequest,
        selected: &SelectedExecutor,
        decision: &mut PlacementDecision,
        headroom: Option<cairn_common::executor_protocol::HeadroomAuthorization>,
        shared_charge_id: Option<u64>,
    ) -> impl std::future::Future<Output = OfferAnswer> + Send;
    fn refuse_at_horizon(
        &self,
        request: &CellRequest,
        policy: &ActivePlacementPolicy,
        entry_id: Option<&str>,
        rejected: Vec<PlacementRejection>,
    ) -> CellOutcome;
    #[cfg(any(test, feature = "test-utils"))]
    fn offer_went_unanswered(
        &self,
        executor_id: &str,
        generation: u64,
        answers_seen: u64,
        now_unix_ms: u64,
    ) -> Option<OfferSilence>;
    #[cfg(any(test, feature = "test-utils"))]
    fn schedule_offer_cooldown(&self, executor_id: &str, generation: u64, silence: OfferSilence);
    #[cfg(any(test, feature = "test-utils"))]
    fn offer_answers(&self, executor_id: &str, generation: u64) -> Option<u64>;
    #[cfg(any(test, feature = "test-utils"))]
    fn offer_answered(&self, executor_id: &str, generation: u64);
    fn cadence_precedence(&self) -> queue::CadencePrecedence;
    fn unplaced_wait(&self, request_id: &str) -> Option<String>;
    fn unplaced_stalls(&self) -> Vec<PlacementStall>;
    fn unplaced_stall(&self, request_id: &str) -> Option<PlacementStall>;
    fn unplaced_account(&self, request_id: &str) -> Option<(u64, String)>;
}

impl SelectionFleetInternal for Fleet {
    fn occupancy_for(&self, scope: PlacementScope<'_>) -> occupancy::MachineOccupancy {
        self.occupancy_for_at(scope, unix_time_ms())
    }

    fn known_machine_platforms(&self) -> Vec<KnownMachinePlatform> {
        let mut machines: Vec<KnownMachinePlatform> = self
            .unattached_enrolled_remotes()
            .into_iter()
            .map(|machine| KnownMachinePlatform {
                role: self.machine_role(&machine.executor_id),
                publish_kinds: self.publish_kinds(&machine.executor_id),
                executor_id: machine.executor_id,
                name: machine.name,
                os: machine.os.to_ascii_lowercase(),
                arch: machine.arch.to_ascii_lowercase(),
                toolchains: None,
                publish_isolation: None,
                effective_isolation: None,
            })
            .collect();
        let connections = self.lock_connections();
        let groups = self.windows_publish_hosts.lock().unwrap();
        let now = unix_time_ms();
        for (executor_id, entry) in connections.iter() {
            let capabilities = &entry.advertisement.capabilities;
            machines.push(KnownMachinePlatform {
                executor_id: executor_id.clone(),
                name: executor_public_name(entry),
                os: capabilities.os.to_ascii_lowercase(),
                arch: capabilities.arch.to_ascii_lowercase(),
                toolchains: Some(capabilities.toolchains.clone()),
                role: entry.machine_role,
                publish_isolation: capabilities.publish_isolation.clone(),
                effective_isolation: (entry.machine_role == super::MachineRole::PublishOnly).then(
                    || {
                        cairn_fleet::publishers::effective_publish_isolation(
                            entry,
                            &connections,
                            &groups,
                            now,
                        )
                    },
                ),
                publish_kinds: entry.publish_kinds.clone(),
            });
        }
        machines
    }

    fn check_candidates_intentionally_held(
        &self,
        selector: Option<&ExecutorSelector>,
        verdict_platforms: &[String],
        cross_verdict_targets: &[cairn_common::executor_protocol::CrossVerdictTarget],
    ) -> bool {
        let admits = |name: &str, os: &str, arch: &str| {
            selector.is_none_or(|selector| {
                selector
                    .name
                    .as_deref()
                    .is_none_or(|wanted| executor_names_match(wanted, name))
                    && selector.admits_platform(os, arch)
            })
        };
        let mut candidates: Vec<String> = self
            .unattached_enrolled_remotes()
            .into_iter()
            .filter(|m| {
                admits(&m.name, &m.os, &m.arch)
                    && cairn_fleet::eligibility::native_verdict_platform(
                        verdict_platforms,
                        &m.os,
                        &m.arch,
                    )
            })
            .map(|m| m.executor_id)
            .collect();
        {
            let connections = self.lock_connections();
            candidates.extend(
                connections
                    .iter()
                    .filter(|(_, entry)| {
                        admits(
                            &executor_public_name(entry),
                            &entry.advertisement.capabilities.os,
                            &entry.advertisement.capabilities.arch,
                        ) && selector.is_none_or(|s| matches_selector(entry, s))
                            && cairn_fleet::eligibility::admits_verdict_platform(
                                verdict_platforms,
                                cross_verdict_targets,
                                &entry.advertisement.capabilities,
                            )
                    })
                    .map(|(id, _)| id.clone()),
            );
            if !self.without_colocated_executor()
                && !connections.values().any(|entry| entry.colocated)
                && admits(
                    LOCAL_EXECUTOR_NAME,
                    std::env::consts::OS,
                    std::env::consts::ARCH,
                )
                && cairn_fleet::eligibility::native_verdict_platform(
                    verdict_platforms,
                    std::env::consts::OS,
                    std::env::consts::ARCH,
                )
            {
                candidates.push(COLOCATED_EXECUTOR_ID.to_string());
            }
        }
        !candidates.is_empty()
            && candidates.iter().all(|id| {
                self.active_lease(id).is_some_and(|view| {
                    matches!(
                        view.lease.scope,
                        cairn_db::storage::executor_leases::LeaseScope::Whole
                    )
                }) || self
                    .owned_drain_records(id)
                    .iter()
                    .any(|record| matches!(record.owner, cairn_config::drain::DrainOwner::Operator))
            })
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn placements_naming(&self, executor_id: &str) -> Vec<PlacementDecision> {
        self.as_ref()
            .placements_by_executor(std::iter::once(executor_id))
            .remove(executor_id)
            .unwrap_or_default()
    }

    async fn offer_once(
        &self,
        entry_id: &str,
        attempt_request: &CellRequest,
        selected: &SelectedExecutor,
        decision: &mut PlacementDecision,
        headroom: Option<cairn_common::executor_protocol::HeadroomAuthorization>,
        shared_charge_id: Option<u64>,
    ) -> OfferAnswer {
        self.as_ref()
            .offer_once(
                PlacementOffer {
                    entry_id,
                    request: attempt_request,
                    selected,
                    headroom,
                    shared_charge_id,
                },
                decision,
                &FleetHooks(self),
            )
            .await
    }

    fn refuse_at_horizon(
        &self,
        request: &CellRequest,
        policy: &ActivePlacementPolicy,
        entry_id: Option<&str>,
        rejected: Vec<PlacementRejection>,
    ) -> CellOutcome {
        self.as_ref()
            .refuse_at_horizon(request, entry_id, rejected, || {
                policy.evidence(request, false)
            })
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn offer_went_unanswered(
        &self,
        executor_id: &str,
        generation: u64,
        answers_seen: u64,
        now_unix_ms: u64,
    ) -> Option<OfferSilence> {
        let silence = self.as_ref().offer_went_unanswered(
            executor_id,
            generation,
            answers_seen,
            now_unix_ms,
        )?;
        SelectionFleetInternal::schedule_offer_cooldown(self, executor_id, generation, silence);
        Some(silence)
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn schedule_offer_cooldown(&self, executor_id: &str, generation: u64, silence: OfferSilence) {
        cairn_fleet::runtime::FleetRuntime::schedule_offer_cooldown(
            self,
            executor_id,
            generation,
            silence,
            Self::after_placement_snapshot,
        );
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn offer_answers(&self, executor_id: &str, generation: u64) -> Option<u64> {
        self.as_ref().offer_answers(executor_id, generation)
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn offer_answered(&self, executor_id: &str, generation: u64) {
        self.as_ref()
            .offer_answered(executor_id, generation, |id| self.machine_facts_posted(id));
    }

    // WHY: the purpose registry's lock is released before the queue's is taken, so the two are
    // never held together.
    fn cadence_precedence(&self) -> queue::CadencePrecedence {
        self.purposes.lock().unwrap().main_cadence_holders()
    }

    fn unplaced_wait(&self, request_id: &str) -> Option<String> {
        self.unplaced_account(request_id).map(|(_, phrase)| phrase)
    }

    fn unplaced_stalls(&self) -> Vec<PlacementStall> {
        self.queue
            .waiting_rows()
            .into_iter()
            .filter_map(|row| self.unplaced_stall(&row.request_id))
            .collect()
    }

    fn unplaced_stall(&self, request_id: &str) -> Option<PlacementStall> {
        let CheckDispatchPhase::Placing {
            placement: Some(placement),
            ..
        } = self.queued_request_account(request_id)?
        else {
            return None;
        };
        let structural = placement.stall()?;
        let (since_unix_ms, account) = self.unplaced_account(request_id)?;
        Some(PlacementStall {
            request_id: request_id.to_string(),
            since_unix_ms,
            structural,
            account,
        })
    }

    fn unplaced_account(&self, request_id: &str) -> Option<(u64, String)> {
        let CheckDispatchPhase::Placing {
            since_unix_ms,
            declines,
            placement,
            turn,
        } = self.queued_request_account(request_id)?
        else {
            return None;
        };
        let since = chrono::DateTime::from_timestamp_millis(since_unix_ms as i64)
            .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
            .unwrap_or_else(|| "an unknown time".to_string());
        let waited = unix_time_ms().saturating_sub(since_unix_ms) / 1000;
        let mut phrase = format!("waiting to be placed since {since} ({waited}s)");
        match crate::execution::checks::describe_queued_hold(
            &declines,
            placement.as_ref(),
            turn.as_ref(),
        ) {
            Some(held) => phrase.push_str(&format!("; {held}")),
            None => phrase.push_str(", and no machine has refused it yet"),
        }
        Some((since_unix_ms, phrase))
    }
}

pub trait SelectionFleetExt {
    fn room_line(&self, executor_id: &str, now_unix_ms: u64) -> queue::RoomLine;
}

impl SelectionFleetExt for Fleet {
    fn room_line(&self, executor_id: &str, now_unix_ms: u64) -> queue::RoomLine {
        self.as_ref()
            .room_line(executor_id, now_unix_ms, || self.cadence_precedence())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct PlacementStall {
    pub request_id: String,
    pub since_unix_ms: u64,
    pub structural: bool,
    pub account: String,
}

pub(super) fn declared_project_requirements_at(
    source: &crate::config::project_source::ProjectConfigSource<'_>,
    project_path: &Path,
) -> ProjectPlacementRequirements {
    crate::config::project_settings::load_execution_project_policy(source)
        .map(|policy| {
            project_placement_requirements(&policy.setup_commands, &policy.requires, project_path)
        })
        .unwrap_or_default()
}

impl PlacementOfferObserver for FleetHooks<'_> {
    fn probe_released(&self, executor: &str) {
        self.0
            .placement_offer_scope(Fleet::after_placement_snapshot)
            .probe_released(executor);
    }

    fn schedule_cooldown(&self, executor: &str, generation: u64, silence: OfferSilence) {
        self.0
            .placement_offer_scope(Fleet::after_placement_snapshot)
            .schedule_cooldown(executor, generation, silence);
    }

    fn room_refused(&self, machines: Vec<String>) {
        self.0
            .placement_offer_scope(Fleet::after_placement_snapshot)
            .room_refused(machines);
    }
}
