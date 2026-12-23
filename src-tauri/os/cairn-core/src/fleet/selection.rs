use super::{
    executor_names_match, executor_public_name, matches_selector, project_placement_requirements,
    selector_shortfall, ActivePlacementPolicy, CellOutcome, CellRequest, Duration,
    ExecutorConnectionState, ExecutorSelector, Fleet, HashMap, KnownMachinePlatform,
    MeasurementBlindness, OfferAnswer, Path, PlacementDecision, PlacementPolicyEvidence,
    PlacementRejection, PlacementRejectionReason, ProjectPlacementRequirements,
    SandboxCapabilityEvidence, SelectorShortfall, EXECUTOR_PROGRESS_FRESHNESS_MS,
    LOCAL_EXECUTOR_NAME,
};
use super::{occupancy, queue};
use cairn_fleet::connection::{candidate_rejection, placement_blindness, SelectedExecutor};
use cairn_fleet::eligibility::{OfferSilence, PlacementScope};
use cairn_fleet::placement_dispatch::{PlacementOffer, PlacementOfferObserver};
use cairn_fleet::placement_state::CheckDispatchPhase;
use cairn_fleet::unix_time_ms;

use cairn_config::fleet::{PlacementStance, COLOCATED_EXECUTOR_ID};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum UnplaceableReason {
    NoCapableMachine(String),
    UnknownExecutorName {
        requested: String,
        enrolled: Vec<String>,
        reporting: Vec<String>,
    },
}

impl std::fmt::Display for UnplaceableReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoCapableMachine(reason) => f.write_str(reason),
            Self::UnknownExecutorName {
                requested,
                enrolled,
                reporting,
            } => {
                write!(
                    f,
                    "Unknown executor.name '{requested}'. Enrolled names: {}.",
                    enrolled.join(", ")
                )?;
                if !reporting.is_empty() {
                    let names = reporting
                        .iter()
                        .map(|name| format!("'{name}'"))
                        .collect::<Vec<_>>();
                    let instruction = if reporting.len() == 1 {
                        "use the enrolled name"
                    } else {
                        "use the intended enrolled name"
                    };
                    write!(
                        f,
                        " '{requested}' is advertised by {}; {instruction}.",
                        names.join(", ")
                    )?;
                }
                Ok(())
            }
        }
    }
}

use cairn_fleet::placement_dispatch::OFFER_ANSWER_TIMEOUT_MS;

// WHY: two failovers fit inside every short wait horizon, so a request offered first to a machine
// that never answers still reaches a second and a third.
const _: () = assert!(
    2 * OFFER_ANSWER_TIMEOUT_MS < super::service_placement::ACQUIRE_WAIT.as_millis() as u64
);
const _: () =
    assert!(2 * OFFER_ANSWER_TIMEOUT_MS < cairn_fleet::residency_store::RUNTIME_CONFIG_WAIT_MS);
const _: () = assert!(OFFER_ANSWER_TIMEOUT_MS < EXECUTOR_PROGRESS_FRESHNESS_MS);

#[cfg(test)]
type TestOfferProbe<'a, F> = Result<
    Option<
        cairn_fleet::placement_dispatch::OfferProbe<'a, true, super::assignments::SnapshotHook, F>,
    >,
    cairn_fleet::placement_dispatch::OfferProbeBlocked,
>;

impl Fleet {
    pub(crate) fn occupancy_for(&self, scope: PlacementScope<'_>) -> occupancy::MachineOccupancy {
        self.occupancy_for_at(scope, unix_time_ms())
    }

    pub(crate) fn known_machine_platforms(&self) -> Vec<KnownMachinePlatform> {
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

    pub(crate) fn check_candidates_intentionally_held(
        &self,
        selector: Option<&ExecutorSelector>,
        verdict_platforms: &[String],
        cross_verdict_targets: &[cairn_common::executor_protocol::CrossVerdictTarget],
    ) -> bool {
        let admits = |name: &str, os: &str| {
            selector
                .and_then(|s| s.name.as_deref())
                .is_none_or(|wanted| executor_names_match(wanted, name))
                && selector
                    .and_then(|s| s.os.as_deref())
                    .is_none_or(|wanted| wanted.eq_ignore_ascii_case(os))
        };
        let mut candidates: Vec<String> = self
            .unattached_enrolled_remotes()
            .into_iter()
            .filter(|m| {
                admits(&m.name, &m.os)
                    && cairn_fleet::eligibility::native_verdict_platform(verdict_platforms, &m.os)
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
                        ) && selector.is_none_or(|s| matches_selector(entry, s))
                            && cairn_fleet::eligibility::admits_verdict_platform(
                                verdict_platforms,
                                cross_verdict_targets,
                                &entry.advertisement.capabilities,
                                entry.peer_protocol,
                            )
                    })
                    .map(|(id, _)| id.clone()),
            );
            if !connections.values().any(|entry| entry.colocated)
                && admits(LOCAL_EXECUTOR_NAME, std::env::consts::OS)
                && cairn_fleet::eligibility::native_verdict_platform(
                    verdict_platforms,
                    std::env::consts::OS,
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

    pub fn placement_names(&self) -> cairn_common::executor_shorthand::ExecutorNameSnapshot {
        // WHY: the enrollment lock is released before the connection lock is taken, so this read
        // never holds both.
        let mut machines: Vec<(String, String)> = self
            .enrolled_remotes
            .lock()
            .unwrap()
            .iter()
            .map(|(executor_id, record)| (executor_id.clone(), record.name.clone()))
            .collect();
        let connections = self.lock_connections();
        machines.extend(
            connections
                .iter()
                .map(|(executor_id, entry)| (executor_id.clone(), executor_public_name(entry))),
        );
        if !connections.values().any(|entry| entry.colocated) {
            machines.push((
                COLOCATED_EXECUTOR_ID.to_string(),
                LOCAL_EXECUTOR_NAME.to_string(),
            ));
        }
        cairn_common::executor_shorthand::ExecutorNameSnapshot::new(machines)
    }

    pub fn unknown_executor_name_diagnostic(&self, name: &str) -> Option<String> {
        self.unknown_executor_name(name)
            .map(|reason| reason.to_string())
    }

    fn unknown_executor_name(&self, requested: &str) -> Option<UnplaceableReason> {
        if requested.is_empty() || executor_names_match(requested, LOCAL_EXECUTOR_NAME) {
            return None;
        }
        let enrolled = self.enrolled_remotes.lock().unwrap();
        if enrolled
            .values()
            .any(|record| executor_names_match(requested, &record.name))
        {
            return None;
        }
        let names = enrolled
            .values()
            .filter_map(|record| cairn_uri::normalize_executor_name(&record.name))
            .chain(std::iter::once(LOCAL_EXECUTOR_NAME.to_string()))
            .collect::<std::collections::BTreeSet<_>>();
        let reporting = enrolled
            .values()
            .filter(|record| {
                record
                    .last_reported_name
                    .as_deref()
                    .is_some_and(|name| executor_names_match(requested, name))
            })
            .filter_map(|record| cairn_uri::normalize_executor_name(&record.name))
            .collect::<std::collections::BTreeSet<_>>();
        Some(UnplaceableReason::UnknownExecutorName {
            requested: requested.to_string(),
            enrolled: names.into_iter().collect(),
            reporting: reporting.into_iter().collect(),
        })
    }

    pub(crate) fn unplaceable_reason(
        &self,
        selector: Option<&ExecutorSelector>,
        verdict_platforms: &[String],
        cross_verdict_targets: &[cairn_common::executor_protocol::CrossVerdictTarget],
    ) -> Option<UnplaceableReason> {
        let selector = selector.filter(|selector| !selector.is_empty());
        if let Some(reason) = selector
            .and_then(|selector| selector.name.as_deref())
            .and_then(|name| self.unknown_executor_name(name))
        {
            return Some(reason);
        }
        if selector.is_none() && verdict_platforms.is_empty() {
            return None;
        }
        let admits_os = |os: &str| {
            selector
                .and_then(|selector| selector.os.as_deref())
                .is_none_or(|wanted| wanted.eq_ignore_ascii_case(os))
                && cairn_fleet::eligibility::native_verdict_platform(verdict_platforms, os)
        };
        let admits_name = |name: &str| {
            selector
                .and_then(|selector| selector.name.as_deref())
                .is_none_or(|wanted| executor_names_match(wanted, name))
        };
        // WHY: read before the connection lock is taken: it takes that lock and the enrollment lock
        // one at a time, and must not nest inside either.
        let unattached = self.unattached_enrolled_remotes();
        if unattached
            .iter()
            .any(|machine| admits_name(&machine.name) && admits_os(&machine.os))
        {
            return None;
        }
        let connections = self.lock_connections();
        if connections.values().any(|entry| {
            selector.is_none_or(|selector| matches_selector(entry, selector))
                && cairn_fleet::eligibility::admits_verdict_platform(
                    verdict_platforms,
                    cross_verdict_targets,
                    &entry.advertisement.capabilities,
                    entry.peer_protocol,
                )
        }) {
            return None;
        }
        if !connections.values().any(|entry| entry.colocated)
            && admits_name(LOCAL_EXECUTOR_NAME)
            && admits_os(std::env::consts::OS)
        {
            return None;
        }
        let wanted = match (selector, verdict_platforms) {
            (Some(selector), []) => selector.describe(),
            (Some(selector), platforms) => {
                format!("{} on {}", selector.describe(), platforms.join(" or "))
            }
            (None, platforms) => format!("work on {}", platforms.join(" or ")),
        };
        let measured_requirement = selector.filter(|selector| {
            selector.containment.is_some() || !selector.page_call_programs.is_empty()
        });
        let mut known: Vec<String> = connections
            .values()
            .map(|entry| {
                let capabilities = &entry.advertisement.capabilities;
                let mut toolchains = capabilities.toolchains.clone();
                toolchains.sort();
                let shortfall = selector
                    .and_then(|selector| selector_shortfall(entry, selector))
                    .filter(|shortfall| {
                        measured_requirement.is_some()
                            || matches!(
                                shortfall,
                                SelectorShortfall::Toolchains { states, .. } if !states.is_empty()
                            )
                    })
                    .map(|shortfall| format!("; {}", shortfall.describe()))
                    .unwrap_or_default();
                format!(
                    "{} ({}; {}{shortfall})",
                    executor_public_name(entry),
                    capabilities.os,
                    if toolchains.is_empty() {
                        "no toolchains".to_string()
                    } else {
                        toolchains.join(", ")
                    }
                )
            })
            .chain(
                unattached
                    .iter()
                    .map(|machine| format!("{} ({}; not attached)", machine.name, machine.os)),
            )
            .collect();
        known.sort();
        let known = if known.is_empty() {
            "none".to_string()
        } else {
            known.join(", ")
        };
        Some(UnplaceableReason::NoCapableMachine(format!(
            "No machine enrolled in this fleet, attached or not, satisfies {wanted}. Known machines: {known}."
        )))
    }

    pub(crate) fn capability_identity(
        &self,
        scope: PlacementScope<'_>,
        repair_epochs: &HashMap<String, i64>,
    ) -> String {
        use sha2::Digest as _;
        let now_unix_ms = unix_time_ms();
        let connections = self.lock_connections();
        let mut rows: Vec<String> = connections
            .values()
            .filter(|entry| candidate_rejection(entry, scope, now_unix_ms).is_none())
            .map(|entry| {
                let capabilities = &entry.advertisement.capabilities;
                let mut toolchains = capabilities.toolchains.clone();
                toolchains.sort();
                format!(
                    "{}|{}|{}|{}|{}|{}|{}|{}",
                    entry.identity.executor_id,
                    repair_epochs
                        .get(&entry.identity.executor_id)
                        .copied()
                        .unwrap_or(0),
                    executor_public_name(entry),
                    capabilities.os,
                    capabilities.arch,
                    toolchains.join(","),
                    capabilities
                        .sandbox
                        .as_ref()
                        .is_some_and(SandboxCapabilityEvidence::check_lane_can_nest),
                    if placement_blindness(&entry.health.machine, now_unix_ms).is_some() {
                        "blind"
                    } else {
                        "seeing"
                    },
                )
            })
            .collect();
        rows.sort();
        format!("{:x}", sha2::Sha256::digest(rows.join("\n").as_bytes()))
    }

    pub(crate) fn measurement_blindness(
        &self,
        executor_ids: &[String],
    ) -> Vec<MeasurementBlindness> {
        let now_unix_ms = unix_time_ms();
        let connections = self.lock_connections();
        let mut blind: Vec<MeasurementBlindness> = executor_ids
            .iter()
            .filter_map(|executor_id| {
                let entry = connections.get(executor_id)?;
                let reason = placement_blindness(&entry.health.machine, now_unix_ms)?;
                let blind_for_ms = match &reason {
                    PlacementRejectionReason::TelemetryStale {
                        age_ms,
                        stale_after_ms,
                        ..
                    } => Some(age_ms.saturating_sub(*stale_after_ms)),
                    _ => None,
                };
                Some(MeasurementBlindness {
                    executor_id: executor_id.clone(),
                    name: executor_public_name(entry),
                    reason: reason.describe(),
                    blind_for_ms,
                })
            })
            .collect();
        blind.sort_by(|left, right| left.name.cmp(&right.name));
        blind
    }

    pub(crate) fn eligible_environments(
        &self,
        scope: PlacementScope<'_>,
        repair_epochs: &HashMap<String, i64>,
    ) -> Vec<(String, String)> {
        let now_unix_ms = unix_time_ms();
        let connections = self.lock_connections();
        let mut environments: Vec<(String, String)> = connections
            .values()
            .filter(|entry| candidate_rejection(entry, scope, now_unix_ms).is_none())
            .map(|entry| {
                let executor_id = entry.identity.executor_id.clone();
                let epoch = repair_epochs.get(&executor_id).copied().unwrap_or(0);
                let identity = cairn_fleet::preparation::environment_identity(entry, epoch);
                (executor_id, identity)
            })
            .collect();
        environments.sort();
        environments
    }

    #[cfg(test)]
    pub(super) fn placements_naming(&self, executor_id: &str) -> Vec<PlacementDecision> {
        self.runtime
            .placements_by_executor(std::iter::once(executor_id))
            .remove(executor_id)
            .unwrap_or_default()
    }

    pub fn memory_diagnostic(
        &self,
        expected_generation: u64,
        now_unix_ms: u64,
    ) -> Option<cairn_common::executor_protocol::MemoryDiagnosticEvidence> {
        self.lock_connections()
            .get(COLOCATED_EXECUTOR_ID)
            .filter(|entry| entry.colocated && entry.generation == expected_generation)
            .and_then(|entry| entry.health.memory_diagnostic.as_ref())
            .filter(|evidence| evidence.expires_at_unix_ms > now_unix_ms)
            .cloned()
    }

    pub(super) async fn offer_once(
        &self,
        entry_id: &str,
        attempt_request: &CellRequest,
        selected: &SelectedExecutor,
        decision: &mut PlacementDecision,
        headroom: Option<cairn_common::executor_protocol::HeadroomAuthorization>,
        shared_charge_id: Option<u64>,
    ) -> OfferAnswer {
        self.runtime
            .offer_once(
                PlacementOffer {
                    entry_id,
                    request: attempt_request,
                    selected,
                    headroom,
                    shared_charge_id,
                },
                decision,
                self,
            )
            .await
    }

    #[cfg(test)]
    pub(super) fn take_offer_probe(
        &self,
        executor_id: &str,
        generation: u64,
        entry_id: &str,
        pinned: bool,
        now_unix_ms: u64,
    ) -> TestOfferProbe<'_, impl FnOnce(&str) + '_> {
        self.runtime.take_offer_probe(
            executor_id,
            generation,
            entry_id,
            pinned,
            now_unix_ms,
            |executor| self.machine_facts_posted(executor),
        )
    }

    #[cfg(test)]
    pub(super) async fn await_offer_answer(
        &self,
        entry_id: &str,
        horizon_unix_ms: u64,
    ) -> OfferAnswer {
        self.runtime
            .await_offer_answer(
                entry_id,
                horizon_unix_ms,
                |executor, generation, silence| {
                    self.schedule_offer_cooldown(executor, generation, silence);
                },
                |machines| self.note_dispatch_room_refusals(machines),
            )
            .await
    }

    pub(super) fn refuse_at_horizon(
        &self,
        request: &CellRequest,
        policy: &ActivePlacementPolicy,
        entry_id: Option<&str>,
        rejected: Vec<PlacementRejection>,
    ) -> CellOutcome {
        self.runtime
            .refuse_at_horizon(request, entry_id, rejected, || {
                policy_evidence(request, policy, false)
            })
    }

    #[cfg(test)]
    pub(super) fn shorten_offer_timings_for_test(&self, answer: Duration, cooldown_base: Duration) {
        self.runtime
            .shorten_offer_timings_for_test(answer, cooldown_base);
    }

    #[cfg(test)]
    pub(super) fn offer_went_unanswered(
        &self,
        executor_id: &str,
        generation: u64,
        answers_seen: u64,
        now_unix_ms: u64,
    ) -> Option<OfferSilence> {
        let silence = self.runtime.offer_went_unanswered(
            executor_id,
            generation,
            answers_seen,
            now_unix_ms,
        )?;
        self.schedule_offer_cooldown(executor_id, generation, silence);
        Some(silence)
    }

    fn schedule_offer_cooldown(&self, executor_id: &str, generation: u64, silence: OfferSilence) {
        let fleet = self.clone();
        let executor_id = executor_id.to_string();
        let wait = Duration::from_millis(silence.until_unix_ms.saturating_sub(unix_time_ms()));
        let wake = async move {
            tokio::time::sleep(wait).await;
            fleet.offer_cooldown_ended(&executor_id, generation, silence.until_unix_ms);
        };
        match &self.host_runtime {
            Some(runtime) => {
                cairn_common::task::spawn_on(runtime, wake);
            }
            None => {
                cairn_common::task::spawn(wake);
            }
        }
    }

    #[cfg(test)]
    pub(super) fn offer_answers(&self, executor_id: &str, generation: u64) -> Option<u64> {
        self.runtime.offer_answers(executor_id, generation)
    }

    fn offer_cooldown_ended(&self, executor_id: &str, generation: u64, until_unix_ms: u64) {
        if self
            .runtime
            .offer_cooldown_is_current(executor_id, generation, until_unix_ms)
        {
            self.machine_facts_posted(executor_id);
        }
    }

    #[cfg(test)]
    pub(super) fn offer_answered(&self, executor_id: &str, generation: u64) {
        self.runtime
            .offer_answered(executor_id, generation, |id| self.machine_facts_posted(id));
    }

    // WHY: the purpose registry's lock is released before the queue's is taken, so the two are
    // never held together.
    pub(super) fn cadence_precedence(&self) -> queue::CadencePrecedence {
        self.purposes.lock().unwrap().main_cadence_holders()
    }

    pub fn room_line(&self, executor_id: &str, now_unix_ms: u64) -> queue::RoomLine {
        self.runtime
            .room_line(executor_id, now_unix_ms, || self.cadence_precedence())
    }

    pub(crate) fn unplaced_wait(&self, request_id: &str) -> Option<String> {
        self.unplaced_account(request_id).map(|(_, phrase)| phrase)
    }

    pub(crate) fn unplaced_stalls(&self) -> Vec<PlacementStall> {
        self.queue
            .waiting_rows()
            .into_iter()
            .filter_map(|row| self.unplaced_stall(&row.request_id))
            .collect()
    }

    pub(crate) fn unplaced_stall(&self, request_id: &str) -> Option<PlacementStall> {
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

    pub(crate) fn unplaced_account(&self, request_id: &str) -> Option<(u64, String)> {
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlacementStall {
    pub(crate) request_id: String,
    pub(crate) since_unix_ms: u64,
    pub(crate) structural: bool,
    pub(crate) account: String,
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

pub(super) fn pipe_health_assessment(
    entry: &ExecutorConnectionState,
    now_unix_ms: u64,
) -> cairn_common::pipe_health::PipeHealthAssessment {
    cairn_fleet::eligibility::pipe_health_assessment(
        entry.health.host.pipe_health.as_ref(),
        now_unix_ms,
    )
}

#[cfg(test)]
pub(super) fn pipe_health_rejection(
    entry: &ExecutorConnectionState,
    work: cairn_common::pipe_health::PipeFloorWork,
    now_unix_ms: u64,
) -> Option<PlacementRejectionReason> {
    cairn_fleet::eligibility::pipe_health_rejection(
        entry.health.host.pipe_health.as_ref(),
        work,
        now_unix_ms,
    )
}

pub(super) fn policy_evidence(
    request: &CellRequest,
    policy: &ActivePlacementPolicy,
    changed_earliest_winner: bool,
) -> PlacementPolicyEvidence {
    let stance = policy.profile.stance(request.placement_work_class);
    PlacementPolicyEvidence {
        profile_name: policy.name.clone(),
        work_class: request.placement_work_class,
        stance: match stance {
            PlacementStance::LocalFirst => "localFirst",
            PlacementStance::RemoteFirst => "remoteFirst",
            PlacementStance::RemoteOnly => "remoteOnly",
            PlacementStance::Any => "any",
        }
        .to_string(),
        max_preference_delay_seconds: policy.profile.max_preference_delay_seconds,
        changed_earliest_winner,
        constrained_by_mobility: !request.placement_mobility.may_spill()
            && !matches!(stance, PlacementStance::Any | PlacementStance::LocalFirst),
    }
}

impl PlacementOfferObserver for Fleet {
    fn probe_released(&self, executor: &str) {
        self.machine_facts_posted(executor);
    }

    fn schedule_cooldown(&self, executor: &str, generation: u64, silence: OfferSilence) {
        self.schedule_offer_cooldown(executor, generation, silence);
    }

    fn room_refused(&self, machines: Vec<String>) {
        self.note_dispatch_room_refusals(machines);
    }
}
