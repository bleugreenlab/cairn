use cairn_common::executor_protocol::{CellOwnerRef, ExecutingCellRequest};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MachineOccupancy {
    Idle,
    Predicted(OccupancyForecast),
    Unforecastable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OccupancyForecast {
    pub relief_ms: u64,
    pub blocking: String,
    pub occupant_count: usize,
}

impl MachineOccupancy {
    pub fn read(executing: &[ExecutingCellRequest], predicted_relief_ms: Option<u64>) -> Self {
        if executing.is_empty() {
            return Self::Idle;
        }
        let Some(relief_ms) = predicted_relief_ms else {
            return Self::Unforecastable;
        };
        let blocking = executing
            .iter()
            .min_by_key(|occupant| occupant.started_at_unix_ms)
            .map(describe_occupant)
            .unwrap_or_else(|| "work on this machine".to_string());
        Self::Predicted(OccupancyForecast {
            relief_ms,
            blocking,
            occupant_count: executing.len(),
        })
    }

    pub fn or_earlier(self, other: Self) -> Self {
        match (self, other) {
            (Self::Idle, _) | (_, Self::Idle) => Self::Idle,
            (Self::Predicted(mine), Self::Predicted(theirs)) => {
                Self::Predicted(if theirs.relief_ms < mine.relief_ms {
                    theirs
                } else {
                    mine
                })
            }
            (Self::Predicted(only), _) | (_, Self::Predicted(only)) => Self::Predicted(only),
            _ => Self::Unforecastable,
        }
    }
}

fn describe_occupant(occupant: &ExecutingCellRequest) -> String {
    let command = occupant.command.trim();
    match (occupant.owner.as_ref().and_then(describe_owner), command) {
        (Some(owner), "") => owner,
        (Some(owner), command) => format!("{owner}'s {command}"),
        (None, "") => "an unattributed cell".to_string(),
        (None, command) => command.to_string(),
    }
}

pub fn describe_owner(owner: &CellOwnerRef) -> Option<String> {
    match (owner.project_key.as_deref(), owner.issue_number) {
        (Some(key), Some(number)) => Some(format!("{key}-{number}")),
        (Some(key), None) => Some(key.to_string()),
        _ => owner.node_kind.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_protocol::{CellCommandClass, LearnedResourceEstimate};

    const NOW: u64 = 1_785_000_000_000;

    fn occupant(command: &str, started_ago_ms: u64, upper_ms: Option<u64>) -> ExecutingCellRequest {
        ExecutingCellRequest {
            executor_id: String::new(),
            cell_id: "cell".into(),
            request_id: "request".into(),
            attempt_id: "attempt".into(),
            owner: Some(CellOwnerRef {
                project_id: "project".into(),
                project_key: Some("cairn".into()),
                issue_number: Some(3414),
                job_id: None,
                execution_seq: None,
                node_kind: Some("builder".into()),
            }),
            command_class: CellCommandClass::CargoTest,
            command: command.into(),
            started_at_unix_ms: NOW - started_ago_ms,
            process_ids: Vec::new(),
            priority: None,
            subscriber_count: 1,
            resource_reservation: Default::default(),
            command_resource_identity: None,
            learned_estimate: upper_ms.map(|upper_duration_ms| LearnedResourceEstimate {
                sample_count: 12,
                upper_duration_ms: Some(upper_duration_ms),
                upper_peak_rss_bytes: None,
                upper_disk_growth_bytes: None,
            }),
            live_usage: None,
            build_jobs: None,
            adopted: None,
            memory_phase: None,
            standalone: false,
        }
    }

    #[test]
    fn a_posted_relief_time_describes_the_machine_that_reported_it() {
        let occupancy = MachineOccupancy::read(
            &[
                occupant("rust-tests", 60_000, Some(300_000)),
                occupant("rust-fmt", 1_000, Some(5_000)),
            ],
            Some(240_000),
        );
        let MachineOccupancy::Predicted(forecast) = occupancy else {
            panic!("a machine that posted a relief time is forecastable");
        };
        assert_eq!(forecast.relief_ms, 240_000);
        assert_eq!(forecast.occupant_count, 2);
    }

    #[test]
    fn a_machine_that_predicts_nothing_is_unforecastable_rather_than_guessed_at() {
        assert_eq!(
            MachineOccupancy::read(
                &[
                    occupant("rust-tests", 60_000, Some(300_000)),
                    occupant("an agent's terminal", 1_000, None),
                ],
                None,
            ),
            MachineOccupancy::Unforecastable
        );
    }

    #[test]
    fn a_machine_running_none_of_cairns_work_is_idle_rather_than_unforecastable() {
        assert_eq!(MachineOccupancy::read(&[], None), MachineOccupancy::Idle);
    }

    #[test]
    fn combining_machines_takes_the_earliest_thing_actually_known() {
        let soon = MachineOccupancy::read(&[occupant("rust-fmt", 1_000, Some(5_000))], Some(4_000));
        let later =
            MachineOccupancy::read(&[occupant("rust-tests", 0, Some(300_000))], Some(300_000));
        let MachineOccupancy::Predicted(forecast) = soon.clone().or_earlier(later.clone()) else {
            panic!("two predictions combine into a prediction");
        };
        assert_eq!(forecast.relief_ms, 4_000);

        let MachineOccupancy::Predicted(forecast) =
            later.clone().or_earlier(MachineOccupancy::Unforecastable)
        else {
            panic!("an unforecastable peer does not erase a real prediction");
        };
        assert_eq!(forecast.relief_ms, 300_000);

        assert_eq!(
            soon.or_earlier(MachineOccupancy::Idle),
            MachineOccupancy::Idle,
            "a refusal taken while some usable machine was empty was not caused by occupancy"
        );
        assert_eq!(
            MachineOccupancy::Unforecastable.or_earlier(MachineOccupancy::Unforecastable),
            MachineOccupancy::Unforecastable
        );
    }
}

use crate::{connection::candidate_rejection, eligibility::PlacementScope, runtime::FleetRuntime};

impl<H> FleetRuntime<H> {
    pub fn occupancy_for_at(
        &self,
        scope: PlacementScope<'_>,
        now_unix_ms: u64,
    ) -> MachineOccupancy {
        let connections = self.connections.lock();
        connections
            .values()
            .filter(|connection| candidate_rejection(connection, scope, now_unix_ms).is_none())
            .map(|connection| {
                MachineOccupancy::read(
                    &connection.snapshot.executing_requests,
                    connection.health.predicted_relief_ms,
                )
            })
            .reduce(MachineOccupancy::or_earlier)
            .unwrap_or(MachineOccupancy::Unforecastable)
    }
}

use crate::{
    connection::{executor_public_name, placement_blindness},
    unix_time_ms,
};
use cairn_common::executor_protocol::{PlacementRejectionReason, SandboxCapabilityEvidence};
use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MeasurementBlindness {
    pub executor_id: String,
    pub name: String,
    pub reason: String,
    pub blind_for_ms: Option<u64>,
}

impl<H> FleetRuntime<H> {
    pub fn capability_identity(
        &self,
        scope: PlacementScope<'_>,
        repair_epochs: &HashMap<String, i64>,
    ) -> String {
        use sha2::Digest as _;
        let now_unix_ms = unix_time_ms();
        let connections = self.connections.lock();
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

    pub fn measurement_blindness(&self, executor_ids: &[String]) -> Vec<MeasurementBlindness> {
        let now_unix_ms = unix_time_ms();
        let connections = self.connections.lock();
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

    pub fn eligible_environments(
        &self,
        scope: PlacementScope<'_>,
        repair_epochs: &HashMap<String, i64>,
    ) -> Vec<(String, String)> {
        let now_unix_ms = unix_time_ms();
        let connections = self.connections.lock();
        let mut environments: Vec<(String, String)> = connections
            .values()
            .filter(|entry| candidate_rejection(entry, scope, now_unix_ms).is_none())
            .map(|entry| {
                let executor_id = entry.identity.executor_id.clone();
                let epoch = repair_epochs.get(&executor_id).copied().unwrap_or(0);
                let identity = crate::preparation::environment_identity(entry, epoch);
                (executor_id, identity)
            })
            .collect();
        environments.sort();
        environments
    }
}

#[cfg(test)]
mod placement_forecast_tests {
    use super::*;
    use crate::rollout_evidence::EXECUTOR_TELEMETRY_STALE_AFTER_MS;
    use crate::testing::{
        executing, fleet_entry, fleet_entry_at, measured_at, runtime_update_hold_fixture, NOW,
    };
    use cairn_common::executor_protocol::MachineRole;
    use cairn_common::executor_protocol::{
        ExecutorSelector, PlacementMobility, PlacementWorkClass, ProjectPlacementRequirements,
        RepositoryLocator,
    };
    use cairn_common::pipe_health::PipeFloorWork;
    use std::sync::Arc;
    use tokio::sync::mpsc;

    const FORECAST_PROJECT: &str = "p";

    fn occupied_fleet() -> FleetRuntime<()> {
        let pool = FleetRuntime::<()>::default();
        for (id, os, colocated, occupant, relief_ms) in [
            ("local", "macos", true, executing("rust-fmt", 4_000), 4_000),
            (
                "bglab-ub",
                "linux",
                false,
                executing("rust-tests", 300_000),
                300_000,
            ),
        ] {
            let (executor_id, mut connection) = fleet_entry(id, os, 0, &[]);
            connection.colocated = colocated;
            Arc::make_mut(&mut connection.snapshot).executing_requests = vec![occupant];
            Arc::make_mut(&mut connection.health).predicted_relief_ms = Some(relief_ms);
            pool.connections.lock().insert(executor_id, connection);
        }
        pool
    }

    fn forecast_scope<'a>(
        repository: &'a RepositoryLocator,
        selector: Option<&'a ExecutorSelector>,
        mobility: PlacementMobility,
    ) -> PlacementScope<'a> {
        PlacementScope {
            project_id: FORECAST_PROJECT,
            repository,
            selector,
            pinned_executor_id: None,
            explicit_executor_name: None,
            resident_executor_id: None,
            mobility,
            cross_verdict_targets: &[],
            verdict_platforms: &[],
            avoided_executor_ids: &[],
            project_requirements: &NO_PROJECT_REQUIREMENTS,
            work_class: PlacementWorkClass::ReviewChecks,
            compiles_rust: false,
            pipe_floor: PipeFloorWork::Process,
            publication: None,
            required_peer_features: &[],
            uses_project_caches: false,
            fenced_spawn: false,
            caller_jobs: [None, None],
        }
    }

    static NO_PROJECT_REQUIREMENTS: ProjectPlacementRequirements = ProjectPlacementRequirements {
        setup_toolchains: Vec::new(),
        prerequisite_scripts: Vec::new(),
        setup_identity: String::new(),
        capabilities: Vec::new(),
        includes_learned: false,
    };

    fn forecast_repository() -> RepositoryLocator {
        RepositoryLocator::ColocatedPath {
            project_id: FORECAST_PROJECT.into(),
            repository_id: FORECAST_PROJECT.into(),
            absolute_path: "/repo".into(),
        }
    }

    #[track_caller]
    fn assert_relief_near(occupancy: &MachineOccupancy, expected_ms: u64, because: &str) {
        let MachineOccupancy::Predicted(forecast) = occupancy else {
            panic!("{because}: expected a prediction, got {occupancy:?}");
        };
        assert_eq!(
            forecast.relief_ms, expected_ms,
            "{because}: expected relief at {expected_ms}ms"
        );
    }

    #[test]
    fn a_forecast_ignores_machines_the_work_could_never_land_on() {
        let pool = occupied_fleet();
        let repository = forecast_repository();
        let scope =
            |selector| forecast_scope(&repository, selector, PlacementMobility::SpillEligible);
        let linux = ExecutorSelector {
            os: Some("linux".into()),
            ..ExecutorSelector::default()
        };
        assert_relief_near(
            &pool.occupancy_for_at(scope(Some(&linux)), NOW),
            300_000,
            "only the machine that can run it speaks for it",
        );
        assert_relief_near(
            &pool.occupancy_for_at(scope(None), NOW),
            4_000,
            "an unconstrained batch is genuinely relieved by whichever frees first",
        );

        let named = ExecutorSelector {
            name: Some("bglab-ub".into()),
            ..ExecutorSelector::default()
        };
        assert_relief_near(
            &pool.occupancy_for_at(scope(Some(&named)), NOW),
            300_000,
            "naming a machine is asking about that machine",
        );

        let unsatisfiable = ExecutorSelector {
            required_toolchains: vec!["matlab".into()],
            ..ExecutorSelector::default()
        };
        assert_eq!(
            pool.occupancy_for_at(scope(Some(&unsatisfiable)), NOW),
            MachineOccupancy::Unforecastable,
            "no eligible machine is no knowledge, never an accidental prediction"
        );
    }

    fn two_remotes() -> FleetRuntime<()> {
        let pool = FleetRuntime::<()>::default();
        for (id, occupant, relief_ms) in [
            ("fast", executing("rust-fmt", 4_000), 4_000),
            ("slow", executing("rust-tests", 300_000), 300_000),
        ] {
            let (executor_id, mut connection) = fleet_entry(id, "linux", 0, &[]);
            connection.colocated = false;
            Arc::make_mut(&mut connection.snapshot).executing_requests = vec![occupant];
            Arc::make_mut(&mut connection.health).predicted_relief_ms = Some(relief_ms);
            pool.connections.lock().insert(executor_id, connection);
        }
        pool
    }

    #[test]
    fn a_forecast_reads_only_machines_placement_itself_would_keep() {
        let repository = forecast_repository();
        let scope = forecast_scope(&repository, None, PlacementMobility::SpillEligible);

        assert_relief_near(
            &two_remotes().occupancy_for_at(scope, NOW),
            4_000,
            "with both eligible, the sooner relief is the honest answer",
        );

        let unserved = two_remotes();
        unserved
            .connections
            .lock()
            .get_mut("fast")
            .unwrap()
            .advertisement
            .make_mut()
            .capabilities
            .projects_served = vec!["another-project".into()];
        assert_relief_near(
            &unserved.occupancy_for_at(scope, NOW),
            300_000,
            "a machine that does not serve this project cannot relieve it",
        );

        let disconnected = two_remotes();
        {
            let mut connections = disconnected.connections.lock();
            let (sender, receiver) = mpsc::unbounded_channel();
            drop(receiver);
            connections.get_mut("fast").unwrap().sender = sender;
        }
        assert_relief_near(
            &disconnected.occupancy_for_at(scope, NOW),
            300_000,
            "a machine whose link has closed cannot relieve anything",
        );
    }

    #[test]
    fn a_colocated_default_binds_untargeted_work_and_releases_targeted_work() {
        let pool = occupied_fleet();
        let repository = forecast_repository();
        assert_relief_near(
            &pool.occupancy_for_at(
                forecast_scope(&repository, None, PlacementMobility::PinnedOrColocated),
                NOW,
            ),
            4_000,
            "untargeted conservative work stays on the machine holding the checkout",
        );

        let named = ExecutorSelector {
            name: Some("bglab-ub".into()),
            ..ExecutorSelector::default()
        };
        assert_relief_near(
            &pool.occupancy_for_at(
                forecast_scope(
                    &repository,
                    Some(&named),
                    PlacementMobility::PinnedOrColocated,
                ),
                NOW,
            ),
            300_000,
            "naming a machine is the permission to leave home, for placement and forecast alike",
        );
    }

    #[test]
    fn a_forecast_ignores_remotes_for_work_whose_checkout_cannot_travel() {
        let repository = RepositoryLocator::ExistingCheckout {
            project_id: FORECAST_PROJECT.into(),
            repository_id: FORECAST_PROJECT.into(),
            absolute_path: "/repo".into(),
        };
        assert_relief_near(
            &occupied_fleet().occupancy_for_at(
                forecast_scope(&repository, None, PlacementMobility::SpillEligible),
                NOW,
            ),
            4_000,
            "a checkout that cannot travel keeps the forecast at home",
        );
    }

    #[test]
    fn an_inference_only_machine_does_not_move_the_check_capability_identity() {
        let repository = forecast_repository();
        let scope = forecast_scope(&repository, None, PlacementMobility::SpillEligible);
        let now = unix_time_ms();
        let pool = FleetRuntime::<()>::default();
        let (id, builder) = fleet_entry_at("fedora", "linux", 0, &[], now);
        pool.connections.lock().insert(id, builder);
        let before = pool.capability_identity(scope, &HashMap::new());
        assert_ne!(
            before,
            FleetRuntime::<()>::default().capability_identity(scope, &HashMap::new()),
            "the builder is eligible, so the identity names it"
        );
        let (id, mut spark) = fleet_entry_at("sp1", "linux", 0, &[], now);
        spark.machine_role = MachineRole::InferenceOnly;
        pool.connections.lock().insert(id, spark);
        assert_eq!(pool.capability_identity(scope, &HashMap::new()), before);
        pool.connections.lock().get_mut("sp1").unwrap().machine_role = MachineRole::General;
        assert_ne!(
            pool.capability_identity(scope, &HashMap::new()),
            before,
            "the same machine as general is eligible, so the identity moves"
        );
    }

    #[test]
    fn attaching_explicit_only_does_not_change_ambient_check_environments() {
        let repository = forecast_repository();
        let scope = forecast_scope(&repository, None, PlacementMobility::SpillEligible);
        let pool = FleetRuntime::<()>::default();
        let now = unix_time_ms();
        let (id, builder) = fleet_entry_at("fedora", "linux", 0, &[], now);
        pool.connections.lock().insert(id, builder);
        let epochs = HashMap::new();
        let read_scope = || {
            (
                pool.eligible_environments(scope, &epochs),
                pool.capability_identity(scope, &epochs),
            )
        };
        let before = read_scope();
        assert_eq!(before.0.len(), 1);
        let (id, mut burst) = fleet_entry_at("sp1", "linux", 0, &[], now);
        burst.machine_role = MachineRole::ExplicitOnly;
        pool.connections.lock().insert(id.clone(), burst);
        assert_eq!(read_scope(), before);
        let selector = ExecutorSelector {
            name: Some("sp1".into()),
            ..Default::default()
        };
        let named = PlacementScope {
            selector: Some(&selector),
            explicit_executor_name: Some("sp1"),
            ..scope
        };
        let environments = pool.eligible_environments(named, &epochs);
        assert_eq!(environments.len(), 1);
        assert_eq!(environments[0].0, id);
        pool.connections.lock().remove(&id);
        assert_eq!(read_scope(), before);
    }

    #[test]
    fn a_machine_recovering_its_telemetry_moves_the_check_capability_identity() {
        const GIB: u64 = 1024 * 1024 * 1024;
        let repository = forecast_repository();
        let scope = forecast_scope(&repository, None, PlacementMobility::SpillEligible);
        let now = unix_time_ms();
        let pool = FleetRuntime::<()>::default();
        let (id, mut fedora) = fleet_entry_at("fedora", "linux", 0, &[], now);
        measured_at(&mut fedora, 0.1, 16 * GIB, 512 * GIB, now);
        pool.connections.lock().insert(id.clone(), fedora);
        let seeing = pool.capability_identity(scope, &HashMap::new());
        assert!(
            pool.measurement_blindness(std::slice::from_ref(&id))
                .is_empty(),
            "fresh readings are not blind"
        );

        let stale_at = now - EXECUTOR_TELEMETRY_STALE_AFTER_MS - 18_000;
        measured_at(
            pool.connections.lock().get_mut(&id).unwrap(),
            0.1,
            16 * GIB,
            512 * GIB,
            stale_at,
        );
        let blind = pool.capability_identity(scope, &HashMap::new());
        assert_ne!(
            blind, seeing,
            "a blind machine is a different fleet from the same machine seeing"
        );
        let blindness = pool.measurement_blindness(std::slice::from_ref(&id));
        assert_eq!(blindness.len(), 1);
        assert_eq!(blindness[0].name, "fedora");
        let blind_for = blindness[0]
            .blind_for_ms
            .expect("a stale reading is dated, so its blindness has a length");
        assert!(
            (18_000..120_000).contains(&blind_for),
            "measured from the bound, not from the reading: {blind_for}"
        );
        assert!(
            pool.measurement_blindness(&["gone".to_string()]).is_empty(),
            "a machine no longer attached is gone, not blind"
        );

        measured_at(
            pool.connections.lock().get_mut(&id).unwrap(),
            0.1,
            16 * GIB,
            512 * GIB,
            unix_time_ms(),
        );
        assert_eq!(
            pool.capability_identity(scope, &HashMap::new()),
            seeing,
            "fresh telemetry returns the fleet to the identity it had before the window"
        );
    }

    #[test]
    fn ending_an_update_hold_moves_the_fleet_suppression_identity() {
        let repository = forecast_repository();
        let scope = forecast_scope(&repository, None, PlacementMobility::SpillEligible);
        let now = unix_time_ms();
        let pool = FleetRuntime::<()>::default();
        let (id, mut entry) = fleet_entry_at("fedora", "linux", 0, &[], now);
        runtime_update_hold_fixture(&mut entry, true);
        pool.connections.lock().insert(id.clone(), entry);
        let held = pool.capability_identity(scope, &HashMap::new());
        runtime_update_hold_fixture(pool.connections.lock().get_mut(&id).unwrap(), false);
        assert_ne!(
            pool.capability_identity(scope, &HashMap::new()),
            held,
            "returning from an update restores an eligible machine and re-arms its Fleet scopes"
        );
    }

    #[test]
    fn a_repair_moves_only_capability_scopes_that_include_the_machine() {
        let repository = forecast_repository();
        let selector = ExecutorSelector {
            name: Some("fedora".into()),
            ..ExecutorSelector::default()
        };
        let scope = forecast_scope(
            &repository,
            Some(&selector),
            PlacementMobility::SpillEligible,
        );
        let now = unix_time_ms();
        let pool = FleetRuntime::<()>::default();
        for name in ["fedora", "bbs"] {
            let (id, entry) = fleet_entry_at(name, "linux", 0, &[], now);
            pool.connections.lock().insert(id, entry);
        }
        let before = pool.capability_identity(scope, &HashMap::new());
        assert_eq!(
            pool.capability_identity(scope, &HashMap::from([("bbs".into(), 1)])),
            before,
            "a repair outside the selector is not evidence about this lane"
        );
        assert_ne!(
            pool.capability_identity(scope, &HashMap::from([("fedora".into(), 1)])),
            before,
            "an eligible machine's declared repair gives its fleet lanes a fresh budget"
        );
    }
}
