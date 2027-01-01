use crate::{connection::note_slow_section, runtime::FleetRuntime};
use cairn_common::executor_protocol::{PersistentCellState, RepositoryLocator, ResidencyHolder};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ResidencyRoute {
    pub holder: ResidencyHolder,
    pub repository: RepositoryLocator,
    pub executor_id: String,
    pub pending: bool,
}

#[derive(Clone, Debug)]
pub struct GrantedCell {
    pub generation: u64,
    pub cell: PersistentCellState,
    pub recorded_unix_ms: u64,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistentResidencyRoutes {
    #[serde(default)]
    routes: Vec<ResidencyRoute>,
}

impl<H> FleetRuntime<H> {
    pub fn with_residency_route_path(path: PathBuf) -> Self {
        // WHY: Old lease-shaped routes cannot be addressed, and adoption retires their cells.
        if let Some(parent) = path.parent() {
            let _ = std::fs::remove_file(parent.join("build-slot-lifetime-routes.json"));
        }
        let mut pool = Self::default();
        pool.residency_route_path = Arc::new(Some(path.clone()));
        match load_residency_routes(&path) {
            Ok(routes) => *pool.residency_routes.lock().unwrap() = routes,
            Err(error) => *pool.residency_route_store_error.lock().unwrap() = Some(error),
        }
        pool
    }

    #[track_caller]
    pub fn update_residency_routes<R>(
        &self,
        mutation: impl FnOnce(&mut HashMap<(String, String), ResidencyRoute>) -> R,
    ) -> Result<R, String> {
        let mut routes = self.residency_routes.lock().unwrap();
        let previous = routes.clone();
        let result = mutation(&mut routes);
        if *routes == previous {
            return Ok(result);
        }
        if let Some(path) = self.residency_route_path.as_ref() {
            let started = std::time::Instant::now();
            let persisted = persist_residency_routes(path, &routes);
            note_slow_section(
                "residency_routes.persist",
                std::panic::Location::caller(),
                started.elapsed(),
            );
            if let Err(error) = persisted {
                *routes = previous;
                *self.residency_route_store_error.lock().unwrap() = Some(error.clone());
                return Err(error);
            }
        }
        *self.residency_route_store_error.lock().unwrap() = None;
        Ok(result)
    }

    pub fn ensure_residency_route_store_available(&self) -> Result<(), String> {
        if self.residency_route_store_error.lock().unwrap().is_none() {
            return Ok(());
        }

        let Some(path) = self.residency_route_path.as_ref() else {
            *self.residency_route_store_error.lock().unwrap() = None;
            return Ok(());
        };
        let mut routes = self.residency_routes.lock().unwrap();
        if self.residency_route_store_error.lock().unwrap().is_none() {
            return Ok(());
        }

        let recovered = load_residency_routes(path)
            .and_then(|recovered| persist_residency_routes(path, &recovered).map(|()| recovered));
        match recovered {
            Ok(recovered) => {
                *routes = recovered;
                *self.residency_route_store_error.lock().unwrap() = None;
                Ok(())
            }
            Err(error) => {
                *self.residency_route_store_error.lock().unwrap() = Some(error.clone());
                Err(error)
            }
        }
    }
}

fn load_residency_routes(path: &Path) -> Result<HashMap<(String, String), ResidencyRoute>, String> {
    if !path.exists() {
        return Ok(HashMap::new());
    }
    let bytes = std::fs::read(path)
        .map_err(|error| format!("read residency route authority {}: {error}", path.display()))?;
    let persisted: PersistentResidencyRoutes = serde_json::from_slice(&bytes).map_err(|error| {
        format!(
            "parse residency route authority {}: {error}",
            path.display()
        )
    })?;
    let mut routes = HashMap::new();
    for route in persisted.routes {
        let key = (route.executor_id.clone(), route.holder.storage_key());
        if routes.insert(key, route).is_some() {
            return Err(format!(
                "residency route authority {} contains duplicate routes",
                path.display()
            ));
        }
    }
    Ok(routes)
}

fn persist_residency_routes(
    path: &Path,
    routes: &HashMap<(String, String), ResidencyRoute>,
) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|error| {
            format!(
                "create residency route authority directory {}: {error}",
                parent.display()
            )
        })?;
    }
    let mut persisted = PersistentResidencyRoutes {
        routes: routes.values().cloned().collect(),
    };

    persisted.routes.sort_by(|a, b| {
        (&a.executor_id, a.holder.storage_key()).cmp(&(&b.executor_id, b.holder.storage_key()))
    });
    let bytes = serde_json::to_vec_pretty(&persisted)
        .map_err(|error| format!("serialize residency route authority: {error}"))?;
    let temporary = path.with_extension(format!("tmp-{}", std::process::id()));
    let mut options = std::fs::OpenOptions::new();
    options.create(true).truncate(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&temporary).map_err(|error| {
        format!(
            "open residency route authority {}: {error}",
            temporary.display()
        )
    })?;
    file.write_all(&bytes).map_err(|error| {
        format!(
            "write residency route authority {}: {error}",
            temporary.display()
        )
    })?;
    file.sync_all().map_err(|error| {
        format!(
            "sync residency route authority {}: {error}",
            temporary.display()
        )
    })?;
    std::fs::rename(&temporary, path).map_err(|error| {
        format!(
            "publish residency route authority {}: {error}",
            path.display()
        )
    })
}

use crate::{
    connection::{link_silence_ms, selected_executor, ExecutorConnectionState, SelectedExecutor},
    execution_lifetime::residency_core_failure,
    link_clock, unix_time_ms,
};
use cairn_common::executor_protocol::{
    CellResidency, ResidencyFailureKind, ResidencyFence, ResidencyResult,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PredictedJobHome {
    pub executor_id: String,
    pub recorded: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteAnswer {
    Live,
    Unanswered(Unanswered),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unanswered {
    pub since_unix_ms: u64,
    pub cause: UnansweredCause,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnansweredCause {
    Disconnected,
    Silent { generation: u64 },
}
#[derive(Debug)]
pub struct RoutedCell {
    pub selected: SelectedExecutor,
    pub residency: CellResidency,
    pub cell_epoch: u64,
    pub occupancy: cairn_common::executor_protocol::CellOccupancy,
}

pub fn last_heard_unix_ms(entry: &ExecutorConnectionState, now_unix_ms: u64) -> u64 {
    entry
        .link_clock
        .received_silence_ms(link_clock::monotonic_now_ns())
        .map_or(entry.last_progress_unix_ms, |silence_ms| {
            now_unix_ms.saturating_sub(silence_ms)
        })
}
pub fn describe_utc_ms(unix_ms: u64) -> String {
    i64::try_from(unix_ms)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map_or_else(
            || format!("{unix_ms}ms"),
            |at| at.format("%Y-%m-%d %H:%M:%S UTC").to_string(),
        )
}
pub fn describe_quiet_ms(ms: u64) -> String {
    let seconds = ms / 1_000;
    match seconds / 60 {
        0 => format!("{seconds}s"),
        minutes => format!("{minutes}m{:02}s", seconds % 60),
    }
}

impl<H> FleetRuntime<H> {
    pub fn reserve_pending_residency_route(&self, route: ResidencyRoute) -> Result<(), String> {
        debug_assert!(route.pending);
        self.update_residency_routes(|routes| {
            use std::collections::hash_map::Entry;
            match routes.entry((route.executor_id.clone(), route.holder.storage_key())) {
                Entry::Vacant(entry) => {
                    entry.insert(route);
                }
                Entry::Occupied(mut entry) if entry.get().pending => {
                    entry.insert(route);
                }
                Entry::Occupied(_) => {}
            }
        })
    }

    pub fn clear_pending_residency_route(&self, route: &ResidencyRoute) {
        if let Err(error) = self.update_residency_routes(|routes| {
            routes.retain(|key, known| {
                key != &(route.executor_id.clone(), route.holder.storage_key())
                    || !known.pending
                    || known.holder != route.holder
            });
        }) {
            tracing::error!(%error, "persist pending residency route removal failed");
        }
    }

    pub fn residency_occupancy(
        &self,
        holder: &ResidencyHolder,
    ) -> Option<cairn_common::executor_protocol::CellOccupancy> {
        self.resolve_residency_operation_route(holder)
            .ok()
            .map(|routed| routed.occupancy)
    }

    pub fn residency_fence(&self, holder: &ResidencyHolder) -> Option<ResidencyFence> {
        self.resolve_residency_operation_route(holder)
            .ok()
            .map(|routed| ResidencyFence {
                holder: routed.residency.holder,
                incarnation_id: routed.residency.incarnation_id,
                cell_epoch: routed.cell_epoch,
            })
    }

    // WHY: a pending route is an acquisition nobody has answered, so it holds no process yet.
    pub fn service_holders(&self) -> Vec<ResidencyHolder> {
        let mut holders: Vec<ResidencyHolder> = Vec::new();
        for route in self.residency_routes.lock().unwrap().values() {
            if !route.pending
                && matches!(route.holder, ResidencyHolder::Service { .. })
                && !holders.contains(&route.holder)
            {
                holders.push(route.holder.clone());
            }
        }
        holders
    }

    pub fn live_processes_of(
        &self,
        holder: &ResidencyHolder,
    ) -> Option<(ResidencyFence, Vec<String>)> {
        let routed = self.resolve_residency_operation_route(holder).ok()?;
        let keys = routed
            .occupancy
            .live_processes()
            .map(|(key, _)| key.clone())
            .collect();
        let fence = ResidencyFence {
            holder: routed.residency.holder,
            incarnation_id: routed.residency.incarnation_id,
            cell_epoch: routed.cell_epoch,
        };
        Some((fence, keys))
    }

    #[allow(clippy::result_large_err)]
    pub fn resolve_residency_operation_route(
        &self,
        holder: &ResidencyHolder,
    ) -> Result<RoutedCell, ResidencyResult> {
        let mut routes = self
            .residency_routes
            .lock()
            .unwrap()
            .values()
            .filter(|route| route.holder == *holder)
            .cloned()
            .collect::<Vec<_>>();
        // WHY: Stable route ordering makes the named refusal deterministic.
        routes.sort_by(|left, right| left.executor_id.cmp(&right.executor_id));
        let now = unix_time_ms();
        let mut routed = Vec::new();
        let mut unanswered = Vec::new();
        let mut unreported = Vec::new();
        let mut ungranted = Vec::new();
        for route in routes {
            match self.route_answer(&route.executor_id, now) {
                RouteAnswer::Live => match self.routed_cell(&route.executor_id, holder) {
                    Some(cell) => routed.push(cell),
                    None if route.pending => ungranted.push(route.executor_id),
                    None => unreported.push(route.executor_id),
                },
                RouteAnswer::Unanswered(_) if route.pending => ungranted.push(route.executor_id),
                RouteAnswer::Unanswered(quiet) => unanswered.push((route.executor_id, quiet)),
            }
        }
        if routed.len() > 1 {
            return Err(residency_core_failure(
                ResidencyFailureKind::ConflictingDeclaration,
                "multiple executors report the same execution environment",
                None,
            ));
        }
        if let Some(cell) = routed.pop() {
            return Ok(cell);
        }
        let diagnostic = if let Some((executor_id, quiet)) = unanswered
            .iter()
            .min_by_key(|(_, quiet)| now.saturating_sub(quiet.since_unix_ms))
        {
            let state = match quiet.cause {
                UnansweredCause::Disconnected => "disconnected".to_string(),
                UnansweredCause::Silent { generation } => {
                    format!("connected but silent on link generation {generation}")
                }
            };
            format!(
                "{} holds this execution environment and has not answered since {} ({} ago; {state})",
                self.executor_name_for_text(executor_id),
                describe_utc_ms(quiet.since_unix_ms),
                describe_quiet_ms(now.saturating_sub(quiet.since_unix_ms)),
            )
        } else if let Some(executor_id) = unreported.first() {
            format!(
                "{}'s latest report no longer carries this execution environment",
                self.executor_name_for_text(executor_id)
            )
        } else if let Some(executor_id) = ungranted.first() {
            format!(
                "this execution environment's acquisition on {} has not been granted yet",
                self.executor_name_for_text(executor_id)
            )
        } else {
            "no executor holds a route to this execution environment".to_string()
        };
        Err(residency_core_failure(
            ResidencyFailureKind::Unavailable,
            diagnostic,
            None,
        ))
    }

    pub fn routed_cell(&self, executor_id: &str, holder: &ResidencyHolder) -> Option<RoutedCell> {
        let granted = self
            .granted_cells
            .lock()
            .unwrap()
            .get(&(executor_id.to_owned(), holder.storage_key()))
            .cloned();
        let connections = self.connections.lock();
        let entry = connections.get(executor_id)?;
        let cell = granted
            .filter(|granted| granted.generation == entry.generation)
            .map(|granted| granted.cell)
            .or_else(|| {
                entry
                    .snapshot
                    .cells
                    .iter()
                    .find(|cell| {
                        cell.residency
                            .as_ref()
                            .is_some_and(|residency| residency.holder == *holder)
                    })
                    .cloned()
            })?;
        Some(RoutedCell {
            selected: selected_executor(entry),
            residency: cell.residency?,
            cell_epoch: cell.cell_epoch,
            occupancy: cell.occupancy,
        })
    }

    pub fn residency_route_executor(&self, holder: &ResidencyHolder) -> Option<String> {
        self.live_residency_route_executor(holder).or_else(|| {
            self.residency_routes
                .lock()
                .unwrap()
                .values()
                .find(|route| route.holder == *holder)
                .map(|route| route.executor_id.clone())
        })
    }

    pub fn job_home_executor(&self, holder: &ResidencyHolder) -> Option<String> {
        self.live_residency_route_executor(holder).or_else(|| {
            self.connections
                .lock()
                .values()
                .find(|entry| entry.colocated && !entry.sender.is_closed())
                .map(|entry| entry.identity.executor_id.clone())
        })
    }

    pub fn predicted_job_home(&self, holder: &ResidencyHolder) -> Option<PredictedJobHome> {
        if let Some(executor_id) = self.residency_route_executor(holder) {
            return Some(PredictedJobHome {
                executor_id,
                recorded: true,
            });
        }
        self.job_home_executor(holder)
            .map(|executor_id| PredictedJobHome {
                executor_id,
                recorded: false,
            })
    }

    pub fn live_residency_route_executor(&self, holder: &ResidencyHolder) -> Option<String> {
        let routed = self
            .residency_routes
            .lock()
            .unwrap()
            .values()
            .filter(|route| route.holder == *holder)
            .map(|route| route.executor_id.clone())
            .collect::<Vec<_>>();
        let now = unix_time_ms();
        routed
            .into_iter()
            .find(|executor_id| self.route_answer(executor_id, now) == RouteAnswer::Live)
    }

    pub fn link_absent_since(&self, executor_id: &str, now_unix_ms: u64) -> u64 {
        let stamp = *self
            .link_absence_since
            .lock()
            .unwrap()
            .entry(executor_id.to_string())
            .or_insert_with(link_clock::monotonic_now_ns);
        now_unix_ms.saturating_sub(link_clock::awake_ms_since(stamp))
    }

    pub fn route_answer(&self, executor_id: &str, now_unix_ms: u64) -> RouteAnswer {
        let present = self.connections.lock().get(executor_id).map(|entry| {
            (
                entry.sender.is_closed(),
                entry.generation,
                last_heard_unix_ms(entry, now_unix_ms),
                link_silence_ms(entry, now_unix_ms),
            )
        });
        match present {
            // WHY: Release the connection table before consulting the absence clock, matching attach.
            None => RouteAnswer::Unanswered(Unanswered {
                since_unix_ms: self.link_absent_since(executor_id, now_unix_ms),
                cause: UnansweredCause::Disconnected,
            }),
            Some((true, _, last_heard_unix_ms, _)) => RouteAnswer::Unanswered(Unanswered {
                since_unix_ms: last_heard_unix_ms,
                cause: UnansweredCause::Disconnected,
            }),
            // WHY: The runner spending time asleep does not spend the link's silence grace.
            Some((false, generation, _, Some(silence_ms))) => RouteAnswer::Unanswered(Unanswered {
                since_unix_ms: now_unix_ms.saturating_sub(silence_ms),
                cause: UnansweredCause::Silent { generation },
            }),
            Some((false, _, _, None)) => RouteAnswer::Live,
        }
    }
}

use cairn_common::executor_protocol::{
    ExecutorMessage, ResidencyOperation, ResidencyRuntimeConfig,
};

pub type ReleasingResidencies = HashMap<(String, String), (u64, ResidencyFence)>;

pub const GRANT_CONFIRMATION_GRACE_MS: u64 = 60_000;

pub const PREVIOUS_HOME_RETENTION_MS: u64 = 7 * 24 * 60 * 60 * 1000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreviousHome {
    pub executor_id: String,
    pub recorded_at_unix_ms: u64,
}

impl<H> FleetRuntime<H> {
    pub fn record_residency_result(
        &self,
        executor_id: &str,
        generation: u64,
        result: &ResidencyResult,
    ) {
        match result {
            ResidencyResult::State { cell } => {
                if let Some(residency) = cell.residency.as_ref() {
                    self.remember_previous_home(&residency.holder, executor_id);
                    let key = (executor_id.to_owned(), residency.holder.storage_key());
                    if let Err(error) = self.update_residency_routes(|routes| {
                        routes.insert(
                            key.clone(),
                            ResidencyRoute {
                                holder: residency.holder.clone(),
                                repository: residency.repository.clone(),
                                executor_id: executor_id.to_owned(),
                                pending: false,
                            },
                        );
                        // WHY: Concurrent snapshots must observe the grant and its route together.
                        self.granted_cells.lock().unwrap().insert(
                            key.clone(),
                            GrantedCell {
                                generation,
                                cell: cell.clone(),
                                recorded_unix_ms: unix_time_ms(),
                            },
                        );
                    }) {
                        tracing::error!(%error, "persist authoritative residency route failed");
                    }
                }
            }
            ResidencyResult::Released { holder, .. } => {
                let released = holder.storage_key();
                if let Err(error) = self.update_residency_routes(|routes| {
                    routes.retain(|(_, known_holder), _| known_holder != &released);
                    self.granted_cells
                        .lock()
                        .unwrap()
                        .retain(|(_, known_holder), _| known_holder != &released);
                }) {
                    tracing::error!(%error, "persist released residency route removal failed");
                }
            }
            ResidencyResult::ConflictMaterialized { .. } | ResidencyResult::CheckoutHeld { .. } => {
            }
            ResidencyResult::ServiceRecovering { .. } | ResidencyResult::Failed { .. } => {}
        }
    }

    pub fn remember_previous_home(&self, holder: &ResidencyHolder, executor_id: &str) {
        if !matches!(holder, ResidencyHolder::Job { .. }) {
            return;
        }
        let now = unix_time_ms();
        let mut homes = self.previous_homes.lock().unwrap();
        homes.retain(|_, home| {
            now.saturating_sub(home.recorded_at_unix_ms) < PREVIOUS_HOME_RETENTION_MS
        });
        homes.insert(
            holder.storage_key(),
            PreviousHome {
                executor_id: executor_id.to_owned(),
                recorded_at_unix_ms: now,
            },
        );
    }

    pub fn release_residency_on(&self, executor_id: &str, generation: u64, fence: ResidencyFence) {
        tracing::warn!(
            executor = %executor_id,
            holder = %fence.holder,
            "releasing an execution environment whose owner now lives elsewhere"
        );
        // WHY: The executor owns disposal of its leftover cell; the runner does not await a reply.
        let _ = self.send_to(
            executor_id,
            generation,
            ExecutorMessage::ResidencyRequest {
                granted_entry_id: None,
                correlation_id: uuid::Uuid::new_v4().to_string(),
                config: ResidencyRuntimeConfig::NotRequired,
                operation: ResidencyOperation::Release { fence },
                object_routes: Vec::new(),
            },
        );
    }

    pub fn forget_superseded_routes(&self, holder: &ResidencyHolder, live_executor_id: &str) {
        if let Err(error) = self.update_residency_routes(|routes| {
            routes.retain(|_, route| {
                route.holder != *holder || route.executor_id == live_executor_id
            });
        }) {
            tracing::error!(%error, "persist superseded residency route removal failed");
        }
    }
    pub fn reconcile_residency_snapshot(
        &self,
        executor_id: &str,
        generation: u64,
        routes: Vec<(ResidencyRoute, ResidencyFence)>,
        connected: &std::collections::HashSet<String>,
    ) {
        let reported_holders = routes
            .iter()
            .map(|(route, _)| route.holder.storage_key())
            .collect::<std::collections::HashSet<_>>();
        let now = unix_time_ms();
        let mut superseded = Vec::new();
        if let Err(error) = self.update_residency_routes(|known| {
            // WHY: An older snapshot must not erase a grant that the executor has not yet reported.
            let mut granted = self.granted_cells.lock().unwrap();
            granted.retain(|(granted_executor, holder_key), evidence| {
                granted_executor.as_str() != executor_id
                    || (!reported_holders.contains(holder_key)
                        && evidence.generation == generation
                        && now.saturating_sub(evidence.recorded_unix_ms)
                            < GRANT_CONFIRMATION_GRACE_MS)
            });
            let mut releasing = self.releasing_residencies.lock().unwrap();
            releasing.retain(|(machine, _), (session, fence)| {
                machine != executor_id
                    || (*session == generation
                        && routes.iter().any(|(_, reported)| reported == fence))
            });
            known.retain(|key, route| {
                key.0.as_str() != executor_id || route.pending || granted.contains_key(key)
            });
            drop(granted);
            for (route, fence) in routes {
                // WHY: Release waits for bound work; snapshots in that window cannot restore the route.
                if releasing
                    .get(&(executor_id.to_string(), route.holder.storage_key()))
                    .is_some_and(|(session, released)| *session == generation && *released == fence)
                {
                    continue;
                }
                // WHY: A returning machine must not reassert a route that another live machine already holds.
                if known.values().any(|held| {
                    !held.pending
                        && held.holder == route.holder
                        && held.executor_id != *executor_id
                        && connected.contains(&held.executor_id)
                }) {
                    superseded.push(fence);
                    continue;
                }
                known.insert(
                    (route.executor_id.clone(), route.holder.storage_key()),
                    route,
                );
            }
        }) {
            tracing::error!(%error, "persist executor residency route snapshot failed");
        }
        for fence in superseded {
            self.release_residency_on(executor_id, generation, fence);
        }
    }
}

use crate::{candidate::HostedWork, execution_lifetime::residency_queue_entry_id};
use cairn_common::executor_protocol::{
    CellRequest, HomeAffinity, MutationPolicy, PlacementMobility, PlacementWorkClass,
    ResidencyAcquireRequest, ScratchSyncEstimate, RESIDENCY_ACQUIRE_ATTEMPT_ID,
};
use cairn_common::wire_vocabulary::CellPriority;
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;

pub const RUNTIME_CONFIG_WAIT_MS: u64 = 30_000;

pub fn residency_runtime_config_request(residency: &CellResidency) -> CellRequest {
    let now = unix_time_ms();
    residency_placement_request(&ResidencyAcquireRequest {
        dev_setup_memory_bytes: 0,
        dev_home_actor: None,
        explicit_executor_name: None,
        holder: residency.holder.clone(),
        repository: residency.repository.clone(),
        executor: None,
        owner_ref: residency.owner_ref.clone(),
        selector: residency.selector.clone(),
        initial_base_commit: residency.current_base_commit.clone(),
        footprint: residency.footprint,
        death_policy: residency.death_policy.clone(),
        priority: CellPriority::AgentInteractive,
        wait_horizon_unix_ms: now.saturating_add(RUNTIME_CONFIG_WAIT_MS),
        waiting_since_unix_ms: now,
    })
}

#[derive(Clone, Debug, Default)]
pub struct HomePrices {
    pub home_affinity: Option<HomeAffinity>,
    pub scratch_sync: Option<ScratchSyncEstimate>,
    pub fenced_spawn: bool,
    pub hosted_work: Option<HostedWork>,
}

impl HomePrices {
    pub fn placement(&self, acquisition: &ResidencyAcquireRequest) -> CellRequest {
        let mut request = residency_placement_request(acquisition);
        request.fenced_spawn = self.fenced_spawn;
        let relay_only = request
            .executor
            .as_ref()
            .and_then(|selector| selector.containment.as_ref())
            .is_some_and(cairn_common::executor_protocol::WorkloadEnvelope::is_relay_only);
        if relay_only {
            request
                .required_peer_features
                .push(cairn_common::executor_protocol::PeerFeature::RelayOnlyNetwork);
        }
        request
    }
}

pub fn residency_placement_request(acquisition: &ResidencyAcquireRequest) -> CellRequest {
    CellRequest {
        cross_verdict_targets: Vec::new(),
        request_id: residency_queue_entry_id(&acquisition.holder),
        attempt_id: RESIDENCY_ACQUIRE_ATTEMPT_ID.into(),
        project_id: acquisition.repository.project_id().to_string(),
        repository: match &acquisition.repository {
            RepositoryLocator::ColocatedPath { .. } => {
                let identity = acquisition.repository.identity();
                RepositoryLocator::ManagedObjects {
                    project_id: identity.project_id,
                    repository_id: identity.repository_id,
                    object_format: identity.object_format,
                }
            }
            repository => repository.clone(),
        },
        base_commit: acquisition.initial_base_commit.clone(),
        command: acquisition.holder.storage_key(),
        command_class: cairn_common::executor_protocol::CellCommandClass::Other,
        placement_work_class: match acquisition.holder {
            ResidencyHolder::Service { .. } => PlacementWorkClass::Services,
            ResidencyHolder::DevInstance { .. } | ResidencyHolder::BranchPreview { .. } => {
                PlacementWorkClass::DevInstances
            }
            ResidencyHolder::Job { .. }
            | ResidencyHolder::ProjectTerminals { .. }
            | ResidencyHolder::Workflow { .. } => PlacementWorkClass::AgentSessions,
        },
        owner: acquisition.owner_ref.clone().or_else(|| {
            Some(cairn_common::executor_protocol::CellOwnerRef {
                project_id: acquisition.repository.project_id().to_string(),
                project_key: None,
                issue_number: None,
                job_id: None,
                execution_seq: None,
                node_kind: None,
            })
        }),
        cwd: String::new(),
        env: Vec::new(),
        priority: acquisition.priority,
        wait_horizon_unix_ms: acquisition.wait_horizon_unix_ms,
        waiting_since_unix_ms: acquisition.waiting_since_unix_ms,
        timeout_ms: 0,
        mutation_policy: MutationPolicy::PureVerdict,
        requesting_job_id: None,
        affinity_key: Some(format!("residency:{}", acquisition.holder.storage_key())),
        executor: acquisition
            .explicit_executor_name
            .as_ref()
            .filter(|_| acquisition.dev_home_actor.is_some())
            .map(|name| cairn_common::executor_protocol::ExecutorSelector {
                name: Some(name.clone()),
                ..Default::default()
            })
            .or_else(|| acquisition.executor.clone()),
        pinned_executor_id: None,
        placement_mobility: PlacementMobility::SpillEligible,
        verdict_platforms: Vec::new(),
        avoided_executor_ids: Vec::new(),
        project_requirements: Default::default(),
        sealed_workspace_check: None,
        command_resource_identity: None,
        resource_reservation: acquisition.admission_reservation(),
        learned_estimate: None,
        scratch_sync: None,
        pin_basis: None,
        explicit_executor_name: acquisition.explicit_executor_name.clone(),
        resident_executor_id: None,
        home_affinity: None,
        publication: None,
        project_caches: None,
        required_peer_features: Vec::new(),
        fenced_spawn: false,
    }
}

// WHY: A commit-specific attempt prevents concurrent refresh transfers from revoking each other.
pub fn residency_refresh_request(
    residency: &CellResidency,
    fence: &ResidencyFence,
    base_commit: &str,
) -> CellRequest {
    let mut request = residency_placement_request(&ResidencyAcquireRequest {
        dev_setup_memory_bytes: 0,
        dev_home_actor: None,
        explicit_executor_name: None,
        holder: residency.holder.clone(),
        repository: residency.repository.clone(),
        executor: None,
        owner_ref: residency.owner_ref.clone(),
        selector: residency.selector.clone(),
        initial_base_commit: residency.current_base_commit.clone(),
        footprint: residency.footprint,
        death_policy: residency.death_policy.clone(),
        priority: CellPriority::AgentInteractive,
        // WHY: Refresh bypasses admission; this horizon bounds only its object-transfer authorization.
        wait_horizon_unix_ms: unix_time_ms().saturating_add(30_000),
        waiting_since_unix_ms: unix_time_ms(),
    });
    request.request_id = format!("residency-refresh:{}", residency.holder.storage_key());
    request.attempt_id = format!(
        "{}:{}:{}",
        fence.incarnation_id, fence.cell_epoch, base_commit
    );
    request.base_commit = base_commit.to_string();
    request
}

pub fn residency_operation_holder(operation: &ResidencyOperation) -> Option<&ResidencyHolder> {
    match operation {
        ResidencyOperation::Acquire { .. } => None,
        ResidencyOperation::Reclaim { fence }
        | ResidencyOperation::Renew { fence }
        | ResidencyOperation::Release { fence }
        | ResidencyOperation::StartProcess { fence, .. }
        | ResidencyOperation::StopProcess { fence, .. }
        | ResidencyOperation::RecoverService { fence, .. }
        | ResidencyOperation::WriteProcessInput { fence, .. }
        | ResidencyOperation::ResizePty { fence, .. }
        | ResidencyOperation::MaterializeConflict { fence, .. }
        | ResidencyOperation::RefreshCheckout { fence, .. } => Some(&fence.holder),
    }
}

use crate::{
    eligibility::setup_toolchain_deficiency,
    preparation::{applicable_refusal, refused, runs_project_setup},
};
use cairn_common::executor_protocol::PlacementRejectionReason;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnvironmentEviction {
    pub executor: String,
    pub cause: EvictionCause,
    pub lost_processes: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EvictionCause {
    Disconnected { absent_ms: u64 },
    Silent { silent_ms: u64, generation: u64 },
    CannotPrepareProject { project_id: String, detail: String },
    Drained,
    CannotFence { detail: String },
}

pub const HOME_WITHDRAWAL_MS: u64 = 15 * 60 * 1000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WithdrawnHome {
    pub executor_id: String,
    pub generation: u64,
    pub withdrawn_at_unix_ms: u64,
}

impl WithdrawnHome {
    pub fn stands(&self, live_generation: Option<u64>, now_unix_ms: u64) -> bool {
        live_generation == Some(self.generation)
            && now_unix_ms.saturating_sub(self.withdrawn_at_unix_ms) < HOME_WITHDRAWAL_MS
    }
}

pub fn home_withdrawal_diagnostic(
    holder: &ResidencyHolder,
    machine: &str,
    refusal: &str,
) -> String {
    let minutes = HOME_WITHDRAWAL_MS / 60_000;
    let refused = home_refusal_sentence(holder, machine, refusal);
    match holder {
        ResidencyHolder::Job { .. } => format!(
            "{refused}. The job is withdrawn from {machine}, so its next batch acquires its environment on another machine; {machine} is considered for it again once it reconnects, or after {minutes} minutes"
        ),
        _ => format!(
            "{refused}. It is withdrawn from {machine}, so its next acquisition is placed on another machine; {machine} is considered for it again once it reconnects, or after {minutes} minutes"
        ),
    }
}
pub fn home_refusal_sentence(holder: &ResidencyHolder, machine: &str, refusal: &str) -> String {
    match holder {
        ResidencyHolder::Job { .. } => {
            format!("{machine} refused to provision this job's execution environment: {refusal}")
        }
        other => format!(
            "{machine} refused to provision the execution environment of {}: {refusal}",
            describe_holder(other)
        ),
    }
}
pub fn describe_holder(holder: &ResidencyHolder) -> String {
    match holder {
        ResidencyHolder::Job { job_id } => format!("job {job_id}"),
        other => other.storage_key(),
    }
}
pub fn live_resident_process_labels(
    entry: &ExecutorConnectionState,
    holder: &ResidencyHolder,
) -> Vec<String> {
    entry
        .snapshot
        .cells
        .iter()
        .filter(|cell| {
            cell.residency
                .as_ref()
                .is_some_and(|residency| residency.holder == *holder)
        })
        .flat_map(|cell| cell.occupancy.processes.values())
        .filter(|process| process.is_live())
        .map(|process| crate::rollout_evidence::resident_process_label(&process.kind))
        .collect()
}
impl<H> FleetRuntime<H> {
    pub fn take_environment_eviction(
        &self,
        holder: &ResidencyHolder,
    ) -> Option<EnvironmentEviction> {
        self.environment_evictions
            .lock()
            .unwrap()
            .remove(&holder.storage_key())
    }
    pub fn withdraw_refusing_home(
        &self,
        holder: &ResidencyHolder,
        selected: &SelectedExecutor,
        narrowed_to_this_machine: bool,
        result: ResidencyResult,
    ) -> (ResidencyResult, bool) {
        let ResidencyResult::Failed {
            kind,
            diagnostic,
            cell_outcome,
            contended,
        } = result
        else {
            return (result, false);
        };
        // WHY: A contended lock can clear before the next request, so it does not justify withdrawal.
        if contended || !crate::placement::residency_failure_withdraws_home(&kind) {
            return (
                ResidencyResult::Failed {
                    kind,
                    diagnostic,
                    cell_outcome,
                    contended,
                },
                false,
            );
        }
        if narrowed_to_this_machine {
            let machine = self.executor_name_for_text(&selected.executor_id);
            return (
                ResidencyResult::Failed {
                    kind,
                    diagnostic: home_refusal_sentence(holder, &machine, &diagnostic),
                    cell_outcome,
                    contended,
                },
                false,
            );
        }
        let now = unix_time_ms();
        {
            let mut withdrawn = self.withdrawn_homes.lock().unwrap();
            // WHY: Owners that never acquire again cannot clean up their own entries.
            withdrawn.retain(|_, homes| {
                homes.retain(|home| {
                    now.saturating_sub(home.withdrawn_at_unix_ms) < HOME_WITHDRAWAL_MS
                });
                !homes.is_empty()
            });
            let homes = withdrawn.entry(holder.storage_key()).or_default();
            homes.retain(|home| home.executor_id != selected.executor_id);
            homes.push(WithdrawnHome {
                executor_id: selected.executor_id.clone(),
                generation: selected.generation,
                withdrawn_at_unix_ms: now,
            });
        }
        let machine = self.executor_name_for_text(&selected.executor_id);
        tracing::warn!(
            %holder,
            executor = %machine,
            generation = selected.generation,
            ?kind,
            %diagnostic,
            "machine refused to provision an execution environment; withdrawn from this owner's placement"
        );
        (
            ResidencyResult::Failed {
                kind,
                diagnostic: home_withdrawal_diagnostic(holder, &machine, &diagnostic),
                cell_outcome,
                contended,
            },
            true,
        )
    }
    pub fn withdrawn_home_executors(&self, holder: &ResidencyHolder) -> Vec<String> {
        let key = holder.storage_key();
        let Some(homes) = self.withdrawn_homes.lock().unwrap().get(&key).cloned() else {
            return Vec::new();
        };
        // WHY: Release the withdrawal map before consulting the connection table.
        let now = unix_time_ms();
        let (standing, lapsed): (Vec<_>, Vec<_>) = homes
            .into_iter()
            .partition(|home| home.stands(self.live_generation(&home.executor_id), now));
        if !lapsed.is_empty() {
            let mut withdrawn = self.withdrawn_homes.lock().unwrap();
            if let Some(homes) = withdrawn.get_mut(&key) {
                homes.retain(|home| !lapsed.contains(home));
                if homes.is_empty() {
                    withdrawn.remove(&key);
                }
            }
        }
        standing.into_iter().map(|home| home.executor_id).collect()
    }
    pub fn home_preparation_rejection(
        &self,
        executor_id: &str,
        repository: &RepositoryLocator,
        project_id: &str,
    ) -> Option<PlacementRejectionReason> {
        if !runs_project_setup(repository) {
            return None;
        }
        let requirements = self
            .known_project_requirements
            .lock()
            .unwrap()
            .get(project_id)
            .cloned()?;
        let connections = self.connections.lock();
        let entry = connections.get(executor_id)?;
        setup_toolchain_deficiency(&entry.advertisement.capabilities, project_id, &requirements)
            .or_else(|| {
                applicable_refusal(
                    &entry.preparation_refusals,
                    project_id,
                    repository,
                    &requirements,
                )
                .map(refused)
            })
    }
    #[allow(clippy::result_large_err)]
    pub fn evict_home(
        &self,
        holder: &ResidencyHolder,
        selected: &SelectedExecutor,
        cause: EvictionCause,
    ) -> Result<(), ResidencyResult> {
        let lost_processes = self
            .connections
            .lock()
            .get(&selected.executor_id)
            .map(|entry| live_resident_process_labels(entry, holder))
            .unwrap_or_default();
        let fence = self
            .connections
            .lock_uninstrumented()
            .unwrap()
            .get(&selected.executor_id)
            .and_then(|entry| {
                entry.snapshot.cells.iter().find_map(|cell| {
                    cell.residency
                        .as_ref()
                        .filter(|residency| residency.holder == *holder)
                        .map(|residency| ResidencyFence {
                            holder: residency.holder.clone(),
                            incarnation_id: residency.incarnation_id.clone(),
                            cell_epoch: cell.cell_epoch,
                        })
                })
            });
        if let Err(error) = self.update_residency_routes(|routes| {
            if let Some(fence) = &fence {
                self.releasing_residencies.lock().unwrap().insert(
                    (selected.executor_id.clone(), holder.storage_key()),
                    (selected.generation, fence.clone()),
                );
            }
            routes.retain(|_, route| route.holder != *holder);
        }) {
            self.releasing_residencies
                .lock()
                .unwrap()
                .remove(&(selected.executor_id.clone(), holder.storage_key()));
            return Err(residency_core_failure(
                ResidencyFailureKind::Persistence,
                format!("release the evicted execution environment route: {error}"),
                None,
            ));
        }
        if let Some(fence) = fence {
            self.release_residency_on(&selected.executor_id, selected.generation, fence);
        }
        let executor = self.executor_name_for_text(&selected.executor_id);
        tracing::warn!(
            %holder,
            %executor,
            ?cause,
            "execution environment's machine will not serve its next batch; rebuilding it through placement"
        );
        self.environment_evictions.lock().unwrap().insert(
            holder.storage_key(),
            EnvironmentEviction {
                executor,
                cause,
                lost_processes,
            },
        );
        Ok(())
    }
    pub fn unfenceable_service_home(
        &self,
        holder: &ResidencyHolder,
        executor_id: &str,
        prices: &HomePrices,
    ) -> Option<String> {
        if !prices.fenced_spawn || !matches!(holder, ResidencyHolder::Service { .. }) {
            return None;
        }
        self.connections
            .lock()
            .get(executor_id)?
            .advertisement
            .capabilities
            .fence_unavailable
            .clone()
    }
    pub fn executor_id_named(&self, name: &str) -> Option<String> {
        self.connections
            .lock()
            .values()
            .find(|entry| executor_names_match(name, &executor_public_name(entry)))
            .map(|entry| entry.identity.executor_id.clone())
    }
    pub fn fence_gap(&self, executor_id: &str) -> Option<String> {
        let connections = self.connections.lock();
        let capabilities = &connections.get(executor_id)?.advertisement.capabilities;
        let reason = capabilities.fence_unavailable.as_ref()?;
        Some(format!(
            "it is {}/{} and {reason}",
            capabilities.os, capabilities.arch
        ))
    }
    pub fn home_refusing_resident(
        &self,
        holder: &ResidencyHolder,
        fenced_spawn: bool,
    ) -> Option<String> {
        let executor_id = self.live_residency_route_executor(holder)?;
        let connections = self.connections.lock();
        let entry = connections.get(&executor_id)?;
        if crate::connection::entry_refuses(entry, true) {
            return Some(crate::connection::drain_rejection(entry).describe());
        }
        if fenced_spawn {
            if let Some(reason) = &entry.advertisement.capabilities.fence_unavailable {
                return Some(
                    PlacementRejectionReason::FenceUnavailable {
                        reason: reason.clone(),
                    }
                    .describe(),
                );
            }
        }
        None
    }
}

use crate::{
    connection::{candidate_rejection, executor_public_name},
    eligibility::{repository_is_transferable, PlacementScope},
};
use cairn_common::executor_protocol::{executor_names_match, FleetSnapshot};

pub fn cell_live_work(occupancy: &cairn_common::executor_protocol::CellOccupancy) -> Vec<String> {
    let mut held: Vec<String> = occupancy
        .live_processes()
        .map(|(_, process)| crate::rollout_evidence::resident_process_label(&process.kind))
        .collect();
    if occupancy.command.is_some() || occupancy.draining.is_some() {
        held.push("a run batch in flight".into());
    }
    held
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DrainResidents {
    pub environments: usize,
    pub held: Vec<HeldEnvironment>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeldEnvironment {
    pub owner: String,
    pub held_by: Vec<String>,
}

impl DrainResidents {
    pub fn of(snapshot: &FleetSnapshot) -> Self {
        let mut residents = Self::default();
        for cell in &snapshot.cells {
            let Some(residency) = cell.residency.as_ref() else {
                continue;
            };
            residents.environments += 1;
            let held_by = cell_live_work(&cell.occupancy);
            if !held_by.is_empty() {
                residents.held.push(HeldEnvironment {
                    owner: describe_holder(&residency.holder),
                    held_by,
                });
            }
        }

        residents.held.sort_by(|a, b| a.owner.cmp(&b.owner));
        residents
    }

    pub fn headline(&self) -> String {
        format!(
            "refusing new work; {} resident environment{}, {} held by live processes",
            self.environments,
            if self.environments == 1 { "" } else { "s" },
            self.held.len()
        )
    }

    pub fn holders(&self) -> String {
        self.held
            .iter()
            .map(|held| format!("{}, by {}", held.owner, held.held_by.join(", ")))
            .collect::<Vec<_>>()
            .join("; ")
    }

    pub fn account(&self) -> String {
        if self.environments == 0 {
            return "Nothing is resident there.".into();
        }
        let idle = self.environments.saturating_sub(self.held.len());
        let mut text = format!(
            "It keeps {} resident environment{}, {} held by live processes",
            self.environments,
            if self.environments == 1 { "" } else { "s" },
            self.held.len()
        );
        if !self.held.is_empty() {
            text.push_str(&format!(
                " and left alone until that work stops ({})",
                self.holders()
            ));
        }
        match idle {
            0 => {}
            1 => text.push_str("; the idle one is released at its job's next batch and acquired on a machine that is not draining"),
            _ => text.push_str("; each idle one is released at its job's next batch and acquired on a machine that is not draining"),
        }
        text.push('.');
        text
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DrainedHome {
    pub machine: String,
    pub held_by: Vec<String>,
}

impl DrainedHome {
    pub fn sentence(&self) -> String {
        match self.held_by.as_slice() {
            [] => format!(
                "**{}** is draining, and this batch was placed there because no other machine can take this job's environment.",
                self.machine
            ),
            held => format!(
                "**{}** is draining, and this batch was placed there because {} {} this job's environment there. Once nothing live holds it, the next batch moves to a machine that is not draining.",
                self.machine,
                held.join(", "),
                if held.len() == 1 { "holds" } else { "hold" }
            ),
        }
    }
}

impl<H> FleetRuntime<H> {
    pub fn machine_other_than(&self, home: &str, mut request: CellRequest) -> Option<String> {
        if !repository_is_transferable(&request.repository) {
            return None;
        }
        if runs_project_setup(&request.repository) {
            if let Some(known) = self
                .known_project_requirements
                .lock()
                .unwrap()
                .get(&request.project_id)
            {
                *request.project_requirements = known.clone();
            }
        }
        if !matches!(request.repository, RepositoryLocator::ScratchOnly { .. })
            && self
                .colocated_population_projects
                .lock()
                .unwrap()
                .contains(&request.project_id)
        {
            request.pinned_executor_id = Some(COLOCATED_EXECUTOR_ID.into());
        }
        let pin_each =
            request.pinned_executor_id.is_none() && !request.placement_mobility.may_spill();
        let now = unix_time_ms();
        let connections = self.connections.lock();
        let mut candidates: Vec<_> = connections
            .values()
            .filter(|entry| entry.identity.executor_id != home)
            .collect();
        candidates.sort_by(|a, b| {
            (!a.colocated, &a.identity.executor_id).cmp(&(!b.colocated, &b.identity.executor_id))
        });
        candidates.into_iter().find_map(|entry| {
            if pin_each {
                request.pinned_executor_id = Some(entry.identity.executor_id.clone());
            }
            candidate_rejection(entry, PlacementScope::of(&request), now)
                .is_none()
                .then(|| entry.identity.executor_id.clone())
        })
    }
    pub fn home_protocol_refusal(
        &self,
        executor_id: &str,
        request: &CellRequest,
    ) -> Option<String> {
        let connections = self.connections.lock();
        let entry = connections.get(executor_id)?;
        crate::eligibility::peer_protocol_rejection(
            entry.peer_protocol,
            PlacementScope::of(request),
        )
        .map(|rejection| rejection.describe())
    }
    pub fn drained_home_can_withdraw(
        &self,
        executor_id: &str,
        acquisition: &ResidencyAcquireRequest,
    ) -> bool {
        if acquisition
            .executor
            .as_ref()
            .and_then(|selector| selector.name.as_deref())
            .is_some_and(|name| {
                executor_names_match(name, &self.executor_name_for_text(executor_id))
            })
        {
            return false;
        }
        let movable_on_drain = self
            .connections
            .lock()
            .get(executor_id)
            .is_some_and(|entry| {
                // WHY: A self-update hold can still admit a resident batch and does not evict its home.
                crate::connection::entry_refuses(entry, true)
                    && live_resident_process_labels(entry, &acquisition.holder).is_empty()
            });
        movable_on_drain && self.environment_could_move(acquisition, executor_id)
    }
    pub fn environment_could_move(
        &self,
        acquisition: &ResidencyAcquireRequest,
        home: &str,
    ) -> bool {
        self.machine_other_than(home, residency_placement_request(acquisition))
            .is_some()
    }
    pub fn drained_home_holding(&self, holder: &ResidencyHolder) -> Option<DrainedHome> {
        let executor_id = self.live_residency_route_executor(holder)?;
        let connections = self.connections.lock();
        let entry = connections
            .get(&executor_id)
            .filter(|entry| entry.drained)?;
        Some(DrainedHome {
            machine: executor_public_name(entry),
            held_by: live_resident_process_labels(entry, holder),
        })
    }
    pub fn drain_residents(&self, executor_id: &str) -> Option<DrainResidents> {
        self.connections
            .lock()
            .get(executor_id)
            .map(|entry| DrainResidents::of(&entry.snapshot))
    }
    #[inline(never)]
    pub fn note_colocated_population(&self, project_id: &str, populates: bool) {
        let mut projects = self.colocated_population_projects.lock().unwrap();
        if populates {
            projects.insert(project_id.to_string());
        } else {
            projects.remove(project_id);
        }
    }
    pub fn resident_processes_held_for(
        &self,
        holder: &ResidencyHolder,
        lost: &[(ResidencyRoute, Unanswered)],
    ) -> Vec<String> {
        let connections = self.connections.lock();
        let mut processes = lost
            .iter()
            .filter_map(|(route, _)| connections.get(&route.executor_id))
            .flat_map(|entry| live_resident_process_labels(entry, holder))
            .collect::<Vec<_>>();
        processes.sort();
        processes.dedup();
        processes
    }
    pub fn residency_fences_held_on_silent(
        &self,
        holder: &ResidencyHolder,
        lost: &[(ResidencyRoute, Unanswered)],
    ) -> Vec<(String, u64, ResidencyFence)> {
        let connections = self.connections.lock();
        lost.iter()
            .filter_map(|(route, quiet)| match quiet.cause {
                UnansweredCause::Silent { generation } => connections
                    .get(&route.executor_id)
                    .filter(|entry| entry.generation == generation)
                    .map(|entry| (route.executor_id.clone(), generation, entry)),
                UnansweredCause::Disconnected => None,
            })
            .flat_map(|(executor_id, generation, entry)| {
                entry.snapshot.cells.iter().filter_map(move |cell| {
                    cell.residency
                        .as_ref()
                        .filter(|residency| residency.holder == *holder)
                        .map(|residency| {
                            (
                                executor_id.clone(),
                                generation,
                                ResidencyFence {
                                    holder: residency.holder.clone(),
                                    incarnation_id: residency.incarnation_id.clone(),
                                    cell_epoch: cell.cell_epoch,
                                },
                            )
                        })
                })
            })
            .collect()
    }
}

impl<H> FleetRuntime<H> {
    pub fn home_candidate_remains(&self, placement: &CellRequest, refused_by: &str) -> bool {
        let mut request = placement.clone();
        request.avoided_executor_ids.push(refused_by.to_owned());
        self.any_home_candidate(&request)
    }

    pub fn any_home_candidate(&self, request: &CellRequest) -> bool {
        let connections = self.connections.lock().clone();
        let unattached = self.unattached_enrolled_remotes();
        matches!(
            crate::candidate_survey::survey_candidates(
                &connections,
                &unattached,
                request,
                unix_time_ms(),
            ),
            Ok(survey) if !survey.usable.is_empty()
        )
    }

    pub fn withdrawals_that_steer(
        &self,
        placement: &CellRequest,
        holder: &ResidencyHolder,
    ) -> Vec<String> {
        let withdrawn = self.withdrawn_home_executors(holder);
        if withdrawn.is_empty() || !PlacementScope::of(placement).targeted() {
            return withdrawn;
        }
        let mut steered = placement.clone();
        steered
            .avoided_executor_ids
            .extend(withdrawn.iter().cloned());
        match self.any_home_candidate(&steered) {
            true => withdrawn,
            false => Vec::new(),
        }
    }
}

impl<H> FleetRuntime<H> {
    pub fn thread_home_affinity(&self, holder: &ResidencyHolder) -> HomeAffinity {
        HomeAffinity {
            runner_os: std::env::consts::OS.to_owned(),
            previous_executor_id: self
                .previous_homes
                .lock()
                .unwrap()
                .get(&holder.storage_key())
                .map(|home| home.executor_id.clone()),
        }
    }
}

impl<H> FleetRuntime<H> {
    pub fn home_reattachment(&self, holder: &ResidencyHolder) -> Option<HomeReattachment> {
        let Reattaching {
            executor_id,
            since_unix_ms,
            ..
        } = self
            .reattaching_homes
            .lock()
            .unwrap()
            .get(&holder.storage_key())
            .cloned()?;
        let phase = self
            .connections
            .lock()
            .get(&executor_id)
            .and_then(|entry| {
                entry
                    .snapshot
                    .in_flight_residency_operations
                    .get(&crate::execution_lifetime::residency_queue_entry_id(holder))
                    .cloned()
            })
            .and_then(|evidence| evidence.diagnostic);
        Some(HomeReattachment {
            executor_name: self.executor_name_for_text(&executor_id),
            since_unix_ms,
            phase,
        })
    }
    pub fn forget_unheld_route(&self, holder: &ResidencyHolder, executor_id: &str) {
        let key = (executor_id.to_owned(), holder.storage_key());
        if let Err(error) = self.update_residency_routes(|routes| {
            routes.remove(&key);
            self.granted_cells.lock().unwrap().remove(&key);
        }) {
            tracing::error!(%error, "persist unheld residency route removal failed");
        }
    }
}
#[derive(Clone, Debug)]
pub(crate) struct Reattaching {
    executor_id: String,
    since_unix_ms: u64,
    token: u64,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HomeReattachment {
    pub executor_name: String,
    pub since_unix_ms: u64,
    pub phase: Option<String>,
}

pub struct ReattachingGuard {
    homes: Arc<std::sync::Mutex<HashMap<String, Reattaching>>>,
    key: String,
    token: u64,
}

impl<H> FleetRuntime<H> {
    pub fn begin_reattachment(
        &self,
        holder: &ResidencyHolder,
        executor_id: &str,
    ) -> ReattachingGuard {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let token = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let key = holder.storage_key();
        self.reattaching_homes.lock().unwrap().insert(
            key.clone(),
            Reattaching {
                executor_id: executor_id.to_owned(),
                since_unix_ms: unix_time_ms(),
                token,
            },
        );
        ReattachingGuard {
            homes: self.reattaching_homes.clone(),
            key,
            token,
        }
    }
}

impl Drop for ReattachingGuard {
    fn drop(&mut self) {
        let mut homes = self.homes.lock().unwrap_or_else(|e| e.into_inner());
        if homes
            .get(&self.key)
            .is_some_and(|reattaching| reattaching.token == self.token)
        {
            homes.remove(&self.key);
        }
    }
}

impl<H> FleetRuntime<H> {
    pub fn machine_lost_past_grace(&self, executor_id: &str) -> bool {
        if self.executor_link_restoration(executor_id)
            == crate::placement::LinkRestoration::Restoring
        {
            return false;
        }
        let now = unix_time_ms();
        matches!(
            self.route_answer(executor_id, now),
            RouteAnswer::Unanswered(unanswered)
                if now.saturating_sub(unanswered.since_unix_ms) >= crate::eligibility::ENVIRONMENT_LEASE_GRACE_MS
        )
    }
    pub fn residency_link_restoration(
        &self,
        holder: &ResidencyHolder,
    ) -> crate::placement::LinkRestoration {
        let routed = self
            .residency_routes
            .lock()
            .unwrap()
            .values()
            .filter(|route| route.holder == *holder)
            .map(|route| route.executor_id.clone())
            .collect::<Vec<_>>();
        let now = unix_time_ms();
        let within_grace = routed.iter().any(|executor_id| {
            matches!(
                self.route_answer(executor_id, now),
                RouteAnswer::Unanswered(unanswered)
                    if now.saturating_sub(unanswered.since_unix_ms) < crate::eligibility::ENVIRONMENT_LEASE_GRACE_MS
            )
        });
        if within_grace {
            return crate::placement::LinkRestoration::Restoring;
        }
        self.link_restoration()
    }
    pub fn executor_link_restoration(
        &self,
        executor_id: &str,
    ) -> crate::placement::LinkRestoration {
        if executor_id == COLOCATED_EXECUTOR_ID {
            self.link_restoration()
        } else {
            crate::placement::LinkRestoration::NotRestoring
        }
    }
}

#[cfg(test)]
mod residency_store_policy_tests {
    use super::*;

    #[test]
    fn a_home_withdrawal_lapses_with_the_session_or_the_window() {
        let home = WithdrawnHome {
            executor_id: "bgsrv-win".into(),
            generation: 3,
            withdrawn_at_unix_ms: 1_000,
        };
        assert!(home.stands(Some(3), 1_000 + HOME_WITHDRAWAL_MS - 1));
        assert!(!home.stands(Some(3), 1_000 + HOME_WITHDRAWAL_MS));
        assert!(
            !home.stands(Some(4), 1_000),
            "a reattached machine is re-measured"
        );
        assert!(
            !home.stands(None, 1_000),
            "an absent machine is placed nowhere anyway"
        );
    }
}

#[cfg(test)]
mod residency_policy_tests {
    use super::*;
    use crate::testing::{fleet_residency_request, materialization_read_cell};
    use cairn_common::executor_protocol::{
        FleetSnapshot, PlacementMobility, RepositoryLocator, ResidencyHolder,
    };

    #[test]
    fn unpinned_job_residency_uses_transferable_placement_identity() {
        let acquisition = fleet_residency_request(ResidencyHolder::Job {
            job_id: "job".into(),
        });
        let placement = residency_placement_request(&acquisition);
        assert!(matches!(
            placement.repository,
            RepositoryLocator::ManagedObjects { .. }
        ));
        assert_eq!(
            placement.placement_mobility,
            PlacementMobility::SpillEligible
        );
        assert!(matches!(
            acquisition.repository,
            RepositoryLocator::ColocatedPath { .. }
        ));
    }

    #[test]
    fn drain_residents_count_every_environment_and_name_the_held_ones() {
        let mut snapshot = FleetSnapshot::default();
        let idle = materialization_read_cell("idle", "cadence");
        let mut terminal = materialization_read_cell("terminal", "builder");
        terminal.occupancy.processes.insert(
            "terminal:dev".into(),
            cairn_common::executor_protocol::ResidentProcess {
                recorded_descendants: Vec::new(),
                generation: 1,
                kind: cairn_common::executor_protocol::ResidentProcessKind::Terminal {
                    slug: "dev".into(),
                },
                spec: None,
                status: cairn_common::executor_protocol::ResidentProcessStatus::Starting,
                reservation: None,
                live_usage: None,
                charge: None,
            },
        );
        let mut unowned = materialization_read_cell("unowned", "nobody");
        unowned.residency = None;
        snapshot.cells = vec![idle, terminal, unowned];

        let residents = DrainResidents::of(&snapshot);
        assert_eq!(residents.environments, 2);
        assert_eq!(
            residents.held,
            vec![HeldEnvironment {
                owner: "job builder".into(),
                held_by: vec!["terminal `dev`".into()],
            }]
        );
    }
}
