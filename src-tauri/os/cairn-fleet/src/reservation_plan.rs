use crate::{
    check_declaration::{item_command, CompileClosure, SuiteLearning},
    eligibility::{aggregate_batch_learned_estimates, clamp_declared_concurrency},
    placement_facts::{cargo_slot_width, prior_share_ceiling, MemoryFit},
    profile_reads,
    resource_profiles::{self, StatedBatchAdmission},
};
use cairn_common::executor_protocol::build_jobs::cargo_memory_capacity;
use cairn_common::executor_protocol::{
    CellRequest, CommandResourceIdentity, ExecutorCapabilities, ProcessBatch, ReservationRationale,
    ResourceReservation, ResourceReservationSource,
};
use std::{collections::HashMap, sync::Arc};

pub struct ReservationPlan {
    pub db: Arc<cairn_db::storage::LocalDb>,
    pub admission: Option<StatedBatchAdmission>,
    pub command_class: cairn_common::executor_protocol::CellCommandClass,
    pub request_identity: Option<CommandResourceIdentity>,
    pub declared_concurrency: Option<u32>,
    pub resolves: bool,
    pub stated: ResourceReservation,
    pub parallel_width: u32,
    command_sets_cargo_jobs: bool,
    pub suite: Option<String>,
    pub batch_suites: Vec<BatchSuite>,
    needs_scopes: Vec<String>,
    needs: std::sync::Mutex<HashMap<String, WorkedOutNeeds>>,
    needs_worked_out: std::sync::atomic::AtomicU64,
}

// WHY: Pricing takes only this struct, so a fact it reads is always part of the cache key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PricingFacts {
    os: String,
    arch: String,
    toolchain_fingerprint: String,
    pub(crate) concurrency_budget: u32,
    pub(crate) memory_budget_bytes: Option<u64>,
    pub(crate) disk_budget_bytes: Option<u64>,
    pub(crate) memory_max_bytes: Option<u64>,
    memory_limited_cargo_jobs: bool,
}

impl PricingFacts {
    pub fn of(capabilities: &ExecutorCapabilities, concurrency_budget: u32) -> Self {
        let mut toolchains: Vec<&str> =
            capabilities.toolchains.iter().map(String::as_str).collect();
        toolchains.sort_unstable();
        Self {
            os: capabilities.os.clone(),
            arch: capabilities.arch.clone(),
            toolchain_fingerprint: toolchains.join("\u{1f}"),
            concurrency_budget,
            memory_budget_bytes: capabilities.memory_budget_bytes,
            disk_budget_bytes: capabilities.disk_budget_bytes,
            memory_max_bytes: capabilities
                .service_bounds
                .and_then(|bounds| bounds.memory_max_bytes),
            memory_limited_cargo_jobs: capabilities.memory_limited_cargo_jobs,
        }
    }

    fn context(&self, device_id: &str, executor_id: &str) -> resource_profiles::ProfileContext {
        resource_profiles::ProfileContext {
            executor_class: format!("{device_id}:{executor_id}"),
            os: self.os.clone(),
            arch: self.arch.clone(),
            toolchain_fingerprint: self.toolchain_fingerprint.clone(),
        }
    }
}

impl From<&ExecutorCapabilities> for PricingFacts {
    fn from(capabilities: &ExecutorCapabilities) -> Self {
        Self::of(capabilities, capabilities.admission_concurrency_budget())
    }
}

struct WorkedOutNeeds {
    pricing: PricingFacts,
    standing_units: u32,
    stamp: profile_reads::NeedsStamp,
    resolved: resource_profiles::ResolvedResourceProfile,
}

pub struct BatchSuite {
    pub(crate) identity: Option<CommandResourceIdentity>,
    pub suite: Option<String>,
    pub class: cairn_common::executor_protocol::CellCommandClass,
    proved: Option<String>,
    pub(crate) learning: SuiteLearning,
}

impl BatchSuite {
    pub fn is_representative_class_compile(&self) -> bool {
        self.learning == SuiteLearning::Representative
    }
}

impl ReservationPlan {
    #[cfg(any(test, feature = "test-utils"))]
    pub fn new(
        db: Arc<cairn_db::storage::LocalDb>,
        request: &CellRequest,
        batch: Option<&ProcessBatch>,
    ) -> Self {
        Self::with_compile_closures(db, request, batch, &[])
    }

    pub fn with_compile_closures(
        db: Arc<cairn_db::storage::LocalDb>,
        request: &CellRequest,
        batch: Option<&ProcessBatch>,
        compile_closures: &[CompileClosure],
    ) -> Self {
        let declared_concurrency = (request.resource_reservation.source
            == ResourceReservationSource::Declared)
            .then_some(request.resource_reservation.concurrency_units);
        let batch_suites: Vec<_> = batch
            .map(|batch| {
                batch
                    .items
                    .iter()
                    .enumerate()
                    .map(|(index, item)| {
                        let command = item.classified_command();
                        let class = item.command_class();
                        let stated_class = item.stated_admission.and_then(|stated| stated.class);
                        let closure = if item.command_resource_identity.is_none()
                            && stated_class.is_none()
                            && class.compiles_rust()
                        {
                            compile_closures.get(index)
                        } else {
                            None
                        };
                        let narrow = matches!(closure, Some(CompileClosure::Narrow));
                        let proved = match closure {
                            Some(CompileClosure::Reaches(name)) => Some(name.clone()),
                            _ => None,
                        };
                        let identity =
                            item.command_resource_identity
                                .clone()
                                .or_else(|| match stated_class {
                                    Some(stated) => resource_profiles::stated_identity(
                                        &request.project_id,
                                        &item_command(item),
                                        item.stdin.as_deref(),
                                        stated,
                                    ),
                                    None => resource_profiles::ad_hoc_identity(
                                        &request.project_id,
                                        &command,
                                        class,
                                    ),
                                });
                        let suite = match narrow {
                            true => Some(resource_profiles::narrow_class_suite_key(
                                &request.project_id,
                                class,
                            )),
                            false => resource_profiles::suite_key(
                                &request.project_id,
                                identity.as_ref(),
                                class,
                            ),
                        };
                        BatchSuite {
                            identity,
                            suite,
                            class,
                            proved,
                            learning: SuiteLearning::for_item(item, class, closure),
                        }
                    })
                    .collect()
            })
            .unwrap_or_default();
        let suite = resource_profiles::suite_key(
            &request.project_id,
            request.command_resource_identity.as_ref(),
            request.command_class,
        );
        let mut needs_scopes: Vec<String> = request
            .command_resource_identity
            .iter()
            .chain(
                batch_suites
                    .iter()
                    .filter_map(|item| item.identity.as_ref()),
            )
            .flat_map(|identity| {
                std::iter::once(profile_reads::identity_scope(identity)).chain(
                    profile_reads::suite_scopes(&resource_profiles::test_phase_key(identity)),
                )
            })
            .collect();
        for key in suite
            .iter()
            .chain(batch_suites.iter().filter_map(|item| item.suite.as_ref()))
        {
            needs_scopes.extend(profile_reads::suite_scopes(key));
        }
        needs_scopes.sort();
        needs_scopes.dedup();
        let admission = batch.and_then(StatedBatchAdmission::of);
        use cairn_common::executor_protocol::build_jobs::ShellJobs;
        let sets_jobs = |text: &str, env: &[(String, String)]| {
            ShellJobs::of(text) != ShellJobs::Unset
                || env.iter().any(|(name, _)| name == "CARGO_BUILD_JOBS")
        };
        let command_sets_cargo_jobs = sets_jobs(&request.command, &request.env)
            || batch.is_some_and(|batch| {
                batch
                    .items
                    .iter()
                    .any(|item| sets_jobs(&item.classified_command(), &item.env))
            });
        Self {
            db,
            admission,
            command_class: request.command_class,
            request_identity: request.command_resource_identity.clone(),
            declared_concurrency,
            resolves: (declared_concurrency.is_some()
                && request.resource_reservation.memory_bytes == 0
                && request.resource_reservation.disk_growth_bytes == 0)
                || request.resource_reservation == ResourceReservation::default(),
            stated: request.resource_reservation.clone(),
            parallel_width: batch.filter(|batch| !batch.sequential).map_or(1, |batch| {
                u32::try_from(batch.items.len()).unwrap_or(u32::MAX).max(1)
            }),
            command_sets_cargo_jobs,
            suite,
            batch_suites,
            needs_scopes,
            needs: Default::default(),
            needs_worked_out: Default::default(),
        }
    }

    pub fn take_needs_worked_out(&self) -> u64 {
        self.needs_worked_out
            .swap(0, std::sync::atomic::Ordering::Relaxed)
    }

    pub fn has_managed_cargo_width(&self) -> bool {
        self.parallel_width == 1
            && !self.command_sets_cargo_jobs
            && self.command_class.is_compile_class()
    }

    fn cargo_remeasurement_floor(&self) -> u64 {
        self.stated
            .stated
            .and_then(|stated| stated.floor_bytes)
            .max(
                self.admission
                    .as_ref()
                    .and_then(|admission| admission.floor_bytes),
            )
            .unwrap_or(0)
    }

    pub fn needs_stamp(&self) -> profile_reads::NeedsStamp {
        profile_reads::needs_stamp(&self.db, &self.needs_scopes)
    }

    pub fn known_batch_identities(&self) -> impl Iterator<Item = &CommandResourceIdentity> {
        self.batch_suites
            .iter()
            .filter_map(|item| item.identity.as_ref())
    }

    pub async fn process_evidence(
        &self,
        context: &resource_profiles::ProfileContext,
    ) -> resource_profiles::ProcessEvidence {
        if self.batch_suites.is_empty() {
            return resource_profiles::resolve_process_demand(
                self.db.clone(),
                self.request_identity.as_ref(),
                self.suite.as_deref(),
                self.command_class,
                None,
                context,
            )
            .await;
        }
        let mut evidence: Option<resource_profiles::ProcessEvidence> = None;
        for BatchSuite {
            identity,
            suite,
            class,
            proved,
            ..
        } in &self.batch_suites
        {
            let item = resource_profiles::resolve_process_demand(
                self.db.clone(),
                identity.as_ref(),
                suite.as_deref(),
                *class,
                proved.as_deref(),
                context,
            )
            .await;
            evidence = Some(match evidence {
                Some(held) => resource_profiles::ProcessEvidence::max(held, item),
                None => item,
            });
        }
        evidence.unwrap_or_default()
    }

    pub fn context_for(
        device_id: &str,
        executor_id: &str,
        capabilities: &ExecutorCapabilities,
    ) -> resource_profiles::ProfileContext {
        PricingFacts::from(capabilities).context(device_id, executor_id)
    }

    pub async fn resolve_for(
        &self,
        request: &CellRequest,
        device_id: &str,
        executor_id: &str,
        pricing: impl Into<PricingFacts>,
        standing_units: u32,
        duration_context: resource_profiles::DurationContext,
    ) -> resource_profiles::ResolvedResourceProfile {
        let pricing = pricing.into();
        let context = pricing.context(device_id, executor_id);
        let stamp = profile_reads::needs_stamp(&self.db, &self.needs_scopes);
        let held = self
            .needs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&context.executor_class)
            .filter(|held| {
                held.stamp == stamp
                    && held.pricing == pricing
                    && held.standing_units == standing_units
            })
            .map(|held| held.resolved.clone());
        let mut resolved = match held {
            Some(resolved) => resolved,
            None => {
                let resolved = self
                    .work_out_needs(
                        request,
                        &context,
                        &pricing,
                        standing_units,
                        duration_context,
                    )
                    .await;
                self.needs_worked_out
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.needs
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .insert(
                        context.executor_class.clone(),
                        WorkedOutNeeds {
                            pricing,
                            standing_units,
                            stamp,
                            resolved: resolved.clone(),
                        },
                    );
                resolved
            }
        };
        resolved.duration = self.predict_duration(&context, duration_context).await;
        resolved
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn needs_held(&self) -> usize {
        self.needs.lock().unwrap().len()
    }

    async fn work_out_needs(
        &self,
        request: &CellRequest,
        context: &resource_profiles::ProfileContext,
        pricing: &PricingFacts,
        standing_units: u32,
        duration_context: resource_profiles::DurationContext,
    ) -> resource_profiles::ResolvedResourceProfile {
        let context = context.clone();
        let slot_width = cairn_common::executor_protocol::CompileSlots::net(
            pricing.concurrency_budget,
            standing_units,
        )
        .width;
        let compile = self.command_class.is_compile_class();
        let budget = pricing.memory_budget_bytes;
        let bound = pricing.memory_max_bytes;
        if !self.resolves {
            let process_evidence = self.process_evidence(&context).await;
            let mut reservation = self.stated.clone();
            if let Some(units) = self.declared_concurrency {
                reservation.concurrency_units = clamp_declared_concurrency(units, pricing);
            }
            if compile {
                reservation.concurrency_units = reservation.concurrency_units.max(slot_width);
            }
            let mut resolved = resource_profiles::ResolvedResourceProfile {
                reservation,
                learned_estimate: request.learned_estimate.clone(),
                rationale: resource_profiles::declared_rationale(&context, self.stated.clone()),
                duration: self.predict_duration(&context, duration_context).await,
                memory_fit: MemoryFit::Unknown,
                memory_fit_demand_bytes: None,
                memory_fit_floor_bytes: None,
                process_evidence,
            };
            let cargo_width = if compile && pricing.memory_limited_cargo_jobs {
                cargo_slot_width(
                    &mut resolved.reservation,
                    &resolved.process_evidence,
                    slot_width,
                    budget,
                    bound,
                )
            } else {
                slot_width
            };
            resolved.stamp_measured_peak(budget, cargo_width);
            if let Some(admission) = &self.admission {
                admission.apply(&mut resolved);
            }
            return resolved;
        }
        let prior = resource_profiles::cold_start_prior(self.command_class, pricing);
        let mut resolved = if self.batch_suites.is_empty()
            || (self.parallel_width > 1 && self.known_batch_identities().next().is_none())
        {
            resource_profiles::resolve_reservation(
                self.db.clone(),
                self.request_identity.as_ref(),
                &context,
                prior,
                pricing.memory_budget_bytes,
                duration_context,
            )
            .await
        } else {
            self.resolve_batch(
                &context,
                prior,
                pricing.memory_budget_bytes,
                duration_context,
                pricing,
                standing_units,
            )
            .await
        };
        // WHY: the executor runs a parallel batch as many items at a time as it
        // was charged units for, so each concurrent item is charged.
        if self.parallel_width > 1 {
            resolved.reservation.concurrency_units = clamp_declared_concurrency(
                resolved
                    .reservation
                    .concurrency_units
                    .max(1)
                    .saturating_mul(self.parallel_width),
                pricing,
            );
        }
        if let Some(units) = self.declared_concurrency {
            let clamped = clamp_declared_concurrency(units, pricing);
            resolved.reservation.concurrency_units = clamped;
            resolved.rationale.declared_concurrency_units = Some(clamped);
        }
        if compile {
            resolved.reservation.concurrency_units =
                resolved.reservation.concurrency_units.max(slot_width);
        }
        if self.batch_suites.is_empty() || self.parallel_width > 1 {
            resolved.process_evidence = self.process_evidence(&context).await;
            let cargo_width = if compile && pricing.memory_limited_cargo_jobs {
                cargo_slot_width(
                    &mut resolved.reservation,
                    &resolved.process_evidence,
                    slot_width,
                    budget,
                    bound,
                )
            } else {
                slot_width
            };
            if self.parallel_width > 1 && resolved.reservation.cargo_worker_demand_bytes.is_some() {
                resolved.process_evidence.slot_tree = None;
                resolved.process_evidence.slot_trees.clear();
                resolved.process_evidence.solo_ooms.clear();
            }
            resolved.charge_measured_peak(budget, cargo_width);
            if pricing.memory_limited_cargo_jobs && self.has_managed_cargo_width() {
                resolved.charge_narrow_remeasurement(
                    cargo_memory_capacity(budget, bound),
                    cargo_width,
                    slot_width,
                    self.cargo_remeasurement_floor(),
                );
            }
            resolved.charge_class_prior(prior_share_ceiling(pricing));
        }
        if let Some(admission) = &self.admission {
            admission.apply(&mut resolved);
        }
        resolved
    }

    pub async fn predict_duration(
        &self,
        context: &resource_profiles::ProfileContext,
        duration_context: resource_profiles::DurationContext,
    ) -> cairn_common::executor_protocol::DurationEstimate {
        if self.known_batch_identities().next().is_none() {
            return resource_profiles::resolve_duration(
                self.db.clone(),
                self.request_identity.as_ref(),
                context,
                duration_context.warmth,
                duration_context.class,
                duration_context.now_unix_ms,
            )
            .await;
        }
        self.predict_batch_duration(context, duration_context).await
    }

    pub async fn predict_batch_duration(
        &self,
        context: &resource_profiles::ProfileContext,
        duration_context: resource_profiles::DurationContext,
    ) -> cairn_common::executor_protocol::DurationEstimate {
        let mut total: Option<cairn_common::executor_protocol::DurationEstimate> = None;
        for identity in self.known_batch_identities() {
            let item = resource_profiles::resolve_duration(
                self.db.clone(),
                Some(identity),
                context,
                duration_context.warmth,
                duration_context.class,
                duration_context.now_unix_ms,
            )
            .await;
            total = Some(match total {
                None => item,
                Some(mut running) => {
                    running.predicted_ms = running.predicted_ms.saturating_add(item.predicted_ms);
                    if !item.is_learned() {
                        running.source = item.source;
                        running.fallback = item.fallback;
                    }
                    running.sample_count = running.sample_count.min(item.sample_count);
                    running.updated_at_unix_ms =
                        match (running.updated_at_unix_ms, item.updated_at_unix_ms) {
                            (Some(left), Some(right)) => Some(left.min(right)),
                            _ => None,
                        };
                    running
                }
            });
        }
        total.unwrap_or_else(|| {
            resource_profiles::unmeasured_duration(
                duration_context.class,
                context,
                None,
                duration_context.warmth,
                cairn_common::executor_protocol::DurationFallback::NoCommandIdentity,
            )
        })
    }

    pub async fn resolve_batch(
        &self,
        context: &resource_profiles::ProfileContext,
        prior: ResourceReservation,
        memory_budget_bytes: Option<u64>,
        duration_context: resource_profiles::DurationContext,
        pricing: &PricingFacts,
        standing_units: u32,
    ) -> resource_profiles::ResolvedResourceProfile {
        let mut reservation = ResourceReservation::default();
        let mut learned_estimates = Vec::with_capacity(self.batch_suites.len());
        let mut rationale: Option<ReservationRationale> = None;
        let mut unreadable_memory = Vec::new();
        let mut memory_fits = Vec::with_capacity(self.batch_suites.len());
        let mut memory_fit_demand_bytes = None;
        let mut memory_fit_floor_bytes = None;
        let mut members = Vec::with_capacity(self.batch_suites.len());
        let mut priced_items = Vec::with_capacity(self.batch_suites.len());
        let mut process_evidence = None;
        let slot_width = cairn_common::executor_protocol::CompileSlots::net(
            pricing.concurrency_budget,
            standing_units,
        )
        .width;
        for BatchSuite {
            identity,
            suite,
            class,
            proved,
            ..
        } in &self.batch_suites
        {
            if self.parallel_width > 1 && identity.is_none() {
                continue;
            }
            let member_prior = if self.parallel_width == 1 {
                resource_profiles::cold_start_prior(*class, pricing)
            } else {
                prior.clone()
            };
            let mut item = resource_profiles::resolve_reservation(
                self.db.clone(),
                identity.as_ref(),
                context,
                member_prior.clone(),
                memory_budget_bytes,
                if self.parallel_width == 1 {
                    resource_profiles::DurationContext {
                        class: *class,
                        ..duration_context
                    }
                } else {
                    duration_context
                },
            )
            .await;
            if self.parallel_width == 1 {
                item.process_evidence = resource_profiles::resolve_process_demand(
                    self.db.clone(),
                    identity.as_ref(),
                    suite.as_deref(),
                    *class,
                    proved.as_deref(),
                    context,
                )
                .await;
                process_evidence = Some(match process_evidence {
                    Some(held) => {
                        resource_profiles::ProcessEvidence::max(held, item.process_evidence.clone())
                    }
                    None => item.process_evidence.clone(),
                });
            }
            priced_items.push(item);
        }
        let mut evidence = process_evidence.unwrap_or_default();
        let cargo_width = if self.parallel_width == 1
            && self.command_class.is_compile_class()
            && pricing.memory_limited_cargo_jobs
        {
            let fallback = priced_items
                .iter()
                .map(|item| item.reservation.memory_charge_bytes())
                .max()
                .unwrap_or_else(|| prior.memory_charge_bytes());
            reservation.memory_bytes = fallback;
            let width = cargo_slot_width(
                &mut reservation,
                &evidence,
                slot_width,
                memory_budget_bytes,
                pricing.memory_max_bytes,
            );
            reservation.memory_bytes = 0;
            width
        } else {
            slot_width
        };
        for mut item in priced_items {
            if self.parallel_width == 1 {
                item.charge_measured_peak(memory_budget_bytes, cargo_width);
                if pricing.memory_limited_cargo_jobs && self.has_managed_cargo_width() {
                    item.charge_narrow_remeasurement(
                        cargo_memory_capacity(memory_budget_bytes, pricing.memory_max_bytes),
                        cargo_width,
                        slot_width,
                        self.cargo_remeasurement_floor(),
                    );
                }
                item.charge_class_prior(prior_share_ceiling(pricing));
                members.push(item.reservation.clone());
            }
            reservation.memory_bytes = reservation.memory_bytes.max(item.reservation.memory_bytes);
            reservation.disk_growth_bytes = reservation
                .disk_growth_bytes
                .max(item.reservation.disk_growth_bytes);
            reservation.concurrency_units = reservation
                .concurrency_units
                .max(item.reservation.concurrency_units);
            reservation.source = match (reservation.source, item.reservation.source) {
                (ResourceReservationSource::Learned, _)
                | (_, ResourceReservationSource::Learned) => ResourceReservationSource::Learned,
                _ => ResourceReservationSource::Unmeasured,
            };
            if rationale.is_none() || item.reservation.memory_bytes >= reservation.memory_bytes {
                rationale = Some(item.rationale.clone());
            }
            for failure in &item.rationale.unreadable_memory {
                if !unreadable_memory.contains(failure) {
                    unreadable_memory.push(failure.clone());
                }
            }
            memory_fit_demand_bytes = memory_fit_demand_bytes.max(item.memory_fit_demand_bytes);
            memory_fit_floor_bytes = memory_fit_floor_bytes.max(item.memory_fit_floor_bytes);
            memory_fits.push(item.memory_fit);
            learned_estimates.push(item.learned_estimate);
        }
        let mut memory_fit = MemoryFit::of_batch(memory_fits);
        if self.parallel_width == 1 {
            if let Some(heaviest) = members
                .iter()
                .max_by_key(|member| member.memory_charge_bytes())
            {
                reservation = ResourceReservation {
                    disk_growth_bytes: reservation.disk_growth_bytes,
                    concurrency_units: reservation.concurrency_units,
                    cargo_worker_demand_bytes: reservation.cargo_worker_demand_bytes,
                    ..heaviest.clone()
                };
            }
            if members.len() > 1 {
                reservation.test_phase = None;
                evidence.test_phase = None;
            }
            memory_fit_demand_bytes =
                memory_fit_demand_bytes.max(Some(reservation.memory_charge_bytes()));
            if memory_budget_bytes.is_some_and(|budget| {
                reservation.memory_charge_bytes()
                    > resource_profiles::memory_reservation_cap(budget)
            }) && !matches!(memory_fit, MemoryFit::Exceeds(_))
            {
                memory_fit =
                    MemoryFit::of(Some(reservation.memory_charge_bytes()), memory_budget_bytes);
            }
        }
        resource_profiles::ResolvedResourceProfile {
            reservation,
            learned_estimate: aggregate_batch_learned_estimates(&learned_estimates),
            rationale: {
                let mut rationale = rationale
                    .unwrap_or_else(|| resource_profiles::declared_rationale(context, prior));
                rationale.unreadable_memory = unreadable_memory;
                rationale
            },
            duration: self.predict_batch_duration(context, duration_context).await,
            memory_fit,
            memory_fit_demand_bytes,
            memory_fit_floor_bytes,
            process_evidence: evidence,
        }
    }
}

#[cfg(test)]
mod tests;
