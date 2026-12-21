use crate::{
    check_declaration::{item_command, CompileClosure},
    eligibility::{aggregate_batch_learned_estimates, clamp_declared_concurrency},
    placement_facts::{prior_share_ceiling, MemoryFit},
    profile_reads,
    resource_profiles::{self, StatedBatchAdmission},
};
use cairn_common::executor_protocol::{
    CellRequest, CommandResourceIdentity, ExecutorCapabilities, ProcessBatch, ReservationRationale,
    ResourceReservation, ResourceReservationSource,
};
use std::{collections::HashMap, sync::Arc};

/// What a request would cost, resolved per candidate machine before any machine
/// is chosen.
///
/// Resource profiles are keyed by executor context (class, OS, architecture,
/// toolchains), so "what does this cost" has a different answer on every
/// candidate, and placement cannot rank on fit without asking each of them. This
/// splits that into two pure stages: derive the estimates, then rank. Nothing
/// here touches admission state; reserving capacity remains the executor's.
pub struct ReservationPlan {
    pub db: Arc<cairn_db::storage::LocalDb>,
    /// What the batch's items stated about their admission (cairn/8888),
    /// applied over the fully resolved reservation and never in place of it.
    pub admission: Option<StatedBatchAdmission>,
    pub command_class: cairn_common::executor_protocol::CellCommandClass,
    /// Each batch item's identity, index-aligned with the items (`None` for
    /// an item that has none), empty for a single-command request. Learning
    /// zips it against the items' outcomes by position, so it must never drop
    /// an item.
    pub batch_identities: Vec<Option<CommandResourceIdentity>>,
    pub request_identity: Option<CommandResourceIdentity>,
    /// Present when the caller declared its own concurrency demand, which covers
    /// concurrency and nothing else.
    pub declared_concurrency: Option<u32>,
    /// False when the caller stated a complete reservation placement must not
    /// overrule.
    pub resolves: bool,
    pub stated: ResourceReservation,
    /// How many items run at once: a parallel batch's item count, otherwise 1.
    pub parallel_width: u32,
    /// The suite a single-command request's evidence is learned under.
    pub suite: Option<String>,
    /// Each member's evidence keys, in batch order.
    pub batch_suites: Vec<BatchSuite>,
    /// Every profile scope this request's needs are read from: its identities,
    /// its suites, and their projects.
    needs_scopes: Vec<String>,
    /// What this request needs on each machine context, worked out when the
    /// context was first asked about and again only when a profile write
    /// names one of `needs_scopes`.
    needs: std::sync::Mutex<HashMap<String, WorkedOutNeeds>>,
    /// Needs worked out since the last [`Self::take_needs_worked_out`].
    needs_worked_out: std::sync::atomic::AtomicU64,
}

/// One machine context's needs for a request, and what they were derived from.
struct WorkedOutNeeds {
    capabilities: ExecutorCapabilities,
    standing_units: u32,
    stamp: profile_reads::NeedsStamp,
    resolved: resource_profiles::ResolvedResourceProfile,
}

pub struct BatchSuite {
    identity: Option<CommandResourceIdentity>,
    pub suite: Option<String>,
    pub class: cairn_common::executor_protocol::CellCommandClass,
    proved: Option<String>,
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

    /// [`Self::new`] for a batch whose items' memory classes its submitter
    /// proved (`narrow_compile`), index-aligned with the batch's items. An
    /// item with no identity of its own that compiles the project's Rust and
    /// is proved narrow is placed, and learned, under its class's narrow
    /// suite; every other item, and every item past `compile_closures`, under
    /// the suite it always had.
    pub fn with_compile_closures(
        db: Arc<cairn_db::storage::LocalDb>,
        request: &CellRequest,
        batch: Option<&ProcessBatch>,
        compile_closures: &[CompileClosure],
    ) -> Self {
        // A submitter can honestly declare its CONCURRENCY demand -- it knows
        // whether its command drives its own machine-wide job server -- while
        // still knowing nothing about memory or disk, which are learned per
        // command identity from observed runs. Treat a declaration as covering
        // only concurrency: resolve the learned profile exactly as for an
        // undeclared request, then re-apply the declaration over the result.
        // Without this, declaring demand would silently opt a command out of
        // every memory and disk estimate the fleet had learned about it.
        let declared_concurrency = (request.resource_reservation.source
            == ResourceReservationSource::Declared)
            .then_some(request.resource_reservation.concurrency_units);
        // The one place a batch item's identity is decided: the submitter's,
        // else one minted for an ad-hoc classified command, so an agent's
        // `cargo test -p small` or `bun run typecheck` is learned as itself
        // rather than as its class.
        let batch_suites: Vec<_> = batch
            .map(|batch| {
                batch
                    .items
                    .iter()
                    .enumerate()
                    .map(|(index, item)| {
                        let command = item.classified_command();
                        // Raised to what its caller stated; inline code is
                        // classified by its program alone.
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
                                        // The whole workload, not the classified text: an
                                        // inline body in argv is cut from that, and two
                                        // bodies are two commands.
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
        Self {
            db,
            admission,
            command_class: request.command_class,
            batch_identities: batch_suites
                .iter()
                .map(|item| item.identity.clone())
                .collect(),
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
            suite,
            batch_suites,
            needs_scopes,
            needs: Default::default(),
            needs_worked_out: Default::default(),
        }
    }

    /// How many (context, request) needs were worked out since this was last
    /// asked, which is the number of times a parked request cost the profile
    /// store anything.
    pub fn take_needs_worked_out(&self) -> u64 {
        self.needs_worked_out
            .swap(0, std::sync::atomic::Ordering::Relaxed)
    }

    /// What this request's needs on every machine are derived from now; a
    /// write that moves it means they may have changed.
    pub fn needs_stamp(&self) -> profile_reads::NeedsStamp {
        profile_reads::needs_stamp(&self.db, &self.needs_scopes)
    }

    /// The batch items' identities, skipping items that have none.
    pub fn known_batch_identities(&self) -> impl Iterator<Item = &CommandResourceIdentity> {
        self.batch_identities.iter().flatten()
    }

    /// The largest single process this work is known to hold on `context`'s
    /// platform, and its largest unattributed peak: a batch's heaviest item.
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
        // Folded from the first item rather than from empty evidence, which
        // has no test phase and would take every batch's away.
        let mut evidence: Option<resource_profiles::ProcessEvidence> = None;
        for BatchSuite {
            identity,
            suite,
            class,
            proved,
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
        let mut toolchains = capabilities.toolchains.clone();
        toolchains.sort();
        resource_profiles::ProfileContext {
            executor_class: format!("{device_id}:{executor_id}"),
            os: capabilities.os.clone(),
            arch: capabilities.arch.clone(),
            toolchain_fingerprint: toolchains.join("\u{1f}"),
        }
    }

    /// What this work would be charged on one machine, and how long it would
    /// take there.
    ///
    /// Warmth is a per-candidate fact, so the duration half of this answer can
    /// differ between machines even where the reservation half does not: the
    /// same suite against a populated target directory and against an empty one
    /// is exactly the difference this ranking turns on.
    pub async fn resolve_for(
        &self,
        request: &CellRequest,
        device_id: &str,
        executor_id: &str,
        capabilities: &ExecutorCapabilities,
        standing_units: u32,
        duration_context: resource_profiles::DurationContext,
    ) -> resource_profiles::ResolvedResourceProfile {
        let context = Self::context_for(device_id, executor_id, capabilities);
        // The needs are a function of the request, the machine's context and
        // size and standing occupants, and what the profile store has learned about the request's
        // identities and suites. None of those changes between two passes
        // unless a writer says so, so a pass that finds the stamp unchanged
        // reads nothing. Only the duration depends on the pass (it is
        // warmth-keyed and ranking alone reads it), so it is read fresh.
        //
        // Rows nothing here wrote (retention's pruning) are not noticed: a
        // request parked past a prune keeps the larger evidence it was queued
        // under, which is the safe side of the error.
        let stamp = profile_reads::needs_stamp(&self.db, &self.needs_scopes);
        let held = self
            .needs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&context.executor_class)
            .filter(|held| {
                held.stamp == stamp
                    && held.capabilities == *capabilities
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
                        capabilities,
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
                            capabilities: capabilities.clone(),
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

    /// [`Self::resolve_for`]'s figures, read from the profile store.
    ///
    /// A compile's figure is its learned memory at this machine's compile
    /// slot width ([`ResolvedResourceProfile::charge_measured_peak`]), priced
    /// once, and it asks one slot's width of cores (cairn/7303). A batch's
    /// figure is derived here and nowhere else: a sequential group runs one
    /// member at a time at that one width, so it is its heaviest member's
    /// figure; a parallel one is charged for its items at once. A member's
    /// figure is its own context's, so a wave's figure is the same whichever
    /// pass or placement path asks.
    async fn work_out_needs(
        &self,
        request: &CellRequest,
        context: &resource_profiles::ProfileContext,
        capabilities: &ExecutorCapabilities,
        standing_units: u32,
        duration_context: resource_profiles::DurationContext,
    ) -> resource_profiles::ResolvedResourceProfile {
        let context = context.clone();
        let slot_width = cairn_common::executor_protocol::CompileSlots::net(
            capabilities.admission_concurrency_budget(),
            standing_units,
        )
        .width;
        // A compile asks at least one compile slot's width of cores, as the
        // machine judges it after standing occupants, so the reservation it is charged and
        // releases is the one it was judged by. A compile that declared the
        // whole machine (an exclusive check) keeps it.
        let compile = self.command_class.is_compile_class();
        if !self.resolves {
            // A caller-stated reservation is not a caller-stated duration. The
            // prediction still comes from this machine's own history, because a
            // submitter that knows its own memory demand still knows nothing
            // about how fast any particular host is.
            //
            // Whether one process fits is the machine's size, which no
            // caller's statement changes, and what the work was measured to
            // hold is charged whatever it states.
            let process_evidence = self.process_evidence(&context).await;
            let mut reservation = self.stated.clone();
            if let Some(units) = self.declared_concurrency {
                reservation.concurrency_units = clamp_declared_concurrency(units, capabilities);
            }
            if compile {
                reservation.concurrency_units = reservation.concurrency_units.max(slot_width);
            }
            let mut resolved = resource_profiles::ResolvedResourceProfile {
                reservation,
                learned_estimate: request.learned_estimate.clone(),
                rationale: resource_profiles::declared_rationale(&context, self.stated.clone()),
                duration: self.predict_duration(&context, duration_context).await,
                // A stated reservation is the caller's own number, not a
                // measurement this machine's cap could be hiding.
                memory_fit: MemoryFit::Unknown,
                memory_fit_demand_bytes: None,
                memory_fit_floor_bytes: None,
                process_evidence,
            };
            resolved.stamp_measured_peak(capabilities.memory_budget_bytes, slot_width);
            if let Some(admission) = &self.admission {
                admission.apply(&mut resolved);
            }
            return resolved;
        }
        // Whether the caller declared concurrency is decided here, before the
        // learned lookup, because the two answers must both survive onto the
        // record. Replacing one explanation with the other is how a
        // caller-declared whole-machine charge came to read as "learned from 1
        // observation, fell back because belowConfidenceFloor" (CAIRN-3345):
        // the learning it named cannot produce a concurrency number at all.
        let prior = resource_profiles::cold_start_prior(self.command_class, capabilities);
        let mut resolved = if self.batch_suites.is_empty()
            || (self.parallel_width > 1 && self.known_batch_identities().next().is_none())
        {
            resource_profiles::resolve_reservation(
                self.db.clone(),
                self.request_identity.as_ref(),
                &context,
                prior,
                capabilities.memory_budget_bytes,
                duration_context,
            )
            .await
        } else {
            self.resolve_batch(
                &context,
                prior,
                capabilities.memory_budget_bytes,
                duration_context,
                capabilities,
                standing_units,
            )
            .await
        };
        // The executor runs a parallel batch as many items at a time as it was
        // charged units for, so a parallel batch is charged one item's units for
        // every item running beside the others. Charging its heaviest item alone,
        // which is right for a sequential batch, runs a parallel one item by item.
        // The machine's admission budget caps it, past which the items run in
        // waves rather than the batch never fitting at all.
        if self.parallel_width > 1 {
            resolved.reservation.concurrency_units = clamp_declared_concurrency(
                resolved
                    .reservation
                    .concurrency_units
                    .max(1)
                    .saturating_mul(self.parallel_width),
                capabilities,
            );
        }
        // Whole-machine demand is declared as saturation because the submitter
        // cannot know which executor would be chosen. Clamp it to this executor's
        // capacity: a reservation larger than the host's budget can never fit, so
        // leaving it unclamped would queue the request until its deadline rather
        // than running it.
        if let Some(units) = self.declared_concurrency {
            let clamped = clamp_declared_concurrency(units, capabilities);
            resolved.reservation.concurrency_units = clamped;
            resolved.rationale.declared_concurrency_units = Some(clamped);
        }
        if compile {
            resolved.reservation.concurrency_units =
                resolved.reservation.concurrency_units.max(slot_width);
        }
        if self.batch_suites.is_empty() || self.parallel_width > 1 {
            resolved.process_evidence = self.process_evidence(&context).await;
            resolved.charge_measured_peak(capabilities.memory_budget_bytes, slot_width);
            resolved.charge_class_prior(prior_share_ceiling(capabilities));
        }
        // Last, over everything resolution found: learned, fleet, prior, kill
        // floor and measured peak. Never as a `Declared` reservation, which
        // would skip that evidence.
        if let Some(admission) = &self.admission {
            admission.apply(&mut resolved);
        }
        resolved
    }

    /// The duration half alone, for the paths that do not resolve a reservation.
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

    /// A batch's predicted run time is the SUM of its items, not the maximum.
    ///
    /// The items run one after another in the same cell, so the caller waits for
    /// all of them. This is the one place where duration and reservation compose
    /// in opposite directions: a batch is CHARGED for its heaviest item, because
    /// that is the peak it must fit under, and TAKES as long as all of them.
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
                    // A sum is only as measured as its least-measured leg, and
                    // only as confident as its thinnest one. Anything else would
                    // let one well-observed item dress up a batch nothing else
                    // in it has been seen doing.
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
        capabilities: &ExecutorCapabilities,
        standing_units: u32,
    ) -> resource_profiles::ResolvedResourceProfile {
        let mut reservation = ResourceReservation::default();
        let mut learned_estimates = Vec::with_capacity(self.batch_identities.len());
        // No item has spoken yet, so there is no rationale to seed: an unconsulted
        // batch must not carry a stand-in explanation that could survive as one.
        let mut rationale: Option<ReservationRationale> = None;
        // The batch must fit its heaviest item, so the item measured furthest
        // past the cap is the one that says this machine cannot hold it.
        let mut unreadable_memory = Vec::new();
        let mut memory_fits = Vec::with_capacity(self.batch_suites.len());
        let mut memory_fit_demand_bytes = None;
        let mut memory_fit_floor_bytes = None;
        let mut members = Vec::with_capacity(self.batch_suites.len());
        let mut process_evidence = None;
        let slot_width = cairn_common::executor_protocol::CompileSlots::net(
            capabilities.admission_concurrency_budget(),
            standing_units,
        )
        .width;
        for BatchSuite {
            identity,
            suite,
            class,
            proved,
        } in &self.batch_suites
        {
            if self.parallel_width > 1 && identity.is_none() {
                continue;
            }
            let member_prior = if self.parallel_width == 1 {
                resource_profiles::cold_start_prior(*class, capabilities)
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
                item.charge_measured_peak(memory_budget_bytes, slot_width);
                item.charge_class_prior(prior_share_ceiling(capabilities));
                process_evidence = Some(match process_evidence {
                    Some(held) => {
                        resource_profiles::ProcessEvidence::max(held, item.process_evidence.clone())
                    }
                    None => item.process_evidence.clone(),
                });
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
            // The batch is charged for its heaviest item, so that is the item
            // whose rationale explains the number.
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
        let mut evidence = process_evidence.unwrap_or_default();
        if self.parallel_width == 1 {
            // One member runs at a time, at this machine's one slot width, so
            // the group needs what its heaviest member needs: that member's
            // figure is the group's, with the largest disk and units of any.
            if let Some(heaviest) = members
                .iter()
                .max_by_key(|member| member.memory_charge_bytes())
            {
                reservation = ResourceReservation {
                    disk_growth_bytes: reservation.disk_growth_bytes,
                    concurrency_units: reservation.concurrency_units,
                    ..heaviest.clone()
                };
            }
            // A later member may compile autonomously. Without re-admission a
            // current member's test phase cannot release a later member's
            // charge.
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
