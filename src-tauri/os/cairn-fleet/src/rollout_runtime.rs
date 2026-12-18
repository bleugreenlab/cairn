use crate::{
    connection::{executor_public_name, judge_link, ExecutorConnectionState},
    link_clock, rollout,
    rollout_evidence::{join_runner_work, retained_results, snapshot_work},
    runner_events,
    runtime::FleetRuntime,
    unix_time_ms, RequestIdentity,
};
use cairn_common::executor_protocol::{
    ExecutorMessage, PlacementRejection, PlacementRejectionReason, EXECUTOR_PROGRESS_FRESHNESS_MS,
};
use std::collections::HashMap;

impl<const START_OPEN: bool, H> FleetRuntime<START_OPEN, H> {
    /// One pass of the rolling self-update (see [`rollout`]): stamp the holds
    /// placement reads (the machine updating and the one draining), send the
    /// directive once the machine whose turn it is has emptied, and journal
    /// what changed.
    ///
    /// Each lock is taken alone. The queue and the pending-residency map are
    /// read between two acquisitions of the connection table rather than
    /// under it, and the rollout decides between them, so no lock here is ever
    /// held across another.
    ///
    /// Returns the notices residents' owners are owed, which the caller
    /// delivers: telling an owner reaches the database and the messaging
    /// path, neither of which this pass may hold a lock across.
    pub fn advance_self_update_rollout(
        &self,
        now_unix_ms: u64,
        persist: impl FnOnce(&[rollout::SelfUpdateDrain]) -> Result<(), String>,
        claims: impl Fn(&str) -> Vec<RequestIdentity>,
        placement_changed: impl FnOnce(),
    ) -> Result<Vec<rollout::OwnerNotice>, String> {
        let _pass = self.self_update_runtime.pass.lock().unwrap();
        let artifacts = self.executor_artifact_builds.lock().unwrap().clone();
        let (mut candidates, retained): (Vec<rollout::Candidate>, Vec<_>) = self
            .connections
            .lock()
            .values()
            .filter(|entry| !entry.colocated)
            .map(|entry| {
                let mut candidate = rollout_candidate(entry, now_unix_ms);
                (candidate.work, candidate.services, candidate.residents) =
                    snapshot_work(&entry.snapshot, &entry.live_usage);
                (candidate, retained_results(&entry.snapshot))
            })
            .unzip();
        let mut pending_residency: HashMap<String, Vec<String>> = HashMap::new();
        for (correlation_id, pending) in self.pending_residency.lock().unwrap().iter() {
            pending_residency
                .entry(pending.executor_id.clone())
                .or_default()
                .push(correlation_id.clone());
        }
        for (candidate, retained) in candidates.iter_mut().zip(&retained) {
            let bound = self.queue.identities_bound_to(&candidate.executor_id);
            // A terminal result remains delivery debt until its durable
            // disposition authorizes ACK, even after the execution queue ends.
            let mut bound = bound;
            bound.extend(claims(&candidate.executor_id));
            // Unless the machine holds that result on disk: its restart
            // replays it, so the debt survives the update and holds no drain.
            bound.retain(|identity| !retained.contains(identity));
            join_runner_work(
                &mut candidate.work,
                &bound,
                pending_residency
                    .get(&candidate.executor_id)
                    .map(Vec::as_slice)
                    .unwrap_or_default(),
            );
        }
        let mut proposed = self.self_update.lock().unwrap().clone();
        let step = proposed.advance(&candidates, &artifacts, now_unix_ms);
        // No connection or rollout lock crosses persistence. A failed commit
        // leaves both the applied schedule and its existing holds untouched.
        persist(&proposed.required_drains())?;
        let refusal_events = proposed.record_committed_drains(unix_time_ms().max(now_unix_ms));
        *self.self_update.lock().unwrap() = proposed;
        for (executor_id, detail) in refusal_events {
            self.runner_events.record(
                runner_events::RunnerEvent::new(runner_events::RunnerEventKind::ExecutorSelfUpdate)
                    .executor(executor_id)
                    .cause("committed self-update admission refusal transition")
                    .detail(detail),
            );
        }
        let mut released = false;
        let delivered = {
            let mut connections = self.connections.lock();
            for (executor_id, entry) in connections.iter_mut() {
                let held = step.holds.contains(executor_id);
                released |= entry.update_hold && !held;
                entry.update_hold = held;
            }
            step.direct.as_ref().map(|directive| {
                connections
                    .get(&directive.executor_id)
                    .filter(|entry| entry.generation == directive.generation)
                    .is_some_and(|entry| {
                        entry.sender.send(directive_frame(entry, directive)).is_ok()
                    })
            })
        };
        // Placement waits on a machine being emptied for its update, so the
        // hold's end is what offers it the waiting work.
        if released {
            self.connection_ready.notify_waiters();
            placement_changed();
        }
        if let (Some(directive), Some(false)) = (&step.direct, delivered) {
            log::info!(
                "self-update directive for executor_id={} did not reach generation {}; draining it again",
                directive.executor_id,
                directive.generation
            );
            self.self_update
                .lock()
                .unwrap()
                .directive_undelivered(&directive.executor_id, now_unix_ms);
        }
        for transition in step.transitions {
            log::info!(
                "executor self-update {} executor_id={} build={}: {}",
                transition.kind.as_str(),
                transition.executor_id,
                transition.build_id,
                transition.cause
            );
            let mut detail = serde_json::json!({
                "phase": transition.kind.as_str(),
                "build": transition.build_id,
            });
            if let Some(deferrals) = transition.deferrals {
                detail["deferrals"] = serde_json::json!(deferrals);
            }
            self.runner_events.record(
                runner_events::RunnerEvent::new(runner_events::RunnerEventKind::ExecutorSelfUpdate)
                    .executor(transition.executor_id)
                    .cause(transition.cause)
                    .detail(detail),
            );
        }
        self.note_unreturned(step.unreturned, now_unix_ms);
        Ok(step.notices)
    }

    /// Record what delivering one resident's notice came to, so the machine's
    /// page says whether its owner was told.
    pub fn note_resident_notice(
        &self,
        notice: &rollout::OwnerNotice,
        outcome: cairn_common::executor_protocol::ResidentNotice,
    ) {
        self.self_update.lock().unwrap().note_resident_notice(
            &notice.executor_id,
            &notice.operation_id,
            &notice.resident.key,
            notice.kind,
            outcome,
        );
    }

    /// Fill each self-update refusal with when its machine is expected back,
    /// so a parked request can say when its candidate returns.
    pub fn stamp_update_bounds(&self, rejected: &mut [PlacementRejection]) {
        if !rejected.iter().any(|rejection| {
            matches!(
                rejection.reason,
                PlacementRejectionReason::UpdatePending { .. }
            )
        }) {
            return;
        }
        let rollout = self.self_update.lock().unwrap();
        for rejection in rejected {
            if let PlacementRejectionReason::UpdatePending { returns_by_unix_ms } =
                &mut rejection.reason
            {
                *returns_by_unix_ms = rollout
                    .returns_by(&rejection.executor_id)
                    .or(*returns_by_unix_ms);
            }
        }
    }

    /// The build each attached executor should be running: the one the
    /// supervisor launched for the colocated executor, and the one this runner
    /// serves for each remote's target.
    pub fn expected_build_ids(
        &self,
        connections: &HashMap<String, ExecutorConnectionState>,
    ) -> HashMap<String, String> {
        let mut expected = self.expected_executor_build_ids.lock().unwrap().clone();
        let artifacts = self.executor_artifact_builds.lock().unwrap();
        for (executor_id, entry) in connections.iter().filter(|(_, entry)| !entry.colocated) {
            if let Some(rollout::ArtifactBuild::Resolved(build_id)) =
                executor_artifact_target(entry).and_then(|target| artifacts.get(target))
            {
                expected.insert(executor_id.clone(), build_id.clone());
            }
        }
        expected
    }
}

/// The published artifact target a machine runs, from what it advertises.
pub fn executor_artifact_target(entry: &ExecutorConnectionState) -> Option<&'static str> {
    let capabilities = &entry.advertisement.capabilities;
    cairn_common::executor_protocol::RemotePlatform::from_os_arch(
        &capabilities.os.to_ascii_lowercase(),
        &capabilities.arch.to_ascii_lowercase(),
    )
    .map(cairn_common::executor_protocol::RemotePlatform::target)
}

/// The frame that sends a machine whose turn has come to install the served
/// build. It is the same turn either way, taken only once the machine is
/// empty; only the frame depends on the machine's protocol. A current
/// executor accepts `UpdateDirected` only for a build of its own version, so
/// an older one is sent `ProtocolIncompatible`, which every deployed executor
/// answers by replacing itself from the manifest it names.
fn directive_frame(
    entry: &ExecutorConnectionState,
    directive: &rollout::Directive,
) -> ExecutorMessage {
    let manifest_url = cairn_common::executor_protocol::EXECUTOR_ARTIFACT_MANIFEST_PATH.to_string();
    if entry.peer_protocol.is_current() {
        ExecutorMessage::UpdateDirected {
            manifest_url,
            build_id: directive.build_id.clone(),
        }
    } else {
        ExecutorMessage::ProtocolIncompatible {
            expected: cairn_common::executor_protocol::EXECUTOR_PROTOCOL_VERSION,
            received: entry.peer_protocol.version(),
            manifest_url: Some(manifest_url),
        }
    }
}

/// A remote as the self-update rollout reads it. `work` and `services` are
/// filled in by the rollout pass, which alone can read the runner's queue for
/// it; a status read needs neither.
pub fn rollout_candidate(entry: &ExecutorConnectionState, now_unix_ms: u64) -> rollout::Candidate {
    rollout::Candidate {
        executor_id: entry.identity.executor_id.clone(),
        name: executor_public_name(entry),
        generation: entry.generation,
        target: executor_artifact_target(entry),
        running_build: entry.executor_build_id.clone(),
        last_update: entry.last_update.clone(),
        peer_protocol: entry.peer_protocol,
        work: Vec::new(),
        services: Vec::new(),
        residents: Vec::new(),
        snapshots_received: entry.snapshots_received,
        reachable: !entry.sender.is_closed()
            && matches!(
                judge_link(entry, now_unix_ms, EXECUTOR_PROGRESS_FRESHNESS_MS),
                link_clock::LinkJudgement::Fresh
            ),
    }
}

pub fn hold_remaining(
    hold: &cairn_common::executor_protocol::DrainHold,
    captured_at_unix_ms: u64,
) -> String {
    let progressing = hold.progressing == Some(true);
    if progressing && captured_at_unix_ms >= hold.deadline_unix_ms {
        return match hold.expected_done_unix_ms {
            Some(done) => format!(
                "{} past its learned duration and still progressing",
                duration_ms(captured_at_unix_ms.saturating_sub(done))
            ),
            None => "past its fixed hold and still progressing".to_string(),
        };
    }
    let bound = duration_ms(hold.deadline_unix_ms.saturating_sub(captured_at_unix_ms));
    let longer = if progressing {
        ", or for as long as it keeps progressing"
    } else {
        ""
    };
    match hold.expected_done_unix_ms {
        Some(done) if done > captured_at_unix_ms => {
            format!("~{} left", duration_ms(done - captured_at_unix_ms))
        }
        Some(_) => format!("past its expected finish, waited on up to {bound} more{longer}"),
        None => format!("no expected finish, waited on up to {bound} more{longer}"),
    }
}
pub fn duration_ms(value: u64) -> String {
    if value < 1_000 {
        return format!("{value}ms");
    }
    let seconds = value as f64 / 1_000.0;
    if seconds < 90.0 {
        return format!("{seconds:.1}s");
    }
    format!("{:.1}m", seconds / 60.0)
}

impl<const START_OPEN: bool, H> crate::runtime::FleetRuntime<START_OPEN, H> {
    pub fn update_wait_sentence(&self, executor_id: &str, name: &str, now_unix_ms: u64) -> String {
        use cairn_common::executor_protocol::describe_clock;
        let wait = self.self_update.lock().unwrap().update_wait(executor_id);
        let progress = match wait {
            Some(crate::rollout::UpdateWait::Draining {
                holds,
                residents,
                returns_by_unix_ms,
            }) => {
                let state = match (holds.first(), residents.as_slice()) {
                    (Some(hold), residents) => format!(
                        "{} in flight, {}{}, {}{}",
                        holds.len(),
                        if holds.len() > 1 { "the longest " } else { "" },
                        hold.label,
                        hold_remaining(hold, now_unix_ms),
                        match residents {
                            [] => String::new(),
                            residents =>
                                format!("; the restart ends {}", crate::rollout::listed(residents)),
                        }
                    ),
                    (None, []) => "empty, about to install it".to_string(),
                    (None, [one]) => format!("only {one} remains, which the restart ends"),
                    (None, residents) => format!(
                        "only {} remain, which the restart ends",
                        crate::rollout::listed(residents)
                    ),
                };
                let back = match returns_by_unix_ms {
                    Some(at) => format!(", expected back by {}", describe_clock(at)),
                    None => ", with no safe restart time yet while work remains or the machine updating ahead has no bound".to_string(),
                };
                format!(" ({state}){back}")
            }
            Some(crate::rollout::UpdateWait::Directed {
                at_unix_ms,
                returns_by_unix_ms,
            }) => format!(
                " (installing it, directed {} ago), expected back by {}",
                crate::residency_store::describe_quiet_ms(now_unix_ms.saturating_sub(at_unix_ms)),
                describe_clock(returns_by_unix_ms)
            ),
            None => String::new(),
        };
        format!(
            "{name} being emptied for an executor update{progress}, which ends on its own when it returns on the runner's build (cairn://executors/{name})"
        )
    }
}
