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

impl<H> FleetRuntime<H> {
    // WHY: under the `pass` serializer, each fleet lock is taken alone and none
    // is held across another; owner notices are returned for the caller to
    // deliver because delivery reaches the database and messaging, which no
    // fleet lock may be held across.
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
            let mut bound = bound;
            bound.extend(claims(&candidate.executor_id));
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
        // WHY: no connection or rollout lock crosses persistence.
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

pub fn executor_artifact_target(entry: &ExecutorConnectionState) -> Option<&'static str> {
    let capabilities = &entry.advertisement.capabilities;
    cairn_common::executor_protocol::RemotePlatform::from_os_arch(
        &capabilities.os.to_ascii_lowercase(),
        &capabilities.arch.to_ascii_lowercase(),
    )
    .map(cairn_common::executor_protocol::RemotePlatform::target)
}

// WHY: a current executor accepts `UpdateDirected` only for a build of its own
// protocol version; every deployed older executor answers `ProtocolIncompatible`
// by replacing itself from the manifest it names.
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

impl<H> crate::runtime::FleetRuntime<H> {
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

impl<H> FleetRuntime<H> {
    pub fn set_expected_executor_build_id(&self, executor_id: impl Into<String>, build_id: String) {
        self.expected_executor_build_ids
            .lock()
            .unwrap()
            .insert(executor_id.into(), build_id);
    }

    pub fn record_executor_artifact_build(
        &self,
        target: &str,
        build: Result<String, rollout::ArtifactUnavailable>,
    ) {
        self.executor_artifact_builds.lock().unwrap().insert(
            target.to_string(),
            match build {
                Ok(build_id) => rollout::ArtifactBuild::Resolved(build_id),
                Err(unavailable) => rollout::ArtifactBuild::Unavailable(unavailable),
            },
        );
    }

    pub fn remote_executor_targets(&self) -> std::collections::BTreeSet<&'static str> {
        let mut targets: std::collections::BTreeSet<&'static str> = self
            .connections
            .lock()
            .values()
            .filter(|entry| !entry.colocated)
            .filter_map(executor_artifact_target)
            .collect();
        targets.extend(
            self.enrolled_remotes
                .lock()
                .unwrap()
                .values()
                .filter_map(|record| {
                    crate::enrollment::enrolled_artifact_target(&record.os, &record.arch)
                }),
        );
        targets
    }
}

#[cfg(test)]
mod artifact_tests {
    use super::*;
    use crate::enrollment::ExecutorHello;
    use crate::rollout::ArtifactUnavailable;
    use crate::testing::fleet_entry;
    use std::sync::Arc;

    #[tokio::test]
    async fn a_refused_machine_is_stranded_only_while_the_runner_has_nothing_for_its_target() {
        const LINUX: &str = "x86_64-unknown-linux-gnu";
        let unpublished = || {
            Err(ArtifactUnavailable {
                reason:
                    "no x86_64-unknown-linux-gnu executor artifact published for executor protocol v159"
                        .into(),
                newest_held_protocol: Some(157),
            })
        };
        let fleet = std::sync::Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        fleet.declare_enrolled_remote("fedora", "fedora", "linux", "x86_64");
        fleet.declare_enrolled_remote("bgsrv-mac", "bgsrv-mac", "macos", "aarch64");
        assert_eq!(
            fleet
                .remote_executor_targets()
                .into_iter()
                .collect::<Vec<_>>(),
            ["aarch64-apple-darwin", LINUX],
            "a machine that never attached still has its target resolved"
        );
        let fedora = |fleet: &FleetRuntime<()>| {
            fleet
                .unattached_enrolled_remotes()
                .into_iter()
                .find(|remote| remote.name == "fedora")
                .unwrap()
                .stranded
        };

        assert_eq!(
            fleet.record_protocol_refusal("fedora", 159, 157),
            None,
            "an unresolved target claims nothing either way"
        );
        assert_eq!(fedora(&fleet), None);

        fleet.record_executor_artifact_build(LINUX, unpublished());
        let stranded = fleet
            .record_protocol_refusal("fedora", 159, 157)
            .expect("refused with nothing to serve is stranded");
        assert_eq!(
            (
                stranded.target.as_str(),
                stranded.expected_protocol,
                stranded.received_protocol,
                stranded.newest_held_protocol,
                stranded.refusals,
            ),
            (LINUX, 159, 157, Some(157), 2)
        );
        assert!(stranded.last_refused_unix_ms >= stranded.refused_since_unix_ms);
        assert_eq!(fedora(&fleet), Some(stranded));
        assert!(
            fleet
                .unattached_enrolled_remotes()
                .iter()
                .find(|remote| remote.name == "bgsrv-mac")
                .unwrap()
                .stranded
                .is_none(),
            "a machine never refused is not stranded"
        );
        assert_eq!(
            fleet.record_protocol_refusal("stranger", 159, 157),
            None,
            "an identity this runner never enrolled records nothing"
        );

        fleet.record_executor_artifact_build(LINUX, Ok("build-159".into()));
        assert_eq!(fleet.record_protocol_refusal("fedora", 159, 157), None);
        assert_eq!(fedora(&fleet), None);

        fleet.record_executor_artifact_build(LINUX, unpublished());
        assert_eq!(fedora(&fleet).map(|stranded| stranded.refusals), Some(3));
        let (_, entry) = fleet_entry("fedora", "linux", 0, &[]);
        let generation = fleet
            .attach_advertised_executor_observed(
                ExecutorHello::simulated(Arc::unwrap_or_clone(entry.advertisement)),
                entry.sender,
                false,
                |_| {},
                |_| {},
            )
            .expect("fedora attaches");
        assert!(fleet.disconnect_advertised_executor("fedora", generation));
        assert_eq!(fedora(&fleet), None, "attaching ends the run of refusals");
    }

    #[test]
    fn a_build_skewed_remote_is_held_then_directed_over_its_link_once_empty() {
        use crate::testing::NOW;
        use cairn_common::executor_protocol::SelfUpdatePhase;
        use tokio::sync::mpsc;

        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        let (executor_id, mut connection) = fleet_entry("bbs", "linux", 0, &[]);
        let (sender, mut executor) = mpsc::unbounded_channel();
        connection.sender = sender;
        connection.peer_protocol = cairn_common::executor_protocol::PeerProtocol::CURRENT;
        connection.executor_build_id = Some("build-0759".into());
        connection.link_clock.stage(0, 0);
        Arc::make_mut(&mut connection.snapshot).granted_attempts =
            vec![cairn_common::executor_protocol::GrantedAttempt {
                request_id: "r".into(),
                attempt_id: "a".into(),
            }];
        pool.connections
            .lock()
            .insert(executor_id.clone(), connection);
        pool.record_executor_artifact_build("x86_64-unknown-linux-gnu", Ok("build-1329".into()));

        assert!(pool
            .advance_self_update_rollout(
                NOW,
                |_| Err("injected precommit failure".into()),
                |_| Vec::new(),
                || {}
            )
            .is_err());
        assert!(!pool.self_update.lock().unwrap().holds(&executor_id));
        assert!(
            !pool
                .connections
                .lock()
                .get(&executor_id)
                .unwrap()
                .update_hold
        );
        assert!(
            executor.try_recv().is_err(),
            "a failed drain commit sends no directive"
        );
        pool.advance_self_update_rollout(NOW, |_| Ok(()), |_| Vec::new(), || {})
            .unwrap();
        assert!(
            pool.connections
                .lock()
                .get(&executor_id)
                .unwrap()
                .update_hold
        );
        let inspected = pool.inspect_executors(NOW);
        assert!(matches!(
            &inspected[0].self_update.as_ref().unwrap().phase,
            SelfUpdatePhase::Draining {
                in_flight: 1,
                since_unix_ms: NOW,
                holds,
                ..
            } if holds[0].label == "request r (granted, no command running)"
        ));
        assert_eq!(
            inspected[0]
                .health
                .build_skew
                .as_ref()
                .unwrap()
                .runner_build_id,
            "build-1329",
            "a remote's expected build is what the runner serves for its target"
        );
        assert!(
            executor.try_recv().is_err(),
            "nothing is directed while work is in flight"
        );

        {
            let mut connections = pool.connections.lock();
            let entry = connections.get_mut(&executor_id).unwrap();
            Arc::make_mut(&mut entry.snapshot).granted_attempts.clear();
            entry.snapshots_received += 2;
            entry.link_clock.stage(0, 0);
        }
        assert!(pool
            .advance_self_update_rollout(
                NOW + 30_000,
                |_| Err("injected precommit failure".into()),
                |_| Vec::new(),
                || {}
            )
            .is_err());
        assert!(pool.self_update.lock().unwrap().holds(&executor_id));
        assert!(
            pool.connections
                .lock()
                .get(&executor_id)
                .unwrap()
                .update_hold
        );
        assert!(
            executor.try_recv().is_err(),
            "a failed directive transition preserves the hold and sends nothing"
        );
        pool.advance_self_update_rollout(NOW + 30_000, |_| Ok(()), |_| Vec::new(), || {})
            .unwrap();
        let directed =
            std::iter::from_fn(|| executor.try_recv().ok()).find_map(|message| match message {
                ExecutorMessage::UpdateDirected {
                    manifest_url,
                    build_id,
                } => Some((manifest_url, build_id)),
                _ => None,
            });
        assert_eq!(
            directed,
            Some((
                cairn_common::executor_protocol::EXECUTOR_ARTIFACT_MANIFEST_PATH.to_string(),
                "build-1329".to_string()
            ))
        );
        assert!(
            pool.connections
                .lock()
                .get(&executor_id)
                .unwrap()
                .update_hold,
            "held until it returns on the new build"
        );
    }
}
