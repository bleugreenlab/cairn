//! Request-store claims own operator executions and their unacknowledged
//! results. A link disappearing is not evidence that an accepted command died.
//!
//! Every operator act is owned while the process that submitted it runs, a
//! `lands` act included: its runs wait out a closed link for the machine's own
//! outcome or its loss exactly as a raw act's do. Only raw acts are preloaded
//! across a runner restart. A `lands` act's runs belong to the loop that seals
//! and lands their deltas, which a restart ends, so its recovery reads the
//! landing (`recover_lands`) rather than a cell.
use super::*;
use crate::operator_requests::fenced_command::{GrantMarker, GrantRecord};
use crate::storage::RowExt;
use cairn_common::requests::RequestKind;
use cairn_db::storage::requests as store;

#[derive(Default)]
pub(super) struct OperatorAdoptions {
    acts: HashMap<String, OperatorClaim>,
    changed: Arc<tokio::sync::Notify>,
    lost_before_reload: HashMap<String, String>,
    /// Each submitted operator cell's grant-record policy, by cell identity,
    /// while the submission is in flight. Every `fenced_command` cell has one;
    /// placement refuses to send one that does not.
    grant_records: HashMap<RequestIdentity, GrantRecord>,
    /// Holds each grant-record write until released, so a test can park it.
    #[cfg(test)]
    grant_mark_gate: Option<Arc<tokio::sync::Semaphore>>,
}

/// How long the write that records an operator act's grant may hold the
/// machine's claim before the grant is abandoned (nothing is sent).
const GRANT_MARK_BUDGET: Duration = Duration::from_secs(5);
/// While the runner stops, how long it waits on that write, or on taking the
/// record back, before leaving it: a stray record only makes the attempt read
/// as possibly started, which is never carried.
const STOPPING_MARK_FENCE: Duration = Duration::from_secs(1);

struct OperatorClaim {
    executor_id: String,
    awaiting_account: bool,
    generation: Option<u64>,
    /// The cell attempt of the act's later run, once one was registered: the
    /// rerun with no sandbox, or a `lands` act's run on a moved tip. `None`
    /// reads as the rerun, which is all a reloaded claim can have.
    later: Option<String>,
    /// Whether the later run is the active cell.
    rerun: bool,
    first: Option<CellOutcome>,
    second: Option<CellOutcome>,
    gone: Option<String>,
    partial_output: String,
}

#[derive(Clone, Debug)]
pub(crate) enum OperatorActRecovery {
    Pending,
    Finished {
        first: Option<Box<CellOutcome>>,
        rerun: Option<Box<CellOutcome>>,
    },
    Gone {
        detail: String,
        output: String,
    },
    RunnerStopping,
}

fn request_id(attempt: &str) -> String {
    format!("fenced_command:{attempt}")
}

impl OperatorClaim {
    /// The attempt's first cell and its later one.
    fn cells(&self, attempt: &str) -> [RequestIdentity; 2] {
        let later = self
            .later
            .clone()
            .unwrap_or_else(|| format!("{attempt}-unsandboxed"));
        [
            (request_id(attempt), attempt.into()),
            (request_id(attempt), later),
        ]
    }
}

impl OperatorAdoptions {
    fn claim_for(&self, key: &RequestIdentity) -> Option<&OperatorClaim> {
        let attempt = key.0.strip_prefix("fenced_command:")?;
        let claim = self.acts.get(attempt)?;
        claim.cells(attempt).contains(key).then_some(claim)
    }

    fn register(&mut self, attempt: &str, executor_id: &str, reloaded: bool) -> &mut OperatorClaim {
        let gone = reloaded
            .then(|| self.lost_before_reload.get(executor_id).cloned())
            .flatten();
        self.acts
            .entry(attempt.into())
            .or_insert_with(|| OperatorClaim {
                executor_id: executor_id.into(),
                awaiting_account: reloaded && gone.is_none(),
                generation: None,
                later: None,
                rerun: false,
                first: None,
                second: None,
                gone,
                partial_output: String::new(),
            })
    }
}

impl Fleet {
    pub(crate) fn note_operator_grant_record(&self, key: &RequestIdentity, record: GrantRecord) {
        self.operator_adoptions
            .lock()
            .unwrap()
            .grant_records
            .insert(key.clone(), record);
    }

    pub(crate) fn forget_operator_grant_record(&self, key: &RequestIdentity) {
        self.operator_adoptions
            .lock()
            .unwrap()
            .grant_records
            .remove(key);
    }

    pub(super) fn operator_grant_record(&self, key: &RequestIdentity) -> Option<GrantRecord> {
        self.operator_adoptions
            .lock()
            .unwrap()
            .grant_records
            .get(key)
            .cloned()
    }

    #[cfg(test)]
    pub(super) fn grant_mark_gate(&self) -> Option<Arc<tokio::sync::Semaphore>> {
        self.operator_adoptions
            .lock()
            .unwrap()
            .grant_mark_gate
            .clone()
    }

    #[cfg(not(test))]
    pub(super) fn grant_mark_gate(&self) -> Option<Arc<tokio::sync::Semaphore>> {
        None
    }

    /// Park every later grant-record write until the returned semaphore is
    /// given a permit.
    #[cfg(test)]
    pub(crate) fn hold_grant_marks_for_test(&self) -> Arc<tokio::sync::Semaphore> {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        self.operator_adoptions.lock().unwrap().grant_mark_gate = Some(gate.clone());
        gate
    }

    /// How long the grant record write may hold the machine's claim.
    pub(super) fn grant_mark_budget(&self) -> Duration {
        GRANT_MARK_BUDGET
    }

    /// Wait for a grant record write the placement abandoned, then take the
    /// record back. Each wait is bounded, by the grant budget while the runner
    /// runs and by the stopping fence from the moment it stops, so a wedged
    /// database never strands the submission's runner context and consumer
    /// slot, nor stalls shutdown; what is left behind is a stray record, the
    /// conservative side (read as possibly started, never carried).
    pub(super) async fn take_back_operator_grant<F>(
        &self,
        db: &crate::storage::LocalDb,
        marker: &GrantMarker,
        marked_at: i64,
        unfinished_write: Option<F>,
    ) where
        F: std::future::Future + Unpin,
    {
        if let Some(write) = unfinished_write {
            let _ = self.bounded_cleanup(write).await;
        }
        let clear =
            store::clear_attempt_granted(db, &marker.attempt_id, &marker.claim_id, marked_at);
        let cleared = self.bounded_cleanup(clear).await.unwrap_or_else(|| {
            Err(crate::storage::DbError::internal(
                "the write did not finish within its bound",
            ))
        });
        if let Err(error) = cleared {
            log::warn!(
                "request attempt {}'s grant record could not be taken back ({error}); it reads as possibly started and will not be carried",
                marker.attempt_id
            );
        }
    }

    /// Await `work` for at most [`GRANT_MARK_BUDGET`] while the runner runs;
    /// once it stops, whether before or during the wait, for at most
    /// [`STOPPING_MARK_FENCE`] more. `None` means it was left unfinished.
    async fn bounded_cleanup<F: std::future::Future>(&self, work: F) -> Option<F::Output> {
        tokio::pin!(work);
        if self.runner_stop.at().is_none() {
            tokio::select! {
                biased;
                output = &mut work => return Some(output),
                _ = self.runner_stop.stopped() => {}
                () = tokio::time::sleep(GRANT_MARK_BUDGET) => return None,
            }
        }
        tokio::time::timeout(STOPPING_MARK_FENCE, work).await.ok()
    }

    pub(super) fn owns_operator_act(&self, key: &RequestIdentity) -> bool {
        self.operator_adoptions
            .lock()
            .unwrap()
            .claim_for(key)
            .is_some()
    }

    pub(super) fn operator_act_executor(&self, key: &RequestIdentity) -> Option<String> {
        self.operator_adoptions
            .lock()
            .unwrap()
            .claim_for(key)
            .map(|c| c.executor_id.clone())
    }

    /// Own the act's cell from before its grant, so a fallback the runner
    /// raises once the grant crossed is answered by the machine
    /// ([`Self::await_operator_act_cell`]). A cell other than the attempt's
    /// first becomes the later run; a `lands` act registers each run on a
    /// moved tip in turn, and the one it replaces was already read, so its
    /// held result is acknowledged here.
    pub(crate) fn register_operator_act(
        &self,
        act: &crate::operator_requests::fenced_command::OperatorAct,
    ) {
        let Some(attempt) = act.cell_request_id().strip_prefix("fenced_command:") else {
            return;
        };
        let cell = act.cell_attempt_id();
        let superseded = {
            let mut state = self.operator_adoptions.lock().unwrap();
            let claim = state.register(attempt, &act.act().executor_id, false);
            if cell == attempt || claim.later.as_deref() == Some(cell) {
                return;
            }
            let superseded = claim
                .second
                .take()
                .map(|_| (claim.executor_id.clone(), claim.cells(attempt)[1].clone()));
            claim.later = Some(cell.into());
            claim.rerun = true;
            claim.generation = None;
            claim.partial_output.clear();
            superseded
        };
        if let Some((executor_id, key)) = superseded {
            self.send_result_ack(&executor_id, &key.0, &key.1);
        }
    }

    pub(crate) fn operator_act_granted(&self, key: &RequestIdentity, generation: u64) {
        let Some(attempt) = key.0.strip_prefix("fenced_command:") else {
            return;
        };
        if let Some(claim) = self
            .operator_adoptions
            .lock()
            .unwrap()
            .acts
            .get_mut(attempt)
        {
            claim.generation = Some(generation);
        }
    }

    /// Capture before queue settlement: delivery into a live waiter is not the
    /// durable request report and must not acknowledge the executor's only copy.
    pub(super) fn hold_operator_act_result(
        &self,
        key: &RequestIdentity,
        executor_id: &str,
        outcome: &CellOutcome,
    ) -> bool {
        let mut state = self.operator_adoptions.lock().unwrap();
        if state
            .claim_for(key)
            .is_none_or(|c| c.executor_id != executor_id)
        {
            return false;
        }
        let attempt = key.0.strip_prefix("fenced_command:").unwrap();
        let claim = state.acts.get_mut(attempt).unwrap();
        if key.1 == attempt {
            claim.first = Some(outcome.clone());
        } else {
            claim.rerun = true;
            claim.second = Some(outcome.clone());
        }
        if !claim.rerun || claim.second.is_some() {
            claim.gone = None;
        }
        state.changed.notify_waiters();
        true
    }

    /// Only scrubbed text from a context this process holds enters this buffer.
    /// It is best effort, not a durable or complete executor output spool.
    pub(super) fn note_operator_output(&self, stream_id: &str, payload: &str) {
        let Some(attempt) = stream_id
            .strip_prefix("fenced_command:")
            .and_then(|id| id.strip_suffix(":item-0"))
        else {
            return;
        };
        let mut state = self.operator_adoptions.lock().unwrap();
        let Some(claim) = state.acts.get_mut(attempt) else {
            return;
        };
        let remaining = (256 * 1024usize).saturating_sub(claim.partial_output.len());
        let mut end = remaining.min(payload.len());
        while !payload.is_char_boundary(end) {
            end -= 1;
        }
        claim.partial_output.push_str(&payload[..end]);
    }

    /// Never submits. Absence of a current link leaves the claim pending.
    pub(crate) fn operator_act_recovery(
        &self,
        attempt_id: &str,
        executor_id: &str,
    ) -> OperatorActRecovery {
        let state = self.operator_adoptions.lock().unwrap();
        let Some(claim) = state.acts.get(attempt_id) else {
            return OperatorActRecovery::Pending;
        };
        if claim.executor_id != executor_id {
            return OperatorActRecovery::Pending;
        }
        if self.runner_stop.at().is_some() {
            return OperatorActRecovery::RunnerStopping;
        }
        if claim.awaiting_account {
            return OperatorActRecovery::Pending;
        }
        if let Some(detail) = &claim.gone {
            return OperatorActRecovery::Gone {
                detail: detail.clone(),
                output: if !claim.partial_output.is_empty() {
                    claim.partial_output.clone()
                } else {
                    claim.first.as_ref().and_then(|outcome| match outcome {
                        CellOutcome::Completed { output, .. } => Some(if claim.rerun {
                            format!("[retained output from the first run; rerun output unavailable]\n{output}")
                        } else {
                            output.clone()
                        }),
                        _ => None,
                    }).unwrap_or_default()
                },
            };
        }
        match (&claim.first, &claim.second, claim.rerun) {
            (first, Some(second), _) => OperatorActRecovery::Finished {
                first: first.clone().map(Box::new),
                rerun: Some(Box::new(second.clone())),
            },
            (Some(first), None, false) => OperatorActRecovery::Finished {
                first: Some(Box::new(first.clone())),
                rerun: None,
            },
            _ => OperatorActRecovery::Pending,
        }
    }

    pub(super) fn record_ungranted_operator_outcome(
        &self,
        key: &RequestIdentity,
        outcome: &CellOutcome,
    ) {
        let ungranted = self
            .operator_adoptions
            .lock()
            .unwrap()
            .claim_for(key)
            .is_some_and(|claim| {
                claim.generation.is_none() && !claim.awaiting_account && claim.gone.is_none()
            });
        if ungranted && self.runner_stop.at().is_none() {
            if let Some(executor_id) = self.operator_act_executor(key) {
                self.hold_operator_act_result(key, &executor_id, outcome);
            }
        }
    }

    /// A live queue may stop waiting when a link closes. The request claim
    /// remains the owner; wait for an actual result, positive loss, or shutdown.
    pub(crate) async fn await_operator_act_cell(
        &self,
        key: &RequestIdentity,
        fallback: CellOutcome,
    ) -> CellOutcome {
        let changed = self.operator_adoptions.lock().unwrap().changed.clone();
        loop {
            let notified = changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let state = self.operator_adoptions.lock().unwrap();
                let Some(claim) = state.claim_for(key) else {
                    return fallback;
                };
                let attempt = key.0.strip_prefix("fenced_command:").unwrap();
                let outcome = if key.1 == attempt {
                    &claim.first
                } else {
                    &claim.second
                };
                if let Some(outcome) = outcome {
                    return outcome.clone();
                }
                if let Some(detail) = &claim.gone {
                    return CellOutcome::FailedAfterExecution {
                        request_id: key.0.clone(),
                        attempt_id: key.1.clone(),
                        diagnostic: detail.clone(),
                    };
                }
                // No grant crossed the boundary; preparation/admission can fail
                // definitively without any executor outcome.
                if claim.generation.is_none() {
                    return fallback;
                }
            }
            tokio::select! {
                biased;
                at = self.runner_stop.stopped() => return self.stopped_outcome(at, key, None),
                () = &mut notified => {}
            }
        }
    }

    /// Only the consumer calls this, after its request report commits.
    pub(crate) fn finish_operator_act(&self, attempt_id: &str) {
        let claim = self
            .operator_adoptions
            .lock()
            .unwrap()
            .acts
            .remove(attempt_id);
        if let Some(claim) = claim {
            for (key, received) in claim
                .cells(attempt_id)
                .into_iter()
                .zip([claim.first.is_some(), claim.second.is_some()])
            {
                if received {
                    self.send_result_ack(&claim.executor_id, &key.0, &key.1);
                }
            }
        }
    }

    pub(super) fn operator_act_request_ids(&self, executor_id: &str) -> Vec<String> {
        self.operator_adoptions
            .lock()
            .unwrap()
            .acts
            .iter()
            .filter(|(_, claim)| claim.executor_id == executor_id)
            .map(|(attempt, _)| request_id(attempt))
            .collect()
    }

    /// Public request-resource projection, without exposing transport outcomes.
    pub fn operator_act_state(&self, attempt_id: &str) -> Option<serde_json::Value> {
        let state = self.operator_adoptions.lock().unwrap();
        let claim = state.acts.get(attempt_id)?;
        let cell = &claim.cells(attempt_id)[usize::from(claim.rerun)];
        Some(serde_json::json!({
            "state": if claim.awaiting_account { "awaiting_executor_account" }
                else if claim.gone.is_some() { "gone" }
                else if claim.first.is_some() && (!claim.rerun || claim.second.is_some()) { "completed" }
                else { "running" },
            "executor_id": claim.executor_id,
            "cell_request_id": cell.0,
            "cell_attempt_id": cell.1,
        }))
    }

    pub(super) fn account_operator_acts(
        &self,
        executor_id: &str,
        generation: u64,
        first: bool,
        listed: &HashSet<RequestIdentity>,
        completions: &[cairn_common::executor_protocol::CellCompletion],
    ) {
        let completed: HashSet<_> = completions
            .iter()
            .map(|completion| (completion.request_id.clone(), completion.attempt_id.clone()))
            .collect();
        let mut state = self.operator_adoptions.lock().unwrap();
        state.changed.notify_waiters();
        for (attempt, claim) in &mut state.acts {
            if claim.executor_id != executor_id {
                continue;
            }
            let keys = claim.cells(attempt);
            let rerun_seen =
                listed.contains(&keys[1]) || completed.contains(&keys[1]) || claim.second.is_some();
            claim.rerun |= rerun_seen;
            let active = &keys[usize::from(claim.rerun)];
            let completion = completions.iter().find(|completion| {
                completion.request_id == active.0 && completion.attempt_id == active.1
            });
            if claim.partial_output.is_empty() {
                if let Some(output) =
                    completion.and_then(|completion| completion.failure_output_tail.as_ref())
                {
                    claim.partial_output = output.clone();
                }
            }
            let received = if claim.rerun {
                claim.second.is_some()
            } else {
                claim.first.is_some()
            };
            let authoritative = claim.awaiting_account
                || (first && claim.generation.is_some_and(|g| generation > g));
            if authoritative {
                claim.awaiting_account = false;
                claim.generation = Some(generation);
                if !received && !listed.contains(active) {
                    claim.gone = Some(match completion {
                        Some(_) => format!("executor {executor_id}'s ordered account at generation {generation} reports request {} attempt {} completed, but it resent no retained outcome", active.0, active.1),
                        None => format!("executor {executor_id}'s ordered account at generation {generation} omits request {} attempt {}; no retained result was received", active.0, active.1),
                    });
                }
            }
        }
    }

    pub(crate) fn operator_machine_lost(&self, executor_id: &str, evidence: &str) {
        let mut state = self.operator_adoptions.lock().unwrap();
        state.changed.notify_waiters();
        state
            .lost_before_reload
            .insert(executor_id.into(), evidence.into());
        for claim in state.acts.values_mut() {
            if claim.executor_id == executor_id {
                if claim.generation.is_none() && !claim.awaiting_account {
                    // This process has not granted it. Preparation/admission
                    // will return positive pre-effect failure to its waiter.
                    continue;
                }
                claim.awaiting_account = false;
                if if claim.rerun {
                    claim.second.is_none()
                } else {
                    claim.first.is_none()
                } {
                    claim.gone = Some(evidence.into());
                }
            }
        }
    }

    pub(super) fn operator_witnessed_absence(&self, executor_id: &str, key: &RequestIdentity) {
        let Some(attempt) = key.0.strip_prefix("fenced_command:") else {
            return;
        };
        let mut state = self.operator_adoptions.lock().unwrap();
        state.changed.notify_waiters();
        let Some(claim) = state.acts.get_mut(attempt) else {
            return;
        };
        if claim.executor_id == executor_id
            && claim.cells(attempt).contains(key)
            && (if key.1 == attempt {
                claim.first.is_none()
            } else {
                claim.second.is_none()
            })
        {
            claim.gone = Some(format!("executor {executor_id}'s ordered report no longer lists witnessed request {} attempt {}", key.0, key.1));
            claim.awaiting_account = false;
        }
    }
}

/// Attach must finish this before opening Ready/result ingestion. Failure is
/// not an empty registry: retry while the existing boot gate stays closed.
pub(super) async fn preload(
    state: &Arc<Mutex<OperatorAdoptions>>,
    db: &Arc<crate::storage::LocalDb>,
) {
    loop {
        let loaded = async {
            let attempts = store::unresolved_claims(db, RequestKind::FencedCommand).await?;
            let mut granted = HashSet::new();
            for attempt in &attempts {
                if store::attempt_granted(db, &attempt.acceptance.attempt_id).await? {
                    granted.insert(attempt.acceptance.attempt_id.clone());
                }
            }
            let revoked = db.query_all(
                "SELECT enrolled_endpoint_id FROM executor_enrollments WHERE device_kind='executor' AND revoked_at IS NOT NULL",
                (), |row| row.text(0),
            ).await?;
            Ok::<_, crate::storage::DbError>((attempts, granted, revoked))
        }.await;
        match loaded {
            Ok((attempts, granted, revoked)) => {
                let mut state = state.lock().unwrap();
                for executor in revoked {
                    state.lost_before_reload.insert(executor, "this executor's enrollment was durably revoked; it can no longer report the command".into());
                }
                for attempt in attempts {
                    let Some(accepted) = &attempt.acceptance.fenced_command else {
                        continue;
                    };
                    // A `lands` act's recovery reads its landing, not a cell
                    // (see the module doc).
                    if accepted
                        .act
                        .declaration
                        .as_ref()
                        .is_some_and(|d| d.lands.is_some())
                    {
                        continue;
                    }
                    // No machine holds an attempt never sent: there is no
                    // account to wait for, only a carry to evaluate.
                    if !granted.contains(&attempt.acceptance.attempt_id) {
                        continue;
                    }
                    state.register(
                        &attempt.acceptance.attempt_id,
                        &accepted.act.executor_id,
                        true,
                    );
                }
                return;
            }
            Err(error) => {
                log::error!(
                    "operator-act adoption preload failed; keeping restart gate closed: {error}"
                );
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identities(attempt: &str) -> [RequestIdentity; 2] {
        [
            (request_id(attempt), attempt.into()),
            (request_id(attempt), format!("{attempt}-unsandboxed")),
        ]
    }

    fn fleet(reloaded: bool) -> Fleet {
        let fleet = Fleet::default();
        fleet
            .operator_adoptions
            .lock()
            .unwrap()
            .register("attempt", "executor", reloaded);
        fleet
    }

    fn result(key: &RequestIdentity) -> CellOutcome {
        CellOutcome::Cancelled {
            request_id: key.0.clone(),
            attempt_id: key.1.clone(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn operator_claim_has_no_silence_deadline_and_survives_closed_live_channel() {
        let fleet = fleet(false);
        let key = identities("attempt")[0].clone();
        fleet.operator_act_granted(&key, 1);
        let (tx, rx) = oneshot::channel();
        let wait = fleet.await_claimed_result(&key, unix_time_ms(), rx);
        tokio::pin!(wait);
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        tokio::time::advance(Duration::from_secs(24 * 3600)).await;
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        drop(tx);
        assert!(matches!(wait.await, dispatch::ClaimedWait::ChannelClosed));

        let fallback = executor_unavailable("transport closed".into());
        let adopted = fleet.await_operator_act_cell(&key, fallback);
        tokio::pin!(adopted);
        assert!(futures_util::poll!(adopted.as_mut()).is_pending());
        tokio::time::advance(Duration::from_secs(24 * 3600)).await;
        assert!(futures_util::poll!(adopted.as_mut()).is_pending());
        let outcome = result(&key);
        fleet.hold_operator_act_result(&key, "executor", &outcome);
        assert_eq!(adopted.await, outcome);
        assert!(fleet.owns_operator_act(&key));
        fleet.begin_runner_shutdown();
        assert!(fleet.check_shutdown(&key, unix_time_ms()));
        assert!(matches!(
            fleet.operator_act_recovery("attempt", "executor"),
            OperatorActRecovery::RunnerStopping
        ));
        assert!(fleet.owns_operator_act(&key));
    }

    #[test]
    fn ordered_absence_requires_boot_or_new_connection_and_retained_result_wins() {
        let fleet = fleet(false);
        let key = identities("attempt")[0].clone();
        fleet.operator_act_granted(&key, 4);
        let empty = HashSet::new();
        fleet.account_operator_acts("executor", 4, true, &empty, &[]);
        fleet.account_operator_acts("executor", 5, false, &empty, &[]);
        assert!(matches!(
            fleet.operator_act_recovery("attempt", "executor"),
            OperatorActRecovery::Pending
        ));
        fleet.note_operator_output("fenced_command:attempt:item-0", "partial output");
        fleet.account_operator_acts("executor", 5, true, &empty, &[]);
        assert!(
            matches!(fleet.operator_act_recovery("attempt", "executor"), OperatorActRecovery::Gone { output, .. } if output == "partial output")
        );
        fleet.hold_operator_act_result(&key, "executor", &result(&key));
        fleet.account_operator_acts("executor", 6, true, &empty, &[]);
        assert!(matches!(
            fleet.operator_act_recovery("attempt", "executor"),
            OperatorActRecovery::Finished { .. }
        ));

        fleet
            .operator_adoptions
            .lock()
            .unwrap()
            .register("evicted", "executor", true);
        let key = identities("evicted")[0].clone();
        let completion = cairn_common::executor_protocol::CellCompletion {
            executor_id: "executor".into(),
            request_id: key.0,
            attempt_id: key.1,
            owner: None,
            command_class: cairn_common::executor_protocol::CellCommandClass::classify("echo"),
            command: "echo".into(),
            priority: cairn_common::wire_vocabulary::CellPriority::AgentInteractive,
            queued_at_unix_ms: 1,
            started_at_unix_ms: Some(2),
            finished_at_unix_ms: 3,
            duration_ms: 1,
            verdict: cairn_common::executor_protocol::CellCompletionVerdict::Failed,
            failure_output_tail: Some("retained failure tail".into()),
            transcript_event_uri: None,
            resource_reservation: None,
            learned_estimate: None,
            actuals: None,
            cached: false,
            subscriber_count: 1,
            served_at_unix_ms: 3,
            result_evicted: Some(cairn_common::executor_protocol::ResultEviction {
                delta_commit: None,
                bound_bytes: 1024,
            }),
        };
        fleet.account_operator_acts("executor", 7, true, &empty, &[completion]);
        assert!(matches!(
            fleet.operator_act_recovery("evicted", "executor"),
            OperatorActRecovery::Gone { output, detail } if output == "retained failure tail" && detail.contains("completed")
        ));
        fleet
            .operator_adoptions
            .lock()
            .unwrap()
            .register("reconnect", "executor", true);
        let reconnect = identities("reconnect")[0].clone();
        fleet.account_operator_acts("executor", 8, true, &HashSet::from([reconnect]), &[]);
        assert!(matches!(
            fleet.operator_act_recovery("reconnect", "executor"),
            OperatorActRecovery::Pending
        ));
        fleet.account_operator_acts("executor", 9, true, &empty, &[]);
        assert!(matches!(
            fleet.operator_act_recovery("reconnect", "executor"),
            OperatorActRecovery::Gone { .. }
        ));
    }

    #[test]
    fn boot_result_waits_for_account_and_first_resend_cannot_erase_rerun_loss() {
        let fleet = fleet(true);
        let [first, second] = identities("attempt");
        assert_eq!(
            fleet.waiting_request_ids("executor", 1),
            vec![first.0.clone()]
        );
        assert!(fleet.waiting_request_ids("another-executor", 1).is_empty());
        fleet.hold_operator_act_result(&first, "executor", &result(&first));
        assert!(matches!(
            fleet.operator_act_recovery("attempt", "executor"),
            OperatorActRecovery::Pending
        ));
        let listed = HashSet::from([second.clone()]);
        fleet.account_operator_acts("executor", 1, true, &listed, &[]);
        assert!(matches!(
            fleet.operator_act_recovery("attempt", "executor"),
            OperatorActRecovery::Pending
        ));
        fleet.operator_machine_lost("executor", "removed by operator");
        fleet.hold_operator_act_result(&first, "executor", &result(&first));
        assert!(matches!(
            fleet.operator_act_recovery("attempt", "executor"),
            OperatorActRecovery::Gone { .. }
        ));
        fleet.hold_operator_act_result(&second, "executor", &result(&second));
        assert!(matches!(
            fleet.operator_act_recovery("attempt", "executor"),
            OperatorActRecovery::Finished { rerun: Some(_), .. }
        ));
        assert!(matches!(
            fleet.operator_act_recovery("attempt", "executor"),
            OperatorActRecovery::Finished { rerun: Some(_), .. }
        ));
        fleet.finish_operator_act("attempt");
        assert!(!fleet.owns_operator_act(&first));
        assert!(!fleet.owns_operator_act(&second));
        assert!(fleet.waiting_request_ids("executor", 1).is_empty());
    }

    /// A grant-record cleanup never waits on a wedged write past its bound:
    /// the grant budget while the runner runs, and the stopping fence from
    /// the moment it stops, even when the wait was already under way.
    #[tokio::test(start_paused = true)]
    async fn a_cleanup_wait_is_bounded_running_and_from_the_moment_the_runner_stops() {
        let fleet = Fleet::default();
        let started = tokio::time::Instant::now();
        assert_eq!(
            fleet.bounded_cleanup(std::future::pending::<()>()).await,
            None
        );
        assert_eq!(started.elapsed(), GRANT_MARK_BUDGET);

        let wait = fleet.bounded_cleanup(std::future::pending::<()>());
        tokio::pin!(wait);
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        fleet.runner_stop.begin(unix_time_ms());
        let stopped = tokio::time::Instant::now();
        assert_eq!(wait.await, None);
        assert!(stopped.elapsed() <= STOPPING_MARK_FENCE);
        // A wait that finishes is still answered after the stop.
        assert_eq!(fleet.bounded_cleanup(async { 7 }).await, Some(7));
    }

    /// A `lands` act's run on a moved tip becomes the claim's later cell, in
    /// place of the run before it, and is answered by the machine after its
    /// link closes exactly as the first run is.
    #[tokio::test(start_paused = true)]
    async fn each_later_run_of_an_act_is_owned_in_turn() {
        let fleet = Fleet::default();
        let act = cairn_common::requests::FencedCommandAct {
            executor_id: "executor".into(),
            device_id: "device".into(),
            project_id: "project".into(),
            branch: "agent/x".into(),
            commit: "a".repeat(40),
            cwd: String::new(),
            command: "make lock".into(),
            timeout_ms: 60_000,
            node: "cairn://p/p/1/1/builder".into(),
            sandbox: None,
            declaration: None,
        };
        let register = |cell: &str| {
            fleet.register_operator_act(
                &crate::operator_requests::fenced_command::OperatorAct::for_test_cell(
                    act.clone(),
                    &request_id("attempt"),
                    cell,
                ),
            );
            (request_id("attempt"), cell.to_string())
        };
        let first = register("attempt");
        fleet.operator_act_granted(&first, 1);
        fleet.hold_operator_act_result(&first, "executor", &result(&first));
        let run2 = register("attempt-run2");
        fleet.operator_act_granted(&run2, 1);
        fleet.hold_operator_act_result(&run2, "executor", &result(&run2));
        let run3 = register("attempt-run3");
        assert!(fleet.owns_operator_act(&first));
        assert!(fleet.owns_operator_act(&run3));
        assert!(!fleet.owns_operator_act(&run2));
        assert!(!fleet.owns_operator_act(&identities("attempt")[1]));
        assert_eq!(
            fleet.operator_act_state("attempt").unwrap()["cell_attempt_id"],
            "attempt-run3"
        );

        // Refused before its grant, the runner's own answer stands.
        let refused = executor_unavailable("not placed".into());
        assert_eq!(
            fleet.await_operator_act_cell(&run3, refused.clone()).await,
            refused
        );
        fleet.operator_act_granted(&run3, 1);
        let adopted = fleet.await_operator_act_cell(&run3, executor_unavailable("closed".into()));
        tokio::pin!(adopted);
        assert!(futures_util::poll!(adopted.as_mut()).is_pending());
        let outcome = result(&run3);
        fleet.hold_operator_act_result(&run3, "executor", &outcome);
        assert_eq!(adopted.await, outcome);
        fleet.finish_operator_act("attempt");
        assert!(!fleet.owns_operator_act(&run3));
    }

    #[test]
    fn removal_before_preload_is_positive_loss_without_waiting_for_a_link() {
        let fleet = Fleet::default();
        fleet.operator_machine_lost("executor", "enrollment revoked during preload");
        fleet
            .operator_adoptions
            .lock()
            .unwrap()
            .register("attempt", "executor", true);
        assert!(matches!(
            fleet.operator_act_recovery("attempt", "executor"),
            OperatorActRecovery::Gone { .. }
        ));
    }
}
