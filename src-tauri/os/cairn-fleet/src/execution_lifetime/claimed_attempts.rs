use super::{residency_core_failure, residency_queue_entry_id};
use crate::connection::link_silence_ms;
use crate::placement_record::executor_unavailable;
use crate::runtime::FleetRuntime;
use crate::{compact_duration, queue, unix_time_ms, RequestIdentity};
use cairn_common::executor_protocol::{
    CellOutcome, CellUnavailableReason, ClaimedAttemptAccount, FleetSnapshot,
    MaterializationReadFailureKind, MaterializationReadResult, ResidencyFailureKind,
    EXECUTOR_LINK_STALL_REMEDIATION_MS, RESIDENCY_ACQUIRE_ATTEMPT_ID,
};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

// WHY: Account silence outlasts link remediation; live attempts have no elapsed-work deadline.
pub const CLAIMED_ATTEMPT_SILENCE_BOUND_MS: u64 = 4 * EXECUTOR_LINK_STALL_REMEDIATION_MS;

pub const CLAIMED_ATTEMPT_POLL_MS: u64 = 5_000;

#[derive(Clone, Debug)]
pub struct ClaimedAttemptSilenceBound(pub Arc<AtomicU64>);

impl Default for ClaimedAttemptSilenceBound {
    fn default() -> Self {
        Self(Arc::new(AtomicU64::new(CLAIMED_ATTEMPT_SILENCE_BOUND_MS)))
    }
}

impl ClaimedAttemptSilenceBound {
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

pub enum ClaimedWait {
    Answered(Box<CellOutcome>),
    ChannelClosed,
    Silent(ClaimedAttemptSilence),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClaimedAttemptWatch {
    pub last_progress_unix_ms: u64,
    pub last_progress: Option<ClaimedAttemptAccount>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClaimedAttemptSilence {
    pub quiet_ms: u64,
    pub last_progress: Option<ClaimedAttemptAccount>,
    pub final_account: ClaimedAttemptAccount,
}

impl ClaimedAttemptWatch {
    pub fn granted_at(granted_at_unix_ms: u64) -> Self {
        Self {
            last_progress_unix_ms: granted_at_unix_ms,
            last_progress: None,
        }
    }

    pub fn observe(
        &mut self,
        account: ClaimedAttemptAccount,
        now_unix_ms: u64,
        bound_ms: u64,
    ) -> Option<ClaimedAttemptSilence> {
        if account.is_progress() {
            self.last_progress_unix_ms = self.last_progress_unix_ms.max(now_unix_ms);
            self.last_progress = Some(account);
            return None;
        }
        let quiet_ms = now_unix_ms.saturating_sub(self.last_progress_unix_ms);
        (quiet_ms >= bound_ms).then_some(ClaimedAttemptSilence {
            quiet_ms,
            last_progress: self.last_progress,
            final_account: account,
        })
    }
}

impl ClaimedAttemptSilence {
    pub fn outcome(&self, key: &RequestIdentity, executor_name: String) -> CellOutcome {
        let last = match self.last_progress {
            Some(account) => format!(
                "the last time it accounted for the attempt, it {}",
                account.describe()
            ),
            None => "it never listed the attempt after the grant".to_string(),
        };
        let quiet = compact_duration(self.quiet_ms);
        let diagnostic = if self.final_account == ClaimedAttemptAccount::ClaimBindingMissing {
            format!(
                "The runner could not verify request {} attempt {} on {executor_name}: when it stopped waiting after {quiet} without confirmed progress, the queue no longer held a claim for the attempt. This does not establish whether the machine was connected; whether the commands ran is unknown",
                key.0, key.1,
            )
        } else {
            format!(
                "{executor_name} gave no account of request {} attempt {} for {quiet}: when the runner stopped waiting, the machine {}, and {last}. The runner waits on a claimed attempt for as long as its machine accounts for it, so this ended on that silence rather than on elapsed time; the attempt was cancelled and whether its commands ran is unknown",
                key.0,
                key.1,
                self.final_account.describe(),
            )
        };
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::ClaimedAttemptSilent {
                executor_name,
                quiet_ms: self.quiet_ms,
                last_progress: self.last_progress,
                final_account: self.final_account,
            },
            diagnostic,
        }
    }
}

// WHY: The executor writes a result ahead of any snapshot that drops the attempt from
// its grants, so a listed completion with no result here is a lost result, not
// progress.
pub fn account_of_claimed_attempt(
    snapshot: &FleetSnapshot,
    link_silent: bool,
    key: &RequestIdentity,
) -> ClaimedAttemptAccount {
    if link_silent {
        return ClaimedAttemptAccount::LinkSilent;
    }
    let names = |request_id: &str, attempt_id: &str| request_id == key.0 && attempt_id == key.1;
    if snapshot
        .executing_requests
        .iter()
        .any(|request| names(&request.request_id, &request.attempt_id))
    {
        ClaimedAttemptAccount::Executing
    } else if snapshot
        .queued_requests
        .iter()
        .any(|request| names(&request.request_id, &request.attempt_id))
    {
        ClaimedAttemptAccount::Queued
    } else if snapshot
        .granted_attempts
        .iter()
        .any(|attempt| names(&attempt.request_id, &attempt.attempt_id))
    {
        ClaimedAttemptAccount::Held
    } else if snapshot
        .recent_completions
        .iter()
        .any(|completion| names(&completion.request_id, &completion.attempt_id))
    {
        ClaimedAttemptAccount::CompletedWithoutResult
    } else {
        ClaimedAttemptAccount::NotListed
    }
}

pub type HeldExecutions = (u64, HashMap<RequestIdentity, queue::HeldClaim>);

pub struct WitnessedAccount<'a> {
    pub executor_id: &'a str,
    pub generation: u64,
    pub witnessed: &'a HashSet<RequestIdentity>,
    pub snapshot: &'a FleetSnapshot,
}

impl<H> FleetRuntime<H> {
    pub fn claimed_attempt_account(
        &self,
        key: &RequestIdentity,
        now_unix_ms: u64,
    ) -> Option<ClaimedAttemptAccount> {
        let binding = self
            .queue
            .with_entry_by_identity(key, |entry| match &entry.state {
                queue::EntryState::Claimed {
                    executor_id,
                    generation,
                    ..
                } => Some((executor_id.clone(), *generation)),
                _ => None,
            })?;
        let Some((executor_id, generation)) = binding else {
            return Some(ClaimedAttemptAccount::ClaimBindingMissing);
        };
        let connections = self.connections.lock();
        let Some(entry) = connections
            .get(&executor_id)
            .filter(|entry| entry.generation == generation)
        else {
            return Some(ClaimedAttemptAccount::LinkDown);
        };
        Some(account_of_claimed_attempt(
            &entry.snapshot,
            link_silence_ms(entry, now_unix_ms).is_some(),
            key,
        ))
    }

    pub fn reconcile_witnessed_attempts<P>(
        &self,
        account: WitnessedAccount<'_>,
        before_settle: impl FnOnce() -> P,
        witnessed_absence: impl Fn(&RequestIdentity),
        settle_purpose: impl FnOnce(P, &HashSet<RequestIdentity>),
    ) {
        let WitnessedAccount {
            executor_id,
            generation,
            witnessed,
            snapshot,
        } = account;
        let absent: HashSet<RequestIdentity> = witnessed
            .iter()
            .filter(|key| {
                !snapshot
                    .granted_attempts
                    .iter()
                    .any(|a| (&a.request_id, &a.attempt_id) == (&key.0, &key.1))
                    && !snapshot
                        .executing_requests
                        .iter()
                        .any(|a| (&a.request_id, &a.attempt_id) == (&key.0, &key.1))
                    && !snapshot
                        .queued_requests
                        .iter()
                        .any(|a| (&a.request_id, &a.attempt_id) == (&key.0, &key.1))
                    && !snapshot
                        .recent_completions
                        .iter()
                        .any(|a| (&a.request_id, &a.attempt_id) == (&key.0, &key.1))
            })
            .cloned()
            .collect();
        if absent.is_empty() {
            return;
        }
        let purpose_context = before_settle();
        for key in &absent {
            witnessed_absence(key);
            self.shared_attempt_ended(key, executor_id, generation);
            self.queue.settle(
                key,
                Some((executor_id, generation)),
                queue::TerminalState::Completed,
                executor_unavailable(format!(
                    "executor {executor_id} no longer lists witnessed request {} attempt {} at generation {generation}; no result is coming",
                    key.0, key.1
                )),
                unix_time_ms(),
            );
        }
        settle_purpose(purpose_context, &absent);
        if let Some(entry) = self
            .connections
            .lock()
            .get_mut(executor_id)
            .filter(|entry| entry.generation == generation)
        {
            entry.witnessed_grants.retain(|key| !absent.contains(key));
        }
    }

    pub fn reconcile_held_executions(
        &self,
        executor_id: &str,
        generation: u64,
        snapshot: &FleetSnapshot,
    ) {
        let held = {
            let mut carried = self.unreconciled_executions.lock().unwrap();
            match carried.get(executor_id) {
                Some((held_generation, _)) if *held_generation == generation => {
                    carried.remove(executor_id).map(|(_, keys)| keys)
                }
                _ => None,
            }
        };
        let Some(held) = held else { return };
        let identify =
            |request_id: &String, attempt_id: &String| (request_id.clone(), attempt_id.clone());
        let accounted: HashSet<RequestIdentity> = snapshot
            .granted_attempts
            .iter()
            .map(|attempt| identify(&attempt.request_id, &attempt.attempt_id))
            .chain(
                snapshot
                    .executing_requests
                    .iter()
                    .map(|request| identify(&request.request_id, &request.attempt_id)),
            )
            .chain(
                snapshot
                    .queued_requests
                    .iter()
                    .map(|request| identify(&request.request_id, &request.attempt_id)),
            )
            .chain(
                snapshot
                    .recent_completions
                    .iter()
                    .map(|completion| identify(&completion.request_id, &completion.attempt_id)),
            )
            .chain(
                snapshot
                    .in_flight_residency_operations
                    .keys()
                    .map(|request_id| {
                        (request_id.clone(), RESIDENCY_ACQUIRE_ATTEMPT_ID.to_owned())
                    }),
            )
            .chain(
                snapshot
                    .cells
                    .iter()
                    .filter_map(|cell| cell.residency.as_ref())
                    .map(|residency| {
                        (
                            residency_queue_entry_id(&residency.holder),
                            RESIDENCY_ACQUIRE_ATTEMPT_ID.to_owned(),
                        )
                    }),
            )
            .collect();
        let now = unix_time_ms();
        for (key, claim) in held.iter().filter(|(key, _)| !accounted.contains(*key)) {
            let settled = self.queue.settle(
                key,
                Some((executor_id, generation)),
                queue::TerminalState::Completed,
                executor_unavailable(format!(
                    "executor {executor_id}: reattached at generation {generation} without request {} attempt {}, \
                     which it claimed {}s earlier and was running at generation {}: it is no longer \
                     running or queued on that machine, so no result is coming",
                    key.0,
                    key.1,
                    now.saturating_sub(claim.claimed_at_unix_ms) / 1000,
                    claim.lost_generation,
                )),
                now,
            );
            if settled {
                self.shared_attempt_ended(key, executor_id, generation);
                log::warn!(
                    "executor_id={executor_id} reattached at generation {generation} without request {} attempt {} (running at generation {})",
                    key.0,
                    key.1,
                    claim.lost_generation,
                );
            }
        }
    }
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub fn abandon_held_executions(self: &Arc<Self>, executor_id: &str, diagnostic: &str) {
        self.unreconciled_executions
            .lock()
            .unwrap()
            .remove(executor_id);
        self.queue
            .fail_claims_for(executor_id, diagnostic, unix_time_ms());
        self.settle_purpose_debts_for_lost_machine(executor_id, diagnostic);
    }
}

impl<H> FleetRuntime<H> {
    pub fn hold_executions_across_link_gap(
        &self,
        executor_id: &str,
        held_claims: Vec<RequestIdentity>,
    ) -> usize {
        self.fail_link_calls_for_executor(
            executor_id,
            "executor connection closed before answering this call",
        );
        let held = held_claims.len();
        if held > 0 {
            log::info!(
                "holding {held} claimed execution(s) for executor_id={executor_id} across a link gap"
            );
        }
        held
    }

    pub fn rebind_held_executions(
        &self,
        executor_id: &str,
        generation: u64,
    ) -> HashMap<RequestIdentity, queue::HeldClaim> {
        let rebound = self.queue.rebind(executor_id, generation);
        {
            let accesses = self.accepted_scratch_accesses.lock().unwrap();
            for key in rebound.keys() {
                if let Some(access) = accesses.get(key) {
                    access.rebind(executor_id, generation);
                }
            }
        }
        for pending in self.pending_residency.lock().unwrap().values_mut() {
            if pending.executor_id == executor_id && pending.granted_entry_id.as_deref().is_some_and(|entry_id|
                matches!(self.queue.state_of(entry_id), Some(queue::EntryState::Claimed { generation: bound, .. }) if bound == generation)) {
                pending.generation = generation;
            }
        }
        rebound
    }

    pub fn fail_calls_for_executor(&self, executor_id: &str, diagnostic: &str) {
        self.fail_residency_calls(executor_id, diagnostic, false);
    }

    pub fn fail_link_calls_for_executor(&self, executor_id: &str, diagnostic: &str) {
        self.fail_residency_calls(executor_id, diagnostic, true);
    }

    pub fn fail_residency_calls(&self, executor_id: &str, diagnostic: &str, preserve_grants: bool) {
        let mut lifetime = self.pending_residency.lock().unwrap();
        let correlations: Vec<_> = lifetime
            .iter()
            .filter(|(_, entry)| {
                entry.executor_id == executor_id
                    && !(preserve_grants
                        && entry.granted_entry_id.as_deref().is_some_and(|entry_id| {
                            matches!(
                                self.queue.state_of(entry_id),
                                Some(queue::EntryState::Claimed { .. })
                            )
                        }))
            })
            .map(|(correlation, _)| correlation.clone())
            .collect();
        for correlation in correlations {
            if let Some(entry) = lifetime.remove(&correlation) {
                let _ = entry.waiter.send(residency_core_failure(
                    ResidencyFailureKind::Admission,
                    diagnostic.to_string(),
                    None,
                ));
            }
        }
        drop(lifetime);
        let mut reads = self.pending_materialization_reads.lock().unwrap();
        let correlations: Vec<_> = reads
            .iter()
            .filter(|(_, entry)| entry.executor_id == executor_id)
            .map(|(correlation, _)| correlation.clone())
            .collect();
        for correlation in correlations {
            if let Some(entry) = reads.remove(&correlation) {
                let _ = entry.waiter.send(MaterializationReadResult::Failed {
                    kind: MaterializationReadFailureKind::MaterializationUnavailable,
                    diagnostic: diagnostic.to_string(),
                });
            }
        }
    }
}
