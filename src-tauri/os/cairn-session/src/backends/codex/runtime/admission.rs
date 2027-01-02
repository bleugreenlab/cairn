use super::host::{CodexRuntime, GoalTurnAdmission, IgnoredStart, ProviderTurnStart};
use super::owners::CodexReaderOwners;
use super::watchdog::OwnedCodexWatchdog;
use crate::agent_process::process::{ProcessIdentity, ProcessTurnOwner};
use std::collections::HashSet;
use std::sync::Mutex;

pub(super) fn is_deferred_goal_turn(
    deferred: &HashSet<String>,
    provider_turn_id: Option<&str>,
) -> bool {
    provider_turn_id.is_some_and(|turn_id| deferred.contains(turn_id))
}

pub(super) fn claim_deferred_goal_turn(
    deferred: &mut HashSet<String>,
    provider_turn_id: &str,
) -> bool {
    deferred.insert(provider_turn_id.to_string())
}

pub(super) fn consume_deferred_goal_terminal(
    deferred: &mut HashSet<String>,
    provider_turn_id: Option<&str>,
) -> bool {
    provider_turn_id.is_some_and(|turn_id| deferred.remove(turn_id))
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum TurnStart {
    Started,
    Skipped,
    Refused,
}

pub(super) struct TurnStarter<'a> {
    pub(super) host: &'a CodexRuntime,
    pub(super) registration: &'a ProcessIdentity,
    pub(super) owned_watchdog: &'a OwnedCodexWatchdog,
    pub(super) current_turn_id: &'a Mutex<Option<String>>,
    pub(super) run_id: &'a str,
    pub(super) ephemeral: bool,
}

impl TurnStarter<'_> {
    fn unattached(&self, turn_id: &str, reason: &str) {
        log::warn!(
            "codex_turn_unattached run={} provider_turn={turn_id} cairn_turn={:?} reason={reason}",
            self.run_id,
            self.host.process_state.get_current_turn_id(self.run_id),
        );
    }

    // WHY: a launch binds its opening turn only after it spawns this reader, so the turn may have no owner yet.
    pub(super) fn start_opening(
        &self,
        owners: &mut CodexReaderOwners,
        deferred_goal_turns: &mut HashSet<String>,
        turn_id: &str,
    ) -> TurnStart {
        let owner = owners.peek(Some(turn_id)).flatten();
        let start = owner
            .as_ref()
            .map_or(ProviderTurnStart::Opening, ProviderTurnStart::Delivered);
        self.start_for(owners, deferred_goal_turns, turn_id, start)
    }

    // WHY: a delivered turn that is already over still owes its usage, so its owner stays bound when admission ignores it.
    pub(super) fn start_delivered(
        &self,
        owners: &mut CodexReaderOwners,
        deferred_goal_turns: &mut HashSet<String>,
        turn_id: &str,
    ) -> TurnStart {
        let owner = owners.peek(Some(turn_id)).flatten();
        let start = owner
            .as_ref()
            .map_or(ProviderTurnStart::Announced, ProviderTurnStart::Delivered);
        self.start_for(owners, deferred_goal_turns, turn_id, start)
    }

    pub(super) fn start(
        &self,
        owners: &mut CodexReaderOwners,
        deferred_goal_turns: &mut HashSet<String>,
        turn_id: &str,
    ) -> TurnStart {
        self.start_for(
            owners,
            deferred_goal_turns,
            turn_id,
            ProviderTurnStart::Announced,
        )
    }

    // WHY: only this reader arms the run's leases, so a lease missing here is still missing when it arms one.
    pub(super) fn attach(
        &self,
        owners: &mut CodexReaderOwners,
        deferred_goal_turns: &mut HashSet<String>,
        turn_id: &str,
        unattached: &ProcessTurnOwner,
    ) -> TurnStart {
        if owners.seen.contains(turn_id) || !self.host.host.still_unattached(unattached) {
            return TurnStart::Skipped;
        }
        let claimed = owners.started.remove(turn_id);
        let outcome = self.start_for(
            owners,
            deferred_goal_turns,
            turn_id,
            ProviderTurnStart::Unattached(unattached),
        );
        if outcome == TurnStart::Skipped && !claimed {
            owners.started.remove(turn_id);
        }
        outcome
    }

    fn start_for(
        &self,
        owners: &mut CodexReaderOwners,
        deferred_goal_turns: &mut HashSet<String>,
        turn_id: &str,
        start: ProviderTurnStart<'_>,
    ) -> TurnStart {
        let host = self.host;
        if !owners.claim_start(turn_id) {
            return TurnStart::Skipped;
        }
        if !self.ephemeral {
            if is_deferred_goal_turn(deferred_goal_turns, Some(turn_id)) {
                return TurnStart::Skipped;
            }
            match host.host.admit_goal_turn(turn_id, self.registration, start) {
                Ok(Some(GoalTurnAdmission::Deferred {
                    predecessor_turn_id,
                    fence,
                })) => {
                    log::info!(
                        "Fencing Codex native goal turn {turn_id} {} Cairn turn {predecessor_turn_id}",
                        fence.describe()
                    );
                    claim_deferred_goal_turn(deferred_goal_turns, turn_id);
                    return TurnStart::Skipped;
                }
                Ok(Some(GoalTurnAdmission::Admitted { owner })) => {
                    owners.initial = None;
                    owners
                        .owners
                        .entry(turn_id.to_string())
                        .or_insert(Some(owner));
                }
                Ok(Some(GoalTurnAdmission::Ignored { reason })) => {
                    match reason {
                        IgnoredStart::DeliveredTurnOver => {
                            owners.start(&host.process_state, turn_id);
                        }
                        IgnoredStart::RunEnding => log::info!(
                            "codex_turn_ignored run={} provider_turn={turn_id} reason=run_ending",
                            self.run_id
                        ),
                        IgnoredStart::CairnTurnSettled => {
                            self.unattached(turn_id, "cairn_turn_settled");
                            if matches!(start, ProviderTurnStart::Opening) {
                                owners.start(&host.process_state, turn_id);
                            }
                        }
                    }
                    return TurnStart::Skipped;
                }
                Ok(None) => {}
                Err(error) => {
                    self.unattached(turn_id, "admission_refused");
                    let evidence = format!(
                        "Codex native goal turn {turn_id} could not enter Cairn's turn lifecycle: {error}"
                    );
                    log::error!("{evidence}");
                    if host
                        .process_state
                        .is_process_identity_current(self.registration)
                    {
                        host.host.error(&evidence);
                        let _ = host.host.watchdog_arm_failed(self.registration, &evidence);
                    }
                    return TurnStart::Refused;
                }
            }
        }
        if !owners.start(&host.process_state, turn_id) {
            // WHY: a run without a job turns busy only after its launch returns, so its next frame retries.
            owners.started.remove(turn_id);
            if owners.reported.insert(turn_id.to_string()) {
                self.unattached(turn_id, "process_owns_no_turn");
            }
            return TurnStart::Skipped;
        }
        let cairn_turn = owners
            .peek(Some(turn_id))
            .flatten()
            .map(|owner| owner.turn_id().to_string());
        if let Err(error) = self.owned_watchdog.arm(turn_id, cairn_turn.as_deref()) {
            self.unattached(turn_id, "watchdog_not_armed");
            let evidence = format!(
                "Codex provider turn {turn_id} was interrupted because durable watchdog ownership could not be acquired: {error}"
            );
            log::error!("{evidence} (run {})", self.run_id);
            host.host.error(&evidence);
            if let Err(terminalize_error) =
                host.host.watchdog_arm_failed(self.registration, &evidence)
            {
                log::error!(
                    "Failed to terminalize unowned Codex provider turn {turn_id} for run {}: {terminalize_error}",
                    self.run_id
                );
            }
            return TurnStart::Refused;
        }
        if let Ok(mut guard) = self.current_turn_id.lock() {
            *guard = Some(turn_id.to_string());
        }
        TurnStart::Started
    }
}
