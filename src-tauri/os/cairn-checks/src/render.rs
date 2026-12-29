use std::collections::HashMap;

use cairn_fleet::placement_state::{clock_utc, room_wait_clause};

use crate::base_attribution::BaseAttribution;
use crate::board::{check_phase_status, CheckPhaseStatus};
use crate::cache::{InfraRepairDomain, SuppressedCheck};
use crate::check_parsers::{
    extract_running_tests, format_failure_excerpt, format_failure_names, is_test_runner_command,
    ParsedCheckResult, MAX_FAILURE_NAMES, PLAN_AUDIT_FAILURE_PREFIX,
};
use crate::failure::{tail_lines, CheckFailureKind};
use crate::lane_breaker::lane_breaker_sentence;
use crate::outcome::{holds_no_verdict, CheckOutcome};
use crate::verdict::{
    verdict_evidence, verdict_evidence_with_expectation, UnverifiedReason, VerdictEvidence,
};

#[doc(hidden)]
pub fn unix_time_ms_for_checks() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Clone)]
#[doc(hidden)]
pub struct GroupWait {
    pub description: String,
    pub relief_ms: Option<u64>,
    pub unforecastable: bool,
}

impl GroupWait {
    #[doc(hidden)]
    pub fn from_occupancy(occupancy: cairn_fleet::occupancy::MachineOccupancy) -> Self {
        match occupancy {
            cairn_fleet::occupancy::MachineOccupancy::Predicted(forecast) => {
                let others = match forecast.occupant_count.saturating_sub(1) {
                    0 => String::new(),
                    1 => ", with 1 other cell running there".to_string(),
                    more => format!(", with {more} other cells running there"),
                };
                Self {
                    description: format!(
                        "parked behind {}, predicted to finish in {}{others}; holding this check's queue entry until capacity is released",
                        forecast.blocking,
                        describe_ms(forecast.relief_ms),
                    ),
                    relief_ms: Some(forecast.relief_ms),
                    unforecastable: false,
                }
            }
            cairn_fleet::occupancy::MachineOccupancy::Unforecastable => Self {
                description: "parked behind resident or external work with no measured duration; holding this check's queue entry until capacity is released".into(),
                relief_ms: None,
                unforecastable: true,
            },
            cairn_fleet::occupancy::MachineOccupancy::Idle => Self {
                description: "parked in the admission queue; holding this check's queue entry until capacity is released".into(),
                relief_ms: None,
                unforecastable: false,
            },
        }
    }
}

fn linked_check_machine(name: &str) -> String {
    format!("[{name}](cairn://executors/{name})")
}

pub fn describe_ms(value_ms: u64) -> String {
    let seconds = value_ms / 1_000;
    match (seconds / 60, seconds % 60) {
        (0, seconds) => format!("{seconds}s"),
        (minutes, 0) => format!("{minutes}m"),
        (minutes, seconds) => format!("{minutes}m{seconds}s"),
    }
}

pub fn describe_waited(value_ms: u64) -> String {
    let minutes = value_ms / 60_000;
    match (minutes / 60, minutes % 60) {
        (0, 0) => "under a minute".into(),
        (0, minutes) => format!("{minutes}m"),
        (hours, 0) => format!("{hours}h"),
        (hours, minutes) => format!("{hours}h{minutes}m"),
    }
}

pub fn decline_reason_words(
    reason: cairn_common::executor_protocol::DeclineReason,
) -> &'static str {
    use cairn_common::executor_protocol::DeclineReason;
    match reason {
        DeclineReason::Capacity => "full",
        DeclineReason::Pressure => "host pressure",
        DeclineReason::Disk => "low disk",
        DeclineReason::Constraint => "cannot run it",
        DeclineReason::Unknown => "declined",
        DeclineReason::ProjectProvisioning => "provisioning another cell for this project",
        DeclineReason::BuildVolumeAbsent => "its build volume is not mounted",
    }
}

pub fn describe_decline(decline: &cairn_fleet::placement_state::CheckDispatchDecline) -> String {
    let reason = decline_reason_words(decline.reason);
    let mut words = match decline
        .detail
        .as_deref()
        .filter(|detail| !detail.is_empty())
    {
        Some(detail) => format!("{reason}: {detail}"),
        None => reason.to_string(),
    };
    if let Some(seq) = decline.room_seq {
        words.push_str(&format!("; under its room #{seq}"));
    }
    format!("{} ({words})", decline.executor_name)
}

pub fn describe_declines(
    declines: &[cairn_fleet::placement_state::CheckDispatchDecline],
) -> Option<String> {
    (!declines.is_empty()).then(|| {
        let named: Vec<String> = declines.iter().map(describe_decline).collect();
        format!("declined by {}", named.join(", "))
    })
}

pub fn describe_queued_hold(
    declines: &[cairn_fleet::placement_state::CheckDispatchDecline],
    placement: Option<&cairn_fleet::placement_state::CheckPlacementAccount>,
    turn: Option<&String>,
) -> Option<String> {
    let candidates = match placement {
        Some(account) => Some(describe_placement_account(account, declines)),
        None => describe_declines(declines),
    };
    let held: Vec<String> = [candidates, turn.cloned()].into_iter().flatten().collect();
    (!held.is_empty()).then(|| held.join("; "))
}

fn held_off_clause(status: &cairn_fleet::placement_state::CheckCandidateStatus) -> Option<String> {
    use cairn_fleet::placement_state::CheckCandidateStatus;
    Some(match status {
        CheckCandidateStatus::LinkStale { since_unix_ms } => {
            format!("link stale since {}", clock_utc(*since_unix_ms))
        }
        CheckCandidateStatus::Away { sentence, .. } => format!("away for now: {sentence}"),
        CheckCandidateStatus::WaitsFor {
            executor_name,
            room_seq,
            first_room,
        } => match first_room {
            Some((remaining_ms, reason, until_unix_ms)) => format!(
                "its room #{room_seq} fits; waiting up to {} s more for {executor_name}, preferred for {reason}; preference ends at {}",
                remaining_ms.div_ceil(1_000),
                clock_utc(*until_unix_ms),
            ),
            None => format!(
                "its room #{room_seq} fits, but the work waits for {executor_name}, which could hold it and ranks ahead on memory"
            ),
        },
        _ => return None,
    })
}

fn pinned_clause(pin: &cairn_fleet::placement_state::PinnedPlacement) -> String {
    if pin.warmth {
        return format!(
            "preferring {}, where its working tree is warm, and released to another machine whenever {} cannot take it",
            pin.executor_name, pin.executor_name
        );
    }
    let pinned = match &pin.binding {
        Some(binding) => format!("pinned to {} ({binding})", pin.executor_name),
        None => format!("pinned to {}", pin.executor_name),
    };
    match pin.passed_over.as_slice() {
        [] => pinned,
        names => format!("{pinned}, so not offered to {}", names.join(", ")),
    }
}

pub fn describe_machine_standing(
    account: &cairn_fleet::placement_state::CheckPlacementAccount,
    executor_name: &str,
) -> Option<String> {
    use cairn_fleet::placement_state::CheckCandidateStatus;
    if let Some(pin) = account
        .pinned
        .as_ref()
        .filter(|pin| pin.passed_over.iter().any(|name| name == executor_name))
    {
        return Some(format!(
            "not offered it: the request is pinned to {}",
            pin.executor_name
        ));
    }
    let machine = account
        .machines
        .iter()
        .find(|machine| machine.executor_name == executor_name)?;
    Some(match &machine.status {
        CheckCandidateStatus::Declined(decline) => {
            format!("refused it: {}", describe_decline(decline))
        }
        CheckCandidateStatus::NotOffered(reason) => {
            format!("not offered it: {}", reason.describe())
        }
        status => room_wait_clause(status)
            .or_else(|| held_off_clause(status))
            .unwrap_or_default(),
    })
}

pub fn describe_placement_account(
    account: &cairn_fleet::placement_state::CheckPlacementAccount,
    declines: &[cairn_fleet::placement_state::CheckDispatchDecline],
) -> String {
    use cairn_fleet::placement_state::CheckCandidateStatus;
    let mut offered = Vec::new();
    let mut declined = Vec::new();
    let mut each = Vec::new();
    let mut superseded = Vec::new();
    let mut not_offered: Vec<(String, Vec<&str>)> = Vec::new();
    for machine in &account.machines {
        let name = machine.executor_name.as_str();
        let placed_name = linked_check_machine(name);
        if let Some(old) = &machine.superseded {
            superseded.push(match old.current_seq {
                Some(seq) => format!(
                    "{}, room #{seq} announced since",
                    describe_decline(&old.decline)
                ),
                None => format!("{}, from an earlier link", describe_decline(&old.decline)),
            });
        }
        let wait = room_wait_clause(&machine.status);
        match &machine.status {
            CheckCandidateStatus::Offered => {
                offered.push(format!("offered to {placed_name}, unanswered"))
            }
            CheckCandidateStatus::Declined(decline) => declined.push(decline.clone()),
            CheckCandidateStatus::OfferUndelivered { .. }
            | CheckCandidateStatus::NoRoomFits { .. }
            | CheckCandidateStatus::Fits { .. } => {
                each.push(format!("{name}: {}", wait.unwrap_or_default()))
            }
            CheckCandidateStatus::RefusedTwice { .. }
            | CheckCandidateStatus::RoomNotAnnounced { .. } => {
                each.push(format!("{name} {}", wait.unwrap_or_default()))
            }
            CheckCandidateStatus::HoldingRoom { .. } | CheckCandidateStatus::HoldLost { .. } => {
                each.push(format!("{placed_name} {}", wait.unwrap_or_default()))
            }
            CheckCandidateStatus::LinkStale { .. } | CheckCandidateStatus::WaitsFor { .. } => each
                .push(format!(
                    "{name}: {}",
                    held_off_clause(&machine.status).unwrap_or_default()
                )),
            CheckCandidateStatus::Away { .. } => each.push(format!(
                "{placed_name}: {}",
                held_off_clause(&machine.status).unwrap_or_default()
            )),
            CheckCandidateStatus::NotOffered(reason) => {
                let why = reason.describe();
                match not_offered.iter_mut().find(|(told, _)| *told == why) {
                    Some((_, names)) => names.push(name),
                    None => not_offered.push((why, vec![name])),
                }
            }
        }
    }
    let earlier: Vec<String> = declines
        .iter()
        .filter(|decline| {
            !account
                .machines
                .iter()
                .any(|machine| machine.executor_name == decline.executor_name)
        })
        .map(describe_decline)
        .collect();
    let mut clauses: Vec<String> = account.pinned.iter().map(pinned_clause).collect();
    clauses.extend(offered);
    clauses.extend(account.machines.iter().flat_map(|machine| {
        machine
            .unreadable_memory
            .iter()
            .map(|failure| format!("{}: {}", machine.executor_name, failure.describe()))
    }));
    clauses.extend(describe_declines(&declined));
    clauses.extend(each);
    clauses.extend(
        not_offered
            .into_iter()
            .map(|(why, names)| format!("not offered to {} ({why})", names.join(", "))),
    );
    if !superseded.is_empty() {
        clauses.push(format!("superseded refusals: {}", superseded.join(", ")));
    }
    if !earlier.is_empty() {
        clauses.push(format!("earlier declined by {}", earlier.join(", ")));
    }
    let header = format!(
        "placement of request {} (attempt {})",
        account.request_id, account.attempt_id
    );
    if clauses.is_empty() {
        header
    } else {
        format!("{header}: {}", clauses.join("; "))
    }
}

pub const DISPATCH_PROGRESS_INTERVAL: std::time::Duration = std::time::Duration::from_secs(2);

pub const PARKED_FORECAST_REFRESH_MS: u64 = 30_000;

#[doc(hidden)]
pub struct DispatchNarrator {
    pub wait: GroupWait,
    pub wait_read_at_unix_ms: u64,
    pub first_forecast: Option<FirstForecast>,
    pub unpredictable: bool,
    pub claimed: bool,
    pub shown: Option<CheckPhaseStatus>,
}

#[derive(Clone, Copy)]
pub struct FirstForecast {
    pub relief_ms: u64,
    pub at_unix_ms: u64,
}

impl DispatchNarrator {
    #[doc(hidden)]
    pub fn new(wait: GroupWait, now_unix_ms: u64) -> Self {
        let mut narrator = Self {
            wait: wait.clone(),
            wait_read_at_unix_ms: now_unix_ms,
            first_forecast: None,
            unpredictable: false,
            claimed: false,
            shown: None,
        };
        narrator.absorb_wait(wait, now_unix_ms);
        narrator
    }

    pub fn note_phase(&mut self, phase: &cairn_fleet::placement_state::CheckDispatchPhase) {
        match phase {
            cairn_fleet::placement_state::CheckDispatchPhase::Running { .. } => self.claimed = true,
            cairn_fleet::placement_state::CheckDispatchPhase::Placing { .. } if self.claimed => {
                self.claimed = false;
                self.first_forecast = None;
                self.unpredictable = false;
                self.wait_read_at_unix_ms = 0;
            }
            _ => {}
        }
    }

    pub fn wait_is_stale(&self, now_unix_ms: u64) -> bool {
        now_unix_ms.saturating_sub(self.wait_read_at_unix_ms) >= PARKED_FORECAST_REFRESH_MS
    }

    pub fn absorb_wait(&mut self, wait: GroupWait, now_unix_ms: u64) {
        self.unpredictable |= wait.unforecastable;
        if self.first_forecast.is_none() && !self.unpredictable {
            self.first_forecast = wait.relief_ms.map(|relief_ms| FirstForecast {
                relief_ms,
                at_unix_ms: now_unix_ms,
            });
        }
        self.wait = wait;
        self.wait_read_at_unix_ms = now_unix_ms;
    }

    pub fn next(
        &mut self,
        dispatch: &cairn_fleet::coalescing::CheckDispatch,
        now_unix_ms: u64,
    ) -> Option<CheckPhaseStatus> {
        let status = self.render(dispatch, now_unix_ms);
        if self.shown.as_ref() == Some(&status) {
            return None;
        }
        self.shown = Some(status.clone());
        Some(status)
    }

    #[doc(hidden)]
    pub fn render(
        &mut self,
        dispatch: &cairn_fleet::coalescing::CheckDispatch,
        now_unix_ms: u64,
    ) -> CheckPhaseStatus {
        use cairn_fleet::placement_state::CheckDispatchPhase;
        let joined = dispatch.joined.as_deref();
        let joined_prefix = joined
            .map(|owner| format!("joined {owner}'s run; "))
            .unwrap_or_default();
        match &dispatch.phase {
            CheckDispatchPhase::Running {
                executor_name,
                slot,
                since_unix_ms,
            } => {
                let at = clock_utc(*since_unix_ms);
                let machine = linked_check_machine(executor_name);
                let location = match slot {
                    Some(slot) => format!("{machine}, slot {slot}"),
                    None => format!("{machine}, slot pending"),
                };
                CheckPhaseStatus {
                    executor: Some(executor_name.clone()),
                    since_unix_ms: Some(*since_unix_ms),
                    ..check_phase_status(
                        Some("running"),
                        Some("running checks"),
                        Some(match joined {
                            Some(owner) => {
                                format!("joined {owner}'s run on {location} since {at}")
                            }
                            None => format!("running on {location} since {at}"),
                        }),
                    )
                }
            }
            CheckDispatchPhase::AwaitingWithdrawnRun {
                since_unix_ms,
                executor_name,
            } => {
                let machine = executor_name
                    .as_deref()
                    .map(|name| format!(" on {}", linked_check_machine(name)))
                    .unwrap_or_default();
                CheckPhaseStatus {
                    since_unix_ms: Some(*since_unix_ms),
                    ..check_phase_status(
                        Some("queued"),
                        Some("queued"),
                        Some(format!(
                            "{joined_prefix}waiting for a cancelled run of the same check to end{machine}, since {}",
                            clock_utc(*since_unix_ms)
                        )),
                    )
                }
            }
            CheckDispatchPhase::Preparing { since_unix_ms } => CheckPhaseStatus {
                since_unix_ms: Some(*since_unix_ms),
                ..check_phase_status(
                    Some("provisioning"),
                    Some("preparing"),
                    Some(format!(
                        "{joined_prefix}preparing the check's inputs since {}",
                        clock_utc(*since_unix_ms)
                    )),
                )
            },
            CheckDispatchPhase::Placing {
                since_unix_ms,
                declines,
                placement,
                turn,
            } => {
                if let Some(first) = self.first_forecast {
                    if now_unix_ms.saturating_sub(first.at_unix_ms)
                        > first.relief_ms.saturating_mul(2)
                    {
                        self.unpredictable = true;
                    }
                }
                let since = clock_utc(*since_unix_ms);
                let mut diagnostic = match (self.unpredictable, self.first_forecast) {
                    (true, Some(first)) => format!(
                        "parked since {since}; wait unpredictable (forecast {} at {}, waited {})",
                        describe_ms(first.relief_ms),
                        clock_utc(first.at_unix_ms),
                        describe_waited(now_unix_ms.saturating_sub(*since_unix_ms)),
                    ),
                    (true, None) => format!(
                        "parked since {since}; wait unpredictable: what holds the eligible machines has no measured duration"
                    ),
                    (false, _) => format!("{}; parked since {since}", self.wait.description),
                };
                let held_by = describe_queued_hold(declines, placement.as_ref(), turn.as_ref());
                if let Some(declined) = &held_by {
                    diagnostic.push_str("; ");
                    diagnostic.push_str(declined);
                }
                CheckPhaseStatus {
                    since_unix_ms: Some(*since_unix_ms),
                    held_by,
                    ..check_phase_status(
                        Some("queued"),
                        Some("queued"),
                        Some(format!("{joined_prefix}{diagnostic}")),
                    )
                }
            }
        }
    }
}

pub fn check_dispatch(
    fleet: &cairn_fleet::Fleet<()>,
    subscriber: &(String, String),
) -> Option<cairn_fleet::coalescing::CheckDispatch> {
    fleet.check_dispatch_phase(subscriber)
}

#[doc(hidden)]
pub async fn narrate_dispatch<T>(
    submission: impl std::future::Future<Output = T>,
    wait: &GroupWait,
    read_dispatch: impl Fn() -> Option<cairn_fleet::coalescing::CheckDispatch>,
    refresh_wait: impl Fn() -> GroupWait,
    show: impl Fn(CheckPhaseStatus),
) -> T {
    let mut narrator = DispatchNarrator::new(wait.clone(), unix_time_ms_for_checks());
    tokio::pin!(submission);
    let mut ticks = tokio::time::interval(DISPATCH_PROGRESS_INTERVAL);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            delivered = &mut submission => return delivered,
            _ = ticks.tick() => {
                let Some(dispatch) = read_dispatch() else {
                    continue;
                };
                let now = unix_time_ms_for_checks();
                narrator.note_phase(&dispatch.phase);
                if matches!(dispatch.phase, cairn_fleet::placement_state::CheckDispatchPhase::Placing { .. })
                    && narrator.wait_is_stale(now)
                {
                    narrator.absorb_wait(refresh_wait(), now);
                }
                if let Some(status) = narrator.next(&dispatch, now) {
                    show(status);
                }
            }
        }
    }
}

pub const SUPPRESSION_MACHINE_DIAGNOSTIC_CHARS: usize = 800;

pub fn suppressed_check_message(suppressed: &SuppressedCheck) -> String {
    let streak = suppressed.streak();
    match suppressed.domain {
        InfraRepairDomain::Head => {
            let head = format!(
                "Stopped after {streak} infrastructure failures on this commit; re-runs automatically on the next commit."
            );
            let last = suppressed.evidence().output_tail.trim();
            if last.is_empty() {
                head
            } else {
                format!("{head}\n\nLast diagnostic:\n{last}")
            }
        }
        InfraRepairDomain::HeadOnPlatform => {
            let platforms = suppressed
                .scopes
                .iter()
                .map(|scope| scope.platform.as_deref().unwrap_or("an unnamed platform"))
                .collect::<Vec<_>>()
                .join(", ");
            let mut message = format!(
                "Stopped after {streak} infrastructure failures on this commit on every platform this check counts ({platforms}); re-runs automatically on the next commit."
            );
            for scope in &suppressed.scopes {
                let last = scope.entry.output_tail.trim();
                if last.is_empty() {
                    continue;
                }
                let platform = scope.platform.as_deref().unwrap_or("an unnamed platform");
                message.push_str(&format!(
                    "\n\nLast diagnostic on {platform}:\n{}",
                    tail_lines(last, SUPPRESSION_MACHINE_DIAGNOSTIC_CHARS)
                ));
            }
            message
        }
        InfraRepairDomain::Environment => {
            let machines = suppressed
                .scopes
                .iter()
                .map(|scope| scope.executor_id.as_deref().unwrap_or("an unnamed machine"))
                .collect::<Vec<_>>()
                .join(", ");
            let mut message = format!(
                "Stopped after {streak} infrastructure failures on every machine that can run this check ({machines}); a new commit will not re-run it. \
                 Repair a machine and restart its executor so its measured facts change, or declare the repair with `write cairn://executors/<name> {{repaired: true}}`."
            );
            for scope in &suppressed.scopes {
                let last = scope.entry.output_tail.trim();
                if last.is_empty() {
                    continue;
                }
                let machine = scope.executor_id.as_deref().unwrap_or("an unnamed machine");
                message.push_str(&format!(
                    "\n\nLast diagnostic on {machine}:\n{}",
                    tail_lines(last, SUPPRESSION_MACHINE_DIAGNOSTIC_CHARS)
                ));
            }
            message
        }
        InfraRepairDomain::Fleet => {
            let lifts = if suppressed.fleet_blind.is_empty() {
                "It runs again when the set of machines matching its requirements changes."
                    .to_string()
            } else {
                format!(
                    "Cairn could not read the current load of {}, so it runs again as soon as their telemetry is fresh, or when the set of machines matching its requirements changes.",
                    suppressed.fleet_blind.join(", ")
                )
            };
            let head = format!(
                "Stopped after this check died on {streak} separate commits against the fleet it can reach (retries of one commit count once); a new commit will not re-run it. {lifts}"
            );
            let last = suppressed.evidence().output_tail.trim();
            if last.is_empty() {
                head
            } else {
                format!("{head}\n\nLast diagnostic:\n{last}")
            }
        }
        InfraRepairDomain::Lane => {
            let entry = suppressed.evidence();
            let head = format!(
                "Not run: {}. Re-running it cannot produce a verdict, so review waves hold it; run it by hand with `cairn check run {}` to re-test it now.",
                lane_breaker_sentence(suppressed),
                entry.check_name
            );
            let last = entry.output_tail.trim();
            if last.is_empty() {
                head
            } else {
                format!("{head}\n\nLast diagnostic:\n{last}")
            }
        }
    }
}

pub fn format_check_summary(
    results: &[CheckOutcome],
    attributions: &HashMap<String, BaseAttribution>,
    citations: &HashMap<String, String>,
) -> String {
    let header = results
        .iter()
        .map(|o| {
            let mark = if holds_no_verdict(o) {
                '\u{26a0}'
            } else if !o.passed {
                '\u{2717}'
            } else if matches!(
                verdict_evidence(o.passed, o.parsed.as_ref()),
                VerdictEvidence::Unverified(
                    UnverifiedReason::Declared(_)
                        | UnverifiedReason::IncompleteLint
                        | UnverifiedReason::IncompleteEnumeration
                )
            ) {
                '\u{26a0}'
            } else {
                '\u{2713}'
            };
            let citation = o
                .recorded
                .as_ref()
                .and_then(|recorded| citations.get(&recorded.id))
                .map(|citation| format!(" {citation}"))
                .unwrap_or_default();
            match summary_annotation(o) {
                Some(ann) => format!("{mark} {} ({ann}){citation}", o.name),
                None => format!("{mark} {}{citation}", o.name),
            }
        })
        .collect::<Vec<_>>()
        .join(" \u{b7} ");

    let mut out = header;
    for o in results.iter().filter(|o| !o.passed && !holds_no_verdict(o)) {
        if let Some(detail) = format_check_detail(o, attributions.get(&o.name)) {
            out.push_str("\n\n");
            out.push_str(&detail);
        }
    }
    out
}

pub fn run_evidence(
    command: &str,
    passed: bool,
    parsed: Option<&ParsedCheckResult>,
) -> VerdictEvidence {
    verdict_evidence_with_expectation(
        passed,
        parsed.map(ParsedCheckResult::verdict_facts).as_ref(),
        Some(is_test_runner_command(command)),
    )
}

pub fn board_entry(command: &str, outcome: &CheckOutcome) -> (&'static str, Option<String>) {
    let evidence = run_evidence(command, outcome.passed, outcome.parsed.as_ref());
    let annotation = match &evidence {
        VerdictEvidence::Unverified(_) => Some(evidence.words()),
        _ => summary_annotation(outcome),
    };
    (evidence.state().as_str(), annotation)
}

pub fn summary_annotation(o: &CheckOutcome) -> Option<String> {
    if let Some(streak) = o.suppressed_after {
        return Some(format!(
            "not run \u{2014} suppressed after {streak} infrastructure failures"
        ));
    }
    let test_parse = o.parsed.as_ref().filter(|p| p.is_test_runner());
    let mut parts: Vec<String> = Vec::new();
    let declared = o.parsed.as_ref().and_then(|p| p.unverified.as_deref());
    if let (true, Some(reason)) = (o.passed, declared) {
        parts.push(format!("unverified \u{2014} {reason}"));
    } else if let incomplete
    @ VerdictEvidence::Unverified(UnverifiedReason::IncompleteEnumeration) =
        verdict_evidence(o.passed, o.parsed.as_ref())
    {
        parts.push(incomplete.words());
    } else if o.passed {
        match test_parse {
            Some(p) if p.is_fast_tier() && p.tests_run() > 0 => parts.extend(p.fast_tier_label()),
            Some(p) if p.tests_run() == 0 && p.skipped > 0 => {
                parts.push(format!("no tests ran, {} skipped", p.skipped))
            }
            Some(p) if p.tests_run() == 0 => parts.push("no tests matched the change".to_string()),
            Some(p) if p.skipped > 0 => {
                parts.push(format!("{} tests, {} skipped", p.tests_run(), p.skipped))
            }
            Some(p) => parts.push(format!("{} tests", p.tests_run())),
            None if o.parsed.as_ref().is_some_and(|p| p.is_incomplete_lint()) => {
                parts.push("unverified \u{2014} the lint did not run to completion".to_string())
            }
            None if !o.cached && o.duration_ms > 0 => {
                parts.push(format_check_duration(o.duration_ms))
            }
            None => {}
        }
    } else if let Some(kind) = o.failure_kind {
        if kind == CheckFailureKind::UnknownExecutorName && !o.output_tail.is_empty() {
            parts.push(o.output_tail.clone());
        } else if kind == CheckFailureKind::Cancelled {
            parts.push(
                o.not_recorded
                    .clone()
                    .unwrap_or_else(|| kind.describe(o.duration_ms)),
            );
        } else if kind == CheckFailureKind::RunnerError {
            let passed = o.parsed.as_ref().map(|parsed| parsed.passed).unwrap_or(0);
            if passed == 0 {
                parts.push("test runner failed before reporting tests".to_string());
            } else {
                parts.push(format!(
                    "test runner failed after {passed} tests passed with no assertion failures"
                ));
            }
        } else {
            parts.push(kind.describe(o.duration_ms));
        }
    } else {
        match test_parse {
            Some(p) => {
                let exit = o
                    .exit_code
                    .map(|c| format!(", exit {c}"))
                    .unwrap_or_default();
                let mut segments = Vec::new();
                let audit = p.plan_audit_gating();
                if audit > 0 {
                    segments.push(format!("plan audit: {audit} gating"));
                    if p.failed == 0 {
                        segments.push(format!("all {} passed", p.tests_run()));
                    }
                }
                if p.failed > 0 || (p.suite_failures == 0 && p.undeclared_skips == 0 && audit == 0)
                {
                    segments.push(format!("{} of {} failed", p.failed, p.tests_run()));
                }
                if p.undeclared_skips > 0 {
                    let noun = if p.undeclared_skips == 1 {
                        "skip"
                    } else {
                        "skips"
                    };
                    segments.push(format!("{} undeclared {noun}", p.undeclared_skips));
                }
                if p.suite_failures > 0 {
                    let noun = if p.suite_failures == 1 {
                        "suite"
                    } else {
                        "suites"
                    };
                    segments.push(format!("{} {noun} failed to load", p.suite_failures));
                }
                parts.push(format!("{}{exit}", segments.join(", ")));
                parts.extend(p.fast_tier_label());
            }
            None => match o.exit_code {
                Some(code) => parts.push(format!("exit {code}")),
                None => parts.push("failed to run".to_string()),
            },
        }
    }
    if let Some(notice) = o
        .parsed
        .as_ref()
        .and_then(ParsedCheckResult::transfer_notice)
    {
        parts.push(notice.to_string());
    }
    if o.cached {
        parts.push("cached".to_string());
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(", "))
    }
}

pub fn format_check_duration(ms: i64) -> String {
    if ms >= 1000 {
        format!("{:.1}s", ms as f64 / 1000.0)
    } else {
        format!("{ms}ms")
    }
}

pub fn timeout_running_names(o: &CheckOutcome) -> Option<String> {
    if o.failure_kind != Some(CheckFailureKind::TimedOut) {
        return None;
    }
    let running = extract_running_tests(&o.output_tail);
    if running.is_empty() {
        return None;
    }
    let shown: Vec<&str> = running
        .iter()
        .take(MAX_FAILURE_NAMES)
        .map(String::as_str)
        .collect();
    let more = running.len().saturating_sub(shown.len());
    let listed = if more > 0 {
        format!("{}, +{more} more", shown.join(", "))
    } else {
        shown.join(", ")
    };
    Some(format!("{} still running at kill: {listed}", running.len()))
}

pub fn format_check_detail(
    o: &CheckOutcome,
    attribution: Option<&BaseAttribution>,
) -> Option<String> {
    let names = timeout_running_names(o)
        .or_else(|| attribution.and_then(|attribution| attributed_failures(o, attribution)))
        .or_else(|| o.parsed.as_ref().and_then(format_failure_names));
    let excerpt = format_failure_excerpt(o.parsed.as_ref(), &o.output_tail);
    let head = match names {
        Some(n) => format!("\u{2717} {} \u{2014} {n}", o.name),
        None if excerpt.trim().is_empty() => return None,
        None => format!("\u{2717} {}:", o.name),
    };
    let mut block = head;
    if !excerpt.trim().is_empty() {
        block.push_str("\n```\n");
        block.push_str(excerpt.trim_end());
        block.push_str("\n```");
    }
    Some(block)
}

pub fn attributed_failures(o: &CheckOutcome, attribution: &BaseAttribution) -> Option<String> {
    let parsed = o.parsed.as_ref()?;
    let names: Vec<String> = parsed.failures.iter().map(|f| f.name.clone()).collect();
    let tally = failed_annotation(
        None,
        Some(o.duration_ms),
        Some(parsed.passed),
        Some(parsed.failed),
        Some(parsed.suite_failures),
        &names,
    )?;
    let mut out = format!("{tally}; {}", attribution.headline());
    for line in attribution.line_texts() {
        out.push_str("\n    ");
        out.push_str(&line);
    }
    Some(out)
}

pub fn failed_annotation(
    failure_kind: Option<CheckFailureKind>,
    duration_ms: Option<i64>,
    passed: Option<usize>,
    failed: Option<usize>,
    suite_failures: Option<usize>,
    names: &[String],
) -> Option<String> {
    if let Some(kind) = failure_kind {
        let mut s = if kind == CheckFailureKind::RunnerError {
            match passed.unwrap_or(0) {
                0 => "test runner failed before reporting tests".to_string(),
                passed => format!(
                    "test runner failed after {passed} tests passed with no assertion failures"
                ),
            }
        } else {
            kind.describe(duration_ms.unwrap_or(0))
        };
        if kind == CheckFailureKind::TimedOut && !names.is_empty() {
            s.push_str(&format!(
                "; still running: {}",
                join_capped(names, MAX_FAILURE_NAMES)
            ));
        }
        return Some(s);
    }
    let (Some(failed), Some(passed)) = (failed, passed) else {
        return None;
    };
    let suites = suite_failures.unwrap_or(0);
    let mut segments = Vec::new();
    let audit = names
        .iter()
        .filter(|name| name.starts_with(PLAN_AUDIT_FAILURE_PREFIX))
        .count();
    if failed == 0 && passed == 0 && suites == 0 && audit == 0 {
        return Some("check failed before reporting test failures — unverified".to_string());
    }
    if audit > 0 {
        segments.push(format!("plan audit: {audit} gating"));
        if failed == 0 && suites == 0 {
            segments.push(format!("all {passed} passed"));
        }
    }
    if failed > 0 {
        segments.push(format!("{failed} of {} failed", failed + passed));
    }
    if suites > 0 {
        let noun = if suites == 1 { "suite" } else { "suites" };
        segments.push(format!("{suites} {noun} failed to load"));
    }
    Some(segments.join(", "))
}

pub fn join_capped(names: &[String], max: usize) -> String {
    let shown: Vec<&str> = names.iter().take(max).map(String::as_str).collect();
    let more = names.len().saturating_sub(shown.len());
    if more > 0 {
        format!("{}, +{more} more", shown.join(", "))
    } else {
        shown.join(", ")
    }
}
