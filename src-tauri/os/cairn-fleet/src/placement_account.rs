use crate::placement_state::{clock_utc, room_wait_clause};

pub fn linked_check_machine(name: &str) -> String {
    format!("[{name}](cairn://executors/{name})")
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

pub fn describe_decline(decline: &crate::placement_state::CheckDispatchDecline) -> String {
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
    declines: &[crate::placement_state::CheckDispatchDecline],
) -> Option<String> {
    (!declines.is_empty()).then(|| {
        let named: Vec<String> = declines.iter().map(describe_decline).collect();
        format!("declined by {}", named.join(", "))
    })
}

pub fn describe_queued_hold(
    declines: &[crate::placement_state::CheckDispatchDecline],
    placement: Option<&crate::placement_state::CheckPlacementAccount>,
    turn: Option<&String>,
) -> Option<String> {
    let candidates = match placement {
        Some(account) => Some(describe_placement_account(account, declines)),
        None => describe_declines(declines),
    };
    let held: Vec<String> = [candidates, turn.cloned()].into_iter().flatten().collect();
    (!held.is_empty()).then(|| held.join("; "))
}

fn held_off_clause(status: &crate::placement_state::CheckCandidateStatus) -> Option<String> {
    use crate::placement_state::CheckCandidateStatus;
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

fn pinned_clause(pin: &crate::placement_state::PinnedPlacement) -> String {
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
    account: &crate::placement_state::CheckPlacementAccount,
    executor_name: &str,
) -> Option<String> {
    use crate::placement_state::CheckCandidateStatus;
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
    account: &crate::placement_state::CheckPlacementAccount,
    declines: &[crate::placement_state::CheckDispatchDecline],
) -> String {
    use crate::placement_state::CheckCandidateStatus;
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
