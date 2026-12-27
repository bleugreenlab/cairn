use cairn_workflow_types::{RunStatus, TurnState};

pub const OUTCOME_ONLY: &str = "apply_turn_outcome only accepts Complete, Failed, or Cancelled";
pub const ALREADY_TERMINAL: &str = "turn already terminal";
pub const TRANSITION_NOT_ALLOWED: &str = "transition not allowed";
pub const NOT_PENDING: &str = "can only start a pending turn";
pub const RUN_SETTLED: &str = "run already settled";
pub const RUN_UNREADABLE: &str = "run status is unreadable";
pub const NOT_RUNNING_YIELD: &str = "can only yield a running turn";
pub const NOT_RUNNING_INTERRUPT: &str = "can only interrupt a running turn";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settle {
    Apply,
    AlreadyThere,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateRefusal {
    ActiveTurn,
    HasSuccessor,
    PredecessorLive,
}

pub fn start(from: &TurnState, run: Option<&RunStatus>) -> Result<(), &'static str> {
    if *from != TurnState::Pending {
        return Err(NOT_PENDING);
    }
    if run.is_some_and(RunStatus::is_terminal) {
        return Err(RUN_SETTLED);
    }
    Ok(())
}

pub fn start_on(from: &TurnState, run_status: Option<&str>) -> Result<(), &'static str> {
    let run = run_status
        .map(str::parse::<RunStatus>)
        .transpose()
        .map_err(|_| RUN_UNREADABLE)?;
    start(from, run.as_ref())
}

pub fn outcome_accepted(to: &TurnState) -> bool {
    matches!(
        to,
        TurnState::Complete | TurnState::Failed | TurnState::Cancelled
    )
}

pub fn outcome(from: &TurnState, to: &TurnState) -> Result<Settle, &'static str> {
    if !outcome_accepted(to) {
        return Err(OUTCOME_ONLY);
    }
    if from == to {
        return Ok(Settle::AlreadyThere);
    }
    if from.is_terminal() && !matches!((from, to), (TurnState::Yielded, TurnState::Cancelled)) {
        return Err(ALREADY_TERMINAL);
    }
    match (from, to) {
        (TurnState::Running, _)
        | (TurnState::Pending, TurnState::Failed | TurnState::Cancelled)
        | (TurnState::Yielded, TurnState::Cancelled) => Ok(Settle::Apply),
        _ => Err(TRANSITION_NOT_ALLOWED),
    }
}

pub fn yield_from(from: &TurnState) -> Result<(), &'static str> {
    if *from != TurnState::Running {
        return Err(NOT_RUNNING_YIELD);
    }
    Ok(())
}

pub fn interrupt(from: &TurnState) -> Result<Settle, &'static str> {
    if *from == TurnState::Interrupted {
        return Ok(Settle::AlreadyThere);
    }
    if from.is_terminal() {
        return Err(ALREADY_TERMINAL);
    }
    if *from != TurnState::Running {
        return Err(NOT_RUNNING_INTERRUPT);
    }
    Ok(Settle::Apply)
}

pub fn successor_of(predecessor: &TurnState) -> Result<(), CreateRefusal> {
    if !predecessor.is_terminal() {
        return Err(CreateRefusal::PredecessorLive);
    }
    Ok(())
}

pub fn create(
    active_turns_for_job: usize,
    predecessor_successors: Option<usize>,
) -> Result<(), CreateRefusal> {
    if active_turns_for_job > 0 {
        return Err(CreateRefusal::ActiveTurn);
    }
    if predecessor_successors.is_some_and(|count| count > 0) {
        return Err(CreateRefusal::HasSuccessor);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_turn_starts_only_from_pending_on_an_unsettled_run() {
        assert_eq!(
            start(&TurnState::Pending, Some(&RunStatus::Starting)),
            Ok(())
        );
        assert_eq!(start(&TurnState::Pending, Some(&RunStatus::Live)), Ok(()));
        assert_eq!(start(&TurnState::Pending, None), Ok(()));
        for settled in [RunStatus::Exited, RunStatus::Crashed] {
            assert_eq!(start(&TurnState::Pending, Some(&settled)), Err(RUN_SETTLED));
        }
        assert_eq!(
            start(&TurnState::Running, Some(&RunStatus::Live)),
            Err(NOT_PENDING)
        );
        assert_eq!(start_on(&TurnState::Pending, Some("live")), Ok(()));
        assert_eq!(
            start_on(&TurnState::Pending, Some("exited")),
            Err(RUN_SETTLED)
        );
        assert_eq!(
            start_on(&TurnState::Pending, Some("bogus")),
            Err(RUN_UNREADABLE)
        );
    }

    #[test]
    fn outcomes_follow_the_settlement_table() {
        use TurnState::*;
        assert_eq!(outcome(&Running, &Interrupted), Err(OUTCOME_ONLY));
        assert_eq!(outcome(&Complete, &Complete), Ok(Settle::AlreadyThere));
        assert_eq!(outcome(&Complete, &Failed), Err(ALREADY_TERMINAL));
        assert_eq!(outcome(&Yielded, &Cancelled), Ok(Settle::Apply));
        assert_eq!(outcome(&Pending, &Complete), Err(TRANSITION_NOT_ALLOWED));
        assert_eq!(outcome(&Pending, &Failed), Ok(Settle::Apply));
        assert_eq!(interrupt(&Pending), Err(NOT_RUNNING_INTERRUPT));
        assert_eq!(interrupt(&Interrupted), Ok(Settle::AlreadyThere));
        assert_eq!(interrupt(&Failed), Err(ALREADY_TERMINAL));
    }
}
