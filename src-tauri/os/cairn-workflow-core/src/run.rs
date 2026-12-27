use cairn_workflow_types::RunStatus;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunRefusal {
    pub from: String,
    pub reason: String,
}

pub fn run_transition_allowed(from: &RunStatus, to: &RunStatus) -> bool {
    matches!(
        (from, to),
        (RunStatus::Starting, RunStatus::Live)
            | (RunStatus::Starting, RunStatus::Exited)
            | (RunStatus::Starting, RunStatus::Crashed)
            | (RunStatus::Live, RunStatus::Exited)
            | (RunStatus::Live, RunStatus::Crashed)
    )
}

pub fn run_settlement(current: Option<&str>, to: &RunStatus) -> Result<RunStatus, RunRefusal> {
    let Some(current) = current else {
        return Err(RunRefusal {
            from: "unknown".to_string(),
            reason: "run not found".to_string(),
        });
    };
    let Ok(from) = current.parse::<RunStatus>() else {
        return Err(RunRefusal {
            from: current.to_string(),
            reason: format!("unparseable current status: {current}"),
        });
    };
    if !run_transition_allowed(&from, to) {
        return Err(RunRefusal {
            from: from.to_string(),
            reason: "transition not allowed".to_string(),
        });
    }
    Ok(from)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settlement_refuses_missing_unparseable_and_settled_runs() {
        assert_eq!(
            run_settlement(Some("live"), &RunStatus::Exited),
            Ok(RunStatus::Live)
        );
        assert_eq!(
            run_settlement(None, &RunStatus::Exited).unwrap_err().reason,
            "run not found"
        );
        assert_eq!(
            run_settlement(Some("bogus"), &RunStatus::Exited)
                .unwrap_err()
                .from,
            "bogus"
        );
        for settled in ["exited", "crashed"] {
            for to in [RunStatus::Live, RunStatus::Exited, RunStatus::Crashed] {
                assert!(
                    run_settlement(Some(settled), &to).is_err(),
                    "{settled} -> {to}"
                );
            }
        }
    }
}
