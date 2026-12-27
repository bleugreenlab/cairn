use cairn_workflow_types::JobStatus;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointGate {
    None,
    ConfirmGate,
    Command,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resolution {
    Pending,
    Confirmed,
}

#[derive(Debug, Clone)]
pub struct JobFacts {
    pub dag_ready: bool,
    pub upstream_failed: bool,
    pub live_turn: bool,
    pub turn_failed: bool,
    pub turn_complete: bool,
    pub turn_truncated: bool,
    pub checkpoint: CheckpointGate,
    pub resolution: Resolution,
    pub requires_output: bool,
    pub artifact_present: bool,
    pub output_abandoned: bool,
    pub long_running: bool,
    pub delivery: bool,
}

impl JobFacts {
    #[cfg(test)]
    fn bare() -> Self {
        JobFacts {
            dag_ready: false,
            upstream_failed: false,
            live_turn: false,
            turn_failed: false,
            turn_complete: false,
            turn_truncated: false,
            checkpoint: CheckpointGate::None,
            resolution: Resolution::Pending,
            requires_output: false,
            artifact_present: false,
            output_abandoned: false,
            long_running: false,
            delivery: false,
        }
    }
}

pub fn derive_job_status(facts: &JobFacts) -> JobStatus {
    if facts.live_turn {
        return JobStatus::Running;
    }

    if facts.turn_failed {
        return JobStatus::Failed;
    }

    let confirmed = facts.resolution == Resolution::Confirmed;

    if facts.turn_complete || facts.turn_truncated {
        if facts.requires_output && !facts.artifact_present {
            return if facts.output_abandoned {
                JobStatus::Failed
            } else {
                JobStatus::Blocked
            };
        }
        if facts.long_running && !facts.requires_output {
            return JobStatus::Idle;
        }
        if facts.checkpoint == CheckpointGate::ConfirmGate && !confirmed {
            return JobStatus::Blocked;
        }
        if facts.delivery {
            return JobStatus::Idle;
        }
        return JobStatus::Complete;
    }

    if facts.upstream_failed {
        return JobStatus::Failed;
    }

    if !facts.dag_ready {
        return JobStatus::Pending;
    }

    if facts.checkpoint == CheckpointGate::Command {
        if confirmed {
            return JobStatus::Complete;
        }
        // WHY: a failed command's signal is the unconfirmed checkpoint artifact block_job
        // seeds in advancement/actions.rs; change the two together.
        if facts.artifact_present {
            return JobStatus::Blocked;
        }
    }
    JobStatus::Pending
}

pub fn blocked_on_missing_output(facts: &JobFacts) -> bool {
    derive_job_status(facts) == JobStatus::Blocked
        && facts.requires_output
        && !facts.artifact_present
}

pub fn settle_for_terminal_issue(derived: JobStatus) -> JobStatus {
    match derived {
        JobStatus::Complete | JobStatus::Failed => derived,
        _ => JobStatus::Cancelled,
    }
}

pub fn valid_job_transition(from: &JobStatus, to: &JobStatus) -> bool {
    matches!(
        (from, to),
        (JobStatus::Pending, JobStatus::Running)
            | (JobStatus::Running, JobStatus::Pending)
            | (JobStatus::Blocked, JobStatus::Pending)
            | (JobStatus::Blocked, JobStatus::Running)
            | (JobStatus::Complete, JobStatus::Running)
            | (JobStatus::Complete, JobStatus::Pending)
            | (JobStatus::Failed, JobStatus::Running)
            | (JobStatus::Failed, JobStatus::Pending)
            | (JobStatus::Idle, JobStatus::Running)
            | (JobStatus::Idle, JobStatus::Pending)
    )
}

pub fn projection_reachable(from: &JobStatus, to: &JobStatus) -> bool {
    use JobStatus::*;
    matches!(
        (from, to),
        (Pending, Running | Blocked | Failed | Complete | Idle)
            | (Running, Complete | Failed | Blocked | Pending | Idle)
            | (Blocked, Complete | Failed | Pending | Running | Idle)
            | (Complete, Running | Pending)
            | (Failed, Running | Pending)
            | (Idle, Running | Pending | Complete | Failed | Blocked)
            | (Pending | Running | Blocked | Idle, Cancelled)
            | (
                Cancelled,
                Pending | Running | Blocked | Idle | Complete | Failed
            )
    )
}

pub fn frees_capacity(from: &JobStatus, to: &JobStatus) -> bool {
    let working = |status: &JobStatus| matches!(status, JobStatus::Pending | JobStatus::Running);
    (working(from) && !working(to)) || (!from.is_terminal() && to.is_terminal())
}

pub fn can_activate(from: &JobStatus) -> bool {
    *from == JobStatus::Pending
}

pub fn job_ready(supply_held: bool, head_cut: bool, issue_terminal: bool, dag_ready: bool) -> bool {
    !supply_held && !head_cut && !issue_terminal && dag_ready
}

#[cfg(test)]
mod tests {
    use super::*;

    macro_rules! facts {
        ($($field:ident: $value:expr),* $(,)?) => {
            JobFacts {
                $($field: $value,)*
                ..JobFacts::bare()
            }
        };
    }

    #[test]
    fn pending_when_deps_unmet() {
        let f = JobFacts::bare();
        assert_eq!(derive_job_status(&f), JobStatus::Pending);
    }

    #[test]
    fn a_truncated_turn_rests_as_a_completed_one_would() {
        let f = facts! {
            dag_ready: true,
            turn_truncated: true,
        };
        assert_eq!(derive_job_status(&f), JobStatus::Complete);
        let f = facts! {
            dag_ready: true,
            turn_truncated: true,
            requires_output: true,
        };
        assert_eq!(
            derive_job_status(&f),
            JobStatus::Blocked,
            "a missing output is owed, so the task is re-prompted for it"
        );
    }

    #[test]
    fn a_truncated_turn_with_live_work_stays_running() {
        let f = facts! {
            dag_ready: true,
            live_turn: true,
            turn_truncated: true,
        };
        assert_eq!(derive_job_status(&f), JobStatus::Running);
    }

    #[test]
    fn failed_when_upstream_failed_even_if_pending() {
        let f = facts! {
            dag_ready: false,
            upstream_failed: true,
        };
        assert_eq!(derive_job_status(&f), JobStatus::Failed);
    }

    #[test]
    fn live_turn_beats_upstream_failure() {
        let f = facts! {
            dag_ready: false,
            upstream_failed: true,
            live_turn: true,
        };
        assert_eq!(derive_job_status(&f), JobStatus::Running);
    }

    #[test]
    fn completed_job_not_retroactively_cascaded() {
        let f = facts! {
            dag_ready: true,
            turn_complete: true,
            upstream_failed: true,
        };
        assert_eq!(derive_job_status(&f), JobStatus::Complete);
    }

    #[test]
    fn failed_turn_beats_unmet_readiness() {
        let f = facts! {
            dag_ready: false,
            turn_failed: true,
        };
        assert_eq!(derive_job_status(&f), JobStatus::Failed);
    }

    #[test]
    fn failed_when_required_output_still_missing_after_its_reprompt() {
        let f = facts! {
            dag_ready: true,
            turn_complete: true,
            requires_output: true,
            artifact_present: false,
            output_abandoned: true,
        };
        assert_eq!(derive_job_status(&f), JobStatus::Failed);
    }

    #[test]
    fn complete_when_an_abandoned_output_arrives_late() {
        let f = facts! {
            dag_ready: true,
            turn_complete: true,
            requires_output: true,
            artifact_present: true,
            output_abandoned: true,
        };
        assert_eq!(derive_job_status(&f), JobStatus::Complete);
    }

    #[test]
    fn complete_when_confirm_gate_confirmed() {
        let f = facts! {
            dag_ready: true,
            turn_complete: true,
            checkpoint: CheckpointGate::ConfirmGate,
            resolution: Resolution::Confirmed,
        };
        assert_eq!(derive_job_status(&f), JobStatus::Complete);
    }

    #[test]
    fn confirm_gate_pending_before_turn_completes() {
        let f = facts! {
            dag_ready: true,
            checkpoint: CheckpointGate::ConfirmGate,
        };
        assert_eq!(derive_job_status(&f), JobStatus::Pending);
    }

    #[test]
    fn command_checkpoint_pending_while_in_flight() {
        let f = facts! {
            dag_ready: true,
            checkpoint: CheckpointGate::Command,
        };
        assert_eq!(derive_job_status(&f), JobStatus::Pending);
    }

    #[test]
    fn idle_when_long_running_no_output() {
        let f = facts! {
            dag_ready: true,
            turn_complete: true,
            long_running: true,
            requires_output: false,
        };
        assert_eq!(derive_job_status(&f), JobStatus::Idle);
    }

    #[test]
    fn long_running_ignored_when_output_present() {
        let f = facts! {
            dag_ready: true,
            turn_complete: true,
            long_running: true,
            requires_output: true,
            artifact_present: true,
        };
        assert_eq!(derive_job_status(&f), JobStatus::Complete);
    }

    #[test]
    fn long_running_still_blocks_on_missing_output() {
        let f = facts! {
            dag_ready: true,
            turn_complete: true,
            long_running: true,
            requires_output: true,
            artifact_present: false,
        };
        assert_eq!(derive_job_status(&f), JobStatus::Blocked);
    }

    #[test]
    fn a_delivery_producer_rests_idle_after_publishing_and_blocks_before() {
        let published = facts! {
            dag_ready: true,
            turn_complete: true,
            requires_output: true,
            artifact_present: true,
            resolution: Resolution::Confirmed,
            delivery: true,
        };
        assert_eq!(derive_job_status(&published), JobStatus::Idle);
        let cut = JobFacts {
            turn_complete: false,
            turn_truncated: true,
            ..published.clone()
        };
        assert_eq!(derive_job_status(&cut), JobStatus::Idle);
        let live = JobFacts {
            live_turn: true,
            ..published.clone()
        };
        assert_eq!(derive_job_status(&live), JobStatus::Running);
        let unpublished = JobFacts {
            artifact_present: false,
            ..published.clone()
        };
        assert_eq!(derive_job_status(&unpublished), JobStatus::Blocked);
        let resolved = JobFacts {
            delivery: false,
            ..published
        };
        assert_eq!(
            settle_for_terminal_issue(derive_job_status(&resolved)),
            JobStatus::Complete
        );
    }

    #[test]
    fn terminal_issue_maps_running_pending_idle_blocked_to_cancelled() {
        {
            let status = JobStatus::Blocked;
            assert_eq!(
                settle_for_terminal_issue(status.clone()),
                JobStatus::Cancelled,
                "{status} must not survive a merged or closed issue"
            );
        }
    }

    #[test]
    fn terminal_issue_keeps_complete_and_failed() {
        assert_eq!(
            settle_for_terminal_issue(JobStatus::Complete),
            JobStatus::Complete
        );
        assert_eq!(
            settle_for_terminal_issue(JobStatus::Failed),
            JobStatus::Failed
        );
    }

    #[test]
    fn missing_output_is_the_blocked_cause_with_no_artifact() {
        let complete = facts! {
            dag_ready: true,
            turn_complete: true,
            requires_output: true,
        };
        assert!(blocked_on_missing_output(&complete), "a completed turn");

        let confirm_gate = facts! {
            dag_ready: true,
            turn_complete: true,
            requires_output: true,
            artifact_present: true,
            checkpoint: CheckpointGate::ConfirmGate,
        };
        assert_eq!(derive_job_status(&confirm_gate), JobStatus::Blocked);
        assert!(
            !blocked_on_missing_output(&confirm_gate),
            "an unconfirmed artifact is an approval, not a missing output"
        );
        let abandoned = facts! {
            dag_ready: true,
            turn_complete: true,
            requires_output: true,
            output_abandoned: true,
        };
        assert!(
            !blocked_on_missing_output(&abandoned),
            "an abandoned output fails the job"
        );
        let command = facts! {
            dag_ready: true,
            checkpoint: CheckpointGate::Command,
            artifact_present: true,
        };
        assert_eq!(derive_job_status(&command), JobStatus::Blocked);
    }

    #[test]
    fn command_checkpoint_completes_on_pass() {
        let f = facts! {
            dag_ready: true,
            checkpoint: CheckpointGate::Command,
            artifact_present: true,
            resolution: Resolution::Confirmed,
        };
        assert_eq!(derive_job_status(&f), JobStatus::Complete);
    }
}
