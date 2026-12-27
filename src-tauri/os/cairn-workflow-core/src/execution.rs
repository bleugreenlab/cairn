use cairn_workflow_types::ExecutionStatus;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExecutionFacts {
    pub withdrawn: bool,
    pub runless_superseded: bool,
    pub held_gates: u64,
    pub unsettled_jobs: u64,
    pub unsettled_actions: u64,
    pub blocked_conditions: u64,
    pub failed_jobs: u64,
    pub failed_actions: u64,
    pub worked: u64,
    pub cancelled: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionStamp {
    Keep,
    Stamp,
    Clear,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Derivation {
    Decided(ExecutionStatus, CompletionStamp),
    AwaitReview,
}

pub fn derive_execution_status(facts: &ExecutionFacts) -> Derivation {
    use CompletionStamp::{Keep, Stamp};
    if facts.withdrawn {
        return Derivation::Decided(ExecutionStatus::Withdrawn, Keep);
    }
    if facts.runless_superseded {
        return Derivation::Decided(ExecutionStatus::Superseded, Keep);
    }
    if facts.held_gates > 0 {
        return Derivation::Decided(ExecutionStatus::Held, Keep);
    }
    if facts.unsettled_jobs > 0 || facts.unsettled_actions > 0 || facts.blocked_conditions > 0 {
        return Derivation::Decided(ExecutionStatus::Running, Keep);
    }
    if facts.failed_jobs > 0 || facts.failed_actions > 0 {
        return Derivation::Decided(ExecutionStatus::Failed, Stamp);
    }
    Derivation::AwaitReview
}

pub fn after_review(
    facts: &ExecutionFacts,
    review_pending: bool,
) -> (ExecutionStatus, CompletionStamp) {
    use CompletionStamp::{Clear, Stamp};
    if review_pending {
        (ExecutionStatus::Running, Clear)
    } else if facts.worked == 0 {
        if facts.cancelled {
            (ExecutionStatus::Cancelled, Stamp)
        } else {
            (ExecutionStatus::Running, Clear)
        }
    } else {
        (ExecutionStatus::Complete, Stamp)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_matching_fact_decides_and_review_is_consulted_last() {
        let withdrawn = ExecutionFacts {
            withdrawn: true,
            failed_jobs: 1,
            ..ExecutionFacts::default()
        };
        assert_eq!(
            derive_execution_status(&withdrawn),
            Derivation::Decided(ExecutionStatus::Withdrawn, CompletionStamp::Keep)
        );
        let failed_but_running = ExecutionFacts {
            unsettled_jobs: 1,
            failed_jobs: 1,
            ..ExecutionFacts::default()
        };
        assert_eq!(
            derive_execution_status(&failed_but_running),
            Derivation::Decided(ExecutionStatus::Running, CompletionStamp::Keep)
        );
        let worked = ExecutionFacts {
            worked: 1,
            ..ExecutionFacts::default()
        };
        assert_eq!(derive_execution_status(&worked), Derivation::AwaitReview);
        assert_eq!(
            after_review(&worked, false),
            (ExecutionStatus::Complete, CompletionStamp::Stamp)
        );
        assert_eq!(
            after_review(&worked, true),
            (ExecutionStatus::Running, CompletionStamp::Clear)
        );
        let idle = ExecutionFacts::default();
        assert_eq!(
            after_review(&idle, false),
            (ExecutionStatus::Running, CompletionStamp::Clear)
        );
        let cancelled = ExecutionFacts {
            cancelled: true,
            ..ExecutionFacts::default()
        };
        assert_eq!(
            after_review(&cancelled, false),
            (ExecutionStatus::Cancelled, CompletionStamp::Stamp)
        );
    }
}
