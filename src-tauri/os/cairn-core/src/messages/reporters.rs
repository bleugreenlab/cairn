//! Known Cairn reporters and their stable attention identities.

use crate::messages::queued::DeliveryUrgency;

pub struct Reporter {
    pub name: &'static str,
    pub uri: &'static str,
    pub reports: &'static str,
    pub urgency: DeliveryUrgency,
    pub urgency_reason: &'static str,
}

pub(crate) const MAIN_CADENCE: Reporter = Reporter {
    name: "main cadence",
    uri: "cairn://reporters/main-cadence",
    reports: "News from default-branch check lanes, one message per bout (every lane armed for a main tip, told once they settle or at a 45-minute cap): new red results, deaths and no-verdicts, removed or newly green tests (once across hosts), restart streaks, recovery, and lanes overdue at the six-hourly heartbeat, with unchanged and quiet lanes counted. A bout that changed nothing, including a heartbeat whose every lane is quiet, is delivered passively, at most one awaiting the thread's next turn. Incident filing notes post as each lane reports.",
    urgency: DeliveryUrgency::Steer,
    urgency_reason: "Check news needs prompt triage; a new red must not wait behind the thread's current work.",
};

pub(crate) const JJ_BRANCH_RECOVERY: Reporter = Reporter {
    name: "jj branch recovery",
    uri: "cairn://reporters/jj-branch-recovery",
    reports: "Branch-store recovery and fencing notices for the threads responsible for the fleet.",
    urgency: DeliveryUrgency::Steer,
    urgency_reason: "A store fence or an unowned recovery is an outage that can block other work.",
};

pub(crate) const DEFAULT_BRANCH_WATCH: Reporter = Reporter {
    name: "default-branch watch",
    uri: "cairn://reporters/default-branch-watch",
    reports: "Incidents where the store's default branch holds commits beyond origin that no Cairn landing produced, and repairs of provisional identifiers (NEXT migrations and protocol headings) a merge outside Cairn left on it.",
    urgency: DeliveryUrgency::Steer,
    urgency_reason: "The incident blocks landings and risks carrying unreviewed commits into other work.",
};

pub(crate) const CHILD_THREADS: Reporter = Reporter {
    name: "child threads",
    uri: "cairn://reporters/child-threads",
    reports: "A child thread's failed turn, told to its parent instead of the operator (tenet 1510). A child's questions come from its asking run instead.",
    urgency: DeliveryUrgency::Steer,
    urgency_reason: "A failed child is stopped until its parent steers or closes it.",
};

pub(crate) const TOOL_CALLBACK_WATCHDOG: Reporter = Reporter {
    name: "tool callback watchdog",
    uri: "cairn://reporters/tool-callback-watchdog",
    reports: "A live tool use with no recorded Cairn callback after the observation bound.",
    urgency: DeliveryUrgency::Steer,
    urgency_reason: "An owner's intervention may be needed to unblock the node.",
};

pub const ALL: &[Reporter] = &[
    MAIN_CADENCE,
    JJ_BRANCH_RECOVERY,
    DEFAULT_BRANCH_WATCH,
    CHILD_THREADS,
    TOOL_CALLBACK_WATCHDOG,
];
