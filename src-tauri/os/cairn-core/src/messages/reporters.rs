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
    reports: "A child thread's failed turn, told to its parent instead of the operator (tenet 1510); a child issue node that cannot launch, told once per run of identical launch failures and quietly when the parent muted that node or issue; and the operator's own acts on a child, told to its parent: one passive line per sitting of his messages to it, and his Stop or close of it. A child's questions come from its asking run instead.",
    urgency: DeliveryUrgency::Steer,
    urgency_reason: "A failed, stopped or closed child does no more work until its parent steers, reopens or closes it. The operator's messages are passive: the child is still working.",
};

pub(crate) const THREAD_MOVES: Reporter = Reporter {
    name: "thread moves",
    uri: "cairn://reporters/thread-moves",
    reports: "A thread moved under, out from under, or between parents (tenet 1510): its new address and reporting line, told to the moved thread, and what was handed over, told to the parent it left and the parent it joined.",
    urgency: DeliveryUrgency::Steer,
    urgency_reason: "The moved thread reports to someone else from its next turn, and the parent it left must not answer questions that are no longer its own.",
};

pub(crate) const TOOL_CALLBACK_WATCHDOG: Reporter = Reporter {
    name: "tool callback watchdog",
    uri: "cairn://reporters/tool-callback-watchdog",
    reports: "A live tool use with no recorded Cairn callback after the observation bound.",
    urgency: DeliveryUrgency::Steer,
    urgency_reason: "An owner's intervention may be needed to unblock the node.",
};

pub(crate) const UPSTREAM_SYNC: Reporter = Reporter {
    name: "upstream sync",
    uri: "cairn://reporters/upstream-sync",
    reports: "A fork's automatic sync with its upstream blocked (a conflict, unrelated histories, or a landing that failed), told to the project's oldest open thread once per blocked episode, naming upstream's tip, the conflicted paths and the Sync with upstream issue.",
    urgency: DeliveryUrgency::Queue,
    urgency_reason: "The fork's default branch is untouched and the issue already started a build, so it can wait for the thread's next turn.",
};

pub(crate) const MERGE_QUEUE: Reporter = Reporter {
    name: "merge queue",
    uri: "cairn://reporters/merge-queue",
    reports: "The merge queue's operational notices to its project's `mergeQueue.noticeThread`: a head waiting on a missing platform host (renotified each `platformWait.renotify`), a head the base keeps moving under (every `staleNotify` stale requeues), a lane that cannot be placed at all, an exact-base run that cannot be filed, and recovery escalations, including the breaker's.",
    urgency: DeliveryUrgency::Steer,
    urgency_reason: "Each notice is a head that cannot land until someone acts.",
};

pub(crate) const ONBOARDING: Reporter = Reporter {
    name: "onboarding",
    uri: cairn_domain::ONBOARDING_REPORTER_URI,
    reports: "The first-run kickoff to the workspace's general thread, once, when the operator finishes adding providers: it gives the Thread agent first-conversation context and points to cairn://skills/onboarding for guidance.",
    urgency: DeliveryUrgency::Steer,
    urgency_reason: "The operator is looking at the new thread, waiting for its first message.",
};

pub const ALL: &[Reporter] = &[
    ONBOARDING,
    MAIN_CADENCE,
    MERGE_QUEUE,
    JJ_BRANCH_RECOVERY,
    DEFAULT_BRANCH_WATCH,
    CHILD_THREADS,
    THREAD_MOVES,
    TOOL_CALLBACK_WATCHDOG,
    UPSTREAM_SYNC,
];
