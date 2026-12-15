//! Placement decisions for batches beside a resident execution environment.

use super::records::BatchResidence;
use crate::fleet::CellOutcome;
use crate::orchestrator::Orchestrator;
use cairn_common::executor_protocol::ExecutorSelector;

#[derive(Default)]
pub struct HomeConstraints<'a> {
    pub selector: Option<&'a ExecutorSelector>,
    pub commit_present: bool,
    pub cannot_hold: Option<CannotHold>,
    pub outdated_protocol: Option<OutdatedHome>,
}

/// What a job's execution environment looks like to a batch that named a
/// machine of its own.
pub struct HomeFacts {
    /// The public name of the machine the environment is on.
    pub(crate) executor_name: String,
    /// Whether that machine satisfies the batch's selector. `None` when it is away
    /// and the selector asks for something only its live advertisement can say.
    pub(crate) satisfies_selector: Option<bool>,
    /// Live processes resident in the environment's working tree, named the way
    /// an agent addresses them (`terminal \`dev\``). Always empty for a guessed
    /// home: with no recorded environment there is no tree for a process to hold.
    pub(crate) resident_processes: Vec<String>,
    /// Set when placement found this machine can never hold the batch's
    /// measured memory while another machine can. Means exactly what a
    /// selector the home fails means: the batch leaves, unless it would strand
    /// a live process.
    pub(crate) cannot_hold: Option<CannotHold>,
    /// Set when this machine's executor speaks a protocol older than the
    /// batch relies on. The home is kept through the update; the batch leaves
    /// it for the alternative, unless it would strand a live process, its
    /// selector names this machine, or there is no alternative, and then it
    /// waits for the update.
    pub outdated_protocol: Option<OutdatedHome>,
}

#[cfg(any(test, feature = "test-utils"))]
impl HomeFacts {
    pub fn for_test(
        executor_name: &str,
        satisfies_selector: Option<bool>,
        resident_processes: &[&str],
    ) -> Self {
        Self {
            executor_name: executor_name.into(),
            satisfies_selector,
            resident_processes: resident_processes
                .iter()
                .map(|name| (*name).into())
                .collect(),
            cannot_hold: None,
            outdated_protocol: None,
        }
    }

    pub fn with_selector_match_for_test(mut self, matches: Option<bool>) -> Self {
        self.satisfies_selector = matches;
        self
    }

    pub fn with_capacity_limit_for_test(
        mut self,
        ceiling: cairn_common::executor_protocol::MemoryCeiling,
        alternative_executor_id: &str,
        alternative_executor_name: &str,
    ) -> Self {
        self.cannot_hold = Some(CannotHold {
            ceiling,
            alternative_executor_id: alternative_executor_id.into(),
            alternative_executor_name: alternative_executor_name.into(),
        });
        self
    }
}

/// A home whose executor is too old for the batch, as placement judged it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutdatedHome {
    /// Placement's words: what the machine speaks and what the batch needs.
    pub detail: String,
    /// The machine the batch would be pinned to instead
    /// (`Fleet::update_alternative`), or `None` when no other can run it.
    pub alternative_executor_id: Option<String>,
}

/// What an executor update means for one attempt beside where it runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UpdateGap {
    /// Kept on its home: what it waits for, and why it cannot leave.
    Waits(String),
    /// Left its home for `executor_id`, which can run it.
    LeavesFor { executor_id: String, detail: String },
}

/// A home that can never hold one batch, as placement reported it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CannotHold {
    pub(crate) ceiling: cairn_common::executor_protocol::MemoryCeiling,
    /// The machine placement would choose with the pin lifted, which can.
    pub alternative_executor_id: String,
    pub(crate) alternative_executor_name: String,
}

impl CannotHold {
    pub fn from_outcome(outcome: &CellOutcome) -> Option<Self> {
        match outcome {
            CellOutcome::Unavailable {
                reason:
                    cairn_common::executor_protocol::CellUnavailableReason::HomeCannotHold {
                        ceiling,
                        alternative_executor_id,
                        alternative_executor_name,
                        ..
                    },
                ..
            } => Some(Self {
                ceiling: *ceiling,
                alternative_executor_id: alternative_executor_id.clone(),
                alternative_executor_name: alternative_executor_name.clone(),
            }),
            _ => None,
        }
    }

    /// Why a batch left its home for this reason. The machine it ran on is the
    /// result's first line; this says why it is not the home.
    pub fn ran_elsewhere_note(&self, home: &str) -> String {
        use cairn_common::executor_protocol::describe_gib;
        format!(
            "It ran on **{}** because this batch's measured memory (~{}) is above {home}'s single-request share ({}). Your execution environment there is unchanged.",
            self.alternative_executor_name,
            describe_gib(self.ceiling.estimate_bytes),
            describe_gib(self.ceiling.ceiling_bytes),
        )
    }
}

impl BatchResidence {
    /// The one rule for where a selector-bearing batch runs. It is applied twice
    /// with the same inputs' shape: once before the environment is acquired, from
    /// where it is believed to be, and again once acquisition has said where it
    /// actually is. The second answer is the one that executes, so a home that
    /// moved, reconnected, or was placed somewhere other than predicted can
    /// never pin a batch to a machine its selector refused.
    ///
    /// The only thing that binds a batch to a machine against its own selector is
    /// a live process sharing write authority over the tree, and only a
    /// committing batch shares that authority: a commit made from another
    /// checkout would leave the live process working on a stale tree. A batch
    /// without `commit_msg` discards its edits wherever it runs, so it is always
    /// free to go where it asked.
    ///
    /// `home` is `None` when no machine is known to hold the environment, which
    /// means there is nothing to share and nothing to protect.
    ///
    /// Uncertainty is never a mismatch. When the home's machine is away and the
    /// selector asks for something only it can confirm, a batch with nothing to
    /// protect still goes where it asked, but a committing batch beside a live
    /// process stays home: acquisition then establishes where the tree actually
    /// is, and the rule is applied again there rather than refusing on a guess.
    ///
    /// A home that placement found can never hold the batch's measured memory
    /// is refused the batch by the same rule: the batch leaves unless leaving
    /// would strand a live process, and then the refusal names the process.
    ///
    /// A home whose executor is too old for the batch is left the same way,
    /// with the home kept for after its update. What would bind the batch to
    /// it, a live process or a selector naming that machine, makes it wait
    /// for the update instead of refusing: time fixes this one.
    pub fn decide(
        selector: Option<&ExecutorSelector>,
        home: Option<&HomeFacts>,
        commit_present: bool,
    ) -> Result<Self, String> {
        let selector = selector.filter(|value| !value.is_empty());
        let Some(home) = home else {
            return Ok(match selector {
                Some(_) => Self::Detached,
                None => Self::Home,
            });
        };
        let protects_a_live_process = commit_present && !home.resident_processes.is_empty();
        let selector_refused = selector.filter(|_| home.satisfies_selector == Some(false));
        let uncertain = selector.is_some() && home.satisfies_selector.is_none();
        if let Some(selector) = selector_refused {
            return match protects_a_live_process {
                true => Err(split_tree_refusal(selector, home)),
                false => Ok(Self::Detached),
            };
        }
        if let Some(cannot_hold) = &home.cannot_hold {
            return match protects_a_live_process {
                true => Err(cannot_hold_refusal(cannot_hold, home)),
                false => Ok(Self::Detached),
            };
        }
        if home
            .outdated_protocol
            .as_ref()
            .is_some_and(|outdated| outdated.alternative_executor_id.is_some())
            && !protects_a_live_process
            && !names_home(selector, home)
        {
            return Ok(Self::Detached);
        }
        Ok(match uncertain && !protects_a_live_process {
            true => Self::Detached,
            false => Self::Home,
        })
    }

    /// The decision before the environment is acquired, from the machine its
    /// recorded route names, even while that machine is away. Reading a
    /// disconnected home as the colocated machine would make a selector for the
    /// colocated machine look like it matched, and wait on a remote it never
    /// asked for.
    pub async fn for_job_batch(
        orch: &Orchestrator,
        db: Option<&crate::storage::LocalDb>,
        logical_resolution: Option<&crate::runs::branch::BranchResolution>,
        run_context: Option<&crate::callback::run_context::RunContext>,
        selector: Option<&ExecutorSelector>,
        commit_present: bool,
    ) -> Result<Self, String> {
        let (Some(_), Some(context), Some(selector)) = (
            logical_resolution,
            run_context,
            selector.filter(|value| !value.is_empty()),
        ) else {
            return Ok(Self::Home);
        };
        let holder = cairn_common::executor_protocol::ResidencyHolder::Job {
            job_id: context.job_id.clone(),
        };
        let predicted = orch.fleet.predicted_job_home(&holder);
        let home = home_facts(
            orch,
            db,
            &context.job_id,
            predicted
                .as_ref()
                .map(|home| (home.executor_id.as_str(), home.recorded)),
            HomeConstraints {
                selector: Some(selector),
                commit_present,
                ..Default::default()
            },
        )
        .await;
        Self::decide(Some(selector), home.as_ref(), commit_present)
    }
}

/// Whether `selector` names the home's machine, the one selector a batch
/// cannot satisfy by leaving.
fn names_home(selector: Option<&ExecutorSelector>, home: &HomeFacts) -> bool {
    selector.is_some_and(|selector| selector.name.is_some())
        && home.satisfies_selector == Some(true)
}

/// What a batch kept on a home too old for it waits for: the machine, the
/// update, and what binds the batch there. `None` when nothing keeps it.
pub fn outdated_home_wait(
    selector: Option<&ExecutorSelector>,
    home: &HomeFacts,
    commit_present: bool,
) -> Option<String> {
    let outdated = home.outdated_protocol.as_ref()?;
    let binds = if names_home(selector, home) {
        "this batch's `executor` names that machine".to_string()
    } else if commit_present && !home.resident_processes.is_empty() {
        match home.resident_processes.as_slice() {
            [only] => format!(
                "this batch commits, and {only} is running in this job's working tree there"
            ),
            many => format!(
                "this batch commits, and {} are running in this job's working tree there",
                many.join(", ")
            ),
        }
    } else if outdated.alternative_executor_id.is_none() {
        "no other connected machine can run it now".to_string()
    } else {
        return None;
    };
    Some(format!(
        "{} holds this job's execution environment and {}; this batch waits for that update because {binds}",
        home.executor_name, outdated.detail
    ))
}

/// What a home too old for the batch means once `residence` is decided: a
/// batch kept there waits saying why, and one that left for the update (not
/// for a selector its home fails, nor for memory) is pinned to the
/// alternative.
pub fn update_gap(
    selector: Option<&ExecutorSelector>,
    home: &HomeFacts,
    residence: BatchResidence,
    commit_present: bool,
) -> Option<UpdateGap> {
    let outdated = home.outdated_protocol.as_ref()?;
    match residence {
        BatchResidence::Home => {
            outdated_home_wait(selector, home, commit_present).map(UpdateGap::Waits)
        }
        BatchResidence::Detached
            if home.cannot_hold.is_none() && home.satisfies_selector == Some(true) =>
        {
            outdated
                .alternative_executor_id
                .clone()
                .map(|executor_id| UpdateGap::LeavesFor {
                    executor_id,
                    detail: outdated.detail.clone(),
                })
        }
        BatchResidence::Detached => None,
    }
}

/// Why a batch that left a home too old for it ran where it did.
pub fn outdated_home_note(home: &str, alternative: &str, detail: &str) -> String {
    format!(
        "It ran on **{alternative}** because {home}'s executor {detail}. Your execution environment there is unchanged and serves this job's batches again once it updates."
    )
}

/// The line that opens every result a machine produced: the machine that ran
/// the batch, its platform, and the job's environment machine when the batch
/// ran away from it. `None` when no machine can be named truthfully, which is
/// only an outcome nothing claimed.
///
/// Taken from the claim (the machine that actually took the batch), and from
/// the outcome's own metadata only when no claim was recorded. Never from the
/// selector: a selector says where the batch was asked to go, not where it ran.
pub fn ran_on_line(
    orch: &Orchestrator,
    claimed: Option<&crate::fleet::CellPlacement>,
    outcome: &CellOutcome,
    detached_from: Option<&str>,
    node_default: bool,
) -> Option<String> {
    let (name, os) = match claimed {
        Some(placement) => (
            match placement.name.is_empty() {
                true => orch.fleet.executor_name_for_text(&placement.executor_id),
                false => placement.name.clone(),
            },
            placement
                .platform
                .as_ref()
                .map(|platform| platform.os.clone()),
        ),
        None => {
            let CellOutcome::Completed { metadata, .. } = outcome else {
                return None;
            };
            if metadata.executor_id.is_empty() {
                return None;
            }
            (
                orch.fleet.executor_name_for_text(&metadata.executor_id),
                orch.fleet
                    .executor_platform(&metadata.executor_id)
                    .map(|platform| platform.os),
            )
        }
    };
    Some(ran_on_text(
        &name,
        os.as_deref(),
        detached_from,
        node_default,
    ))
}

/// `node_default` marks a batch the node's placement default sent there, so a
/// stale default shows on every result it places.
fn ran_on_text(
    name: &str,
    os: Option<&str>,
    detached_from: Option<&str>,
    node_default: bool,
) -> String {
    let platform = os.map(|os| format!(" ({os})")).unwrap_or_default();
    let source = match node_default {
        true => format!(" {}", crate::fleet::placement_default::NODE_DEFAULT_LABEL),
        false => String::new(),
    };
    match detached_from.filter(|home| *home != name) {
        Some(home) => format!(
            "Ran on **{name}**{platform}{source}, detached from the job's environment on **{home}**."
        ),
        None => format!("Ran on **{name}**{platform}{source}."),
    }
}

/// The facts [`BatchResidence::decide`] reads about the machine holding a job's
/// environment, given as `(executor id, recorded)`: whether a residency route
/// names it, or it is only the machine guessed for an owner with no environment.
/// Resident processes are looked up only when they can change the answer, a
/// committing batch that machine may refuse, and only for a recorded home.
pub async fn home_facts(
    orch: &Orchestrator,
    db: Option<&crate::storage::LocalDb>,
    job_id: &str,
    home: Option<(&str, bool)>,
    constraints: HomeConstraints<'_>,
) -> Option<HomeFacts> {
    let (executor_id, recorded) = home?;
    let HomeConstraints {
        selector,
        commit_present,
        cannot_hold,
        outdated_protocol,
    } = constraints;
    let satisfies_selector = match selector {
        Some(selector) => orch
            .fleet
            .recorded_executor_satisfies_selector(executor_id, selector),
        None => Some(true),
    };
    let may_refuse =
        satisfies_selector != Some(true) || cannot_hold.is_some() || outdated_protocol.is_some();
    let resident_processes = match db {
        Some(db) if recorded && commit_present && may_refuse => {
            resident_processes(orch, db, job_id).await
        }
        _ => Vec::new(),
    };
    Some(HomeFacts {
        executor_name: orch.fleet.executor_name_for_text(executor_id),
        satisfies_selector,
        resident_processes,
        cannot_hold,
        outdated_protocol,
    })
}

/// The live processes inside a job's execution environment: its running
/// terminals and live REPLs. Only an owner on a managed branch keeps them there;
/// a branchless owner's terminals and REPLs live in the project's own checkout
/// under a separate holder and share nothing with the job's run batches.
async fn resident_processes(
    orch: &Orchestrator,
    db: &crate::storage::LocalDb,
    job_id: &str,
) -> Vec<String> {
    crate::fleet::residency::job_live_processes(orch, db, job_id, true).await
}

/// Why a committing batch cannot go where it asked: the live process it would
/// strand, and the two ways out.
fn split_tree_refusal(selector: &ExecutorSelector, home: &HomeFacts) -> String {
    let destination = selector
        .name
        .clone()
        .unwrap_or_else(|| format!("an executor matching {}", selector.describe()));
    let processes = match home.resident_processes.as_slice() {
        [only] => format!("{only} is"),
        many => format!("{} are", many.join(", ")),
    };
    format!(
        "this batch commits, and {processes} running in this job's working tree on {machine}. A commit made on {destination} would leave that live process on a stale tree. Drop `commit_msg` to run it on {destination} as a verdict-only batch, or drop `executor` to run and commit it on {machine}",
        machine = home.executor_name,
    )
}

/// Why a committing batch its home can never hold cannot run elsewhere either:
/// the live process it would strand, the numbers, and the two ways out.
fn cannot_hold_refusal(cannot_hold: &CannotHold, home: &HomeFacts) -> String {
    use cairn_common::executor_protocol::describe_gib;
    let processes = match home.resident_processes.as_slice() {
        [only] => format!("{only} is"),
        many => format!("{} are", many.join(", ")),
    };
    format!(
        "this batch commits, and {processes} running in this job's working tree on {machine}, which cannot hold this batch's measured ~{demand} (the most it will ever reserve is {ceiling}). A commit made on {alternative}, which can, would leave that live process on a stale tree. Stop the process, or drop `commit_msg` to run it on {alternative} as a verdict-only batch",
        machine = home.executor_name,
        demand = describe_gib(cannot_hold.ceiling.estimate_bytes),
        ceiling = describe_gib(cannot_hold.ceiling.ceiling_bytes),
        alternative = cannot_hold.alternative_executor_name,
    )
}
