use super::records::BatchResidence;
use crate::orchestrator::Orchestrator;
use cairn_common::executor_protocol::CellOutcome;
use cairn_common::executor_protocol::{ExecutorSelector, HomeShortfall, PinBasis};

#[derive(Default)]
pub struct HomeConstraints<'a> {
    pub selector: Option<&'a ExecutorSelector>,
    pub commit_present: bool,
    pub cannot_place: Option<CannotPlace>,
    pub outdated_protocol: Option<OutdatedHome>,
}

pub struct HomeFacts {
    pub(crate) executor_name: String,
    pub(crate) satisfies_selector: Option<bool>,
    pub(crate) resident_processes: Vec<String>,
    pub(crate) cannot_place: Option<CannotPlace>,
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
            cannot_place: None,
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
        self.cannot_place = Some(CannotPlace {
            home: self.executor_name.clone(),
            shortfall: HomeShortfall::Ceiling(ceiling),
            alternative_executor_id: alternative_executor_id.into(),
            alternative_executor_name: alternative_executor_name.into(),
        });
        self
    }

    pub fn with_unavailable_for_test(
        mut self,
        sentence: &str,
        alternative_executor_id: &str,
        alternative_executor_name: &str,
    ) -> Self {
        self.cannot_place = Some(CannotPlace {
            home: self.executor_name.clone(),
            shortfall: HomeShortfall::Unavailable(sentence.into()),
            alternative_executor_id: alternative_executor_id.into(),
            alternative_executor_name: alternative_executor_name.into(),
        });
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutdatedHome {
    pub detail: String,
    pub alternative_executor_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UpdateGap {
    Waits(String),
    LeavesFor { executor_id: String, detail: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CannotPlace {
    pub(crate) home: String,
    pub(crate) shortfall: HomeShortfall,
    pub alternative_executor_id: String,
    pub(crate) alternative_executor_name: String,
}

impl CannotPlace {
    pub fn from_outcome(outcome: &CellOutcome) -> Option<Self> {
        match outcome {
            CellOutcome::Unavailable {
                reason:
                    cairn_common::executor_protocol::CellUnavailableReason::HomeCannotPlace {
                        home,
                        alternative_executor_id,
                        alternative_executor_name,
                        shortfall,
                    },
                ..
            } => Some(Self {
                home: home.clone(),
                shortfall: shortfall.clone(),
                alternative_executor_id: alternative_executor_id.clone(),
                alternative_executor_name: alternative_executor_name.clone(),
            }),
            _ => None,
        }
    }

    pub fn sticky(&self) -> bool {
        matches!(self.shortfall, HomeShortfall::Ceiling(_))
    }

    pub fn label(&self) -> &'static str {
        self.shortfall.label()
    }

    pub fn ran_elsewhere_note(&self, home: &str) -> String {
        use cairn_common::executor_protocol::describe_gib;
        let alternative = &self.alternative_executor_name;
        let unchanged = match self.home == home {
            true => " Your execution environment there is unchanged.",
            false => "",
        };
        match &self.shortfall {
            HomeShortfall::Ceiling(ceiling) => format!(
                "It ran on **{alternative}** because this batch's measured memory (~{}) is above {}'s single-request share ({}).{unchanged}",
                describe_gib(ceiling.estimate_bytes),
                self.home,
                describe_gib(ceiling.ceiling_bytes),
            ),
            HomeShortfall::Unavailable(sentence) if self.home == home => format!(
                "It ran on **{alternative}** because its job's environment on **{home}** could not take it: {sentence}. Your execution environment there is unchanged."
            ),
            HomeShortfall::Unavailable(sentence) => format!(
                "It ran on **{alternative}** because **{}** could not take it: {sentence}.",
                self.home
            ),
        }
    }
}

pub fn unavailable_home_note(home: &str, sentence: &str) -> String {
    format!(
        "It ran away from its job's environment on **{home}**, which could not take it: {sentence}. Your execution environment there is unchanged."
    )
}

pub fn pin_basis(
    selector: Option<&ExecutorSelector>,
    home: Option<&HomeFacts>,
    commit_present: bool,
) -> PinBasis {
    let selector = selector.filter(|value| !value.is_empty());
    let Some(home) = home else {
        return PinBasis::Warmth;
    };
    if names_home(selector, home) {
        return PinBasis::Bound {
            by: format!("this batch's `executor` names {}", home.executor_name),
        };
    }
    if commit_present {
        let by = match home.resident_processes.as_slice() {
            [] => None,
            [only] => Some(format!("{only} is running in this job's working tree")),
            many => Some(format!(
                "{} are running in this job's working tree",
                many.join(", ")
            )),
        };
        if let Some(by) = by {
            return PinBasis::Bound { by };
        }
    }
    PinBasis::Warmth
}

impl BatchResidence {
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
        if let Some(cannot_place) = &home.cannot_place {
            return match (&cannot_place.shortfall, protects_a_live_process) {
                (HomeShortfall::Ceiling(ceiling), true) => {
                    Err(cannot_hold_refusal(ceiling, cannot_place, home))
                }
                (HomeShortfall::Unavailable(_), true) => Ok(Self::Home),
                (HomeShortfall::Unavailable(_), false) if names_home(selector, home) => {
                    Ok(Self::Home)
                }
                (_, false) => Ok(Self::Detached),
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

    pub async fn for_job_batch(
        orch: &Orchestrator,
        db: Option<&cairn_core_base::storage::LocalDb>,
        logical_resolution: Option<&crate::runs::branch::BranchResolution>,
        run_context: Option<&cairn_core_base::run_context::RunContext>,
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

fn names_home(selector: Option<&ExecutorSelector>, home: &HomeFacts) -> bool {
    selector.is_some_and(|selector| selector.name.is_some())
        && home.satisfies_selector == Some(true)
}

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
            if home.cannot_place.is_none() && home.satisfies_selector == Some(true) =>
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

pub fn outdated_home_note(home: &str, alternative: &str, detail: &str) -> String {
    format!(
        "It ran on **{alternative}** because {home}'s executor {detail}. Your execution environment there is unchanged and serves this job's batches again once it updates."
    )
}

pub fn ran_on_line(
    orch: &Orchestrator,
    claimed: Option<&cairn_fleet::execution_lifetime::CellPlacement>,
    outcome: &CellOutcome,
    detached_from: Option<&str>,
    node_default: bool,
) -> Option<String> {
    let (name, os) = claimed_machine(orch, claimed, outcome)?;
    Some(ran_on_text(
        &name,
        os.as_deref(),
        detached_from,
        node_default,
    ))
}

pub fn ran_on_platform(
    orch: &Orchestrator,
    claimed: Option<&cairn_fleet::execution_lifetime::CellPlacement>,
    outcome: &CellOutcome,
    node_default: bool,
) -> Option<String> {
    let (_, os) = claimed_machine(orch, claimed, outcome)?;
    Some(platform_text(&os?, node_default))
}

fn platform_text(os: &str, node_default: bool) -> String {
    match node_default {
        true => format!("{os} \u{b7} node default."),
        false => format!("{os}."),
    }
}

fn claimed_machine(
    orch: &Orchestrator,
    claimed: Option<&cairn_fleet::execution_lifetime::CellPlacement>,
    outcome: &CellOutcome,
) -> Option<(String, Option<String>)> {
    Some(match claimed {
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
    })
}

fn ran_on_text(
    name: &str,
    os: Option<&str>,
    detached_from: Option<&str>,
    node_default: bool,
) -> String {
    let platform = os.map(|os| format!(" ({os})")).unwrap_or_default();
    let source = match node_default {
        true => format!(" {}", cairn_fleet::placement_default::NODE_DEFAULT_LABEL),
        false => String::new(),
    };
    match detached_from.filter(|home| *home != name) {
        Some(home) => format!(
            "Ran on **{name}**{platform}{source}, detached from the job's environment on **{home}**."
        ),
        None => format!("Ran on **{name}**{platform}{source}."),
    }
}

pub async fn home_facts(
    orch: &Orchestrator,
    db: Option<&cairn_core_base::storage::LocalDb>,
    job_id: &str,
    home: Option<(&str, bool)>,
    constraints: HomeConstraints<'_>,
) -> Option<HomeFacts> {
    let (executor_id, recorded) = home?;
    let HomeConstraints {
        selector,
        commit_present,
        cannot_place,
        outdated_protocol,
    } = constraints;
    let satisfies_selector = match selector {
        Some(selector) => orch
            .fleet
            .recorded_executor_satisfies_selector(executor_id, selector),
        None => Some(true),
    };
    let resident_processes = match db {
        Some(db) if recorded && commit_present => resident_processes(orch, db, job_id).await,
        _ => Vec::new(),
    };
    Some(HomeFacts {
        executor_name: orch.fleet.executor_name_for_text(executor_id),
        satisfies_selector,
        resident_processes,
        cannot_place,
        outdated_protocol,
    })
}

async fn resident_processes(
    orch: &Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
) -> Vec<String> {
    cairn_fleet::residency::job_live_processes(orch, db, job_id, true).await
}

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

fn cannot_hold_refusal(
    ceiling: &cairn_common::executor_protocol::MemoryCeiling,
    cannot_place: &CannotPlace,
    home: &HomeFacts,
) -> String {
    use cairn_common::executor_protocol::describe_gib;
    let processes = match home.resident_processes.as_slice() {
        [only] => format!("{only} is"),
        many => format!("{} are", many.join(", ")),
    };
    format!(
        "this batch commits, and {processes} running in this job's working tree on {machine}, which cannot hold this batch's measured ~{demand} (the most it will ever reserve is {ceiling}). A commit made on {alternative}, which can, would leave that live process on a stale tree. Stop the process, or drop `commit_msg` to run it on {alternative} as a verdict-only batch",
        machine = home.executor_name,
        demand = describe_gib(ceiling.estimate_bytes),
        ceiling = describe_gib(ceiling.ceiling_bytes),
        alternative = cannot_place.alternative_executor_name,
    )
}
