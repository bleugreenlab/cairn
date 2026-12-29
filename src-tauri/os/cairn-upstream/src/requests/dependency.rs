use std::path::Path;

use cairn_common::requests::{DependencyEvidence, DependencyStanding, StackBinding, StackChoice};
use cairn_config::project_settings::ContributionSettings;
use cairn_config::project_source::ConfigRevision;
use cairn_db::storage::upstream_contributions::{self as rows, ContributionRow, ContributionState};
use cairn_vcs::jj::StoreGit;
use serde_json::{json, Value};

use super::{blocking, short};
use cairn_core::models::{StackBase, StackEvidence, UpstreamCut};
use cairn_core_base::storage::LocalDb;

pub(crate) struct Dependency {
    pub base: StackBase,
    pub binding: StackBinding,
    pub state: Option<ContributionState>,
    pub alone: Option<String>,
    pub alone_checks: Vec<(String, Option<bool>)>,
    chosen_by_display: Option<String>,
}

pub(crate) fn landings(cut: &UpstreamCut) -> Vec<String> {
    cut.sources
        .iter()
        .map(|source| source.commit.clone())
        .collect()
}

fn alone_ref(execution_id: &str) -> String {
    format!("refs/cairn/cut-alone/{execution_id}")
}

pub(crate) async fn alone_commit(
    store: &Path,
    upstream_tip: &str,
    landings: Vec<String>,
    execution_id: &str,
) -> Result<Option<String>, String> {
    let (store, tip, anchor) = (
        store.to_path_buf(),
        upstream_tip.to_string(),
        alone_ref(execution_id),
    );
    blocking("cut-alone build", move || {
        let git = StoreGit::of(&store)?;
        let Some(commit) = crate::stack::build(&git, &tip, &landings)? else {
            return Ok(None);
        };
        let anchored = git
            .output(&["rev-parse", "--verify", "--quiet", &anchor])
            .map(|named| named.trim() == commit)
            .unwrap_or(false);
        if !anchored {
            git.output(&["update-ref", &anchor, &commit])?;
        }
        cairn_vcs::import_detached_commit(&store, &commit, "index the cut-alone probe commit")?;
        Ok(Some(commit))
    })
    .await
}

pub(crate) async fn release_alone_ref(store: &Path, execution_id: &str) -> Result<(), String> {
    let (store, anchor) = (store.to_path_buf(), alone_ref(execution_id));
    blocking("cut-alone release", move || {
        StoreGit::of(&store)?.output(&["update-ref", "-d", &anchor])?;
        Ok(())
    })
    .await
}

pub(crate) fn contribution_suites(policy: &ContributionSettings) -> Vec<(String, String)> {
    policy
        .checks
        .iter()
        .map(|check| {
            (
                format!(
                    "{}{}",
                    cairn_config::project_settings::CONTRIBUTION_CHECK_PREFIX,
                    check.name
                ),
                check.command.clone(),
            )
        })
        .collect()
}

async fn alone_outcome(
    db: &LocalDb,
    project_id: &str,
    suite: &str,
    commit: &str,
    hash: &str,
) -> Result<Option<bool>, String> {
    let verdict = db
        .query_opt(
            "SELECT CASE WHEN complete = 1 AND failure_kind IS NULL THEN verdict ELSE '' END
               FROM check_result_observations
              WHERE project_id = ?1 AND check_name = ?2 AND commit_sha = ?3 AND input_hash = ?4
                AND check_semantics_id = ?5
              ORDER BY ran_at DESC, number DESC LIMIT 1",
            cairn_db::turso::params![
                project_id,
                suite,
                commit,
                hash,
                cairn_checkenv::check_semantics_identity()
            ],
            |row| {
                use cairn_core_base::storage::RowExt;
                row.text(0)
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(match verdict.as_deref() {
        Some("passed") => Some(true),
        Some("failed") => Some(false),
        _ => None,
    })
}

pub(crate) fn claimed(outcomes: &[Option<bool>]) -> DependencyEvidence {
    if outcomes.contains(&Some(false)) {
        DependencyEvidence::Verified
    } else if outcomes.iter().all(|outcome| *outcome == Some(true)) {
        DependencyEvidence::Refuted
    } else {
        DependencyEvidence::Pending
    }
}

pub(crate) fn standing(row: Option<&ContributionRow>, built_on: &str) -> DependencyStanding {
    let Some(row) = row else {
        return DependencyStanding::Closed;
    };
    match row.state {
        ContributionState::Merged => DependencyStanding::Merged,
        ContributionState::Closed => DependencyStanding::Closed,
        ContributionState::Open | ContributionState::Draft => match row
            .last_known_head_sha
            .as_deref()
            .map(str::to_ascii_lowercase)
        {
            Some(head) if !head.is_empty() && head != built_on.to_ascii_lowercase() => {
                DependencyStanding::Moved { head }
            }
            _ => DependencyStanding::Open,
        },
    }
}

pub(crate) fn refusal(stack: &StackBinding, upstream: &str) -> Option<String> {
    let named = format!("{upstream}#{}", stack.depends_on);
    let nothing = "nothing was accepted";
    Some(match (&stack.standing, stack.evidence, stack.choice) {
        (DependencyStanding::Merged, _, Some(StackChoice::Wait)) => format!(
            "{named}, which this cut stacks on, has merged; Cairn rebases the cut onto upstream and \
             shows the card again. {nothing}"
        ),
        (DependencyStanding::Merged, _, _) => format!(
            "{named}, which this cut stacks on, has merged. Cairn rebases a cut onto upstream only \
             for a card that waits, so decline this card and file the cut again onto upstream's \
             tip. {nothing}"
        ),
        (DependencyStanding::Closed, _, _) => format!(
            "{named}, which this cut stacks on, was closed without merging, so the cut cannot be \
             opened on it; decline the card. {nothing}"
        ),
        (DependencyStanding::Moved { head }, _, _) => format!(
            "{named}'s head moved from {} to {} after this cut was built on it; the builder \
             rebuilds the cut on its new head. {nothing}",
            short(&stack.dependency_head),
            short(head)
        ),
        (_, DependencyEvidence::Refuted, _) => format!(
            "every contribution check passes on this cut without {named}, so it does not depend \
             on it; the builder cuts it again onto upstream's tip. {nothing}"
        ),
        (_, DependencyEvidence::Pending, _) => format!(
            "the contribution checks that show whether this cut needs {named} have not reported \
             yet; {nothing}"
        ),
        (_, _, None) => format!("choose to stack this cut on {named} or wait for it; {nothing}"),
        (_, _, Some(StackChoice::Wait)) => format!(
            "this card waits for {named} to merge; choose to stack on it instead to accept it now. \
             {nothing}"
        ),
        (_, _, Some(StackChoice::Stack)) => return None,
    })
}

pub(crate) fn depends_on_line(stack: &StackBinding, upstream: &str) -> Option<String> {
    if !stack.stacks() {
        return None;
    }
    let review = match stack.review_last {
        1 => "the last commit".to_string(),
        k => format!("the last {k} commits"),
    };
    Some(format!(
        "Depends on {upstream}#{}; review {review}.",
        stack.depends_on
    ))
}

pub(crate) struct Inputs<'a> {
    pub db: &'a LocalDb,
    pub project_id: &'a str,
    pub request_id: Option<&'a str>,
    pub execution_id: &'a str,
    pub cut: &'a UpstreamCut,
    pub onto: &'a StackBase,
    pub head: &'a str,
    pub store: &'a Path,
    pub cut_upstream_tip: &'a str,
    pub suites: &'a [(String, String)],
    pub governing: &'a ConfigRevision,
}

pub(crate) async fn read(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    inputs: Inputs<'_>,
) -> Result<Dependency, String> {
    let row = rows::get(inputs.db, &inputs.onto.contribution_id)
        .await
        .map_err(|error| error.to_string())?;
    let (store, from, to) = (
        inputs.store.to_path_buf(),
        inputs.onto.head.clone(),
        inputs.head.to_string(),
    );
    let review_last = blocking("review range read", move || {
        let git = StoreGit::of(&store)?;
        let count = git.output(&["rev-list", "--count", &format!("{from}..{to}")])?;
        count
            .trim()
            .parse::<i64>()
            .map_err(|error| format!("git rev-list --count answered `{}`: {error}", count.trim()))
    })
    .await?;
    let (evidence, alone, alone_checks) = match &inputs.onto.evidence {
        StackEvidence::Conflict { .. } => (DependencyEvidence::Conflict, None, Vec::new()),
        StackEvidence::ChecksClaimed => {
            match alone_commit(
                inputs.store,
                inputs.cut_upstream_tip,
                landings(inputs.cut),
                inputs.execution_id,
            )
            .await?
            {
                None => (DependencyEvidence::Verified, None, Vec::new()),
                Some(alone) => {
                    let mut checks = Vec::with_capacity(inputs.suites.len());
                    for (suite, command) in inputs.suites {
                        let hash = cairn_core::execution::check_identity::contribution_input_hash(
                            &alone,
                            suite,
                            command,
                            inputs.governing,
                        );
                        let outcome =
                            alone_outcome(inputs.db, inputs.project_id, suite, &alone, &hash)
                                .await?;
                        checks.push((suite.clone(), outcome));
                    }
                    let outcomes: Vec<Option<bool>> =
                        checks.iter().map(|(_, outcome)| *outcome).collect();
                    (claimed(&outcomes), Some(alone), checks)
                }
            }
        }
    };
    let choice = match inputs.request_id {
        Some(id) => cairn_db::storage::upstream_contribution_open::stack_choice(&orch.db.local, id)
            .await
            .map_err(|error| error.to_string())?,
        None => None,
    };
    let chosen_by_display = match choice.as_ref().and_then(|row| row.appearance.as_ref()) {
        Some(appearance)
            if appearance.evidence().transport
                == cairn_common::identity::AppearanceTransport::RemoteClient =>
        {
            let aliases =
                cairn_core_base::identity::display::principal_aliases(&orch.db.local).await;
            Some(aliases.appearance_label(appearance))
        }
        _ => None,
    };
    Ok(Dependency {
        binding: StackBinding {
            depends_on: inputs.onto.pr_number,
            dependency_head: inputs.onto.head.clone(),
            review_last,
            choice: choice.map(|row| row.choice),
            evidence,
            standing: standing(row.as_ref(), &inputs.onto.head),
        },
        state: row.map(|row| row.state),
        base: inputs.onto.clone(),
        alone,
        alone_checks,
        chosen_by_display,
    })
}

impl Dependency {
    pub(crate) fn document(&self) -> Value {
        let base = &self.base;
        let evidence = match &base.evidence {
            StackEvidence::Conflict { at, paths } => json!({
                "kind": "conflict",
                "at": at,
                "paths": paths,
            }),
            StackEvidence::ChecksClaimed => json!({
                "kind": "checks",
                "status": match self.binding.evidence {
                    DependencyEvidence::Verified => "verified",
                    DependencyEvidence::Refuted => "refuted",
                    _ => "pending",
                },
                "commit": self.alone,
                "checks": self.alone_checks.iter().map(|(suite, outcome)| json!({
                    "name": suite.strip_prefix(cairn_config::project_settings::CONTRIBUTION_CHECK_PREFIX).unwrap_or(suite),
                    "status": match outcome {
                        Some(true) => "passed",
                        Some(false) => "failed",
                        None => "pending",
                    },
                })).collect::<Vec<_>>(),
            }),
        };
        let (moved, current_head) = match &self.binding.standing {
            DependencyStanding::Moved { head } => (true, Some(head.clone())),
            _ => (false, None),
        };
        json!({
            "repository": base.upstream_full_name,
            "number": base.pr_number,
            "url": format!("https://github.com/{}/pull/{}", base.upstream_full_name, base.pr_number),
            "headRef": base.head_ref,
            "head": base.head,
            "state": self.state.map(ContributionState::as_str),
            "stillOpen": matches!(self.state, Some(ContributionState::Open | ContributionState::Draft)),
            "moved": moved,
            "currentHead": current_head,
            "evidence": evidence,
            "commitsToReview": self.binding.review_last,
            "choice": self.binding.choice.map(StackChoice::as_str),
            "chosenByDisplay": self.chosen_by_display,
            "offers": self.binding.offers_choice(),
            "blocker": refusal(&self.binding, &base.upstream_full_name),
        })
    }

    pub(crate) fn filer_notice(&self, request_uri: &str) -> Option<(String, String)> {
        let named = self.base.display();
        match (&self.binding.standing, self.binding.evidence) {
            (DependencyStanding::Closed, _) => Some((
                format!("stack-closed:{request_uri}:{}", self.base.head),
                format!(
                    "Operator request {request_uri} cannot be accepted: {named}, which this cut \
                     stacks on, was closed without merging. The operator declines the card; cut \
                     the work again onto upstream's tip if it is still wanted."
                ),
            )),
            (DependencyStanding::Moved { head }, _) => Some((
                format!("stack-moved:{request_uri}:{head}"),
                format!(
                    "Operator request {request_uri} cannot be accepted: {named}'s head moved from {} \
                     to {} after this cut was built on it. Rebuild the cut on {named}'s current \
                     head.",
                    short(&self.base.head),
                    short(head)
                ),
            )),
            (_, DependencyEvidence::Refuted) => Some((
                format!("stack-refuted:{request_uri}:{}", self.base.head),
                format!(
                    "Operator request {request_uri} cannot be accepted: every contribution check \
                     passes on this cut without {named}, so it does not depend on it. Cut it again \
                     without `cutOnto`, onto upstream's tip."
                ),
            )),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn binding() -> StackBinding {
        StackBinding {
            depends_on: 12,
            dependency_head: "a".repeat(40),
            review_last: 2,
            choice: Some(StackChoice::Stack),
            evidence: DependencyEvidence::Conflict,
            standing: DependencyStanding::Open,
        }
    }

    #[test]
    fn a_check_failing_alone_verifies_the_claim_and_all_passing_refutes_it() {
        assert_eq!(
            claimed(&[Some(true), Some(false)]),
            DependencyEvidence::Verified
        );
        assert_eq!(claimed(&[None, Some(false)]), DependencyEvidence::Verified);
        assert_eq!(claimed(&[Some(true), None]), DependencyEvidence::Pending);
        assert_eq!(
            claimed(&[Some(true), Some(true)]),
            DependencyEvidence::Refuted
        );
        assert_eq!(claimed(&[]), DependencyEvidence::Refuted);
    }

    #[test]
    fn only_a_stacked_standing_dependency_names_itself_in_the_body() {
        let mut stack = binding();
        assert_eq!(
            depends_on_line(&stack, "up/repo").as_deref(),
            Some("Depends on up/repo#12; review the last 2 commits.")
        );
        stack.review_last = 1;
        assert_eq!(
            depends_on_line(&stack, "up/repo").as_deref(),
            Some("Depends on up/repo#12; review the last commit.")
        );
        stack.choice = Some(StackChoice::Wait);
        assert_eq!(depends_on_line(&stack, "up/repo"), None);
    }
}
