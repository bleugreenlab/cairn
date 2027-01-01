use cairn_core::execution::checks_status::{armed_merge_checks_at_head, current_base_conflict};
use cairn_core::execution::recipe::prepare_issue_launch;
use cairn_core::internal::orchestrator::landing::batch_facts;
use cairn_core::models::{ExecutionChoice, ExecutionSettings};
use cairn_core_base::batch_merge_members::{BatchMember, MemberStatus};
use cairn_core_base::merge_batches::{self as batches, MergeBatch};

use super::{standing_residues, BatchPull, Project};

const PLAYBOOK: &str = include_str!("remediation.md");

pub(super) async fn begin(
    project: &Project<'_>,
    batch: &MergeBatch,
    issue: &str,
    members: &[BatchMember],
    pull: &BatchPull,
) -> Result<(), String> {
    let execution = cairn_common::ids::mint_child(issue);
    if !batches::record_remediation(&project.db, &batch.id, &execution).await? {
        return Ok(());
    }
    project.changed("merge_batches");
    start(project, batch, issue, &execution, members, pull).await
}

pub(super) async fn start(
    project: &Project<'_>,
    batch: &MergeBatch,
    issue: &str,
    execution: &str,
    members: &[BatchMember],
    pull: &BatchPull,
) -> Result<(), String> {
    let launched = launch(project, batch, issue, execution, members, pull).await;
    if let Err(error) = &launched {
        let text = format!(
            "{} needs a builder, and its execution did not start: {error}. Cairn tries again each \
             minute, and no other batch starts until this one lands or closes.",
            project.address(issue).await?
        );
        project
            .tell_parent(batch, &format!("batch-builder:{execution}"), &text)
            .await;
    }
    launched
}

async fn launch(
    project: &Project<'_>,
    batch: &MergeBatch,
    issue: &str,
    execution: &str,
    members: &[BatchMember],
    pull: &BatchPull,
) -> Result<(), String> {
    // WHY: a plan waits for someone to confirm it, and no other batch starts until this one ends.
    let settings = ExecutionSettings {
        addons: Some(ExecutionChoice::Value(Vec::new())),
        ..ExecutionSettings::default()
    };
    let (recipe, mut snapshot) = prepare_issue_launch(
        project.orch,
        Some(issue),
        project.id,
        &settings.into(),
        None,
        None,
        None,
    )
    .await?;
    snapshot.adopted_branch = Some(batch.branch.clone());
    let owner = snapshot
        .recipe
        .nodes
        .iter()
        .find(|node| cairn_workflow::inputs::is_delivery_node(&snapshot, &node.id))
        .and_then(|node| node.agent_config.as_ref())
        .and_then(|config| config.agent_config_id.clone())
        .ok_or("the project's default execution has no agent that delivers a pull request")?;
    let problem = problem(project, batch, members, pull).await?;
    let table = member_table(project, members).await?;
    let tip = batch_facts::target_tip(project.orch, project.id, &project.target).await?;
    let base = batch_facts::fork_point(project.orch, project.id, &pull.head, &tip)
        .await?
        .ok_or_else(|| format!("`{}` does not start from `{}`", pull.head, project.target))?;
    let prompt = render(&[
        ("branch", &batch.branch),
        ("target", &project.target),
        ("head", &pull.head),
        ("base", &base),
        ("problem", &problem),
        ("members", &table),
    ]);
    let agent = snapshot
        .agents
        .get_mut(&owner)
        .ok_or("the delivering agent has no snapshot")?;
    agent.prompt.push_str(&format!("\n\n{prompt}"));
    // WHY: a snapshot refresh would otherwise replace the prompt with the agent's own.
    agent.edited_keys.insert("prompt".to_string());
    project.launch(execution, issue, (recipe, snapshot)).await
}

async fn problem(
    project: &Project<'_>,
    batch: &MergeBatch,
    members: &[BatchMember],
    pull: &BatchPull,
) -> Result<String, String> {
    let mut lines = Vec::new();
    let home = cairn_db::lineage::home_uri_for_job(&project.db, &pull.job_id)
        .await
        .map_err(|error| error.to_string())?
        .unwrap_or_else(|| pull.job_id.clone());
    let checks = armed_merge_checks_at_head(project.orch, &pull.job_id, &pull.head).await?;
    for suite in checks.failed {
        lines.push(format!(
            "- `{suite}` failed at `{}`. Read it at {home}/checks/{suite}.",
            pull.head
        ));
    }
    if let Some(conflict) = current_base_conflict(project.orch, &pull.job_id).await {
        lines.push(format!(
            "- The branch conflicts with `{}`. Resolve it through `cairn:~/rebase`.\n\n{conflict}",
            project.target
        ));
    }
    for (member, _) in standing_residues(project.orch, batch, members, &pull.head, None).await? {
        lines.push(format!(
            "- Commit `{}` belongs to a pull request that left this batch, and removing it \
             conflicts with later work. Revert it by hand. The batch can merge once the lines it \
             changed read as they did before it, or its files match `{}`.",
            member.squash_commit_sha.as_deref().unwrap_or_default(),
            project.target
        ));
    }
    if lines.is_empty() {
        lines
            .push("- The merge was refused. Read this issue's pull request for the reason.".into());
    }
    Ok(lines.join("\n"))
}

async fn member_table(project: &Project<'_>, members: &[BatchMember]) -> Result<String, String> {
    let mut lines = Vec::new();
    for member in members
        .iter()
        .filter(|member| member.status == MemberStatus::Sealed)
    {
        lines.push(format!(
            "{}, sealed as `{}`",
            project.describe(member).await?,
            member.squash_commit_sha.as_deref().unwrap_or_default()
        ));
    }
    Ok(lines.join("\n"))
}

fn render(values: &[(&str, &str)]) -> String {
    values
        .iter()
        .fold(PLAYBOOK.to_owned(), |text, (name, value)| {
            text.replace(&format!("{{{{{name}}}}}"), value)
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_playbook_is_filled_and_checks_the_batchs_own_base_before_any_revert() {
        let text = render(&[
            ("branch", "batch/p-1"),
            ("target", "trunk"),
            ("head", "cafe"),
            ("base", "f00d"),
            ("problem", "- `rust-tests` failed"),
            ("members", "- One: sealed"),
        ]);
        assert!(!text.contains("{{"), "{text}");
        let at = |needle: &str| {
            text.find(needle)
                .unwrap_or_else(|| panic!("{needle}: {text}"))
        };
        assert!(at("cairn:@/check-results/f00d?") < at("git revert"));
        let mut words = text.split(|c: char| !c.is_alphanumeric());
        assert!(!words.any(|word| word == "main"), "{text}");
        assert!(at("git revert") < at("cancel_merge"));
    }
}
