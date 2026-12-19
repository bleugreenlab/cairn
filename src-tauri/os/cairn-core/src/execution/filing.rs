//! Programmatic execution start via an issue's executions collection.
//!
//! Appending `{recipe?, branch?, continuity?, contribution?, lifecycle?, overrides?, after?}`
//! to `cairn://p/PROJECT/NUMBER/executions` starts a new execution,
//! on the named recipe or, with none named, on the one Cairn resolves
//! (`execution::recipe_resolution`). This is the external-driver entry point:
//! it shares
//! the same start sequence as the user-facing Tauri command
//! (`start_recipe_execution_and_advance`) and stamps `initiated_via="external"`
//! attribution on the snapshot. Local-secret auth (which already gates every
//! `write`) is the authorization — there is no separate user-only guard.

use cairn_common::protocol::CallbackRequest;
use cairn_db::turso::params;

use crate::models::AgentSnapshot;
#[cfg(test)]
use crate::models::ExecutionSnapshot;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, LocalDb, RowExt};

/// Resolve `(project_id, issue_id, title)` for a project key + issue number.
pub(crate) async fn resolve_project_and_issue(
    db: &LocalDb,
    project_key: &str,
    number: i32,
) -> Result<(String, String, String), String> {
    let key = cairn_uri::canonical_project(project_key);
    let resolved = db
        .read(|conn| {
            let key = key.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT p.id, i.id, i.title
                         FROM projects p
                         JOIN issues i ON i.project_id = p.id
                         WHERE p.key = ?1 AND i.number = ?2
                         LIMIT 1",
                        params![key.as_str(), number],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok::<_, DbError>(Some((row.text(0)?, row.text(1)?, row.text(2)?))),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|e| e.to_string())?;
    resolved.ok_or_else(|| format!("Issue {}/{} not found", key, number))
}

/// Validate the launch a new issue would make before filing it.
pub async fn check_create_launch(
    orch: &Orchestrator,
    project_id: &str,
    recipe: &str,
    customization: Option<crate::models::LaunchCustomization>,
    branch_target: Option<crate::models::BranchTarget>,
    continuity: Option<crate::models::Continuity>,
    upstream: Option<crate::upstream_contributions::UpstreamKind>,
) -> Result<(), String> {
    crate::execution::recipe::check_issue_launch(
        orch,
        None,
        recipe,
        project_id,
        customization,
        branch_target,
        continuity,
        upstream,
    )
    .await
}

/// Facts for continuing work without reopening its original issue.
pub struct ResolvedFiling {
    /// The resolved issue's id: a successor's filing receipt leaves it out.
    pub issue_id: String,
    pub title: String,
    pub parent: Option<String>,
    pub stewards_contribution: bool,
    pub resolution: &'static str,
    pub continuity: crate::models::Continuity,
    pub start: String,
}

/// Uses the same timestamp predicate that excludes release on resolved issues.
pub async fn resolved_filing(
    orch: &Orchestrator,
    project_key: &str,
    number: i32,
) -> Result<Option<ResolvedFiling>, String> {
    let db = orch.db.for_project(project_key).await;
    let key = cairn_uri::canonical_project(project_key);
    db.read(move |conn| {
        let key = key.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    concat!(
                        "SELECT resolved_issue.id, resolved_issue.title,
                            resolved_issue.merged_at IS NOT NULL, parent.number, t.name,
                            resolved_issue.done_at IS NOT NULL
                     FROM issues resolved_issue
                     JOIN projects p ON p.id = resolved_issue.project_id
                     LEFT JOIN issues parent ON parent.id = resolved_issue.parent_issue_id
                     LEFT JOIN threads t ON t.id = resolved_issue.parent_thread_id
                     WHERE p.key = ?1 AND resolved_issue.number = ?2 AND ",
                        cairn_db::resolved_issue_sql!()
                    ),
                    params![key.as_str(), number],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let id = row.text(0)?;
            let title = row.text(1)?;
            let merged = row.i64(2)? != 0;
            let done = row.i64(5)? != 0;
            let parent = match (row.opt_i64(3)?, row.opt_text(4)?) {
                (Some(number), _) => Some(cairn_uri::build_issue_uri(&key, number as i32)),
                (_, Some(thread)) => Some(format!("cairn://p/{key}/{thread}")),
                _ => None,
            };
            let mut continuity = crate::models::Continuity::Clean;
            let mut start = "the base branch".to_string();
            if !merged {
                let mut heads = conn
                    .query(
                        "SELECT e.seq, j.uri_segment, j.branch
                     FROM jobs j JOIN executions e ON e.id = j.execution_id
                     WHERE j.issue_id = ?1 AND j.parent_job_id IS NULL
                       AND j.branch IS NOT NULL AND j.branch != ''
                     ORDER BY e.seq DESC, j.created_at DESC, j.id DESC LIMIT 1",
                        params![id.as_str()],
                    )
                    .await?;
                if let Some(head) = heads.next().await? {
                    let branch = head.text(2)?;
                    let coordinate = match (head.opt_i64(0)?, head.opt_text(1)?) {
                        (Some(seq), Some(segment)) => {
                            cairn_uri::build_node_uri(&key, number, seq as i32, &segment)
                        }
                        _ => branch.clone(),
                    };
                    start = format!("head of `{branch}` ({coordinate})");
                    continuity = crate::models::Continuity::From(coordinate);
                }
            }
            let stewards_contribution =
                crate::upstream_contributions::filing::remembered_conn(conn, &id)
                    .await?
                    .is_some();
            Ok(Some(ResolvedFiling {
                issue_id: id,
                title,
                parent,
                stewards_contribution,
                // Done work landed nothing, so like closed work it continues
                // from its branch head, which teardown keeps.
                resolution: if merged {
                    "merged"
                } else if done {
                    "done"
                } else {
                    "closed"
                },
                continuity,
                start,
            }))
        })
    })
    .await
    .map_err(|error| error.to_string())
}

/// What an execution create files besides its launch options: the recipe it
/// resolved and why, and who filed it with what, for the reply and the
/// resolution record.
pub struct ExecutionFiling {
    pub(crate) prepared: Option<Box<(crate::models::Recipe, crate::models::ExecutionSnapshot)>>,
    pub contract: Option<crate::models::RequestedExecution>,
    pub principal: Option<crate::execution::gates::cancellation::Actor>,
    pub resolution: crate::execution::recipe_resolution::RecipeResolution,
    pub creator: crate::execution::recipe_resolution::ResolutionCreator,
    /// The `overrides` exactly as the creator wrote them.
    pub overrides_filed: Option<serde_json::Value>,
}

impl ExecutionFiling {
    fn contract_customization(&self) -> Option<crate::models::LaunchCustomization> {
        self.contract
            .clone()
            .map(crate::models::LaunchCustomization::Contract)
    }
}
/// Resolve the recipe an execution create on issue `number` starts: `named`
/// exactly, or Cairn's choice when it is `None`.
pub async fn resolve_filing(
    orch: &Orchestrator,
    project_key: &str,
    number: i32,
    named: Option<&str>,
    creator: crate::execution::recipe_resolution::ResolutionCreator,
    overrides_filed: Option<serde_json::Value>,
) -> Result<ExecutionFiling, String> {
    resolve_contract_filing(
        orch,
        project_key,
        number,
        named,
        None,
        creator,
        overrides_filed,
    )
    .await
}

pub async fn resolve_contract_filing(
    orch: &Orchestrator,
    project_key: &str,
    number: i32,
    named: Option<&str>,
    contract: Option<crate::models::RequestedExecution>,
    creator: crate::execution::recipe_resolution::ResolutionCreator,
    overrides_filed: Option<serde_json::Value>,
) -> Result<ExecutionFiling, String> {
    let owning_db = orch.db.for_project(project_key).await;
    let (project_id, issue_id, _) =
        resolve_project_and_issue(&owning_db, project_key, number).await?;
    let facts = crate::execution::recipe_resolution::issue_facts(&owning_db, &issue_id).await?;
    let resolution = if contract
        .as_ref()
        .is_some_and(|contract| contract.preset.is_none())
    {
        crate::execution::recipe_resolution::RecipeResolution::declarative()
    } else {
        crate::execution::recipe_resolution::resolve_execution_recipe(
            orch,
            &project_id,
            &facts,
            named,
        )
        .await?
    };
    Ok(ExecutionFiling {
        prepared: None,
        contract,
        principal: None,
        resolution,
        creator,
        overrides_filed,
    })
}

/// Whether filing `filing` on issue `number` would get past the launch's
/// configuration checks (the recipe loads and is enabled, the overrides
/// compile, the branch target is one it declares), without filing anything.
#[allow(clippy::too_many_arguments)]
pub async fn check_filing(
    orch: &Orchestrator,
    project_key: &str,
    number: i32,
    filing: &ExecutionFiling,
    overrides: Option<&crate::models::LaunchDeltas>,
    branch_target: Option<crate::models::BranchTarget>,
    continuity: Option<crate::models::Continuity>,
    upstream: Option<crate::upstream_contributions::UpstreamKind>,
) -> Result<(), String> {
    let owning_db = orch.db.for_project(project_key).await;
    let (project_id, issue_id, _) =
        resolve_project_and_issue(&owning_db, project_key, number).await?;
    crate::execution::recipe::check_issue_launch(
        orch,
        Some(&issue_id),
        &filing.resolution.recipe,
        &project_id,
        filing.contract_customization().or_else(|| {
            overrides
                .cloned()
                .map(crate::models::LaunchCustomization::Deltas)
        }),
        branch_target,
        continuity,
        upstream,
    )
    .await
}

/// Where a just-filed execution stands in this runner's run queue, as one
/// plain sentence: `running 4/25`, or queued with its place in line. Empty
/// when it takes no room yet, when the queue cannot be read, or when it does
/// not hold it (another runner owns it, or it is parked); the filing stands
/// either way. Never the stored rank.
async fn queue_standing(orch: &Orchestrator, execution_id: &str) -> String {
    let state = match crate::execution::queue::read(orch).await {
        Ok(state) => state,
        Err(error) => {
            log::warn!("run queue unreadable after filing execution {execution_id}: {error}");
            return String::new();
        }
    };
    state
        .item(execution_id)
        .map(standing_sentence)
        .unwrap_or_default()
}

/// The queue's own state phrase for a just-filed execution (`running 4/25`,
/// `queued 3`), when this runner's queue holds it.
async fn queue_state(orch: &Orchestrator, execution_id: &str) -> Option<String> {
    let state = crate::execution::queue::read(orch).await.ok()?;
    state.item(execution_id).map(|item| item.state(None))
}

/// The filing record's coarse state, from the queue's phrase.
fn coarse_state(phrase: &str) -> String {
    ["running", "queued", "held"]
        .into_iter()
        .find(|state| phrase.starts_with(state))
        .map_or_else(|| phrase.to_string(), str::to_string)
}

fn standing_sentence(item: &crate::execution::queue::QueueItem) -> String {
    if item.runs {
        format!(" It is {}.", item.state(None))
    } else if item.in_line().is_some() {
        format!(" {}.", item.queued_label())
    } else {
        String::new()
    }
}

/// The reply's resolution block: the recipe and why, what it ends in (`ends`,
/// from [`recipe_end_line`](crate::execution::recipe_resolution::recipe_end_line)),
/// one line per agent step, and the ways to change it.
///
/// The fix hint is keyed to each step's state, so following it changes what
/// runs. A step that has not launched and is not pinned selects within its
/// snapshot's `models` at its own launch, so a `models` patch steers it. A
/// step that has launched never selects again, and a pin wins over `models`,
/// so either one moves only by a `selection` patch, which reaches it from its
/// next turn.
pub fn resolution_lines(
    filing: &ExecutionFiling,
    ends: Option<String>,
    steps: &Result<Vec<crate::execution::launch_preview::StepPreview>, String>,
    issue_uri: &str,
    seq: i32,
) -> String {
    use crate::execution::launch_preview::StepPick;
    let mut lines = vec![filing.resolution.line()];
    lines.extend(ends);
    match steps {
        Ok(steps) => lines.extend(steps.iter().map(|step| step.line())),
        Err(error) => lines.push(format!("preview unavailable: {error}")),
    }
    let execution_uri = format!("{issue_uri}/executions/{seq}");
    let mut fixes = Vec::new();
    match steps {
        Ok(steps) => {
            let selects = |step: &&crate::execution::launch_preview::StepPreview| {
                step.pin.is_none() && !matches!(step.pick, Ok(StepPick::Chosen(_)))
            };
            if let Some(agent) = steps
                .iter()
                .filter(selects)
                .find_map(|step| step.agent_id.as_deref())
            {
                fixes.push(format!(
                    "change a step: patch {execution_uri} \
                     {{agent:\"{agent}\",snapshot:{{models:[...]}}}}"
                ));
            }
            if let Some(agent) = steps
                .iter()
                .filter(|step| !selects(step))
                .find_map(|step| step.agent_id.as_deref())
            {
                fixes.push(format!(
                    "move a launched or pinned step: patch {execution_uri} \
                     {{agent:\"{agent}\",snapshot:{{selection:{{backend:\"<provider>\",model:\"<model>\"}}}}}} \
                     (from its next turn)"
                ));
            }
        }
        // Without a preview the steps' state is unknown; `models` is what a
        // step that has not launched reads.
        Err(_) => fixes.push(format!(
            "change a step: patch {execution_uri} {{agent:\"<agent>\",snapshot:{{models:[...]}}}}"
        )),
    }
    let agent = steps
        .as_ref()
        .ok()
        .and_then(|steps| steps.iter().find_map(|step| step.agent_id.clone()))
        .unwrap_or_else(|| "<agent>".to_string());
    // The re-run names its recipe, so a re-append cannot drift to whatever
    // the default has become.
    fixes.push(format!(
        "re-run: append {{recipe:\"{recipe}\",overrides:{{agents:{{{agent}:{{models:[...]}}}}}}}} \
         to {issue_uri}/executions (supersedes execution {seq})",
        recipe = filing.resolution.recipe
    ));
    lines.push(fixes.join(" · "));
    lines.join("\n")
}

/// What starting an execution did, rendered for each door that starts one.
pub struct StartedExecution {
    /// The executions-collection reply: the launch, where it stands, and the
    /// resolution block with the ways to change it.
    pub account: String,
    /// The issue-filing reply: one sentence naming the issue, its recipe and
    /// where it stands, then only what the filer may need to act on. The
    /// reference material the account carries lives in the affordances of
    /// the issues collection and in the execution's own read.
    pub filing: String,
    /// The filing reply's `data.execution`: `{uri, recipe, state, agent,
    /// model}`, where `agent` and `model` are the first agent step's and
    /// `state` is the execution's at filing.
    pub record: serde_json::Value,
    /// The launched execution as inserted, for a door that answers with the
    /// typed model.
    pub execution: crate::models::Execution,
}

/// Start a new execution for an issue from an append to its executions
/// collection, returning the caller-facing account of what the launch did.
///
/// Every account carries the resolution: the recipe and why, what each step
/// would run now, and how to change either. The execution is durable before
/// any of that is computed, so a preview that fails says so on one line
/// rather than refusing the write.
#[allow(clippy::too_many_arguments)]
pub async fn start_execution_from_collection(
    orch: &Orchestrator,
    project_key: &str,
    number: i32,
    filing: ExecutionFiling,
    branch_target: Option<crate::models::BranchTarget>,
    continuity: Option<crate::models::Continuity>,
    overrides: Option<crate::models::LaunchDeltas>,
    intent: crate::execution::recipe::LaunchIntent,
    after: Vec<crate::routes::TriggerClause>,
) -> Result<String, String> {
    start_execution(
        orch,
        project_key,
        number,
        filing,
        branch_target,
        continuity,
        overrides,
        intent,
        after,
        None::<crate::upstream_contributions::UpstreamLaunch>,
    )
    .await
    .map(|started| started.account)
}

/// [`start_execution_from_collection`], answering with every rendering of
/// what the launch did.
#[allow(clippy::too_many_arguments)]
pub async fn start_execution(
    orch: &Orchestrator,
    project_key: &str,
    number: i32,
    filing: ExecutionFiling,
    branch_target: Option<crate::models::BranchTarget>,
    continuity: Option<crate::models::Continuity>,
    overrides: Option<crate::models::LaunchDeltas>,
    intent: crate::execution::recipe::LaunchIntent,
    after: Vec<crate::routes::TriggerClause>,
    upstream: Option<impl Into<crate::upstream_contributions::UpstreamLaunch>>,
) -> Result<StartedExecution, String> {
    start_execution_placed(
        orch,
        project_key,
        number,
        filing,
        branch_target,
        continuity,
        overrides.map(crate::models::LaunchCustomization::Deltas),
        intent,
        after,
        upstream.map(Into::into),
        Some("external"),
        crate::execution::recipe::LaunchPlacement::default(),
    )
    .await
}

/// [`start_execution`] with any launch customization (the composer's
/// finished graph as well as an agent's deltas), its own `initiated_via`
/// stamp, and the machine and initiator the launch is placed on.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_execution_placed(
    orch: &Orchestrator,
    project_key: &str,
    number: i32,
    mut filing: ExecutionFiling,
    branch_target: Option<crate::models::BranchTarget>,
    continuity: Option<crate::models::Continuity>,
    customization: Option<crate::models::LaunchCustomization>,
    intent: crate::execution::recipe::LaunchIntent,
    after: Vec<crate::routes::TriggerClause>,
    upstream: Option<crate::upstream_contributions::UpstreamLaunch>,
    initiated_via: Option<&str>,
    placement: crate::execution::recipe::LaunchPlacement,
) -> Result<StartedExecution, String> {
    // Route the issue lookup to the database that OWNS the project: a team
    // project's issue rows live wholly in its synced replica (CAIRN-2181), so
    // resolving against the private DB would never find a team issue and the
    // execution would never start — the create-then-start half of team memory
    // triage (CAIRN-2587). `for_project` is a strict no-op for a local project.
    let owning_db = orch.db.for_project(project_key).await;
    let (project_id, issue_id, title) =
        resolve_project_and_issue(&owning_db, project_key, number).await?;
    let key = cairn_uri::canonical_project(project_key);
    let recipe = Some(filing.resolution.recipe.as_str());
    let customization = if let Some(prepared) = filing.prepared.take() {
        Some(crate::models::LaunchCustomization::Prepared(prepared))
    } else {
        match (&filing.contract, customization) {
            (Some(_), Some(_)) => {
                return Err("Execution settings cannot be combined with graph overrides".into())
            }
            (Some(contract), None) => Some(crate::models::LaunchCustomization::Contract(
                contract.clone(),
            )),
            (None, None)
                if filing.resolution.source
                    != crate::execution::recipe_resolution::RecipeSource::Named =>
            {
                Some(crate::models::LaunchCustomization::Contract(
                    Default::default(),
                ))
            }
            (None, customization) => customization,
        }
    };

    // Read BEFORE the launch: after it, the prior canonical execution is
    // superseded and this would resolve to the new one. Only a launch that will
    // actually fence something has a prior attempt to report — a parallel
    // alternative supersedes nothing by declaration, an automatic trigger
    // nothing by authority.
    let superseded = if matches!(intent, crate::execution::recipe::LaunchIntent::NewAttempt) {
        canonical_execution(&owning_db, &issue_id).await
    } else {
        None
    };

    let launched = crate::execution::recipe::start_recipe_execution_and_advance_attributed(
        orch,
        &issue_id,
        recipe,
        &project_id,
        initiated_via,
        branch_target,
        continuity,
        customization,
        crate::models::TriggerType::Manual,
        intent,
        &after,
        filing.principal.clone(),
        crate::execution::recipe::FilingCapture::Caller,
        upstream,
        placement,
    )
    .await?;
    let execution = launched.execution;

    // Creation-time evaluation: a gate filed after something that has already
    // happened releases now, not on an event long past. The execution row is
    // durable either way, so a failed evaluation is the next tick's to retry,
    // not this write's to refuse.
    let evaluation = match execution.status {
        crate::models::ExecutionStatus::Held => Some(
            crate::execution::gates::sweep::evaluate_execution(orch, &execution.id)
                .await
                .unwrap_or_else(|error| {
                    log::warn!(
                        "held execution {} could not be evaluated at creation: {error}",
                        execution.id
                    );
                    Default::default()
                }),
        ),
        _ => None,
    };

    // Wake any in-flight `watch` so the driving loop re-derives state promptly.
    orch.wake_for_issue(&issue_id).await;

    let issue_uri = cairn_uri::build_issue_uri(&key, number);
    let seq = execution.seq.unwrap_or(0);

    let steps = crate::execution::launch_preview::preview_execution(
        orch,
        &owning_db,
        &execution.id,
        &project_id,
    )
    .await;
    let preview = match &steps {
        Ok(steps) => serde_json::Value::Array(steps.iter().map(|step| step.to_json()).collect()),
        Err(error) => serde_json::json!([{ "error": error }]),
    };
    if let Err(error) = crate::execution::recipe_resolution::record_resolution(
        &owning_db,
        crate::execution::recipe_resolution::ResolutionRecord {
            resolution: &filing.resolution,
            project_id: &project_id,
            issue_id: &issue_id,
            execution_id: &execution.id,
            creator: &filing.creator,
            overrides: filing.overrides_filed.as_ref(),
            preview: &preview,
            supersedes_execution_id: superseded.as_ref().map(|(id, _)| id.as_str()),
        },
    )
    .await
    {
        log::warn!(
            "execution {} started without its resolution record: {error}",
            execution.id
        );
    }
    let ends =
        match crate::execution::launch_preview::execution_recipe(&owning_db, &execution.id).await {
            Ok(recipe) => Some(crate::execution::recipe_resolution::recipe_end_line(
                &recipe, &key,
            )),
            Err(error) => {
                log::warn!(
                    "execution {} filed without its end line: {error}",
                    execution.id
                );
                None
            }
        };
    let first_step = steps
        .as_ref()
        .ok()
        .and_then(|steps| steps.iter().find(|step| step.agent_id.is_some()));
    let (first_agent, first_model) = (
        first_step.and_then(|step| step.agent_id.clone()),
        first_step.and_then(|step| step.model()),
    );
    let mut resolved = resolution_lines(&filing, ends, &steps, &issue_uri, seq);
    let mut replaced_lines = Vec::new();
    for replaced in &launched.superseded_execution_ids {
        let replaced_seq = owning_db
            .query_opt_i64(
                "SELECT seq FROM executions WHERE id = ?1",
                (replaced.clone(),),
            )
            .await
            .map_err(|error| error.to_string())?;
        if let Some(replaced_seq) = replaced_seq {
            replaced_lines.push(format!(
                "Replaced execution snapshot {issue_uri}/executions/{replaced_seq}; it cannot start or resume."
            ));
        }
    }
    for line in &replaced_lines {
        resolved.push('\n');
        resolved.push_str(line);
    }
    let superseded = superseded.map(|(_, seq)| seq);
    let held = evaluation
        .as_ref()
        .filter(|evaluation| !evaluation.released);
    let held_until = held
        .filter(|evaluation| !evaluation.waiting.is_empty())
        .map(|evaluation| format!("after {}", evaluation.waiting.join("; after ")));
    // Capture only the snapshot used by this reply, after creation-time release.
    // Held filings need the same overlap check as filings that join the queue.
    let snapshot = crate::execution::placement::filing::filed_held(
        orch,
        &execution.id,
        &project_id,
        held_until.clone(),
    )
    .await;

    // The issue-filing reply and its record. Without a snapshot (its capture
    // missed the shared deadline) the queue's own phrase stands in.
    let standing = match (held, &snapshot) {
        (Some(_), _) => Some(crate::execution::placement::filing::held_standing(
            held_until.as_deref(),
        )),
        (None, Some(snapshot)) => Some(snapshot.state.clone()),
        (None, None) => queue_state(orch, &execution.id).await,
    };
    let mut filing_reply = match &snapshot {
        Some(snapshot) => format!("Filed {}", snapshot.filing_line()),
        None => format!(
            "Filed {key}/{number} on recipe {}{}.",
            execution.recipe_id,
            standing
                .as_deref()
                .map(|standing| format!("; it is {standing}"))
                .unwrap_or_default()
        ),
    };
    // A former recipe name carried to its current recipe opens both replies.
    let renamed = filing
        .resolution
        .renamed_line()
        .map(|line| format!("{line}\n"))
        .unwrap_or_default();
    filing_reply.insert_str(0, &renamed);
    if let Some(foreclosed) = held
        .map(|evaluation| evaluation.foreclosed.len())
        .filter(|n| *n > 0)
    {
        filing_reply.push_str(&format!(
            " {foreclosed} of its gates can never be satisfied as written; the filing thread \
             has been told."
        ));
    }
    for line in &replaced_lines {
        filing_reply.push(' ');
        filing_reply.push_str(line);
    }
    let record = serde_json::json!({
        "uri": format!("{issue_uri}/executions/{seq}"),
        "recipe": execution.recipe_id,
        "state": standing.as_deref().map(coarse_state),
        "agent": first_agent,
        "model": first_model,
    });
    let started = |account: String| StartedExecution {
        account,
        filing: filing_reply.clone(),
        record: record.clone(),
        execution: execution.clone(),
    };

    if let Some(evaluation) = held {
        let held = held_filing_summary(
            &format!("{key}/{number} \"{title}\""),
            seq,
            &execution.recipe_id,
            &issue_uri,
            evaluation,
            matches!(intent, crate::execution::recipe::LaunchIntent::NewAttempt)
                .then_some(superseded),
        );
        let overlap = snapshot
            .map(|snapshot| format!("\n{}", snapshot.line()))
            .unwrap_or_default();
        return Ok(started(format!("{renamed}{held}{overlap}\n{resolved}")));
    }
    // Say what starting this did to the issue's lineage. Starting an ordinary
    // execution IS the supersede decision, so the result has to report it — the
    // caller does not get a second chance to notice (CAIRN-4665).
    let lineage = match superseded {
        Some(prior) => format!(
            " It supersedes execution {}, whose nodes are fenced: they take no further turns and \
             their effects are refused.",
            prior
        ),
        None if matches!(
            intent,
            crate::execution::recipe::LaunchIntent::ParallelAlternative
        ) =>
        {
            " It is a declared parallel alternative and does not claim to be this issue's \
             implementation."
                .to_string()
        }
        None => String::new(),
    };
    let queued = match snapshot {
        Some(snapshot) => format!(" {}", snapshot.line()),
        None => queue_standing(orch, &execution.id).await,
    };
    Ok(started(format!(
        "{}Started execution {} for {}/{} \"{}\" (recipe '{}').{}{} Watch {} for attention.\n{}",
        renamed, seq, key, number, title, execution.recipe_id, lineage, queued, issue_uri, resolved
    )))
}

/// What filing a held execution reports: that it is held, what it waits on and
/// what the evidence says about each gate, what it will do to the issue's
/// attempt when it starts, and the way out if waiting is wrong.
///
/// `issue` names the issue as `key/number "title"`. `next_attempt` is `Some(owner_now)` for a held next attempt: it
/// fenced nothing at filing, and takes the attempt from whichever execution
/// owns it at release.
fn held_filing_summary(
    issue: &str,
    seq: i32,
    recipe_id: &str,
    issue_uri: &str,
    evaluation: &crate::execution::gates::sweep::Evaluation,
    next_attempt: Option<Option<i64>>,
) -> String {
    let exit =
        format!(" Release it early with patch {{release:true}} on {issue_uri}/executions/{seq}.");
    let attempt = match next_attempt {
        Some(Some(owner)) => format!(
            " Filing it fenced nothing: execution {owner} keeps running, and this one takes the \
             issue's attempt from whichever execution owns it when it starts."
        ),
        Some(None) => {
            " When it starts it takes the issue's attempt from whichever execution owns it then."
                .to_string()
        }
        None => String::new(),
    };
    let waiting = if evaluation.waiting.is_empty() {
        "every gate is satisfied".to_string()
    } else {
        format!("after {}", evaluation.waiting.join("; after "))
    };
    let foreclosed = if evaluation.foreclosed.is_empty() {
        String::new()
    } else {
        format!(
            " {} of its gates can never be satisfied as written; the filing thread has been told.",
            evaluation.foreclosed.len()
        )
    };
    format!(
        "Filed execution {seq} for {issue} (recipe '{recipe_id}') HELD: no jobs and no \
         slot until {waiting}. It starts on its own when the last gate is satisfied.\
         {attempt}{foreclosed}{exit}"
    )
}

/// A change to a held execution's gates, from a patch on
/// `cairn://p/PROJECT/NUMBER/executions/{seq}`.
#[derive(Debug, Clone)]
pub enum GatePatch {
    /// `{release: true}`: start now, recording who decided not to wait.
    Release,
    /// `{after: [...]}`: the full replacement gate list.
    Replace(Vec<crate::routes::TriggerClause>),
}

/// Apply a [`GatePatch`].
///
/// Release acts only on a HELD execution. A replacement acts on a held one, and
/// also holds a queued one none of whose nodes has launched, under the same
/// authority as `cancel` ([`crate::execution::gates::authoring::GateEdit`]).
/// Once a node has launched, adding a gate would be a second, weaker hold with
/// no defined meaning, and removing one would rewrite why it started.
pub async fn patch_execution_gates(
    orch: &Orchestrator,
    request: &CallbackRequest,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    patch: GatePatch,
    dry_run: bool,
) -> Result<String, String> {
    let owning_db = orch.db.for_project(project_key).await;
    let execution_id = resolve_execution_id(&owning_db, project_key, number, exec_seq).await?;
    let label = format!(
        "execution {exec_seq} on {}",
        cairn_uri::build_issue_uri(&cairn_uri::canonical_project(project_key), number)
    );
    let state = crate::execution::gates::authoring::hold_state(&owning_db, &execution_id).await?;

    match patch {
        GatePatch::Release => {
            crate::execution::gates::authoring::require_held(&state, &label)?;
            if dry_run {
                return Ok(format!("Would release {label} early"));
            }
            let principal = acting_principal(orch, request).await;
            let outcome = crate::execution::gates::sweep::release(
                orch,
                &execution_id,
                crate::execution::gates::sweep::ReleaseCause::Override {
                    principal: principal.clone(),
                },
            )
            .await?;
            match outcome {
                crate::execution::gates::sweep::ReleaseOutcome::Released => {
                    let queued = queue_standing(orch, &execution_id).await;
                    Ok(format!(
                        "Released {label} early: its jobs exist and it joined the run queue.\
                         {queued} Recorded as an override by {principal}."
                    ))
                }
                crate::execution::gates::sweep::ReleaseOutcome::NotHeld => Err(format!(
                    "{label} was released by someone else first; it is already running"
                )),
            }
        }
        GatePatch::Replace(clauses) => {
            use crate::execution::gates::authoring::{gate_edit, GateEdit};
            let gates = crate::execution::gates::authoring::canonical_predicates(
                &clauses,
                "payload.after",
            )?;
            match gate_edit(&state, &label, &gates)? {
                GateEdit::Held => {
                    if dry_run {
                        return Ok(format!(
                            "Would replace the gates on held {label} with {} gate(s)",
                            gates.len()
                        ));
                    }
                    crate::execution::gates::authoring::replace_gates(
                        orch,
                        &execution_id,
                        &gates,
                        &label,
                    )
                    .await
                }
                GateEdit::Rehold => {
                    let actor =
                        crate::execution::gates::cancellation::request_actor(orch, request).await?;
                    if dry_run {
                        let (execution, check, label_owned) =
                            (execution_id.clone(), actor.clone(), label.clone());
                        owning_db
                            .read(move |conn| {
                                let (execution, actor, label) =
                                    (execution.clone(), check.clone(), label_owned.clone());
                                Box::pin(async move {
                                    crate::execution::gates::cancellation::authorize_conn(
                                        conn, &execution, &actor, &label, "hold",
                                    )
                                    .await
                                })
                            })
                            .await
                            .map_err(|error| error.to_string())?;
                        return Ok(format!(
                            "Would hold queued {label} on {} gate(s) before any of its nodes \
                             launches; it would leave the run queue and keep its execution number",
                            gates.len()
                        ));
                    }
                    crate::execution::gates::authoring::rehold(
                        orch,
                        &execution_id,
                        &gates,
                        &label,
                        actor,
                    )
                    .await
                }
            }
        }
    }
}

/// Withdraw the addressed held execution, using only routed request authority.
pub async fn cancel_execution(
    orch: &Orchestrator,
    request: &CallbackRequest,
    project: &str,
    number: i32,
    seq: i32,
    preview: bool,
) -> Result<String, String> {
    let actor = crate::execution::gates::cancellation::request_actor(orch, request).await?;
    let db = orch.db.for_project(project).await;
    let execution = resolve_execution_id(&db, project, number, seq).await?;
    let label = format!(
        "cairn://p/{}/{number}/executions/{seq}",
        cairn_uri::canonical_project(project)
    );
    crate::execution::gates::cancellation::cancel(orch, &db, &execution, actor, &label, preview)
        .await
}

/// Who is acting on this request, as a serialized principal: the calling agent
/// node for an agent's write, this installation for a caller with no run (the
/// CLI, the UI).
async fn acting_principal(orch: &Orchestrator, request: &CallbackRequest) -> serde_json::Value {
    let principal = match request.run_id.as_deref() {
        Some(run_id) => {
            match cairn_core_base::run_context::lookup_home_uri_routed(&orch.db, request).await {
                Ok(node) => cairn_common::identity::PrincipalRef::Agent {
                    node,
                    run_id: Some(run_id.to_string()),
                },
                Err(_) => cairn_common::identity::PrincipalRef::Machine {
                    device_id: orch.anon_device_manager.device_id(),
                },
            }
        }
        None => cairn_common::identity::PrincipalRef::Machine {
            device_id: orch.anon_device_manager.device_id(),
        },
    };
    serde_json::to_value(&principal).unwrap_or(serde_json::Value::Null)
}

/// The id and `seq` of the execution that owns this issue's attempt right now:
/// what the launch result says it superseded, and what its resolution record
/// links the re-run to.
async fn canonical_execution(
    db: &cairn_core_base::storage::LocalDb,
    issue_id: &str,
) -> Option<(String, i64)> {
    use cairn_core_base::storage::RowExt;
    let issue_id = issue_id.to_string();
    db.read(|conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, seq FROM executions
                      WHERE issue_id = ?1 AND lifecycle = 'canonical' LIMIT 1",
                    cairn_db::turso::params![issue_id.as_str()],
                )
                .await?;
            match rows.next().await? {
                Some(row) => match row.opt_i64(1)? {
                    Some(seq) => Ok(Some((row.text(0)?, seq))),
                    None => Ok(None),
                },
                None => Ok(None),
            }
        })
    })
    .await
    .ok()
    .flatten()
}
/// Edit one agent snapshot within an execution from a `patch` on
/// `cairn://p/PROJECT/NUMBER/executions/{seq}`. Resolves the execution, enforces
/// the self-edit privilege guard (resource path only), then routes through the
/// canonical [`crate::execution::snapshot_edit::update_execution_agent`] — the
/// exact pipeline the UI command uses, so a URI edit and a UI edit are
/// byte-for-byte the same operation.
#[allow(clippy::too_many_arguments)]
pub async fn edit_execution_agent(
    orch: &Orchestrator,
    request: &CallbackRequest,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    agent_id: &str,
    snapshot_patch: serde_json::Value,
    dry_run: bool,
) -> Result<String, String> {
    let execution_id = resolve_execution_id(&orch.db.local, project_key, number, exec_seq).await?;

    // Preview for authorization only; persistence merges the original partial
    // patch again under the execution lock, never this potentially stale copy.
    let agent_snapshot = merge_agent_snapshot(
        &orch.db.local,
        &execution_id,
        agent_id,
        snapshot_patch.clone(),
    )
    .await?;

    // Guard against the merged/effective snapshot: an omitted `fence` keeps the
    // stored value (no delta), so a non-fence sibling edit stays allowed.
    enforce_self_edit_guard(orch, request, &execution_id, agent_id, &agent_snapshot).await?;

    if dry_run {
        return Ok(format!(
            "Would edit agent '{agent_id}' snapshot in {project_key}/{number}/{exec_seq}"
        ));
    }

    let actor = crate::execution::recipe_resolution::ResolutionCreator::of_request(orch, request)
        .await
        .uri;
    crate::execution::snapshot_edit::update_execution_agent(
        orch,
        &execution_id,
        agent_id,
        snapshot_patch,
        actor.as_deref(),
        None,
    )
    .await?;

    Ok(format!(
        "Edited agent '{agent_id}' snapshot in {project_key}/{number}/{exec_seq}"
    ))
}

/// Re-evaluate a blocked condition node of one execution. A condition that
/// blocks again is still a successful write: the new reason is the result.
pub async fn reevaluate_execution_condition(
    orch: &Orchestrator,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    dry_run: bool,
) -> Result<String, String> {
    use cairn_workflow::conditions::ConditionVerdict;

    // A team execution's rows live in the project's replica, not the private
    // database, so resolve through the project's owning database.
    let owning_db = orch.db.for_project(project_key).await;
    let execution_id = resolve_execution_id(&owning_db, project_key, number, exec_seq).await?;
    let name =
        crate::execution::advancement::reevaluable_condition(orch, &execution_id, node_id).await?;
    if dry_run {
        return Ok(format!(
            "Would re-evaluate condition '{name}' in {project_key}/{number}/{exec_seq}"
        ));
    }
    let verdict =
        crate::execution::advancement::reevaluate_condition(orch, &execution_id, node_id).await?;
    Ok(match verdict {
        ConditionVerdict::Routed {
            port, error: None, ..
        } => {
            format!("Condition '{name}' re-evaluated: routed to '{port}'")
        }
        ConditionVerdict::Routed {
            port,
            error: Some(error),
            ..
        } => format!(
            "Condition '{name}' re-evaluated: routed to default port '{port}' (evaluation failed: {error})"
        ),
        ConditionVerdict::Blocked { reason, .. } => {
            format!("Condition '{name}' re-evaluated and is still blocked: {reason}")
        }
    })
}

/// Shallow-merge a partial agent-snapshot patch over the stored snapshot for one
/// agent. The stored base is taken through `config::snapshot_migrate::load`
/// (migrate-on-read), so the patch merges onto the current-form representation;
/// the merge itself is the shared [`crate::models::merge_agent_patch`], so this
/// door and the launch-delta door cannot drift apart in what a patch means.
async fn merge_agent_snapshot(
    db: &LocalDb,
    execution_id: &str,
    agent_id: &str,
    patch: serde_json::Value,
) -> Result<AgentSnapshot, String> {
    let patch = match patch {
        serde_json::Value::Object(map) => map,
        _ => return Err("payload.snapshot must be an object".to_string()),
    };
    let base = load_agent_snapshot(db, execution_id, agent_id).await?;
    let edited = crate::execution::snapshot_edit::merge_agent_edit(base.as_ref(), &patch)?;
    crate::execution::snapshot_edit::authorize_fence_edit(base.as_ref(), &edited, false)?;
    Ok(edited)
}

/// Load the stored snapshot for one agent (current-form, after migrate-on-read),
/// or `None` when the execution/agent is absent.
async fn load_agent_snapshot(
    db: &LocalDb,
    execution_id: &str,
    agent_id: &str,
) -> Result<Option<AgentSnapshot>, String> {
    let snapshot =
        crate::execution::snapshot_edit::load_execution_snapshot(db, execution_id).await?;
    Ok(snapshot.and_then(|snapshot| snapshot.agents.get(agent_id).cloned()))
}

/// Resolve `execution_id` for `(project_key, number, exec_seq)`.
pub(crate) async fn resolve_execution_id(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
) -> Result<String, String> {
    let key = cairn_uri::canonical_project(project_key);
    let resolved = db
        .read(|conn| {
            let key = key.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT e.id
                         FROM executions e
                         JOIN issues i ON e.issue_id = i.id
                         JOIN projects p ON i.project_id = p.id
                         WHERE p.key = ?1 AND i.number = ?2 AND e.seq = ?3
                         LIMIT 1",
                        params![key.as_str(), number, exec_seq],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok::<_, DbError>(Some(row.text(0)?)),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|e| e.to_string())?;
    resolved.ok_or_else(|| format!("Execution {key}-{number}/{exec_seq} not found"))
}

/// Privilege guard for the resource edit path: an agent must not be able to edit
/// its OWN snapshot (especially `fence`), nor change the `fence` of ANY agent in
/// its OWN execution (sibling-fence weakening). Non-fence sibling edits and all
/// cross-execution edits pass. A caller with no resolvable run/job (a user-driven
/// external caller; the UI command never reaches this path) has no
/// self-execution to protect and is allowed.
async fn enforce_self_edit_guard(
    orch: &Orchestrator,
    request: &CallbackRequest,
    target_execution_id: &str,
    agent_id: &str,
    agent_snapshot: &AgentSnapshot,
) -> Result<(), String> {
    let run = match cairn_core_base::run_context::lookup_run(&orch.db.local, request).await {
        Ok(run) => run,
        Err(_) => return Ok(()),
    };
    let Some((caller_execution_id, caller_agent_config_id)) =
        caller_execution_and_agent(&orch.db.local, &run.job_id).await?
    else {
        return Ok(());
    };

    // The guard only governs edits to the caller's own execution.
    if caller_execution_id != target_execution_id {
        return Ok(());
    }

    let stored_fence =
        load_stored_agent_fence(&orch.db.local, target_execution_id, agent_id).await?;
    let fence_changed = stored_fence != agent_snapshot.fence;

    // Floor: an agent may never edit its own snapshot.
    if caller_agent_config_id.as_deref() == Some(agent_id) {
        let note = if fence_changed {
            " (a fence change here would self-escalate out of the sandbox)"
        } else {
            ""
        };
        return Err(format!(
            "Refused: an agent cannot edit its own execution snapshot ('{agent_id}'){note}"
        ));
    }

    // Own-execution fence lock: block any fence change to a sibling agent in the
    // caller's own execution.
    if fence_changed {
        return Err(format!(
            "Refused: an agent cannot change the fence of any agent ('{agent_id}') in its own execution"
        ));
    }

    Ok(())
}

/// Resolve the caller's `(execution_id, agent_config_id)` from its job row.
/// Returns `None` when the job has no execution (project-level run) or no row.
async fn caller_execution_and_agent(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<(String, Option<String>)>, String> {
    if job_id.is_empty() {
        return Ok(None);
    }
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT execution_id, agent_config_id FROM jobs WHERE id = ?1 LIMIT 1",
                    params![job_id.as_str()],
                )
                .await?;
            match rows.next().await? {
                Some(row) => {
                    let exec = row.opt_text(0)?;
                    let agent = row.opt_text(1)?;
                    Ok::<_, DbError>(exec.map(|e| (e, agent)))
                }
                None => Ok(None),
            }
        })
    })
    .await
    .map_err(|e| e.to_string())
}

/// Load the stored `fence` for one agent in an execution snapshot (migrate-on-read
/// applied), so a fence delta can be detected against the incoming edit.
async fn load_stored_agent_fence(
    db: &LocalDb,
    execution_id: &str,
    agent_id: &str,
) -> Result<Option<crate::models::Fence>, String> {
    let json = db
        .query_opt_text(
            "SELECT snapshot FROM executions WHERE id = ?1",
            params![execution_id],
        )
        .await
        .map_err(|e| format!("Failed to load execution snapshot: {e}"))?;
    let Some(json) = json else {
        return Ok(None);
    };
    let snapshot = crate::config::snapshot_migrate::load(&json)?;
    Ok(snapshot.agents.get(agent_id).and_then(|a| a.fence))
}

#[cfg(test)]
mod snapshot_edit_guard_tests {
    use super::*;
    use crate::models::{
        Fence, Model, ModelSelection, RecipeSnapshot, RecipeTrigger, TriggerContext, TriggerType,
    };
    use crate::orchestrator::{Orchestrator, OrchestratorBuilder};
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::collections::HashMap;
    use std::sync::Arc;

    async fn exec(db: &LocalDb, sql: &'static str) {
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(sql, ()).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    async fn seeded_orch() -> Orchestrator {
        let local =
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
                .await
                .unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db = Arc::new(DbState::new(Arc::new(local), search));
        OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    fn agent(id: &str, prompt: &str, fence: Fence) -> serde_json::Value {
        serde_json::to_value(agent_struct(id, prompt, fence)).unwrap()
    }

    fn agent_struct(id: &str, prompt: &str, fence: Fence) -> AgentSnapshot {
        AgentSnapshot {
            edited_keys: Default::default(),
            id: id.to_string(),
            name: id.to_string(),
            description: String::new(),
            prompt: prompt.to_string(),
            models: Vec::new(),
            // Concrete selection so the canonical pipeline stores verbatim and
            // skips preset resolution (no config files needed in tests).
            selection: Some(ModelSelection {
                backend: "claude".to_string(),
                model: Model::new(Model::SONNET),
            }),
            provider_account: None,
            skills: None,
            fence: Some(fence),
            sandbox: None,
            on_escape: None,
            model: None,
            resolved_backend: None,
            extras: None,
            seed_budget_tokens: None,
            seed_eras: None,
        }
    }

    fn snapshot_json() -> String {
        let recipe = RecipeSnapshot {
            id: "r".to_string(),
            name: "R".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: vec![],
            edges: vec![],
        };
        let mut agents = HashMap::new();
        agents.insert(
            "builder".to_string(),
            agent_struct("builder", "prompt for builder", Fence::Ask),
        );
        agents.insert(
            "planner".to_string(),
            agent_struct("planner", "prompt for planner", Fence::Ask),
        );
        let snap = ExecutionSnapshot::new(
            recipe,
            agents,
            HashMap::new(),
            TriggerContext {
                issue_id: Some("issue-1".to_string()),
                project_id: "proj-1".to_string(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        );
        snap.to_json().unwrap()
    }

    async fn set_snapshot(db: &LocalDb, exec_id: &str, json: &str) {
        let exec_id = exec_id.to_string();
        let json = json.to_string();
        db.write(|conn| {
            let exec_id = exec_id.clone();
            let json = json.clone();
            Box::pin(async move {
                conn.execute(
                    "UPDATE executions SET snapshot = ?1 WHERE id = ?2",
                    params![json.as_str(), exec_id.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    /// Project CAIRN / issue 1 with two executions. exec-1 (seq 1) is the
    /// issue's canonical attempt and holds the edited snapshot and two running,
    /// started agent jobs (builder, planner) with their runs. exec-2 (seq 2) is
    /// an unrelated execution whose run lets us exercise the cross-execution
    /// (allowed) path; it is declared `parallel` because an issue has at most one
    /// canonical execution, and a running sibling is a declared alternative.
    async fn seed(orch: &Orchestrator) {
        let db = &orch.db.local;
        exec(
            db,
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj-1','default','Cairn','cairn','/tmp/repo',1,1)",
        )
        .await;
        exec(
            db,
            "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
             VALUES ('issue-1','proj-1',1,'T','active',1,1)",
        )
        .await;
        exec(
            db,
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-1','r','issue-1','proj-1','running',1,1)",
        )
        .await;
        exec(
            db,
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
             VALUES ('exec-2','r','issue-1','proj-1','running',1,2,'parallel')",
        )
        .await;
        exec(
            db,
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, agent_config_id, status, started_at, created_at, updated_at, uri_segment, branch)
             VALUES ('job-builder','exec-1','issue-1','proj-1','Builder','builder','running',1,1,1,'builder','agent/builder')",
        )
        .await;
        exec(
            db,
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, agent_config_id, status, started_at, created_at, updated_at, uri_segment, branch)
             VALUES ('job-planner','exec-1','issue-1','proj-1','Planner','planner','running',1,1,1,'planner','agent/planner')",
        )
        .await;
        exec(
            db,
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, agent_config_id, status, started_at, created_at, updated_at, uri_segment, branch)
             VALUES ('job-other','exec-2','issue-1','proj-1','Builder','builder','running',1,1,1,'builder','agent/other')",
        )
        .await;
        exec(
            db,
            "INSERT INTO runs(id, job_id, issue_id, created_at, updated_at)
             VALUES ('run-builder','job-builder','issue-1',1,1)",
        )
        .await;
        exec(
            db,
            "INSERT INTO runs(id, job_id, issue_id, created_at, updated_at)
             VALUES ('run-planner','job-planner','issue-1',1,1)",
        )
        .await;
        exec(
            db,
            "INSERT INTO runs(id, job_id, issue_id, created_at, updated_at)
             VALUES ('run-other','job-other','issue-1',1,1)",
        )
        .await;
        let json = snapshot_json();
        set_snapshot(db, "exec-1", &json).await;
        set_snapshot(db, "exec-2", &json).await;
    }

    fn request(run_id: Option<&str>) -> CallbackRequest {
        CallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp/no-such-worktree".to_string(),
            run_id: run_id.map(str::to_string),
            tool: "change".to_string(),
            payload: serde_json::json!({}),
            tool_use_id: None,
            origin: None,
        }
    }

    async fn load_snapshot(db: &LocalDb, exec_id: &str) -> ExecutionSnapshot {
        let json = db
            .query_opt_text(
                "SELECT snapshot FROM executions WHERE id = ?1",
                params![exec_id],
            )
            .await
            .unwrap()
            .unwrap();
        crate::config::snapshot_migrate::load(&json).unwrap()
    }

    /// The session a job is running, so an edit's effect on it can be asserted.
    async fn current_session_id(db: &LocalDb, job_id: &str) -> Option<String> {
        let job_id = job_id.to_string();
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT current_session_id FROM jobs WHERE id = ?1",
                        params![job_id.as_str()],
                    )
                    .await?;
                let row = rows.next().await?.unwrap();
                row.opt_text(0)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn self_edit_is_rejected() {
        let orch = seeded_orch().await;
        seed(&orch).await;
        // builder's own run editing builder's own snapshot — even with no fence
        // delta — is refused outright.
        edit_execution_agent(
            &orch,
            &request(Some("run-builder")),
            "cairn",
            1,
            1,
            "builder",
            agent("builder", "prompt for builder", Fence::Ask),
            false,
        )
        .await
        .unwrap_err();
    }

    #[tokio::test]
    async fn own_exec_sibling_fence_change_is_rejected() {
        let orch = seeded_orch().await;
        seed(&orch).await;
        // builder editing sibling planner's fence within its own execution —
        // blocked (sibling-fence weakening).
        edit_execution_agent(
            &orch,
            &request(Some("run-builder")),
            "cairn",
            1,
            1,
            "planner",
            agent("planner", "prompt for planner", Fence::Allow),
            false,
        )
        .await
        .unwrap_err();
        let snap = load_snapshot(&orch.db.local, "exec-1").await;
        assert_eq!(snap.agents["planner"].fence, Some(Fence::Ask));
    }

    #[tokio::test]
    async fn own_exec_sibling_prompt_edit_lands_without_replacing_a_session() {
        let orch = seeded_orch().await;
        seed(&orch).await;
        let before = current_session_id(&orch.db.local, "job-planner").await;
        // builder editing planner's prompt (fence unchanged) within its own
        // execution is allowed. The edit takes effect on planner's next turn,
        // which resumes the conversation it is already having: every backend
        // reassembles the instruction stack on every spawn, so the running
        // session is not replaced to deliver it (CAIRN-4618).
        edit_execution_agent(
            &orch,
            &request(Some("run-builder")),
            "cairn",
            1,
            1,
            "planner",
            agent("planner", "new planner prompt", Fence::Ask),
            false,
        )
        .await
        .unwrap();
        let snap = load_snapshot(&orch.db.local, "exec-1").await;
        assert_eq!(snap.agents["planner"].prompt, "new planner prompt");
        assert_eq!(
            current_session_id(&orch.db.local, "job-planner").await,
            before
        );
    }

    #[tokio::test]
    async fn cross_execution_edit_is_allowed() {
        let orch = seeded_orch().await;
        seed(&orch).await;
        // A caller in exec-2 may narrow the builder's fence in exec-1.
        edit_execution_agent(
            &orch,
            &request(Some("run-other")),
            "cairn",
            1,
            1,
            "builder",
            agent("builder", "prompt for builder", Fence::Deny),
            false,
        )
        .await
        .unwrap();
        let snap = load_snapshot(&orch.db.local, "exec-1").await;
        assert_eq!(snap.agents["builder"].fence, Some(Fence::Deny));
    }

    #[tokio::test]
    async fn user_caller_without_run_is_allowed() {
        let orch = seeded_orch().await;
        seed(&orch).await;
        // A caller without a run can narrow the fence without operator authority.
        edit_execution_agent(
            &orch,
            &request(None),
            "cairn",
            1,
            1,
            "builder",
            agent("builder", "prompt for builder", Fence::Deny),
            false,
        )
        .await
        .unwrap();
        let snap = load_snapshot(&orch.db.local, "exec-1").await;
        assert_eq!(snap.agents["builder"].fence, Some(Fence::Deny));
    }

    #[tokio::test]
    async fn dry_run_does_not_mutate() {
        let orch = seeded_orch().await;
        seed(&orch).await;
        edit_execution_agent(
            &orch,
            &request(None),
            "cairn",
            1,
            1,
            "builder",
            agent("builder", "changed", Fence::Deny),
            true,
        )
        .await
        .unwrap();
        let snap = load_snapshot(&orch.db.local, "exec-1").await;
        assert_eq!(snap.agents["builder"].prompt, "prompt for builder");
        assert_eq!(snap.agents["builder"].fence, Some(Fence::Ask));
    }

    #[tokio::test]
    async fn partial_sibling_prompt_edit_merges_and_preserves_fields() {
        let orch = seeded_orch().await;
        seed(&orch).await;
        let before = current_session_id(&orch.db.local, "job-planner").await;
        // A prompt-only partial patch on a sibling: fence omitted means unchanged
        // (no delta, allowed), and untouched fields survive the merge.
        edit_execution_agent(
            &orch,
            &request(Some("run-builder")),
            "cairn",
            1,
            1,
            "planner",
            serde_json::json!({"prompt": "merged prompt"}),
            false,
        )
        .await
        .unwrap();
        let snap = load_snapshot(&orch.db.local, "exec-1").await;
        let planner = &snap.agents["planner"];
        assert_eq!(planner.prompt, "merged prompt");
        // Omitted fields are preserved from the stored snapshot.
        assert_eq!(planner.fence, Some(Fence::Ask));
        let selection = planner.selection.as_ref().unwrap();
        assert_eq!(selection.backend, "claude");
        assert_eq!(selection.model.as_str(), "sonnet");
        // And a merge-shaped edit reaches the job the same way, by being there on
        // its next turn rather than by moving it off the session it holds.
        assert_eq!(
            current_session_id(&orch.db.local, "job-planner").await,
            before
        );
    }
}
