//! Issue-related MCP handlers.
//!
use crate::orchestrator::Orchestrator;
use cairn_db::turso::params;

use crate::callback::types::McpCallbackRequest;
use crate::issues::relations;
use crate::models::{Issue, Label};
use cairn_core_base::labels::attach;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_core_base::text_edits::text_replacement::{FieldNoun, FieldSearch, TextReplacement};

// ============================================================================
// Handlers
// ============================================================================

/// Optional create+start request parsed from the issue-create payload's
/// `execution` key (`true`, or the keys an executions-collection append
/// takes). With no `recipe`, Cairn chooses one
/// (`execution::recipe_resolution`).
#[derive(Debug, Default, Clone)]
pub struct CreateExecutionSpec {
    pub principal: Option<crate::execution::gates::cancellation::Actor>,
    pub recipe: Option<String>,
    pub branch_target: Option<crate::models::BranchTarget>,
    pub continuity: Option<crate::models::Continuity>,
    /// Who files it, for the resolution record.
    pub creator: crate::execution::recipe_resolution::ResolutionCreator,
    /// `overrides` exactly as written, for the resolution record.
    pub overrides_filed: Option<serde_json::Value>,
    /// Ad-hoc adjustments to the recipe this launch freezes — the same grammar
    /// the executions-collection append takes, so "create a child and skip its
    /// review" is one call rather than a create, a start, and a patch that
    /// arrives after the jobs are already minted.
    pub overrides: Option<crate::models::LaunchDeltas>,
    /// `after:` gates: when non-empty the execution is filed HELD, starting only
    /// once every gate is satisfied. "Create the issue and a held execution on
    /// it" in one call.
    pub after: Vec<crate::routes::TriggerClause>,
    /// `contribution`: the upstream PR the execution stewards. Checked on
    /// GitHub before the issue exists, so a refusal files nothing.
    pub contribution: Option<crate::upstream_contributions::filing::ContributionFiling>,
    /// `cutFrom` sources are resolved before filing, so a refusal leaves no issue.
    pub cut: Option<Vec<crate::upstream_contributions::cut::CutSourceRef>>,
}

/// Minimal project context for external tools (no active run required)
#[derive(Debug)]
struct ProjectContext {
    project_id: String,
    project_key: String,
}

/// Persist a new issue and emit the standard side effects (embed, sync,
/// db-change), returning the created row so callers can chain follow-on work
/// (e.g. starting an execution) without re-querying.
#[allow(clippy::too_many_arguments)]
async fn insert_issue_with_context(
    orch: &Orchestrator,
    owning_db: &LocalDb,
    ctx: &ProjectContext,
    issue_id: &str,
    title: String,
    description: Option<String>,
    parent_uri: Option<String>,
    labels: Option<Vec<String>>,
    caller_run_id: Option<String>,
    authorship: cairn_core_base::issues::authorship::IssueAuthorship,
    delegations: Vec<cairn_db::storage::authority::Delegation>,
) -> Result<Issue, String> {
    let services = &orch.services;
    let embed_text = crate::embeddings::resources::issue_embed_text(&title, description.as_deref());
    // The issue row is written to the database that owns the project (the team
    // replica for a team project, the private DB for a local one), resolved by
    // the caller via `for_project` so the row lands in the same DB it is read
    // back from (CAIRN-2181).
    let (parent_job_id, inferred_parent_thread_id) = match caller_run_id.as_deref() {
        Some(run_id) => {
            let execution_db = cairn_core_base::routing::routing_db_for_id(&orch.db, run_id)
                .await
                .map_err(|e| format!("Failed to resolve creating run: {e}"))?;
            let parent_job_id = execution_db
                .read(|conn| {
                    let run_id = run_id.to_string();
                    Box::pin(async move { owning_node_job_for_run(conn, &run_id).await })
                })
                .await
                .map_err(|e| format!("Failed to resolve creating node: {e}"))?;
            let inferred_thread = execution_db
                .read(|conn| {
                    let run_id = run_id.to_string();
                    let project_id = ctx.project_id.clone();
                    Box::pin(async move { owning_thread_for_run(conn, &project_id, &run_id).await })
                })
                .await
                .map_err(|e| format!("Failed to resolve creating thread: {e}"))?;
            (parent_job_id, inferred_thread)
        }
        None => (None, None),
    };
    let input = crate::models::CreateIssue {
        project_id: ctx.project_id.clone(),
        title,
        description,
        backend_override: None,
        label_ids: labels,
    };
    let (issue, created_labels) = crate::issues::crud::create_with_delegations(
        owning_db,
        &cairn_core_base::services::RealClock,
        issue_id,
        input,
        authorship,
        crate::issues::crud::IssueCreationContext {
            parent_uri,
            inferred_parent_thread_id,
            parent_job_id,
        },
        delegations,
    )
    .await
    .map_err(|e| format!("Failed to create issue: {e}"))?;

    // No subscription row is minted here. `create_issue_row` records WHICH node
    // filed the child (`issues.parent_job_id`); who that child's facts reach is
    // resolved live on every wake, from that record plus the current parent edge
    // (`wakes::coordinating_job_for_child`).
    let issue_uri = cairn_uri::build_issue_uri(&ctx.project_key, issue.number);
    orch.enqueue_resource_embed(&issue_uri, embed_text);

    if let Err(e) = services.emitter.emit(
        "db-change",
        crate::notify::issue_db_change(&issue, "update"),
    ) {
        log::error!("Failed to emit db-change event: {}", e);
    }
    orch.invalidate_sidebar_active_issues();
    emit_labels_created(orch, &created_labels);
    if !issue.labels.is_empty() {
        if let Err(e) = services.emitter.emit(
            "db-change",
            crate::notify::issue_labels_db_change("insert", &issue.id, &issue.project_id),
        ) {
            log::error!("Failed to emit db-change event: {}", e);
        }
    }

    Ok(issue)
}

/// Announce labels an issue write minted on the fly so the workspace
/// vocabulary in the UI picks them up, not just the issue's own chips.
fn emit_labels_created(orch: &Orchestrator, created: &[Label]) {
    if created.is_empty() {
        return;
    }
    if let Err(e) = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "labels", "action": "insert"}),
    ) {
        log::error!("Failed to emit db-change event: {}", e);
    }
}

/// Outcome of creating an issue through the resource-mutation path: the
/// human-readable summary plus the structured identifiers UI renderers need to
/// resolve the created issue (drag target, live-node lookup) without parsing
/// the summary string.
pub struct CreatedIssueOutcome {
    pub summary: String,
    pub issue_id: String,
    pub project_key: String,
    pub number: i32,
    pub uri: String,
    /// The started execution's record (`StartedExecution::record`), when the
    /// create started one.
    pub execution: Option<serde_json::Value>,
    pub attached: Vec<AttachedBucket>,
}

pub struct BucketAttachments {
    pub granter: cairn_core_base::run_context::AuthenticatedAgent,
    pub items: Vec<(String, cairn_common::bucket_place::BucketMode)>,
}

#[derive(Debug, Clone)]
pub struct AttachedBucket {
    pub address: String,
    pub mode: cairn_common::bucket_place::BucketMode,
    pub grant_ids: Vec<String>,
}

#[allow(clippy::too_many_arguments)]
pub async fn create_issue_in_project(
    orch: &Orchestrator,
    project_key: &str,
    title: String,
    description: Option<String>,
    labels: Option<Vec<String>>,
    execution: Option<CreateExecutionSpec>,
    parent_uri: Option<String>,
    caller_run_id: Option<String>,
    authorship: cairn_core_base::issues::authorship::IssueAuthorship,
) -> Result<CreatedIssueOutcome, String> {
    create_issue_in_project_with(
        orch,
        project_key,
        title,
        description,
        labels,
        execution,
        parent_uri,
        caller_run_id,
        authorship,
        None,
    )
    .await
}

pub async fn apply_bucket_attachments(
    orch: &Orchestrator,
    project_key: &str,
    number: i32,
    granter: &cairn_core_base::run_context::AuthenticatedAgent,
    items: &[(String, Option<cairn_common::bucket_place::BucketMode>)],
) -> Result<String, String> {
    let owning_db = orch.db.for_project(project_key).await;
    let ctx = lookup_project_by_key(&owning_db, project_key).await?;
    let issue_id =
        crate::issues::relations::issue_id_for_project_number(&owning_db, project_key, number)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("issue {project_key}/{number} not found"))?;
    let service = orch.buckets().map_err(|error| error.to_string())?;
    let run_db = cairn_core_base::routing::routing_db_for_id(&orch.db, &granter.run_id)
        .await
        .map_err(|error| error.to_string())?;
    let mut lines = Vec::new();
    for (uri, mode) in items {
        let applied = async {
            let (place, address) = service
                .attachment_place(&ctx.project_key, uri)
                .await
                .map_err(|error| error.to_string())?;
            match mode {
                Some(mode) => {
                    crate::authorization::buckets::delegate(
                        &run_db,
                        &orch.db.local,
                        granter,
                        &place,
                        &issue_id,
                        *mode,
                    )
                    .await?;
                    Ok::<_, String>(format!("Attached {address} ({}).", mode.short()))
                }
                None => {
                    let ended = crate::authorization::buckets::detach(
                        &run_db,
                        &orch.db.local,
                        granter,
                        &place,
                        &issue_id,
                    )
                    .await?;
                    Ok(if ended.is_empty() {
                        format!("{address} was not attached by this thread; nothing changed.")
                    } else {
                        format!("Detached {address}.")
                    })
                }
            }
        }
        .await;
        match applied {
            Ok(line) => lines.push(line),
            Err(error) => {
                let done = if lines.is_empty() {
                    String::new()
                } else {
                    format!(" Applied before it: {}", lines.join(" "))
                };
                return Err(format!("{uri}: {error}{done}"));
            }
        }
    }
    Ok(lines.join("\n"))
}

async fn recipient_thread(
    orch: &Orchestrator,
    owning_db: &LocalDb,
    project_id: &str,
    parent_uri: Option<&str>,
    caller_run_id: Option<&str>,
) -> Result<Option<String>, String> {
    if let Some(parent_uri) = parent_uri {
        let (project_id, parent_uri) = (project_id.to_string(), parent_uri.to_string());
        return owning_db
            .read(move |conn| {
                let (project_id, parent_uri) = (project_id.clone(), parent_uri.clone());
                Box::pin(async move {
                    match crate::issues::crud::resolve_parent_edge(conn, &project_id, &parent_uri)
                        .await?
                    {
                        crate::issues::crud::ParentEdge::Thread(thread_id) => Ok(Some(thread_id)),
                        crate::issues::crud::ParentEdge::Issue(issue_id) => {
                            Ok(cairn_db::lineage::issue_parent_thread_conn(conn, &issue_id)
                                .await?
                                .map(|(thread_id, _)| thread_id))
                        }
                    }
                })
            })
            .await
            .map_err(|error| error.to_string());
    }
    let Some(run_id) = caller_run_id else {
        return Ok(None);
    };
    let execution_db = cairn_core_base::routing::routing_db_for_id(&orch.db, run_id)
        .await
        .map_err(|error| error.to_string())?;
    let (project_id, run_id) = (project_id.to_string(), run_id.to_string());
    execution_db
        .read(move |conn| {
            let (project_id, run_id) = (project_id.clone(), run_id.clone());
            Box::pin(async move { owning_thread_for_run(conn, &project_id, &run_id).await })
        })
        .await
        .map_err(|error| error.to_string())
}

#[allow(clippy::too_many_arguments)]
pub async fn create_issue_in_project_with(
    orch: &Orchestrator,
    project_key: &str,
    title: String,
    description: Option<String>,
    labels: Option<Vec<String>>,
    execution: Option<CreateExecutionSpec>,
    parent_uri: Option<String>,
    caller_run_id: Option<String>,
    authorship: cairn_core_base::issues::authorship::IssueAuthorship,
    buckets: Option<BucketAttachments>,
) -> Result<CreatedIssueOutcome, String> {
    let owning_db = orch.db.for_project(project_key).await;
    let ctx = lookup_project_by_key(&owning_db, project_key).await?;
    let issue_id = cairn_common::ids::mint_child(&ctx.project_id);
    let mut attached = Vec::new();
    let mut delegations = Vec::new();
    if let Some(buckets) = buckets.as_ref().filter(|buckets| !buckets.items.is_empty()) {
        // WHY: grants live in the private database; an issue row in a team replica
        // cannot commit with them.
        if !std::sync::Arc::ptr_eq(&owning_db, &orch.db.local) {
            return Err(
                "Refused; nothing was filed: bucket attachments are attached only to issues of a project this install holds itself, not a team project's."
                    .into(),
            );
        }
        let service = orch.buckets().map_err(|error| error.to_string())?;
        let recipient = recipient_thread(
            orch,
            &owning_db,
            &ctx.project_id,
            parent_uri.as_deref(),
            caller_run_id.as_deref(),
        )
        .await?;
        let run_db = cairn_core_base::routing::routing_db_for_id(&orch.db, &buckets.granter.run_id)
            .await
            .map_err(|error| error.to_string())?;
        for (uri, mode) in &buckets.items {
            let (place, address) = service
                .attachment_place(&ctx.project_key, uri)
                .await
                .map_err(|error| format!("Refused; nothing was filed: {error}"))?;
            let prepared = crate::authorization::buckets::prepare_attachment(
                &run_db,
                &orch.db.local,
                &buckets.granter,
                recipient.as_deref(),
                &place,
                &issue_id,
                *mode,
            )
            .await
            .map_err(|error| format!("{error} Nothing was filed."))?;
            attached.push(AttachedBucket {
                address,
                mode: *mode,
                grant_ids: prepared
                    .grants
                    .iter()
                    .map(|grant| grant.id.clone())
                    .collect(),
            });
            delegations.push(prepared.delegation);
        }
    }
    // The recipe is resolved before the issue exists, so a refusal (a path for
    // a recipe id, no default to choose with) leaves no orphan issue behind.
    let resolution = match &execution {
        Some(spec) => Some(
            resolve_create_recipe(
                orch,
                &ctx.project_id,
                &title,
                description.as_deref(),
                labels.as_deref(),
                parent_uri.as_deref(),
                spec.recipe.as_deref(),
            )
            .await?,
        ),
        None => None,
    };
    // A stewarded PR is checked, on GitHub and against the recipe, before the
    // issue exists: every refusal says nothing was filed, and must be true.
    let contribution = match (&execution, &resolution) {
        (Some(spec), Some(resolution)) => match &spec.contribution {
            Some(named) => {
                let checked = crate::upstream_contributions::filing::check(
                    orch,
                    &ctx.project_key,
                    None,
                    &named.named,
                    spec.branch_target,
                    spec.continuity.as_ref(),
                )
                .await?;
                crate::upstream_contributions::filing::check_recipe(
                    orch,
                    &ctx.project_id,
                    &resolution.recipe,
                )
                .await?;
                Some((named.filer.clone(), checked))
            }
            None => None,
        },
        _ => None,
    };
    let cut = match (&execution, &resolution) {
        (Some(spec), Some(resolution)) => match &spec.cut {
            Some(named) => {
                let resolved = crate::upstream_contributions::cut::resolve(
                    orch,
                    &ctx.project_key,
                    named,
                    spec.branch_target,
                    spec.continuity.as_ref(),
                    spec.contribution.is_some(),
                )
                .await?;
                crate::upstream_contributions::cut::check_recipe(
                    orch,
                    &ctx.project_id,
                    &resolution.recipe,
                )
                .await?;
                Some(resolved)
            }
            None => None,
        },
        _ => None,
    };
    // Check the actual launch graph with overrides before the issue exists.
    if let (Some(spec), Some(resolution)) = (&execution, &resolution) {
        let upstream = match (&contribution, &cut) {
            (Some(_), _) => Some(crate::upstream_contributions::UpstreamKind::Steward),
            (None, Some(_)) => Some(crate::upstream_contributions::UpstreamKind::Cut),
            (None, None) => None,
        };
        if upstream.is_some() {
            crate::execution::filing::check_create_launch(
                orch,
                &ctx.project_id,
                &resolution.recipe,
                spec.overrides.as_ref(),
                spec.branch_target,
                spec.continuity.clone(),
                upstream,
            )
            .await?;
        }
    }
    let issue = insert_issue_with_context(
        orch,
        &owning_db,
        &ctx,
        &issue_id,
        title,
        description,
        parent_uri,
        labels,
        caller_run_id,
        authorship,
        delegations,
    )
    .await?;
    // The filer wrote the title moments ago, so the reply names the issue by
    // its address alone.
    let label = format!("{}/{}", ctx.project_key, issue.number);
    let issue_id = issue.id.clone();
    let uri = cairn_uri::build_issue_uri(&ctx.project_key, issue.number);
    let project_key = ctx.project_key.clone();
    let number = issue.number;
    let executions_uri = cairn_uri::build_issue_executions_uri(&ctx.project_key, issue.number);

    let attached_lines: String = attached
        .iter()
        .map(|attachment| {
            format!(
                "\nAttached {} ({}).",
                attachment.address,
                attachment.mode.short()
            )
        })
        .collect();

    let (summary, started) = match execution.zip(resolution) {
        // Filing without work is legitimate, but the result has to say so: a
        // bare "Filed" reads the same as a started child to a caller who
        // believes it sent `execution`, and the child then sits idle unnoticed.
        None => (
            format!(
                "Filed {label} with no execution; append {{recipe}} to {executions_uri} to start \
                 one."
            ),
            None,
        ),
        // Create+start is "create then start", not one transaction: the issue is
        // already durable here. Reuse the executions-collection start path so the
        // reply, the resolution record, the `initiated_via="external"` stamp,
        // and the watcher wake are identical. If the start fails (a recipe
        // that does not load), surface an error that names the created issue
        // so the caller can retry the start instead of silently dropping it.
        Some((spec, resolution)) => {
            let filing = crate::execution::filing::ExecutionFiling {
                principal: spec.principal,
                resolution,
                creator: spec.creator,
                overrides_filed: spec.overrides_filed,
            };
            // The issue was created by this same call, so nothing owns its
            // attempt yet.
            let intent = crate::execution::recipe::LaunchIntent::NewAttempt;
            let started = match contribution {
                Some((filer, checked)) => {
                    cairn_platform::stack::off_frame(|| {
                        crate::upstream_contributions::filing::file(
                            orch,
                            &filer,
                            &ctx.project_key,
                            issue.number,
                            checked,
                            filing,
                            spec.continuity,
                            spec.overrides,
                            intent,
                            spec.after,
                        )
                    })
                    .await
                }
                None => {
                    let porting = cut.as_ref().map(|resolved| resolved.porting());
                    cairn_platform::stack::off_frame(|| {
                        crate::execution::filing::start_execution(
                            orch,
                            &ctx.project_key,
                            issue.number,
                            filing,
                            spec.branch_target,
                            spec.continuity,
                            spec.overrides,
                            intent,
                            spec.after,
                            cut.map(|resolved| {
                                crate::upstream_contributions::UpstreamLaunch::Cut(resolved.cut)
                            }),
                        )
                    })
                    .await
                    .map(|mut started| {
                        if let Some(sentence) = porting {
                            started.account = format!("{sentence}\n{}", started.account);
                            started.filing = format!("{sentence}\n{}", started.filing);
                        }
                        started
                    })
                }
            };
            match started {
                Ok(started) => (started.filing, Some(started.record)),
                Err(error) => {
                    return Err(format!(
                        "Filed {label}, but starting its execution failed: {error} \
                         Append {{recipe}} to {executions_uri} to start it."
                    ))
                }
            }
        }
    };

    Ok(CreatedIssueOutcome {
        summary: format!("{summary}{attached_lines}"),
        issue_id,
        project_key,
        number,
        uri,
        execution: started,
        attached,
    })
}

/// The recipe an issue create's `execution` starts, from the facts the create
/// payload carries: the issue does not exist yet.
#[allow(clippy::too_many_arguments)]
async fn resolve_create_recipe(
    orch: &Orchestrator,
    project_id: &str,
    title: &str,
    description: Option<&str>,
    labels: Option<&[String]>,
    parent_uri: Option<&str>,
    recipe: Option<&str>,
) -> Result<crate::execution::recipe_resolution::RecipeResolution, String> {
    let facts = crate::execution::recipe_resolution::IssueFacts {
        title: title.to_string(),
        description: description.map(str::to_string),
        labels: labels.map(<[String]>::to_vec).unwrap_or_default(),
        parent: parent_uri.map(str::to_string),
    };
    crate::execution::recipe_resolution::resolve_execution_recipe(orch, project_id, &facts, recipe)
        .await
}

/// What an issue create's `execution` would resolve to, for a dry run.
pub async fn preview_create_recipe(
    orch: &Orchestrator,
    project_key: &str,
    title: &str,
    description: Option<&str>,
    labels: Option<&[String]>,
    parent_uri: Option<&str>,
    recipe: Option<&str>,
) -> Result<crate::execution::recipe_resolution::RecipeResolution, String> {
    let owning_db = orch.db.for_project(project_key).await;
    let ctx = lookup_project_by_key(&owning_db, project_key).await?;
    resolve_create_recipe(
        orch,
        &ctx.project_id,
        title,
        description,
        labels,
        parent_uri,
        recipe,
    )
    .await
}

async fn lookup_project_by_key(db: &LocalDb, key: &str) -> Result<ProjectContext, String> {
    let key = cairn_uri::canonical_project(key);
    let lookup_key = key.clone();
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, key FROM projects WHERE key = ?1 COLLATE NOCASE LIMIT 1",
                    (lookup_key.as_str(),),
                )
                .await?;
            rows.next()
                .await?
                .map(|row| {
                    Ok::<_, DbError>(ProjectContext {
                        project_id: row.text(0)?,
                        project_key: row.text(1)?,
                    })
                })
                .transpose()?
                .ok_or_else(|| DbError::Row(format!("No project found with key '{}'", lookup_key)))
        })
    })
    .await
    .map_err(|_| format!("No project found with key '{}'", key))
}

async fn lookup_project_context(
    db: &LocalDb,
    request: &McpCallbackRequest,
) -> Result<ProjectContext, String> {
    if let Some(run_id) = request.run_id.as_deref() {
        let run_id = run_id.to_string();
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "
                        SELECT p.id, p.key
                        FROM runs r
                        JOIN jobs j ON r.job_id = j.id
                        JOIN projects p ON j.project_id = p.id
                        WHERE r.id = ?1
                        LIMIT 1
                        ",
                        (run_id.as_str(),),
                    )
                    .await?;
                rows.next()
                    .await?
                    .map(|row| {
                        Ok::<_, DbError>(ProjectContext {
                            project_id: row.text(0)?,
                            project_key: row.text(1)?,
                        })
                    })
                    .transpose()?
                    .ok_or_else(|| DbError::Row(format!("No run found with id '{}'", run_id)))
            })
        })
        .await
        .map_err(|e| e.to_string())
    } else {
        Err("Missing authenticated run identity for project-scoped issue operation".to_string())
    }
}

/// The node a run acts for: the run's job, walked up `jobs.parent_job_id` past
/// **delegated task** jobs only. Returns `None` when the run has no job.
///
/// `parent_job_id` carries two different relationships, and only one of them is
/// a change of owner. A delegated sub-task hangs off the node that spawned it
/// and is ephemeral — it runs once, returns its result, and is never resumed —
/// so a child issue it files belongs to the node it acted for, not to itself
/// (CAIRN-1302). A `branchMode: inherit` agent node carries the same edge for an
/// entirely different reason: to share its upstream's branch and worktree. It is
/// a first-class node of the recipe with its own session and lifecycle, so a
/// child IT files belongs to IT — walking past it would hand a live coordinator's
/// children to the planner upstream of it, which is the CAIRN-3712 failure again.
///
/// The execution snapshot draws exactly this distinction already:
/// `delegated_packets[].materialized_node_ids` records which node ids a
/// delegation created. Anything not named there is an authored recipe node.
/// When the answer cannot be established — no snapshot, no recipe node id, an
/// unparseable snapshot — the walk continues, preserving the older behavior for
/// rows that predate the distinction.
async fn owning_node_job_for_run(
    conn: &cairn_db::storage::TrackedConnection,
    run_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT job_id FROM runs WHERE id = ?1 LIMIT 1",
            params![run_id],
        )
        .await?;
    let Some(mut job_id) = (match rows.next().await? {
        Some(row) => row.opt_text(0)?,
        None => None,
    }) else {
        return Ok(None);
    };

    // Bounded by tree depth; the guard defends against a cycle in malformed data
    // rather than ever being hit in practice.
    for _ in 0..64 {
        let mut prows = conn
            .query(
                "SELECT parent_job_id, execution_id, recipe_node_id FROM jobs WHERE id = ?1 LIMIT 1",
                params![job_id.as_str()],
            )
            .await?;
        let Some(row) = prows.next().await? else {
            break;
        };
        let Some(parent_job_id) = row.opt_text(0)? else {
            break;
        };
        if !is_delegated_task_node(
            conn,
            row.opt_text(1)?.as_deref(),
            row.opt_text(2)?.as_deref(),
        )
        .await?
        {
            break;
        }
        job_id = parent_job_id;
    }
    Ok(Some(job_id))
}

/// Whether `recipe_node_id` was materialized by a delegation in `execution_id`'s
/// snapshot, rather than authored as a node of the recipe. `true` when it cannot
/// be decided, so an undecidable job is walked past exactly as it always was.
async fn is_delegated_task_node(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: Option<&str>,
    recipe_node_id: Option<&str>,
) -> DbResult<bool> {
    let (Some(execution_id), Some(recipe_node_id)) = (execution_id, recipe_node_id) else {
        return Ok(true);
    };
    let mut rows = conn
        .query(
            "SELECT 1 FROM executions WHERE id = ?1 LIMIT 1",
            params![execution_id],
        )
        .await?;
    if rows.next().await?.is_none() {
        return Ok(true);
    }
    drop(rows);
    match cairn_workflow::delegated_packets::find_by_node(conn, execution_id, recipe_node_id).await
    {
        Ok(packet) => Ok(packet.is_some()),
        Err(_) => Ok(true),
    }
}

/// The thread a run acts for, when it acts for one.
///
/// Starts from the run's owning node ([`owning_node_job_for_run`]), so a
/// sub-agent a thread session delegated resolves to the thread it was acting
/// for, while an authored node keeps its own identity. `jobs.thread_id` is the
/// single durable record of that ownership (`threads::job_owner`); the
/// transport-level `McpCallbackRequest.thread_id` is a backend session
/// identifier and names no Cairn thread.
///
/// Scoped to `project_id` because the answer becomes a parent edge, and a
/// cross-project parent is refused everywhere else it can be asked for
/// (`resolve_parent_edge`) — a thread agent filing into another project's
/// issues gets no inferred parent rather than an edge that routes attention out
/// of the project owning the work.
///
/// Fail-soft like the `parent_job_id` lookup beside it: a run whose job rows
/// live in another database (an agent filing into a team replica, CAIRN-2181)
/// resolves to `None`, leaving the issue unparented rather than failing.
async fn owning_thread_for_run(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    run_id: &str,
) -> DbResult<Option<String>> {
    let Some(job_id) = owning_node_job_for_run(conn, run_id).await? else {
        return Ok(None);
    };
    let mut rows = conn
        .query(
            "SELECT t.id
             FROM jobs j
             JOIN threads t ON t.id = j.thread_id
             WHERE j.id = ?1 AND t.project_id = ?2
             LIMIT 1",
            params![job_id.as_str(), project_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => row.opt_text(0),
        None => Ok(None),
    }
}

/// Validate and canonicalize an issue or thread parent URI before insertion.
pub fn canonicalize_parent_uri(value: &str) -> Result<String, String> {
    let trimmed = value.trim();
    if trimmed.starts_with("cairn:~") {
        return Err(format!(
            "payload.parent must be the parent's canonical URI; cairn:~/ resolves to the node making this write, not the parent: {trimmed}"
        ));
    }
    let parsed = cairn_uri::parse_uri(trimmed);
    if let Some((project, home)) = parsed.as_ref().and_then(cairn_uri::thread_root) {
        return Ok(cairn_uri::build_thread_uri(&project, &home));
    }
    match parsed {
        Some(cairn_uri::CairnResource::Issue { project, number }) => {
            Ok(cairn_uri::build_issue_uri(&project, number))
        }
        _ => Err(format!(
            "payload.parent must be a canonical issue URI like cairn://p/CAIRN/123 or a canonical thread URI like cairn://p/CAIRN/thread-name: {trimmed}"
        )),
    }
}

/// Append a section without duplicating an identical trailing section.
pub fn append_description_section(description: &str, section: &str) -> Option<String> {
    if description == section
        || description
            .strip_suffix(section)
            .is_some_and(|prefix| prefix.ends_with("\n\n"))
    {
        return None;
    }
    let separator = if description.is_empty() || description.ends_with("\n\n") {
        ""
    } else if description.ends_with('\n') {
        "\n"
    } else {
        "\n\n"
    };
    Some(format!("{description}{separator}{section}"))
}

pub struct IssuePatchFields {
    pub title: Option<String>,
    pub description: Option<String>,
    pub labels: Option<Vec<String>>,
    pub description_section: Option<String>,
    /// Resolution to apply via [`crate::issues::status::update_status`]. Only
    /// `merged`/`closed` are accepted at the URI layer; callers validate before
    /// setting this. `None` leaves the resolution untouched.
    pub status: Option<String>,
    /// Close as a duplicate of this issue number of the same project, recorded
    /// with the closure ([`crate::issues::duplicates`]). Callers set `status`
    /// to `closed` with it.
    pub duplicate_of: Option<i32>,
    /// Re-parenting. `None` leaves parent untouched; `Some(None)` orphans the
    /// issue (clears both parent columns); `Some(Some(uri))` adopts under the
    /// given canonical issue or thread URI. The URI is resolved to the edge it
    /// names, validated same-project, and — for an issue parent — checked for
    /// parent-chain cycles inside the update transaction.
    pub parent: Option<Option<String>>,
    /// An in-place `{old_string, new_string}` edit of the title or description.
    /// It is applied inside the update transaction to the text as stored, and
    /// then written exactly as a whole-field value for that field would be.
    pub text_edit: Option<IssueTextEdit>,
}

/// The issue text an in-place edit applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IssueTextField {
    Title,
    Description,
}

impl IssueTextField {
    /// The payload key that sets this field whole.
    pub fn key(self) -> &'static str {
        match self {
            Self::Title => "title",
            Self::Description => "description",
        }
    }
}

/// An owned [`TextReplacement`] aimed at the issue's text, so it can travel
/// into the update transaction.
#[derive(Debug, Clone)]
pub struct IssueTextEdit {
    /// The field the caller named. `None` edits the description when it
    /// contains old_string, and otherwise the one other field that does
    /// ([`TextReplacement::apply_where_found`]).
    pub field: Option<IssueTextField>,
    pub old: String,
    pub new: String,
    pub replace_all: bool,
}

/// An in-place edit applied to the issue's text as it stands.
#[derive(Debug)]
pub struct IssueTextEdited {
    /// Each edited field with its whole new text. One field in practice: the
    /// description is the default and takes any edit it contains, leaving the
    /// title as the only other candidate.
    pub edits: Vec<(IssueTextField, String)>,
    /// Present when the field was found by searching rather than named or
    /// defaulted, so the reply can say where the edit went.
    pub adjustment: Option<cairn_common::adjustment::Adjustment>,
}

impl IssueTextEdited {
    pub fn edited(&self, field: IssueTextField) -> bool {
        self.edits.iter().any(|(edited, _)| *edited == field)
    }
}

impl IssueTextEdit {
    /// Apply the edit to the issue's current title and description.
    pub(crate) fn apply_to(
        &self,
        title: &str,
        description: &str,
    ) -> Result<IssueTextEdited, String> {
        let replacement = TextReplacement {
            old: &self.old,
            new: &self.new,
            replace_all: self.replace_all,
        };
        if let Some(field) = self.field {
            let current = match field {
                IssueTextField::Title => title,
                IssueTextField::Description => description,
            };
            return Ok(IssueTextEdited {
                edits: vec![(field, replacement.apply(current)?)],
                adjustment: None,
            });
        }
        let edited = replacement.apply_where_found(&FieldSearch {
            noun: FieldNoun::Field,
            owner: "this issue",
            default: Some(IssueTextField::Description.key()),
            texts: &[
                (IssueTextField::Description.key(), Some(description)),
                (IssueTextField::Title.key(), Some(title)),
            ],
        })?;
        let edits = edited
            .fields
            .into_iter()
            .map(|field| {
                let which = if field.name == IssueTextField::Title.key() {
                    IssueTextField::Title
                } else {
                    IssueTextField::Description
                };
                (which, field.replaced)
            })
            .collect();
        Ok(IssueTextEdited {
            edits,
            adjustment: edited.adjustment,
        })
    }
}

/// Validate an in-place edit against the issue as it stands, without writing:
/// the preview of an `{old_string, new_string}` patch refuses what applying it
/// would.
pub async fn check_issue_text_edit(
    orch: &Orchestrator,
    project_key: &str,
    issue_num: i32,
    edit: &IssueTextEdit,
) -> Result<IssueTextEdited, String> {
    let db = orch.db.for_project(project_key).await;
    let issue_id = relations::issue_id_for_project_number(&db, project_key, issue_num)
        .await
        .map_err(|e| format!("Failed to resolve issue: {e}"))?
        .ok_or_else(|| format!("Issue {project_key}/{issue_num} not found"))?;
    let issue = crate::issues::crud::get(&db, &issue_id)
        .await
        .map_err(|e| format!("Failed to load issue: {e}"))?
        .ok_or_else(|| format!("Issue {project_key}/{issue_num} not found"))?;
    edit.apply_to(&issue.title, &issue.description)
}

enum IssueRowUpdate {
    Updated {
        issue: Box<Issue>,
        created_labels: Vec<Label>,
        text_edited: Option<IssueTextEdited>,
        section_appended: bool,
    },
    NotFound,
    /// The in-place text edit did not apply; nothing was written.
    Refused(String),
}

async fn update_issue_row(
    db: &LocalDb,
    project_id: &str,
    issue_num: i32,
    patch: IssuePatchFields,
) -> DbResult<IssueRowUpdate> {
    let project_id = project_id.to_string();
    db.write(|conn| {
        let project_id = project_id.clone();
        let mut title = patch.title.clone();
        let mut description = patch.description.clone();
        let labels = patch.labels.clone();
        let parent = patch.parent.clone();
        let text_edit = patch.text_edit.clone();
        let description_section = patch.description_section.clone();
        let append_requested = description_section.is_some();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, title, COALESCE(description, '') FROM issues WHERE project_id = ?1 AND number = ?2",
                    params![project_id.as_str(), issue_num],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(IssueRowUpdate::NotFound);
            };
            let issue_id = row.text(0)?;
            let text_edited = match &text_edit {
                Some(edit) => match edit.apply_to(&row.text(1)?, &row.text(2)?) {
                    Ok(edited) => {
                        for (field, text) in &edited.edits {
                            match field {
                                IssueTextField::Title => title = Some(text.clone()),
                                IssueTextField::Description => description = Some(text.clone()),
                            }
                        }
                        Some(edited)
                    }
                    Err(refusal) => return Ok(IssueRowUpdate::Refused(refusal)),
                },
                None => None,
            };
            let mut section_appended = false;
            if let Some(section) = description_section {
                let stored = row.text(2)?;
                if let Some(extended) = append_description_section(description.as_deref().unwrap_or(&stored), &section) {
                    description = Some(extended);
                    section_appended = true;
                }
            }
            let now = chrono::Utc::now().timestamp() as i32;

            if title.is_some() || description.is_some() || labels.is_some() || !append_requested {
                conn.execute(
                    "
                    UPDATE issues
                    SET title = COALESCE(?1, title),
                        description = CASE WHEN ?2 IS NULL THEN description ELSE ?2 END,
                        updated_at = ?3
                    WHERE id = ?4
                    ",
                    params![
                        title.as_deref(),
                        description.as_deref(),
                        now,
                        issue_id.as_str()
                    ],
                )
                .await?;
            }

            let created_labels = match labels {
                Some(labels) => attach::replace_issue_labels(conn, &issue_id, &labels, now as i64)
                    .await
                    .map_err(DbError::Row)?,
                None => Vec::new(),
            };

            let reparenting = parent.is_some();
            if reparenting {
                // A reparent moves a child between threads' focus counts, which
                // may free a held start.
                crate::execution::gates::sweep::notify_gate_evidence_changed();
            }
            match parent {
                // Parent left untouched.
                None => {}
                // Orphan: clear the parent edge, whichever kind it was. With no
                // parent there is no coordinator to derive, so the child's
                // attention stops routing anywhere but its own watchers.
                Some(None) => {
                    conn.execute(
                        "UPDATE issues
                         SET parent_issue_id = NULL, parent_thread_id = NULL, updated_at = ?1
                         WHERE id = ?2",
                        params![now, issue_id.as_str()],
                    )
                    .await?;
                }
                // Adoption re-points the child's attention by itself: the
                // recipient is whoever drives the parent when a child fact next
                // occurs, so there is nothing to record here. The two columns
                // are one edge, so each branch sets its own and clears the other.
                Some(Some(parent_uri)) => {
                    match crate::issues::crud::resolve_parent_edge(conn, &project_id, &parent_uri)
                        .await?
                    {
                        crate::issues::crud::ParentEdge::Issue(parent_issue_id) => {
                            if parent_issue_id == issue_id {
                                return Err(DbError::Row(
                                    "an issue cannot be its own parent".into(),
                                ));
                            }
                            relations::validate_no_parent_cycle(conn, &issue_id, &parent_issue_id)
                                .await
                                .map_err(DbError::Row)?;
                            conn.execute(
                                "UPDATE issues
                                 SET parent_issue_id = ?1, parent_thread_id = NULL, updated_at = ?2
                                 WHERE id = ?3",
                                params![parent_issue_id.as_str(), now, issue_id.as_str()],
                            )
                            .await?;
                        }
                        // A thread confers no branch and cannot close a cycle in
                        // the issue parent chain, so neither check applies; the
                        // stale `parent_job_id` of a previous issue parent stays
                        // inert, since routing only consults it alongside a
                        // parent issue it belongs to.
                        crate::issues::crud::ParentEdge::Thread(thread_id) => {
                            conn.execute(
                                "UPDATE issues
                                 SET parent_thread_id = ?1, parent_issue_id = NULL, updated_at = ?2
                                 WHERE id = ?3",
                                params![thread_id.as_str(), now, issue_id.as_str()],
                            )
                            .await?;
                        }
                    }
                }
            }
            // A grant a thread delegated holds only while the thread parents
            // the issue; a move away ends it for the issue and its subtree.
            if reparenting {
                crate::authorization::buckets::lapse_reparented_conn(
                    conn,
                    &project_id,
                    &issue_id,
                    chrono::Utc::now().timestamp(),
                )
                .await?;
            }

            crate::issues::crud::load_conn(conn, &issue_id)
                .await
                .map(|issue| IssueRowUpdate::Updated {
                    issue: Box::new(issue),
                    created_labels,
                    text_edited,
                    section_appended,
                })
        })
    })
    .await
}

pub async fn update_issue_by_project_number(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project_key: &str,
    issue_num: i32,
    patch: IssuePatchFields,
) -> Result<String, String> {
    if patch.title.is_none()
        && patch.description.is_none()
        && patch.description_section.is_none()
        && patch.labels.is_none()
        && patch.status.is_none()
        && patch.parent.is_none()
        && patch.text_edit.is_none()
    {
        return Err("No fields to update".to_string());
    }

    // Resolve the owning DB by key (CAIRN-2181): a team project's issue row lives
    // in its team replica, so the field/parent/dependency/label writes must
    // target the same DB the row is read from. Without a key, authenticated run
    // identity selects the owning replica; ambient callers must supply project context.
    let (owning_db, ctx) = if project_key.is_empty() {
        // A team run's run/job rows live in its replica (CAIRN-2182): route the
        // run-id context lookup to the owning DB so it doesn't error `No run
        // found` against the private DB. An ambient request stays on the private DB.
        let lookup_db = match request.run_id.as_deref() {
            Some(run_id) => cairn_core_base::routing::routing_db_for_id(&orch.db, run_id)
                .await
                .map_err(|e| e.to_string())?,
            None => orch.db.local.clone(),
        };
        let ctx = lookup_project_context(&lookup_db, request).await?;
        let db = orch.db.for_project(&ctx.project_key).await;
        (db, ctx)
    } else {
        let db = orch.db.for_project(project_key).await;
        let ctx = lookup_project_by_key(&db, project_key).await?;
        (db, ctx)
    };

    let title_set = patch.title.is_some();
    let patch_duplicate_of = patch.duplicate_of;
    let description_set = patch.description.is_some();
    let labels_changed = patch.labels.is_some();
    let status = patch.status.clone();

    // The owner a duplicate closure names, as an issue id, resolved before
    // anything is written so a missing owner refuses the whole patch.
    let duplicate_of = match patch.duplicate_of {
        Some(owner_num) => Some(
            crate::issues::relations::issue_id_for_project_number(
                &owning_db,
                &ctx.project_key,
                owner_num,
            )
            .await
            .map_err(|e| format!("Failed to resolve issue: {e}"))?
            .ok_or_else(|| {
                format!(
                    "duplicate_of names {}/{owner_num}, which does not exist; nothing was changed.",
                    ctx.project_key
                )
            })?,
        ),
        None => None,
    };

    // A resolution is checked before any field of this write is applied. The
    // resolution itself is applied last (see below), so checking it there too
    // would let a refused `{title, status}` patch rename the issue and then
    // report that it changed nothing — and a caller retrying "the same write"
    // would repeat the rename.
    if let Some(status) = status.as_deref() {
        let issue_id = crate::issues::relations::issue_id_for_project_number(
            &owning_db,
            &ctx.project_key,
            issue_num,
        )
        .await
        .map_err(|e| format!("Failed to resolve issue: {e}"))?
        .ok_or_else(|| format!("Issue {}/{} not found", ctx.project_key, issue_num))?;
        crate::issues::status::check_resolution(
            orch,
            &issue_id,
            status,
            duplicate_of.as_deref(),
            crate::issues::status::ResolutionActor::Agent,
        )
        .await
        .map_err(|refusal| refusal.to_string())?;
    }
    let (issue, created_labels, text_edited, section_appended) =
        match update_issue_row(&owning_db, &ctx.project_id, issue_num, patch)
            .await
            .map_err(|e| format!("Failed to update issue: {e}"))?
        {
            IssueRowUpdate::Updated {
                issue,
                created_labels,
                text_edited,
                section_appended,
            } => (*issue, created_labels, text_edited, section_appended),
            IssueRowUpdate::NotFound => {
                return Err(format!("Issue {}/{} not found", ctx.project_key, issue_num))
            }
            IssueRowUpdate::Refused(refusal) => return Err(refusal),
        };

    // Both prose fields contribute to the shared issue vector.
    let issue_uri = cairn_uri::build_issue_uri(&ctx.project_key, issue.number);
    let description_changed = description_set
        || section_appended
        || text_edited
            .as_ref()
            .is_some_and(|edited| edited.edited(IssueTextField::Description));
    let title_changed = title_set
        || text_edited
            .as_ref()
            .is_some_and(|edited| edited.edited(IssueTextField::Title));
    if description_changed || title_changed {
        orch.enqueue_resource_embed(
            &issue_uri,
            crate::embeddings::resources::issue_embed_text(&issue.title, Some(&issue.description)),
        );
    }

    if let Err(e) = orch.services.emitter.emit(
        "db-change",
        crate::notify::issue_db_change(&issue, "update"),
    ) {
        log::error!("Failed to emit db-change event: {}", e);
    }
    orch.invalidate_sidebar_active_issues();
    emit_labels_created(orch, &created_labels);
    if labels_changed {
        if let Err(e) = orch.services.emitter.emit(
            "db-change",
            crate::notify::issue_labels_db_change("update", &issue.id, &issue.project_id),
        ) {
            log::error!("Failed to emit db-change event: {}", e);
        }
    }

    // Apply a resolution change last so update_status's own sync/emit carries the
    // final issue state; the field sync above would otherwise overwrite it with a
    // stale (pre-resolution) snapshot.
    let update = match (status.as_deref(), duplicate_of.as_deref()) {
        (Some(_), Some(owner_id)) => crate::issues::status::close_as_duplicate(
            orch,
            &issue.id,
            owner_id,
            crate::issues::status::ResolutionActor::Agent,
        )
        .await
        .map_err(|refusal| refusal.to_string())?,
        (Some(status), None) => crate::issues::status::update_status(
            orch,
            &issue.id,
            status,
            crate::issues::status::ResolutionActor::Agent,
        )
        .await
        .map_err(|refusal| refusal.to_string())?,
        (None, _) => crate::issues::status::StatusUpdate::default(),
    };

    let mut reply = format!(
        "Patched issue {}/{}{}",
        ctx.project_key,
        issue.number,
        status.map(|s| format!(" (status={s})")).unwrap_or_default()
    );
    if let Some(owner_num) = patch_duplicate_of {
        reply.push_str(&format!(
            "\nClosed as a duplicate of {}/{owner_num}.",
            ctx.project_key
        ));
    }
    if let Some(adjustment) = text_edited.and_then(|edited| edited.adjustment) {
        reply.push('\n');
        reply.push_str(&adjustment.to_string());
    }
    for line in update.report_lines() {
        reply.push('\n');
        reply.push_str(&line);
    }
    Ok(reply)
}

/// Hang issue `number` of `project_key` from thread `thread_id` when it has no
/// parent of either kind, through the one conditional write
/// ([`crate::issues::crud::adopt_unparented_into_thread_conn`]): an existing
/// parent, including one assigned a moment ago, stands. A changed edge is
/// announced the way an explicit reparent is, since it moves the issue into
/// that thread's focus count and re-points its attention; an unchanged one
/// announces nothing.
pub async fn adopt_unparented_issue_into_thread(
    orch: &Orchestrator,
    project_key: &str,
    number: i32,
    thread_id: &str,
) -> Result<crate::issues::crud::ThreadAdoption, String> {
    let db = orch.db.for_project(project_key).await;
    let ctx = lookup_project_by_key(&db, project_key).await?;
    let issue_id = relations::issue_id_for_project_number(&db, &ctx.project_key, number)
        .await
        .map_err(|e| format!("Failed to resolve issue: {e}"))?
        .ok_or_else(|| format!("Issue {}/{} not found", ctx.project_key, number))?;
    let now = chrono::Utc::now().timestamp();
    let adoption = db
        .write(|conn| {
            let (project_id, issue_id, thread_id) = (
                ctx.project_id.clone(),
                issue_id.clone(),
                thread_id.to_string(),
            );
            Box::pin(async move {
                crate::issues::crud::adopt_unparented_into_thread_conn(
                    conn,
                    &project_id,
                    &issue_id,
                    &thread_id,
                    now,
                )
                .await
            })
        })
        .await
        .map_err(|e| format!("Failed to adopt issue: {e}"))?;
    if matches!(adoption, crate::issues::crud::ThreadAdoption::Adopted(_)) {
        crate::execution::gates::sweep::notify_gate_evidence_changed();
        if let Ok(Some(issue)) = crate::issues::crud::get(&db, &issue_id).await {
            if let Err(e) = orch.services.emitter.emit(
                "db-change",
                crate::notify::issue_db_change(&issue, "update"),
            ) {
                log::error!("Failed to emit db-change event: {}", e);
            }
        }
        orch.invalidate_sidebar_active_issues();
    }
    Ok(adoption)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;

    async fn migrated_db() -> LocalDb {
        cairn_core_base::storage::migrated_test_db("issues-handler.db").await
    }

    /// Seed a project, a coordinator (recipe-root) job, a delegated sub-task
    /// job under it, and a run on each.
    async fn seed_jobs(db: &LocalDb) {
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('p', 'w', 'Project', 'proj', '/tmp/repo', 1, 1);
            INSERT INTO jobs(id, project_id, status, created_at, updated_at)
             VALUES('coord', 'p', 'running', 1, 1);
            INSERT INTO jobs(id, project_id, status, parent_job_id, created_at, updated_at)
             VALUES('subtask', 'p', 'complete', 'coord', 2, 2);
            INSERT INTO runs(id, job_id, status, created_at, updated_at)
             VALUES('run-coord', 'coord', 'running', 1, 1);
            INSERT INTO runs(id, job_id, status, created_at, updated_at)
             VALUES('run-subtask', 'subtask', 'running', 2, 2);
            ",
        )
        .await
        .unwrap();
    }

    fn test_orchestrator(db: LocalDb) -> Orchestrator {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.keep();
        let config_dir = root.join("config");
        std::fs::create_dir_all(config_dir.join("agents")).unwrap();
        std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
        let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
        let services = Arc::new(TestServicesBuilder::new().build());
        OrchestratorBuilder::new(
            db_state,
            services,
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    fn request(run_id: Option<&str>) -> McpCallbackRequest {
        McpCallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp/repo".to_string(),
            run_id: run_id.map(ToString::to_string),
            tool: "write".to_string(),
            payload: serde_json::Value::Null,
            tool_use_id: None,
            origin: None,
        }
    }

    /// Adopting and orphaning an issue moves its attention with the parent edge
    /// alone — no subscription row is minted, reconciled, or left behind.
    ///
    /// Adoption is not creation, so nothing records `coord` as the child's
    /// spawner; it receives the child by being the node currently driving the
    /// parent, which is what the `started_at` stamp makes it.
    #[tokio::test]
    async fn parent_patch_repoints_child_attention_without_minting_rows() {
        let db = migrated_db().await;
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w2', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('p2', 'w2', 'Project', 'proj', '/tmp/repo', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('parent', 'p2', 1, 'Parent', 'active', 'active', 'none', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('child', 'p2', 2, 'Child', 'active', 'active', 'none', 1, 1);
            INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at)
             VALUES('manual', 'p2', 'parent', 'running', 's-manual', 1, 1);
            INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, started_at, created_at, updated_at)
             VALUES('coord', 'p2', 'parent', 'running', 's-coord', 2, 2, 2);
            INSERT INTO runs(id, job_id, status, created_at, updated_at)
             VALUES('run-coord', 'coord', 'running', 1, 1);
            INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, state, created_by, created_at, updated_at, one_shot)
             VALUES('manual-sub', 'manual', 'issue', 'cairn://p/proj/2', 'active', 'agent', 1, 1, 0);
            ",
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db);

        update_issue_by_project_number(
            &orch,
            &request(Some("run-coord")),
            "proj",
            2,
            IssuePatchFields {
                title: None,
                description: None,
                labels: None,
                status: None,
                duplicate_of: None,
                parent: Some(Some("cairn://p/proj/1".to_string())),
                text_edit: None,
                description_section: None,
            },
        )
        .await
        .unwrap();

        // The adopting coordinator watches the child immediately, with nothing
        // persisted on its behalf.
        assert_eq!(
            crate::orchestrator::wakes::issue_watchers(&orch.db.local, "cairn://p/proj/2")
                .await
                .unwrap(),
            vec!["coord".to_string(), "manual".to_string()]
        );
        assert!(
            crate::orchestrator::wakes::list_subscriptions_for_job(&orch.db.local, "coord")
                .await
                .unwrap()
                .is_empty(),
            "the derived watch must not materialize a row"
        );

        update_issue_by_project_number(
            &orch,
            &request(Some("run-coord")),
            "proj",
            2,
            IssuePatchFields {
                title: None,
                description: None,
                labels: None,
                status: None,
                duplicate_of: None,
                parent: Some(None),
                text_edit: None,
                description_section: None,
            },
        )
        .await
        .unwrap();

        // Orphaned: the derived watch is gone with the parent edge, and the
        // manual watcher is untouched.
        assert_eq!(
            crate::orchestrator::wakes::issue_watchers(&orch.db.local, "cairn://p/proj/2")
                .await
                .unwrap(),
            vec!["manual".to_string()],
            "orphaning drops the derived watch and keeps manual watchers"
        );
    }

    /// The node a child issue was filed by, as recorded at creation.
    async fn spawning_node(db: &LocalDb, issue_id: &str) -> Option<String> {
        let issue_id = issue_id.to_string();
        db.read(|conn| {
            let issue_id = issue_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT parent_job_id FROM issues WHERE id = ?1",
                        params![issue_id.as_str()],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => row.opt_text(0),
                    None => Ok(None),
                }
            })
        })
        .await
        .unwrap()
    }

    /// A minimal execution snapshot whose one delegation materialized
    /// `delegated-node`. Every other node id in this execution is authored.
    fn snapshot_with_delegated_node() -> String {
        serde_json::json!({
            "recipe": {"id":"r","name":"R","description":null,"trigger":"manual","nodes":[],"edges":[]},
            "agents": {},
            "skills": {},
            "triggerContext": {"issueId":"parent","projectId":"p","triggerType":"manual"},
            "delegatedPackets": [{
                "id": "packet-1",
                "parentJobId": "coordinator",
                "origin": "task_tool",
                "title": "Explore",
                "problemStatement": "x",
                "agentConfigId": "Explore",
                "ownership": {"cwd": "/tmp"},
                "outputContract": {"schemaType": "return"},
                "status": "running",
                "materializedNodeIds": ["delegated-node"],
                "createdAt": 0
            }],
            "createdAt": 0
        })
        .to_string()
    }

    /// A `plan>coordinator` execution whose Coordinator is wired
    /// `branchMode: inherit`, so it carries `parent_job_id` pointing at the
    /// Planner exactly as a delegated sub-task would — plus a real delegated task
    /// under the Coordinator, so both meanings of that edge are present at once.
    async fn seed_inherit_mode_graph(db: &LocalDb) {
        let snapshot = snapshot_with_delegated_node();
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, next_issue_number, created_at, updated_at)
              VALUES('p','w','Project','proj','/tmp/repo',2,1,1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
              VALUES('parent','p',1,'Parent','active','active','none',1,1);
            ",
        )
        .await
        .unwrap();
        db.write(move |conn| {
            let snapshot = snapshot.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
                     VALUES('e1','r','parent','p','running',1,1,?1)",
                    params![snapshot.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        db.execute_script(
            "
            INSERT INTO jobs(id, project_id, issue_id, execution_id, recipe_node_id, node_name, status, current_session_id, created_at, updated_at)
              VALUES('planner','p','parent','e1','planner-1','Planner','complete','s-planner',1,1);
            INSERT INTO jobs(id, project_id, issue_id, execution_id, recipe_node_id, node_name, parent_job_id, status, current_session_id, created_at, updated_at)
              VALUES('coordinator','p','parent','e1','coordinator-1','Coordinator','planner','running','s-coord',1,1);
            INSERT INTO jobs(id, project_id, issue_id, execution_id, recipe_node_id, node_name, parent_job_id, status, current_session_id, created_at, updated_at)
              VALUES('subtask','p','parent','e1','delegated-node','Explore','coordinator','complete','s-subtask',2,2);
            INSERT INTO runs(id, project_id, job_id, issue_id, status, created_at, updated_at)
              VALUES('run-coordinator','p','coordinator','parent','live',1,1);
            INSERT INTO runs(id, project_id, job_id, issue_id, status, created_at, updated_at)
              VALUES('run-subtask','p','subtask','parent','live',2,2);
            ",
        )
        .await
        .unwrap();
    }

    /// A coordinator wired `branchMode: inherit` owns the children it files. That
    /// node carries `parent_job_id` to share its upstream's branch, not because
    /// anything delegated it; treating the edge as delegation would stamp the
    /// Planner and reproduce CAIRN-3712 on a graph shape recipes can express.
    #[tokio::test]
    async fn an_inherit_mode_node_owns_the_child_it_files() {
        let db = migrated_db().await;
        seed_inherit_mode_graph(&db).await;
        let orch = test_orchestrator(db);

        let outcome = create_issue_in_project(
            &orch,
            "proj",
            "Child".to_string(),
            None,
            None,
            None,
            Some("cairn://p/proj/1".to_string()),
            Some("run-coordinator".to_string()),
            cairn_core_base::issues::authorship::installation_machine_authorship(
                "test-installation",
                1,
            )
            .unwrap(),
        )
        .await
        .unwrap();

        assert_eq!(
            spawning_node(&orch.db.local, &outcome.issue_id)
                .await
                .as_deref(),
            Some("coordinator"),
            "an inherited branch is not a change of owner"
        );
    }

    /// The same graph from the other side: a delegated task under that
    /// inherit-mode coordinator is walked past, and the walk stops at the
    /// coordinator rather than continuing up its branch-inheritance edge.
    #[tokio::test]
    async fn a_delegated_task_files_for_its_node_and_no_further() {
        let db = migrated_db().await;
        seed_inherit_mode_graph(&db).await;
        let orch = test_orchestrator(db);

        let outcome = create_issue_in_project(
            &orch,
            "proj",
            "Child".to_string(),
            None,
            None,
            None,
            Some("cairn://p/proj/1".to_string()),
            Some("run-subtask".to_string()),
            cairn_core_base::issues::authorship::installation_machine_authorship(
                "test-installation",
                1,
            )
            .unwrap(),
        )
        .await
        .unwrap();

        assert_eq!(
            spawning_node(&orch.db.local, &outcome.issue_id)
                .await
                .as_deref(),
            Some("coordinator"),
        );
    }

    /// A child issue filed by an agent records the node that filed it — walking a
    /// delegated sub-task up to the node it is working for, since the sub-task
    /// acts on that node's behalf and the child's attention belongs there. This
    /// fixture carries no execution snapshot, so it also pins the undecidable
    /// case: with nothing to distinguish the edge, the walk continues.
    #[tokio::test]
    async fn creating_a_child_records_the_node_that_filed_it() {
        let db = migrated_db().await;
        seed_jobs(&db).await;
        db.execute_script(
            "
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('parent', 'p', 1, 'Parent', 'active', 'active', 'none', 1, 1);
            UPDATE projects SET next_issue_number = 2 WHERE id = 'p';
            UPDATE jobs SET issue_id = 'parent' WHERE id IN ('coord', 'subtask');
            ",
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db);

        let outcome = create_issue_in_project(
            &orch,
            "proj",
            "Child".to_string(),
            None,
            None,
            None,
            Some("cairn://p/proj/1".to_string()),
            Some("run-subtask".to_string()),
            cairn_core_base::issues::authorship::installation_machine_authorship(
                "test-installation",
                1,
            )
            .unwrap(),
        )
        .await
        .unwrap();

        assert_eq!(
            spawning_node(&orch.db.local, &outcome.issue_id)
                .await
                .as_deref(),
            Some("coord"),
            "a sub-task files on behalf of the node that delegated to it"
        );
    }

    /// Nothing is recorded without both halves of the fact: a human create has no
    /// filing node, and an unparented issue has no parent whose attention it
    /// could belong to. Both leave the routing to the live derivation.
    #[tokio::test]
    async fn a_create_with_no_run_or_no_parent_records_no_spawner() {
        let db = migrated_db().await;
        seed_jobs(&db).await;
        db.execute_script(
            "
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('parent', 'p', 1, 'Parent', 'active', 'active', 'none', 1, 1);
            UPDATE projects SET next_issue_number = 2 WHERE id = 'p';
            UPDATE jobs SET issue_id = 'parent' WHERE id IN ('coord', 'subtask');
            ",
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db);

        let by_human = create_issue_in_project(
            &orch,
            "proj",
            "Human child".to_string(),
            None,
            None,
            None,
            Some("cairn://p/proj/1".to_string()),
            None,
            cairn_core_base::issues::authorship::installation_machine_authorship(
                "test-installation",
                1,
            )
            .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(
            spawning_node(&orch.db.local, &by_human.issue_id).await,
            None
        );

        let unparented = create_issue_in_project(
            &orch,
            "proj",
            "Root issue".to_string(),
            None,
            None,
            None,
            None,
            Some("run-coord".to_string()),
            cairn_core_base::issues::authorship::installation_machine_authorship(
                "test-installation",
                1,
            )
            .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(
            spawning_node(&orch.db.local, &unparented.issue_id).await,
            None
        );
    }
}
