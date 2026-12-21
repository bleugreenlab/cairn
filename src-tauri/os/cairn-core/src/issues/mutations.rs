use crate::orchestrator::Orchestrator;
use cairn_db::turso::params;

use crate::callback::types::McpCallbackRequest;
use crate::issues::relations;
use crate::models::{Issue, Label};
use cairn_core_base::labels::attach;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_core_base::text_edits::text_replacement::{FieldNoun, FieldSearch, TextReplacement};

#[derive(Debug, Default, Clone)]
pub struct CreateExecutionSpec {
    pub contract: Option<crate::models::RequestedExecution>,
    pub principal: Option<crate::execution::gates::cancellation::Actor>,
    pub recipe: Option<String>,
    pub branch_target: Option<crate::models::BranchTarget>,
    pub continuity: Option<crate::models::Continuity>,
    pub creator: crate::execution::recipe_resolution::ResolutionCreator,
    pub overrides_filed: Option<serde_json::Value>,
    pub overrides: Option<crate::models::LaunchDeltas>,
    pub after: Vec<crate::routes::TriggerClause>,
    pub contribution: Option<crate::upstream_contributions::filing::ContributionFiling>,
    pub cut: Option<Vec<crate::upstream_contributions::cut::CutSourceRef>>,
    pub cut_onto: Option<crate::upstream_contributions::stack::CutOntoRef>,
}

impl CreateExecutionSpec {
    pub fn launch_customization(&self) -> Option<crate::models::LaunchCustomization> {
        use crate::models::LaunchCustomization;
        self.contract
            .clone()
            .map(LaunchCustomization::Contract)
            .or_else(|| self.overrides.clone().map(LaunchCustomization::Deltas))
            .or_else(|| {
                self.recipe
                    .is_none()
                    .then(|| LaunchCustomization::Contract(Default::default()))
            })
    }
}
#[derive(Debug)]
struct ProjectContext {
    project_id: String,
    project_key: String,
}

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

pub struct CreatedIssueOutcome {
    pub summary: String,
    pub issue_id: String,
    pub project_key: String,
    pub number: i32,
    pub uri: String,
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
    cairn_platform::stack::off_frame(|| {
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
    })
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
    let resolution = match &execution {
        Some(spec)
            if spec
                .contract
                .as_ref()
                .is_some_and(|contract| contract.preset.is_none()) =>
        {
            Some(crate::execution::recipe_resolution::RecipeResolution::declarative())
        }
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
                    spec.cut_onto.as_ref(),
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
    let mut prepared = None;
    if let (Some(spec), Some(resolution)) = (&execution, &resolution) {
        let upstream = match (&contribution, &cut) {
            (Some(_), _) => Some(crate::upstream_contributions::UpstreamKind::Steward),
            (None, Some(_)) => Some(crate::upstream_contributions::UpstreamKind::Cut),
            (None, None) => None,
        };
        if spec.contract.is_some() && spec.overrides.is_some() {
            return Err("Execution settings cannot be combined with graph overrides".into());
        }
        prepared = Some(Box::new(
            cairn_platform::stack::off_frame(|| {
                crate::execution::recipe::prepare_issue_launch(
                    orch,
                    None,
                    &resolution.recipe,
                    &ctx.project_id,
                    spec.launch_customization(),
                    spec.branch_target,
                    spec.continuity.clone(),
                    upstream,
                )
            })
            .await?,
        ));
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
        None => (
            format!(
                "Filed {label} with no execution; append {{recipe}} to {executions_uri} to start \
                 one."
            ),
            None,
        ),
        Some((spec, resolution)) => {
            let filing = crate::execution::filing::ExecutionFiling {
                prepared,
                contract: spec.contract,
                principal: spec.principal,
                resolution,
                creator: spec.creator,
                overrides_filed: spec.overrides_filed,
            };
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

pub async fn preview_create_recipe(
    orch: &Orchestrator,
    project_key: &str,
    title: &str,
    description: Option<&str>,
    labels: Option<&[String]>,
    parent_uri: Option<&str>,
    spec: &CreateExecutionSpec,
) -> Result<crate::execution::recipe_resolution::RecipeResolution, String> {
    let owning_db = orch.db.for_project(project_key).await;
    let ctx = lookup_project_by_key(&owning_db, project_key).await?;
    let resolution = if spec
        .contract
        .as_ref()
        .is_some_and(|contract| contract.preset.is_none())
    {
        crate::execution::recipe_resolution::RecipeResolution::declarative()
    } else {
        resolve_create_recipe(
            orch,
            &ctx.project_id,
            title,
            description,
            labels,
            parent_uri,
            spec.recipe.as_deref(),
        )
        .await?
    };
    crate::execution::filing::check_create_launch(
        orch,
        &ctx.project_id,
        &resolution.recipe,
        spec.launch_customization(),
        spec.branch_target,
        spec.continuity.clone(),
        None,
    )
    .await?;
    Ok(resolution)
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
    pub status: Option<String>,
    pub duplicate_of: Option<i32>,
    pub parent: Option<Option<String>>,
    pub text_edit: Option<IssueTextEdit>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IssueTextField {
    Title,
    Description,
}

impl IssueTextField {
    pub fn key(self) -> &'static str {
        match self {
            Self::Title => "title",
            Self::Description => "description",
        }
    }
}

#[derive(Debug, Clone)]
pub struct IssueTextEdit {
    pub field: Option<IssueTextField>,
    pub old: String,
    pub new: String,
    pub replace_all: bool,
}

#[derive(Debug)]
pub struct IssueTextEdited {
    pub edits: Vec<(IssueTextField, String)>,
    pub adjustment: Option<cairn_common::adjustment::Adjustment>,
}

impl IssueTextEdited {
    pub fn edited(&self, field: IssueTextField) -> bool {
        self.edits.iter().any(|(edited, _)| *edited == field)
    }
}

impl IssueTextEdit {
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
                crate::execution::gates::sweep::notify_gate_evidence_changed();
            }
            match parent {
                None => {}
                Some(None) => {
                    conn.execute(
                        "UPDATE issues
                         SET parent_issue_id = NULL, parent_thread_id = NULL, updated_at = ?1
                         WHERE id = ?2",
                        params![now, issue_id.as_str()],
                    )
                    .await?;
                }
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

    let (owning_db, ctx) = if project_key.is_empty() {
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

        assert_eq!(
            crate::orchestrator::wakes::issue_watchers(&orch.db.local, "cairn://p/proj/2")
                .await
                .unwrap(),
            vec!["manual".to_string()],
            "orphaning drops the derived watch and keeps manual watchers"
        );
    }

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
