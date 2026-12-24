use std::sync::Arc;

use cairn_db::turso::params;
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RecipeCandidate {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct IssueFacts {
    pub title: String,
    pub description: Option<String>,
    pub labels: Vec<String>,
    pub parent: Option<String>,
}

pub struct ChooserInput<'a> {
    pub issue: &'a IssueFacts,
    pub candidates: &'a [RecipeCandidate],
}

#[derive(Debug, Clone, PartialEq)]
pub enum ChooserVerdict {
    Pick {
        recipe: String,
        reason: String,
        confidence: Option<f64>,
        measured_by: String,
    },
    Abstain {
        measured_by: String,
        reason: String,
    },
}

#[async_trait::async_trait]
pub trait RecipeChooser: Send + Sync {
    async fn choose(&self, input: ChooserInput<'_>) -> ChooserVerdict;
}

#[derive(Clone)]
pub struct InstalledChooser {
    pub chooser: Arc<dyn RecipeChooser>,
    pub decides: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecipeSource {
    Named,
    Chosen,
    WorkspaceDefault,
    DefaultAfterAbstain,
}

impl RecipeSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Named => "named",
            Self::Chosen => "chosen",
            Self::WorkspaceDefault => "workspace_default",
            Self::DefaultAfterAbstain => "default_after_abstain",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChooserOpinion {
    pub recipe: Option<String>,
    pub reason: String,
    pub confidence: Option<f64>,
    pub measured_by: String,
}

const NAMED_BY_CREATOR: &str = "named by creator";
const DEFAULT_SETTING: &str = "defaultRecipe setting";
const DEFAULT_UNSET: &str = "defaultRecipe unset";

// WHY: `chore` has no entry: its former name, `build`, now names the planned
// recipe and cannot redirect.
pub const FORMER_RECIPE_NAMES: &[(&str, &str)] = &[("planbuild", "build")];

pub const RECIPES_RENAMED_ON: &str = "2026-12-11";

pub fn current_recipe_name(id: &str) -> Option<&'static str> {
    FORMER_RECIPE_NAMES
        .iter()
        .find(|(former, _)| former.eq_ignore_ascii_case(id.trim()))
        .map(|(_, current)| *current)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FiledRecipe {
    pub id: String,
    pub former_name: Option<String>,
}

impl FiledRecipe {
    pub fn named(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            former_name: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefaultRecipe {
    pub id: String,
    pub set: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RecipeResolution {
    pub recipe: String,
    pub source: RecipeSource,
    pub reason: String,
    pub measured_by: String,
    pub confidence: Option<f64>,
    pub abstain_reason: Option<String>,
    pub chooser: Option<ChooserOpinion>,
    pub candidates: Vec<RecipeCandidate>,
    pub candidates_hash: String,
    pub former_name: Option<String>,
}

impl RecipeResolution {
    pub(crate) fn declarative() -> Self {
        Self {
            recipe: "declarative".into(),
            source: RecipeSource::Named,
            reason: "The filer supplied execution settings without a preset".into(),
            measured_by: cairn_domain::EXECUTION_CONTRACT_VERSION.into(),
            confidence: None,
            abstain_reason: None,
            chooser: None,
            candidates: Vec::new(),
            candidates_hash: candidates_hash(&[]),
            former_name: None,
        }
    }

    pub fn renamed_line(&self) -> Option<String> {
        let former = self.former_name.as_deref()?;
        let whose = match self.source {
            RecipeSource::Named => "",
            _ => ", which the workspace setting defaultRecipe still names",
        };
        Some(format!(
            "Filed on `{}`: `{former}` is its former name{whose} (since {RECIPES_RENAMED_ON} the \
             planned recipe is `build`; the unplanned one is `chore`).",
            self.recipe
        ))
    }

    pub fn line(&self) -> String {
        let why = match self.source {
            RecipeSource::Named => "named".to_string(),
            RecipeSource::Chosen => {
                let confidence = self
                    .confidence
                    .map(|confidence| format!(", {confidence:.2}"))
                    .unwrap_or_default();
                format!("{} ({}{confidence})", self.reason, self.measured_by)
            }
            RecipeSource::WorkspaceDefault => format!("workspace default ({})", self.measured_by),
            RecipeSource::DefaultAfterAbstain => format!(
                "workspace default, chooser abstained: {}",
                self.abstain_reason.as_deref().unwrap_or("no reason given")
            ),
        };
        format!("recipe: {} · {why}", self.recipe)
    }

    fn candidates_json(&self) -> String {
        serde_json::to_string(&self.candidates).unwrap_or_else(|_| "[]".to_string())
    }
}

pub(crate) fn recipe_end_line(recipe: &crate::models::RecipeSnapshot, project_key: &str) -> String {
    use crate::models::{RecipeNodeType, CONTEXT_OUT_HANDLE};
    let mut ends: Vec<String> = Vec::new();
    for node in &recipe.nodes {
        let end = match node.node_type {
            RecipeNodeType::Pr => Some("publishes a PR".to_string()),
            RecipeNodeType::Artifact => node
                .artifact_config
                .as_ref()
                .filter(|_| {
                    !recipe
                        .edges
                        .iter()
                        .any(|edge| edge.source_node_id == node.id)
                })
                .filter(|_| {
                    recipe.edges.iter().any(|edge| {
                        edge.target_node_id == node.id && edge.source_handle == CONTEXT_OUT_HANDLE
                    })
                })
                .map(|config| format!("ends in the {} artifact", config.name)),
            _ => None,
        };
        if let Some(end) = end.filter(|end| !ends.contains(end)) {
            ends.push(end);
        }
    }
    let report = ends.iter().any(|end| end == "ends in the report artifact");
    let ends = if ends.is_empty() {
        "ends with no PR and no artifact handoff".to_string()
    } else {
        ends.join(" or ")
    };
    let recipes = cairn_uri::CairnResource::ProjectRecipes {
        project: cairn_uri::canonical_project(project_key),
    }
    .to_uri();
    if report {
        format!("{ends} · for a different handoff, define a project recipe at {recipes}")
    } else {
        format!(
            "{ends} · for a result with no PR, file on the pack recipe `report`; \
             for another handoff, define a project recipe at {recipes}"
        )
    }
}

pub fn candidates_hash(candidates: &[RecipeCandidate]) -> String {
    let mut sorted = candidates.to_vec();
    sorted.sort_by(|a, b| a.id.cmp(&b.id));
    let json = serde_json::to_string(&sorted).unwrap_or_default();
    format!("{:x}", Sha256::digest(json.as_bytes()))
}

fn ids(candidates: &[RecipeCandidate]) -> String {
    if candidates.is_empty() {
        "none".to_string()
    } else {
        candidates
            .iter()
            .map(|candidate| candidate.id.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    }
}

fn opinion_of(verdict: ChooserVerdict, candidates: &[RecipeCandidate]) -> ChooserOpinion {
    match verdict {
        ChooserVerdict::Pick {
            recipe,
            reason,
            confidence,
            measured_by,
        } if candidates.iter().any(|candidate| candidate.id == recipe) => ChooserOpinion {
            recipe: Some(recipe),
            reason,
            confidence,
            measured_by,
        },
        ChooserVerdict::Pick {
            recipe,
            confidence,
            measured_by,
            ..
        } => {
            log::warn!(
                "recipe chooser {measured_by} picked '{recipe}', which is not a candidate; read as an abstain"
            );
            ChooserOpinion {
                recipe: None,
                reason: format!("picked '{recipe}', which is not a recipe this creator may start"),
                confidence,
                measured_by,
            }
        }
        ChooserVerdict::Abstain {
            measured_by,
            reason,
        } => ChooserOpinion {
            recipe: None,
            reason,
            confidence: None,
            measured_by,
        },
    }
}

fn settle(
    named: Option<FiledRecipe>,
    mut candidates: Vec<RecipeCandidate>,
    verdict: Option<(ChooserVerdict, bool)>,
    default: DefaultRecipe,
    default_loads: impl FnOnce(&str) -> Result<String, String>,
) -> Result<RecipeResolution, String> {
    candidates.sort_by(|a, b| a.id.cmp(&b.id));
    let decides = verdict.as_ref().is_some_and(|(_, decides)| *decides);
    let chooser = verdict.map(|(verdict, _)| opinion_of(verdict, &candidates));
    let candidates_hash = candidates_hash(&candidates);
    let resolution = |recipe: String, source, reason: String, measured_by: String| {
        let candidates = candidates.clone();
        RecipeResolution {
            recipe,
            source,
            reason,
            measured_by,
            confidence: None,
            abstain_reason: None,
            chooser: chooser.clone(),
            candidates,
            candidates_hash: candidates_hash.clone(),
            former_name: None,
        }
    };

    if let Some(named) = named {
        let reason = match &named.former_name {
            Some(former) => format!("named `{former}`, the former name of `{}`", named.id),
            None => "named".to_string(),
        };
        let mut named_resolution = resolution(
            named.id,
            RecipeSource::Named,
            reason,
            NAMED_BY_CREATOR.to_string(),
        );
        named_resolution.former_name = named.former_name;
        return Ok(named_resolution);
    }
    if let Some(opinion) = chooser.as_ref().filter(|_| decides) {
        if let Some(recipe) = &opinion.recipe {
            let mut chosen = resolution(
                recipe.clone(),
                RecipeSource::Chosen,
                opinion.reason.clone(),
                opinion.measured_by.clone(),
            );
            chosen.confidence = opinion.confidence;
            return Ok(chosen);
        }
    }
    let abstained = chooser
        .as_ref()
        .filter(|opinion| decides && opinion.recipe.is_none())
        .map(|opinion| opinion.reason.clone());
    let recipe = default_loads(&default.id).map_err(|why| {
        let id = &default.id;
        let fix = if default.set {
            "Set defaultRecipe to a recipe that starts in this project, or name a recipe"
        } else {
            "defaultRecipe is unset, so this is the pack's planned recipe; set defaultRecipe to \
             a recipe that starts in this project, or name a recipe"
        };
        format!(
            "The default recipe '{id}' cannot start here: {why}. {fix}. Recipes here: {}",
            ids(&candidates)
        )
    })?;
    let former_name = current_recipe_name(&default.id)
        .filter(|current| recipe == *current)
        .map(|_| default.id.clone());
    let (source, reason) = match &abstained {
        Some(_) => (
            RecipeSource::DefaultAfterAbstain,
            "workspace default after the chooser abstained".to_string(),
        ),
        None => (
            RecipeSource::WorkspaceDefault,
            "workspace default".to_string(),
        ),
    };
    let reason = match &former_name {
        Some(former) => {
            format!("{reason}; defaultRecipe names `{former}`, the former name of `{recipe}`")
        }
        None => reason,
    };
    let measured_by = if default.set {
        DEFAULT_SETTING
    } else {
        DEFAULT_UNSET
    };
    let mut defaulted = resolution(recipe, source, reason, measured_by.to_string());
    defaulted.abstain_reason = abstained;
    defaulted.former_name = former_name;
    Ok(defaulted)
}

pub(crate) async fn resolve_execution_recipe(
    orch: &Orchestrator,
    project_id: &str,
    issue: &IssueFacts,
    named: Option<&str>,
) -> Result<RecipeResolution, String> {
    let candidates: Vec<RecipeCandidate> = orch
        .list_picker_recipes(project_id)
        .unwrap_or_else(|error| {
            log::warn!("recipe candidates for project {project_id} could not be listed: {error}");
            Vec::new()
        })
        .into_iter()
        .map(|recipe| RecipeCandidate {
            id: recipe.id,
            name: recipe.name,
            description: recipe.description,
        })
        .collect();
    let named = crate::execution::recipe::resolve_filed_recipe_id(orch, project_id, named).await?;
    let verdict = match orch.recipe_chooser() {
        Some(installed) => Some((
            installed
                .chooser
                .choose(ChooserInput {
                    issue,
                    candidates: &candidates,
                })
                .await,
            installed.decides,
        )),
        None => None,
    };
    let source = match named {
        Some(_) => None,
        None => Some(crate::execution::recipe::project_source_for_recipe(orch, project_id).await?),
    };
    let settings = orch.get_settings();
    let default = DefaultRecipe {
        id: settings.default_recipe_id().to_string(),
        set: settings.default_recipe.is_some(),
    };
    settle(named, candidates, verdict, default, |id| {
        let source = source
            .as_ref()
            .ok_or_else(|| format!("project {project_id} has no resolved config source"))?;
        let roots = crate::config::library_roots::roots(&orch.config_dir, Some(source));
        let (id, _) = crate::execution::recipe::carry_former_name(&roots, id)?;
        crate::execution::recipe::get_selected_recipe(&orch.config_dir, source, &id)
            .map(|recipe| recipe.id)
    })
}

pub(crate) async fn issue_facts(db: &LocalDb, issue_id: &str) -> Result<IssueFacts, String> {
    let issue_id = issue_id.to_string();
    db.read(|conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move {
            use cairn_core_base::storage::RowExt;
            let mut rows = conn
                .query(
                    "SELECT i.title, i.description, i.parent_issue_id,
                            (SELECT p.key FROM threads t JOIN projects p ON p.id = t.project_id
                              WHERE t.id = i.parent_thread_id),
                            (SELECT t.name FROM threads t WHERE t.id = i.parent_thread_id),
                            (SELECT tp.name FROM threads t JOIN threads tp ON tp.id = t.parent_thread_id
                              WHERE t.id = i.parent_thread_id)
                       FROM issues i WHERE i.id = ?1",
                    params![issue_id.as_str()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Err(cairn_core_base::storage::DbError::Row(format!(
                    "Issue {issue_id} not found"
                )));
            };
            let title = row.text(0)?;
            let description = row.opt_text(1)?.filter(|text| !text.is_empty());
            let parent_issue = row.opt_text(2)?;
            let thread = match (row.opt_text(3)?, row.opt_text(4)?) {
                (Some(key), Some(name)) => Some(cairn_uri::build_thread_uri(
                    &key,
                    &cairn_db::lineage::thread_home(name, row.opt_text(5)?),
                )),
                _ => None,
            };
            drop(rows);
            let parent = match parent_issue {
                Some(id) => crate::issues::relations::issue_uri_for_id(conn, &id)
                    .await
                    .ok(),
                None => thread,
            };
            let mut labels = Vec::new();
            let mut rows = conn
                .query(
                    "SELECT l.name FROM issue_labels il JOIN labels l ON l.id = il.label_id
                      WHERE il.issue_id = ?1 ORDER BY LOWER(l.name)",
                    params![issue_id.as_str()],
                )
                .await?;
            while let Some(row) = rows.next().await? {
                labels.push(row.text(0)?);
            }
            Ok(IssueFacts {
                title,
                description,
                labels,
                parent,
            })
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CreatorKind {
    Cli,
    Desktop,
    Thread,
    Agent,
    RouteDispatcher,
    #[default]
    System,
}

impl CreatorKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cli => "cli",
            Self::Desktop => "desktop",
            Self::Thread => "thread",
            Self::Agent => "agent",
            Self::RouteDispatcher => "route_dispatcher",
            Self::System => "system",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ResolutionCreator {
    pub kind: CreatorKind,
    pub uri: Option<String>,
}

impl ResolutionCreator {
    pub fn system() -> Self {
        Self {
            kind: CreatorKind::System,
            uri: None,
        }
    }

    pub fn desktop() -> Self {
        Self {
            kind: CreatorKind::Desktop,
            uri: None,
        }
    }

    pub fn route_dispatcher() -> Self {
        Self {
            kind: CreatorKind::RouteDispatcher,
            uri: None,
        }
    }

    pub async fn of_request(
        orch: &Orchestrator,
        request: &cairn_common::protocol::CallbackRequest,
    ) -> Self {
        if request.run_id.is_none() {
            return Self {
                kind: CreatorKind::Cli,
                uri: None,
            };
        }
        match cairn_core_base::run_context::lookup_home_uri_routed(&orch.db, request).await {
            Ok(home) => Self {
                kind: match cairn_uri::parse_uri(&home)
                    .as_ref()
                    .and_then(cairn_uri::thread_home_path)
                {
                    Some(_) => CreatorKind::Thread,
                    None => CreatorKind::Agent,
                },
                uri: Some(home),
            },
            Err(_) => Self {
                kind: CreatorKind::Agent,
                uri: None,
            },
        }
    }
}

pub(crate) struct ResolutionRecord<'a> {
    pub(crate) resolution: &'a RecipeResolution,
    pub(crate) project_id: &'a str,
    pub(crate) issue_id: &'a str,
    pub(crate) execution_id: &'a str,
    pub(crate) creator: &'a ResolutionCreator,
    pub(crate) overrides: Option<&'a serde_json::Value>,
    pub(crate) preview: &'a serde_json::Value,
    pub(crate) supersedes_execution_id: Option<&'a str>,
}

pub(crate) async fn record_resolution(
    db: &LocalDb,
    record: ResolutionRecord<'_>,
) -> Result<(), String> {
    let resolution = record.resolution;
    let chooser = resolution.chooser.clone();
    let values = (
        cairn_common::ids::mint_child(record.execution_id),
        record.project_id.to_string(),
        record.issue_id.to_string(),
        record.execution_id.to_string(),
        chrono::Utc::now().timestamp(),
        record.creator.uri.clone(),
        record.creator.kind.as_str(),
        resolution.source.as_str(),
        resolution.recipe.clone(),
        resolution.measured_by.clone(),
        resolution.reason.clone(),
        resolution.confidence,
        resolution.abstain_reason.clone(),
    );
    let chooser_values = (
        chooser.as_ref().and_then(|opinion| opinion.recipe.clone()),
        chooser.as_ref().and_then(|opinion| opinion.confidence),
        chooser.as_ref().map(|opinion| opinion.reason.clone()),
        chooser.as_ref().map(|opinion| opinion.measured_by.clone()),
    );
    let rest = (
        resolution.candidates_hash.clone(),
        resolution.candidates_json(),
        record.overrides.map(|value| value.to_string()),
        record.preview.to_string(),
        record.supersedes_execution_id.map(str::to_string),
    );
    db.write(move |conn| {
        let values = values.clone();
        let chooser_values = chooser_values.clone();
        let rest = rest.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO recipe_option_sets (project_id, candidates_hash, candidates, created_at)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (project_id, candidates_hash) DO NOTHING",
                params![
                    values.1.as_str(),
                    rest.0.as_str(),
                    rest.1.as_str(),
                    values.4
                ],
            )
            .await?;
            conn.execute(
                "INSERT INTO recipe_resolutions (
                    id, project_id, issue_id, execution_id, created_at, created_by,
                    created_by_kind, source, resolved_recipe, measured_by, reason, confidence,
                    abstain_reason, chooser_recipe, chooser_confidence, chooser_reason,
                    chooser_measured_by, candidates_hash, overrides, preview,
                    supersedes_execution_id)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16,
                         ?17, ?18, ?19, ?20, ?21)",
                params![
                    values.0.as_str(),
                    values.1.as_str(),
                    values.2.as_str(),
                    values.3.as_str(),
                    values.4,
                    values.5.as_deref(),
                    values.6,
                    values.7,
                    values.8.as_str(),
                    values.9.as_str(),
                    values.10.as_str(),
                    values.11,
                    values.12.as_deref(),
                    chooser_values.0.as_deref(),
                    chooser_values.1,
                    chooser_values.2.as_deref(),
                    chooser_values.3.as_deref(),
                    rest.0.as_str(),
                    rest.2.as_deref(),
                    rest.3.as_str(),
                    rest.4.as_deref()
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("Failed to record the recipe resolution: {error}"))
}

pub async fn resolution_block(
    conn: &cairn_core_base::storage::TrackedConnection,
    execution_id: &str,
) -> String {
    use cairn_core_base::storage::RowExt;
    let line = match stored_resolution_line(conn, execution_id).await {
        Some(line) => Some(match filed_shape(conn, execution_id).await {
            Some(shape) => format!("{line}\n{shape}"),
            None => line,
        }),
        None => None,
    };
    let mut edits = Vec::new();
    if let Ok(mut rows) = conn
        .query(
            "SELECT agent_id, changed, actor, before, after FROM execution_agent_edits
              WHERE execution_id = ?1 ORDER BY created_at, rowid",
            params![execution_id],
        )
        .await
    {
        while let Ok(Some(row)) = rows.next().await {
            let (Ok(agent), Ok(changed), Ok(before), Ok(after)) =
                (row.text(0), row.text(1), row.text(3), row.text(4))
            else {
                continue;
            };
            let changed: Vec<String> = serde_json::from_str(&changed).unwrap_or_default();
            let actor = row
                .opt_text(2)
                .ok()
                .flatten()
                .unwrap_or_else(|| "cli".into());
            edits.push(format!(
                "- {agent} edited ({}) by {actor}: {before} → {after}",
                changed.join(", ")
            ));
        }
    }
    if line.is_none() && edits.is_empty() {
        return String::new();
    }
    let mut block = String::from("\n## resolution\n");
    if let Some(line) = line {
        block.push_str(&line);
        block.push('\n');
    }
    if !edits.is_empty() {
        block.push_str("agent edits:\n");
        block.push_str(&edits.join("\n"));
        block.push('\n');
    }
    block
}

async fn filed_shape(
    conn: &cairn_core_base::storage::TrackedConnection,
    execution_id: &str,
) -> Option<String> {
    use cairn_core_base::storage::RowExt;
    let mut rows = conn
        .query(
            "SELECT e.snapshot, p.key,
                    (SELECT r.preview FROM recipe_resolutions r WHERE r.execution_id = e.id)
               FROM executions e JOIN issues i ON i.id = e.issue_id
               JOIN projects p ON p.id = i.project_id
              WHERE e.id = ?1",
            params![execution_id],
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    let snapshot = crate::config::snapshot_migrate::load(&row.opt_text(0).ok()??).ok()?;
    let key = row.text(1).ok()?;
    let preview: Vec<serde_json::Value> = row
        .opt_text(2)
        .ok()
        .flatten()
        .and_then(|preview| serde_json::from_str(&preview).ok())
        .unwrap_or_default();
    let mut lines = vec![recipe_end_line(&snapshot.recipe, &key)];
    for step in preview {
        let Some(node) = step.get("node").and_then(serde_json::Value::as_str) else {
            continue;
        };
        let name = snapshot
            .recipe
            .nodes
            .iter()
            .find(|candidate| candidate.id == node)
            .map_or(node, |candidate| candidate.name.as_str());
        let pick = match (
            step.get("model").and_then(serde_json::Value::as_str),
            step.get("error").and_then(serde_json::Value::as_str),
        ) {
            (Some(model), _) => model.to_string(),
            (None, Some(error)) => format!("could not launch ({error})"),
            (None, None) => "no prediction".to_string(),
        };
        lines.push(format!("{name} at filing: {pick}"));
    }
    Some(lines.join("\n"))
}

async fn stored_resolution_line(
    conn: &cairn_core_base::storage::TrackedConnection,
    execution_id: &str,
) -> Option<String> {
    use cairn_core_base::storage::RowExt;
    let mut rows = conn
        .query(
            "SELECT resolved_recipe, source, reason, measured_by, confidence, abstain_reason,
                    created_by_kind, created_by, supersedes_execution_id
               FROM recipe_resolutions WHERE execution_id = ?1",
            params![execution_id],
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    let source = match row.text(1).ok()?.as_str() {
        "named" => RecipeSource::Named,
        "chosen" => RecipeSource::Chosen,
        "default_after_abstain" => RecipeSource::DefaultAfterAbstain,
        _ => RecipeSource::WorkspaceDefault,
    };
    let resolution = RecipeResolution {
        recipe: row.text(0).ok()?,
        source,
        reason: row.text(2).ok()?,
        measured_by: row.text(3).ok()?,
        confidence: row.opt_f64(4).ok().flatten(),
        abstain_reason: row.opt_text(5).ok().flatten(),
        chooser: None,
        candidates: Vec::new(),
        candidates_hash: String::new(),
        former_name: None,
    };
    let by = match row.opt_text(7).ok().flatten() {
        Some(uri) => format!("{} {uri}", row.text(6).ok()?),
        None => row.text(6).ok()?,
    };
    Some(format!("{} · filed by {by}", resolution.line()))
}

#[cfg(any(test, feature = "test-utils"))]
#[cfg_attr(not(test), allow(unused_imports, dead_code))]
pub mod testing {

    pub fn loads(id: &str) -> Result<String, String> {
        Ok(id.to_string())
    }
}

#[cfg(test)]
mod tests {
    pub use super::testing::*;
    use super::*;
    fn candidate(id: &str, description: &str) -> RecipeCandidate {
        RecipeCandidate {
            id: id.to_string(),
            name: id.to_uppercase(),
            description: Some(description.to_string()),
        }
    }
    fn candidates() -> Vec<RecipeCandidate> {
        vec![
            candidate("build", "plan, then build"),
            candidate("chore", "build it"),
        ]
    }
    fn pick(recipe: &str) -> ChooserVerdict {
        ChooserVerdict::Pick {
            recipe: recipe.to_string(),
            reason: "a small fix".to_string(),
            confidence: Some(0.82),
            measured_by: "decide:qwen@v1".to_string(),
        }
    }
    fn set(id: &str) -> DefaultRecipe {
        DefaultRecipe {
            id: id.to_string(),
            set: true,
        }
    }
    fn unset() -> DefaultRecipe {
        DefaultRecipe {
            id: "build".to_string(),
            set: false,
        }
    }
    fn abstain() -> ChooserVerdict {
        ChooserVerdict::Abstain {
            measured_by: "decide:qwen@v1".to_string(),
            reason: "too close to call".to_string(),
        }
    }
    #[test]
    fn a_default_that_does_not_load_refuses_naming_the_setting_and_the_id() {
        settle(None, candidates(), None, set("gone"), |_| {
            Err("Recipe not found: gone".to_string())
        })
        .unwrap_err();
    }
    #[test]
    fn a_deciding_choosers_pick_in_the_set_is_chosen_with_its_answerer() {
        let resolved = settle(
            None,
            candidates(),
            Some((pick("build"), true)),
            set("chore"),
            loads,
        )
        .unwrap();
        assert_eq!(resolved.recipe, "build");
        assert_eq!(resolved.source, RecipeSource::Chosen);
        assert_eq!(resolved.measured_by, "decide:qwen@v1");
        assert_eq!(resolved.confidence, Some(0.82));
    }
    #[test]
    fn an_abstain_falls_back_to_the_default_labelled_as_a_fallback() {
        let resolved = settle(
            None,
            candidates(),
            Some((abstain(), true)),
            set("chore"),
            loads,
        )
        .unwrap();
        assert_eq!(resolved.source, RecipeSource::DefaultAfterAbstain);
        assert_eq!(
            resolved.abstain_reason.as_deref(),
            Some("too close to call")
        );
    }
    #[test]
    fn a_pick_outside_the_candidate_set_is_read_as_an_abstain() {
        let resolved = settle(
            None,
            candidates(),
            Some((pick("setup"), true)),
            set("chore"),
            loads,
        )
        .unwrap();
        assert_eq!(resolved.recipe, "chore");
        assert_eq!(resolved.source, RecipeSource::DefaultAfterAbstain);
        let opinion = resolved.chooser.unwrap();
        assert_eq!(opinion.recipe, None);
    }
    #[test]
    fn a_shadow_chooser_is_recorded_beside_what_ran() {
        let unnamed = settle(
            None,
            candidates(),
            Some((pick("build"), false)),
            set("chore"),
            loads,
        )
        .unwrap();
        assert_eq!(unnamed.recipe, "chore");
        assert_eq!(unnamed.source, RecipeSource::WorkspaceDefault);
        assert_eq!(
            unnamed.chooser.as_ref().unwrap().recipe.as_deref(),
            Some("build")
        );

        let named = settle(
            Some(FiledRecipe::named("chore")),
            candidates(),
            Some((pick("build"), true)),
            unset(),
            loads,
        )
        .unwrap();
        assert_eq!(named.recipe, "chore");
        assert_eq!(named.source, RecipeSource::Named);
        assert_eq!(
            named.chooser.as_ref().unwrap().recipe.as_deref(),
            Some("build")
        );
    }
    #[test]
    fn the_candidates_hash_ignores_order_and_moves_with_a_description() {
        let mut reversed = candidates();
        reversed.reverse();
        assert_eq!(candidates_hash(&candidates()), candidates_hash(&reversed));
        let mut edited = candidates();
        edited[0].description = Some("plan, then build, then review".into());
        assert_ne!(candidates_hash(&candidates()), candidates_hash(&edited));
    }
    #[test]
    fn a_former_name_as_default_is_carried_to_its_current_recipe_and_said() {
        let resolved = settle(None, candidates(), None, set("PlanBuild"), |id| {
            Ok(current_recipe_name(id).unwrap_or(id).to_string())
        })
        .unwrap();
        assert_eq!(resolved.recipe, "build");
        assert_eq!(resolved.former_name.as_deref(), Some("PlanBuild"));
        assert!(resolved
            .reason
            .contains("`PlanBuild`, the former name of `build`"));
        assert!(resolved
            .renamed_line()
            .unwrap()
            .starts_with("Filed on `build`: `PlanBuild` is its former name, which the workspace setting defaultRecipe still names"));

        let shipped = settle(None, candidates(), None, unset(), loads).unwrap();
        assert_eq!(shipped.recipe, "build");
        assert_eq!(shipped.measured_by, "defaultRecipe unset");
        assert_eq!(shipped.renamed_line(), None);
    }
}
