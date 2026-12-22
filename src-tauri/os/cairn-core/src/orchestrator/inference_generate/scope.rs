use std::sync::Arc;

use cairn_uri::CairnResource;
use serde_json::Value;

use super::{get_generation, pool_key, GenerationRow, RUNNING};
use crate::callback::types::{ChangeItem, ChangeMode, ChangePayload, McpCallbackRequest};
use crate::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::storage::{LocalDb, RowExt};
const AGENT_MODE: &str = "agent";

pub(crate) const COMPLETION_ARTIFACTS: &[&str] = &["return", super::profile::PROFILE_ARTIFACT];

pub(crate) const GENERATION_OPERATIONS: &[&str] = &["outcome"];

const READ_TOOLS: &[&str] = &[
    "read",
    "read_batch",
    "read_web",
    "read_resource",
    "read_issue_resource",
    "search",
    "watch",
];

const ARTIFACT_ACTIONS: &[&str] = &["confirmed", "action", "defer", "precondition", "method"];

#[derive(Debug, Clone, PartialEq, Eq)]
struct Caller {
    job_id: Option<String>,
    execution_id: Option<String>,
    issue_ids: Vec<String>,
    home: Option<String>,
    local: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct Scope {
    generation: GenerationRow,
    home: Option<String>,
    bound: bool,
}

impl Scope {
    fn refusal(&self, what: &str) -> String {
        let generation = &self.generation;
        let doors = if self.bound {
            format!(
                " As the generation's bound session it may also submit its draft as `generated`, \
                 verify its current draft on pool {}, write `cairn:~/profile {{}}` once that passes, \
                 and patch its own generation ({}) with {}.",
                generation.pool,
                generation.id,
                GENERATION_OPERATIONS.join(", ")
            )
        } else {
            format!(" {}", self.closed())
        };
        format!(
            "This session generates an inference profile (generation {}, {} on {}) and may not {what}. \
             It may read, wait with a sole `waitFor:{{duration}}` run, ask the operator through its own \
             questions, keep its own todos and completion result, and preview a compose import \
             (`import:{{..., preview:true}}` on cairn://inference/profiles).{doors} Nothing in this call \
             was applied.",
            generation.id, generation.model, generation.pool
        )
    }

    fn closed(&self) -> String {
        if self.generation.state != RUNNING {
            format!(
                "The generation is {}, so its draft, verification, profile and outcome are closed to every session.",
                self.generation.state
            )
        } else {
            "The generation's draft, verification, profile and outcome are open only to the exact job, node \
             and execution its launch bound, and this session is not that one."
                .to_string()
        }
    }

    fn door(&self, what: &str) -> Result<(), String> {
        if self.bound {
            Ok(())
        } else {
            Err(format!("{what}. {}", self.closed()))
        }
    }
}

pub async fn refuse(orch: &Orchestrator, request: &McpCallbackRequest) -> Option<String> {
    refuse_in(&orch.db, request).await
}

async fn refuse_in(dbs: &DbState, request: &McpCallbackRequest) -> Option<String> {
    let run_id = request
        .run_id
        .as_deref()
        .filter(|run_id| !run_id.is_empty())?;
    let marker = match marker_for_run(&dbs.local, run_id).await {
        Ok(None) => return None,
        Ok(Some(marker)) => marker,
        Err(error) => {
            log::error!(
                "generation_scope_marker_unreadable: tool={} run={run_id}: {error}",
                request.tool
            );
            return Some(marker_refusal(run_id, &error));
        }
    };
    let scope = match scope_for_marked_run(dbs, run_id, &marker).await {
        Ok(scope) => scope,
        Err(error) => {
            log::error!(
                "generation_scope_lookup_failed: tool={} run={run_id} generation={}: {error}",
                request.tool,
                marker.generation_id
            );
            return Some(lookup_refusal(run_id, &marker.generation_id, &error));
        }
    };
    let refusal = classify(&scope, &request.tool, &request.payload).err()?;
    log::warn!(
        "generation_scope: refused tool={} run={run_id} generation={}: {refusal}",
        request.tool,
        scope.generation.id
    );
    Some(refusal)
}

fn marker_refusal(run_id: &str, error: &str) -> String {
    format!(
        "This call was not served: Cairn could not read whether run {run_id} belongs to an \
         inference profile generation ({error}). This is a failed lookup, not a scope violation, \
         and nothing in this call was applied. It refuses only this call; send it again."
    )
}

fn lookup_refusal(run_id: &str, generation_id: &str, error: &str) -> String {
    format!(
        "This call was not served: run {run_id} belongs to inference profile generation \
         {generation_id}, and Cairn could not read the run or its generation to judge the call \
         ({error}). This is a failed lookup, not a scope violation, and nothing in this call was \
         applied. A transient cause clears on its own and the same call can be sent again."
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Marker {
    generation_id: String,
    job_id: Option<String>,
    issue_id: Option<String>,
}

async fn marker_for_run(private: &LocalDb, run_id: &str) -> Result<Option<Marker>, String> {
    let run_id = run_id.to_string();
    private
        .read(|conn| {
            let run_id = run_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT generation_id, job_id, issue_id FROM inference_generation_runs
                         WHERE run_id = ?1",
                        (run_id.as_str(),),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                Ok(Some(Marker {
                    generation_id: row.text(0)?,
                    job_id: row.opt_text(1)?.filter(|job| !job.is_empty()),
                    issue_id: row.opt_text(2)?.filter(|issue| !issue.is_empty()),
                }))
            })
        })
        .await
        .map_err(|error| error.to_string())
}

async fn scope_for_marked_run(
    dbs: &DbState,
    run_id: &str,
    marker: &Marker,
) -> Result<Scope, String> {
    let generation = get_generation(&dbs.local, &marker.generation_id)
        .await?
        .ok_or_else(|| format!("generation {} has no record", marker.generation_id))?;
    let db = cairn_core_base::routing::routing_db_for_id(dbs, run_id)
        .await
        .map_err(|error| error.to_string())?;
    let local = Arc::ptr_eq(&db, &dbs.local);
    let caller = match caller(&db, run_id, local).await? {
        Some(mut caller) => {
            if let Some(job_id) = &caller.job_id {
                caller.home = cairn_core_base::jobs::queries::home_uri_for_job(&db, job_id)
                    .await
                    .map_err(|error| error.to_string())?
                    .map(|home| canonical(&home));
            }
            caller
        }
        None => Caller {
            job_id: marker.job_id.clone(),
            execution_id: None,
            issue_ids: marker.issue_id.iter().cloned().collect(),
            home: None,
            local: false,
        },
    };
    Ok(Scope {
        bound: binds(&generation, &caller),
        home: caller.home,
        generation,
    })
}

async fn caller(db: &LocalDb, run_id: &str, local: bool) -> Result<Option<Caller>, String> {
    let run_id = run_id.to_string();
    let row = db
        .read(|conn| {
            let run_id = run_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT r.job_id, r.issue_id, j.issue_id, j.execution_id
                         FROM runs r LEFT JOIN jobs j ON j.id = r.job_id
                         WHERE r.id = ?1 LIMIT 1",
                        (run_id.as_str(),),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                Ok(Some((
                    row.opt_text(0)?,
                    row.opt_text(1)?,
                    row.opt_text(2)?,
                    row.opt_text(3)?,
                )))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let Some((job_id, run_issue, job_issue, execution_id)) = row else {
        return Ok(None);
    };
    let mut issue_ids: Vec<String> = [run_issue, job_issue]
        .into_iter()
        .flatten()
        .filter(|issue| !issue.is_empty())
        .collect();
    issue_ids.dedup();
    Ok(Some(Caller {
        job_id: job_id.filter(|job_id| !job_id.is_empty()),
        execution_id: execution_id.filter(|execution| !execution.is_empty()),
        issue_ids,
        home: None,
        local,
    }))
}

pub(crate) async fn mark_run(
    private: &LocalDb,
    run_id: &str,
    job_id: Option<&str>,
    issue_ids: &[&str],
) -> Result<Option<String>, String> {
    let run_id = run_id.to_string();
    let job = job_id.unwrap_or_default().to_string();
    let first = issue_ids.first().copied().unwrap_or_default().to_string();
    let second = issue_ids.get(1).copied().unwrap_or_default().to_string();
    private
        .write(move |conn| {
            let (run_id, job, first, second) =
                (run_id.clone(), job.clone(), first.clone(), second.clone());
            Box::pin(async move {
                let mut existing = conn
                    .query(
                        "SELECT generation_id FROM inference_generation_runs WHERE run_id = ?1",
                        (run_id.as_str(),),
                    )
                    .await?;
                if let Some(row) = existing.next().await? {
                    return Ok(Some(row.text(0)?));
                }
                drop(existing);
                let mut named = conn
                    .query(
                        "SELECT id, issue_id FROM inference_generations
                         WHERE (?1 <> '' AND job_id = ?1)
                            OR (?2 <> '' AND issue_id = ?2)
                            OR (?3 <> '' AND issue_id = ?3)
                         ORDER BY (?1 <> '' AND job_id = ?1) DESC, started_at DESC, id DESC
                         LIMIT 1",
                        (job.as_str(), first.as_str(), second.as_str()),
                    )
                    .await?;
                let Some(row) = named.next().await? else {
                    return Ok(None);
                };
                let generation_id = row.text(0)?;
                let issue_id = row
                    .opt_text(1)?
                    .filter(|issue| !issue.is_empty())
                    .or_else(|| Some(first.clone()).filter(|issue| !issue.is_empty()));
                drop(named);
                conn.execute(
                    "INSERT OR IGNORE INTO inference_generation_runs
                       (run_id, generation_id, job_id, issue_id, marked_at)
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    cairn_db::turso::params![
                        run_id.as_str(),
                        generation_id.as_str(),
                        Some(job.as_str()).filter(|job| !job.is_empty()),
                        issue_id.as_deref(),
                        chrono::Utc::now().timestamp(),
                    ],
                )
                .await?;
                Ok(Some(generation_id))
            })
        })
        .await
        .map_err(|error| error.to_string())
}

pub(crate) async fn mark_issue_runs(
    private: &LocalDb,
    generation_id: &str,
    issue_id: &str,
) -> Result<u64, String> {
    let (generation_id, issue_id) = (generation_id.to_string(), issue_id.to_string());
    private
        .write(move |conn| {
            let (generation_id, issue_id) = (generation_id.clone(), issue_id.clone());
            Box::pin(async move { mark_issue_runs_conn(conn, &generation_id, &issue_id).await })
        })
        .await
        .map_err(|error| error.to_string())
}

pub(crate) async fn mark_issue_runs_conn(
    conn: &cairn_db::storage::TrackedConnection,
    generation_id: &str,
    issue_id: &str,
) -> cairn_core_base::storage::DbResult<u64> {
    Ok(conn
        .execute(
            "INSERT OR IGNORE INTO inference_generation_runs
           (run_id, generation_id, job_id, issue_id, marked_at)
         SELECT r.id, ?1, r.job_id, ?2, ?3 FROM runs r
         WHERE r.issue_id = ?2
            OR r.job_id IN (SELECT j.id FROM jobs j WHERE j.issue_id = ?2)",
            cairn_db::turso::params![generation_id, issue_id, chrono::Utc::now().timestamp()],
        )
        .await?)
}

fn binds(generation: &GenerationRow, caller: &Caller) -> bool {
    caller.local
        && generation.mode == AGENT_MODE
        && generation.state == RUNNING
        && !generation.job_id.is_empty()
        && caller.job_id.as_deref() == Some(generation.job_id.as_str())
        && generation.execution_id.is_some()
        && generation.execution_id == caller.execution_id
        && !generation.node_uri.is_empty()
        && caller.home.as_deref() == Some(canonical(&generation.node_uri).as_str())
        && generation
            .issue_id
            .as_ref()
            .is_some_and(|issue| caller.issue_ids.contains(issue))
}

fn canonical(uri: &str) -> String {
    cairn_uri::parse_uri(uri)
        .map(|resource| resource.to_uri())
        .unwrap_or_else(|| uri.to_string())
}

pub(crate) fn classify(scope: &Scope, tool: &str, payload: &Value) -> Result<(), String> {
    match tool {
        tool if READ_TOOLS.contains(&tool) => Ok(()),
        "run" => classify_run(payload).map_err(|what| scope.refusal(&what)),
        "write" => classify_write(scope, payload).map_err(|what| scope.refusal(&what)),
        other => Err(scope.refusal(&format!("use `{other}`"))),
    }
}

fn classify_run(payload: &Value) -> Result<(), String> {
    const ONLY: &str = "run anything but a sole `waitFor:{duration}` item";
    let Some(batch) = payload.as_object() else {
        return Err(ONLY.to_string());
    };
    if let Some((key, _)) = batch
        .iter()
        .find(|(key, value)| key.as_str() != "commands" && !value.is_null())
    {
        return Err(format!("run a batch with `{key}`"));
    }
    let Some([item]) = batch
        .get("commands")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
    else {
        return Err(ONLY.to_string());
    };
    let Some(item) = item.as_object() else {
        return Err(ONLY.to_string());
    };
    if let Some((key, _)) = item
        .iter()
        .find(|(key, value)| !value.is_null() && !matches!(key.as_str(), "waitFor" | "description"))
    {
        return Err(format!("run an item with `{key}`"));
    }
    match item.get("waitFor").and_then(Value::as_object) {
        Some(wait)
            if wait.len() == 1
                && wait
                    .get("duration")
                    .is_some_and(|duration| duration.is_string() || duration.is_u64()) =>
        {
            Ok(())
        }
        _ => Err(ONLY.to_string()),
    }
}

fn classify_write(scope: &Scope, payload: &Value) -> Result<(), String> {
    let batch: ChangePayload = serde_json::from_value(payload.clone())
        .map_err(|error| format!("write a batch Cairn cannot read ({error})"))?;
    if batch.commit_msg.is_some() || batch.conflict_markers_reason.is_some() {
        return Err("commit (`commit_msg`): a generating session edits no repository".to_string());
    }
    if batch.changes.is_empty() {
        return Err("write without naming a target".to_string());
    }
    for item in &batch.changes {
        classify_change(scope, item)?;
    }
    Ok(())
}

fn mode_of(mode: ChangeMode) -> String {
    serde_json::to_value(mode)
        .ok()
        .and_then(|mode| mode.as_str().map(str::to_string))
        .unwrap_or_else(|| format!("{mode:?}"))
}

fn classify_change(scope: &Scope, item: &ChangeItem) -> Result<(), String> {
    let what = || format!("`{}` `{}`", mode_of(item.mode), item.target);
    if item.mode == ChangeMode::Apply {
        return Err(
            "apply a previewed batch (`mode:\"apply\"`): send the previewed changes directly instead"
                .to_string(),
        );
    }
    let target = item.target.trim();
    if !target.starts_with("cairn:") {
        return Err(format!("{}: a generating session edits no files", what()));
    }
    if target.contains(['?', '#']) {
        return Err(format!("{}: a write target carries no query", what()));
    }
    let resolved = scope
        .home
        .as_deref()
        .and_then(|home| crate::resource_support::home::resolve_home_relative_against(home, target))
        .unwrap_or_else(|| target.to_string());
    let Some(resource) = cairn_uri::parse_uri(&resolved) else {
        return Err(format!("{}: it names nothing this scope admits", what()));
    };
    if let Some(home) = scope.home.as_deref() {
        let written = resource.to_uri();
        let own = |suffix: &str| written == canonical(&format!("{home}/{suffix}"));
        if own("questions") {
            return match item.mode {
                ChangeMode::Append => Ok(()),
                _ => Err(format!("{}: its own questions are only asked", what())),
            };
        }
        if own("todos") {
            return match item.mode {
                ChangeMode::Create
                | ChangeMode::Append
                | ChangeMode::Patch
                | ChangeMode::Replace
                | ChangeMode::Delete => Ok(()),
                _ => Err(what()),
            };
        }
        if own(super::profile::PROFILE_ARTIFACT) {
            scope.door("write the generation's profile")?;
            let asks = matches!(item.mode, ChangeMode::Create | ChangeMode::Patch)
                && item
                    .payload
                    .as_ref()
                    .and_then(Value::as_object)
                    .is_some_and(|payload| payload.is_empty());
            return match asks {
                true => Ok(()),
                false => Err(format!("{}: {}", what(), super::profile::SEND_EMPTY)),
            };
        }
        if COMPLETION_ARTIFACTS.iter().any(|artifact| own(artifact)) {
            return completion(item).map_err(|why| format!("{}: {why}", what()));
        }
    }
    match (&resource, item.mode) {
        (CairnResource::InferenceProfiles, ChangeMode::Append) => match sole_key(item) {
            Some(("generated", _)) => scope.door("submit a draft as `generated`"),
            Some(("import", spec)) if spec.get("preview") == Some(&Value::Bool(true)) => Ok(()),
            _ => Err(format!(
                "{}: the profiles door admits only `{{import:{{..., preview:true}}}}` or the generation's own \
                 `{{generated}}` draft, one per item",
                what()
            )),
        },
        (CairnResource::InferenceGeneration { id }, ChangeMode::Patch) => {
            if *id != scope.generation.id {
                return Err(format!("{}: it is not this session's generation", what()));
            }
            match sole_key(item) {
                Some((operation, _)) if GENERATION_OPERATIONS.contains(&operation) => {
                    scope.door(&format!("`{operation}` generation {id}"))
                }
                _ => Err(format!(
                    "{}: a generation patch carries exactly one of {}",
                    what(),
                    GENERATION_OPERATIONS.join(", ")
                )),
            }
        }
        (CairnResource::InferenceProfile { id }, ChangeMode::Patch) => {
            let pool = match sole_key(item) {
                Some(("verify", Value::Object(verify))) if verify.len() == 1 => {
                    verify.get("pool").and_then(Value::as_str)
                }
                _ => None,
            };
            let Some(pool) = pool else {
                return Err(format!(
                    "{}: a profile patch here is exactly `{{verify:{{pool}}}}`",
                    what()
                ));
            };
            if scope.generation.draft_profile.as_deref() != Some(id.as_str()) {
                return Err(format!(
                    "{}: only the generation's current draft is verified here",
                    what()
                ));
            }
            if pool_key(pool) != pool_key(&scope.generation.pool) {
                return Err(format!(
                    "{}: the draft is verified only on the generation's pool, {}",
                    what(),
                    scope.generation.pool
                ));
            }
            scope.door(&format!("verify profile {id}"))
        }
        _ => Err(what()),
    }
}

fn completion(item: &ChangeItem) -> Result<(), String> {
    if !matches!(item.mode, ChangeMode::Create | ChangeMode::Patch) {
        return Err("a completion result is created or patched".to_string());
    }
    let acts = item
        .payload
        .as_ref()
        .and_then(Value::as_object)
        .and_then(|payload| {
            payload
                .keys()
                .find(|key| ARTIFACT_ACTIONS.contains(&key.as_str()))
        });
    match acts {
        Some(key) => Err(format!("`{key}` acts on more than the result's content")),
        None => Ok(()),
    }
}

fn sole_key(item: &ChangeItem) -> Option<(&str, &Value)> {
    let payload = item.payload.as_ref()?.as_object()?;
    if payload.len() != 1 {
        return None;
    }
    payload
        .iter()
        .next()
        .map(|(key, value)| (key.as_str(), value))
}

pub fn submits_draft(item: &ChangeItem) -> bool {
    let target = item.target.split(['?', '#']).next().unwrap_or(&item.target);
    item.mode == ChangeMode::Append
        && matches!(
            cairn_uri::parse_uri(target),
            Some(CairnResource::InferenceProfiles)
        )
        && item
            .payload
            .as_ref()
            .is_some_and(|payload| payload.get("generated").is_some())
}

pub const UNGUARDED_DRAFT: &str = "A generated draft is a new revision of its generation, \
     so it is applied only when this write can be tied to its own `write` call and recorded against a \
     second delivery, which would otherwise land as a second revision. This delivery could not be, so \
     nothing was applied. Send the `generated` item alone, in a write of its own, and send it again if \
     this persists.";

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use cairn_core_base::storage::SearchIndex;
    use serde_json::json;

    pub const HOME: &str = "cairn://p/prj/9/1/agent";

    pub fn generation(state: &str) -> GenerationRow {
        GenerationRow {
            id: "g-1".into(),
            project_id: "p".into(),
            issue_id: Some("i9".into()),
            job_id: "j-agent".into(),
            mode: AGENT_MODE.into(),
            execution_id: Some("e1".into()),
            attempts: 0,
            draft_revision: 1,
            draft_digest: None,
            profile_artifact_id: None,
            profile_revision: None,
            profile_surface_digest: None,
            profile_verification_id: None,
            profile_confirmed_at: None,
            verification_id: None,
            cleanup_pending: false,
            node_uri: HOME.into(),
            model: "Qwen/Qwen3-Embedding-4B".into(),
            pool: "bbs-1+bbs-2".into(),
            state: state.into(),
            draft_profile: Some("qwen-draft".into()),
            draft_written_at: Some(1),
            hardware: Default::default(),
            outcome: None,
            started_at: 1,
            finished_at: None,
        }
    }

    pub async fn dbs() -> DbState {
        let dir = tempfile::tempdir().unwrap().keep();
        let db = LocalDb::open_migrated_for_test(dir.join("scope.turso.db"))
            .await
            .unwrap();
        let search = SearchIndex::open_or_create(dir.join("scope.search")).unwrap();
        let dbs = DbState::new(Arc::new(db), Arc::new(search));
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i9','p',9,'Generate profile','active',1,1)",
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i8','p',8,'Other','active',1,1)",
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e1','inference-generate','i9','p','running',1,1)",
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e8','recipe','i8','p','running',1,1)",
            "INSERT INTO jobs (id, issue_id, project_id, execution_id, status, node_name, uri_segment, created_at, updated_at) VALUES ('j-agent','i9','p','e1','running','agent','agent',1,1)",
            "INSERT INTO jobs (id, issue_id, project_id, execution_id, status, node_name, uri_segment, created_at, updated_at) VALUES ('j-second','i9','p','e1','running','second','second',1,1)",
            "INSERT INTO jobs (id, issue_id, project_id, execution_id, status, node_name, uri_segment, created_at, updated_at) VALUES ('j-builder','i8','p','e8','running','builder','builder',1,1)",
            "INSERT INTO runs (id, project_id, job_id, issue_id, status, created_at, updated_at) VALUES ('r-agent','p','j-agent','i9','live',1,1)",
            "INSERT INTO runs (id, project_id, job_id, issue_id, status, created_at, updated_at) VALUES ('r-resumed','p','j-agent','i9','live',2,2)",
            "INSERT INTO runs (id, project_id, job_id, issue_id, status, created_at, updated_at) VALUES ('r-second','p','j-second','i9','live',1,1)",
            "INSERT INTO runs (id, project_id, job_id, issue_id, status, created_at, updated_at) VALUES ('r-builder','p','j-builder','i8','live',1,1)",
        ] {
            dbs.local.execute(sql, ()).await.unwrap();
        }
        dbs
    }

    pub fn request(run_id: &str, tool: &str, payload: Value) -> McpCallbackRequest {
        serde_json::from_value(json!({
            "tool": tool,
            "payload": payload,
            "cwd": "/tmp",
            "run_id": run_id,
        }))
        .unwrap()
    }

    pub async fn with_generation(dbs: &DbState, row: GenerationRow) {
        super::super::insert_generation(&dbs.local, &row)
            .await
            .unwrap();
        mark_issue_runs(&dbs.local, &row.id, row.issue_id.as_deref().unwrap())
            .await
            .unwrap();
    }

    pub fn draft() -> Value {
        json!({"changes": [{
            "target": "cairn://inference/profiles",
            "mode": "append",
            "payload": {"generated": {"profile": "x"}},
        }]})
    }

    pub fn file_edit() -> Value {
        json!({"changes": [{"target": "file:src/lib.rs", "mode": "create", "payload": {"content": "x"}}], "commit_msg": "x"})
    }

    pub async fn scoped_orchestrator() -> crate::orchestrator::Orchestrator {
        use cairn_core_base::services::testing::TestServicesBuilder;

        let dbs = dbs().await;
        with_generation(&dbs, generation(RUNNING)).await;
        let later = chrono::Utc::now().timestamp() + 3600;
        dbs.local
            .execute("UPDATE runs SET created_at = ?1, started_at = ?1", (later,))
            .await
            .unwrap();
        let dir = tempfile::tempdir().unwrap().keep();
        crate::orchestrator::Orchestrator::builder(
            Arc::new(dbs),
            Arc::new(TestServicesBuilder::new().build()),
            dir,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }
}

#[cfg(test)]
mod tests {
    use super::testing::*;
    use super::*;
    use serde_json::json;

    fn scope(bound: bool) -> Scope {
        Scope {
            generation: generation(RUNNING),
            home: Some(HOME.into()),
            bound,
        }
    }

    fn write(changes: Value) -> Value {
        json!({ "changes": changes })
    }

    fn one(target: &str, mode: &str, payload: Value) -> Value {
        write(json!([{ "target": target, "mode": mode, "payload": payload }]))
    }

    fn admits(scope: &Scope, tool: &str, payload: Value) -> bool {
        classify(scope, tool, &payload).is_ok()
    }

    #[test]
    fn a_scoped_session_reads_and_waits_but_runs_nothing() {
        let scope = scope(false);
        for tool in READ_TOOLS {
            assert!(
                admits(&scope, tool, json!({"paths": ["file:src/lib.rs"]})),
                "{tool}"
            );
        }
        for tool in ["process_info", "check_run", "change", "unknown"] {
            assert!(!admits(&scope, tool, json!({})), "{tool}");
        }
        assert!(admits(
            &scope,
            "run",
            json!({"commands": [{"waitFor": {"duration": "3m"}}]})
        ));
        assert!(admits(
            &scope,
            "run",
            json!({"commands": [{"waitFor": {"duration": 1000}, "description": "wait"}]})
        ));
        for refused in [
            json!({"commands": [{"command": "ls"}]}),
            json!({"commands": [{"code": "1", "interpreter": "python"}]}),
            json!({"commands": [{"target": "cairn://mcp/turso/query"}]}),
            json!({"commands": [{"target": "cairn://skills/testing/scripts/run"}]}),
            json!({"commands": [{"code": "1", "interpreter": "python", "repl": "x"}]}),
            json!({"commands": [{"waitFor": {"kind": "terminal", "ref": "cairn:~/terminal/x", "on": "exit"}}]}),
            json!({"commands": [{"waitFor": {"duration": "3m"}, "command": "ls"}]}),
            json!({"commands": [{"waitFor": {"duration": "3m"}}, {"waitFor": {"duration": "3m"}}]}),
            json!({"commands": [{"waitFor": {"duration": "3m"}}], "commit_msg": "x"}),
            json!({"commands": [{"waitFor": {"duration": "3m"}}], "executor": {"os": "linux"}}),
            json!({"commands": []}),
        ] {
            assert!(!admits(&scope, "run", refused.clone()), "{refused}");
        }
    }

    #[test]
    fn a_scoped_session_keeps_only_its_own_bookkeeping_under_every_alias() {
        let scope = scope(false);
        for target in [
            "cairn:~/questions",
            "cairn://p/prj/9/1/agent/questions",
            "cairn://p/PRJ/9/1/agent/questions",
            "cairn:@/9/1/agent/questions",
        ] {
            assert!(
                admits(
                    &scope,
                    "write",
                    one(target, "append", json!({"questions": []}))
                ),
                "{target}"
            );
        }
        assert!(!admits(
            &scope,
            "write",
            one("cairn:~/questions", "patch", json!({}))
        ));
        for mode in ["create", "append", "patch", "replace", "delete"] {
            assert!(
                admits(&scope, "write", one("cairn:~/todos", mode, json!({}))),
                "{mode}"
            );
        }
        assert!(admits(
            &scope,
            "write",
            one("cairn:~/return", "create", json!({"content": "done"}))
        ));
        assert!(admits(
            &scope,
            "write",
            one("cairn:~/return", "patch", json!({"content": "done"}))
        ));
        for refused in [
            one("cairn:~/return", "patch", json!({"confirmed": true})),
            one("cairn:~/return", "patch", json!({"action": "merge"})),
            one(
                "cairn:~/plan",
                "create",
                json!({"title": "t", "content": "c"}),
            ),
            one(
                "cairn:~/create-pr",
                "create",
                json!({"title": "t", "body": "b"}),
            ),
            one(
                "cairn://p/prj/9/1/other/questions",
                "append",
                json!({"questions": []}),
            ),
            one("cairn://p/prj/8/1/agent/todos", "patch", json!({})),
            one("cairn:~/tasks", "append", json!({"prompt": "x"})),
            one("cairn:~/permissions", "append", json!({})),
            one("cairn:~/terminal/dev", "create", json!({"command": "bash"})),
            one("cairn:~/browser", "create", json!({"url": "https://x"})),
            one(
                "cairn:~/repl/py",
                "create",
                json!({"interpreter": "python"}),
            ),
            one("cairn:~/wakes", "append", json!({})),
            one("cairn:~/questions?x=1", "append", json!({"questions": []})),
            one(
                "cairn://p/prj/9/messages",
                "append",
                json!({"content": "x"}),
            ),
            one("cairn://p/prj/12", "patch", json!({"status": "closed"})),
            one("cairn://p/prj/issues", "append", json!({"title": "x"})),
            one("cairn://posts", "append", json!({"content": "x"})),
        ] {
            assert!(!admits(&scope, "write", refused.clone()), "{refused}");
        }
    }

    #[test]
    fn a_scoped_session_edits_no_file_commits_nothing_and_applies_no_preview() {
        let scope = scope(true);
        for mode in [
            "create",
            "append",
            "patch",
            "replace",
            "delete",
            "unified_patch",
            "rename",
        ] {
            for target in ["file:src/lib.rs", "src/lib.rs", "file:", "file:/etc/hosts"] {
                assert!(
                    !admits(&scope, "write", one(target, mode, json!({"content": "x"}))),
                    "{mode} {target}"
                );
            }
        }
        assert!(!admits(
            &scope,
            "write",
            one("file:", "revert", json!({"commit": "abc"}))
        ));
        assert!(!admits(
            &scope,
            "write",
            json!({"changes": [{"target": "cairn://p/prj/9/1/agent/chat/1/7", "mode": "apply"}], "commit_msg": "^"})
        ));
        assert!(!admits(
            &scope,
            "write",
            json!({"changes": [{"target": "cairn://p/prj/9/1/agent/chat/1/7", "mode": "apply"}]})
        ));
        assert!(!admits(
            &scope,
            "write",
            json!({"changes": [{"target": "cairn:~/todos", "mode": "patch", "payload": {}}], "commit_msg": "x"})
        ));
        assert!(!admits(&scope, "write", write(json!([]))));
        assert!(admits(
            &scope,
            "write",
            json!({"preview": true, "changes": [{"target": "cairn://inference/profiles", "mode": "append", "payload": {"generated": {}}}]})
        ));
        assert!(!admits(
            &scope,
            "write",
            json!({"preview": true, "changes": [{"target": "file:a", "mode": "create", "payload": {"content": "x"}}]})
        ));
    }

    #[test]
    fn a_mixed_batch_is_refused_whole() {
        let scope = scope(true);
        let questions =
            json!({"target": "cairn:~/questions", "mode": "append", "payload": {"questions": []}});
        let draft = json!({"target": "cairn://inference/profiles", "mode": "append", "payload": {"generated": {}}});
        assert!(admits(
            &scope,
            "write",
            write(json!([questions.clone(), draft.clone()]))
        ));
        for intruder in [
            json!({"target": "file:src/lib.rs", "mode": "create", "payload": {"content": "x"}}),
            json!({"target": "cairn:~/tasks", "mode": "append", "payload": {"prompt": "x"}}),
            json!({"target": "cairn://inference/pools", "mode": "patch", "payload": {"pool": "bbs"}}),
        ] {
            for order in [
                json!([questions.clone(), draft.clone(), intruder.clone()]),
                json!([intruder.clone(), questions.clone()]),
            ] {
                assert!(!admits(&scope, "write", write(order.clone())), "{order}");
            }
        }
        assert!(!admits(
            &scope,
            "write",
            one(
                "cairn://inference/profiles",
                "append",
                json!({"generated": {}, "import": {"preview": true}})
            )
        ));
        assert!(!admits(
            &scope,
            "write",
            one(
                "cairn://inference/profiles",
                "append",
                json!({"generated": {}, "generate": null})
            )
        ));
        assert!(!admits(
            &scope,
            "write",
            one(
                "cairn://inference/generations/g-1",
                "patch",
                json!({"approve": {}, "outcome": {}})
            )
        ));
    }

    #[test]
    fn the_generations_own_doors_open_only_to_its_bound_session() {
        let bound = scope(true);
        let other = scope(false);
        let draft = one(
            "cairn://inference/profiles",
            "append",
            json!({"generated": {"profile": "x"}}),
        );
        let profile = one(&format!("{HOME}/profile"), "create", json!({}));
        let approve = one(
            "cairn://inference/generations/g-1",
            "patch",
            json!({"approve": {}}),
        );
        let outcome = one(
            "cairn://inference/generations/g-1",
            "patch",
            json!({"outcome": {"outcome": "gaveUp"}}),
        );
        let verify = one(
            "cairn://inference/profiles/qwen-draft",
            "patch",
            json!({"verify": {"pool": "bbs-1+bbs-2"}}),
        );
        let verify_alias = one(
            "cairn://inference/profiles/qwen-draft",
            "patch",
            json!({"verify": {"pool": "bbs-2+bbs-1"}}),
        );
        for door in [&draft, &profile, &outcome, &verify, &verify_alias] {
            assert!(admits(&bound, "write", door.clone()), "{door}");
            let refusal = classify(&other, "write", door).unwrap_err();
            assert!(refusal.contains("exact job, node"), "{refusal}");
        }
        assert!(classify(&bound, "write", &approve).is_err());
        assert!(classify(&other, "write", &approve).is_err());
        for written in [
            one(
                &format!("{HOME}/profile"),
                "create",
                json!({"title": "t", "content": "mine"}),
            ),
            one(
                &format!("{HOME}/profile"),
                "patch",
                json!({"confirmed": true}),
            ),
            one(&format!("{HOME}/profile"), "replace", json!({})),
        ] {
            let refusal = classify(&bound, "write", &written).unwrap_err();
            assert!(
                refusal.contains("Cairn writes the profile from your verified draft; send {}"),
                "{refusal}"
            );
        }
        assert!(admits(
            &bound,
            "write",
            one(&format!("{HOME}/profile"), "patch", json!({}))
        ));
        let preview = one(
            "cairn://inference/profiles",
            "append",
            json!({"import": {"url": "u", "service": "s", "preview": true}}),
        );
        assert!(admits(&other, "write", preview.clone()));
        assert!(admits(&bound, "write", preview));
        for refused in [
            one(
                "cairn://inference/profiles",
                "append",
                json!({"import": {"url": "u", "service": "s"}}),
            ),
            one(
                "cairn://inference/profiles",
                "append",
                json!({"import": {"url": "u", "preview": "true"}}),
            ),
            one(
                "cairn://inference/profiles",
                "append",
                json!({"import": {"url": "u", "preview": false}}),
            ),
            one(
                "cairn://inference/profiles",
                "append",
                json!({"generate": {}}),
            ),
            one(
                "cairn://inference/generations/g-2",
                "patch",
                json!({"outcome": {"outcome": "gaveUp"}}),
            ),
            one(
                "cairn://inference/generations/g-1",
                "patch",
                json!({"cancel": true}),
            ),
            one(
                "cairn://inference/profiles/other",
                "patch",
                json!({"verify": {"pool": "bbs-1+bbs-2"}}),
            ),
            one(
                "cairn://inference/profiles/qwen-draft",
                "patch",
                json!({"verify": {"pool": "halo"}}),
            ),
            one(
                "cairn://inference/profiles/qwen-draft",
                "patch",
                json!({"verify": {"pool": "bbs-1+bbs-2", "all": true}}),
            ),
            one(
                "cairn://inference/models/Qwen%2FQwen3-Embedding-4B",
                "patch",
                json!({"verify": {"pool": "bbs-1+bbs-2"}}),
            ),
            one("cairn://inference/models", "append", json!({"repo": "x/y"})),
            one("cairn://inference", "patch", json!({"upsert": {}})),
            one("cairn://inference", "replace", json!({"yaml": ""})),
            one(
                "cairn://inference/pools",
                "patch",
                json!({"pool": "bbs", "pin": "x"}),
            ),
            one(
                "cairn://inference/requests",
                "append",
                json!({"model": "x"}),
            ),
            one(
                "cairn://inference/deployments/d",
                "patch",
                json!({"action": "start"}),
            ),
            one("cairn://settings", "patch", json!({})),
        ] {
            assert!(!admits(&bound, "write", refused.clone()), "{refused}");
        }
        let mut drafted = scope(true);
        drafted.generation.draft_profile = None;
        assert!(!admits(&drafted, "write", verify));
    }

    fn caller() -> Caller {
        Caller {
            job_id: Some("j-agent".into()),
            execution_id: Some("e1".into()),
            issue_ids: vec!["i9".into()],
            home: Some(HOME.into()),
            local: true,
        }
    }

    #[test]
    fn only_the_exact_local_job_node_and_execution_bind() {
        assert!(binds(&generation(RUNNING), &caller()));
        let mut uppercase = generation(RUNNING);
        uppercase.node_uri = "cairn://p/PRJ/9/1/agent".into();
        assert!(
            binds(&uppercase, &caller()),
            "a node is matched canonically"
        );
        type Unbind = Box<dyn Fn(&mut GenerationRow, &mut Caller)>;
        let unbinding: Vec<(&str, Unbind)> = vec![
            (
                "another job",
                Box::new(|_, c| c.job_id = Some("j-other".into())),
            ),
            (
                "another node",
                Box::new(|_, c| c.home = Some("cairn://p/prj/9/1/other".into())),
            ),
            (
                "a sub-agent",
                Box::new(|_, c| c.home = Some(format!("{HOME}/task/probe"))),
            ),
            (
                "another execution",
                Box::new(|_, c| c.execution_id = Some("e2".into())),
            ),
            (
                "no execution",
                Box::new(|g, c| {
                    g.execution_id = None;
                    c.execution_id = None;
                }),
            ),
            (
                "another issue",
                Box::new(|_, c| c.issue_ids = vec!["i8".into()]),
            ),
            ("a team replica's run", Box::new(|_, c| c.local = false)),
            (
                "a starting generation",
                Box::new(|g, _| g.state = "starting".into()),
            ),
            (
                "an ended generation",
                Box::new(|g, _| g.state = "gaveUp".into()),
            ),
            (
                "a legacy workflow",
                Box::new(|g, _| g.mode = "workflow".into()),
            ),
            (
                "an unbound job",
                Box::new(|g, c| {
                    g.job_id = String::new();
                    c.job_id = None;
                }),
            ),
            (
                "an unbound node",
                Box::new(|g, _| g.node_uri = String::new()),
            ),
        ];
        for (case, change) in unbinding {
            let (mut generation, mut caller) = (generation(RUNNING), caller());
            change(&mut generation, &mut caller);
            assert!(!binds(&generation, &caller), "{case}");
        }
    }

    #[test]
    fn a_generated_draft_is_recognised_wherever_the_replay_guard_must_hold() {
        let item = |target: &str, mode: ChangeMode, payload: Value| ChangeItem {
            target: target.into(),
            mode,
            payload: Some(payload),
        };
        assert!(submits_draft(&item(
            "cairn://inference/profiles",
            ChangeMode::Append,
            json!({"generated": {}})
        )));
        assert!(!submits_draft(&item(
            "cairn://inference/profiles",
            ChangeMode::Append,
            json!({"import": {"preview": true}})
        )));
        assert!(!submits_draft(&item(
            "cairn:~/questions",
            ChangeMode::Append,
            json!({"generated": {}})
        )));
        assert!(!submits_draft(&item(
            "cairn://inference/profiles",
            ChangeMode::Patch,
            json!({"generated": {}})
        )));
    }

    async fn marker(dbs: &DbState, run_id: &str) -> Option<Marker> {
        marker_for_run(&dbs.local, run_id).await.unwrap()
    }

    #[tokio::test]
    async fn the_bound_run_reaches_its_doors_and_every_other_issue_job_is_held_to_reads() {
        let dbs = dbs().await;
        assert_eq!(
            cairn_core_base::jobs::queries::home_uri_for_job(&dbs.local, "j-agent")
                .await
                .unwrap()
                .as_deref(),
            Some(HOME)
        );
        assert!(refuse_in(&dbs, &request("r-agent", "write", file_edit()))
            .await
            .is_none());
        with_generation(&dbs, generation(RUNNING)).await;

        assert!(refuse_in(&dbs, &request("r-agent", "write", draft()))
            .await
            .is_none());
        assert!(refuse_in(&dbs, &request("r-resumed", "write", draft()))
            .await
            .is_none());
        assert!(refuse_in(&dbs, &request("r-agent", "write", file_edit()))
            .await
            .is_some());
        assert!(refuse_in(
            &dbs,
            &request(
                "r-agent",
                "run",
                json!({"commands": [{"command": "rm -rf /"}]})
            )
        )
        .await
        .is_some());

        let second = refuse_in(&dbs, &request("r-second", "write", draft()))
            .await
            .unwrap();
        assert!(second.contains("exact job, node"), "{second}");
        assert!(refuse_in(
            &dbs,
            &request("r-second", "read_batch", json!({"paths": ["cairn:~"]}))
        )
        .await
        .is_none());

        assert!(refuse_in(&dbs, &request("r-builder", "write", file_edit()))
            .await
            .is_none());
        assert!(refuse_in(&dbs, &request("r-missing", "write", file_edit()))
            .await
            .is_none());
        assert!(refuse_in(&dbs, &request("", "write", file_edit()))
            .await
            .is_none());
    }

    #[tokio::test]
    async fn a_starting_generation_scopes_every_job_on_its_issue_and_opens_no_door() {
        let dbs = dbs().await;
        let mut starting = generation("starting");
        starting.job_id = String::new();
        starting.node_uri = String::new();
        starting.execution_id = None;
        with_generation(&dbs, starting).await;
        for run in ["r-agent", "r-second"] {
            assert!(
                refuse_in(&dbs, &request(run, "write", draft()))
                    .await
                    .is_some(),
                "{run}"
            );
            assert!(
                refuse_in(&dbs, &request(run, "write", file_edit()))
                    .await
                    .is_some(),
                "{run}"
            );
            assert!(
                refuse_in(&dbs, &request(run, "read", json!({"path": "x"})))
                    .await
                    .is_none(),
                "{run}"
            );
        }
        assert!(refuse_in(&dbs, &request("r-builder", "write", file_edit()))
            .await
            .is_none());
    }

    #[tokio::test]
    async fn an_ended_generation_keeps_its_session_scoped_with_its_doors_closed() {
        let dbs = dbs().await;
        let mut ended = generation("gaveUp");
        ended.finished_at = Some(2);
        with_generation(&dbs, ended).await;
        for run in ["r-agent", "r-resumed"] {
            let refusal = refuse_in(&dbs, &request(run, "write", draft()))
                .await
                .unwrap();
            assert!(refusal.contains("is gaveUp"), "{refusal}");
            for door in [
                one(
                    "cairn://inference/generations/g-1",
                    "patch",
                    json!({"outcome": {"outcome": "gaveUp"}}),
                ),
                one(&format!("{HOME}/profile"), "create", json!({})),
                one(
                    "cairn://inference/profiles/qwen-draft",
                    "patch",
                    json!({"verify": {"pool": "bbs-1+bbs-2"}}),
                ),
            ] {
                assert!(
                    refuse_in(&dbs, &request(run, "write", door))
                        .await
                        .is_some(),
                    "{run}"
                );
            }
            assert!(
                refuse_in(&dbs, &request(run, "write", file_edit()))
                    .await
                    .is_some(),
                "{run}"
            );
            assert!(refuse_in(
                &dbs,
                &request(
                    run,
                    "write",
                    one("cairn:~/questions", "append", json!({"questions": []}))
                )
            )
            .await
            .is_none());
        }
    }

    #[tokio::test]
    async fn a_generation_bound_to_another_execution_or_node_opens_no_door() {
        for change in [
            (|g: &mut GenerationRow| g.execution_id = Some("e-other".into()))
                as fn(&mut GenerationRow),
            |g: &mut GenerationRow| g.node_uri = "cairn://p/prj/9/1/second".into(),
            |g: &mut GenerationRow| g.job_id = "j-second".into(),
        ] {
            let dbs = dbs().await;
            let mut row = generation(RUNNING);
            change(&mut row);
            with_generation(&dbs, row).await;
            assert!(refuse_in(&dbs, &request("r-agent", "write", draft()))
                .await
                .is_some());
        }
    }

    #[tokio::test]
    async fn an_unmarked_run_is_ordinary_without_reading_its_run_or_route() {
        let dbs = dbs().await;
        with_generation(&dbs, generation(RUNNING)).await;
        for run in ["r-missing", "r-builder"] {
            assert_eq!(marker(&dbs, run).await, None, "{run}");
            assert!(
                refuse_in(&dbs, &request(run, "write", file_edit()))
                    .await
                    .is_none(),
                "{run}"
            );
        }
    }

    #[tokio::test]
    async fn an_erased_bound_job_leaves_its_runs_scoped_by_their_markers() {
        let dbs = dbs().await;
        with_generation(&dbs, generation(RUNNING)).await;
        dbs.local
            .execute("DELETE FROM jobs WHERE id = 'j-agent'", ())
            .await
            .unwrap();
        dbs.local
            .execute("DELETE FROM issues WHERE id = 'i9'", ())
            .await
            .unwrap();
        for run in ["r-agent", "r-resumed"] {
            assert!(marker(&dbs, run).await.is_some(), "{run}");
            let door = refuse_in(&dbs, &request(run, "write", draft()))
                .await
                .unwrap();
            assert!(door.contains("exact job, node"), "{run}: {door}");
            for (tool, payload) in [
                ("write", file_edit()),
                ("run", json!({"commands": [{"command": "true"}]})),
                (
                    "write",
                    one("cairn:~/todos", "replace", json!({"todos": []})),
                ),
            ] {
                assert!(
                    refuse_in(&dbs, &request(run, tool, payload))
                        .await
                        .is_some(),
                    "{run} {tool}"
                );
            }
            assert!(
                refuse_in(&dbs, &request(run, "read", json!({"path": "x"})))
                    .await
                    .is_none(),
                "{run}"
            );
        }
    }

    #[tokio::test]
    async fn a_marker_naming_a_missing_generation_refuses() {
        let dbs = dbs().await;
        dbs.local
            .execute(
                "INSERT INTO inference_generation_runs (run_id, generation_id, job_id, issue_id, marked_at)
                 VALUES ('r-agent', 'g-gone', 'j-agent', 'i9', 1)",
                (),
            )
            .await
            .unwrap();
        let refusal = refuse_in(&dbs, &request("r-agent", "read", json!({"path": "x"})))
            .await
            .unwrap();
        assert!(refusal.contains("generation g-gone"), "{refusal}");
        assert!(refusal.contains("failed lookup"), "{refusal}");
    }

    #[tokio::test]
    async fn an_unreadable_marker_refuses_only_the_calls_it_hit() {
        let dbs = dbs().await;
        with_generation(&dbs, generation(RUNNING)).await;
        dbs.local
            .execute(
                "ALTER TABLE inference_generation_runs RENAME TO held_generation_runs",
                (),
            )
            .await
            .unwrap();
        for run in ["r-builder", "r-agent"] {
            let refusal = refuse_in(&dbs, &request(run, "read", json!({"path": "x"})))
                .await
                .unwrap();
            assert!(
                refusal.contains("could not read whether run"),
                "{run}: {refusal}"
            );
            assert!(refusal.contains("not a scope violation"), "{refusal}");
        }
        dbs.local
            .execute(
                "ALTER TABLE held_generation_runs RENAME TO inference_generation_runs",
                (),
            )
            .await
            .unwrap();
        assert!(refuse_in(&dbs, &request("r-builder", "write", file_edit()))
            .await
            .is_none());
        assert!(refuse_in(&dbs, &request("r-agent", "write", draft()))
            .await
            .is_none());
        let scoped = refuse_in(&dbs, &request("r-agent", "write", file_edit()))
            .await
            .unwrap();
        assert!(scoped.contains("This session generates"), "{scoped}");
    }

    #[tokio::test]
    async fn a_relaunched_run_is_scoped_from_its_marker() {
        let dbs = dbs().await;
        with_generation(&dbs, generation(RUNNING)).await;
        let later = chrono::Utc::now().timestamp();
        for (run, job) in [("r-relaunch", "j-agent"), ("r-task", "j-second")] {
            dbs.local
                .execute(
                    "INSERT INTO runs (id, project_id, job_id, issue_id, status, created_at, updated_at)
                     VALUES (?1, 'p', ?2, 'i9', 'live', ?3, ?3)",
                    (run, job, later),
                )
                .await
                .unwrap();
            assert_eq!(
                mark_run(&dbs.local, run, Some(job), &["i9"])
                    .await
                    .unwrap()
                    .as_deref(),
                Some("g-1"),
                "{run}"
            );
            assert!(
                refuse_in(&dbs, &request(run, "write", file_edit()))
                    .await
                    .is_some(),
                "{run}"
            );
        }
        assert!(refuse_in(&dbs, &request("r-relaunch", "write", draft()))
            .await
            .is_none());
        assert!(refuse_in(&dbs, &request("r-task", "write", draft()))
            .await
            .is_some());
        assert_eq!(
            mark_run(&dbs.local, "r-builder", Some("j-builder"), &["i8"])
                .await
                .unwrap(),
            None
        );
        assert_eq!(marker(&dbs, "r-builder").await, None);
    }

    #[tokio::test]
    async fn a_run_is_marked_for_its_own_jobs_generation_once() {
        let dbs = dbs().await;
        let mut older = generation("gaveUp");
        older.started_at = 1;
        super::super::insert_generation(&dbs.local, &older)
            .await
            .unwrap();
        let mut newer = generation(RUNNING);
        newer.id = "g-2".into();
        newer.job_id = "j-second".into();
        newer.execution_id = Some("e2".into());
        newer.started_at = 5;
        super::super::insert_generation(&dbs.local, &newer)
            .await
            .unwrap();
        let marked = |run: &'static str, job: &'static str| {
            let dbs = &dbs;
            async move { mark_run(&dbs.local, run, Some(job), &["i9"]).await.unwrap() }
        };
        assert_eq!(marked("r-agent", "j-agent").await.as_deref(), Some("g-1"));
        assert_eq!(marked("r-second", "j-second").await.as_deref(), Some("g-2"));
        assert_eq!(marked("r-resumed", "j-other").await.as_deref(), Some("g-2"));
        assert_eq!(marked("r-agent", "j-second").await.as_deref(), Some("g-1"));
        assert_eq!(mark_issue_runs(&dbs.local, "g-2", "i9").await.unwrap(), 0);
        assert_eq!(
            marker(&dbs, "r-agent")
                .await
                .map(|m| m.generation_id)
                .as_deref(),
            Some("g-1")
        );
    }
}
