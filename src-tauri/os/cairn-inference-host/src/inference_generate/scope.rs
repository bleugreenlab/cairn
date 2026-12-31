use cairn_core::internal::orchestrator::inference_records::{
    get_generation, GenerationRow, RUNNING,
};
use std::sync::Arc;

use cairn_uri::CairnResource;
use serde_json::Value;

use super::pool_key;
use cairn_core::internal::callback::types::{
    ChangeItem, ChangeMode, ChangePayload, McpCallbackRequest,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::storage::{LocalDb, RowExt};
const AGENT_MODE: &str = "agent";

pub(crate) const COMPLETION_ARTIFACTS: &[&str] = &["return", super::profile::PROFILE_ARTIFACT];

pub(crate) const GENERATION_OPERATIONS: &[&str] = &["outcome"];

#[doc(hidden)]
pub const READ_TOOLS: &[&str] = &[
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
#[doc(hidden)]
pub struct Caller {
    pub job_id: Option<String>,
    pub execution_id: Option<String>,
    pub issue_ids: Vec<String>,
    pub home: Option<String>,
    pub local: bool,
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct Scope {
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

#[doc(hidden)]
pub async fn refuse_in(dbs: &DbState, request: &McpCallbackRequest) -> Option<String> {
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
#[doc(hidden)]
pub struct Marker {
    pub generation_id: String,
    pub job_id: Option<String>,
    pub issue_id: Option<String>,
}

#[doc(hidden)]
pub async fn marker_for_run(private: &LocalDb, run_id: &str) -> Result<Option<Marker>, String> {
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

#[doc(hidden)]
pub async fn caller(db: &LocalDb, run_id: &str, local: bool) -> Result<Option<Caller>, String> {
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

#[doc(hidden)]
pub fn binds(generation: &GenerationRow, caller: &Caller) -> bool {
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

#[doc(hidden)]
pub fn classify(scope: &Scope, tool: &str, payload: &Value) -> Result<(), String> {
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
        .and_then(|home| {
            cairn_core::internal::resource_support::home::resolve_home_relative_against(
                home, target,
            )
        })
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
        cairn_core::internal::orchestrator::inference_records::insert_generation(&dbs.local, &row)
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

    pub async fn scoped_orchestrator() -> cairn_core::internal::orchestrator::Orchestrator {
        use cairn_core_base::services::testing::TestServicesBuilder;

        let dbs = dbs().await;
        with_generation(&dbs, generation(RUNNING)).await;
        let later = chrono::Utc::now().timestamp() + 3600;
        dbs.local
            .execute("UPDATE runs SET created_at = ?1, started_at = ?1", (later,))
            .await
            .unwrap();
        let dir = tempfile::tempdir().unwrap().keep();
        cairn_core::internal::orchestrator::Orchestrator::builder(
            Arc::new(dbs),
            Arc::new(TestServicesBuilder::new().build()),
            dir,
            cairn_core::surface_testing::surface_ports(),
        )
        .build()
    }

    pub async fn mark_run(
        private: &LocalDb,
        run_id: &str,
        job_id: Option<&str>,
        issue_ids: &[&str],
    ) -> Result<Option<String>, String> {
        super::mark_run(private, run_id, job_id, issue_ids).await
    }

    pub async fn mark_issue_runs(
        private: &LocalDb,
        generation_id: &str,
        issue_id: &str,
    ) -> Result<u64, String> {
        super::mark_issue_runs(private, generation_id, issue_id).await
    }

    pub fn scope_of(generation: GenerationRow, bound: bool) -> Scope {
        Scope {
            generation,
            home: Some(HOME.into()),
            bound,
        }
    }
}
