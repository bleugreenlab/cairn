//! The inference facet's writes. The records': the whole inventory replaced
//! (`replace cairn://inference`), records added, replaced and removed
//! (`patch {upsert, remove}`), or the records mirrored from bginf adopted
//! (`patch {adopt: "bginf"}`), each decided by `orchestrator::inference`.
//! Placement's (`fleet::models`): a pool patch (its warm model, its idle
//! window, a pin, a release or revocation), the request queue (ask for a
//! model, cancel a request), and one deployment's
//! `patch {action: start|stop}` by hand.
//!
//! Who acts is the authenticated agent run, named by its home, so a pin's
//! holder and a request's requester cannot be claimed by another run. A write
//! that no agent run makes (the operator's) is the operator's, or the
//! `requester` its payload names.

use super::super::{build_failure, payload_str};
use cairn_common::authorization::AuthorityRequest;
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::fleet::models::{self, PinTarget};
use cairn_core::internal::fleet::pools::PoolKey;
use cairn_core::internal::orchestrator::inference::{adopt, write_inventory, Authoring, Removals};
use cairn_core::internal::orchestrator::inference_generate::{
    self as generation, detected_pool, executor_snapshots as snapshots, pool_hardware,
};
use cairn_core::internal::orchestrator::inference_import::{import, preview};
use cairn_core::internal::orchestrator::inference_models::{register, Web};
use cairn_core::internal::orchestrator::inference_verify;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_db::storage::RowExt as _;
use cairn_inference::import::ImportSpec;
use cairn_inference::RecordSource;
use cairn_uri::{parse_uri, CairnResource};
use serde_json::Value;

/// A `cairn://inference/pools` patch: applied as preferences, then a pin,
/// then a release or revocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PoolPatch {
    pub pool: PoolKey,
    /// `Some(None)` clears the warm model.
    pub warm: Option<Option<String>>,
    /// `Some(None)` derives the idle window again.
    pub idle_secs: Option<Option<u64>>,
    /// The model, by real name, to pin on the pool.
    pub pin: Option<String>,
    /// `Some(None)`: every pin on the pool the actor holds (or, revoking,
    /// anyone holds); `Some(Some(model))`: that model's.
    pub release: Option<Option<String>>,
    pub revoke: Option<Option<String>>,
}

const POOL_KEYS: &str = "pool, warm, idleSecs, pin, release and revoke";

fn model_or_all(key: &str, value: &Value) -> Result<Option<Option<String>>, String> {
    match value {
        Value::Bool(false) | Value::Null => Ok(None),
        Value::Bool(true) => Ok(Some(None)),
        Value::String(model) if !model.trim().is_empty() => Ok(Some(Some(model.trim().into()))),
        _ => Err(format!(
            "{key} is true (every pin on the pool) or a model's real name"
        )),
    }
}

impl PoolPatch {
    pub fn parse(payload: &Value) -> Result<Self, String> {
        let object = payload.as_object().ok_or("the payload must be an object")?;
        let mut patch = PoolPatch {
            pool: PoolKey(String::new()),
            warm: None,
            idle_secs: None,
            pin: None,
            release: None,
            revoke: None,
        };
        for (key, value) in object {
            match key.as_str() {
                "pool" => {
                    patch.pool = PoolKey(
                        value
                            .as_str()
                            .filter(|s| !s.trim().is_empty())
                            .ok_or("pool must name a pool by its key, as cairn://inference/pools lists it")?
                            .trim()
                            .to_string(),
                    );
                }
                "warm" => {
                    patch.warm = Some(match value {
                        Value::Null => None,
                        Value::String(model) if !model.trim().is_empty() => {
                            Some(model.trim().to_string())
                        }
                        _ => return Err("warm must be a model's real name, or null to clear it".into()),
                    })
                }
                "idleSecs" => {
                    patch.idle_secs = Some(match value {
                        Value::Null => None,
                        value => Some(value.as_u64().filter(|s| *s > 0).ok_or(
                            "idleSecs must be a positive number of seconds, or null to derive it",
                        )?),
                    })
                }
                "pin" => {
                    patch.pin = Some(
                        value
                            .as_str()
                            .filter(|s| !s.trim().is_empty())
                            .ok_or("pin must be a model's real name")?
                            .trim()
                            .to_string(),
                    )
                }
                "release" => patch.release = model_or_all("release", value)?,
                "revoke" => patch.revoke = model_or_all("revoke", value)?,
                "controlled" => {
                    return Err(format!(
                        "controlled retired: placement runs every pool's models now; a pool patch takes {POOL_KEYS}"
                    ))
                }
                "settings" => {
                    return Err(format!(
                        "settings retired: a pool has one idle window (idleSecs), and its minimum residency and load bound derive from its measured load; a pool patch takes {POOL_KEYS}"
                    ))
                }
                other => {
                    return Err(format!(
                        "unknown key '{other}'; a pool patch takes {POOL_KEYS}"
                    ))
                }
            }
        }
        if patch.pool.as_str().is_empty() {
            return Err(
                "pool must name a pool by its key, as cairn://inference/pools lists it".into(),
            );
        }
        if patch.release.is_some() && patch.revoke.is_some() {
            return Err("release your own pin or revoke one, not both".to_string());
        }
        if patch
            == (PoolPatch {
                pool: patch.pool.clone(),
                warm: None,
                idle_secs: None,
                pin: None,
                release: None,
                revoke: None,
            })
        {
            return Err(format!("the patch changes nothing; it takes {POOL_KEYS}"));
        }
        Ok(patch)
    }
}

async fn patch_pool(orch: &Orchestrator, patch: PoolPatch, actor: &str) -> Result<String, String> {
    let mut lines = Vec::new();
    if patch.warm.is_some() || patch.idle_secs.is_some() {
        lines.push(
            models::set_preference(orch, &patch.pool, patch.warm.clone(), patch.idle_secs).await?,
        );
    }
    if let Some(model) = &patch.pin {
        lines.push(
            models::pin(
                orch,
                PinTarget::Model {
                    name: model.clone(),
                    pool: Some(patch.pool.clone()),
                },
                actor,
            )
            .await?,
        );
    }
    for (which, revoke) in [(&patch.release, false), (&patch.revoke, true)] {
        let Some(which) = which else {
            continue;
        };
        let target = match which {
            None => PinTarget::Pool(patch.pool.clone()),
            Some(model) => PinTarget::Model {
                name: model.clone(),
                pool: Some(patch.pool.clone()),
            },
        };
        lines.push(models::release(orch, target, actor, revoke).await?);
    }
    Ok(lines.join("\n"))
}

/// A `cairn://inference` patch.
#[derive(Debug, Clone, PartialEq, Eq)]
enum InventoryPatch {
    Adopt(RecordSource),
    Author(Authoring),
}

fn removal_ids<T: From<String>>(remove: &Value, kind: &str) -> Result<Vec<T>, String> {
    match remove.get(kind) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(ids)) => ids
            .iter()
            .map(|id| {
                id.as_str()
                    .map(|id| T::from(id.to_string()))
                    .ok_or_else(|| format!("payload.remove.{kind} lists ids, as strings"))
            })
            .collect(),
        Some(_) => Err(format!("payload.remove.{kind} must be a list of ids")),
    }
}

const REMOVABLE: &[&str] = &["models", "profiles", "deployments", "machines"];

fn parse_removals(remove: Option<&Value>) -> Result<Removals, String> {
    let Some(remove) = remove.filter(|remove| !remove.is_null()) else {
        return Ok(Removals::default());
    };
    let object = remove.as_object().ok_or(
        "payload.remove must be {models?, profiles?, deployments?, machines?}, each a list of ids",
    )?;
    if let Some(key) = object.keys().find(|key| !REMOVABLE.contains(&key.as_str())) {
        return Err(format!(
            "payload.remove.{key} is not a record kind; it takes models, profiles, deployments and machines (pools are detected, not written)"
        ));
    }
    Ok(Removals {
        models: removal_ids(remove, "models")?,
        profiles: removal_ids(remove, "profiles")?,
        deployments: removal_ids(remove, "deployments")?,
        machines: removal_ids(remove, "machines")?,
    })
}

fn parse_inventory_patch(payload: &Value) -> Result<InventoryPatch, String> {
    let object = payload.as_object().ok_or("payload must be an object")?;
    if let Some(source) = object.get("adopt") {
        if object.len() > 1 {
            return Err(
                "adopt stands alone: adopt first, then add or remove records in a second patch"
                    .into(),
            );
        }
        return source
            .as_str()
            .and_then(RecordSource::parse)
            .filter(|source| *source != RecordSource::Cairn)
            .map(InventoryPatch::Adopt)
            .ok_or_else(|| {
                "payload.adopt names the source whose records become Cairn's own: \"bginf\""
                    .to_string()
            });
    }
    let upsert = match object.get("upsert") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(_) => {
            return Err(
                "payload.upsert is a document in Cairn's record format, as one string".into(),
            )
        }
    };
    let remove = parse_removals(object.get("remove"))?;
    if upsert.is_none() && remove == Removals::default() {
        return Err("the patch changes nothing: it takes adopt, or upsert and remove".into());
    }
    Ok(InventoryPatch::Author(Authoring::Patch { upsert, remove }))
}

fn parse_inventory_replace(payload: &Value) -> Result<Authoring, String> {
    match payload_str(payload, "format", &[]) {
        None | Some("yaml") => {}
        Some(other) => {
            return Err(format!(
                "format '{other}' is not one the inventory is written in; it is yaml"
            ))
        }
    }
    payload_str(payload, "content", &[])
        .map(|content| Authoring::Replace(content.to_string()))
        .ok_or_else(|| {
            "payload.content must be the whole inventory in Cairn's record format, as cairn://inference?format=yaml reads it".to_string()
        })
}

/// The authority a write of Cairn's own inference records crosses, for
/// `prepare_batch`: `None` for any other write, adopting included, which
/// changes only who owns a record.
pub(crate) fn inference_records_authority(
    item: &ChangeItem,
) -> Option<Result<AuthorityRequest, String>> {
    let payload_has = |key: &str| {
        item.payload
            .as_ref()
            .is_some_and(|payload| payload.get(key).is_some())
    };
    let authoring = match (parse_uri(&item.target)?, item.mode) {
        (CairnResource::Inference, ChangeMode::Replace) => true,
        (CairnResource::Inference, ChangeMode::Patch) => !payload_has("adopt"),
        // Registering, refreshing and removing a model, and importing a
        // profile, write records. Verifying does not cross the records
        // authority, as starting a deployment from its page does not, though
        // it writes two bounded records of its own: its
        // `verify-<profile>-<pool>` deployment, which runs a profile already
        // written, and, when the engine's KV cache is smaller than the
        // profile's context, that profile's context lowered to fit. Neither
        // adds shell or raises what a profile asks of a machine.
        //
        // A generation's draft (`generated`) does not cross it either: the
        // operator's own start of the generation is the authority, and the
        // door is narrow. Only that generation's bound agent node may write
        // through it, only a digest-pinned container or hash-pinned native
        // profile of its model, and never over a profile that is not its own
        // draft.
        //
        // Previewing an import (`import.preview:true`) writes nothing: it
        // compiles and pins as an import does and answers the candidate, so
        // it crosses no authority. Its door refuses it beside `generated`.
        (CairnResource::InferenceModels, ChangeMode::Append) => true,
        (CairnResource::InferenceModel { .. }, ChangeMode::Delete) => true,
        (CairnResource::InferenceModel { .. }, ChangeMode::Patch) => {
            refreshes(item.payload.as_ref())
        }
        (CairnResource::InferenceProfiles, ChangeMode::Append) => {
            !payload_has("generated") && !previews_import(item.payload.as_ref())
        }
        _ => false,
    };
    authoring.then(|| records_payload_refusal(item).map(|()| records_authority(item)))
}

const REPO_REQUIRED: &str = "payload.repo must be a Hugging Face repository id";
const GENERATE_RETIRED: &str = "generate retired: a profile is generated by an agent session started from Settings > Inference (tenet 1364); its bound agent appends its draft as generated";
const PROFILE_APPEND_SHAPE: &str = "payload takes import:{...}, or generated:{profile, sources?, answers?, startingTemplate?} from a profile generation's bound agent";

/// What dispatch refuses in an authoring write's payload, refused here first
/// so no card is raised for a write that cannot land. Dispatch runs the same
/// parsers again on the way to the write.
fn records_payload_refusal(item: &ChangeItem) -> Result<(), String> {
    let Some(resource) = parse_uri(&item.target) else {
        return Ok(());
    };
    let payload = |mode: &str| {
        item.payload
            .as_ref()
            .ok_or_else(|| format!("mode={mode} requires payload"))
    };
    match (resource, item.mode) {
        (CairnResource::Inference, ChangeMode::Patch) => {
            parse_inventory_patch(payload("patch")?).map(drop)
        }
        (CairnResource::Inference, ChangeMode::Replace) => {
            parse_inventory_replace(payload("replace")?).map(drop)
        }
        (CairnResource::InferenceModels, ChangeMode::Append) => {
            payload_str(payload("append")?, "repo", &[])
                .map(drop)
                .ok_or_else(|| REPO_REQUIRED.to_string())
        }
        (CairnResource::InferenceProfiles, ChangeMode::Append) => {
            let payload = payload("append")?;
            match payload.get("import") {
                Some(spec) => import_request(spec).map(drop),
                None if payload.get("generate").is_some() => Err(GENERATE_RETIRED.to_string()),
                None => Err(PROFILE_APPEND_SHAPE.to_string()),
            }
        }
        _ => Ok(()),
    }
}

/// Whether a model patch asks to read the model's config again, the one
/// model patch that writes records.
fn refreshes(payload: Option<&Value>) -> bool {
    payload
        .and_then(|payload| payload.get("refresh"))
        .and_then(Value::as_bool)
        == Some(true)
}

/// Whether `payload` asks to preview an import rather than write it.
fn previews_import(payload: Option<&Value>) -> bool {
    payload
        .and_then(|payload| payload.get("import"))
        .and_then(|import| import.get("preview"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

/// `payload.import` as the spec it names and whether it is a preview.
fn import_request(import: &Value) -> Result<(ImportSpec, bool), String> {
    let mut import = import.clone();
    let preview = match import
        .as_object_mut()
        .and_then(|spec| spec.remove("preview"))
    {
        None => false,
        Some(Value::Bool(preview)) => preview,
        Some(other) => {
            return Err(format!(
                "payload.import.preview is true or false, not {other}"
            ))
        }
    };
    let spec = serde_json::from_value(import)
        .map_err(|error| format!("payload.import is not an import spec: {error}"))?;
    Ok((spec, preview))
}

/// The request a records write normalizes to, naming the item as its act. The
/// gate and the pre-persist re-check both derive it here.
fn records_authority(item: &ChangeItem) -> AuthorityRequest {
    cairn_core::authorization::normalize::inference_records_write(
        cairn_core::authorization::WORKSPACE_ID,
        item,
    )
}

/// Write Cairn's own records, once this write is authorized: the final check,
/// immediately before anything persists, re-matching live grants.
async fn author(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: &ChangeItem,
    authoring: &Authoring,
    dry_run: bool,
) -> Result<String, String> {
    if dry_run {
        return Ok("Would write the inference records".into());
    }
    let authority = records_authority(item);
    crate::mutations::authorize_account_change(orch, request, &authority).await?;
    let written = write_inventory(&orch.db.local, authoring).await?;
    refresh_offers(orch);
    Ok(written)
}

/// Rediscover what Cairn inference offers, now that its records changed.
fn refresh_offers(orch: &Orchestrator) {
    cairn_core::internal::orchestrator::inference_catalog::invalidate(orch);
}

/// The project a run that has to generate files its issue in: the one the
/// payload names by key or id, else the calling agent's own.
async fn run_project(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    named: Option<&str>,
) -> Result<Option<String>, String> {
    if let Some(named) = named.map(str::trim).filter(|named| !named.is_empty()) {
        return match cairn_core::internal::fleet::management::resolve_project_ids(
            orch,
            &[named.to_string()],
        )
        .await
        {
            Ok(mut ids) => Ok(ids.pop()),
            // An id names itself.
            Err(_) => Ok(Some(named.to_string())),
        };
    }
    let Ok(agent) =
        cairn_core::internal::callback::run_context::authenticated_agent(&orch.db, request).await
    else {
        return Ok(None);
    };
    let owning =
        cairn_core::internal::execution::routing::owning_db_for_job(&orch.db, &agent.job_id)
            .await
            .map_err(|error| error.to_string())?;
    owning
        .query_opt(
            "SELECT project_id FROM jobs WHERE id = ?1",
            (agent.job_id.clone(),),
            |row| row.opt_text(0),
        )
        .await
        .map(Option::flatten)
        .map_err(|error| error.to_string())
}

/// Authorize a write of Cairn's own records, then run it.
async fn authorized<F>(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: &ChangeItem,
    write: F,
) -> Result<String, String>
where
    F: std::future::Future<Output = Result<String, String>>,
{
    let authority = records_authority(item);
    crate::mutations::authorize_account_change(orch, request, &authority).await?;
    write.await
}

fn pool_of(payload: &Value, key: &str) -> Result<(String, bool), String> {
    let verify = payload
        .get(key)
        .and_then(Value::as_object)
        .ok_or_else(|| format!("payload.{key} must be {{pool}}"))?;
    let pool = verify
        .get("pool")
        .and_then(Value::as_str)
        .ok_or_else(|| format!("payload.{key}.pool must name a pool"))?;
    let all = verify.get("all").and_then(Value::as_bool).unwrap_or(false);
    Ok((pool.to_string(), all))
}

async fn actor(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    named: Option<&str>,
) -> Result<String, String> {
    if request.is_desktop_operator() {
        return Ok(named
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .unwrap_or("operator")
            .to_string());
    }
    if request.run_id.as_deref().is_none_or(str::is_empty) || request.speaks_for_no_run() {
        return Err(
            "Inference changes require the desktop operator or an authenticated run".into(),
        );
    }
    cairn_core::internal::callback::run_context::authenticated_agent(&orch.db, request)
        .await
        .map(|agent| agent.home)
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
    applied_data: &mut Option<Value>,
) -> ResourceMutationResult<Option<String>> {
    let fail = |error: String| build_failure(index, item, error);
    match (resource, item.mode) {
        (CairnResource::Inference, ChangeMode::Patch) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| fail("mode=patch requires payload".into()))?;
            match parse_inventory_patch(payload).map_err(fail)? {
                InventoryPatch::Adopt(source) => {
                    if dry_run {
                        return Ok(Some(format!(
                            "Would adopt every {} record as Cairn's own",
                            source.as_str()
                        )));
                    }
                    let adopted = adopt(&orch.db.local, source).await.map_err(fail)?;
                    refresh_offers(orch);
                    Ok(Some(adopted))
                }
                InventoryPatch::Author(authoring) => {
                    author(orch, request, item, &authoring, dry_run)
                        .await
                        .map(Some)
                        .map_err(fail)
                }
            }
        }
        (CairnResource::Inference, ChangeMode::Replace) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| fail("mode=replace requires payload".into()))?;
            let authoring = parse_inventory_replace(payload).map_err(fail)?;
            author(orch, request, item, &authoring, dry_run)
                .await
                .map(Some)
                .map_err(fail)
        }
        (CairnResource::InferencePools, ChangeMode::Patch) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| fail("mode=patch requires payload".into()))?;
            let patch = PoolPatch::parse(payload).map_err(fail)?;
            if dry_run {
                return Ok(Some(format!("Would patch pool {}", patch.pool)));
            }
            let actor = actor(orch, request, None).await.map_err(fail)?;
            patch_pool(orch, patch, &actor)
                .await
                .map(Some)
                .map_err(fail)
        }
        (CairnResource::InferenceRequests, ChangeMode::Append) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| fail("mode=append requires payload".into()))?;
            let model = payload_str(payload, "model", &[]).ok_or_else(|| {
                fail("payload.model must name the model to load by its real name".into())
            })?;
            let pool = payload_str(payload, "pool", &[]).map(|pool| PoolKey(pool.to_string()));
            if dry_run {
                return Ok(Some(format!("Would request {model}")));
            }
            let requester = actor(orch, request, payload_str(payload, "requester", &[]))
                .await
                .map_err(fail)?;
            let inventory =
                cairn_core::internal::orchestrator::inference_route::served_inventory(orch)
                    .await
                    .map_err(fail)?;
            let real = cairn_core::internal::orchestrator::inference_route::resolve_model(
                &inventory, model,
            )
            .map_err(fail)?;
            let handle = models::request(orch, &real, None, &requester, pool.as_ref())
                .await
                .map_err(fail)?;
            let status = handle.status(orch).await.map_err(fail)?;
            Ok(Some(format!(
                "Request #{} for {} (deployment {}) on pool {}: {}. Read cairn://inference/requests for the queue.",
                handle.id,
                handle.model,
                handle.deployment,
                handle.pool,
                status.describe()
            )))
        }
        (CairnResource::InferenceRuns, ChangeMode::Append) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| fail("mode=append requires payload {model, pool}".into()))?;
            let model = payload_str(payload, "model", &[]).ok_or_else(|| {
                fail("payload.model must name the model to run by its real name".into())
            })?;
            let pool = payload_str(payload, "pool", &[])
                .ok_or_else(|| fail("payload.pool must name the pool to run it on".into()))?;
            if dry_run {
                return Ok(Some(format!("Would run {model} on pool {pool}")));
            }
            let project = run_project(orch, request, payload_str(payload, "project", &[]))
                .await
                .map_err(fail)?;
            let by = actor(orch, request, None).await.map_err(fail)?;
            let view = cairn_core::internal::orchestrator::inference_run::start(
                orch,
                model,
                pool,
                project.as_deref(),
                &by,
                payload_str(payload, "source", &[]),
            )
            .await
            .map_err(fail)?;
            let said = format!(
                "Run {id} of {} on {}: {}. Read cairn://inference/runs/{id} for its stage.",
                view.model,
                view.pool,
                crate::inference_run_stage_said(&view.stage),
                id = view.id,
            );
            *applied_data = Some(serde_json::json!({ "run": view.id, "view": view }));
            Ok(Some(said))
        }
        (CairnResource::InferenceRun { id }, ChangeMode::Patch) => {
            match item
                .payload
                .as_ref()
                .and_then(|payload| payload_str(payload, "action", &[]))
            {
                Some("cancel") => {}
                _ => return Err(fail("payload.action must be \"cancel\"".into())),
            }
            if dry_run {
                return Ok(Some(format!("Would cancel run {id}")));
            }
            let by = actor(orch, request, None).await.map_err(fail)?;
            cairn_core::internal::orchestrator::inference_run::cancel(orch, *id, &by)
                .await
                .map(Some)
                .map_err(fail)
        }
        (CairnResource::InferenceVerification { id }, ChangeMode::Patch) => {
            match item
                .payload
                .as_ref()
                .and_then(|payload| payload_str(payload, "action", &[]))
            {
                Some("cancel") => {}
                _ => return Err(fail("payload.action must be \"cancel\"".into())),
            }
            if dry_run {
                return Ok(Some(format!("Would cancel verification {id}")));
            }
            let by = actor(orch, request, None).await.map_err(fail)?;
            let row = inference_verify::load_verification(&orch.db.local, id)
                .await
                .map_err(fail)?
                .ok_or_else(|| {
                    fail(format!(
                        "there is no verification {id}; cairn://inference/verifications lists them"
                    ))
                })?;
            if !inference_verify::may_cancel(&orch.db.local, &row, &by)
                .await
                .map_err(fail)?
            {
                return Err(fail(format!(
                    "verification {id} was requested by {}; only they, the requester of the run or generation it verifies for, or the operator may cancel it",
                    row.requested_by
                )));
            }
            let live = inference_verify::Live::new(orch.clone()).map_err(fail)?;
            let said =
                inference_verify::cancel(&orch.db.local, &live, id, &format!("cancelled by {by}"))
                    .await
                    .map_err(fail)?;
            Ok(Some(said))
        }
        (CairnResource::InferenceRequests, ChangeMode::Patch) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| fail("mode=patch requires payload".into()))?;
            let id = payload
                .get("id")
                .and_then(serde_json::Value::as_i64)
                .ok_or_else(|| fail("payload.id must be the request's number".into()))?;
            match payload_str(payload, "action", &[]) {
                Some("cancel") => {}
                _ => return Err(fail("payload.action must be \"cancel\"".into())),
            }
            if dry_run {
                return Ok(Some(format!("Would cancel request #{id}")));
            }
            let by = actor(orch, request, None).await.map_err(fail)?;
            models::cancel(orch, id, &by).await.map(Some).map_err(fail)
        }
        (CairnResource::InferenceDeployment { id }, ChangeMode::Patch) => {
            let start = match item
                .payload
                .as_ref()
                .and_then(|payload| payload_str(payload, "action", &[]))
            {
                Some("start") => true,
                Some("stop") => false,
                Some(other) => {
                    return Err(fail(format!(
                        "payload.action `{other}` must be start or stop"
                    )))
                }
                None => return Err(fail("payload.action must be start or stop".into())),
            };
            if dry_run {
                return Ok(Some(format!(
                    "Would {} deployment {id}",
                    if start { "start" } else { "stop" }
                )));
            }
            let by = actor(orch, request, None).await.map_err(fail)?;
            if start {
                models::start_by_hand(orch, id, &by).await
            } else {
                models::stop_by_hand(orch, id, &by).await
            }
            .map(Some)
            .map_err(fail)
        }
        (CairnResource::InferenceModels, ChangeMode::Append) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| fail("mode=append requires payload".into()))?;
            let repo =
                payload_str(payload, "repo", &[]).ok_or_else(|| fail(REPO_REQUIRED.into()))?;
            let revision = payload_str(payload, "revision", &[]);
            if dry_run {
                return Ok(Some(format!("Would register the model {repo}")));
            }
            let hub = Web::new().map_err(fail)?;
            authorized(
                orch,
                request,
                item,
                register(&orch.db.local, &hub, repo, revision),
            )
            .await
            .map(Some)
            .map_err(fail)
        }
        (CairnResource::InferenceModel { name }, ChangeMode::Patch) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| fail("mode=patch requires payload".into()))?;
            if refreshes(Some(payload)) {
                if dry_run {
                    return Ok(Some(format!("Would read {name}'s config again")));
                }
                let hub = Web::new().map_err(fail)?;
                return authorized(
                    orch,
                    request,
                    item,
                    register(&orch.db.local, &hub, name, None),
                )
                .await
                .map(Some)
                .map_err(fail);
            }
            let (pool, all) = pool_of(payload, "verify").map_err(|why| {
                fail(format!(
                    "{why}; the patch takes refresh:true or verify:{{pool, all?}}"
                ))
            })?;
            if dry_run {
                return Ok(Some(format!(
                    "Would verify {name}'s profiles on pool {pool}"
                )));
            }
            let inventory =
                cairn_core::internal::orchestrator::inference::load_inventory(&orch.db.local)
                    .await
                    .map_err(fail)?;
            let detected = detected_pool(orch, &pool).map_err(fail)?;
            let family = pool_hardware(&detected, &snapshots(orch), &Default::default())
                .ok()
                .and_then(|hw| hw.machines.first().map(|m| m.family));
            let mut profiles = Vec::new();
            for profile in
                inference_verify::candidates(&inventory, name, detected.members.len(), family)
            {
                // An open generation's draft is its own agent's to verify.
                if generation::open_draft_owner(&orch.db.local, profile.as_str())
                    .await
                    .map_err(fail)?
                    .is_none()
                {
                    profiles.push(profile);
                }
            }
            if profiles.is_empty() {
                return Err(fail(format!(
                    "model {name} has no container profile that suits pool {pool}; import one at cairn://inference/profiles, or generate one from Settings > Inference"
                )));
            }
            let requester = actor(orch, request, None).await.map_err(fail)?;
            let count = profiles.len();
            let plan = inference_verify::spawn(orch, profiles, detected, &requester, all, None)
                .await
                .map_err(fail)?;
            Ok(Some(format!(
                "Verifying {name}'s profiles on pool {pool} ({count} to try, {}), starting with verification {}, which reaches its head at {}. Read cairn://inference/models/{name} for each one's outcome.",
                if all { "every one" } else { "until one passes" },
                plan.id,
                plan.head
            )))
        }
        (CairnResource::InferenceModel { name }, ChangeMode::Delete) => {
            if dry_run {
                return Ok(Some(format!("Would remove the model {name}")));
            }
            let authoring = Authoring::Patch {
                upsert: None,
                remove: Removals {
                    models: vec![name.clone()],
                    ..Removals::default()
                },
            };
            author(orch, request, item, &authoring, false)
                .await
                .map(Some)
                .map_err(fail)
        }
        (CairnResource::InferenceProfiles, ChangeMode::Append) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| fail("mode=append requires payload".into()))?;
            if let Some(spec) = payload.get("import") {
                let (spec, previewing) = import_request(spec).map_err(fail)?;
                if previewing {
                    if payload.get("generated").is_some() || payload.get("generate").is_some() {
                        return Err(fail(
                            "a preview writes nothing, so it is not combined with another operation in one payload; preview the import, then submit its candidate as generated in its own item".into(),
                        ));
                    }
                    if dry_run {
                        return Ok(Some(format!(
                            "Would preview service {} of {}",
                            spec.service, spec.url
                        )));
                    }
                    let hub = Web::new().map_err(fail)?;
                    let (said, data) = preview(&orch.db.local, &hub, &spec)
                        .await
                        .map_err(|refusal| fail(refusal.to_string()))?;
                    *applied_data = Some(data);
                    return Ok(Some(said));
                }
                if dry_run {
                    return Ok(Some(format!(
                        "Would import service {} of {}",
                        spec.service, spec.url
                    )));
                }
                let hub = Web::new().map_err(fail)?;
                return authorized(orch, request, item, async {
                    import(&orch.db.local, &hub, &spec)
                        .await
                        .map_err(|refusal| refusal.to_string())
                })
                .await
                .map(Some)
                .map_err(fail);
            }
            if payload.get("generate").is_some() {
                return Err(fail(GENERATE_RETIRED.into()));
            }
            let generated = payload
                .get("generated")
                .ok_or_else(|| fail(PROFILE_APPEND_SHAPE.into()))?;
            if dry_run {
                return Ok(Some("Would write a generation's draft profile".into()));
            }
            let agent =
                cairn_core::internal::callback::run_context::authenticated_agent(&orch.db, request)
                    .await
                    .map_err(|_| {
                        fail(
                            "only a profile generation's bound agent writes a generated profile"
                                .into(),
                        )
                    })?;
            // The origin's answers are the operator's own, from the private
            // ledger, never what the agent submitted.
            let generated = generation::stamp_operator_answers(orch, &agent.job_id, generated)
                .await
                .map_err(fail)?;
            let written =
                generation::write_generated(&orch.db.local, &agent.home, &agent.job_id, &generated)
                    .await;
            // A new revision ends the last one's trial engine before its own
            // verification can claim the pool, and a refused last candidate
            // ends the generation.
            generation::trial::settle(orch).await;
            let (said, data) = written.map_err(fail)?;
            let mut data = data;
            if let Some(id) = data
                .get("generation")
                .and_then(Value::as_str)
                .map(str::to_string)
            {
                // The summary its profile will open with, snapshotted now for
                // this revision.
                if let Ok(Some(row)) = generation::get_generation(&orch.db.local, &id).await {
                    let summary =
                        match cairn_core::internal::orchestrator::inference::load_inventory(
                            &orch.db.local,
                        )
                        .await
                        {
                            Ok(inventory) => generation::summary::snapshot(orch, &row, &inventory)
                                .await
                                .ok()
                                .flatten(),
                            Err(_) => None,
                        };
                    if let Some(summary) = summary {
                        data["summary"] = serde_json::to_value(summary).unwrap_or(Value::Null);
                    }
                }
            }
            refresh_offers(orch);
            orch.notifier.emit_change("inference_generations");
            cairn_core::internal::orchestrator::inference_run::spawn_reconcile(orch);
            *applied_data = Some(data);
            Ok(Some(said))
        }
        (CairnResource::InferenceGeneration { id }, ChangeMode::Patch) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| fail("mode=patch requires payload".into()))?;
            let agent = if dry_run {
                None
            } else {
                Some(
                    cairn_core::internal::callback::run_context::authenticated_agent(
                        &orch.db, request,
                    )
                    .await
                    .map_err(|_| fail("only the generation's bound agent patches it".into()))?,
                )
            };
            let outcome = payload
                .get("outcome")
                .filter(|outcome| outcome.is_object())
                .ok_or_else(|| {
                    fail("payload takes outcome:{outcome: cannotRun|gaveUp, why?, measured?, sources?, attempts?}; a generation that verifies ends when the operator confirms its profile".into())
                })?;
            let Some(agent) = agent else {
                return Ok(Some(format!("Would end generation {id}")));
            };
            let (said, ended) =
                generation::record_outcome(&orch.db.local, &agent.job_id, id, outcome)
                    .await
                    .map_err(fail)?;
            generation::ended_here(orch, &ended).await;
            *applied_data =
                Some(serde_json::json!({ "generation": ended.id, "state": ended.state }));
            Ok(Some(said))
        }
        (CairnResource::InferenceProfile { id }, ChangeMode::Patch) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| fail("mode=patch requires payload".into()))?;
            let (pool, _) = pool_of(payload, "verify").map_err(fail)?;
            if dry_run {
                return Ok(Some(format!("Would verify profile {id} on pool {pool}")));
            }
            // An open generation's draft runs on the machines only through
            // its own agent's verification, the trial its profile reports.
            if let Some(owner) = generation::open_draft_owner(&orch.db.local, id)
                .await
                .map_err(fail)?
            {
                let caller = cairn_core::internal::callback::run_context::authenticated_agent(
                    &orch.db, request,
                )
                .await
                .ok();
                if caller.map(|agent| agent.job_id).as_deref() != Some(owner.job_id.as_str()) {
                    return Err(fail(format!(
                        "profile {id} is generation {}'s draft, which only its own agent verifies",
                        owner.id
                    )));
                }
            }
            let detected = detected_pool(orch, &pool).map_err(fail)?;
            let requester = actor(orch, request, None).await.map_err(fail)?;
            let plan = inference_verify::spawn(
                orch,
                vec![cairn_inference::InferenceProfileId::from(id.as_str())],
                detected,
                &requester,
                false,
                None,
            )
            .await
            .map_err(fail)?;
            let (verification, head) = (plan.id, plan.head);
            *applied_data = Some(serde_json::json!({ "verification": verification }));
            Ok(Some(format!(
                "Verification {verification} started: profile {id} loads on pool {pool} as deployment verify-{id}-{pool}, its head reached at {head}, pinned for the verification so placement displaces any unpinned model on its machines, then its health is checked and it is benchmarked; afterwards it is unloaded and placement's rules bring the pool's models back. Read cairn://inference/verifications/{verification} for its stage."
            )))
        }
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(mode: ChangeMode, payload: Value) -> ChangeItem {
        ChangeItem {
            target: "cairn://inference".into(),
            mode,
            payload: Some(payload),
        }
    }

    #[tokio::test]
    async fn actor_propagates_auth_errors_and_only_desktop_may_name_the_actor() {
        use super::super::thread_adoption_tests::{add_thread, request, thread_run};
        use cairn_common::protocol::DispatchOrigin;
        let env =
            cairn_core::internal::execution::gates::sweep::testing::env("inference-origin.db")
                .await;
        add_thread(&env, "actor-thread", "actor").await;
        thread_run(&env, "actor-run", Some("actor-thread"), None).await;
        for run in [None, Some(""), Some("missing-run")] {
            assert!(actor(&env.orch, &request(run), Some("operator"))
                .await
                .is_err());
        }
        let mut call = request(Some("actor-run"));
        assert_eq!(
            actor(&env.orch, &call, Some("forged")).await.unwrap(),
            "cairn://p/prj/actor"
        );
        call.origin = Some(DispatchOrigin::UnverifiedLocal);
        assert!(actor(&env.orch, &call, Some("forged")).await.is_err());
        call = request(None);
        call.origin = Some(DispatchOrigin::DesktopOperator);
        assert_eq!(actor(&env.orch, &call, None).await.unwrap(), "operator");
        assert_eq!(
            actor(&env.orch, &call, Some("  ")).await.unwrap(),
            "operator"
        );
        assert_eq!(
            actor(&env.orch, &call, Some(" named ")).await.unwrap(),
            "named"
        );
    }

    #[test]
    fn a_patch_adopts_alone_or_authors_records() {
        assert_eq!(
            parse_inventory_patch(&serde_json::json!({"adopt": "bginf"})),
            Ok(InventoryPatch::Adopt(RecordSource::Bginf))
        );
        assert!(parse_inventory_patch(&serde_json::json!({"adopt": "cairn"})).is_err());
        assert!(parse_inventory_patch(
            &serde_json::json!({"adopt": "bginf", "upsert": "machines: []"})
        )
        .unwrap_err()
        .starts_with("adopt stands alone"));
        assert_eq!(
            parse_inventory_patch(&serde_json::json!({
                "upsert": "machines: []",
                "remove": {"deployments": ["qwen36-fast"], "machines": ["bbs"]}
            })),
            Ok(InventoryPatch::Author(Authoring::Patch {
                upsert: Some("machines: []".into()),
                remove: Removals {
                    deployments: vec!["qwen36-fast".into()],
                    machines: vec!["bbs".into()],
                    ..Removals::default()
                },
            }))
        );
        assert!(parse_inventory_patch(&serde_json::json!({})).is_err());
        assert!(parse_inventory_patch(&serde_json::json!({"remove": {"modelz": []}})).is_err());
        assert!(
            parse_inventory_patch(&serde_json::json!({"remove": {"pools": ["sparks"]}}))
                .unwrap_err()
                .contains("pools are detected, not written")
        );
        assert!(parse_inventory_patch(&serde_json::json!({"remove": {"machines": [1]}})).is_err());
    }

    #[test]
    fn a_pool_patch_takes_the_new_keys_and_names_them_for_the_retired_ones() {
        let parse = |value: Value| PoolPatch::parse(&value);
        let patch = parse(serde_json::json!({
            "pool": "bginf-sp1+bginf-sp2",
            "warm": "deepseek-ai/DeepSeek-V4-Flash",
            "idleSecs": 1200,
            "pin": "deepseek-ai/DeepSeek-V4-Flash"
        }))
        .unwrap();
        assert_eq!(patch.pool, PoolKey("bginf-sp1+bginf-sp2".into()));
        assert_eq!(
            patch.warm,
            Some(Some("deepseek-ai/DeepSeek-V4-Flash".into()))
        );
        assert_eq!(patch.idle_secs, Some(Some(1200)));
        assert_eq!(patch.pin.as_deref(), Some("deepseek-ai/DeepSeek-V4-Flash"));
        let cleared =
            parse(serde_json::json!({"pool": "fedora", "warm": null, "idleSecs": null})).unwrap();
        assert_eq!((cleared.warm, cleared.idle_secs), (Some(None), Some(None)));
        assert_eq!(
            parse(serde_json::json!({"pool": "fedora", "release": true}))
                .unwrap()
                .release,
            Some(None)
        );
        assert_eq!(
            parse(serde_json::json!({"pool": "fedora", "revoke": "m"}))
                .unwrap()
                .revoke,
            Some(Some("m".into()))
        );

        for (payload, _) in [
            (
                serde_json::json!({"pool": "sparks", "default": ["x"]}),
                "unknown key 'default'",
            ),
            (serde_json::json!({"warm": "x"}), "pool must name a pool"),
            (
                serde_json::json!({"pool": "sparks", "idleSecs": 0}),
                "idleSecs must be a positive number",
            ),
            (
                serde_json::json!({"pool": "sparks", "release": true, "revoke": true}),
                "not both",
            ),
            (serde_json::json!({"pool": "sparks"}), "changes nothing"),
        ] {
            parse(payload.clone()).unwrap_err();
        }
    }

    #[test]
    fn a_replace_takes_the_whole_document_as_yaml() {
        assert_eq!(
            parse_inventory_replace(&serde_json::json!({"format": "yaml", "content": "pools: []"})),
            Ok(Authoring::Replace("pools: []".into()))
        );
        assert!(
            parse_inventory_replace(&serde_json::json!({"format": "json", "content": "{}"}))
                .is_err()
        );
        assert!(parse_inventory_replace(&serde_json::json!({"format": "yaml"})).is_err());
    }

    #[test]
    fn writing_records_crosses_the_inference_scope_and_adopting_does_not() {
        let scope = |item: &ChangeItem| {
            inference_records_authority(item).map(|request| request.unwrap().scope.shorthand())
        };
        let inference = Some("workspace/default/settings/inference:write".to_string());
        let spec = serde_json::json!({
            "url": "https://github.com/owner/repo", "commit": "main",
            "compose": "compose.yaml", "service": "vllm", "model": "Qwen/Qwen3-Embedding-4B"
        });
        let with_preview = |preview: Value| {
            let mut import = spec.clone();
            import["preview"] = preview;
            serde_json::json!({ "import": import })
        };
        assert_eq!(
            scope(&item(
                ChangeMode::Replace,
                serde_json::json!({"content": "models: []"})
            )),
            inference
        );
        assert_eq!(
            scope(&item(ChangeMode::Patch, serde_json::json!({"upsert": ""}))),
            inference
        );
        assert_eq!(
            scope(&item(
                ChangeMode::Patch,
                serde_json::json!({"adopt": "bginf"})
            )),
            None
        );
        let register = ChangeItem {
            target: "cairn://inference/models".into(),
            ..item(
                ChangeMode::Append,
                serde_json::json!({"repo": "Qwen/Qwen3-Embedding-4B"}),
            )
        };
        assert_eq!(scope(&register), inference);
        let verify = ChangeItem {
            target: "cairn://inference/profiles/embed".into(),
            ..item(
                ChangeMode::Patch,
                serde_json::json!({"verify": {"pool": "halo"}}),
            )
        };
        assert_eq!(
            scope(&verify),
            None,
            "verifying starts a deployment, as its page does"
        );
        let refresh = ChangeItem {
            target: "cairn://inference/models/Qwen/Qwen3-Embedding-4B".into(),
            ..item(ChangeMode::Patch, serde_json::json!({"refresh": true}))
        };
        assert_eq!(scope(&refresh), inference);
        let import = ChangeItem {
            target: "cairn://inference/profiles".into(),
            ..item(ChangeMode::Append, serde_json::json!({ "import": spec }))
        };
        assert_eq!(scope(&import), inference);
        let preview = ChangeItem {
            target: "cairn://inference/profiles".into(),
            ..item(ChangeMode::Append, with_preview(Value::Bool(true)))
        };
        assert_eq!(
            scope(&preview),
            None,
            "previewing an import writes nothing, so it crosses no records authority"
        );
        let not_preview = ChangeItem {
            target: "cairn://inference/profiles".into(),
            ..item(ChangeMode::Append, with_preview(Value::Bool(false)))
        };
        assert_eq!(scope(&not_preview), inference);
        let stringly = ChangeItem {
            target: "cairn://inference/profiles".into(),
            ..item(ChangeMode::Append, with_preview(Value::from("true")))
        };
        assert!(
            inference_records_authority(&stringly)
                .unwrap()
                .unwrap_err()
                .contains("preview is true or false"),
            "only a boolean true previews; anything else is refused before any card"
        );
        let generated = ChangeItem {
            target: "cairn://inference/profiles".into(),
            ..item(
                ChangeMode::Append,
                serde_json::json!({"generated": {"profile": ""}}),
            )
        };
        assert_eq!(
            scope(&generated),
            None,
            "a generation's draft is authorized by the operator's start, through its own narrow door"
        );
        let pools = ChangeItem {
            target: "cairn://inference/pools".into(),
            ..item(ChangeMode::Patch, serde_json::json!({"pool": "halo"}))
        };
        assert_eq!(scope(&pools), None);
        let request = records_authority(&refresh);
        assert!(!matches!(
            cairn_core::authorization::policy::classify(&request.scope, false),
            cairn_common::authorization::AuthorityPolicy::Direct
        ));
        let no_refresh = ChangeItem {
            target: "cairn://inference/models/Qwen/Qwen3-Embedding-4B".into(),
            ..item(ChangeMode::Patch, serde_json::json!({"refresh": false}))
        };
        assert_eq!(scope(&no_refresh), None, "refresh:false writes no records");
    }

    /// A records write dispatch would refuse for its payload is refused while
    /// the batch is prepared, in dispatch's words, so no card is raised.
    #[test]
    fn a_malformed_records_write_is_refused_before_any_card() {
        let at = |target: &str, mode: ChangeMode, payload: Value| ChangeItem {
            target: target.into(),
            ..item(mode, payload)
        };
        let refusal = |item: ChangeItem| {
            inference_records_authority(&item)
                .expect("an authoring write")
                .expect_err("refused before any card")
        };
        let cases = [
            (
                item(ChangeMode::Patch, serde_json::json!({})),
                "the patch changes nothing",
            ),
            (
                item(ChangeMode::Replace, serde_json::json!({"format": "toml"})),
                "format 'toml' is not one the inventory is written in",
            ),
            (
                at(
                    "cairn://inference/models",
                    ChangeMode::Append,
                    serde_json::json!({}),
                ),
                REPO_REQUIRED,
            ),
            (
                at(
                    "cairn://inference/profiles",
                    ChangeMode::Append,
                    serde_json::json!({"import": {}}),
                ),
                "payload.import is not an import spec",
            ),
            (
                at(
                    "cairn://inference/profiles",
                    ChangeMode::Append,
                    serde_json::json!({"generate": {}}),
                ),
                GENERATE_RETIRED,
            ),
            (
                at(
                    "cairn://inference/profiles",
                    ChangeMode::Append,
                    serde_json::json!({}),
                ),
                PROFILE_APPEND_SHAPE,
            ),
        ];
        for (item, _) in cases {
            refusal(item);
        }
    }
}
