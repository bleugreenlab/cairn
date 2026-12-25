use std::collections::BTreeMap;
use std::fmt;

use cairn_db::turso::params;
use cairn_inference::control::Phase;
use cairn_inference::{
    DeploymentId, InferenceProfile, InferenceProfileId, Inventory, MachineName, RecordSource,
    ValidationError, YamlError,
};
use serde::Serialize;

use super::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

const MODELS: &str = "inference_models";
#[doc(hidden)]
pub const PROFILES: &str = "inference_profiles";
#[doc(hidden)]
pub const DEPLOYMENTS: &str = "inference_deployments";
#[doc(hidden)]
pub const MACHINES: &str = "inference_machines";

#[doc(hidden)]
pub static INVENTORY: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

async fn load_bodies(db: &LocalDb, table: &'static str) -> Result<Vec<(String, String)>, String> {
    db.query_all(
        format!("SELECT id, body_json FROM {table} ORDER BY id"),
        (),
        |row| Ok((row.text(0)?, row.text(1)?)),
    )
    .await
    .map_err(|error| format!("read {table}: {error}"))
}

fn parse_bodies<T: serde::de::DeserializeOwned>(
    table: &str,
    rows: Vec<(String, String)>,
) -> Vec<T> {
    rows.into_iter()
        .filter_map(|(id, body)| match serde_json::from_str(&body) {
            Ok(record) => Some(record),
            Err(error) => {
                log::warn!("inference: {table} row {id} does not parse and is skipped: {error}");
                None
            }
        })
        .collect()
}

async fn deployments_created(db: &LocalDb) -> Result<Vec<DeploymentId>, String> {
    db.query_all(
        format!("SELECT id FROM {DEPLOYMENTS} ORDER BY created_at, id"),
        (),
        |row| Ok(DeploymentId::from(row.text(0)?)),
    )
    .await
    .map_err(|error| format!("read {DEPLOYMENTS}: {error}"))
}

pub async fn load_inventory(db: &LocalDb) -> Result<Inventory, String> {
    let mut inventory = load_stored(db).await?;
    inventory.separate_shared_ports(&deployments_created(db).await?);
    Ok(inventory)
}

pub async fn store_separated_ports(db: &LocalDb) -> Result<Vec<String>, String> {
    let _held = INVENTORY.lock().await;
    let stored = load_stored(db).await?;
    let mut next = stored.clone();
    let moved = next.separate_shared_ports(&deployments_created(db).await?);
    if !moved.is_empty() {
        save_rows(db, diff_rows(&stored, &next), now_ms()).await?;
    }
    Ok(moved)
}

#[doc(hidden)]
pub async fn load_stored(db: &LocalDb) -> Result<Inventory, String> {
    let mut inventory = Inventory::default();
    for model in parse_bodies(MODELS, load_bodies(db, MODELS).await?) {
        inventory.insert_model(model);
    }
    for profile in parse_bodies(PROFILES, load_bodies(db, PROFILES).await?) {
        inventory.insert_profile(profile);
    }
    for deployment in parse_bodies(DEPLOYMENTS, load_bodies(db, DEPLOYMENTS).await?) {
        inventory.insert_deployment(deployment);
    }
    for machine in parse_bodies(MACHINES, load_bodies(db, MACHINES).await?) {
        inventory.insert_machine(machine);
    }
    Ok(inventory)
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct RowChange {
    table: &'static str,
    id: String,
    source: &'static str,
    body: Option<String>,
}

fn diff_kind<K: Ord + ToString, T: Serialize + PartialEq>(
    table: &'static str,
    current: &BTreeMap<K, T>,
    next: &BTreeMap<K, T>,
    source_of: fn(&T) -> RecordSource,
    changes: &mut Vec<RowChange>,
) {
    for (id, record) in next {
        if current.get(id) != Some(record) {
            changes.push(RowChange {
                table,
                id: id.to_string(),
                source: source_of(record).as_str(),
                body: Some(serde_json::to_string(record).expect("inference records serialize")),
            });
        }
    }
    for (id, record) in current {
        if !next.contains_key(id) {
            changes.push(RowChange {
                table,
                id: id.to_string(),
                source: source_of(record).as_str(),
                body: None,
            });
        }
    }
}

#[doc(hidden)]
pub fn diff_rows(current: &Inventory, next: &Inventory) -> Vec<RowChange> {
    let mut changes = Vec::new();
    diff_kind(
        MODELS,
        &current.models,
        &next.models,
        |m| m.source,
        &mut changes,
    );
    diff_kind(
        PROFILES,
        &current.profiles,
        &next.profiles,
        |r| r.source,
        &mut changes,
    );
    diff_kind(
        DEPLOYMENTS,
        &current.deployments,
        &next.deployments,
        |d| d.source,
        &mut changes,
    );
    diff_kind(
        MACHINES,
        &current.machines,
        &next.machines,
        |m| m.source,
        &mut changes,
    );
    changes
}

#[doc(hidden)]
pub async fn save_rows(db: &LocalDb, changes: Vec<RowChange>, at: i64) -> Result<(), String> {
    db.write(move |conn| {
        let changes = changes.clone();
        Box::pin(async move { save_rows_in(conn, changes, at, None).await })
    })
    .await
    .map_err(|error| format!("write inference records: {error}"))
}

#[doc(hidden)]
pub async fn save_rows_in(
    conn: &cairn_core_base::storage::TrackedConnection,
    changes: Vec<RowChange>,
    at: i64,
    generation: Option<&str>,
) -> cairn_core_base::storage::DbResult<()> {
    for change in changes {
        if change.table == PROFILES {
            if change.body.is_some() {
                let mut rows = conn
                    .query(
                        "SELECT o.generation_id FROM inference_generated_profiles o
                     LEFT JOIN inference_profiles p ON p.id = o.profile_id
                     WHERE o.profile_id = ?1 AND p.id IS NULL",
                        (change.id.as_str(),),
                    )
                    .await?;
                let owner = rows.next().await?.map(|row| row.text(0)).transpose()?;
                drop(rows);
                if let Some(owner) = owner.filter(|owner| generation != Some(owner.as_str())) {
                    return Err(cairn_core_base::storage::DbError::Row(format!(
                        "profile ID {} is reserved by generation {owner}, even after deletion; choose a fresh profile ID such as {}-new",
                        change.id, change.id
                    )));
                }
            }
            conn.execute(
                "UPDATE inference_generations SET profile_artifact_id = NULL, profile_revision = NULL,
                        profile_surface_digest = NULL, profile_verification_id = NULL,
                        profile_confirmed_at = NULL
                 WHERE draft_profile = ?1 AND state = 'running'",
                (change.id.as_str(),),
            )
            .await?;
            conn.execute(
                "UPDATE inference_generated_profiles SET promoted_verification_id = NULL,
                 inventory_revision = inventory_revision + 1,
                 active = CASE WHEN ?2 = 1 THEN 0 ELSE active END WHERE profile_id = ?1",
                params![change.id.as_str(), i64::from(change.body.is_none())],
            )
            .await?;
        }
        match change.body {
            Some(body) => {
                conn.execute(
                    &format!(
                        "INSERT INTO {} (id, source, body_json, created_at, updated_at)
                         VALUES (?1, ?2, ?3, ?4, ?4)
                         ON CONFLICT(id) DO UPDATE SET source = excluded.source,
                           body_json = excluded.body_json, updated_at = excluded.updated_at",
                        change.table
                    ),
                    params![change.id, change.source, body, at],
                )
                .await?;
            }
            None => {
                conn.execute(
                    &format!("DELETE FROM {} WHERE id = ?1", change.table),
                    params![change.id],
                )
                .await?;
            }
        }
    }
    Ok(())
}

pub async fn adopt(db: &LocalDb, from: RecordSource) -> Result<String, String> {
    let _held = INVENTORY.lock().await;
    let current = load_inventory(db).await?;
    let mut next = current.clone();
    let adopted = next.adopt(from);
    if adopted.is_empty() {
        return Ok(format!(
            "Nothing to adopt: no record is a {} record.",
            from.as_str()
        ));
    }
    save_rows(db, diff_rows(&current, &next), now_ms()).await?;
    Ok(format!(
        "Adopted {} {} records as Cairn's own, keeping their ids:\n- {}",
        adopted.len(),
        from.as_str(),
        adopted.join("\n- ")
    ))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Removals {
    pub models: Vec<String>,
    pub profiles: Vec<InferenceProfileId>,
    pub deployments: Vec<DeploymentId>,
    pub machines: Vec<MachineName>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Authoring {
    Replace(String),
    Patch {
        upsert: Option<String>,
        remove: Removals,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    Invalid(ValidationError),
    Unparsed(String),
    Taken(InferenceProfileId),
    Said(String),
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(problem) => problem.fmt(f),
            Self::Unparsed(error) => write!(f, "the document does not parse: {error}"),
            Self::Taken(id) => write!(f, "there is already a profile {id}"),
            Self::Said(said) => f.write_str(said),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteError {
    Refused(Vec<Refusal>),
    Failed(String),
}

impl From<WriteError> for String {
    fn from(error: WriteError) -> Self {
        match error {
            WriteError::Refused(refusals) => refused(refusals),
            WriteError::Failed(error) => error,
        }
    }
}

fn document_refusals(error: YamlError) -> Vec<Refusal> {
    match error {
        YamlError::Parse(error) => vec![Refusal::Unparsed(error)],
        YamlError::Invalid(problems) => problems.into_iter().map(Refusal::Invalid).collect(),
    }
}

fn remove_each<K: Ord + fmt::Display, T>(
    kind: &str,
    records: &mut BTreeMap<K, T>,
    ids: &[K],
    problems: &mut Vec<Refusal>,
) {
    for id in ids {
        if records.remove(id).is_none() {
            problems.push(Refusal::Said(format!("there is no {kind} {id} to remove")));
        }
    }
}

fn authored(current: &Inventory, authoring: &Authoring) -> Result<Inventory, Vec<Refusal>> {
    let foreign = current.foreign_records();
    if !foreign.is_empty() {
        return Err(vec![Refusal::Said(format!(
            "{} records are still mirrored from bginf and read-only ({}); adopt them first: patch cairn://inference {{adopt:\"bginf\"}}",
            foreign.len(),
            foreign.join(", ")
        ))]);
    }
    let mut problems = Vec::new();
    let next = match authoring {
        Authoring::Replace(text) => match Inventory::from_yaml(text) {
            Ok(next) => next,
            Err(YamlError::Invalid(found)) => {
                problems.extend(found.into_iter().map(Refusal::Invalid));
                Inventory::parse_yaml(text).unwrap_or_default()
            }
            Err(error) => return Err(document_refusals(error)),
        },
        Authoring::Patch { upsert, remove } => {
            let mut next = current.clone();
            if let Some(text) = upsert {
                next.upsert(Inventory::parse_yaml(text).map_err(document_refusals)?);
            }
            remove_each("model", &mut next.models, &remove.models, &mut problems);
            remove_each(
                "profile",
                &mut next.profiles,
                &remove.profiles,
                &mut problems,
            );
            remove_each(
                "deployment",
                &mut next.deployments,
                &remove.deployments,
                &mut problems,
            );
            remove_each(
                "machine",
                &mut next.machines,
                &remove.machines,
                &mut problems,
            );
            next.fill_unset_ports(current);
            problems.extend(next.problems().into_iter().map(Refusal::Invalid));
            next
        }
    };
    problems.extend(next.foreign_records().into_iter().map(|record| {
        Refusal::Said(format!("{record} is not Cairn's; a record written here says `source: cairn` or names no source"))
    }));
    if problems.is_empty() {
        Ok(next)
    } else {
        Err(problems)
    }
}

#[doc(hidden)]
pub fn running_refusals(
    current: &Inventory,
    next: &Inventory,
    phases: &BTreeMap<DeploymentId, Phase>,
) -> Vec<String> {
    let mut refusals = Vec::new();
    for (id, phase) in phases.iter().filter(|(_, phase)| phase.reserves()) {
        let Some(before) = current.deployments.get(id) else {
            continue;
        };
        let page = format!("cairn://inference/deployments/{id}");
        match next.deployments.get(id) {
            None => refusals.push(format!(
                "deployment {id} is {} on {}; stop it first ({page}), or its machines would be released with the model still on them",
                phase.label(),
                before.machines.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
            )),
            Some(after) if after.machines != before.machines || after.head != before.head => {
                refusals.push(format!(
                    "deployment {id} is {}; stop it ({page}) before moving it to other machines",
                    phase.label()
                ))
            }
            Some(_) => {}
        }
    }
    refusals
}

fn refused(problems: Vec<Refusal>) -> String {
    let problems: Vec<String> = problems.iter().map(ToString::to_string).collect();
    format!("Refused; nothing was written:\n- {}", problems.join("\n- "))
}

async fn write_checked(
    db: &LocalDb,
    authoring: impl FnOnce(&Inventory) -> Result<Authoring, Vec<Refusal>>,
) -> Result<String, WriteError> {
    let held = INVENTORY.lock().await;
    let current = load_inventory(db).await.map_err(WriteError::Failed)?;
    let authoring = authoring(&current).map_err(WriteError::Refused)?;
    let (changes, summary) = prepare_inventory_write(db, &current, &authoring, &held).await?;
    save_rows(db, changes, now_ms())
        .await
        .map_err(WriteError::Failed)?;
    Ok(summary)
}

#[doc(hidden)]
pub async fn prepare_inventory_write(
    db: &LocalDb,
    current: &Inventory,
    authoring: &Authoring,
    held: &tokio::sync::MutexGuard<'_, ()>,
) -> Result<(Vec<RowChange>, String), WriteError> {
    prepare_inventory_write_for_generation(db, current, authoring, held, None).await
}

pub(crate) async fn prepare_inventory_write_for_generation(
    db: &LocalDb,
    current: &Inventory,
    authoring: &Authoring,
    _held: &tokio::sync::MutexGuard<'_, ()>,
    generation: Option<&str>,
) -> Result<(Vec<RowChange>, String), WriteError> {
    let next = authored(current, authoring).map_err(WriteError::Refused)?;
    let protected =
        super::inference_generate::promotion::inventory_refusals(db, current, &next, generation)
            .await
            .map_err(WriteError::Failed)?;
    if !protected.is_empty() {
        return Err(WriteError::Refused(
            protected.into_iter().map(Refusal::Said).collect(),
        ));
    }
    let phases = super::inference_control::deployment_phases(db)
        .await
        .map_err(WriteError::Failed)?;
    let running = running_refusals(current, &next, &phases);
    if !running.is_empty() {
        return Err(WriteError::Refused(
            running.into_iter().map(Refusal::Said).collect(),
        ));
    }
    let report = Inventory::changes(current, &next);
    let summary = if !report.has_changes() {
        "The inventory is unchanged.".to_string()
    } else {
        format!(
            "Wrote the inventory:\n- {}\nRead cairn://inference?format=yaml for the whole of it.",
            report.lines().join("\n- ")
        )
    };
    Ok((diff_rows(current, &next), summary))
}

pub async fn write_inventory(db: &LocalDb, authoring: &Authoring) -> Result<String, String> {
    Ok(write_checked(db, |_| Ok(authoring.clone())).await?)
}

#[doc(hidden)]
pub async fn write_inventory_held(
    db: &LocalDb,
    authoring: &Authoring,
    held: &tokio::sync::MutexGuard<'_, ()>,
) -> Result<String, String> {
    let current = load_inventory(db).await?;
    let (changes, summary) = prepare_inventory_write(db, &current, authoring, held).await?;
    save_rows(db, changes, now_ms()).await?;
    Ok(summary)
}

pub async fn profile_yaml(db: &LocalDb, id: &str) -> Result<String, String> {
    let inventory = load_inventory(db).await?;
    let profile = inventory
        .profiles
        .get(&InferenceProfileId::from(id))
        .ok_or_else(|| format!("there is no profile {id}"))?;
    serde_yaml::to_string(profile)
        .map_err(|error| format!("profile {id} does not serialize: {error}"))
}

pub async fn save_profile(
    db: &LocalDb,
    replacing: Option<&str>,
    yaml: &str,
) -> Result<String, WriteError> {
    let profile: InferenceProfile = serde_yaml::from_str(yaml)
        .map_err(|error| WriteError::Refused(vec![Refusal::Unparsed(error.to_string())]))?;
    let replacing = replacing.map(InferenceProfileId::from);
    write_checked(db, move |current| {
        let id = profile.id.clone();
        if replacing.as_ref() != Some(&id) && current.profiles.contains_key(&id) {
            return Err(vec![Refusal::Taken(id)]);
        }
        let mut records = Inventory::default();
        records.insert_profile(profile);
        Ok(Authoring::Patch {
            upsert: Some(records.to_yaml()),
            remove: Removals {
                profiles: replacing.into_iter().filter(|old| *old != id).collect(),
                ..Removals::default()
            },
        })
    })
    .await
}

pub async fn delete_profile(db: &LocalDb, id: &str) -> Result<String, WriteError> {
    let id = InferenceProfileId::from(id);
    write_checked(db, move |current| {
        let deployments = current
            .deployments
            .values()
            .filter(|deployment| deployment.profile == id)
            .map(|deployment| deployment.id.clone())
            .collect();
        Ok(Authoring::Patch {
            upsert: None,
            remove: Removals {
                profiles: vec![id],
                deployments,
                ..Removals::default()
            },
        })
    })
    .await
}

#[derive(Debug, Clone)]
pub struct InferenceView {
    pub inventory: Inventory,
    pub profile_capabilities:
        BTreeMap<InferenceProfileId, cairn_inference::served::EffectiveCapabilities>,
    pub retired_link_setting: bool,
    pub executors: BTreeMap<String, bool>,
    pub network: cairn_inference::Network,
    pub deployment_control: super::inference_control::ControlView,
    pub models: crate::fleet::models::ModelsView,
    pub verifications: Vec<super::inference_verify::VerificationRow>,
    pub now_ms: i64,
}

pub fn profile_capabilities(
    inventory: &Inventory,
    declarations: &BTreeMap<String, cairn_config::inference::InferenceProfileDeclaration>,
) -> BTreeMap<InferenceProfileId, cairn_inference::served::EffectiveCapabilities> {
    let mut effective = inventory.clone();
    super::inference_route::declare(&mut effective, declarations);
    effective
        .profiles
        .iter()
        .map(|(id, profile)| {
            (
                id.clone(),
                cairn_inference::resolve_capabilities(profile, Some(&effective)),
            )
        })
        .collect()
}

pub async fn load_view(orch: &Orchestrator) -> Result<InferenceView, String> {
    let mut executors: BTreeMap<String, bool> = orch
        .fleet
        .unattached_enrolled_remotes()
        .into_iter()
        .map(|remote| (remote.name, false))
        .collect();
    for machine in orch.fleet.attached_machines(cairn_fleet::unix_time_ms()) {
        executors.insert(machine.name, true);
    }
    let inventory = load_inventory(&orch.db.local).await?;
    let settings = crate::config::settings::load_inference(&orch.config_dir);
    let profile_capabilities = profile_capabilities(&inventory, &settings.profiles);
    Ok(InferenceView {
        inventory,
        profile_capabilities,
        retired_link_setting: settings.retired_bginf_link,
        executors,
        network: orch.fleet.network(),
        deployment_control: super::inference_control::load_control_view(orch).await?,
        models: crate::fleet::models::view(orch).await?,
        verifications: super::inference_verify::load_verifications(&orch.db.local).await?,
        now_ms: now_ms(),
    })
}
