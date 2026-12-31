use cairn_core::internal::orchestrator::inference_records::{
    digest, load_verifications, Admission, Binding, Gate, VerificationRow,
};

use cairn_db::turso::params;
use cairn_inference::{
    Addresses, DeploymentId, InferenceProfileId, Inventory, MachineName, Network,
};

use super::{
    deployment_id, deployment_on, finish, identity_conflict, ordinary_deployment_id,
    remove_deployment, Failure, Planned, KEPT,
};
use crate::inference_control::rendered_head;
use crate::inference_generate::promotion::{self};
use cairn_core::internal::fleet::models::store::load_pins;
use cairn_core::internal::orchestrator::inference::{
    load_inventory, prepare_inventory_write, save_rows_in, Authoring, Removals, RowChange,
    INVENTORY,
};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_fleet::pools::{Pool, PoolKey};

#[derive(Clone)]
struct Claim {
    pub(super) id: String,
    pub(super) profile: String,
    pub(super) digest: String,
    pub(super) pool: String,
    pub(super) deployment: String,
    pub(super) machines_json: String,
    pub(super) requested_by: String,
    pub(super) started_at: i64,
    pub(super) changes: Vec<RowChange>,
    pub(super) binding: Option<Binding>,
    pub(super) reverify: Option<String>,
    pub(super) run: Option<i64>,
    pub(super) created_deployment: bool,
}

enum Claimed {
    New,
    Busy(String),
    Replay(String),
    Unbound,
}

// WHY: read under `INVENTORY`, which a lease acquire also holds across its verification
// check and its row's insert, so the two exclude each other.
async fn leased_member(db: &LocalDb, pool: &Pool) -> Result<Option<String>, String> {
    let leases = cairn_db::storage::executor_leases::active_all(db)
        .await
        .map_err(|error| format!("read machine leases: {error}"))?;
    Ok(leases
        .into_iter()
        .find(|lease| {
            matches!(lease.scope, cairn_db::storage::executor_leases::LeaseScope::Whole)
                && pool.has(lease.executor_name.as_str())
        })
        .map(|lease| {
            format!(
                "pool {} has {} leased whole to {} (lease {}); verification needs the pool to itself, so it waits for the lease to end",
                pool.key, lease.executor_name, lease.holder_node_uri, lease.id
            )
        }))
}

// WHY: two claims of one idle pool each read it idle under their own snapshot; the
// partial unique index over running rows per pool makes the later commit conflict and
// re-run this closure.
async fn claim_pool(db: &LocalDb, claim: Claim) -> Result<Claimed, String> {
    db.write(move |conn| {
        let claim = claim.clone();
        Box::pin(async move {
            let mut running = conn
                .query(
                    "SELECT id FROM inference_verifications
                      WHERE pool_id = ?1 AND outcome = 'running' LIMIT 1",
                    params![claim.pool.clone()],
                )
                .await?;
            if let Some(row) = running.next().await? {
                return Ok(Claimed::Busy(row.text(0)?));
            }
            drop(running);
            if let Some(binding) = &claim.binding {
                let bound = conn
                    .execute(
                        "UPDATE inference_generations SET verification_id = ?1
                          WHERE id = ?2 AND state = 'running' AND draft_profile = ?3
                            AND draft_revision = ?4 AND draft_digest = ?5
                            AND (verification_id IS NULL OR verification_id IN (
                                 SELECT id FROM inference_verifications
                                  WHERE outcome IN ('failed', 'cancelled')
                                    AND cause = 'infrastructure'))",
                        params![
                            claim.id.clone(),
                            binding.generation.clone(),
                            binding.profile.clone(),
                            binding.revision,
                            binding.profile_digest.clone()
                        ],
                    )
                    .await?;
                if bound == 0 {
                    let mut current = conn
                        .query(
                            "SELECT verification_id FROM inference_generations WHERE id = ?1",
                            params![binding.generation.clone()],
                        )
                        .await?;
                    let existing = match current.next().await? {
                        Some(row) => row.opt_text(0)?,
                        None => None,
                    };
                    return Ok(existing.map_or(Claimed::Unbound, Claimed::Replay));
                }
            }
            if let Some(reverify) = &claim.reverify {
                let bound = conn
                    .execute(
                        "UPDATE inference_pin_moves SET verification_id = ?1
                          WHERE id = ?2 AND candidate_id = ?3 AND pool_id = ?4
                            AND state = 'verifying'
                            AND (governed = 0 OR verification_id IS NULL)",
                        params![
                            claim.id.clone(),
                            reverify.clone(),
                            claim.profile.clone(),
                            claim.pool.clone()
                        ],
                    )
                    .await?;
                if bound == 0 {
                    return Ok(Claimed::Unbound);
                }
            }
            save_rows_in(conn, claim.changes.clone(), claim.started_at, None).await?;
            conn.execute(
                "INSERT INTO inference_verifications
                   (id, profile_id, profile_digest, pool_id, deployment_id, machines_json,
                    requested_by, started_at, outcome, stage, generation_id, run_id,
                    created_deployment)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'running', 'render', ?9, ?10, ?11)",
                params![
                    claim.id.clone(),
                    claim.profile.clone(),
                    claim.digest,
                    claim.pool.clone(),
                    claim.deployment,
                    claim.machines_json,
                    claim.requested_by,
                    claim.started_at,
                    claim.binding.as_ref().map(|b| b.generation.clone()),
                    claim.run,
                    i64::from(claim.created_deployment)
                ],
            )
            .await?;
            if let Some(run) = claim.run {
                conn.execute(
                    "UPDATE inference_runs SET verification_id = ?2, updated_at = ?3
                      WHERE id = ?1 AND outcome IS NULL",
                    params![run, claim.id.clone(), claim.started_at],
                )
                .await?;
            }
            conn.execute(
                "DELETE FROM inference_verifications
                  WHERE profile_id = ?1 AND pool_id = ?2 AND outcome != 'running'
                    AND id NOT IN (SELECT id FROM inference_verifications
                                    WHERE profile_id = ?1 AND pool_id = ?2
                                    ORDER BY started_at DESC LIMIT ?3)",
                params![claim.profile, claim.pool, KEPT],
            )
            .await?;
            Ok(Claimed::New)
        })
    })
    .await
    .map_err(|error| format!("write inference_verifications: {error}"))
}

fn keeper(generation: Option<&str>, run: Option<i64>) -> Option<String> {
    match generation {
        Some(generation) => {
            Some(cairn_core::internal::orchestrator::inference_records::requester(generation))
        }
        None => run.map(crate::inference_run::requester),
    }
}

pub(super) fn replayed(
    inventory: &Inventory,
    claim: &VerificationRow,
    network: &Network,
) -> Result<Planned, String> {
    let deployment = inventory
        .deployments
        .get(&DeploymentId::from(claim.deployment.as_str()))
        .ok_or_else(|| {
            format!(
                "verification {} is running, and its deployment {} is gone",
                claim.id, claim.deployment
            )
        })?;
    let head = rendered_head(inventory, deployment, network)
        .map_err(|problem| format!("verification {} is running: {problem}", claim.id))?;
    Ok(Planned {
        id: claim.id.clone(),
        started_at: claim.started_at,
        profile: InferenceProfileId::from(claim.profile.as_str()),
        pool: PoolKey::from(claim.pool.as_str()),
        deployment: deployment.id.clone(),
        head,
        then_keep: keeper(claim.generation_id.as_deref(), claim.run_id),
        run: claim.run_id,
        created_deployment: claim.created_deployment,
        replayed: true,
    })
}

pub async fn begin(
    db: &LocalDb,
    profile_id: &str,
    pool: &Pool,
    network: &Network,
    requested_by: &str,
    now: i64,
) -> Result<Planned, String> {
    let pool_id = &pool.key;
    let held = INVENTORY.lock().await;
    let inventory = load_inventory(db).await?;
    let profile = inventory
        .profiles
        .get(&InferenceProfileId::from(profile_id))
        .ok_or_else(|| {
            format!("there is no profile {profile_id}; cairn://inference/profiles lists them")
        })?
        .clone();
    if !profile.engine.is_runnable_form() {
        return Err(format!(
            "profile {profile_id} is a {} profile; verification measures container and native profiles",
            profile.engine.kind()
        ));
    }
    let k = profile.requirements.machines as usize;
    if pool.members.len() < k {
        return Err(format!(
            "profile {profile_id} runs on {k} machines and pool {pool_id} has {}",
            pool.members.len()
        ));
    }
    let (binding, reverify) = match Gate::load(db)
        .await?
        .verification_admission(&profile, pool_id.as_str())?
    {
        Admission::Ordinary => (None, None),
        Admission::Draft(binding) => (Some(binding), None),
        Admission::Reverify(id) => (None, Some(id)),
        Admission::Replay(claim) => return replayed(&inventory, &claim, network),
    };
    if let Some(why) = leased_member(db, pool).await? {
        return Err(why);
    }
    let id = uuid::Uuid::new_v4().to_string();
    for (pinned, stored) in load_pins(db).await? {
        let on_pool = inventory
            .deployments
            .get(&pinned)
            .is_some_and(|d| d.machines.iter().any(|m| pool.has(m.as_str())));
        if !on_pool {
            continue;
        }
        let holder = &stored.pin.holder;
        if holder.starts_with("verify:") {
            return Err(format!(
                "pool {pool_id} is already being verified ({holder}); wait for it to finish"
            ));
        }
        return Err(format!(
            "pool {pool_id} is pinned by {holder} ({}); verification needs the pool to itself, so it waits for that pin to be released",
            stored.model
        ));
    }
    let machines: Vec<MachineName> = pool.machines().take(k).map(MachineName::from).collect();
    if let Some(problem) = Addresses::new(&inventory, network).unreachable(&machines[0], &machines)
    {
        return Err(format!(
            "profile {profile_id} cannot be verified on pool {pool_id}: {problem}"
        ));
    }
    let run = match &binding {
        Some(binding) => {
            crate::inference_run::active_for_generation(db, &binding.generation).await?
        }
        None => None,
    };
    let id_here = match &run {
        Some(_) => ordinary_deployment_id(&profile.id, pool_id),
        None => deployment_id(&profile.id, pool_id),
    };
    let deployment = deployment_on(&inventory, &profile, id_here, pool)?;
    if run.is_some() {
        if let Some(conflict) = identity_conflict(&inventory, &deployment) {
            return Err(format!(
                "profile {profile_id} cannot be verified on pool {pool_id} for its run: {conflict}; nothing was written"
            ));
        }
    }
    let created_deployment = !inventory.deployments.contains_key(&deployment.id);
    let binding_generation = binding.as_ref().map(|binding| binding.generation.clone());
    let mut records = Inventory::default();
    records.insert_deployment(deployment.clone());
    let (changes, _) = prepare_inventory_write(
        db,
        &inventory,
        &Authoring::Patch {
            upsert: Some(records.to_yaml()),
            remove: Removals::default(),
        },
        &held,
    )
    .await?;
    let claim = Claim {
        id: id.clone(),
        profile: profile.id.to_string(),
        digest: digest(&profile),
        pool: pool_id.to_string(),
        deployment: deployment.id.to_string(),
        machines_json: serde_json::to_string(
            &machines.iter().map(|m| m.to_string()).collect::<Vec<_>>(),
        )
        .expect("machine names serialize"),
        requested_by: requested_by.to_string(),
        started_at: now,
        changes,
        binding,
        reverify,
        run,
        created_deployment,
    };
    match claim_pool(db, claim).await? {
        Claimed::New => {}
        Claimed::Busy(running) => {
            return Err(format!(
                "pool {pool_id} is already being verified (verification {running}); wait for it to finish"
            ))
        }
        Claimed::Replay(claimed) => {
            let claim = load_verifications(db)
                .await?
                .into_iter()
                .find(|row| row.id == claimed && row.outcome == "running")
                .ok_or_else(|| {
                    format!(
                        "profile {profile_id} cannot be verified: this revision already had its one verification, {claimed}, and the profile caused its failure; write a revised draft"
                    )
                })?;
            return replayed(&load_inventory(db).await?, &claim, network);
        }
        Claimed::Unbound => {
            return Err(format!(
                "profile {profile_id} cannot be verified: its generation or re-verify changed while the verification was being claimed; nothing was written"
            ))
        }
    }
    drop(held);
    let head = match rendered_head(&inventory, &deployment, network) {
        Ok(head) => head,
        Err(problem) => {
            let reason = format!("it cannot be rendered into scripts for its head: {problem}");
            finish(db, &id, Some(Failure::profile(reason.clone())), now).await?;
            if run.is_some() && created_deployment {
                remove_deployment(db, &deployment.id).await;
            }
            promotion::settled(db, &id).await;
            return Err(format!(
                "verification {id} failed at render, before anything was stopped: {reason}"
            ));
        }
    };
    Ok(Planned {
        id,
        started_at: now,
        profile: profile.id,
        pool: pool_id.clone(),
        deployment: deployment.id,
        head,
        then_keep: keeper(binding_generation.as_deref(), run),
        run,
        created_deployment,
        replayed: false,
    })
}
