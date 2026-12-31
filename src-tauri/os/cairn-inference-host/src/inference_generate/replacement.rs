use cairn_core::internal::orchestrator::inference_records::{
    digest, owner_refusal, surface_of, Gate, RUNNING, STARTING,
};
use cairn_db::turso::params;
use cairn_inference::{InferenceProfile, InferenceProfileId};

use super::launch::AGENT_MODE;
use cairn_core::internal::orchestrator::inference::{load_inventory, now_ms, INVENTORY};
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub profile_id: String,
    pub model: String,
    pub prior_generation: String,
    pub prior_revision: i64,
    pub inventory_revision: i64,
    pub profile_digest: String,
    pub surface_digest: String,
    pub body: String,
    pub updated_at: i64,
    pub captured_at: i64,
}

const COLUMNS: &str =
    "profile_id, model, prior_generation_id, prior_revision, inventory_revision, \
     profile_digest, surface_digest, body_json, updated_at, captured_at";

fn target_of(row: &cairn_db::turso::Row) -> DbResult<Target> {
    Ok(Target {
        profile_id: row.text(0)?,
        model: row.text(1)?,
        prior_generation: row.text(2)?,
        prior_revision: row.i64(3)?,
        inventory_revision: row.i64(4)?,
        profile_digest: row.text(5)?,
        surface_digest: row.text(6)?,
        body: row.text(7)?,
        updated_at: row.i64(8)?,
        captured_at: row.i64(9)?,
    })
}

fn refused(why: String) -> DbError {
    DbError::Row(why)
}

pub async fn capture(db: &LocalDb, model: &str, profile_id: &str) -> Result<Target, String> {
    let _held = INVENTORY.lock().await;
    let inventory = load_inventory(db).await?;
    let profile = inventory
        .profiles
        .get(&InferenceProfileId::from(profile_id))
        .ok_or_else(|| format!("profile {profile_id} is not in the inventory"))?;
    if profile.model.name != model {
        return Err(format!(
            "profile {profile_id} serves {}, not {model}",
            profile.model.name
        ));
    }
    if let Some(why) = Gate::load(db).await?.replacement_refusal(profile) {
        return Err(format!("profile {profile_id} cannot be regenerated: {why}"));
    }
    let (model, id) = (model.to_string(), profile_id.to_string());
    db.read(move |conn| {
        let (model, id) = (model.clone(), id.clone());
        Box::pin(async move {
            let target = saved_in(conn, &model, &id).await?;
            match holds_in(conn, &target, None).await? {
                Some(why) => Err(refused(why)),
                None => Ok(target),
            }
        })
    })
    .await
    .map_err(|error| format!("profile {profile_id} cannot be regenerated: {error}"))
}

async fn saved_in(conn: &TrackedConnection, model: &str, id: &str) -> DbResult<Target> {
    let mut rows = conn
        .query(
            "SELECT body_json, updated_at FROM inference_profiles WHERE id = ?1",
            (id,),
        )
        .await?;
    let (body, updated_at) = rows
        .next()
        .await?
        .map(|row| Ok::<_, DbError>((row.text(0)?, row.i64(1)?)))
        .transpose()?
        .ok_or_else(|| refused(format!("profile {id} is not in the inventory")))?;
    drop(rows);
    let profile: InferenceProfile = serde_json::from_str(&body)
        .map_err(|error| refused(format!("profile {id} does not parse: {error}")))?;
    let mut rows = conn
        .query(
            "SELECT generation_id, revision, inventory_revision
               FROM inference_generated_profiles WHERE profile_id = ?1",
            (id,),
        )
        .await?;
    let (prior_generation, prior_revision, inventory_revision) = rows
        .next()
        .await?
        .map(|row| Ok::<_, DbError>((row.text(0)?, row.i64(1)?, row.i64(2)?)))
        .transpose()?
        .ok_or_else(|| refused(format!("no generation owns profile {id}")))?;
    Ok(Target {
        profile_id: id.to_string(),
        model: model.to_string(),
        prior_generation,
        prior_revision,
        inventory_revision,
        profile_digest: digest(&profile),
        surface_digest: surface_of(&profile),
        body,
        updated_at,
        captured_at: now_ms(),
    })
}

async fn holds_in(
    conn: &TrackedConnection,
    target: &Target,
    holder: Option<&str>,
) -> DbResult<Option<String>> {
    let id = target.profile_id.as_str();
    let holder = holder.unwrap_or("");
    let mut rows = conn
        .query(
            "SELECT body_json, updated_at FROM inference_profiles WHERE id = ?1",
            (id,),
        )
        .await?;
    let saved = rows
        .next()
        .await?
        .map(|row| Ok::<_, DbError>((row.text(0)?, row.i64(1)?)))
        .transpose()?;
    drop(rows);
    match saved {
        None => return Ok(Some(format!("profile {id} is no longer in the inventory"))),
        Some((body, updated_at)) if body != target.body || updated_at != target.updated_at => {
            return Ok(Some(format!(
                "profile {id} was saved again after it was captured for regeneration"
            )));
        }
        Some(_) => {}
    }
    let mut rows = conn
        .query(
            "SELECT generation_id, revision, inventory_revision, promoted_verification_id
               FROM inference_generated_profiles WHERE profile_id = ?1",
            (id,),
        )
        .await?;
    let owned = rows
        .next()
        .await?
        .map(|row| Ok::<_, DbError>((row.text(0)?, row.i64(1)?, row.i64(2)?, row.opt_text(3)?)))
        .transpose()?;
    drop(rows);
    let Some((generation, revision, inventory_revision, promoted)) = owned else {
        return Ok(Some(format!("no generation owns profile {id}")));
    };
    if (generation.as_str(), revision, inventory_revision)
        != (
            target.prior_generation.as_str(),
            target.prior_revision,
            target.inventory_revision,
        )
    {
        return Ok(Some(format!(
            "profile {id} was written again after it was captured for regeneration"
        )));
    }
    if let Some(verification) = promoted {
        return Ok(Some(format!(
            "profile {id} was promoted by verification {verification} and needs no regeneration"
        )));
    }
    let mut rows = conn
        .query(
            &format!(
                "SELECT {} FROM inference_generations WHERE id = ?1",
                cairn_core::internal::orchestrator::inference_records::GENERATION_COLUMNS
            ),
            (target.prior_generation.as_str(),),
        )
        .await?;
    let owner = rows
        .next()
        .await?
        .map(|row| cairn_core::internal::orchestrator::inference_records::generation_of(&row))
        .transpose()?;
    drop(rows);
    let Some(owner) = owner else {
        return Ok(Some(format!(
            "generation {} that owns profile {id} is not recorded",
            target.prior_generation
        )));
    };
    let saved: InferenceProfile = serde_json::from_str(&target.body)
        .map_err(|error| refused(format!("profile {id} does not parse: {error}")))?;
    if let Some(why) = owner_refusal(&owner, &saved.origin, &target.model, id) {
        return Ok(Some(why));
    }
    if saved.model.name != target.model {
        return Ok(Some(format!(
            "profile {id} serves {}, not {}",
            saved.model.name, target.model
        )));
    }
    let mut rows = conn
        .query(
            "SELECT id, state, cleanup_pending FROM inference_generations
              WHERE (id = ?1 OR draft_profile = ?2) AND id != ?3
                AND (state IN (?4, ?5) OR cleanup_pending = 1)
              LIMIT 1",
            params![
                target.prior_generation.as_str(),
                id,
                holder,
                RUNNING,
                STARTING
            ],
        )
        .await?;
    let working = rows
        .next()
        .await?
        .map(|row| Ok::<_, DbError>((row.text(0)?, row.text(1)?, row.i64(2)? != 0)))
        .transpose()?;
    drop(rows);
    if let Some((generation, state, pending)) = working {
        return Ok(Some(if state == RUNNING || state == STARTING {
            format!("generation {generation} is still working on profile {id}")
        } else {
            debug_assert!(pending);
            format!("generation {generation}'s cleanup of profile {id} is still pending")
        }));
    }
    let mut rows = conn
        .query(
            "SELECT id FROM inference_verifications
              WHERE profile_id = ?1 AND outcome = 'running' LIMIT 1",
            (id,),
        )
        .await?;
    let running = rows.next().await?.map(|row| row.text(0)).transpose()?;
    drop(rows);
    if let Some(verification) = running {
        return Ok(Some(format!(
            "verification {verification} of profile {id} is still running"
        )));
    }
    let mut rows = conn
        .query(
            "SELECT r.generation_id FROM inference_generation_replacements r
               JOIN inference_generations g ON g.id = r.generation_id
              WHERE r.profile_id = ?1 AND r.generation_id != ?2 AND g.state IN (?3, ?4)
              LIMIT 1",
            params![id, holder, RUNNING, STARTING],
        )
        .await?;
    let rival = rows.next().await?.map(|row| row.text(0)).transpose()?;
    Ok(rival
        .map(|generation| format!("generation {generation} is already regenerating profile {id}")))
}

async fn load_in(conn: &TrackedConnection, generation_id: &str) -> DbResult<Option<Target>> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT {COLUMNS} FROM inference_generation_replacements WHERE generation_id = ?1"
            ),
            (generation_id,),
        )
        .await?;
    rows.next().await?.map(|row| target_of(&row)).transpose()
}

pub async fn record_in(
    conn: &TrackedConnection,
    generation_id: &str,
    target: &Target,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT state, mode, model FROM inference_generations WHERE id = ?1",
            (generation_id,),
        )
        .await?;
    let generation = rows
        .next()
        .await?
        .map(|row| Ok::<_, DbError>((row.text(0)?, row.text(1)?, row.text(2)?)))
        .transpose()?;
    drop(rows);
    let Some((state, mode, model)) = generation else {
        return Err(refused(format!(
            "generation {generation_id} is not recorded"
        )));
    };
    if (state != RUNNING && state != STARTING) || mode != AGENT_MODE {
        return Err(refused(format!(
            "generation {generation_id} is {state}, not an agent generation starting"
        )));
    }
    if model != target.model {
        return Err(refusal_of_model(generation_id, &model, target));
    }
    if load_in(conn, generation_id).await?.is_some() {
        return Err(refused(format!(
            "generation {generation_id} already captured the profile it regenerates; a capture is never taken again"
        )));
    }
    if let Some(why) = holds_in(conn, target, Some(generation_id)).await? {
        return Err(refused(why));
    }
    conn.execute(
        &format!(
            "INSERT INTO inference_generation_replacements (generation_id, {COLUMNS})
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)"
        ),
        params![
            generation_id,
            target.profile_id.as_str(),
            target.model.as_str(),
            target.prior_generation.as_str(),
            target.prior_revision,
            target.inventory_revision,
            target.profile_digest.as_str(),
            target.surface_digest.as_str(),
            target.body.as_str(),
            target.updated_at,
            target.captured_at
        ],
    )
    .await?;
    Ok(())
}

fn refusal_of_model(generation_id: &str, model: &str, target: &Target) -> DbError {
    refused(format!(
        "generation {generation_id} is for {model}; profile {} serves {}",
        target.profile_id, target.model
    ))
}

pub async fn load(db: &LocalDb, generation_id: &str) -> Result<Option<Target>, String> {
    let generation_id = generation_id.to_string();
    db.read(move |conn| {
        let generation_id = generation_id.clone();
        Box::pin(async move { load_in(conn, &generation_id).await })
    })
    .await
    .map_err(|error| format!("read inference_generation_replacements: {error}"))
}

pub async fn validate_in(
    conn: &TrackedConnection,
    generation_id: &str,
    profile_id: &str,
) -> DbResult<bool> {
    let Some(target) = load_in(conn, generation_id).await? else {
        return Ok(false);
    };
    let id = target.profile_id.as_str();
    if id != profile_id {
        return Err(refused(format!(
            "generation {generation_id} regenerates profile {id}; its draft keeps that id, not {profile_id}"
        )));
    }
    let mut rows = conn
        .query(
            "SELECT state, draft_profile FROM inference_generations WHERE id = ?1",
            (generation_id,),
        )
        .await?;
    let generation = rows
        .next()
        .await?
        .map(|row| Ok::<_, DbError>((row.text(0)?, row.opt_text(1)?)))
        .transpose()?;
    drop(rows);
    let Some((state, draft)) = generation.filter(|(state, _)| state == RUNNING) else {
        return Err(refused(format!(
            "generation {generation_id} is not running"
        )));
    };
    debug_assert_eq!(state, RUNNING);
    match draft {
        None => match holds_in(conn, &target, Some(generation_id)).await? {
            None => Ok(true),
            Some(why) => Err(refused(format!(
                "{why}, so this generation no longer replaces it; the operator regenerates it again from its saved state"
            ))),
        },
        Some(draft) if draft != id => Err(refused(format!(
            "generation {generation_id} regenerates profile {id}, and its draft is {draft}"
        ))),
        Some(_) => {
            let mut rows = conn
                .query(
                    "SELECT generation_id FROM inference_generated_profiles WHERE profile_id = ?1",
                    (id,),
                )
                .await?;
            let owner = rows.next().await?.map(|row| row.text(0)).transpose()?;
            if owner.as_deref() == Some(generation_id) {
                Ok(false)
            } else {
                Err(refused(format!(
                    "profile {id} no longer belongs to generation {generation_id}"
                )))
            }
        }
    }
}
