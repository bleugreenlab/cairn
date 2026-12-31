use cairn_core::internal::orchestrator::inference_records::{
    backfill_rows, list_generations, Gate,
};

use cairn_db::turso::params;

use cairn_core::internal::orchestrator::inference::{load_inventory, INVENTORY};
use cairn_core_base::storage::LocalDb;

pub async fn settle(db: &LocalDb, verification: &str) -> Result<Option<String>, String> {
    let _held = INVENTORY.lock().await;
    let inventory = load_inventory(db).await?;
    let gate = Gate::load(db).await?;
    let Some(owned) = gate.promotion(&inventory, verification).cloned() else {
        return Ok(None);
    };
    let verification = verification.to_string();
    let promoted = db
        .write(move |conn| {
            let (owned, verification) = (owned.clone(), verification.clone());
            Box::pin(async move {
                let changed = conn
                    .execute(
                        "UPDATE inference_generated_profiles SET promoted_verification_id = ?1
                          WHERE profile_id = ?2 AND generation_id = ?3 AND revision = ?4
                            AND profile_digest = ?5 AND surface_digest = ?6 AND active = 1
                            AND promoted_verification_id IS NULL",
                        params![
                            verification,
                            owned.profile.as_str(),
                            owned.generation.as_str(),
                            owned.revision,
                            owned.profile_digest.as_str(),
                            owned.surface_digest.as_str()
                        ],
                    )
                    .await?;
                Ok((changed > 0).then_some(owned.profile))
            })
        })
        .await
        .map_err(|error| format!("write inference_generated_profiles: {error}"))?;
    if let Some(profile) = &promoted {
        log::info!("inference: verification promoted generated profile {profile}");
    }
    Ok(promoted)
}

pub async fn settled(db: &LocalDb, verification: &str) {
    super::verification_settled(db, verification).await;
}

pub async fn reconcile(db: &LocalDb) -> Result<(), String> {
    {
        let _held = INVENTORY.lock().await;
        let inventory = load_inventory(db).await?;
        let gate = Gate::load(db).await?;
        let rows = backfill_rows(&gate, &inventory);
        if !rows.is_empty() {
            let count = rows.len();
            db.write(move |conn| {
                let rows = rows.clone();
                Box::pin(async move {
                    for row in rows {
                        conn.execute(
                            "INSERT INTO inference_generated_profiles
                               (profile_id, generation_id, revision, profile_digest, surface_digest,
                                promoted_verification_id, active)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                             ON CONFLICT(profile_id) DO NOTHING",
                            params![
                                row.profile,
                                row.generation,
                                row.revision,
                                row.profile_digest,
                                row.surface_digest,
                                row.promoted,
                                i64::from(row.active)
                            ],
                        )
                        .await?;
                    }
                    Ok(())
                })
            })
            .await
            .map_err(|error| format!("write inference_generated_profiles: {error}"))?;
            log::info!("inference: recorded ownership of {count} generated profile(s)");
        }
    }
    let claimed: Vec<String> = list_generations(db)
        .await?
        .into_iter()
        .filter_map(|generation| generation.verification_id)
        .collect();
    for verification in claimed {
        settle(db, &verification).await?;
    }
    Ok(())
}
