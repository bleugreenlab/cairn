use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_inference::{DeploymentId, Inventory};

pub const MODELS: &str = "inference_models";

#[doc(hidden)]
pub const PROFILES: &str = "inference_profiles";

#[doc(hidden)]
pub const DEPLOYMENTS: &str = "inference_deployments";

#[doc(hidden)]
pub const MACHINES: &str = "inference_machines";

#[doc(hidden)]
pub static INVENTORY: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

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

pub async fn deployments_created(db: &LocalDb) -> Result<Vec<DeploymentId>, String> {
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
