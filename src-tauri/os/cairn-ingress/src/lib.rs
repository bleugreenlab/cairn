pub mod consume;
pub mod endpoints;
pub mod github;
pub mod linear;
pub mod sync;
pub mod ws;

use cairn_core::ingress::custody;
use cairn_core_base::ingress::{get_endpoint, EndpointRecord};
use cairn_core_base::storage::LocalDb;

pub async fn delete_orphaned_endpoint(
    db: &LocalDb,
    id: &str,
) -> Result<Option<EndpointRecord>, String> {
    let Some(endpoint) = get_endpoint(db, id)
        .await?
        .filter(|endpoint| endpoint.orphaned_at.is_some())
    else {
        return Ok(None);
    };
    db.execute(
        "DELETE FROM ingress_endpoints WHERE id = ?1 AND orphaned_at IS NOT NULL",
        (id.to_string(),),
    )
    .await
    .map_err(|error| error.to_string())?;
    if endpoint.provider != "first-party" {
        if let Err(error) = custody::forget(&endpoint.id) {
            log::warn!(
                "deleted orphaned endpoint {} but could not delete its stored secret: {error}",
                endpoint.id
            );
        }
    }
    Ok(Some(endpoint))
}

#[cfg(test)]
ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn install_test_identity() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
    }
}
