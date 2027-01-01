pub mod channel;
pub mod custody;
pub mod relay_keys;
pub mod seal;

use std::sync::OnceLock;

use cairn_core_base::ingress::{active_endpoints, upsert_endpoint, EndpointRecord};
use cairn_core_base::storage::LocalDb;

pub fn relay_url() -> String {
    cairn_core_base::api::ApiConfig::default().relay_url()
}

pub async fn relay_client() -> Result<&'static reqwest::Client, String> {
    static CLIENT: OnceLock<Result<reqwest::Client, String>> = OnceLock::new();
    if CLIENT.get().is_none() {
        cairn_tls::ready().await;
    }
    CLIENT
        .get_or_init(|| {
            cairn_tls::client_builder()
                .build()
                .map_err(|error| format!("could not build the relay client: {error}"))
        })
        .as_ref()
        .map_err(Clone::clone)
}

pub async fn retire_endpoints_off_channel(
    db: &LocalDb,
    channel_id: &str,
) -> Result<Vec<EndpointRecord>, String> {
    let now = chrono::Utc::now().timestamp_millis();
    let mut orphaned = Vec::new();
    for endpoint in active_endpoints(db).await? {
        if endpoint.channel_id == channel_id {
            continue;
        }
        let derived = endpoint.is_github_app();
        let retired = EndpointRecord {
            status: "revoked".into(),
            revoked_at: Some(now),
            orphaned_at: (!derived).then_some(now),
            ..endpoint
        };
        upsert_endpoint(db, &retired).await?;
        if retired.provider != "first-party" {
            if let Err(error) = custody::forget(&retired.id) {
                log::warn!(
                    "retired endpoint {} but could not delete its stored secret: {error}",
                    retired.id
                );
            }
        }
        if !derived {
            orphaned.push(retired);
        }
    }
    Ok(orphaned)
}
