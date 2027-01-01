use std::time::Duration;

use base64::Engine;
use rand::RngCore;

use crate::endpoints;
use cairn_core::github::credentials::{self, AppSecret};
use cairn_core::ingress::{channel, custody};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::ingress::EndpointRecord;
use cairn_core_base::services::HttpClient;

const RATE_PER_MIN: i64 = 600;
const MAX_BODY_BYTES: i64 = 1 << 20;
const REFRESH_TIMEOUT: Duration = Duration::from_secs(10);

const MIN_RETRY: Duration = Duration::from_secs(60);
const MAX_RETRY: Duration = Duration::from_secs(60 * 60);
const RECHECK: Duration = Duration::from_secs(60 * 60);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ensured {
    NoApp,
    ChannelRejected,
    Pointed {
        endpoint_id: String,
        repointed: bool,
    },
}

pub fn endpoint_name(app_id: i64) -> String {
    format!("github-app-{app_id}")
}

fn generate_secret() -> String {
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

async fn app_endpoints(orch: &Orchestrator) -> Result<Vec<EndpointRecord>, String> {
    Ok(cairn_core_base::ingress::active_endpoints(&orch.db.local)
        .await?
        .into_iter()
        .filter(EndpointRecord::is_github_app)
        .collect())
}

async fn current_endpoint(
    orch: &Orchestrator,
    channel_id: Option<&str>,
    name: &str,
) -> Result<Option<EndpointRecord>, String> {
    let Some(channel_id) = channel_id else {
        return Ok(None);
    };
    Ok(app_endpoints(orch)
        .await?
        .into_iter()
        .find(|endpoint| endpoint.channel_id == channel_id && endpoint.name == name))
}

async fn current_channel_id(orch: &Orchestrator) -> Result<Option<String>, String> {
    Ok(channel::get_relay_channel(&orch.db.local).await?.channel_id)
}

fn is_name_conflict(error: &str) -> bool {
    error.contains("(409 Conflict)")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Repoint {
    Public,
    Never,
}

impl Repoint {
    // WHY: A local API can advertise production URLs, so repointing depends on the relay itself.
    pub fn for_relay(relay_url: &str) -> Self {
        if relay_url.starts_with("https://") {
            Self::Public
        } else {
            Self::Never
        }
    }
}

pub async fn ensure(
    orch: &Orchestrator,
    http: &dyn HttpClient,
    relay_url: &str,
    repoint: Repoint,
) -> Result<Ensured, String> {
    let _serialized = orch.relay.github_app_lock().lock().await;
    let creds = credentials::get_github_credentials(&orch.db.local).await?;
    let Some(app_id) = creds.app_id else {
        return Ok(Ensured::NoApp);
    };
    let relay_channel = channel::get_relay_channel(&orch.db.local).await?;
    if relay_channel.health_state.as_deref() == Some("unauthorized") {
        log::warn!(
            "Not minting the GitHub App's endpoint: the relay rejects this install's channel"
        );
        return Ok(Ensured::ChannelRejected);
    }

    let (secret, secret_replaced) = match credentials::read_app_secret(app_id, AppSecret::Webhook)?
    {
        Some(secret) => (secret.to_string(), false),
        // WHY: Cairn makes this secret and sets it on both sides, so nobody has anything to
        // enter. The App's key is read first, because without it only one side could be set.
        None => {
            cairn_core::security::broker::github::app_authority(&orch.db.local).await?;
            log::warn!(
                "The GitHub App's webhook secret cannot be read from the secret store; replacing it"
            );
            (generate_secret(), true)
        }
    };

    let name = endpoint_name(app_id);
    if relay_channel.channel_id.is_some() {
        if let Err(error) = endpoints::refresh(orch, relay_url, REFRESH_TIMEOUT).await {
            log::debug!("could not refresh endpoints before ensuring the App's: {error}");
        }
    }
    let found = current_endpoint(orch, relay_channel.channel_id.as_deref(), &name).await?;
    let (endpoint, changed) = match found {
        Some(endpoint) if secret_replaced => (
            endpoints::rotate(orch, relay_url, &endpoint, Some(&secret)).await?,
            true,
        ),
        Some(endpoint) => (endpoint, false),
        None => {
            let spec = endpoints::MintSpec {
                project: None,
                name: &name,
                provider: "github",
                rate_per_min: Some(RATE_PER_MIN),
                max_body_bytes: Some(MAX_BODY_BYTES),
                provider_secret: Some(&secret),
                ..endpoints::MintSpec::default()
            };
            match endpoints::mint(orch, relay_url, spec).await {
                Ok(endpoint) => (endpoint, true),
                Err(error) if is_name_conflict(&error) => {
                    endpoints::refresh(orch, relay_url, REFRESH_TIMEOUT).await?;
                    let channel_id = current_channel_id(orch).await?;
                    let adopted = current_endpoint(orch, channel_id.as_deref(), &name)
                        .await?
                        .ok_or(error)?;
                    (
                        endpoints::rotate(orch, relay_url, &adopted, Some(&secret)).await?,
                        true,
                    )
                }
                Err(error) => return Err(error),
            }
        }
    };
    if secret_replaced {
        // WHY: Persist only after rotation, or a retry could give GitHub a secret the endpoint cannot verify.
        credentials::store_app_secret(app_id, AppSecret::Webhook, &secret)?;
    }
    custody::hold_provider_secret(&endpoint.id, &secret);

    for stale in app_endpoints(orch)
        .await?
        .into_iter()
        .filter(|stale| stale.id != endpoint.id)
    {
        if let Err(error) = endpoints::revoke(orch, relay_url, &stale).await {
            log::warn!(
                "could not revoke the stale GitHub App endpoint {}: {error}",
                stale.id
            );
        }
    }

    let url = endpoint
        .url
        .clone()
        .ok_or("the relay returned the App's endpoint without a URL")?;
    let pointed = |repointed| Ensured::Pointed {
        endpoint_id: endpoint.id.clone(),
        repointed,
    };
    if repoint == Repoint::Never || !url.starts_with("https://") {
        log::info!(
            "Not pointing the GitHub App's webhook at {url}: the relay {relay_url} is not a public https api, or the endpoint is not https"
        );
        return Ok(pointed(false));
    }
    let app = cairn_core::security::broker::github::app_authority(&orch.db.local).await?;
    if !changed {
        let current = cairn_core::github::api::get_app_webhook_config(http, &app).await?;
        if current.url.as_deref() == Some(url.as_str()) {
            return Ok(pointed(false));
        }
    }
    cairn_core::github::api::update_app_webhook_url(http, &app, &url, Some(&secret)).await?;
    log::info!(
        "Pointed the GitHub App's webhook at its endpoint {}",
        endpoint.id
    );
    Ok(pointed(true))
}

pub async fn maintain(orch: Orchestrator, relay_url: String) {
    let mut retry = MIN_RETRY;
    loop {
        let repoint = Repoint::for_relay(&relay_url);
        let wait = match ensure(&orch, orch.services.http.as_ref(), &relay_url, repoint).await {
            Ok(outcome) => {
                log::debug!("GitHub App endpoint: {outcome:?}");
                retry = MIN_RETRY;
                RECHECK
            }
            Err(error) => {
                let wait = retry;
                retry = (retry * 2).min(MAX_RETRY);
                log::warn!(
                    "Could not point the GitHub App's webhook at its endpoint: {error}; retrying in {} seconds",
                    wait.as_secs()
                );
                wait
            }
        };
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = orch.relay.github_app_changed() => retry = MIN_RETRY,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::services::{testing::MockHttpClient, HttpMethod, HttpResponse};
    use serde_json::{json, Value};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    const TEST_KEY: &str = include_str!("../../../cairn-core/tests/fixtures/test_rsa_key.pem");
    const SECRET: &str = "5f0c7e2a9b1d4c6e8f0a2b4c6d8e0f1a3b5c7d9e";
    const OTHER_SECRET: &str = "c4b2a0918f7e6d5c4b3a29180f7e6d5c4b3a2918";

    // WHY: The custody registry is process-wide and webhook tests run in parallel.
    static NEXT_ID: AtomicUsize = AtomicUsize::new(1);

    #[derive(Default)]
    struct Relay {
        endpoints: Vec<Value>,
        calls: Vec<(String, String, Value)>,
        plain_http: bool,
        failing_lists: usize,
        failing_rotates: usize,
    }

    type Shared = Arc<Mutex<Relay>>;

    fn wire_endpoint(id: &str, channel: &str, name: &str, scheme: &str) -> Value {
        json!({
            "id": id,
            "channel": channel,
            "name": name,
            "provider": "github",
            "topic": null,
            "project_ref": null,
            "granted_at": "2026-11-02T00:00:00.000Z",
            "status": "active",
            "url": format!("{scheme}://api.cairn.test/e/{id}"),
            "rejected_count": 0,
        })
    }

    async fn relay_server(state: Shared) -> String {
        use axum::{
            body::Bytes,
            http::{Method, StatusCode, Uri},
            response::IntoResponse,
            Json, Router,
        };
        let app = Router::new().fallback(move |method: Method, uri: Uri, body: Bytes| {
            let state = state.clone();
            async move {
                let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                let path = uri.path().to_string();
                let mut relay = state.lock().unwrap();
                relay
                    .calls
                    .push((method.to_string(), path.clone(), body.clone()));
                let parts: Vec<&str> = path.trim_start_matches("/relay/").split('/').collect();
                let not_found =
                    || (StatusCode::NOT_FOUND, Json(json!({"error": "not found"}))).into_response();
                match (method.as_str(), parts.as_slice()) {
                    ("POST", ["channels"]) => {
                        Json(json!({"channel_id": "ch-2", "secret": "channel-secret-2"}))
                            .into_response()
                    }
                    ("GET", ["channels", channel, "endpoints"]) => {
                        if relay.failing_lists > 0 {
                            relay.failing_lists -= 1;
                            return (
                                StatusCode::INTERNAL_SERVER_ERROR,
                                Json(json!({"error": "down"})),
                            )
                                .into_response();
                        }
                        let endpoints: Vec<Value> = relay
                            .endpoints
                            .iter()
                            .filter(|endpoint| endpoint["channel"] == *channel)
                            .cloned()
                            .collect();
                        Json(json!({ "endpoints": endpoints })).into_response()
                    }
                    ("POST", ["channels", channel, "endpoints"]) => {
                        let name = body["name"].as_str().unwrap_or_default().to_string();
                        if relay.endpoints.iter().any(|endpoint| {
                            endpoint["channel"] == *channel
                                && endpoint["name"] == name.as_str()
                                && endpoint["status"] == "active"
                        }) {
                            return (
                                StatusCode::CONFLICT,
                                Json(json!({"error": format!("an active endpoint named {name} already exists here")})),
                            )
                                .into_response();
                        }
                        let id = format!("src_app{}", NEXT_ID.fetch_add(1, Ordering::Relaxed));
                        let scheme = if relay.plain_http { "http" } else { "https" };
                        let endpoint = wire_endpoint(&id, channel, &name, scheme);
                        relay.endpoints.push(endpoint.clone());
                        (StatusCode::CREATED, Json(json!({ "endpoint": endpoint }))).into_response()
                    }
                    ("POST", ["channels", channel, "endpoints", id, "rotate"]) => {
                        if relay.failing_rotates > 0 {
                            relay.failing_rotates -= 1;
                            return (
                                StatusCode::BAD_GATEWAY,
                                Json(json!({"error": "upstream down"})),
                            )
                                .into_response();
                        }
                        match relay.endpoints.iter().find(|endpoint| {
                            endpoint["channel"] == *channel && endpoint["id"] == *id
                        }) {
                            Some(endpoint) => Json(json!({ "endpoint": endpoint })).into_response(),
                            None => not_found(),
                        }
                    }
                    ("DELETE", ["channels", channel, "endpoints", id]) => {
                        match relay.endpoints.iter_mut().find(|endpoint| {
                            endpoint["channel"] == *channel && endpoint["id"] == *id
                        }) {
                            Some(endpoint) => {
                                endpoint["status"] = json!("revoked");
                                Json(json!({ "endpoint": endpoint })).into_response()
                            }
                            None => not_found(),
                        }
                    }
                    _ => not_found(),
                }
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/relay", listener.local_addr().unwrap());
        cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
        url
    }

    async fn connect_app(
        db: &cairn_core_base::storage::LocalDb,
        app_id: i64,
        secret: Option<&str>,
    ) {
        cairn_core::security::secret_store::open_for_test();
        credentials::store_app_secret(app_id, AppSecret::PrivateKey, TEST_KEY).unwrap();
        match secret {
            Some(secret) => {
                credentials::store_app_secret(app_id, AppSecret::Webhook, secret).unwrap()
            }
            None => credentials::testing::forget(app_id, AppSecret::Webhook),
        }
        credentials::update_github_credentials(db, |creds| {
            creds.app_id = Some(app_id);
            creds.app_slug = Some("cairn-app".into());
        })
        .await
        .unwrap();
    }

    struct World {
        orch: Orchestrator,
        db: Arc<cairn_core_base::storage::LocalDb>,
        relay: Shared,
        relay_url: String,
    }

    impl World {
        async fn new(temp: &std::path::Path) -> Self {
            let world = Self::bare(temp).await;
            connect_app(&world.db, 1, Some(SECRET)).await;
            crate::endpoints::testing::connect_channel(&world.orch).await;
            world
        }

        async fn bare(temp: &std::path::Path) -> Self {
            let (orch, db) = cairn_core::routes::fixture::orchestrator(temp, &[]).await;
            let relay = Shared::default();
            let relay_url = relay_server(relay.clone()).await;
            Self {
                orch,
                db,
                relay,
                relay_url,
            }
        }

        async fn ensure(&self, github: &MockHttpClient) -> Result<Ensured, String> {
            ensure(&self.orch, github, &self.relay_url, Repoint::Public).await
        }

        fn calls(&self) -> Vec<(String, String)> {
            self.relay
                .lock()
                .unwrap()
                .calls
                .iter()
                .map(|(method, path, _)| (method.clone(), path.clone()))
                .collect()
        }

        fn bodies(&self, method: &str, path: &str) -> Vec<Value> {
            self.relay
                .lock()
                .unwrap()
                .calls
                .iter()
                .filter(|call| call.0 == method && call.1 == path)
                .map(|call| call.2.clone())
                .collect()
        }

        async fn endpoint(&self, id: &str) -> EndpointRecord {
            cairn_core_base::ingress::get_endpoint(&self.db, id)
                .await
                .unwrap()
                .unwrap()
        }
    }

    fn github(url: &str) -> MockHttpClient {
        MockHttpClient::new().respond_to("/app/hook/config", hook(200, json!({ "url": url })))
    }

    fn hook(status: u16, body: Value) -> HttpResponse {
        HttpResponse::new(status, body.to_string().into_bytes())
    }

    fn hook_calls(github: &MockHttpClient) -> Vec<(HttpMethod, Option<Value>)> {
        github
            .requests()
            .into_iter()
            .filter(|request| request.url.ends_with("/app/hook/config"))
            .map(|request| (request.method, request.body))
            .collect()
    }

    fn patch(url: &str, secret: &str) -> (HttpMethod, Option<Value>) {
        (
            HttpMethod::Patch,
            Some(json!({"url": url, "content_type": "json", "secret": secret})),
        )
    }

    fn pointed(outcome: &Ensured) -> (String, bool) {
        match outcome {
            Ensured::Pointed {
                endpoint_id,
                repointed,
            } => (endpoint_id.clone(), *repointed),
            other => panic!("expected the App to be pointed, got {other:?}"),
        }
    }

    const MINTS: &str = "/relay/channels/ch-1/endpoints";

    #[tokio::test]
    async fn the_first_ensure_mints_once_and_points_the_app_with_its_url_and_secret() {
        cairn_core::security::secret_store::open_for_test();
        let temp = tempfile::tempdir().unwrap();
        let world = World::new(temp.path()).await;
        let github = github("https://api.cairn.test/relay/hook/ch-1");

        let (id, repointed) = pointed(&world.ensure(&github).await.unwrap());

        assert!(repointed);
        assert_eq!(
            world.bodies("POST", MINTS),
            vec![json!({
                "name": "github-app-1",
                "provider": "github",
                "rate_per_min": 600,
                "max_body_bytes": 1048576,
                "secret": SECRET,
            })]
        );
        let url = format!("https://api.cairn.test/e/{id}");
        assert_eq!(hook_calls(&github), vec![patch(&url, SECRET)]);
        let endpoint = world.endpoint(&id).await;
        assert!(endpoint.is_github_app());
        assert_eq!(endpoint.channel_id, "ch-1");
        assert!(custody::is_registered(&id));
        assert!(
            !custody::held(&id).unwrap(),
            "there is no Copy for the App's secret"
        );
    }

    #[tokio::test]
    async fn a_second_ensure_mints_nothing_and_leaves_a_matching_webhook_alone() {
        let temp = tempfile::tempdir().unwrap();
        let world = World::new(temp.path()).await;
        let (id, _) = pointed(&world.ensure(&github("https://old.test")).await.unwrap());

        let github = github(&format!("https://api.cairn.test/e/{id}"));
        assert_eq!(pointed(&world.ensure(&github).await.unwrap()), (id, false));

        assert_eq!(world.bodies("POST", MINTS).len(), 1);
        assert_eq!(hook_calls(&github), vec![(HttpMethod::Get, None)]);
    }

    #[tokio::test]
    async fn a_mint_that_conflicts_adopts_the_live_endpoint() {
        let temp = tempfile::tempdir().unwrap();
        let world = World::new(temp.path()).await;
        {
            let mut relay = world.relay.lock().unwrap();
            relay.endpoints.push(wire_endpoint(
                "src_adopted",
                "ch-1",
                "github-app-1",
                "https",
            ));
            relay.failing_lists = 1;
        }
        let github = github("https://old.test");

        let (id, repointed) = pointed(&world.ensure(&github).await.unwrap());

        assert_eq!(id, "src_adopted");
        assert!(repointed);
        assert_eq!(world.relay.lock().unwrap().endpoints.len(), 1);
        assert_eq!(
            world.bodies("POST", "/relay/channels/ch-1/endpoints/src_adopted/rotate"),
            vec![json!({ "secret": SECRET })]
        );
        assert_eq!(
            hook_calls(&github),
            vec![patch("https://api.cairn.test/e/src_adopted", SECRET)]
        );
    }

    #[tokio::test]
    async fn a_missing_secret_is_generated_persisted_rotated_and_sent() {
        let temp = tempfile::tempdir().unwrap();
        let world = World::new(temp.path()).await;
        let (id, _) = pointed(&world.ensure(&github("https://old.test")).await.unwrap());
        credentials::testing::forget(1, AppSecret::Webhook);
        let url = format!("https://api.cairn.test/e/{id}");
        let github = github(&url);

        assert_eq!(
            pointed(&world.ensure(&github).await.unwrap()),
            (id.clone(), true)
        );

        let replaced =
            credentials::testing::read(1, AppSecret::Webhook).expect("a new secret is persisted");
        assert_ne!(replaced, SECRET);
        assert_eq!(replaced.len(), 43, "32 random bytes, base64url");
        assert_eq!(
            world.bodies("POST", &format!("{MINTS}/{id}/rotate")),
            vec![json!({ "secret": replaced })]
        );
        assert_eq!(world.bodies("POST", MINTS).len(), 1);
        assert_eq!(hook_calls(&github), vec![patch(&url, &replaced)]);
    }

    #[tokio::test]
    async fn a_failed_rotation_never_leads_to_a_patch_with_a_secret_the_endpoint_lacks() {
        let temp = tempfile::tempdir().unwrap();
        let world = World::new(temp.path()).await;
        let (id, _) = pointed(&world.ensure(&github("https://old.test")).await.unwrap());
        credentials::testing::forget(1, AppSecret::Webhook);
        world.relay.lock().unwrap().failing_rotates = 1;
        let github = github("https://api.cairn.test/relay/hook/ch-1");

        assert!(world.ensure(&github).await.is_err());
        assert_eq!(
            credentials::testing::read(1, AppSecret::Webhook),
            None,
            "a secret the endpoint never got is not persisted"
        );
        assert!(hook_calls(&github).is_empty());

        let (again, repointed) = pointed(&world.ensure(&github).await.unwrap());
        assert_eq!((again.as_str(), repointed), (id.as_str(), true));

        let rotations = world.bodies("POST", &format!("{MINTS}/{id}/rotate"));
        let carried = rotations.last().unwrap()["secret"].clone();
        let persisted = credentials::testing::read(1, AppSecret::Webhook).unwrap();
        assert_eq!(carried, json!(persisted));
        for (method, body) in hook_calls(&github) {
            if method == HttpMethod::Patch {
                assert_eq!(body.unwrap()["secret"], carried);
            }
        }
    }

    #[tokio::test]
    async fn an_unreadable_app_key_leaves_an_unreadable_webhook_secret_alone() {
        let temp = tempfile::tempdir().unwrap();
        let world = World::new(temp.path()).await;
        pointed(&world.ensure(&github("https://old.test")).await.unwrap());
        let calls = world.calls().len();
        credentials::testing::forget(1, AppSecret::Webhook);
        credentials::testing::forget(1, AppSecret::PrivateKey);
        let github = github("https://old.test");

        let error = world.ensure(&github).await.unwrap_err();

        assert!(error.contains("reconnect GitHub"), "{error}");
        assert_eq!(world.calls().len(), calls, "{:?}", world.calls());
        assert!(github.requests().is_empty());
        assert_eq!(credentials::testing::read(1, AppSecret::Webhook), None);
    }

    #[tokio::test]
    async fn a_store_that_cannot_answer_changes_nothing_at_the_relay_or_github() {
        let temp = tempfile::tempdir().unwrap();
        let world = World::new(temp.path()).await;
        pointed(&world.ensure(&github("https://old.test")).await.unwrap());
        let calls = world.calls().len();
        let row = channel::get_relay_channel(&world.db).await.unwrap();
        let github = github("https://old.test");
        let broken = cairn_core::security::secret_store::break_for_test();

        world.ensure(&github).await.unwrap_err();
        channel::ensure(&world.db, &world.orch.relay, &world.relay_url)
            .await
            .unwrap_err();
        crate::sync::sync_once(&world.orch, &world.relay_url)
            .await
            .unwrap_err();
        assert!(credentials::get_github_credentials(&world.db)
            .await
            .unwrap()
            .app_authorized());
        drop(broken);

        assert_eq!(world.calls().len(), calls, "{:?}", world.calls());
        assert!(github.requests().is_empty());
        assert_eq!(channel::get_relay_channel(&world.db).await.unwrap(), row);
        assert!(world.orch.relay.claim_sealing_registration());
        assert_eq!(
            credentials::testing::read(1, AppSecret::Webhook).as_deref(),
            Some(SECRET)
        );
    }

    #[tokio::test]
    async fn without_an_app_or_with_a_rejected_channel_ensure_touches_nothing() {
        let temp = tempfile::tempdir().unwrap();
        let world = World::bare(temp.path()).await;
        let github = github("https://old.test");
        assert_eq!(world.ensure(&github).await.unwrap(), Ensured::NoApp);

        connect_app(&world.db, 1, Some(SECRET)).await;
        crate::endpoints::testing::connect_channel(&world.orch).await;
        channel::mark_rejected(&world.db).await.unwrap();
        assert_eq!(
            world.ensure(&github).await.unwrap(),
            Ensured::ChannelRejected
        );

        assert!(world.calls().is_empty(), "{:?}", world.calls());
        assert!(github.requests().is_empty());
    }

    #[tokio::test]
    async fn a_failed_repoint_keeps_the_endpoint_and_the_next_ensure_repoints() {
        let temp = tempfile::tempdir().unwrap();
        let world = World::new(temp.path()).await;
        let github = MockHttpClient::new().respond_to_sequence(
            "/app/hook/config",
            vec![
                hook(500, json!({"message": "boom"})),
                hook(200, json!({"url": "https://old.test"})),
                hook(200, json!({})),
            ],
        );

        assert!(world.ensure(&github).await.is_err());
        let (id, repointed) = pointed(&world.ensure(&github).await.unwrap());

        assert!(repointed);
        assert!(world.endpoint(&id).await.is_active());
        assert_eq!(world.bodies("POST", MINTS).len(), 1);
        let url = format!("https://api.cairn.test/e/{id}");
        assert_eq!(
            hook_calls(&github),
            vec![
                patch(&url, SECRET),
                (HttpMethod::Get, None),
                patch(&url, SECRET)
            ]
        );
    }

    #[tokio::test]
    async fn an_http_endpoint_is_minted_but_never_pointed_at() {
        let temp = tempfile::tempdir().unwrap();
        let world = World::new(temp.path()).await;
        world.relay.lock().unwrap().plain_http = true;
        let github = github("https://old.test");

        let (id, repointed) = pointed(&world.ensure(&github).await.unwrap());

        assert!(!repointed);
        assert!(world.endpoint(&id).await.is_active());
        assert!(github.requests().is_empty());
    }

    #[tokio::test]
    async fn an_https_endpoint_minted_on_a_local_api_is_never_pointed_at() {
        let temp = tempfile::tempdir().unwrap();
        let world = World::new(temp.path()).await;
        let github = github("https://old.test");

        let (id, repointed) = pointed(
            &ensure(&world.orch, &github, &world.relay_url, Repoint::Never)
                .await
                .unwrap(),
        );

        assert!(!repointed);
        assert!(world
            .endpoint(&id)
            .await
            .url
            .unwrap()
            .starts_with("https://"));
        assert!(github.requests().is_empty());
        assert_eq!(
            Repoint::for_relay("http://localhost:3849/relay"),
            Repoint::Never
        );
        assert_eq!(
            Repoint::for_relay("https://api.cairn.computer/relay"),
            Repoint::Public
        );
    }

    #[tokio::test]
    async fn a_new_channel_gets_a_new_endpoint_and_the_app_follows_it() {
        let temp = tempfile::tempdir().unwrap();
        let world = World::new(temp.path()).await;
        let (old, _) = pointed(&world.ensure(&github("https://old.test")).await.unwrap());
        channel::testing::connect(&world.db, "ch-2", "channel-secret-2").await;
        let github = github(&format!("https://api.cairn.test/e/{old}"));

        let (new, repointed) = pointed(&world.ensure(&github).await.unwrap());

        assert_ne!(new, old);
        assert!(repointed);
        assert_eq!(world.endpoint(&new).await.channel_id, "ch-2");
        assert_eq!(
            world.bodies("POST", "/relay/channels/ch-2/endpoints").len(),
            1
        );
        assert!(!world.endpoint(&old).await.is_active());
        assert_eq!(
            hook_calls(&github),
            vec![patch(&format!("https://api.cairn.test/e/{new}"), SECRET)]
        );
    }

    #[tokio::test]
    async fn a_new_app_gets_its_own_endpoint_and_the_old_apps_is_revoked() {
        let temp = tempfile::tempdir().unwrap();
        let world = World::new(temp.path()).await;
        let (old, _) = pointed(&world.ensure(&github("https://old.test")).await.unwrap());
        connect_app(&world.db, 2, Some(OTHER_SECRET)).await;
        let github = github(&format!("https://api.cairn.test/e/{old}"));

        let (new, repointed) = pointed(&world.ensure(&github).await.unwrap());

        assert!(repointed);
        assert_eq!(world.endpoint(&new).await.name, "github-app-2");
        assert_eq!(
            world.bodies("POST", MINTS)[1]["secret"],
            json!(OTHER_SECRET)
        );
        assert_eq!(world.bodies("DELETE", &format!("{MINTS}/{old}")).len(), 1);
        assert!(!world.endpoint(&old).await.is_active());
        assert_eq!(
            hook_calls(&github),
            vec![patch(
                &format!("https://api.cairn.test/e/{new}"),
                OTHER_SECRET
            )]
        );
    }

    #[tokio::test]
    async fn reregistering_a_rejected_channel_remints_the_app_and_orphans_the_rest() {
        let temp = tempfile::tempdir().unwrap();
        let world = World::new(temp.path()).await;
        let (old_app, _) = pointed(&world.ensure(&github("https://old.test")).await.unwrap());
        cairn_core_base::ingress::upsert_endpoint(
            &world.db,
            &EndpointRecord {
                id: "src_hook".into(),
                channel_id: "ch-1".into(),
                project_id: Some("p".into()),
                name: "ci".into(),
                provider: "cairn-hmac".into(),
                status: "active".into(),
                created_at: 1,
                url: Some("https://api.cairn.test/e/src_hook".into()),
                ..EndpointRecord::default()
            },
        )
        .await
        .unwrap();
        channel::mark_rejected(&world.db).await.unwrap();
        let maintainer =
            cairn_common::task::spawn(maintain(world.orch.clone(), world.relay_url.clone()));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(world
            .bodies("POST", "/relay/channels/ch-2/endpoints")
            .is_empty());

        let outcome = channel::reregister(&world.db, &world.orch.relay, &world.relay_url)
            .await
            .unwrap();

        assert_eq!(outcome.channel_id, "ch-2");
        let orphaned: Vec<&str> = outcome.orphaned.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(orphaned, vec!["src_hook"]);
        let reminted = async {
            loop {
                if let Some(endpoint) = current_endpoint(&world.orch, Some("ch-2"), "github-app-1")
                    .await
                    .unwrap()
                {
                    return endpoint;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let app = tokio::time::timeout(Duration::from_secs(10), reminted)
            .await
            .expect("the maintainer minted the App's endpoint on the new channel");
        maintainer.abort();

        let registrations = world
            .calls()
            .into_iter()
            .filter(|(method, path)| method == "POST" && path == "/relay/channels")
            .count();
        assert_eq!(registrations, 1);
        assert_ne!(app.id, old_app);
        assert_eq!(
            world.bodies("POST", "/relay/channels/ch-2/endpoints").len(),
            1
        );
        let old_app = world.endpoint(&old_app).await;
        assert_eq!(
            (old_app.status.as_str(), old_app.orphaned_at),
            ("revoked", None),
            "the App's old endpoint is superseded, not left for the operator"
        );
        let hook = world.endpoint("src_hook").await;
        assert_eq!(hook.status, "revoked");
        assert!(hook.orphaned_at.is_some(), "{hook:?}");
        let channel = channel::get_relay_channel(&world.db).await.unwrap();
        assert_eq!(channel.channel_id.as_deref(), Some("ch-2"));
        assert_eq!(
            channel::relay_channel_status(&channel).health_state,
            "healthy"
        );
    }

    #[tokio::test]
    async fn the_maintainer_runs_again_when_the_app_changes() {
        let temp = tempfile::tempdir().unwrap();
        let world = World::bare(temp.path()).await;
        world.relay.lock().unwrap().plain_http = true;
        crate::endpoints::testing::connect_channel(&world.orch).await;
        let maintainer =
            cairn_common::task::spawn(maintain(world.orch.clone(), world.relay_url.clone()));

        connect_app(&world.db, 1, Some(SECRET)).await;
        world.orch.relay.notify_github_app_changed();

        let minted = async {
            while world.bodies("POST", MINTS).is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), minted)
            .await
            .expect("the maintainer minted the App's endpoint after the change");
        maintainer.abort();
    }
}
