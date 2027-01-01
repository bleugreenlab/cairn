use cairn_core_base::storage::{DbError, LocalDb};
use cairn_db::turso::params;
use cairn_secret_store::Via;
use serde::Serialize;

use super::api::{self, LinearUrls};
use super::store::{self, now, Connection};
use super::{custody, routing};
use crate::ingress::endpoints::{self, MintSpec};
use crate::ingress::EndpointRecord;
use crate::orchestrator::Orchestrator;
use crate::security::mcp_oauth::{exchange_code, generate_pkce, generate_state};

pub const CALLBACK_PATH: &str = "/linear/callback";
pub const SCOPES: &str = "read,write,app:assignable,app:mentionable";

pub(super) const SIGN_IN_MAX_AGE_SECS: i64 = 600;
const MAX_BODY_BYTES: i64 = 1024 * 1024;

pub struct PendingSignIn {
    project_id: String,
    client_id: String,
    verifier: String,
    redirect_uri: String,
    pub(super) created_at: i64,
}

impl std::fmt::Debug for PendingSignIn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingSignIn")
            .field("project_id", &self.project_id)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ProjectRef<'a> {
    pub id: &'a str,
    pub key: &'a str,
}

#[derive(Clone, Default)]
pub struct AppCredentials {
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    pub webhook_secret: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionStatus {
    pub status: String,
    pub client_id: Option<String>,
    pub client_secret_held: bool,
    pub webhook_secret_held: bool,
    pub webhook_url: Option<String>,
    pub redirect_url: String,
    pub scopes: &'static str,
    pub organization_name: Option<String>,
    pub organization_url_key: Option<String>,
    pub endpoint_status: Option<String>,
    pub rejected_deliveries: i64,
    pub last_event_at: Option<i64>,
    pub handler_thread: Option<String>,
    pub handler_thread_configured: bool,
    pub closed_handler_thread: Option<String>,
    pub session_count: i64,
    pub last_session_at: Option<i64>,
    pub unsent_count: i64,
    pub last_error: Option<String>,
    pub last_error_at: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Unrevoked {
    pub sign_in_problem: Option<String>,
    pub endpoint_problem: Option<String>,
}

pub fn redirect_url(orch: &Orchestrator) -> String {
    format!("http://127.0.0.1:{}{CALLBACK_PATH}", orch.mcp_callback_port)
}

fn cleaned(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

pub async fn status(
    orch: &Orchestrator,
    project: ProjectRef<'_>,
) -> Result<ConnectionStatus, String> {
    let db = &orch.db.local;
    let connection = store::connection(db, project.id).await?;
    let endpoint = match connection.as_ref().and_then(|c| c.endpoint_id.as_deref()) {
        Some(id) => crate::ingress::get_endpoint(db, id).await?,
        None => None,
    };
    let last_event_at = match &endpoint {
        Some(endpoint) => {
            crate::ingress::endpoint_stats(db, &endpoint.id)
                .await?
                .last_event_at
        }
        None => None,
    };
    let configured = connection
        .as_ref()
        .and_then(|connection| connection.handler_thread_id.clone());
    let (handler, closed) = handler(db, project.id, configured).await?;
    let (session_count, last_session_at) = db
        .query_opt(
            "SELECT COUNT(*), MAX(updated_at) FROM linear_sessions WHERE project_id = ?1",
            (project.id.to_string(),),
            |row| {
                use cairn_core_base::storage::RowExt;
                Ok((row.i64(0)?, row.opt_i64(1)?))
            },
        )
        .await
        .map_err(|error| error.to_string())?
        .unwrap_or_default();
    let unsent_count = db
        .query_opt_i64(
            "SELECT COUNT(*) FROM linear_outbound WHERE project_id = ?1 AND state <> 'sent'",
            (project.id.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?
        .unwrap_or_default();
    let live = endpoint.as_ref().filter(|endpoint| endpoint.is_active());
    Ok(ConnectionStatus {
        status: connection
            .as_ref()
            .map(|connection| connection.status.clone())
            .unwrap_or_else(|| store::DISCONNECTED.into()),
        client_id: connection.as_ref().and_then(|c| c.client_id.clone()),
        client_secret_held: custody::held(project.id, custody::CLIENT_SECRET)?,
        webhook_secret_held: connection.as_ref().is_some_and(|c| c.webhook_secret_set),
        webhook_url: live.and_then(|endpoint| endpoint.url.clone()),
        redirect_url: redirect_url(orch),
        scopes: SCOPES,
        organization_name: connection
            .as_ref()
            .and_then(|c| c.organization_name.clone()),
        organization_url_key: connection
            .as_ref()
            .and_then(|c| c.organization_url_key.clone()),
        endpoint_status: endpoint.as_ref().map(|endpoint| {
            if endpoint.orphaned_at.is_some() {
                "orphaned".to_string()
            } else {
                endpoint.status.clone()
            }
        }),
        rejected_deliveries: endpoint.as_ref().map_or(0, |e| e.rejected_count),
        last_event_at,
        handler_thread: handler.as_ref().map(|handler| handler.uri(project.key)),
        handler_thread_configured: connection
            .as_ref()
            .is_some_and(|c| c.handler_thread_id.is_some()),
        closed_handler_thread: closed.map(|home| cairn_uri::build_thread_uri(project.key, &home)),
        session_count,
        last_session_at,
        unsent_count,
        last_error: connection.as_ref().and_then(|c| c.last_error.clone()),
        last_error_at: connection.as_ref().and_then(|c| c.last_error_at),
    })
}

async fn handler(
    db: &LocalDb,
    project_id: &str,
    configured: Option<String>,
) -> Result<(Option<routing::Handler>, Option<cairn_uri::ThreadHome>), String> {
    db.read(|conn| {
        let (project_id, configured) = (project_id.to_string(), configured.clone());
        Box::pin(async move {
            let mut closed = None;
            if let Some(thread_id) = &configured {
                if let Some(handler) =
                    routing::open_thread_conn(conn, &project_id, thread_id).await?
                {
                    return Ok((Some(handler), None));
                }
                closed = cairn_db::lineage::home_for_thread_conn(conn, thread_id)
                    .await?
                    .map(|(_, home)| home);
            }
            Ok((routing::default_conn(conn, &project_id).await?, closed))
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn usable_endpoint(
    db: &LocalDb,
    project_id: &str,
    connection: &Connection,
) -> Result<Option<EndpointRecord>, String> {
    let recorded = match &connection.endpoint_id {
        Some(id) => crate::ingress::get_endpoint(db, id).await?,
        None => crate::ingress::active_endpoint_named(db, project_id, super::ENDPOINT_NAME).await?,
    };
    match recorded {
        Some(endpoint) if endpoint.provider != super::PROVIDER => Err(format!(
            "This project already has an event endpoint named '{}' for {}. Revoke it first.",
            super::ENDPOINT_NAME,
            endpoint.provider
        )),
        Some(endpoint) if endpoint.is_active() && endpoint.orphaned_at.is_none() => {
            Ok(Some(endpoint))
        }
        _ => Ok(None),
    }
}

async fn ensure_endpoint(
    orch: &Orchestrator,
    relay_url: &str,
    project: ProjectRef<'_>,
) -> Result<EndpointRecord, String> {
    let db = &orch.db.local;
    let connection = store::ensure_connection(db, project.id).await?;
    let (endpoint, real_secret) = match usable_endpoint(db, project.id, &connection).await? {
        Some(endpoint) => {
            let recorded = connection.endpoint_id.as_deref() == Some(endpoint.id.as_str());
            (endpoint, recorded && connection.webhook_secret_set)
        }
        None => {
            let held = custody::webhook_secret(project.id)?;
            let placeholder = generate_state();
            let secret = held
                .as_ref()
                .map_or(placeholder.as_str(), |held| held.as_str());
            let endpoint = endpoints::mint(
                orch,
                relay_url,
                MintSpec {
                    project: Some((project.id, project.key)),
                    name: super::ENDPOINT_NAME,
                    provider: super::PROVIDER,
                    max_body_bytes: Some(MAX_BODY_BYTES),
                    provider_secret: Some(secret),
                    ..MintSpec::default()
                },
            )
            .await?;
            (endpoint, held.is_some())
        }
    };
    db.execute(
        "UPDATE project_linear_connections
            SET endpoint_id = ?2, webhook_secret_set = ?3, updated_at = ?4,
                status = CASE WHEN status = 'disconnected' THEN 'setup' ELSE status END
          WHERE project_id = ?1",
        params![
            project.id,
            endpoint.id.as_str(),
            i64::from(real_secret),
            now()
        ],
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(endpoint)
}

pub async fn prepare(
    orch: &Orchestrator,
    relay_url: &str,
    project: ProjectRef<'_>,
) -> Result<(), String> {
    let lock = orch.linear.refresh_lock(project.id);
    let _guard = lock.lock().await;
    ensure_endpoint(orch, relay_url, project).await.map(|_| ())
}

pub async fn save_app(
    orch: &Orchestrator,
    relay_url: &str,
    project: ProjectRef<'_>,
    credentials: AppCredentials,
) -> Result<(), String> {
    let lock = orch.linear.refresh_lock(project.id);
    let _guard = lock.lock().await;
    let db = &orch.db.local;
    let endpoint = ensure_endpoint(orch, relay_url, project).await?;
    let connection = store::ensure_connection(db, project.id).await?;
    if let Some(secret) = cleaned(credentials.webhook_secret) {
        endpoints::rotate(orch, relay_url, &endpoint, Some(&secret)).await?;
        custody::store_webhook_secret(project.id, &secret)?;
        db.execute(
            "UPDATE project_linear_connections SET webhook_secret_set = 1, updated_at = ?2
              WHERE project_id = ?1",
            params![project.id, now()],
        )
        .await
        .map_err(|error| error.to_string())?;
    }
    if let Some(client_id) = cleaned(credentials.client_id) {
        if connection.client_id.as_deref() != Some(client_id.as_str()) {
            custody::forget_tokens(project.id)?;
            db.execute(
                "UPDATE project_linear_connections
                    SET client_id = ?2, status = 'setup', organization_id = NULL,
                        organization_name = NULL, organization_url_key = NULL, app_user_id = NULL,
                        token_expires_at = NULL, last_error = NULL, last_error_at = NULL,
                        updated_at = ?3
                  WHERE project_id = ?1",
                params![project.id, client_id.as_str(), now()],
            )
            .await
            .map_err(|error| error.to_string())?;
        }
    }
    if let Some(secret) = cleaned(credentials.client_secret) {
        custody::store_client_secret(project.id, &secret)?;
    }
    Ok(())
}

pub async fn begin_sign_in(
    orch: &Orchestrator,
    urls: &LinearUrls,
    project: ProjectRef<'_>,
) -> Result<String, String> {
    let connection = store::connection(&orch.db.local, project.id).await?;
    let client_id = connection
        .filter(|connection| connection.status != store::DISCONNECTED)
        .and_then(|connection| connection.client_id)
        .ok_or("Save the Linear app's client ID first")?;
    if !custody::held(project.id, custody::CLIENT_SECRET)? {
        return Err("Save the Linear app's client secret first".into());
    }
    let pkce = generate_pkce();
    let state = generate_state();
    let redirect_uri = redirect_url(orch);
    let mut url = reqwest::Url::parse(&urls.authorize)
        .map_err(|error| format!("invalid Linear authorization address: {error}"))?;
    url.query_pairs_mut()
        .append_pair("response_type", "code")
        .append_pair("client_id", &client_id)
        .append_pair("redirect_uri", &redirect_uri)
        .append_pair("scope", SCOPES)
        .append_pair("actor", "app")
        .append_pair("prompt", "consent")
        .append_pair("state", &state)
        .append_pair("code_challenge", &pkce.challenge)
        .append_pair("code_challenge_method", pkce.method);
    let mut sign_ins = orch
        .linear
        .sign_ins
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    sign_ins.retain(|_, pending| {
        pending.project_id != project.id && now() - pending.created_at < SIGN_IN_MAX_AGE_SECS
    });
    sign_ins.insert(
        state,
        PendingSignIn {
            project_id: project.id.to_string(),
            client_id,
            verifier: pkce.verifier,
            redirect_uri,
            created_at: now(),
        },
    );
    Ok(url.into())
}

pub async fn complete_sign_in(
    orch: &Orchestrator,
    urls: &LinearUrls,
    state: &str,
    code: &str,
) -> Result<(), String> {
    let pending = orch
        .linear
        .sign_ins
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(state)
        .filter(|pending| now() - pending.created_at < SIGN_IN_MAX_AGE_SECS)
        .ok_or("This sign-in has expired or was already used. Start it again from Cairn.")?;
    let project_id = pending.project_id.as_str();
    let lock = orch.linear.refresh_lock(project_id);
    let _guard = lock.lock().await;
    let db = &orch.db.local;
    store::connection(db, project_id)
        .await?
        .filter(|connection| {
            connection.status != store::DISCONNECTED
                && connection.client_id.as_deref() == Some(pending.client_id.as_str())
        })
        .ok_or("The Linear app changed during this sign-in. Start it again from Cairn.")?;
    let secret = custody::client_secret(project_id)?;
    let tokens = exchange_code(
        &urls.token,
        &pending.client_id,
        secret.as_ref().map(|secret| secret.as_str()),
        code,
        &pending.verifier,
        &pending.redirect_uri,
        "",
    )
    .await?;
    let installed = api::installation(urls, &tokens.access_token)
        .await
        .map_err(|error| error.to_string())?;
    let installation = store::InstallationKey {
        client_id: pending.client_id.clone(),
        organization_id: installed.organization_id.clone(),
    };
    store::retire_other_installations(db, project_id, &installation).await?;
    custody::store_tokens(project_id, &tokens, Via::Settings)?;
    db.write(|conn| {
        let (project_id, installed) = (project_id.to_string(), installed.clone());
        let expires_at = tokens.expires_at;
        Box::pin(async move {
            conn.execute(
                "UPDATE project_linear_connections
                    SET status = 'connected', organization_id = ?2, organization_name = ?3,
                        organization_url_key = ?4, app_user_id = ?5, token_expires_at = ?6,
                        last_error = NULL, last_error_at = NULL,
                        connected_at = MAX(?7, COALESCE(connected_at, 0) + 1), updated_at = ?7
                  WHERE project_id = ?1",
                params![
                    project_id.as_str(),
                    installed.organization_id.as_str(),
                    installed.organization_name.as_str(),
                    installed.organization_url_key.as_deref(),
                    installed.app_user_id.as_str(),
                    expires_at,
                    now()
                ],
            )
            .await?;
            conn.execute(
                "UPDATE linear_outbound SET next_attempt_at = NULL
                  WHERE project_id = ?1 AND state = 'pending'",
                params![project_id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())?;
    orch.linear.notify_outbound();
    Ok(())
}

pub async fn set_handler_thread(
    db: &LocalDb,
    project_id: &str,
    thread_id: Option<&str>,
) -> Result<(), String> {
    store::ensure_connection(db, project_id).await?;
    db.write(|conn| {
        let (project_id, thread_id) = (project_id.to_string(), thread_id.map(str::to_string));
        Box::pin(async move {
            if let Some(thread_id) = &thread_id {
                if routing::open_thread_conn(conn, &project_id, thread_id)
                    .await?
                    .is_none()
                {
                    return Err(DbError::Internal(
                        "the handler must be an open thread of this project".into(),
                    ));
                }
            }
            conn.execute(
                "UPDATE project_linear_connections SET handler_thread_id = ?2, updated_at = ?3
                  WHERE project_id = ?1",
                params![project_id.as_str(), thread_id.as_deref(), now()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn disconnect(
    orch: &Orchestrator,
    urls: &LinearUrls,
    relay_url: &str,
    project: ProjectRef<'_>,
) -> Result<Unrevoked, String> {
    let lock = orch.linear.refresh_lock(project.id);
    let _guard = lock.lock().await;
    let db = &orch.db.local;
    let Some(connection) = store::connection(db, project.id).await? else {
        return Ok(Unrevoked::default());
    };
    orch.linear
        .sign_ins
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .retain(|_, pending| pending.project_id != project.id);
    store::set_status(db, project.id, store::DISCONNECTED, None).await?;

    let mut unrevoked = Unrevoked::default();
    if let Some(client_id) = &connection.client_id {
        if let Err(error) = custody::revoke_at_linear(urls, project.id, client_id).await {
            unrevoked.sign_in_problem = Some(format!(
                "Linear did not confirm that the sign-in was revoked ({error}). Remove the app in Linear's settings to be sure."
            ));
        }
    }
    let mut endpoint_gone = true;
    if let Some(endpoint) = usable_endpoint(db, project.id, &connection)
        .await
        .unwrap_or_default()
    {
        if let Err(error) = endpoints::revoke(orch, relay_url, &endpoint).await {
            endpoint_gone = false;
            unrevoked.endpoint_problem = Some(format!(
                "The webhook address could not be revoked ({error}). Cairn ignores what it receives."
            ));
        }
    }
    custody::forget_all(project.id)?;
    db.write(|conn| {
        let project_id = project.id.to_string();
        Box::pin(async move {
            conn.execute(
                "UPDATE project_linear_connections
                    SET client_id = NULL, webhook_secret_set = 0, organization_id = NULL,
                        organization_name = NULL, organization_url_key = NULL, app_user_id = NULL,
                        token_expires_at = NULL, updated_at = ?2,
                        endpoint_id = CASE WHEN ?3 = 1 THEN NULL ELSE endpoint_id END
                  WHERE project_id = ?1",
                params![project_id.as_str(), now(), i64::from(endpoint_gone)],
            )
            .await?;
            conn.execute(
                "UPDATE linear_outbound SET state = 'failed', last_error = 'Linear was disconnected'
                  WHERE project_id = ?1 AND state = 'pending'",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "UPDATE linear_inbound SET state = 'failed', last_error = 'Linear was disconnected'
                  WHERE project_id = ?1 AND state = 'pending'",
                params![project_id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())?;
    Ok(unrevoked)
}
