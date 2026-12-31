use crate::agent_process::live_memory::ServerMemoryWatch;
use crate::orchestrator::Orchestrator;
use cairn_models::codex::app_server::AppServerClient;
use cairn_models::codex::token_requests::{standing_refusal_notice, token_request_reply};
use cairn_models::codex::tokens::CodexAuthState;
use cairn_models::types::usage::ProviderUsageSnapshot;
pub use cairn_session::backends::codex::pool::*;
use serde_json::Value;
use std::sync::{Arc, Mutex};

#[doc(hidden)]
pub fn pool_host(
    orch: &Orchestrator,
    oauth_state: Option<Arc<Mutex<CodexAuthState>>>,
) -> Arc<dyn PoolHost> {
    measured_pool_host(orch, oauth_state, None)
}

pub(super) fn measured_pool_host(
    orch: &Orchestrator,
    oauth_state: Option<Arc<Mutex<CodexAuthState>>>,
    memory_watch: Option<ServerMemoryWatch>,
) -> Arc<dyn PoolHost> {
    Arc::new(CorePoolHost {
        orch: orch.clone(),
        oauth_state,
        memory_watch: Mutex::new(memory_watch),
    })
}
struct CorePoolHost {
    orch: Orchestrator,
    oauth_state: Option<Arc<Mutex<CodexAuthState>>>,
    memory_watch: Mutex<Option<ServerMemoryWatch>>,
}
impl PoolHost for CorePoolHost {
    fn refresh_tokens(&self, client: &AppServerClient, id: &Value) {
        let orch = &self.orch;
        let reply = token_request_reply(
            orch,
            orch.subscriptions(),
            self.oauth_state.as_ref(),
            crate::credentials::CredentialAccess::PromptAllowed,
        );
        if let Err(e) = client.reply(id, reply) {
            log::warn!("codex pool: failed to answer token refresh: {}", e);
        }
    }
    fn standing_token_refusal(&self) -> Option<String> {
        standing_refusal_notice(self.oauth_state.as_ref())
    }
    fn account_usage(&self, snapshot: ProviderUsageSnapshot) {
        super::runtime::record_account_usage(&self.orch, self.oauth_state.as_ref(), snapshot);
    }
    fn server_closed(&self, server_id: &str) {
        self.orch
            .run_bearers
            .revoke_pool(server_id, "closed (pooled Codex server exited)");
    }
    fn server_exited(&self, server_id: &str, reaped: bool) -> bool {
        let db = self.orch.db.local.clone();
        let server_id = server_id.to_string();
        let closed = cairn_core_base::storage::run_db_blocking(move || async move {
            let gone = reaped
                || cairn_core_base::storage::pool_server(&db, &server_id)
                    .await
                    .map_err(|error| error.to_string())?
                    .and_then(|row| Some((row.pid?, row.start_token?)))
                    .is_some_and(|(pid, token)| {
                        cairn_common::process_identity::process_presence(pid, &token).is_gone()
                    });
            if gone {
                cairn_core_base::storage::close_pool_server(
                    &db,
                    &server_id,
                    chrono::Utc::now().timestamp(),
                )
                .await
                .map_err(|error| error.to_string())?;
            }
            Ok::<_, String>(gone)
        });
        let confirmed = reaped || matches!(&closed, Ok(true));
        if confirmed {
            self.memory_watch.lock().unwrap().take();
        }
        match closed {
            Ok(true) => {}
            Ok(false) => log::warn!(
                "codex pool: server's exit was not confirmed; it stays charged until the next boot reconciles it"
            ),
            Err(error) => log::warn!("codex pool: could not record a server's exit: {error}"),
        }
        crate::execution::jobs::promote_private_lane(
            &self.orch,
            cairn_core_base::storage::CODEX_POOL_SERVER_LANE,
        );
        confirmed
    }
    fn ownership_changed(&self) {
        self.orch.supply_changed().notify_one();
    }

    fn server_lost(&self, loss: ServerLoss) {
        let (sessions, calls): (Vec<LostAttachment>, Vec<LostAttachment>) = loss
            .attachments
            .into_iter()
            .partition(|lost| lost.identity.kind == AttachmentKind::Session);
        let ended = match loss.cause {
            ServerLossCause::Exited => "closed",
            ServerLossCause::Unresponsive => "stopped responding",
        };
        for call in calls {
            if let Some(run_id) = call.identity.run_id.as_deref() {
                crate::orchestrator::lifecycle::finalize::fail_run_with_cause(
                    &self.orch,
                    run_id,
                    "codex pooled app-server closed",
                    Some(&format!(
                        "The Codex server running this call {ended} before the call finished."
                    )),
                );
            }
        }
        if sessions.is_empty() {
            return;
        }
        let orch = self.orch.clone();
        let cause = loss.cause;
        let spawned = std::thread::Builder::new()
            .name(format!("{}-recovery", loss.server_id))
            .spawn(move || {
                crate::orchestrator::lifecycle::recover_pooled_sessions(&orch, cause, sessions)
            });
        if let Err(error) = spawned {
            log::error!("codex pool: could not start session recovery: {error}");
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    struct QuietPoolHost;
    impl PoolHost for QuietPoolHost {
        fn refresh_tokens(&self, _client: &AppServerClient, _id: &Value) {}
        fn standing_token_refusal(&self) -> Option<String> {
            None
        }
        fn account_usage(&self, _snapshot: ProviderUsageSnapshot) {}
        fn server_closed(&self, _server_id: &str) {}
        fn server_lost(&self, _loss: ServerLoss) {}
    }

    pub fn live_server(
        pools: &Arc<CodexAppServerPool>,
    ) -> (Arc<PooledAppServer>, crossbeam_channel::Sender<Value>) {
        let (server, stream, _requests) = recording_server(pools);
        (server, stream)
    }

    pub fn attach_call(
        server: &Arc<PooledAppServer>,
        thread: &str,
        run: &str,
        turn: Option<&str>,
    ) -> (Arc<PooledAttachment>, crossbeam_channel::Receiver<Value>) {
        let (attachment, notifications) = server
            .attach_for_test(
                thread,
                AttachmentKind::OneShot,
                Some(run),
                None,
                Arc::new(Mutex::new(turn.map(str::to_string))),
            )
            .unwrap();
        (Arc::new(attachment), notifications)
    }

    pub fn recording_server(
        pools: &Arc<CodexAppServerPool>,
    ) -> (
        Arc<PooledAppServer>,
        crossbeam_channel::Sender<Value>,
        Arc<Mutex<Vec<Value>>>,
    ) {
        recording_server_on(pools, "identity")
    }

    pub fn recording_server_on(
        pools: &Arc<CodexAppServerPool>,
        key: &str,
    ) -> (
        Arc<PooledAppServer>,
        crossbeam_channel::Sender<Value>,
        Arc<Mutex<Vec<Value>>>,
    ) {
        let requests: Arc<Mutex<Vec<Value>>> = Default::default();
        let (client, stream) = AppServerClient::for_test_with_notifications(
            |request| match request["method"].as_str() {
                Some("thread/unsubscribe") => {
                    Ok(serde_json::json!({ "result": { "status": "unsubscribed" } }))
                }
                Some("thread/goal/get") => Ok(serde_json::json!({ "result": { "goal": null } })),
                Some("thread/loaded/list") => {
                    Ok(serde_json::json!({ "result": { "data": [], "nextCursor": null } }))
                }
                _ => Ok(serde_json::json!({ "result": {} })),
            },
            requests.clone(),
        );
        let mut ticket = pools.reserve_slot(&key.to_string());
        let server = pools
            .start_shard(&mut ticket, |_| {
                Ok((
                    Arc::new(client),
                    Arc::new(QuietPoolHost) as Arc<dyn PoolHost>,
                ))
            })
            .unwrap();
        (server, stream, requests)
    }
}
