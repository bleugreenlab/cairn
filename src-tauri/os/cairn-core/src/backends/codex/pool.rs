//! Credential refresh and loss policy for the session-owned pool.
use crate::orchestrator::Orchestrator;
use cairn_models::codex::app_server::AppServerClient;
use cairn_models::codex::token_requests::{standing_refusal_notice, token_request_reply};
use cairn_models::codex::tokens::CodexAuthState;
pub use cairn_session::backends::codex::pool::*;
use serde_json::Value;
use std::sync::{Arc, Mutex};

pub(super) fn pool_host(
    orch: &Orchestrator,
    oauth_state: Option<Arc<Mutex<CodexAuthState>>>,
) -> Arc<dyn PoolHost> {
    Arc::new(CorePoolHost {
        orch: orch.clone(),
        oauth_state,
    })
}
struct CorePoolHost {
    orch: Orchestrator,
    oauth_state: Option<Arc<Mutex<CodexAuthState>>>,
}
impl PoolHost for CorePoolHost {
    fn refresh_tokens(&self, client: &AppServerClient, id: &Value) {
        let orch = &self.orch;
        let reply = token_request_reply(orch, orch.subscriptions(), self.oauth_state.as_ref());
        if let Err(e) = client.reply(id, reply) {
            log::warn!("codex pool: failed to answer token refresh: {}", e);
        }
    }
    fn standing_token_refusal(&self) -> Option<String> {
        standing_refusal_notice(self.oauth_state.as_ref())
    }
    fn server_closed(&self, server_id: &str) {
        self.orch
            .run_bearers
            .revoke_pool(server_id, "closed (pooled Codex server exited)");
    }
    /// The server stays charged until its process is confirmed gone: reaped
    /// here, or found gone (or its pid reused) by its recorded start token.
    /// A process that could not be confirmed gone keeps its row open for the
    /// next boot's orphan reconciliation.
    fn server_exited(&self, server_id: &str, reaped: bool) {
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
    }
    /// A call on a lost server fails closed, as it always has, so a parked
    /// workflow await resolves. A session is recovered on a successor, off
    /// the dispatcher thread that reported the loss.
    fn server_lost(&self, loss: ServerLoss) {
        let (sessions, calls): (Vec<LostAttachment>, Vec<LostAttachment>) = loss
            .attachments
            .into_iter()
            .partition(|lost| lost.identity.kind == AttachmentKind::Session);
        for call in calls {
            if let Some(run_id) = call.identity.run_id.as_deref() {
                crate::orchestrator::lifecycle::fail_run(
                    &self.orch,
                    run_id,
                    "codex pooled app-server closed",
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

/// A live pooled server for a test to attribute threads to.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    struct QuietPoolHost;
    impl PoolHost for QuietPoolHost {
        fn refresh_tokens(&self, _client: &AppServerClient, _id: &Value) {}
        fn standing_token_refusal(&self) -> Option<String> {
            None
        }
        fn server_closed(&self, _server_id: &str) {}
        fn server_lost(&self, _loss: ServerLoss) {}
    }

    /// A server on `pools`. Its notification stream stays open, and the server
    /// with it, while the returned sender lives.
    pub fn live_server(
        pools: &Arc<CodexAppServerPool>,
    ) -> (Arc<PooledAppServer>, crossbeam_channel::Sender<Value>) {
        let (server, stream, _requests) = recording_server(pools);
        (server, stream)
    }

    /// A one-shot call attached to `thread` on `server` for `run`, as the
    /// pooled launch attaches one, tracking `turn`.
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

    /// [`live_server`], with every request sent to it recorded. It answers
    /// `thread/unsubscribe` and `thread/goal/get` (no goal) as Codex does and
    /// every other request with `{}`.
    pub fn recording_server(
        pools: &Arc<CodexAppServerPool>,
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
        let mut ticket = pools.reserve_slot(&"identity".to_string());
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
