use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::callback::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[doc(hidden)]
pub struct CallId {
    run_id: String,
    tool_use_id: String,
}

impl CallId {
    #[doc(hidden)]
    pub fn of(request: &McpCallbackRequest) -> Option<Self> {
        Self::new(request.run_id.as_deref()?, request.tool_use_id.as_deref()?)
    }

    fn new(run_id: &str, tool_use_id: &str) -> Option<Self> {
        (!run_id.is_empty() && !tool_use_id.is_empty()).then(|| Self {
            run_id: run_id.to_string(),
            tool_use_id: tool_use_id.to_string(),
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct Grantee {
    session_id: Option<String>,
    call: Option<CallId>,
}

impl Grantee {
    pub async fn for_call(orch: &Orchestrator, run_id: &str, request: &McpCallbackRequest) -> Self {
        Self {
            session_id: session_for_run(orch, run_id).await,
            call: request
                .tool_use_id
                .as_deref()
                .and_then(|tool_use_id| CallId::new(run_id, tool_use_id)),
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn session(session_id: Option<String>) -> Self {
        Self {
            session_id,
            call: None,
        }
    }
}

#[derive(Debug, Default)]
pub struct ContainmentGrants {
    state: Mutex<GrantState>,
}

#[derive(Debug, Default)]
struct GrantState {
    sessions: HashMap<String, SessionGrants>,
    once: HashMap<(CallId, String), usize>,
}

#[derive(Debug, Default)]
struct SessionGrants {
    crossings: HashSet<String>,
    tools: HashSet<String>,
}

impl ContainmentGrants {
    fn state(&self) -> MutexGuard<'_, GrantState> {
        // WHY: every update is a single insert or remove, so a poisoned lock never
        // guards half-written state.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn grant_crossing(&self, session_id: &str, descriptor: &str) {
        self.state()
            .sessions
            .entry(session_id.to_string())
            .or_default()
            .crossings
            .insert(descriptor.to_string());
    }

    pub fn grant_tool(&self, session_id: &str, tool: &str) {
        self.state()
            .sessions
            .entry(session_id.to_string())
            .or_default()
            .tools
            .insert(tool.to_string());
    }

    pub fn session_holds_crossing(&self, session_id: &str, descriptor: &str) -> bool {
        self.state()
            .sessions
            .get(session_id)
            .is_some_and(|grants| grants.crossings.contains(descriptor))
    }

    pub fn session_holds_tool(&self, session_id: &str, tool: &str) -> bool {
        self.state()
            .sessions
            .get(session_id)
            .is_some_and(|grants| grants.tools.contains(tool))
    }

    pub(crate) fn answers_crossing(&self, grantee: &Grantee, descriptor: &str) -> bool {
        let state = self.state();
        let by_session = grantee
            .session_id
            .as_deref()
            .and_then(|session_id| state.sessions.get(session_id))
            .is_some_and(|grants| grants.crossings.contains(descriptor));
        by_session
            || grantee.call.as_ref().is_some_and(|call| {
                state
                    .once
                    .contains_key(&(call.clone(), descriptor.to_string()))
            })
    }

    pub(crate) fn session_crossings(&self, session_id: &str) -> Vec<String> {
        self.state()
            .sessions
            .get(session_id)
            .map(|grants| grants.crossings.iter().cloned().collect())
            .unwrap_or_default()
    }

    #[doc(hidden)]
    pub fn admit_once(self: &Arc<Self>, call: CallId, descriptor: &str) -> OnceGrant {
        let key = (call, descriptor.to_string());
        *self.state().once.entry(key.clone()).or_default() += 1;
        OnceGrant {
            grants: Arc::clone(self),
            key,
        }
    }

    pub fn end_session(&self, session_id: &str) {
        self.state().sessions.remove(session_id);
    }

    fn sessions(&self) -> Vec<String> {
        self.state().sessions.keys().cloned().collect()
    }

    pub fn is_empty(&self) -> bool {
        let state = self.state();
        state.sessions.is_empty() && state.once.is_empty()
    }
}

#[must_use = "a once grant answers its call only while it is held"]
#[doc(hidden)]
pub struct OnceGrant {
    grants: Arc<ContainmentGrants>,
    key: (CallId, String),
}

impl Drop for OnceGrant {
    fn drop(&mut self) {
        let mut state = self.grants.state();
        if let Some(holders) = state.once.get_mut(&self.key) {
            *holders -= 1;
            if *holders == 0 {
                state.once.remove(&self.key);
            }
        }
    }
}

#[doc(hidden)]
pub async fn session_for_run(orch: &Orchestrator, run_id: &str) -> Option<String> {
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, run_id)
        .await
        .ok()?;
    session_on(&db, run_id).await
}

pub(crate) async fn session_on(db: &LocalDb, run_id: &str) -> Option<String> {
    match db
        .query_opt_text(
            "SELECT session_id FROM runs WHERE id = ?1 LIMIT 1",
            (run_id.to_string(),),
        )
        .await
    {
        Ok(session) => session.filter(|id| !id.is_empty()),
        Err(error) => {
            log::warn!(
                "containment grants: could not read run {run_id}'s session, so none of its grants apply: {error}"
            );
            None
        }
    }
}

#[doc(hidden)]
pub async fn prune_ended_sessions(orch: &Orchestrator) {
    let held = orch.containment_grants.sessions();
    if held.is_empty() {
        return;
    }
    let dbs = orch.db.all_dbs().await;
    for session_id in held {
        let mut live = false;
        for db in &dbs {
            match db
                .query_opt_text(
                    "SELECT id FROM sessions WHERE id = ?1 AND status <> 'closed' LIMIT 1",
                    (session_id.clone(),),
                )
                .await
            {
                Ok(Some(_)) => live = true,
                Ok(None) => {}
                Err(error) => {
                    log::warn!(
                        "containment grants: could not read session {session_id}; keeping its grants: {error}"
                    );
                    live = true;
                }
            }
            if live {
                break;
            }
        }
        if !live {
            orch.containment_grants.end_session(&session_id);
        }
    }
}
