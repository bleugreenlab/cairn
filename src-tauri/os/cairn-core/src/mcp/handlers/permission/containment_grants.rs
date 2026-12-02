//! Containment grants: the fence crossings and tools an approval lets one agent
//! session reuse, and the single call a `once` approval answers.
//!
//! A grant is held for a session, never for the process. The session is the
//! run's durable `runs.session_id`, the anchor a session-lifetime authority
//! grant is bound to as well, so a grant follows its session across resumes and
//! successor runs and answers no other session. A run with no session holds no
//! grant and is asked instead.
//!
//! A `once` approval answers exactly the call that was asked about. Its token is
//! that call's identity, `(run_id, tool_use_id)`: the resume re-dispatches the
//! stored request verbatim, so the token reaches every fence check the call
//! makes, including one an executor relays back on another task. It is held
//! only while the re-dispatch runs, released by [`OnceGrant`]'s drop even when
//! the re-dispatch is cancelled, and never folded into a sandbox profile: a
//! denied `run` item reaches the fence again, which widens exactly its rerun.
//!
//! A session's grants end with it. Sessions are closed by several writers, so
//! the process sweep drops the grants of every session that is closed or gone
//! ([`prune_ended_sessions`]) rather than each writer having to remember to.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::mcp::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use crate::storage::LocalDb;

/// One verb call: the run that made it and the provider's id for the tool use.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct CallId {
    run_id: String,
    tool_use_id: String,
}

impl CallId {
    /// The call `request` is, when it names both its run and its tool use.
    pub(crate) fn of(request: &McpCallbackRequest) -> Option<Self> {
        Self::new(request.run_id.as_deref()?, request.tool_use_id.as_deref()?)
    }

    fn new(run_id: &str, tool_use_id: &str) -> Option<Self> {
        (!run_id.is_empty() && !tool_use_id.is_empty()).then(|| Self {
            run_id: run_id.to_string(),
            tool_use_id: tool_use_id.to_string(),
        })
    }
}

/// Who is asking the fence: the session whose grants apply, and the call a
/// `once` approval may answer. The default asks as nobody, and no grant answers
/// it.
#[derive(Debug, Clone, Default)]
pub(crate) struct Grantee {
    session_id: Option<String>,
    call: Option<CallId>,
}

impl Grantee {
    /// The call `request` makes as `run_id`, under that run's session.
    pub(crate) async fn for_call(
        orch: &Orchestrator,
        run_id: &str,
        request: &McpCallbackRequest,
    ) -> Self {
        Self {
            session_id: session_for_run(orch, run_id).await,
            call: request
                .tool_use_id
                .as_deref()
                .and_then(|tool_use_id| CallId::new(run_id, tool_use_id)),
        }
    }

    /// A session's standing grants alone, with no call a `once` approval could
    /// answer.
    #[cfg(test)]
    pub(crate) fn session(session_id: Option<String>) -> Self {
        Self {
            session_id,
            call: None,
        }
    }
}

/// Every containment grant the process holds, each for its own session or call.
#[derive(Debug, Default)]
pub struct ContainmentGrants {
    state: Mutex<GrantState>,
}

#[derive(Debug, Default)]
struct GrantState {
    sessions: HashMap<String, SessionGrants>,
    /// Live `once` tokens, counted so two re-dispatches of one call each hold
    /// their own and the first to finish does not end the other's.
    once: HashMap<(CallId, String), usize>,
}

#[derive(Debug, Default)]
struct SessionGrants {
    /// Crossing descriptors (`fence::Crossing::descriptor`): a path, or
    /// `read:<path>` for a read.
    crossings: HashSet<String>,
    /// Tool names a tool prompt was allowed for.
    tools: HashSet<String>,
}

impl ContainmentGrants {
    fn state(&self) -> MutexGuard<'_, GrantState> {
        // Every update is one insert or remove into plain sets, so a panic
        // elsewhere cannot leave the state half-written.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Let `session_id` reuse the crossing `descriptor` names.
    pub fn grant_crossing(&self, session_id: &str, descriptor: &str) {
        self.state()
            .sessions
            .entry(session_id.to_string())
            .or_default()
            .crossings
            .insert(descriptor.to_string());
    }

    /// Let `session_id` use `tool` without asking again.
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

    /// Whether a grant answers `descriptor` for `grantee`: one its session
    /// holds, or a `once` approval of the very call it is making.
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

    /// The crossings `session_id` holds, for a spawn policy built ahead of any
    /// denial. A `once` token is never among them.
    pub(crate) fn session_crossings(&self, session_id: &str) -> Vec<String> {
        self.state()
            .sessions
            .get(session_id)
            .map(|grants| grants.crossings.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Let exactly `call` cross `descriptor` for as long as the returned guard
    /// is held.
    pub(crate) fn admit_once(self: &Arc<Self>, call: CallId, descriptor: &str) -> OnceGrant {
        let key = (call, descriptor.to_string());
        *self.state().once.entry(key.clone()).or_default() += 1;
        OnceGrant {
            grants: Arc::clone(self),
            key,
        }
    }

    /// Drop every grant `session_id` holds.
    pub fn end_session(&self, session_id: &str) {
        self.state().sessions.remove(session_id);
    }

    fn sessions(&self) -> Vec<String> {
        self.state().sessions.keys().cloned().collect()
    }

    /// Whether no session holds a grant and no `once` token is live.
    pub fn is_empty(&self) -> bool {
        let state = self.state();
        state.sessions.is_empty() && state.once.is_empty()
    }
}

/// A `once` approval in force for one call. Dropping it ends the approval.
#[must_use = "a once grant answers its call only while it is held"]
pub(crate) struct OnceGrant {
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

/// The durable session `run_id` belongs to. `None` for a run with no session,
/// or one whose row cannot be read, which then holds no grant.
pub(crate) async fn session_for_run(orch: &Orchestrator, run_id: &str) -> Option<String> {
    let db = crate::execution::routing::routing_db_for_id(&orch.db, run_id)
        .await
        .ok()?;
    session_on(&db, run_id).await
}

/// [`session_for_run`] against a database the caller already routed to.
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

/// Drop the grants of every session that has ended: closed, or no longer on
/// record. A session whose row cannot be read keeps its grants until a later
/// sweep can read it.
pub(crate) async fn prune_ended_sessions(orch: &Orchestrator) {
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
