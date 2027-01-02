use super::progress::CodexTurnProgressWatchdog;
use crate::agent_process::process::{AgentProcessState, ProcessIdentity, ProcessTurnOwner};
use cairn_models::wire::claude_stream::Usage;
use cairn_models::wire::codex_app_server::{notification_turn_id, CodexTurnUsageAccumulator};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

pub fn provider_turn_id(
    msg: &Value,
    current_turn_id: &Arc<Mutex<Option<String>>>,
) -> Option<String> {
    turn_id_or_cached(notification_turn_id(msg), current_turn_id)
}

pub(super) fn turn_id_or_cached(
    notification_turn_id: Option<&str>,
    current_turn_id: &Arc<Mutex<Option<String>>>,
) -> Option<String> {
    notification_turn_id
        .map(str::to_string)
        .or_else(|| current_turn_id.lock().ok().and_then(|guard| guard.clone()))
}

pub(super) fn names_a_superseded_turn(
    notification_turn_id: Option<&str>,
    current_turn_id: &Arc<Mutex<Option<String>>>,
) -> bool {
    let Some(named) = notification_turn_id else {
        return false;
    };
    current_turn_id
        .lock()
        .ok()
        .and_then(|guard| guard.clone())
        .is_some_and(|current| current != named)
}

pub(super) fn clear_provider_turn_if_current(
    completed_turn_id: Option<&str>,
    current_turn_id: &Arc<Mutex<Option<String>>>,
    progress_watchdog: &Arc<Mutex<CodexTurnProgressWatchdog>>,
) {
    if !clear_cached_provider_turn_if_current(completed_turn_id, current_turn_id) {
        return;
    }

    let Some(completed_turn_id) = completed_turn_id else {
        return;
    };
    if let Ok(mut watchdog) = progress_watchdog.lock() {
        if watchdog.active_turn_id.as_deref() == Some(completed_turn_id) {
            watchdog.clear_turn();
        }
    }
}

pub fn clear_cached_provider_turn_if_current(
    completed_turn_id: Option<&str>,
    current_turn_id: &Arc<Mutex<Option<String>>>,
) -> bool {
    let Some(completed_turn_id) = completed_turn_id else {
        return false;
    };
    let Ok(mut guard) = current_turn_id.lock() else {
        return false;
    };
    if guard.as_deref() != Some(completed_turn_id) {
        return false;
    }
    *guard = None;
    true
}

pub(super) struct CodexReaderOwners {
    identity: ProcessIdentity,
    one_shot: bool,
    pub(super) owners: HashMap<String, Option<ProcessTurnOwner>>,
    pub(super) settled_usage: HashMap<String, CodexTurnUsageAccumulator>,
    pub(super) settled_initial_usage: Option<CodexTurnUsageAccumulator>,
    pub(super) seen: HashSet<String>,
    pub(super) started: HashSet<String>,
    pub(super) reported: HashSet<String>,
    pub(super) initial: Option<Option<ProcessTurnOwner>>,
}

impl CodexReaderOwners {
    pub(super) fn new(
        state: &AgentProcessState,
        identity: ProcessIdentity,
        current: &Mutex<Option<String>>,
        one_shot: bool,
    ) -> Self {
        let owner = state.capture_turn_owner_for_identity(&identity);
        let initial =
            if owner.is_some() || state.is_untracked_busy_for_identity(&identity) || one_shot {
                Some(owner)
            } else {
                None
            };
        let mut bindings = Self {
            identity,
            one_shot,
            owners: HashMap::new(),
            settled_usage: HashMap::new(),
            settled_initial_usage: None,
            seen: HashSet::new(),
            started: HashSet::new(),
            reported: HashSet::new(),
            initial,
        };
        if let Some(id) = current.lock().ok().and_then(|id| id.clone()) {
            if let Some(owner) = bindings.initial.take() {
                bindings.owners.insert(id, owner);
            }
        }
        bindings
    }

    pub(super) fn accepts_content(
        &self,
        state: &AgentProcessState,
        named: Option<&str>,
        current: &Mutex<Option<String>>,
    ) -> bool {
        let Some(id) = named else { return false };
        if self.seen.contains(id)
            || self.settled_usage.contains_key(id)
            || current.lock().ok().and_then(|id| id.clone()).as_deref() != Some(id)
        {
            return false;
        }
        match self.peek(Some(id)) {
            Some(Some(owner)) => !owner.accounting_only() && state.is_turn_owner_current(&owner),
            Some(None) => {
                state.is_process_identity_current(&self.identity)
                    && (self.one_shot || state.is_untracked_busy_for_identity(&self.identity))
            }
            None => false,
        }
    }

    pub(super) fn claim_start(&mut self, id: &str) -> bool {
        !self.seen.contains(id) && self.started.insert(id.to_string())
    }

    pub(super) fn knows(&self, id: &str) -> bool {
        self.started.contains(id) || self.seen.contains(id) || self.settled_usage.contains_key(id)
    }

    pub(super) fn account_only(&mut self, id: &str) {
        self.owners.insert(id.to_string(), None);
        self.settled_usage
            .insert(id.to_string(), CodexTurnUsageAccumulator::default());
    }

    pub(super) fn start(&mut self, state: &AgentProcessState, id: &str) -> bool {
        if self.seen.contains(id) {
            return false;
        }
        if self.owners.contains_key(id) {
            return true;
        }
        let owner = state.capture_turn_owner_for_identity(&self.identity);
        if !state.is_process_identity_current(&self.identity)
            || (owner.is_none()
                && !self.one_shot
                && !state.is_untracked_busy_for_identity(&self.identity))
        {
            return false;
        }
        self.initial = None;
        self.owners.insert(id.to_string(), owner);
        true
    }

    pub(super) fn peek(&self, id: Option<&str>) -> Option<Option<ProcessTurnOwner>> {
        let owner = match id {
            Some(id) => self.owners.get(id).cloned(),
            None => self.initial.clone(),
        };
        owner.map(|owner| owner.map(|owner| owner.resolve_provider_owner()))
    }

    pub(super) fn freeze_accounting(&mut self, id: Option<&str>, usage: CodexTurnUsageAccumulator) {
        match id {
            Some(id) => {
                self.settled_usage.insert(id.to_string(), usage);
            }
            None => self.settled_initial_usage = Some(usage),
        }
    }

    pub(super) fn take_retired_usage(&mut self, id: Option<&str>) -> Option<Option<Usage>> {
        let mut accumulator = match id {
            Some(id) => self.settled_usage.remove(id),
            None => self.settled_initial_usage.take(),
        }?;
        Some(accumulator.take_turn_usage())
    }

    pub(super) fn take_accounting_only_usage(
        &mut self,
        id: Option<&str>,
        owner: Option<&ProcessTurnOwner>,
        active_id: Option<&str>,
        active_usage: &mut CodexTurnUsageAccumulator,
    ) -> Option<Option<Usage>> {
        self.take_retired_usage(id).or_else(|| {
            owner.filter(|owner| owner.accounting_only()).map(|_| {
                if id == active_id {
                    active_usage.take_turn_usage()
                } else {
                    None
                }
            })
        })
    }

    pub(super) fn accept(&mut self, id: Option<&str>) -> Option<Option<ProcessTurnOwner>> {
        match id {
            Some(id) => {
                if self.seen.contains(id) {
                    return None;
                }
                let owner = self.owners.remove(id)?;
                self.seen.insert(id.to_string());
                Some(owner.map(|owner| owner.accept_provider_owner()))
            }
            None => self
                .initial
                .take()
                .map(|owner| owner.map(|owner| owner.accept_provider_owner())),
        }
    }
}
