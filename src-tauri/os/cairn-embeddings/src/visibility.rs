use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

pub const MAX_VISIBLE_SESSIONS: usize = 64;

type Sessions = HashSet<String>;

struct State {
    next_owner: u64,
    owners: HashMap<u64, Sessions>,
    visible: watch::Sender<Arc<Sessions>>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            next_owner: 0,
            owners: HashMap::new(),
            visible: watch::channel(Arc::new(HashSet::new())).0,
        }
    }
}

impl State {
    fn publish(&self) {
        let union: Sessions = self.owners.values().flatten().cloned().collect();
        self.visible.send_if_modified(|visible| {
            if **visible == union {
                return false;
            }
            *visible = Arc::new(union);
            true
        });
    }
}

#[derive(Clone, Default)]
pub struct SessionVisibility(Arc<Mutex<State>>);

impl SessionVisibility {
    pub fn open(&self) -> VisibilityOwner {
        let mut state = self.0.lock().unwrap();
        let id = state.next_owner;
        state.next_owner = id.checked_add(1).expect("visibility owner IDs exhausted");
        state.owners.insert(id, Sessions::new());
        VisibilityOwner {
            registry: self.clone(),
            id,
        }
    }

    pub fn subscribe(&self) -> watch::Receiver<Arc<Sessions>> {
        self.0.lock().unwrap().visible.subscribe()
    }
}

pub struct VisibilityOwner {
    registry: SessionVisibility,
    id: u64,
}

impl VisibilityOwner {
    pub fn replace(&mut self, sessions: Vec<String>) -> bool {
        if sessions.len() > MAX_VISIBLE_SESSIONS {
            return false;
        }
        let mut state = self.registry.0.lock().unwrap();
        let current = state.owners.get_mut(&self.id).unwrap();
        let sessions = sessions.into_iter().collect();
        if *current != sessions {
            *current = sessions;
            state.publish();
        }
        true
    }
}

impl Drop for VisibilityOwner {
    fn drop(&mut self) {
        let mut state = self.registry.0.lock().unwrap();
        if state
            .owners
            .remove(&self.id)
            .is_some_and(|set| !set.is_empty())
        {
            state.publish();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlapping_owners_only_notify_on_union_changes() {
        let registry = SessionVisibility::default();
        let mut visible = registry.subscribe();
        let mut old = registry.open();
        let mut new = registry.open();

        assert!(old.replace(vec!["chat".into()]));
        assert!(visible.has_changed().unwrap());
        assert!(visible.borrow_and_update().contains("chat"));
        assert!(new.replace(vec!["chat".into()]));
        drop(old);
        assert!(!visible.has_changed().unwrap());

        assert!(!new.replace(vec!["oversized".into(); MAX_VISIBLE_SESSIONS + 1]));
        assert!(!visible.has_changed().unwrap());
        drop(new);
        assert!(visible.has_changed().unwrap());
        assert!(visible.borrow().is_empty());
    }
}
