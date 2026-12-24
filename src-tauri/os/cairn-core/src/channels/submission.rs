use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use tokio::sync::Notify;

type AgentMessageWakes = HashMap<&'static str, Arc<Notify>>;

fn agent_message_wakes() -> &'static Mutex<AgentMessageWakes> {
    static WAKES: OnceLock<Mutex<AgentMessageWakes>> = OnceLock::new();
    WAKES.get_or_init(Mutex::default)
}

pub fn register(provider: &'static str, notify: Arc<Notify>) {
    agent_message_wakes()
        .lock()
        .expect("agent message wakes poisoned")
        .insert(provider, notify);
}

pub fn unregister(provider: &str) {
    agent_message_wakes()
        .lock()
        .expect("agent message wakes poisoned")
        .remove(provider);
}

pub fn wake(provider: &str) {
    if let Some(notify) = agent_message_wakes()
        .lock()
        .expect("agent message wakes poisoned")
        .get(provider)
    {
        notify.notify_one();
    }
}
