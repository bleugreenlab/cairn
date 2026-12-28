use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use serde_json::Value;

#[derive(Default)]
pub struct ThreadProgress {
    threads: Mutex<HashMap<String, Progress>>,
}

struct Progress {
    last: Instant,
    open_tools: HashSet<String>,
}

impl ThreadProgress {
    fn threads(&self) -> MutexGuard<'_, HashMap<String, Progress>> {
        self.threads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn touch(&self, thread_id: &str) {
        let now = Instant::now();
        self.threads()
            .entry(thread_id.to_string())
            .or_insert_with(|| Progress {
                last: now,
                open_tools: HashSet::new(),
            })
            .last = now;
    }

    pub(crate) fn note(&self, thread_id: &str, message: &Value) {
        let method = message.get("method").and_then(Value::as_str).unwrap_or("");
        if !(method.starts_with("item/") || method.starts_with("turn/") || method == "error") {
            return;
        }
        self.touch(thread_id);
        let mut threads = self.threads();
        let Some(progress) = threads.get_mut(thread_id) else {
            return;
        };
        match method {
            "turn/started" | "turn/completed" | "turn/aborted" => progress.open_tools.clear(),
            "item/started" | "item/completed" => {
                let Some(id) = message.pointer("/params/item/id").and_then(Value::as_str) else {
                    return;
                };
                if method == "item/completed" {
                    progress.open_tools.remove(id);
                } else if is_tool(message) {
                    progress.open_tools.insert(id.to_string());
                }
            }
            _ => {}
        }
    }

    pub(crate) fn forget(&self, thread_id: &str) {
        self.threads().remove(thread_id);
    }

    // WHY: a running tool may be silent for as long as it likes, so it has no silence to measure.
    pub fn silent_for(&self, thread_id: &str) -> Option<Duration> {
        self.threads()
            .get(thread_id)
            .filter(|progress| progress.open_tools.is_empty())
            .map(|progress| progress.last.elapsed())
    }
}

fn is_tool(message: &Value) -> bool {
    matches!(
        message.pointer("/params/item/type").and_then(Value::as_str),
        Some("commandExecution" | "fileChange" | "mcpToolCall")
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn item(method: &str, kind: &str) -> Value {
        json!({"method": method, "params": {"item": {"id": "i", "type": kind}}})
    }

    #[test]
    fn only_work_resets_the_silence_and_an_open_tool_has_none() {
        let progress = ThreadProgress::default();
        assert_eq!(progress.silent_for("t"), None, "nothing was observed");
        progress.note("t", &json!({"method": "turn/started"}));
        std::thread::sleep(Duration::from_millis(30));
        progress.note("t", &json!({"method": "thread/tokenUsage/updated"}));
        assert!(progress.silent_for("t").unwrap() >= Duration::from_millis(30));

        progress.note("t", &item("item/started", "reasoning"));
        assert!(progress.silent_for("t").unwrap() < Duration::from_millis(30));
        progress.note("t", &item("item/started", "mcpToolCall"));
        assert_eq!(progress.silent_for("t"), None);
        progress.note("t", &item("item/completed", "mcpToolCall"));
        assert!(progress.silent_for("t").is_some());

        progress.note("t", &item("item/started", "commandExecution"));
        progress.note("t", &json!({"method": "turn/completed"}));
        assert!(progress.silent_for("t").is_some());
        progress.forget("t");
        assert_eq!(progress.silent_for("t"), None);
    }
}
