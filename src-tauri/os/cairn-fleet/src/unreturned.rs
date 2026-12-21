use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use cairn_common::executor_protocol::{UnreturnedUpdate, UpdateRestart};
use serde_json::Value;

pub const EXECUTOR_UPDATE_UNRETURNED: &str = "executor_update_unreturned";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateRecovery {
    pub executor_id: String,
    pub name: String,
    pub last_seen_unix_ms: Option<u64>,
    pub update: UnreturnedUpdate,
}

#[derive(Debug, Default)]
pub struct UpdateRecoveries {
    pending: Mutex<Vec<UpdateRecovery>>,
    arrived: Arc<tokio::sync::Notify>,
}

impl UpdateRecoveries {
    pub fn push(&self, recovery: UpdateRecovery) {
        self.pending.lock().unwrap().push(recovery);
        // WHY: `notify_one` keeps a permit when nobody waits yet, so a stranding
        // concluded between two of the holder's drains is not missed.
        self.arrived.notify_one();
    }

    pub fn take(&self) -> Vec<UpdateRecovery> {
        std::mem::take(&mut *self.pending.lock().unwrap())
    }

    pub fn arrived(&self) -> Arc<tokio::sync::Notify> {
        self.arrived.clone()
    }
}

fn ago(ms: u64) -> String {
    let seconds = ms / 1_000;
    let minutes = seconds / 60;
    if ms < 1_000 {
        format!("{ms}ms ago")
    } else if seconds < 60 {
        format!("{seconds}s ago")
    } else if minutes < 60 {
        format!("{minutes}m ago")
    } else {
        format!("{}h ago", minutes / 60)
    }
}

fn clock(unix_ms: u64) -> String {
    i64::try_from(unix_ms)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|at| at.format("%Y-%m-%d %H:%M UTC").to_string())
        .unwrap_or_else(|| format!("{unix_ms} ms"))
}

pub fn describe(
    update: &UnreturnedUpdate,
    last_seen_unix_ms: Option<u64>,
    now_unix_ms: u64,
) -> String {
    let seen = match last_seen_unix_ms {
        Some(seen) => format!("last seen {}", ago(now_unix_ms.saturating_sub(seen))),
        None => "not seen since this runner started".to_string(),
    };
    let mut line = format!(
        "did not return from the self-update to {} directed at {}; {seen}",
        update.build_id,
        clock(update.directed_at_unix_ms)
    );
    if let Some(restart) = &update.restart {
        line.push_str("; ");
        line.push_str(&restart_text(restart));
    }
    line
}

pub fn restart_text(restart: &UpdateRestart) -> String {
    format!(
        "restart attempted at {}: {}",
        clock(restart.attempted_at_unix_ms),
        restart.outcome.as_deref().unwrap_or("in progress")
    )
}

pub fn fact_fields(recovery: &UpdateRecovery) -> BTreeMap<String, Value> {
    let update = &recovery.update;
    let mut fields = BTreeMap::from([
        ("executor".to_string(), Value::String(recovery.name.clone())),
        (
            "executorId".to_string(),
            Value::String(recovery.executor_id.clone()),
        ),
        ("build".to_string(), Value::String(update.build_id.clone())),
        (
            "directedAt".to_string(),
            Value::String(clock(update.directed_at_unix_ms)),
        ),
        (
            "detailUri".to_string(),
            Value::String(format!("cairn://executors/{}", recovery.name)),
        ),
    ]);
    if let Some(seen) = recovery.last_seen_unix_ms {
        fields.insert("lastSeen".into(), Value::String(clock(seen)));
    }
    if let Some(restart) = &update.restart {
        fields.insert("restart".into(), Value::String(restart_text(restart)));
    }
    fields
}

#[cfg(test)]
mod tests {
    use super::*;

    const DIRECTED: u64 = 1_793_674_315_000;

    fn unreturned(restart: Option<UpdateRestart>) -> UnreturnedUpdate {
        UnreturnedUpdate {
            build_id: "content-v2:3ee6fabd".into(),
            directed_at_unix_ms: DIRECTED,
            concluded_at_unix_ms: DIRECTED + 25 * 60_000,
            restart,
        }
    }

    #[test]
    fn a_queued_stranding_survives_until_taken_and_signals_a_late_waiter() {
        let recoveries = UpdateRecoveries::default();
        let recovery = UpdateRecovery {
            executor_id: "id".into(),
            name: "bgsrv-win".into(),
            last_seen_unix_ms: Some(DIRECTED),
            update: unreturned(None),
        };
        recoveries.push(recovery.clone());
        let arrived = recoveries.arrived();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(1), arrived.notified())
                .await
                .expect("the permit was kept for a waiter that came later");
        });
        assert_eq!(recoveries.take(), [recovery]);
        assert!(recoveries.take().is_empty());
    }
}
