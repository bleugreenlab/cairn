use std::collections::HashSet;
use std::sync::{LazyLock, Mutex};

use cairn_core_base::storage::{DbResult, TrackedConnection};
use cairn_db::storage::upstream_contributions as store;

use crate::transitions::Resolution;

static ATTEMPTS: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(|| Mutex::new(HashSet::new()));

pub struct SettlementAttempt {
    pub holder: String,
}

impl SettlementAttempt {
    pub fn begin() -> Self {
        let holder = uuid::Uuid::new_v4().to_string();
        ATTEMPTS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(holder.clone());
        Self { holder }
    }
}

impl Drop for SettlementAttempt {
    fn drop(&mut self) {
        ATTEMPTS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.holder);
    }
}

fn attempt_is_live(holder: &str) -> bool {
    ATTEMPTS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .contains(holder)
}

pub async fn apply_cairn_resolution_conn(
    conn: &TrackedConnection,
    issue_id: &str,
    resolution: Resolution,
    at_ms: i64,
) -> DbResult<()> {
    let status = match resolution {
        Resolution::Done => "done",
        Resolution::Closed => "closed",
        Resolution::Merged => return Ok(()),
    };
    for intent in store::held_intents_conn(conn, issue_id).await? {
        if intent.status == status && attempt_is_live(&intent.holder) {
            // WHY: the issue must never resolve without its settlement: failing rolls the
            // resolving write back and leaves the intent pending, rather than losing Cairn's
            // record and the filer's notice.
            if !store::apply_settlement_conn(conn, &intent.settlement_id, &intent.holder, at_ms)
                .await?
            {
                return Err(cairn_db::storage::DbError::internal(format!(
                    "upstream contribution settlement {} was not applied by the write \
                     resolving {issue_id}",
                    intent.settlement_id
                )));
            }
        }
    }
    Ok(())
}
