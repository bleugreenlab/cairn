use cairn_attention::wakes::StableRecipient;

use crate::orchestrator::Orchestrator;

pub const HELD_HORIZON_MS: i64 = 7 * 24 * 60 * 60_000;

pub async fn rearm_held_wakes(orch: &Orchestrator, recipient: &StableRecipient) {
    let now = chrono::Utc::now().timestamp_millis();
    let rearmed = orch
        .db
        .local
        .execute(
            "UPDATE fact_log_wakes SET deliver_after = MIN(deliver_after, ?3)
              WHERE delivered_at IS NULL AND id IN (
                SELECT wake_id FROM delivery_receipts
                 WHERE recipient_kind = ?1 AND recipient_id = ?2 AND state = 'queued'
                   AND last_refusal IS NOT NULL AND wake_id IS NOT NULL)",
            cairn_db::turso::params![recipient.kind(), recipient.id(), now],
        )
        .await;
    match rearmed {
        Ok(0) => {}
        Ok(_) => orch.fact_log.notify.notify_one(),
        Err(error) => log::warn!(
            "could not re-arm held wakes of {}: {error}",
            recipient.key()
        ),
    }
}
