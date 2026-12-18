pub mod anchors;
pub mod candidates;
pub mod digest;
pub mod dismissal;
pub mod events;
pub mod judge;
pub mod vectors;
pub(crate) mod wake;
pub(crate) mod worker;

#[cfg(test)]
mod tests;

use std::time::Duration;

pub use dismissal::{dismiss, Dismissal, Dismissed};
pub use vectors::tenet_embed_text;
pub use worker::{judgement, spawn};

pub const EVIDENCE_TABLE: &str = "tenet_evidence";

pub const KNN_K: usize = 5;
pub const KNN_FLOOR: f32 = 0.55;
pub const CONFIDENCE_FLOOR: f64 = 0.7;
pub const RETIRE_FLOOR: f64 = 0.85;
pub const RETIRE_CANDIDATES_MAX: usize = 16;
pub const TERM_REACH: usize = 4;
pub const TERM_REACH_ALL: usize = 8;
pub const COMMON_TERM_SHARE: f64 = 0.05;
pub const COMMON_TERM_MIN: usize = 10;
pub const DIGEST_CHARS: usize = 2500;
pub const DIGEST_WAIT_SECS: i64 = 15 * 60;
pub const WAKE_THRESHOLD: f64 = 1.2;
pub const HALF_LIFE_DAYS: f64 = 30.0;
pub const WAKE_SETTLE_SECS: i64 = 120;
pub const MAX_ATTEMPTS: i64 = 5;
pub const EVENT_TEXT_CHARS: usize = 4000;
pub const EMBED_CHUNK: usize = 64;
pub const SWEEP_INTERVAL: Duration = Duration::from_secs(60);
pub const BACKOFF_SECS: [i64; 4] = [60, 300, 1800, 7200];
pub const RECENT_EVIDENCE_SECS: i64 = 14 * 86_400;

pub fn stable_id(prefix: &str, key: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(format!("{prefix}:{key}").as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_custom_bytes(bytes)
        .into_uuid()
        .to_string()
}

pub(crate) fn cap_chars(mut text: String, max: usize) -> String {
    if let Some((index, _)) = text.char_indices().nth(max) {
        text.truncate(index);
    }
    text
}

pub fn utc_date(at: i64, format: &str) -> String {
    chrono::DateTime::from_timestamp(at, 0)
        .map(|date| date.format(format).to_string())
        .unwrap_or_else(|| at.to_string())
}

pub(crate) fn emit_evidence_changed(
    emitter: &dyn cairn_core_base::services::EventEmitter,
    action: &str,
) {
    if let Err(error) = emitter.emit(
        "db-change",
        serde_json::json!({"table": EVIDENCE_TABLE, "action": action}),
    ) {
        tracing::warn!(%error, "failed to emit tenet_evidence db-change notification");
    }
}
