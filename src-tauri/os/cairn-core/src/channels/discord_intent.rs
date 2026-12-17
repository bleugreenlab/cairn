//! Durable Discord surface intent written by the issue lifecycle.

use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;

pub fn canonical_target(uri: &str) -> Result<String, String> {
    let uri = cairn_uri::canonicalize_uri_identity(uri);
    if uri == "cairn:~" || uri.starts_with("cairn:~/") || uri.starts_with("cairn:@") {
        Err("deictic Discord target must be resolved before persistence".into())
    } else {
        Ok(uri)
    }
}

pub async fn request_issue_lock(
    db: &LocalDb,
    guild_id: u64,
    target_uri: &str,
    now: i64,
) -> Result<bool, String> {
    let target = canonical_target(target_uri)?;
    db.execute(
        "UPDATE discord_surface SET desired_state = 'locked', next_attempt_at = 0, updated_at = ?3
         WHERE guild_id = ?1 AND surface_kind = 'issue_thread' AND target_uri = ?2
           AND desired_state = 'active'",
        params![guild_id.to_string(), target, now],
    )
    .await
    .map(|changed| changed == 1)
    .map_err(|error| error.to_string())
}
