//! The operator's notices for this Mac's key: an enrollment no security key
//! vouched for, a pending forced removal, and how each recent forced removal
//! ended. All are workspace-wide entries in the notification center, derived
//! from the registry and the removals' committed state, so removing the key
//! resolves its notices with nothing else to clear, and a cancellation or
//! completion stays reported as resolved for
//! [`mac_keys::SETTLED_REMOVAL_SHOWN_MS`].
//!
//! Each waits on the operator: an unvouched enrollment he did not make is
//! removed, and a forced removal he did not request is cancelled with a
//! signature before its effective time. The phone push identity also
//! requires for both is not wired yet: the approvals contract carries no
//! intent for them.
//!
//! Holds are read synchronously, so the source carries the notices computed
//! at its last [`refresh`]; every Mac key change refreshes it, and so does
//! startup.

use std::sync::Arc;

use cairn_db::storage::mac_keys::{self, MacKeySummary, RemovalOutcome, SettledRemoval};
use cairn_db::storage::security_keys::{SecurityKeyScope, SecurityKeyState};
use cairn_db::storage::{DbResult, LocalDb};

use crate::notifications::{ExpectedRelease, Hold, HoldSource};
use crate::orchestrator::Orchestrator;

const SOURCE: &str = "mac_key";

struct Notices(Vec<Hold>);

impl HoldSource for Notices {
    fn name(&self) -> &'static str {
        SOURCE
    }

    fn holds(&self, _project_id: &str) -> Vec<Hold> {
        self.0.clone()
    }
}

fn utc(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|at| at.format("%Y-%m-%d %H:%M UTC").to_string())
        .unwrap_or_else(|| ms.to_string())
}

/// The notices the scope's active Mac key warrants, and a resolved one for
/// each recently settled forced removal: whether it was cancelled or took
/// effect is something the operator must hear either way.
pub(crate) fn notices(keys: &[MacKeySummary], settled: &[SettledRemoval]) -> Vec<Hold> {
    let mut holds: Vec<Hold> = settled
        .iter()
        .map(|removal| {
            let label = removal.label.as_str();
            Hold {
                id: format!("forced-removal:{}", removal.id),
                project_id: None,
                reason: match removal.outcome {
                    RemovalOutcome::Cancelled => format!(
                        "The forced removal of this Mac's key \"{label}\" was cancelled with a signature at {}.",
                        utc(removal.settled_at_ms)
                    ),
                    RemovalOutcome::Completed => format!(
                        "This Mac's key \"{label}\" was removed at {}: its forced removal took effect.",
                        utc(removal.settled_at_ms)
                    ),
                },
                expected_release: None,
                override_label: None,
                source_uri: None,
                opened_at: removal.requested_at_ms / 1000,
                released_at: Some(removal.settled_at_ms / 1000),
            }
        })
        .collect();
    for key in keys
        .iter()
        .filter(|key| key.state == SecurityKeyState::Active)
    {
        let label = key.label.as_str();
        if let Some(removal) = &key.forced_removal {
            holds.push(Hold {
                id: format!("forced-removal:{}", removal.id),
                project_id: None,
                reason: format!(
                    "This Mac's key \"{label}\" will be removed at {} on a request made with Touch ID or the Mac password. If you did not request it, cancel it in Settings → Access with this Mac's key or a security key. Until then, approvals with Touch ID or the Mac password alone stay refused.",
                    utc(removal.effective_at_ms)
                ),
                expected_release: Some(ExpectedRelease::At(removal.effective_at_ms / 1000)),
                override_label: None,
                source_uri: None,
                opened_at: removal.requested_at_ms / 1000,
                released_at: None,
            });
        }
        if !key.vouched {
            holds.push(Hold {
                id: format!("unvouched:{}", key.id.as_str()),
                project_id: None,
                reason: format!(
                    "This Mac's key \"{label}\" was enrolled with Touch ID or the Mac password alone, with no security key to vouch for it. If you did not enroll it, remove it in Settings → Access."
                ),
                expected_release: None,
                override_label: None,
                source_uri: None,
                opened_at: key.created_at_ms / 1000,
                released_at: None,
            });
        }
    }
    holds
}

/// The notices standing in `scope` now, after settling due forced removals.
pub async fn current(db: &LocalDb, scope: &SecurityKeyScope) -> DbResult<Vec<Hold>> {
    current_at(db, scope, mac_keys::now_ms()).await
}

pub(crate) async fn current_at(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    now: i64,
) -> DbResult<Vec<Hold>> {
    let scope = scope.clone();
    db.write(move |conn| {
        let scope = scope.clone();
        Box::pin(async move {
            mac_keys::settle_due_conn(conn, &scope, now).await?;
            let since = now - mac_keys::SETTLED_REMOVAL_SHOWN_MS;
            Ok(notices(
                &mac_keys::summaries_conn(conn, &scope).await?,
                &mac_keys::settled_removals_conn(conn, &scope, since).await?,
            ))
        })
    })
    .await
}

/// Recompute the notices and replace the registered source, which announces
/// the center's change.
pub async fn refresh(orch: &Orchestrator) {
    let holds = match super::local_verification::operator_scope(orch) {
        Ok(scope) => current(&orch.db.local, &scope).await,
        Err(error) => {
            log::warn!("this Mac's key notices have no scope: {error}");
            return;
        }
    };
    match holds {
        Ok(holds) => orch.register_hold_source(Arc::new(Notices(holds))),
        Err(error) => log::warn!("this Mac's key notices could not be read: {error}"),
    }
}
