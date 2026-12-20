//! Where a committed stored-status change becomes a frame.
//!
//! `cairn_db::stored_status` setters schedule an announcement on the
//! transaction that changed a stored value; once it commits, the database's
//! announcement route, which this host points at its own emitter, emits the
//! projection's transport event for that project, and the frontend maps it to
//! the query that reads it. A rolled back or retried transaction announces
//! nothing. Each database routes to the host that owns it, so a process
//! running several hosts never hands one host's change to another.

use std::sync::{Arc, Mutex, Weak};

use cairn_core_base::db::DbState;
use cairn_core_base::services::EventEmitter;

/// The emitter for announcements no transaction carries (a headline expiring,
/// the thread stores finishing their warm-up). Thread stores are a process-wide
/// facility, so these go to the latest host to install.
static EMITTER: Mutex<Option<Weak<dyn EventEmitter>>> = Mutex::new(None);

/// Route `db`'s committed stored-status announcements, and the transactionless
/// ones, to `emitter`. The route holds the emitter weakly, so a dropped runner
/// announces nothing.
pub(crate) fn install(db: &DbState, emitter: &Arc<dyn EventEmitter>) {
    if let Ok(mut slot) = EMITTER.lock() {
        *slot = Some(Arc::downgrade(emitter));
    }
    let routed = Arc::downgrade(emitter);
    db.route_announcements(Arc::new(move |projection: &str, project_id: &str| {
        if let Some(emitter) = routed.upgrade() {
            emit(emitter.as_ref(), projection, project_id);
        }
    }));
}

/// Emit `projection`'s change frame for `project_id` now, for a change no
/// transaction carries.
pub(crate) fn announce(projection: &str, project_id: &str) {
    let emitter = EMITTER
        .lock()
        .ok()
        .and_then(|slot| slot.as_ref().and_then(Weak::upgrade));
    if let Some(emitter) = emitter {
        emit(emitter.as_ref(), projection, project_id);
    }
}

fn emit(emitter: &dyn EventEmitter, projection: &str, project_id: &str) {
    if projection == cairn_db::storage::merge_queue::CHANGED_PROJECTION {
        let _ = emitter.emit(
            "merge-queue-changed",
            serde_json::json!({ "projectId": project_id }),
        );
        return;
    }
    let _ = emitter.emit(
        "db-change",
        crate::notify::projection_published_db_change(projection, project_id),
    );
}
