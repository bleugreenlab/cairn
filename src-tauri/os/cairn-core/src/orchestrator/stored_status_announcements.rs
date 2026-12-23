use std::sync::{Arc, Mutex, Weak};

use cairn_core_base::db::DbState;
use cairn_core_base::services::EventEmitter;

static EMITTER: Mutex<Option<Weak<dyn EventEmitter>>> = Mutex::new(None);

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
