pub mod inventory;
pub mod rebuild;
pub mod revoke;
pub mod rotation;
pub mod sink;
pub mod store;

use cairn_common::security::{registry, SecretCategory, SecretId};
use cairn_db::storage::{quarantine, DbResult, LocalDb};

pub use inventory::{AffectedRecord, Inventory, InventoryRoots};
pub use revoke::{RevocationFailure, Revoked};
pub use rotation::{rotation_hook, RotationHook};
pub use sink::{Disposition, Gate, Reach, RecordClass, SinkKind, ALL_SINKS};
pub use store::{DiscoveredVia, IncidentRecord, IncidentStatus};

const SYSTEM_ACTOR: &str = "system";

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Disclosure {
    pub secret_id: SecretId,
    pub category: Option<SecretCategory>,
    pub discovered_via: DiscoveredVia,
    pub crossing: Option<String>,
    pub note: Option<String>,
}

impl Disclosure {
    pub fn from_crossing(
        secret_id: SecretId,
        category: Option<SecretCategory>,
        crossing: &str,
    ) -> Self {
        Self {
            secret_id,
            category,
            discovered_via: DiscoveredVia::Crossing,
            crossing: Some(crossing.to_string()),
            note: None,
        }
    }

    pub fn declared(secret_id: SecretId, note: Option<String>) -> Self {
        Self {
            secret_id,
            category: None,
            discovered_via: DiscoveredVia::Declared,
            crossing: None,
            note,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Response {
    pub incident_id: String,
    pub revoked: Revoked,
    pub inventory: Inventory,
    pub quarantined: usize,
    pub reported: usize,
    pub purged: usize,
    pub invalidated: usize,
    pub rotation: RotationHook,
}

impl Response {
    pub fn found_nothing(&self) -> bool {
        self.inventory.records.is_empty()
    }

    pub fn leaves_records_served(&self) -> bool {
        self.reported > 0
    }
}

pub async fn respond(db: &LocalDb, disclosure: &Disclosure) -> DbResult<Response> {
    respond_in(db, disclosure, &InventoryRoots::host()).await
}

pub async fn respond_in(
    db: &LocalDb,
    disclosure: &Disclosure,
    roots: &InventoryRoots,
) -> DbResult<Response> {
    let at = now();
    let secret_id = &disclosure.secret_id;

    let incident_id = store::open_incident(
        db,
        secret_id.as_str(),
        disclosure.category.map(|category| category.as_str()),
        disclosure.discovered_via,
        disclosure.crossing.as_deref(),
        disclosure.note.as_deref(),
        at,
    )
    .await?;

    let revoked = revoke::revoke_authority(db, secret_id).await;
    store::record_revocation(db, &incident_id, revoked.leases, revoked.grants, at).await?;
    store::journal(
        db,
        &incident_id,
        "revoke",
        SYSTEM_ACTOR,
        Some(&format!(
            "{} lease(s), {} grant(s) across scopes: {}",
            revoked.leases,
            revoked.grants,
            if revoked.scopes.is_empty() {
                "none recorded".to_string()
            } else {
                revoked.scopes.join(", ")
            }
        )),
        at,
    )
    .await?;

    if !revoked.failures.is_empty() {
        store::set_status(db, &incident_id, IncidentStatus::ActionRequired, at).await?;
        let detail = revoked
            .failures
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ");
        store::journal(
            db,
            &incident_id,
            "revocation_incomplete",
            SYSTEM_ACTOR,
            Some(&detail),
            at,
        )
        .await?;
    }

    let snapshot = registry().snapshot();
    let inventory = inventory::take_inventory_in(db, &snapshot, secret_id, roots).await?;
    if revoked.failures.is_empty() {
        store::set_status(db, &incident_id, IncidentStatus::Inventoried, at).await?;
    }
    store::journal(
        db,
        &incident_id,
        "inventory",
        SYSTEM_ACTOR,
        Some(&format!(
            "{} record(s), {} occurrence(s), across: {}",
            inventory.records.len(),
            inventory.total_occurrences(),
            sink_list(&inventory)
        )),
        at,
    )
    .await?;

    let mut quarantined = 0;
    let mut reported = 0;
    for record in &inventory.records {
        let mut disposition = record.sink.record_class().disposition();
        if disposition == Disposition::Quarantined && record.sink.gate() != Gate::Withholds {
            disposition = Disposition::Reported;
        }
        match disposition {
            Disposition::Quarantined => {
                quarantine::quarantine_record(
                    db,
                    record.sink.as_str(),
                    &record.locator,
                    &incident_id,
                    at,
                )
                .await?;
                quarantined += 1;
            }
            Disposition::Reported => reported += 1,
            _ => {}
        }
        store::record_affected(db, &incident_id, record, disposition, true, at).await?;
    }

    let purged = rebuild::purge_ephemeral(db, &inventory.records).await;
    let rebuilt = rebuild::rebuild_derived(db, &inventory).await;

    store::journal(
        db,
        &incident_id,
        "contain",
        SYSTEM_ACTOR,
        Some(&format!(
            "{quarantined} withheld, {reported} reported but still served, {purged} purged, \
             {} derived row(s) invalidated ({})",
            rebuilt.invalidated,
            if rebuilt.sinks.is_empty() {
                "none".to_string()
            } else {
                rebuilt.sinks.join(", ")
            }
        )),
        at,
    )
    .await?;
    let status = if reported > 0 || !revoked.failures.is_empty() {
        IncidentStatus::ActionRequired
    } else {
        IncidentStatus::Contained
    };
    store::set_status(db, &incident_id, status, at).await?;

    let rotation = rotation::rotation_hook(secret_id, disclosure.category);
    store::journal(
        db,
        &incident_id,
        "rotation_required",
        SYSTEM_ACTOR,
        Some(&format!(
            "provider {}, configured at {}",
            rotation.provider, rotation.configured_at
        )),
        at,
    )
    .await?;

    log::warn!(
        "disclosure incident {incident_id} for {secret_id}: revoked {} lease(s) and {} grant(s), {} revocation failure(s); \
         withheld {quarantined} record(s), {reported} still served in ungated stores, purged \
         {purged}, invalidated {}; rotation required at {}",
        revoked.leases,
        revoked.grants,
        revoked.failures.len(),
        rebuilt.invalidated,
        rotation.provider,
    );

    Ok(Response {
        incident_id,
        revoked,
        inventory,
        quarantined,
        reported,
        purged,
        invalidated: rebuilt.invalidated,
        rotation,
    })
}

pub async fn release(
    db: &LocalDb,
    incident_id: &str,
    sink: SinkKind,
    locator: &str,
    actor: &str,
) -> DbResult<bool> {
    let at = now();
    let released = quarantine::release_record(db, sink.as_str(), locator, actor, at).await?;
    if released {
        // WHY: a pack written while the event was withheld holds the notice, not its content,
        // so its catalog row is dropped for the next pack pass to rebuild from the hot rows.
        let repack = match sink {
            SinkKind::TranscriptEvent | SinkKind::HistoryPack => {
                cairn_db::storage::history_pack::catalog::invalidate_for_event(db, locator).await?
            }
            _ => None,
        };
        let detail = match repack {
            Some(scope) => {
                format!("{sink} {locator}; history pack of {scope} to be rebuilt")
            }
            None => format!("{sink} {locator}"),
        };
        store::journal(db, incident_id, "release", actor, Some(&detail), at).await?;
    }
    Ok(released)
}

pub async fn confirm_rotation(db: &LocalDb, incident_id: &str, actor: &str) -> DbResult<bool> {
    store::confirm_rotation(db, incident_id, actor, now()).await
}

pub async fn arm_quarantine(db: &LocalDb) -> DbResult<usize> {
    let count = quarantine::quarantine().refresh(db).await?;
    if count > 0 {
        log::info!("quarantine armed: {count} record(s) withheld from serving");
    }
    Ok(count)
}

fn sink_list(inventory: &Inventory) -> String {
    let sinks = inventory.affected_sinks();
    if sinks.is_empty() {
        return "no store".to_string();
    }
    sinks
        .iter()
        .map(|sink| sink.label())
        .collect::<Vec<_>>()
        .join(", ")
}
