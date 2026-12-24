use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use cairn_db::turso::params;

use super::preparation::{OUTCOME_EXPORT_PENDING, OUTCOME_EXPORT_SUPERSEDED};
use crate::orchestrator::{Orchestrator, StoreLockClass};
use cairn_core_base::storage::{LocalDb, RowExt};

pub(crate) const UPKEEP_INTERVAL: Duration = Duration::from_secs(30);

const RESERVATION_WAIT: Duration = Duration::from_secs(10);
const LOCK_WAIT: Duration = Duration::from_secs(10);

pub(crate) const RETIRED: &str = "retired:";

#[derive(Default)]
#[doc(hidden)]
pub struct LegacyQueue {
    captured: tokio::sync::Mutex<HashMap<usize, HashSet<String>>>,
}

impl LegacyQueue {
    async fn remaining(&self, db: &Arc<LocalDb>) -> Result<HashSet<String>, String> {
        let key = Arc::as_ptr(db) as usize;
        let mut captured = self.captured.lock().await;
        if let Some(ids) = captured.get(&key) {
            return Ok(ids.clone());
        }
        let ids = capture_legacy_intents(db).await?;
        if !ids.is_empty() {
            log::info!(
                "legacy reconcile retirement captured {} queued base-scoped intent(s)",
                ids.len()
            );
        }
        captured.insert(key, ids.clone());
        Ok(ids)
    }

    async fn settled(&self, db: &Arc<LocalDb>, ids: &[String]) {
        if let Some(remaining) = self
            .captured
            .lock()
            .await
            .get_mut(&(Arc::as_ptr(db) as usize))
        {
            for id in ids {
                remaining.remove(id);
            }
        }
    }
}

#[doc(hidden)]
pub async fn upkeep_pass(orch: &Orchestrator, queue: &LegacyQueue) -> bool {
    let mut complete = true;
    for db in orch.db.all_dbs().await {
        crate::orchestrator::branch_recovery::run_due_recoveries(orch, &db).await;
        match queue.remaining(&db).await {
            Ok(ids) if !ids.is_empty() => {
                let (_, settled) = retire_legacy_reconcile_intents(orch, &db, &ids).await;
                queue.settled(&db, &settled).await;
                if !queue.remaining(&db).await.is_ok_and(|left| left.is_empty()) {
                    complete = false;
                }
            }
            Ok(_) => {}
            Err(error) => {
                complete = false;
                log::warn!("legacy reconcile retirement could not capture queued intents: {error}")
            }
        }
        super::retry_pending_materializations(orch, &db).await;
    }
    complete
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RetirementReport {
    pub(crate) retired: usize,
    pub(crate) export_recovery: usize,
    pub(crate) deferred: usize,
}

pub(crate) async fn capture_legacy_intents(db: &LocalDb) -> Result<HashSet<String>, String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id FROM jj_reconcile_intents WHERE status IN ('pending', 'running')",
                    (),
                )
                .await?;
            let mut ids = HashSet::new();
            while let Some(row) = rows.next().await? {
                ids.insert(row.text(0)?);
            }
            Ok(ids)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn retire_legacy_reconcile_intents(
    orch: &Orchestrator,
    db: &LocalDb,
    captured: &HashSet<String>,
) -> (RetirementReport, Vec<String>) {
    let mut report = RetirementReport::default();
    let mut settled = Vec::new();
    let intents = match load_open(db).await {
        Ok(intents) => intents,
        Err(error) => {
            log::warn!("legacy reconcile retirement could not list queued intents: {error}");
            return (report, settled);
        }
    };
    let open: HashSet<&str> = intents.iter().map(|intent| intent.id.as_str()).collect();
    settled.extend(
        captured
            .iter()
            .filter(|id| !open.contains(id.as_str()))
            .cloned(),
    );
    for intent in intents
        .iter()
        .filter(|intent| captured.contains(&intent.id))
    {
        match retire_intent(orch, db, intent).await {
            Ok(retired) => {
                if let Some(exports) = retired {
                    report.retired += 1;
                    report.export_recovery += exports;
                }
                settled.push(intent.id.clone());
            }
            Err(error) => {
                report.deferred += 1;
                log::warn!(
                    "legacy reconcile intent {} ({} at {}) stays queued for the next upkeep \
                     pass: {error}",
                    intent.id,
                    intent.target_branch,
                    intent.destination_commit
                );
            }
        }
    }
    if report != RetirementReport::default() {
        log::info!(
            "legacy reconcile retirement: {} intent(s) superseded without replay, {} branch \
             export(s) left for exact-branch recovery, {} deferred",
            report.retired,
            report.export_recovery,
            report.deferred
        );
    }
    (report, settled)
}

#[derive(Debug)]
struct LegacyIntent {
    id: String,
    store_path: String,
    target_branch: String,
    destination_commit: String,
    status: String,
    held_descendant: bool,
}

impl LegacyIntent {
    fn held_descendants(&self, items: &[LegacyItem]) -> Vec<String> {
        if !self.held_descendant {
            return Vec::new();
        }
        if items.is_empty() {
            return vec![format!(
                "held-descendant intent {} for parent `{}` at {} named no branch",
                self.id, self.target_branch, self.destination_commit
            )];
        }
        items
            .iter()
            .map(|item| {
                format!(
                    "held descendant `{}` of parent `{}` at {} (session {}, {})",
                    item.bookmark,
                    self.target_branch,
                    self.destination_commit,
                    self.id,
                    if item.open_session {
                        "open"
                    } else {
                        "no open session"
                    }
                )
            })
            .collect()
    }
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct LegacyItem {
    #[doc(hidden)]
    pub bookmark: String,
    #[doc(hidden)]
    pub status: String,
    #[doc(hidden)]
    pub outcome_kind: Option<String>,
    #[doc(hidden)]
    pub observed_tip: Option<String>,
    #[doc(hidden)]
    pub open_session: bool,
    #[doc(hidden)]
    pub replay_requested: bool,
}

impl LegacyItem {
    fn accepted_install(&self) -> bool {
        self.status == "graph_moved"
            && matches!(
                self.outcome_kind.as_deref(),
                Some("rebased_clean" | "silent")
            )
    }

    fn unfinished(&self) -> bool {
        matches!(self.status.as_str(), "pending" | "running")
    }

    #[doc(hidden)]
    pub fn inspected(&self) -> bool {
        !self.open_session
            && (self.accepted_install() || (self.unfinished() && !self.replay_requested))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct Settlement {
    #[doc(hidden)]
    pub outcome: &'static str,
    #[doc(hidden)]
    pub observed_tip: String,
    #[doc(hidden)]
    pub status: Option<&'static str>,
    note: String,
}

#[doc(hidden)]
pub fn settle(item: &LegacyItem, head: Option<&str>) -> Option<Settlement> {
    let head = head?;
    let observed = item.observed_tip.as_deref();
    let was = |what: &str| {
        format!(
            "{RETIRED} legacy {what} (item {}, outcome {}, observed {}); literal head {head}",
            item.status,
            item.outcome_kind.as_deref().unwrap_or("none"),
            observed.unwrap_or("none"),
        )
    };
    if item.accepted_install() {
        return Some(match observed {
            Some(installed) if installed != head => Settlement {
                outcome: OUTCOME_EXPORT_SUPERSEDED,
                observed_tip: installed.to_string(),
                status: Some("completed"),
                note: was("install was superseded by a later operation, which owns its export"),
            },
            _ => Settlement {
                outcome: OUTCOME_EXPORT_PENDING,
                observed_tip: head.to_string(),
                status: Some("completed"),
                note: was(
                    "install is the literal head; its export is re-verified at the next demand",
                ),
            },
        });
    }
    if item.unfinished() && observed != Some(head) {
        return Some(Settlement {
            outcome: OUTCOME_EXPORT_PENDING,
            observed_tip: head.to_string(),
            status: None,
            note: was(
                "work was unfinished and the head moved; its export is re-verified at the next \
                 demand",
            ),
        });
    }
    None
}

async fn load_open(db: &LocalDb) -> Result<Vec<LegacyIntent>, String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, store_path, target_branch, destination_commit, status,
                            COALESCE(trigger_sources_json, '') LIKE '%\"held_descendant\"%'
                       FROM jj_reconcile_intents
                      WHERE status IN ('pending', 'running')
                      ORDER BY created_at",
                    (),
                )
                .await?;
            let mut intents = Vec::new();
            while let Some(row) = rows.next().await? {
                intents.push(LegacyIntent {
                    id: row.text(0)?,
                    store_path: row.text(1)?,
                    target_branch: row.text(2)?,
                    destination_commit: row.text(3)?,
                    status: row.text(4)?,
                    held_descendant: row.get::<i64>(5)? != 0,
                });
            }
            Ok(intents)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn load_items(db: &LocalDb, intent_id: &str) -> Result<Vec<LegacyItem>, String> {
    let intent_id = intent_id.to_string();
    db.read(move |conn| {
        let intent_id = intent_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT bookmark, status, outcome_kind, observed_tip,
                            COALESCE(resolution_state, '') = 'open',
                            replay_requested_at IS NOT NULL
                       FROM jj_reconcile_items WHERE intent_id = ?1",
                    (intent_id.as_str(),),
                )
                .await?;
            let mut items = Vec::new();
            while let Some(row) = rows.next().await? {
                items.push(LegacyItem {
                    bookmark: row.text(0)?,
                    status: row.text(1)?,
                    outcome_kind: row.opt_text(2)?,
                    observed_tip: row.opt_text(3)?,
                    open_session: row.get::<i64>(4)? != 0,
                    replay_requested: row.get::<i64>(5)? != 0,
                });
            }
            Ok(items)
        })
    })
    .await
    .map_err(|error| format!("read items: {error}"))
}

async fn literal_head(store: &std::path::Path, branch: &str) -> Result<Option<String>, String> {
    match cairn_vcs::resolve_coordinate(store, branch).await {
        Ok(head) => Ok(Some(head)),
        Err(cairn_vcs::CoordinateResolutionError::Absent { .. }) => Ok(None),
        Err(error) => Err(format!("`{branch}` cannot be read literally: {error}")),
    }
}

async fn retire_intent(
    orch: &Orchestrator,
    db: &LocalDb,
    intent: &LegacyIntent,
) -> Result<Option<usize>, String> {
    let items = load_items(db, &intent.id).await?;
    let held = intent.held_descendants(&items);
    let inspected: Vec<LegacyItem> = items.into_iter().filter(LegacyItem::inspected).collect();
    let store = PathBuf::from(&intent.store_path);
    let purpose = format!("retire legacy reconcile intent {}", intent.id);
    let names: Vec<&str> = inspected
        .iter()
        .map(|item| item.bookmark.as_str())
        .collect();
    let _reservation = if names.is_empty() {
        None
    } else {
        Some(
            orch.reserve_branches(&store, &names, &purpose, RESERVATION_WAIT)
                .await?,
        )
    };
    let guard = orch
        .acquire_jj_store_lock_with_timeout(
            &store,
            StoreLockClass::Background,
            purpose.clone(),
            Some(LOCK_WAIT),
        )
        .await
        .map_err(|crate::orchestrator::StoreLockTimedOut| {
            format!("the store writer lock stayed busy for {LOCK_WAIT:?}")
        })?;

    let mut heads = HashMap::new();
    if store.exists() {
        let _phase = guard.phase("read literal heads");
        for name in &names {
            heads.insert(name.to_string(), literal_head(&store, name).await?);
        }
    }

    let settlements: Vec<(String, Settlement)> = inspected
        .iter()
        .filter_map(|item| {
            let head = heads.get(&item.bookmark).and_then(Option::as_deref);
            settle(item, head).map(|settled| (item.bookmark.clone(), settled))
        })
        .collect();
    let exports = settlements
        .iter()
        .filter(|(_, settled)| settled.outcome == OUTCOME_EXPORT_PENDING)
        .count();
    let mut diagnostic = format!(
        "{RETIRED} base advance is lazy; this {} base-scoped replay of `{}` at {} was \
         superseded at upgrade without expanding it into branches. Each branch is carried \
         onto its base at its own next commit, requested check or run, or merge.",
        intent.status, intent.target_branch, intent.destination_commit
    );
    if !held.is_empty() {
        diagnostic.push_str(&format!(
            " It superseded with it: {}. Each is held again by its parent's own open conflict \
             session at its next demand.",
            held.join("; ")
        ));
    }
    let intent_id = intent.id.clone();
    let now = chrono::Utc::now().timestamp();
    // WHY: No writer may move an inspected head between the literal read and the record.
    let retired = db
        .write(move |conn| {
            let (intent_id, diagnostic, settlements) =
                (intent_id.clone(), diagnostic.clone(), settlements.clone());
            Box::pin(async move {
                let changed = conn
                    .execute(
                        "UPDATE jj_reconcile_intents
                            SET status = 'superseded', lease_owner = NULL,
                                lease_expires_at = NULL, updated_at = ?3,
                                last_diagnostic = CASE
                                  WHEN COALESCE(last_diagnostic, '') = '' THEN ?2
                                  ELSE ?2 || char(10) || last_diagnostic END
                          WHERE id = ?1 AND status IN ('pending', 'running')",
                        params![intent_id.as_str(), diagnostic.as_str(), now],
                    )
                    .await?;
                if changed == 0 {
                    return Ok(false);
                }
                for (bookmark, settled) in &settlements {
                    conn.execute(
                        "UPDATE jj_reconcile_items
                            SET outcome_kind = ?3, observed_tip = ?4,
                                status = COALESCE(?5, status), updated_at = ?7,
                                last_diagnostic = CASE
                                  WHEN COALESCE(last_diagnostic, '') = '' THEN ?6
                                  ELSE ?6 || char(10) || last_diagnostic END
                          WHERE intent_id = ?1 AND bookmark = ?2",
                        params![
                            intent_id.as_str(),
                            bookmark.as_str(),
                            settled.outcome,
                            settled.observed_tip.as_str(),
                            settled.status,
                            settled.note.as_str(),
                            now
                        ],
                    )
                    .await?;
                }
                Ok(true)
            })
        })
        .await
        .map_err(|error| format!("record retirement: {error}"))?;
    drop(guard);
    if retired {
        for line in &held {
            log::warn!(
                "legacy reconcile retirement superseded intent {}: {line}",
                intent.id
            );
        }
    }
    Ok(retired.then_some(exports))
}
