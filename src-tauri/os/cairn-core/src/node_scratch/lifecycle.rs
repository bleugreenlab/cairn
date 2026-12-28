use std::path::PathBuf;
use std::sync::Arc;

use cairn_common::executor_protocol::{ExecutorMessage, NodeScratchReplica};

use super::owner::{self, NodeScratch};
use crate::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::object_plane::ObjectPlaneState;
use cairn_fleet::{node_scratch::NodeScratchEvent, runtime::FleetRuntime};

#[derive(Clone)]
struct Lifecycle {
    db: Arc<DbState>,
    plane: Arc<ObjectPlaneState>,
    config_dir: PathBuf,
}

impl Lifecycle {
    fn of(orch: &Orchestrator) -> Self {
        Self {
            db: orch.db.clone(),
            plane: orch.object_plane.clone(),
            config_dir: orch.config_dir.clone(),
        }
    }
}

pub fn ensure_subscribed(orch: &Orchestrator) {
    if !orch.object_plane.scratch.claim_subscription() {
        return;
    }
    let lifecycle = Lifecycle::of(orch);
    orch.fleet
        .subscribe_node_scratch_events(move |fleet, event| {
            if let NodeScratchEvent::Advertised {
                executor_id,
                generation,
                replicas,
            } = &event
            {
                for replica in replicas {
                    lifecycle.plane.scratch.authorize(
                        executor_id,
                        *generation,
                        &replica.scratch_id,
                    );
                }
            }
            let Ok(runtime) = tokio::runtime::Handle::try_current() else {
                log::warn!("node scratch event arrived outside a runtime; dropped: {event:?}");
                return;
            };
            let lifecycle = lifecycle.clone();
            let fleet = fleet.clone();
            cairn_common::task::spawn_on(&runtime, async move {
                handle_event(&lifecycle, &fleet, event).await
            });
        });
}

async fn handle_event<H>(lifecycle: &Lifecycle, fleet: &FleetRuntime<H>, event: NodeScratchEvent) {
    match event {
        NodeScratchEvent::Advertised {
            executor_id,
            generation,
            replicas,
        } => reconcile_advertised(lifecycle, fleet, &executor_id, generation, &replicas).await,
        NodeScratchEvent::Deleted {
            executor_id,
            scratch_id,
        } => {
            let _ = owner::forget_replica(&lifecycle.db.local, &scratch_id, &executor_id).await;
            retire_tombstone(lifecycle, &scratch_id).await;
        }
    }
}

async fn reconcile_advertised<H>(
    lifecycle: &Lifecycle,
    fleet: &FleetRuntime<H>,
    executor_id: &str,
    generation: u64,
    replicas: &[NodeScratchReplica],
) {
    let local = &lifecycle.db.local;
    for replica in replicas {
        let scratch = match owner::load(local, &replica.scratch_id).await {
            Ok(scratch) => scratch,
            Err(error) => {
                log::warn!(
                    "reconcile node scratch {} on {executor_id}: {error}",
                    replica.scratch_id
                );
                continue;
            }
        };
        let Some(scratch) = scratch else {
            log::warn!(
                "leaving unknown node scratch {} on {executor_id} generation {generation} untouched; authority {} has no closure record",
                replica.scratch_id,
                lifecycle.config_dir.display()
            );
            continue;
        };
        if scratch.closed_at.is_some() {
            log::info!(
                "authority {} requesting deletion of closed node scratch {} of {} on {executor_id} generation {generation}",
                lifecycle.config_dir.display(), scratch.id, scratch.owner_uri
            );
            fleet.send_to_connected(
                executor_id,
                ExecutorMessage::DeleteNodeScratch {
                    scratch_id: replica.scratch_id.clone(),
                },
            );
            continue;
        }
        let known = owner::replicas(local, &scratch.id)
            .await
            .unwrap_or_default()
            .into_iter()
            .find(|known| known.executor_id == executor_id);
        let synced_written_bytes = match (&known, &replica.synced_commit) {
            (_, Some(synced)) if scratch.matches_head(Some(synced)) => scratch.written_bytes,
            (Some(known), Some(synced)) if known.synced_commit.as_ref() == Some(synced) => {
                known.synced_written_bytes
            }
            (Some(known), _) => known.synced_written_bytes,
            _ => 0,
        };
        let _ = owner::record_state(
            local,
            &scratch.id,
            executor_id,
            replica.synced_commit.as_deref(),
            synced_written_bytes,
            replica.dirty,
        )
        .await;
    }
}

async fn retire_tombstone(lifecycle: &Lifecycle, scratch_id: &str) {
    let local = &lifecycle.db.local;
    let remaining = owner::replicas(local, scratch_id)
        .await
        .map(|replicas| replicas.len())
        .unwrap_or(usize::MAX);
    if remaining == 0 {
        let scratch = match owner::load(local, scratch_id).await {
            Ok(Some(scratch)) if scratch.closed_at.is_some() => scratch,
            Ok(_) => return,
            Err(error) => {
                log::warn!("read closed node scratch {scratch_id}: {error}");
                return;
            }
        };
        let config_dir = lifecycle.config_dir.clone();
        let (project, id) = (scratch.project_id, scratch.id);
        match tokio::task::spawn_blocking(move || super::legacy::delete(&config_dir, &project, &id))
            .await
        {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                log::warn!("delete node scratch store {scratch_id}: {error}");
                return;
            }
            Err(error) => {
                log::warn!("delete node scratch store {scratch_id}: {error}");
                return;
            }
        }
        let _ = local
            .execute(
                "DELETE FROM node_scratches WHERE id = ?1 AND closed_at IS NOT NULL
                 AND NOT EXISTS (SELECT 1 FROM node_scratch_blob_pins WHERE scratch_id=?1 AND expires_at >= ?2)",
                (scratch_id.to_owned(), chrono::Utc::now().timestamp_millis()),
            )
            .await;
    }
}

pub async fn close_scratch(orch: &Orchestrator, scratch: &NodeScratch) {
    ensure_subscribed(orch);
    let lifecycle = Lifecycle::of(orch);
    let local = &lifecycle.db.local;
    let lock = lifecycle.plane.scratch.lock(&scratch.id);
    let held = lock.lock().await;
    let now = chrono::Utc::now().timestamp_millis();
    match cairn_db::storage::requests::close_unheld_node_scratch(local, &scratch.id, now).await {
        Ok(true) => {}
        Ok(false) => return,
        Err(error) => {
            log::warn!("close node scratch {}: {error}", scratch.id);
            return;
        }
    }
    lifecycle.plane.scratch.revoke_scratch(&scratch.id);
    let config_dir = lifecycle.config_dir.clone();
    let (project, id) = (scratch.project_id.clone(), scratch.id.clone());
    match tokio::task::spawn_blocking(move || super::legacy::delete(&config_dir, &project, &id))
        .await
    {
        Ok(Ok(())) => {}
        Ok(Err(error)) => log::warn!("delete node scratch store {}: {error}", scratch.id),
        Err(error) => log::warn!("delete node scratch store {}: {error}", scratch.id),
    }
    for sql in [
        "DELETE FROM node_scratch_manifests WHERE scratch_id=?1",
        "DELETE FROM node_scratch_blob_refs WHERE scratch_id=?1",
    ] {
        if let Err(error) = local.execute(sql, (scratch.id.as_str(),)).await {
            log::warn!("retire scratch manifest {}: {error}", scratch.id);
        }
    }
    if let Err(error) = local
        .execute(
            "DELETE FROM node_scratch_blob_pins WHERE scratch_id=?1 AND pin_id NOT LIKE ?2",
            (
                scratch.id.as_str(),
                format!("{}%", super::cas_http::STREAM_PIN_PREFIX),
            ),
        )
        .await
    {
        log::warn!("retire scratch transfer leases {}: {error}", scratch.id);
    }
    drop(held);
    let mut holders: Vec<String> = owner::replicas(local, &scratch.id)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|replica| replica.executor_id)
        .collect();
    for advertised in orch.fleet.node_scratch_replicas(&scratch.id) {
        if !holders.contains(&advertised.executor_id) {
            holders.push(advertised.executor_id.clone());
            let _ = owner::record_state(
                local,
                &scratch.id,
                &advertised.executor_id,
                advertised.replica.synced_commit.as_deref(),
                0,
                advertised.replica.dirty,
            )
            .await;
        }
    }
    for executor_id in &holders {
        log::info!(
            "authority {} requesting deletion of closed node scratch {} of {} on {executor_id}",
            lifecycle.config_dir.display(),
            scratch.id,
            scratch.owner_uri
        );
        orch.fleet.send_to_connected(
            executor_id,
            ExecutorMessage::DeleteNodeScratch {
                scratch_id: scratch.id.clone(),
            },
        );
    }
    retire_tombstone(&lifecycle, &scratch.id).await;
}

pub async fn close_for_issue(orch: &Orchestrator, issue_id: &str) {
    match owner::open_for(&orch.db.local, Some(issue_id), None).await {
        Ok(scratches) => {
            for scratch in scratches {
                close_scratch(orch, &scratch).await;
            }
        }
        Err(error) => log::warn!("list node scratches of issue {issue_id}: {error}"),
    }
}

pub async fn close_ended(orch: &Orchestrator) -> usize {
    let open = match owner::open_all(&orch.db.local).await {
        Ok(open) => open,
        Err(error) => {
            log::warn!("list open node scratches: {error}");
            return 0;
        }
    };
    let mut closed = 0;
    let mut reconciled = std::collections::HashMap::new();
    for scratch in open {
        if scratch.issue_id.is_some() {
            let project = &scratch.project_id;
            if !reconciled.contains_key(project) {
                let pending =
                    crate::operator_requests::resolution::reconcile_pending(orch, project).await;
                reconciled.insert(project.clone(), pending);
            }
            if reconciled[project].defers_scratch_of(&scratch.owner_uri) {
                log::warn!(
                    "Node scratch cleanup of {} deferred: a run request its issue filed is unreconciled",
                    scratch.owner_uri
                );
                continue;
            }
        }
        if let Ok(Some(_)) = orch
            .db
            .local
            .query_opt_i64(
                "SELECT retired_at FROM node_scratches WHERE id=?1 AND retired_at IS NOT NULL",
                (scratch.id.clone(),),
            )
            .await
        {
            close_scratch(orch, &scratch).await;
            continue;
        }
        if let owner::OwnerFate::Ended(reason) = owner::owner_fate(
            &orch.db,
            scratch.issue_id.as_deref(),
            scratch.thread_id.as_deref(),
        )
        .await
        {
            log::info!(
                "closing node scratch {} of {}: {reason}",
                scratch.id,
                scratch.owner_uri
            );
            close_scratch(orch, &scratch).await;
            closed += 1;
        }
    }
    closed
}

pub async fn retry_closed(orch: &Orchestrator) -> usize {
    let local = &orch.db.local;
    let closed = match owner::closed_all(local).await {
        Ok(closed) => closed,
        Err(error) => {
            log::warn!("list closed node scratches: {error}");
            return 0;
        }
    };
    let mut asked = 0;
    for scratch in closed {
        let holders = match owner::replicas(local, &scratch.id).await {
            Ok(holders) => holders,
            Err(error) => {
                log::warn!("read closed scratch {} replicas: {error}", scratch.id);
                continue;
            }
        };
        if holders.is_empty() {
            retire_tombstone(&Lifecycle::of(orch), &scratch.id).await;
            continue;
        }
        for replica in holders {
            if orch.fleet.send_to_connected(
                &replica.executor_id,
                ExecutorMessage::DeleteNodeScratch {
                    scratch_id: scratch.id.clone(),
                },
            ) {
                asked += 1;
            }
        }
    }
    asked
}

pub async fn close_for_project(orch: &Orchestrator, project_id: &str) {
    match owner::open_in_project(&orch.db.local, project_id).await {
        Ok(scratches) => {
            for scratch in scratches {
                close_scratch(orch, &scratch).await;
            }
        }
        Err(error) => log::warn!("list node scratches of project {project_id}: {error}"),
    }
}

pub async fn close_for_thread(orch: &Orchestrator, thread_id: &str) {
    match owner::open_for(&orch.db.local, None, Some(thread_id)).await {
        Ok(scratches) => {
            for scratch in scratches {
                close_scratch(orch, &scratch).await;
            }
        }
        Err(error) => log::warn!("list node scratches of thread {thread_id}: {error}"),
    }
}

#[cfg(test)]
mod tests {

    use std::sync::Arc;

    use cairn_common::executor_protocol::{
        NodeScratchReplica, ScratchRefusal, ScratchSyncReport, ScratchWriteBackOutcome,
        ScratchWriteBackReport,
    };

    use super::{reconcile_advertised, Lifecycle};
    use crate::node_scratch::owner::{self, NodeScratch, Replica, ScratchOwner};
    use crate::node_scratch::report::settle;
    use crate::orchestrator::Orchestrator;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};

    const MACHINE: &str = "machine-a";
    const REFUSED: u64 = 2 * 1024 * 1024 + 5;

    async fn world() -> (tempfile::TempDir, Orchestrator, NodeScratch) {
        let temp = tempfile::tempdir().unwrap();
        let local = LocalDb::open_migrated_for_test(temp.path().join("db.turso.db"))
            .await
            .unwrap();
        let checkout = temp.path().join("checkout");
        std::fs::create_dir(&checkout).unwrap();
        local
            .execute(
                "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('p', 'default', 'P', 'nsc', ?1, 1, 1)",
                (checkout.to_string_lossy().into_owned(),),
            )
            .await
            .unwrap();
        let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(Arc::new(local), search)),
            Arc::new(TestServicesBuilder::new().build()),
            temp.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let scratch = owner::open_for_owner(
            &orch.db.local,
            &ScratchOwner {
                job_id: "job".into(),
                uri: "cairn://p/nsc/1/1/builder".into(),
                project_id: "p".into(),
                thread_id: None,
                issue_id: Some("issue".into()),
            },
        )
        .await
        .unwrap();
        (temp, orch, scratch)
    }

    fn refused() -> ScratchSyncReport {
        ScratchSyncReport {
            write_back: Some(ScratchWriteBackReport {
                bytes: 0,
                ms: 12,
                outcome: ScratchWriteBackOutcome::Refused(ScratchRefusal {
                    owner_uri: "cairn://p/nsc/1/1/builder".into(),
                    merged_bytes: REFUSED,
                    ceiling_bytes: 1024 * 1024,
                    largest: Vec::new(),
                    largest_directories: Vec::new(),
                    oversized: Vec::new(),
                }),
            }),
            bytes: REFUSED,
            dirty: true,
            ..ScratchSyncReport::default()
        }
    }

    fn shrunk() -> ScratchSyncReport {
        ScratchSyncReport::default()
    }

    async fn advertise_clean(orch: &Orchestrator, scratch: &NodeScratch) {
        reconcile_advertised(
            &Lifecycle::of(orch),
            &orch.fleet,
            MACHINE,
            1,
            &[NodeScratchReplica {
                scratch_id: scratch.id.clone(),
                synced_commit: None,
                bytes: 5,
                dirty: false,
                in_use: false,
            }],
        )
        .await;
    }

    async fn mine(orch: &Orchestrator, scratch: &NodeScratch) -> Replica {
        owner::replicas(&orch.db.local, &scratch.id)
            .await
            .unwrap()
            .into_iter()
            .find(|replica| replica.executor_id == MACHINE)
            .expect("the machine's replica is recorded")
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_clean_advertisement_before_settle_leaves_the_refusal_for_settle_to_clear_once() {
        let (_temp, orch, scratch) = world().await;
        settle(&orch, &scratch, &refused(), MACHINE).await.unwrap();
        assert_eq!(mine(&orch, &scratch).await.refused_bytes, Some(REFUSED));

        advertise_clean(&orch, &scratch).await;
        let advertised = mine(&orch, &scratch).await;
        assert!(!advertised.dirty, "the advertisement moves current state");
        assert_eq!(
            advertised.refused_bytes,
            Some(REFUSED),
            "an advertisement never erases an unreported refusal"
        );

        settle(&orch, &scratch, &shrunk(), MACHINE).await.unwrap();
        assert_eq!(mine(&orch, &scratch).await.refused_bytes, None);
        assert_eq!(
            settle(&orch, &scratch, &shrunk(), MACHINE).await,
            None,
            "cleared is reported once"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stale_clean_advertisement_after_settle_cleared_brings_nothing_back() {
        let (_temp, orch, scratch) = world().await;
        settle(&orch, &scratch, &refused(), MACHINE).await.unwrap();
        settle(&orch, &scratch, &shrunk(), MACHINE).await.unwrap();

        advertise_clean(&orch, &scratch).await;
        assert_eq!(mine(&orch, &scratch).await.refused_bytes, None);
        assert_eq!(settle(&orch, &scratch, &shrunk(), MACHINE).await, None);
        advertise_clean(&orch, &scratch).await;
        assert_eq!(mine(&orch, &scratch).await.refused_bytes, None);
        assert_eq!(settle(&orch, &scratch, &shrunk(), MACHINE).await, None);
    }
}
