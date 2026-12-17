//! Local provider-admission snapshot projection and cache.

pub use cairn_core_base::storage::RuntimeResourceCapacity;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;

use cairn_core_base::storage::LocalDb;

pub const PROVIDER_ADMISSION_PROJECTION: &str = "provider_admission";
pub(crate) const PROVIDER_ADMISSION_KEY: &str = "runner";
pub(crate) type ProviderAdmissionCache =
    crate::orchestrator::generation_cache::CadencedCache<EncodedProviderAdmissionSnapshot>;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderAdmissionAuthority {
    pub key: String,
    pub kind: String,
    pub workspace_id: String,
    pub availability: String,
    pub observed_at_unix_ms: Option<i64>,
    pub detail: Option<String>,
}

fn project_retained_warm_state(
    state: Option<cairn_core_base::storage::RuntimeAdmissionState>,
    warm: bool,
) -> Option<cairn_core_base::storage::RuntimeAdmissionState> {
    if warm && state == Some(cairn_core_base::storage::RuntimeAdmissionState::Active) {
        Some(cairn_core_base::storage::RuntimeAdmissionState::RetainedWarm)
    } else {
        state
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderAdmissionSnapshot {
    pub captured_at_unix_ms: i64,
    pub revision: String,
    pub authorities: Vec<ProviderAdmissionAuthority>,
    pub records: Vec<cairn_core_base::storage::ProviderAdmissionRecord>,
    #[serde(default)]
    pub local_runner_id: Option<String>,
}

/// Equality excludes observation clocks: refreshing an unchanged authority must
/// not announce another snapshot just because time passed.
#[derive(Clone)]
pub struct EncodedProviderAdmissionSnapshot {
    pub snapshot: Arc<ProviderAdmissionSnapshot>,
    json: Arc<serde_json::value::RawValue>,
    content: Arc<str>,
}

impl PartialEq for EncodedProviderAdmissionSnapshot {
    fn eq(&self, other: &Self) -> bool {
        self.content == other.content
    }
}

impl EncodedProviderAdmissionSnapshot {
    pub fn json(&self) -> Arc<serde_json::value::RawValue> {
        self.json.clone()
    }

    fn encode(mut snapshot: ProviderAdmissionSnapshot) -> Result<Self, String> {
        use std::hash::{Hash, Hasher};
        let mut content = snapshot.clone();
        content.captured_at_unix_ms = 0;
        content.revision.clear();
        for authority in &mut content.authorities {
            authority.observed_at_unix_ms = None;
        }
        let content = serde_json::to_string(&content).map_err(|e| e.to_string())?;
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        content.hash(&mut hasher);
        snapshot.revision = format!("{:016x}", hasher.finish());
        let json = serde_json::value::to_raw_value(&snapshot).map_err(|e| e.to_string())?;
        Ok(Self {
            snapshot: Arc::new(snapshot),
            json: Arc::from(json),
            content: Arc::from(content),
        })
    }
}

pub async fn provider_admission_snapshot(
    db: &LocalDb,
    now_ms: i64,
    private_budgets: &[cairn_core_base::storage::LaneBudget],
) -> cairn_core_base::storage::DbResult<ProviderAdmissionSnapshot> {
    let local = cairn_core_base::storage::provider_admission_records(db, private_budgets).await?;
    Ok(compose_provider_admission_snapshot(local, now_ms))
}

fn compose_provider_admission_snapshot(
    local: Vec<cairn_core_base::storage::ProviderAdmissionRecord>,
    now_ms: i64,
) -> ProviderAdmissionSnapshot {
    let mut groups = std::collections::BTreeMap::<String, Vec<_>>::new();
    for record in local {
        groups
            .entry(record.workspace_id.clone())
            .or_default()
            .push(record);
    }
    let mut authorities = Vec::new();
    let mut records = Vec::new();
    for (workspace, group) in groups {
        authorities.push(ProviderAdmissionAuthority {
            key: format!("private:{workspace}"),
            kind: "private".into(),
            workspace_id: workspace,
            availability: "available".into(),
            observed_at_unix_ms: Some(now_ms),
            detail: None,
        });
        records.extend(group.into_iter().filter(|record| {
            !matches!(
                record.state,
                Some(
                    cairn_core_base::storage::RuntimeAdmissionState::Released
                        | cairn_core_base::storage::RuntimeAdmissionState::Cancelled
                        | cairn_core_base::storage::RuntimeAdmissionState::Failed
                )
            )
        }));
    }
    records.sort_by(|a, b| {
        (
            &a.authority_key,
            &a.workspace_id,
            &a.resource_lane,
            a.state != Some(cairn_core_base::storage::RuntimeAdmissionState::Queued),
            a.lane_order,
            &a.request_id,
        )
            .cmp(&(
                &b.authority_key,
                &b.workspace_id,
                &b.resource_lane,
                b.state != Some(cairn_core_base::storage::RuntimeAdmissionState::Queued),
                b.lane_order,
                &b.request_id,
            ))
    });
    ProviderAdmissionSnapshot {
        captured_at_unix_ms: now_ms,
        revision: String::new(),
        authorities,
        records,
        local_runner_id: None,
    }
}

pub async fn published_provider_admission(
    orch: &crate::orchestrator::Orchestrator,
) -> Result<EncodedProviderAdmissionSnapshot, String> {
    orch.provider_admission_cache
        .get(PROVIDER_ADMISSION_KEY)
        .await
}

/// Rebuild the authority snapshot and hydrate only unresolved immutable owners.
/// The same path serves cold publication and subsequent cache refreshes.
async fn rebuild_provider_admission_snapshot(
    dbs: &cairn_core_base::db::DbState,
    now_ms: i64,
    private_budgets: &[cairn_core_base::storage::LaneBudget],
    previous: Option<&ProviderAdmissionSnapshot>,
    owner_query: &mut (impl FnMut() + Send),
) -> cairn_core_base::storage::DbResult<ProviderAdmissionSnapshot> {
    use cairn_core_base::storage::RowExt;
    use std::collections::HashMap;

    let mut snapshot = provider_admission_snapshot(&dbs.local, now_ms, private_budgets).await?;
    let previous: HashMap<_, _> = previous
        .into_iter()
        .flat_map(|snapshot| &snapshot.records)
        .map(|record| (record.request_id.as_str(), record))
        .collect();
    let mut unresolved: HashMap<String, Vec<usize>> = HashMap::new();
    for (index, record) in snapshot.records.iter_mut().enumerate() {
        let mut owner_resolved = false;
        if let Some(old) = previous.get(record.request_id.as_str()).filter(|old| {
            old.authority_key == record.authority_key
                && old.workspace_id == record.workspace_id
                && old.resource_lane == record.resource_lane
                && old.owner.job_id == record.owner.job_id
                && old.owner.run_id == record.owner.run_id
                && old.owner.execution_id == record.owner.execution_id
        }) {
            owner_resolved = old.owner.project_id.is_some();
            record.owner.thread_name = old.owner.thread_name.clone();
            record.owner.project_key = old.owner.project_key.clone();
            if record.owner.project_id.is_none() {
                record.owner.project_id = old.owner.project_id.clone();
                record.owner.issue_id = old.owner.issue_id.clone();
                record.owner.thread_id = old.owner.thread_id.clone();
                record.owner.issue_number = old.owner.issue_number;
                record.owner.node_kind = old.owner.node_kind.clone();
            }
            if record.state.is_none() {
                record.enqueue_sequence = old.enqueue_sequence;
                record.enqueued_at_unix_ms = old.enqueued_at_unix_ms;
            }
        }
        if !owner_resolved {
            if let Some(job_id) = &record.owner.job_id {
                // Local projections already know this ID. Only a successful
                // owner query may mark enrichment resolved for later refreshes.
                record.owner.project_id = None;
                unresolved.entry(job_id.clone()).or_default().push(index);
            }
        }
    }
    if !unresolved.is_empty() {
        let ids = serde_json::to_string(&unresolved.keys().collect::<Vec<_>>())
            .expect("job ids serialize");
        owner_query();
        let owners = dbs
            .local
            .query_all(
                "SELECT j.id,j.project_id,j.issue_id,j.thread_id,i.number,j.node_name,t.name,p.key FROM jobs j LEFT JOIN issues i ON i.id=j.issue_id LEFT JOIN threads t ON t.id=j.thread_id LEFT JOIN projects p ON p.id=t.project_id WHERE j.id IN (SELECT value FROM json_each(?1))",
                (ids,),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.opt_text(1)?,
                        row.opt_text(2)?,
                        row.opt_text(3)?,
                        row.opt_i64(4)?.and_then(|number| i32::try_from(number).ok()),
                        row.opt_text(5)?.filter(|kind| !kind.is_empty()),
                        row.opt_text(6)?,
                        row.opt_text(7)?,
                    ))
                },
            )
            .await;
        match owners {
            Ok(owners) => {
                for (
                    job,
                    project,
                    issue,
                    thread,
                    issue_number,
                    node_kind,
                    thread_name,
                    project_key,
                ) in owners
                {
                    for &index in &unresolved[&job] {
                        let owner = &mut snapshot.records[index].owner;
                        owner.project_id = project.clone();
                        owner.issue_id = issue.clone();
                        owner.thread_id = thread.clone();
                        owner.issue_number = issue_number;
                        owner.node_kind = node_kind.clone();
                        owner.thread_name = thread_name.clone();
                        owner.project_key = project_key.clone();
                    }
                }
            }
            Err(error) => log::warn!("provider admission owner enrichment failed: {error}"),
        }
    }
    Ok(snapshot)
}

pub(crate) fn provider_admission_cache(
    dbs: &Arc<cairn_core_base::db::DbState>,
    ledger: &Arc<crate::execution::jobs::PrivateLaneLedger>,
    process_state: &Arc<crate::agent_process::process::AgentProcessState>,
    config_dir: std::path::PathBuf,
    boot_at: i64,
    emitter: Arc<dyn cairn_core_base::services::EventEmitter>,
) -> Arc<ProviderAdmissionCache> {
    use crate::orchestrator::generation_cache::{rebuild_with, STATUS_ROLLUP_FLOOR};
    let slot = Arc::new(std::sync::OnceLock::<std::sync::Weak<ProviderAdmissionCache>>::new());
    let weak_dbs = Arc::downgrade(dbs);
    let weak_ledger = Arc::downgrade(ledger);
    let weak_process_state = Arc::downgrade(process_state);
    let refresh_slot = slot.clone();
    let cache = ProviderAdmissionCache::new(
        "provider admission",
        STATUS_ROLLUP_FLOOR,
        rebuild_with(move |_| {
            let (dbs, ledger, process_state, config_dir, slot) = (
                weak_dbs.clone(),
                weak_ledger.clone(),
                weak_process_state.clone(),
                config_dir.clone(),
                refresh_slot.clone(),
            );
            async move {
                let dbs = dbs.upgrade().ok_or("provider admission runner gone")?;
                let ledger = ledger.upgrade().ok_or("provider admission ledger gone")?;
                let process_state = process_state
                    .upgrade()
                    .ok_or("provider admission process registry gone")?;
                let budgets = crate::execution::jobs::private_lane_budgets_from(
                    &dbs.local,
                    &ledger,
                    crate::config::settings::load_settings(&config_dir)
                        .private_dedicated_process_capacity,
                    boot_at,
                )
                .await
                .map_err(|e| e.to_string())?;
                let previous = slot
                    .get()
                    .and_then(std::sync::Weak::upgrade)
                    .and_then(|cache| cache.published(PROVIDER_ADMISSION_KEY));
                let mut snapshot = rebuild_provider_admission_snapshot(
                    &dbs,
                    chrono::Utc::now().timestamp_millis(),
                    &budgets,
                    previous
                        .as_ref()
                        .map(|published| published.snapshot.as_ref()),
                    &mut || {},
                )
                .await
                .map_err(|e| e.to_string())?;
                let calls: std::collections::HashMap<_, _> =
                    cairn_core_base::storage::list_unsettled_call_admissions(&dbs.local)
                        .await
                        .map_err(|e| e.to_string())?
                        .into_iter()
                        .map(|call| (call.request_id, call.prepared_json))
                        .collect();
                let runner_id = std::env::var("CAIRN_RUNNER_ID").ok();
                snapshot.local_runner_id = runner_id.clone();
                for record in &mut snapshot.records {
                    if let Some(prepared_json) = calls.get(&record.request_id) {
                        if let Some((capability, capacity)) =
                            crate::execution::jobs::prepared_call_provider_metadata(
                                prepared_json,
                                record
                                    .effective_claim
                                    .as_ref()
                                    .and_then(|claim| claim.server_instance_key.clone()),
                            )
                        {
                            if capability.lane == record.resource_lane {
                                record.runtime_class = capability.class;
                                record.host_constraint = Some(capability.host_requirement);
                                record.effective_capacity = Some(capacity);
                                record.provider = capability.provider;
                            }
                        }
                    }
                    if matches!(
                        record.state,
                        Some(
                            cairn_core_base::storage::RuntimeAdmissionState::Leased
                                | cairn_core_base::storage::RuntimeAdmissionState::Starting
                                | cairn_core_base::storage::RuntimeAdmissionState::Active
                        )
                    ) {
                        record.runtime_host = runner_id.clone().map(|id| {
                            cairn_core_base::storage::RuntimeHostIdentity {
                                kind: cairn_core_base::storage::PreparedRuntimeHostKind::Runner,
                                id,
                            }
                        });
                    }
                    let warm = record
                        .owner
                        .run_id
                        .as_deref()
                        .is_some_and(|run_id| process_state.is_warm(run_id));
                    record.state = project_retained_warm_state(record.state, warm);
                }
                // Queued private work also depends on measured memory and the
                // boot-ramp deadline.
                if snapshot.records.iter().any(|record| {
                    matches!(
                        record.state,
                        Some(
                            cairn_core_base::storage::RuntimeAdmissionState::Queued
                                | cairn_core_base::storage::RuntimeAdmissionState::Active
                                | cairn_core_base::storage::RuntimeAdmissionState::RetainedWarm
                        )
                    )
                }) {
                    if let Some(cache) = slot.get().and_then(std::sync::Weak::upgrade) {
                        cache.invalidate_after(
                            PROVIDER_ADMISSION_KEY,
                            Duration::from_secs(5),
                            "provider-authority-refresh",
                        );
                    }
                }
                EncodedProviderAdmissionSnapshot::encode(snapshot)
            }
        }),
        Arc::new(move |_| {
            let _ = emitter.emit(
                "db-change",
                crate::notify::projection_published_db_change(
                    PROVIDER_ADMISSION_PROJECTION,
                    PROVIDER_ADMISSION_KEY,
                ),
            );
        }),
    );
    let _ = slot.set(Arc::downgrade(&cache));
    cache
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn projection() -> cairn_core_base::storage::ProviderAdmissionRecord {
        cairn_core_base::storage::ProviderAdmissionRecord {
            authority_key: "private:private-runtime".into(),
            workspace_id: "private-runtime".into(),
            resource_lane: "codex".into(),
            request_id: "req".into(),
            owner: cairn_core_base::storage::ProviderAdmissionOwner {
                job_id: Some("job".into()),
                run_id: Some("run".into()),
                ..Default::default()
            },
            enqueue_sequence: Some(99),
            enqueued_at_unix_ms: Some(1),
            lane_order: Some(99),
            state: Some(cairn_core_base::storage::RuntimeAdmissionState::Queued),
            reason: Some(
                cairn_core_base::storage::RuntimeAdmissionReason::WaitingForRuntimeCapacity,
            ),
            position: Some(99),
            behind_count: Some(98),
            runtime_class: cairn_core_base::storage::PreparedRuntimeClass::DedicatedProcess,
            effective_claim: Some(
                serde_json::from_value(
                    serde_json::json!({"residentProcessUnits":9,"logicalStreamUnits":9}),
                )
                .unwrap(),
            ),
            effective_capacity: Some(RuntimeResourceCapacity {
                resident_process_units: 9,
                logical_stream_units: 9,
            }),
            runtime_host: None,
            host_constraint: Some(cairn_core_base::storage::PreparedRuntimeHostRequirement::None),
            session_id: Some("session".into()),
            model: Some("gpt-5.6-sol".into()),
            account_id: Some("account".into()),
            provider: Some("codex".into()),
            network_wait_since_unix_ms: None,
        }
    }

    #[test]
    fn provider_revision_and_encoding_ignore_observation_clock_only() {
        let snapshot = ProviderAdmissionSnapshot {
            local_runner_id: None,
            captured_at_unix_ms: 1,
            revision: String::new(),
            authorities: vec![ProviderAdmissionAuthority {
                key: "private:private-runtime".into(),
                kind: "private".into(),
                workspace_id: "private-runtime".into(),
                availability: "available".into(),
                observed_at_unix_ms: Some(1),
                detail: None,
            }],
            records: vec![projection()],
        };
        let first = EncodedProviderAdmissionSnapshot::encode(snapshot.clone()).unwrap();
        let mut later = snapshot;
        later.captured_at_unix_ms = 2;
        later.authorities[0].observed_at_unix_ms = Some(2);
        let equal = EncodedProviderAdmissionSnapshot::encode(later.clone()).unwrap();
        assert!(first == equal);
        assert_eq!(first.snapshot.revision, equal.snapshot.revision);
        let decoded: ProviderAdmissionSnapshot = serde_json::from_str(first.json().get()).unwrap();
        assert_eq!(decoded, *first.snapshot);
        later.records[0].state = Some(cairn_core_base::storage::RuntimeAdmissionState::Active);
        let changed = EncodedProviderAdmissionSnapshot::encode(later).unwrap();
        assert!(changed != first);
        assert_ne!(changed.snapshot.revision, first.snapshot.revision);
    }

    #[tokio::test]
    async fn provider_encoding_excludes_host_budget_telemetry_but_tracks_capacity_and_reasons() {
        use cairn_core_base::storage::{HostMemoryEnvelope, LaneBudget, LaneShortfall};
        let db = cairn_core_base::storage::migrated_test_db("provider-budget-envelope.db").await;
        db.execute_script(
            r#"INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,enqueue_seq,state,created_at,updated_at)
               VALUES('request','private-runtime','codex','call:one','{"residentProcessUnits":1,"logicalStreamUnits":1}',1,'queued',1,1);
               INSERT INTO prepared_runtime_calls(request_id,run_id,prepared_json,created_at)
               VALUES('request','run','{}',1);"#,
        )
        .await
        .unwrap();
        let mut budgets = [LaneBudget {
            lane: "codex".into(),
            active_units: 0,
            queued: 1,
            in_flight_bytes: 0,
            ceiling: Some(2),
            memory: None,
            measured_at: None,
            per_process_bytes: 1024,
            shortfall: None,
            boot_ramp: None,
        }];
        let first = EncodedProviderAdmissionSnapshot::encode(
            provider_admission_snapshot(&db, 1, &budgets).await.unwrap(),
        )
        .unwrap();
        budgets[0].memory = Some(HostMemoryEnvelope {
            available_bytes: 100_000,
            reserve_bytes: 10_000,
            unmeasured_claim_bytes: 1024,
        });
        budgets[0].measured_at = Some(2);
        budgets[0].in_flight_bytes = 2048;
        let refreshed = EncodedProviderAdmissionSnapshot::encode(
            provider_admission_snapshot(&db, 2, &budgets).await.unwrap(),
        )
        .unwrap();
        assert_eq!(first.snapshot.revision, refreshed.snapshot.revision);
        assert!(
            first == refreshed,
            "host telemetry alone must not republish"
        );
        let wire: Value = serde_json::from_str(refreshed.json().get()).unwrap();
        assert_eq!(
            wire["records"][0]["effectiveCapacity"]["residentProcessUnits"],
            2
        );
        for field in [
            "laneBudget",
            "memory",
            "availableBytes",
            "reserveBytes",
            "inFlightBytes",
            "shortfall",
            "measuredAt",
        ] {
            assert!(!refreshed.json().get().contains(field), "{field}");
        }
        budgets[0].shortfall = Some(LaneShortfall::StartupRecovery);
        let recovering = EncodedProviderAdmissionSnapshot::encode(
            provider_admission_snapshot(&db, 3, &budgets).await.unwrap(),
        )
        .unwrap();
        assert_eq!(
            recovering.snapshot.records[0].reason,
            Some(cairn_core_base::storage::RuntimeAdmissionReason::WaitingForStartupRecovery)
        );
        assert_ne!(
            refreshed.snapshot.revision, recovering.snapshot.revision,
            "a changed typed reason must publish"
        );
        budgets[0].ceiling = Some(3);
        let changed = EncodedProviderAdmissionSnapshot::encode(
            provider_admission_snapshot(&db, 4, &budgets).await.unwrap(),
        )
        .unwrap();
        assert_ne!(recovering.snapshot.revision, changed.snapshot.revision);
    }

    #[tokio::test]
    async fn thread_owner_labels_are_enriched_once_and_renames_do_not_republish() {
        use cairn_core_base::db::DbState;
        use cairn_core_base::storage::SearchIndex;
        let local =
            Arc::new(cairn_core_base::storage::migrated_test_db("provider-thread-owners.db").await);
        let index_dir = tempfile::tempdir().unwrap();
        let dbs = DbState::new(
            local.clone(),
            Arc::new(SearchIndex::open_or_create(index_dir.path()).unwrap()),
        );
        let thread_job = "00000000-0000-4000-8000-000000000001";
        let plain_job = "00000000-0000-4000-8000-000000000002";
        local
            .execute_script(format!(
                "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('project','default','Cairn','cairn','/tmp/cairn',1,1);
             INSERT INTO threads(id,project_id,name,created_at,updated_at)
             VALUES('thread','project','providers',1,1);
             INSERT INTO jobs(id,project_id,thread_id,node_name,status,created_at,updated_at)
             VALUES('{thread_job}','project','thread','thread','running',1,1),
                   ('{plain_job}','project',NULL,'builder','running',1,1);"
            ))
            .await
            .unwrap();
        for (index, job) in [thread_job, plain_job].iter().enumerate() {
            let prepared = serde_json::json!({"job_id": job, "execution_id": "execution"});
            local
                .execute_script(format!(
                    "INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,enqueue_seq,state,created_at,updated_at)
                 VALUES('request-{index}','private-runtime','codex','call:{index}','{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}',{index},'queued',1,1);
                 INSERT INTO prepared_runtime_calls(request_id,run_id,prepared_json,created_at)
                 VALUES('request-{index}','run-{index}','{prepared}',1);"
                ))
                .await
                .unwrap();
        }
        let seed = provider_admission_snapshot(&local, 500, &[]).await.unwrap();
        assert_eq!(seed.records[0].owner.project_id.as_deref(), Some("project"));
        local
            .execute_script("ALTER TABLE threads RENAME TO unavailable_threads;")
            .await
            .unwrap();
        let mut queries = 0;
        let failed =
            rebuild_provider_admission_snapshot(&dbs, 750, &[], None, &mut || queries += 1)
                .await
                .unwrap();
        assert_eq!(queries, 1);
        assert_eq!(failed.records[0].owner.thread_name, None);
        assert_eq!(failed.records[0].owner.project_key, None);
        local
            .execute_script("ALTER TABLE unavailable_threads RENAME TO threads;")
            .await
            .unwrap();
        queries = 0;
        let first =
            rebuild_provider_admission_snapshot(&dbs, 1_000, &[], Some(&failed), &mut || {
                queries += 1
            })
            .await
            .unwrap();
        assert_eq!(queries, 1, "one bulk owner query for cold local records");
        let owner = &first.records[0].owner;
        assert_eq!(owner.thread_name.as_deref(), Some("providers"));
        assert_eq!(owner.project_key.as_deref(), Some("cairn"));
        assert_eq!(first.records[1].owner.thread_name, None);
        assert_eq!(first.records[1].owner.project_key, None);
        local
            .execute_script(
                "UPDATE threads SET name='renamed' WHERE id='thread';
             UPDATE projects SET key='renamed-project' WHERE id='project';",
            )
            .await
            .unwrap();
        queries = 0;
        let refreshed =
            rebuild_provider_admission_snapshot(&dbs, 2_000, &[], Some(&first), &mut || {
                queries += 1
            })
            .await
            .unwrap();
        assert_eq!(queries, 0, "unchanged records need no owner query");
        let first = EncodedProviderAdmissionSnapshot::encode(first).unwrap();
        let refreshed = EncodedProviderAdmissionSnapshot::encode(refreshed).unwrap();
        assert!(
            first == refreshed,
            "owner label renames alone must not republish"
        );
        let cold =
            rebuild_provider_admission_snapshot(&dbs, 3_000, &[], None, &mut || queries += 1)
                .await
                .unwrap();
        assert_eq!(queries, 1);
        assert_eq!(
            cold.records[0].owner.thread_name.as_deref(),
            Some("renamed")
        );
        assert_eq!(
            cold.records[0].owner.project_key.as_deref(),
            Some("renamed-project")
        );
        local
            .execute(
                "UPDATE prepared_runtime_calls SET prepared_json=?1 WHERE request_id='request-0'",
                (serde_json::json!({"job_id": "00000000-0000-4000-8000-000000000003", "execution_id": "execution"}).to_string(),),
            )
            .await
            .unwrap();
        let missing =
            rebuild_provider_admission_snapshot(&dbs, 4_000, &[], Some(&cold), &mut || {})
                .await
                .unwrap();
        assert_eq!(missing.records[0].owner.thread_name, None);
        assert_eq!(missing.records[0].owner.project_key, None);
    }

    #[tokio::test]
    async fn provider_cache_serves_last_and_announces_only_changed_content() {
        use crate::orchestrator::generation_cache::rebuild_with;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let builds = Arc::new(AtomicUsize::new(0));
        let announcements = Arc::new(AtomicUsize::new(0));
        let cache = ProviderAdmissionCache::new(
            "provider-test",
            Duration::from_millis(5),
            rebuild_with({
                let builds = builds.clone();
                move |_| {
                    let n = builds.fetch_add(1, Ordering::SeqCst);
                    async move {
                        EncodedProviderAdmissionSnapshot::encode(ProviderAdmissionSnapshot {
                            captured_at_unix_ms: n as i64,
                            revision: String::new(),
                            authorities: Vec::new(),
                            records: vec![projection()],
                            local_runner_id: None,
                        })
                    }
                }
            }),
            {
                let announcements = announcements.clone();
                Arc::new(move |_| {
                    announcements.fetch_add(1, Ordering::SeqCst);
                })
            },
        );
        let first = cache.get(PROVIDER_ADMISSION_KEY).await.unwrap();
        let again = cache.get(PROVIDER_ADMISSION_KEY).await.unwrap();
        assert!(
            Arc::ptr_eq(&first.json, &again.json),
            "warm reads neither query nor encode"
        );
        assert_eq!(builds.load(Ordering::SeqCst), 1);
        let announced = announcements.load(Ordering::SeqCst);
        cache.invalidate(PROVIDER_ADMISSION_KEY, "test-commit");
        let stale = cache.get(PROVIDER_ADMISSION_KEY).await.unwrap();
        assert!(
            Arc::ptr_eq(&first.json, &stale.json),
            "dirty read serves the last publication"
        );
        cache.settle(PROVIDER_ADMISSION_KEY).await;
        assert_eq!(builds.load(Ordering::SeqCst), 2);
        assert_eq!(
            announcements.load(Ordering::SeqCst),
            announced,
            "a clock-only refresh does not announce"
        );
    }
}
