pub use cairn_core_base::storage::RuntimeResourceCapacity;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;

use cairn_core_base::storage::LocalDb;

pub const PROVIDER_ADMISSION_PROJECTION: &str = "provider_admission";
#[doc(hidden)]
pub const PROVIDER_ADMISSION_KEY: &str = "runner";
#[doc(hidden)]
pub type ProviderAdmissionCache =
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
pub struct CodexServerAdmission {
    pub server_id: String,
    pub started_at_unix_ms: i64,
    pub idle_since_unix_ms: Option<i64>,
    pub live_threads: usize,
    pub sessions: usize,
    pub consecutive_probe_failures: u32,
    pub retiring: bool,
    pub closed: bool,
    pub release_uncertain_count: usize,
}

impl From<cairn_session::backends::codex::pool::PooledServerSnapshot> for CodexServerAdmission {
    fn from(server: cairn_session::backends::codex::pool::PooledServerSnapshot) -> Self {
        Self {
            server_id: server.server_id,
            started_at_unix_ms: server.started_at_unix_ms,
            idle_since_unix_ms: server.idle_since_unix_ms,
            live_threads: server.live_threads,
            sessions: server.sessions,
            consecutive_probe_failures: server.consecutive_probe_failures,
            retiring: server.retiring,
            closed: server.closed,
            release_uncertain_count: server.release_uncertain.len(),
        }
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
    #[serde(default)]
    pub codex_servers: Vec<CodexServerAdmission>,
}

#[derive(Clone)]
pub struct EncodedProviderAdmissionSnapshot {
    pub snapshot: Arc<ProviderAdmissionSnapshot>,
    #[doc(hidden)]
    pub json: Arc<serde_json::value::RawValue>,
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

    #[doc(hidden)]
    pub fn encode(mut snapshot: ProviderAdmissionSnapshot) -> Result<Self, String> {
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
        codex_servers: Vec::new(),
    }
}

pub async fn published_provider_admission(
    orch: &crate::orchestrator::Orchestrator,
) -> Result<EncodedProviderAdmissionSnapshot, String> {
    orch.provider_admission_cache
        .get(PROVIDER_ADMISSION_KEY)
        .await
}

#[doc(hidden)]
pub async fn rebuild_provider_admission_snapshot(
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
    codex_pool: &Arc<crate::backends::codex::pool::CodexAppServerPool>,
    config_dir: std::path::PathBuf,
    boot_at: i64,
    emitter: Arc<dyn cairn_core_base::services::EventEmitter>,
) -> Arc<ProviderAdmissionCache> {
    use crate::orchestrator::generation_cache::{rebuild_with, STATUS_ROLLUP_FLOOR};
    let slot = Arc::new(std::sync::OnceLock::<std::sync::Weak<ProviderAdmissionCache>>::new());
    let weak_dbs = Arc::downgrade(dbs);
    let weak_ledger = Arc::downgrade(ledger);
    let weak_process_state = Arc::downgrade(process_state);
    let weak_codex_pool = Arc::downgrade(codex_pool);
    let refresh_slot = slot.clone();
    let cache = ProviderAdmissionCache::new(
        "provider admission",
        STATUS_ROLLUP_FLOOR,
        rebuild_with(move |_| {
            let (dbs, ledger, process_state, codex_pool, config_dir, slot) = (
                weak_dbs.clone(),
                weak_ledger.clone(),
                weak_process_state.clone(),
                weak_codex_pool.clone(),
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
                if let Some(pool) = codex_pool.upgrade() {
                    snapshot.codex_servers = pool
                        .snapshot()
                        .servers
                        .into_iter()
                        .map(Into::into)
                        .collect();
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
