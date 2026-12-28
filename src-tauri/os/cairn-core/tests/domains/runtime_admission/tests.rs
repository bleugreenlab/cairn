use cairn_core::runtime_admission::*;
use cairn_core_base::storage::RuntimeResourceCapacity;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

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
        reason: Some(cairn_core_base::storage::RuntimeAdmissionReason::WaitingForRuntimeCapacity),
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
        launch_wait_reason: None,
        launch_wait_requires_continue: false,
    }
}

#[test]
fn provider_revision_and_encoding_ignore_observation_clock_only() {
    let snapshot = ProviderAdmissionSnapshot {
        local_runner_id: None,
        codex_servers: Vec::new(),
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
    let failed = rebuild_provider_admission_snapshot(&dbs, 750, &[], None, &mut || queries += 1)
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
        rebuild_provider_admission_snapshot(&dbs, 1_000, &[], Some(&failed), &mut || queries += 1)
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
        rebuild_provider_admission_snapshot(&dbs, 2_000, &[], Some(&first), &mut || queries += 1)
            .await
            .unwrap();
    assert_eq!(queries, 0, "unchanged records need no owner query");
    let first = EncodedProviderAdmissionSnapshot::encode(first).unwrap();
    let refreshed = EncodedProviderAdmissionSnapshot::encode(refreshed).unwrap();
    assert!(
        first == refreshed,
        "owner label renames alone must not republish"
    );
    let cold = rebuild_provider_admission_snapshot(&dbs, 3_000, &[], None, &mut || queries += 1)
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
    let missing = rebuild_provider_admission_snapshot(&dbs, 4_000, &[], Some(&cold), &mut || {})
        .await
        .unwrap();
    assert_eq!(missing.records[0].owner.thread_name, None);
    assert_eq!(missing.records[0].owner.project_key, None);
}

#[tokio::test]
async fn provider_cache_serves_last_and_announces_only_changed_content() {
    use cairn_core::internal::orchestrator::generation_cache::rebuild_with;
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
                        codex_servers: Vec::new(),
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
