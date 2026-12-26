use crate::common;

use cairn_common::authorization::{
    AuthorityAudience, AuthorityGrant, AuthorityLifetime, AuthorityPrincipal,
};
use cairn_common::security::LeaseAudience;
use cairn_core::internal::authorization::WORKSPACE_ID;
use cairn_core::internal::security::remediation::{
    self, sink::Reach, Disclosure, InventoryRoots, SinkKind, ALL_SINKS,
};
use cairn_core::internal::security::{leases, CredentialLease, CredentialSource, LeaseTerms};
use cairn_core::internal::security::{
    registry, SecretCategory, SecretGuard, SecretId, SecretMaterial,
};
use cairn_db::storage::{authority, quarantine, LocalDb};

// WHY: the secret registry is process-wide and these tests share one binary, so
// each test registers a credential carrying its own tag.
fn credential(tag: &str) -> String {
    format!("sk-live-{tag}-Qa9Zm2Xp7Lr4Kt8Wd3Nv")
}

fn empty_roots(temp: &tempfile::TempDir) -> InventoryRoots {
    let logs = temp.path().join("logs");
    let scratch = temp.path().join("scratch");
    std::fs::create_dir_all(&logs).unwrap();
    std::fs::create_dir_all(&scratch).unwrap();
    InventoryRoots {
        log_dir: logs,
        scratch_root: scratch,
        build_root: None,
    }
}

fn register(id: &str, value: &str) -> SecretGuard<'static> {
    registry()
        .register(
            SecretId::new(id),
            SecretCategory::ProviderKey,
            "disclosure remediation test",
            SecretMaterial::from_string(value.to_string()),
        )
        .expect("test credential is registerable")
}

async fn seed_event(db: &LocalDb, event_id: &str, value: &str) {
    let now = chrono::Utc::now().timestamp();
    let run_id = format!("run-for-{event_id}");
    db.execute(
        "INSERT INTO runs (id, status, created_at, updated_at) VALUES (?1, 'completed', ?2, ?2)",
        (run_id.as_str(), now),
    )
    .await
    .expect("seed run");
    let data = serde_json::json!({
        "eventType": "tool_result",
        "toolUseId": "use-1",
        "toolResult": format!("connecting with {value}"),
        "isError": false,
    })
    .to_string();
    db.execute(
        "INSERT INTO events (id, run_id, sequence, timestamp, event_type, data, created_at, \
         storage_mode) VALUES (?1, ?2, 1, ?3, 'tool_result', ?4, ?3, 'full')",
        (event_id, run_id.as_str(), now, data.as_str()),
    )
    .await
    .expect("seed event");
}

async fn read_event_data(db: &LocalDb, event_id: &str) -> String {
    let id = event_id.to_string();
    let columns = cairn_db::storage::events::columns::EVENT_COLUMNS;
    let sql = format!("SELECT {columns} FROM events WHERE id = ?1");
    let events = db
        .read(move |conn| {
            let id = id.clone();
            let sql = sql.clone();
            Box::pin(async move {
                let mut out = Vec::new();
                let mut rows = conn.query(&sql, (id,)).await?;
                while let Some(row) = rows.next().await? {
                    out.push(cairn_db::storage::events::columns::event_from_row(&row)?);
                }
                cairn_db::storage::DbResult::Ok(out)
            })
        })
        .await
        .expect("read events");
    let reconstructed = cairn_db::storage::reconstruct_events(db, events).await;
    reconstructed[0].data.clone()
}

#[tokio::test]
async fn a_seeded_disclosure_is_inventoried_contained_and_reported() {
    let (_temp, db) = common::migrated_db().await;
    let value = credential("inventory");
    let _guard = register("web-provider:test:INVENTORY", &value);

    seed_event(&db, "event-dirty", &value).await;
    seed_event(&db, "event-clean", "nothing sensitive here").await;

    let roots = empty_roots(&_temp);
    std::fs::write(
        roots.log_dir.join("cairn-runner.2026-01-01.jsonl"),
        format!("{{\"message\":\"resolved {value}\"}}\n"),
    )
    .unwrap();

    let response = remediation::respond_in(
        &db,
        &Disclosure::from_crossing(
            SecretId::new("web-provider:test:INVENTORY"),
            Some(SecretCategory::ProviderKey),
            "process_output",
        ),
        &roots,
    )
    .await
    .expect("response completes");

    let events: Vec<_> = response
        .inventory
        .records
        .iter()
        .filter(|record| record.sink == SinkKind::TranscriptEvent)
        .collect();
    assert_eq!(events.len(), 1, "expected exactly the seeded dirty event");
    assert_eq!(events[0].locator, "event-dirty");
    assert_eq!(events[0].occurrences, 1);

    let logs: Vec<_> = response
        .inventory
        .records
        .iter()
        .filter(|record| record.sink == SinkKind::ProcessLog)
        .collect();
    assert_eq!(logs.len(), 1, "the historical log file was not inventoried");
    assert!(logs[0].locator.ends_with("cairn-runner.2026-01-01.jsonl"));

    let manual_sinks: Vec<SinkKind> = response
        .inventory
        .manual
        .iter()
        .map(|(sink, _)| *sink)
        .collect();
    for sink in ALL_SINKS {
        if matches!(sink.reach(), Reach::Manual(_)) {
            assert!(
                manual_sinks.contains(sink),
                "{sink} is unreachable but the incident does not tell the operator so"
            );
        }
    }

    assert_eq!(response.rotation.provider, "web-provider");
    assert!(!response.rotation.revocation_suffices);
}

#[tokio::test]
async fn a_quarantined_event_stops_being_served() {
    let (_temp, db) = common::migrated_db().await;
    let value = credential("serving");
    let _guard = register("web-provider:test:SERVING", &value);

    seed_event(&db, "event-served", &value).await;

    let before = read_event_data(&db, "event-served").await;
    assert!(
        before.contains(&value),
        "the seeded record should start out dirty, or this test proves nothing"
    );

    remediation::respond_in(
        &db,
        &Disclosure::declared(SecretId::new("web-provider:test:SERVING"), None),
        &empty_roots(&_temp),
    )
    .await
    .expect("response completes");

    let after = read_event_data(&db, "event-served").await;
    assert!(!after.contains(&value), "the credential is still served");
    assert!(after.contains(quarantine::WITHHELD_PREFIX));

    let stored: String = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT data FROM events WHERE id = 'event-served'", ())
                    .await?;
                let row = rows.next().await?.expect("row");
                cairn_db::storage::RowExt::text(&row, 0)
            })
        })
        .await
        .unwrap();
    assert!(
        stored.contains(&value),
        "the stored row was rewritten; quarantine must withhold, not edit"
    );
}

#[tokio::test]
async fn a_store_with_no_read_gate_is_reported_rather_than_claimed_contained() {
    let (_temp, db) = common::migrated_db().await;
    let value = credential("ungated");
    let _guard = register("web-provider:test:UNGATED", &value);

    db.execute(
        "INSERT INTO messages (id, channel_type, channel_id, sender_name, content, created_at) \
         VALUES ('msg-ungated', 'project', 'proj-1', 'system', ?1, 1)",
        (format!("the provider replied with {value}").as_str(),),
    )
    .await
    .expect("seed message");

    let before = outbox_ops(&db, "messages", "msg-ungated").await;

    let response = remediation::respond_in(
        &db,
        &Disclosure::declared(SecretId::new("web-provider:test:UNGATED"), None),
        &empty_roots(&_temp),
    )
    .await
    .expect("response completes");

    let messages: Vec<_> = response
        .inventory
        .records
        .iter()
        .filter(|record| record.sink == SinkKind::Message)
        .collect();
    assert_eq!(messages.len(), 1, "the message was not inventoried");
    assert_eq!(messages[0].locator, "msg-ungated");

    let recorded = remediation::store::affected_for(&db, &response.incident_id)
        .await
        .expect("affected records");
    let message_row = recorded
        .iter()
        .find(|(sink, ..)| sink == SinkKind::Message.as_str())
        .expect("message recorded");
    assert_eq!(
        message_row.3, "reported",
        "an ungated store must not be recorded as contained"
    );
    assert!(response.leaves_records_served());

    let status = remediation::store::get_incident(&db, &response.incident_id)
        .await
        .expect("incident")
        .expect("present")
        .status;
    assert_eq!(
        status,
        remediation::IncidentStatus::ActionRequired,
        "an incident with a record still being served must not read as contained"
    );

    let queued = outbox_ops(&db, "messages", "msg-ungated").await;
    assert_eq!(
        queued[before.len()..],
        ["delete".to_string()],
        "an ungated source must have its indexed copy deleted, never reindexed from plaintext"
    );

    let served = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT content FROM messages WHERE id = 'msg-ungated'", ())
                    .await?;
                let row = rows.next().await?.expect("row");
                cairn_db::storage::RowExt::text(&row, 0)
            })
        })
        .await
        .unwrap();
    assert!(served.contains(&value));
}

#[tokio::test]
async fn a_gated_source_is_reindexed_rather_than_evicted() {
    let (_temp, db) = common::migrated_db().await;
    let value = credential("gatedindex");
    let _guard = register("web-provider:test:GATEDINDEX", &value);

    seed_event(&db, "event-gatedindex", &value).await;
    let before = outbox_ops(&db, "events", "event-gatedindex").await;

    remediation::respond_in(
        &db,
        &Disclosure::declared(SecretId::new("web-provider:test:GATEDINDEX"), None),
        &empty_roots(&_temp),
    )
    .await
    .expect("response completes");

    let queued = outbox_ops(&db, "events", "event-gatedindex").await;
    assert_eq!(
        queued[before.len()..],
        ["upsert".to_string()],
        "a gated source's indexed copy is rebuilt through its read gate, not dropped"
    );
}

#[tokio::test]
async fn a_quarantined_archived_event_is_withheld_after_reconstruction() {
    let (_temp, db) = common::migrated_db().await;
    let value = credential("archived");
    let _guard = register("web-provider:test:ARCHIVED", &value);

    let now = chrono::Utc::now().timestamp();
    db.execute(
        "INSERT INTO runs (id, status, created_at, updated_at) VALUES ('run-arch', 'completed', \
         ?1, ?1)",
        (now,),
    )
    .await
    .expect("seed run");

    let data = serde_json::json!({
        "eventType": "tool_result",
        "toolUseId": "use-arch",
        "toolResult": format!("connecting with {value}"),
        "isError": false,
    })
    .to_string();
    let blob = cairn_db::storage::compress(data.as_bytes()).expect("compress");

    db.execute(
        "INSERT INTO events (id, run_id, sequence, timestamp, event_type, data, created_at, \
         storage_mode, data_blob, codec) VALUES ('event-arch', 'run-arch', 1, 1, \
         'tool_result', '{}', 1, 'zstd', ?1, ?2)",
        (blob, cairn_db::storage::CODEC_ZSTD_V1),
    )
    .await
    .expect("seed archived event");

    assert!(read_event_data(&db, "event-arch").await.contains(&value));

    remediation::respond_in(
        &db,
        &Disclosure::declared(SecretId::new("web-provider:test:ARCHIVED"), None),
        &empty_roots(&_temp),
    )
    .await
    .expect("response completes");

    let after = read_event_data(&db, "event-arch").await;
    assert!(
        !after.contains(&value),
        "an archived event regenerated its credential past the quarantine gate"
    );
    assert!(after.contains(quarantine::WITHHELD_PREFIX));
}

#[tokio::test]
async fn the_response_is_journaled_in_order() {
    let (_temp, db) = common::migrated_db().await;
    let value = credential("audit");
    let _guard = register("web-provider:test:AUDIT", &value);

    seed_event(&db, "event-audit", &value).await;
    let response = remediation::respond_in(
        &db,
        &Disclosure::declared(SecretId::new("web-provider:test:AUDIT"), None),
        &empty_roots(&_temp),
    )
    .await
    .expect("response completes");

    let actions = remediation::store::actions_for(&db, &response.incident_id)
        .await
        .expect("journal");
    let names: Vec<&str> = actions.iter().map(|entry| entry.action.as_str()).collect();
    assert_eq!(
        names,
        vec!["revoke", "inventory", "contain", "rotation_required"]
    );
    for (index, entry) in actions.iter().enumerate() {
        assert_eq!(entry.seq, index as i64 + 1);
    }

    let incident = remediation::store::get_incident(&db, &response.incident_id)
        .await
        .expect("incident")
        .expect("present");
    assert!(incident.rotation_required);
    assert_eq!(incident.status, remediation::IncidentStatus::Contained);

    assert!(
        remediation::confirm_rotation(&db, &response.incident_id, "operator")
            .await
            .expect("confirmable")
    );
    let resolved = remediation::store::get_incident(&db, &response.incident_id)
        .await
        .expect("incident")
        .expect("present")
        .status;
    assert_eq!(resolved, remediation::IncidentStatus::Resolved);
}

#[tokio::test]
async fn a_released_record_is_served_again() {
    let (_temp, db) = common::migrated_db().await;
    let value = credential("release");
    let _guard = register("web-provider:test:RELEASE", &value);

    seed_event(&db, "event-release", &value).await;
    let response = remediation::respond_in(
        &db,
        &Disclosure::declared(SecretId::new("web-provider:test:RELEASE"), None),
        &empty_roots(&_temp),
    )
    .await
    .expect("response completes");

    assert!(!read_event_data(&db, "event-release").await.contains(&value));

    assert!(remediation::release(
        &db,
        &response.incident_id,
        SinkKind::TranscriptEvent,
        "event-release",
        "operator",
    )
    .await
    .expect("release"));

    assert!(read_event_data(&db, "event-release").await.contains(&value));
}

async fn outbox_ops(
    db: &LocalDb,
    source_table: &'static str,
    source_id: &'static str,
) -> Vec<String> {
    db.read(move |conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT op FROM search_outbox WHERE source_table = ?1 AND source_id = ?2 \
                     ORDER BY created_at, id",
                    (source_table, source_id),
                )
                .await?;
            let mut ops = Vec::new();
            while let Some(row) = rows.next().await? {
                ops.push(cairn_db::storage::RowExt::text(&row, 0)?);
            }
            cairn_db::storage::DbResult::Ok(ops)
        })
    })
    .await
    .unwrap()
}

fn disclosure_grant(id: &str, source: &CredentialSource, created_at: i64) -> AuthorityGrant {
    AuthorityGrant {
        id: id.into(),
        scope: source.scope(),
        principal: AuthorityPrincipal::default(),
        audience: AuthorityAudience::workspace(WORKSPACE_ID),
        lifetime: AuthorityLifetime::Standing,
        constraints: Default::default(),
        provenance: Default::default(),
        created_at,
        expires_at: None,
        consumed_at: None,
        revoked_at: None,
        lapsed_at: None,
    }
}

fn issue_disclosure_lease(source: &CredentialSource, tag: &str) -> CredentialLease {
    leases().issue(
        LeaseTerms {
            source,
            audience: LeaseAudience::https("api.github.com"),
            expires_at: chrono::Utc::now().timestamp() + 3_600,
            purpose: "disclosure remediation test",
        },
        format!("ghs_{}", credential(tag)),
    )
}

#[tokio::test]
async fn disclosure_revokes_the_oldest_matching_grant_beyond_spent_history() {
    let (temp, db) = common::migrated_db().await;
    let source = CredentialSource::GitHubInstallation {
        installation_id: 819201,
    };
    let unrelated = CredentialSource::GitHubInstallation {
        installation_id: 819202,
    };
    let oldest = disclosure_grant("oldest", &source, 1);
    authority::insert_grant(&db, &oldest).await.unwrap();
    authority::insert_grant(&db, &disclosure_grant("unrelated", &unrelated, 2))
        .await
        .unwrap();
    assert_eq!(
        db.execute(
            "WITH RECURSIVE spent(created) AS (
                 VALUES (3) UNION ALL SELECT created + 1 FROM spent WHERE created < 503
             )
             INSERT INTO authority_grants (
                 id, scope_key, place_kind, action, scope_json, constraints_json, principal_json,
                 audience_json, workspace_id, lifetime_kind, provenance_json, created_at, revoked_at
             )
             SELECT 'spent-' || created, scope_key, place_kind, action, scope_json, constraints_json,
                    principal_json, audience_json, workspace_id, lifetime_kind, provenance_json,
                    created, 504
             FROM spent, authority_grants WHERE id = 'oldest'",
            (),
        )
        .await
        .unwrap(),
        501
    );

    let lease = issue_disclosure_lease(&source, "oldest");
    let response = remediation::respond_in(
        &db,
        &Disclosure::declared(lease.secret_id().clone(), None),
        &empty_roots(&temp),
    )
    .await
    .unwrap();

    assert!(lease
        .present(&LeaseAudience::https("api.github.com"))
        .is_err());
    assert_eq!(response.revoked.leases, 1);
    assert_eq!(response.revoked.grants, 1);
    assert!(response.revoked.failures.is_empty());
    assert!(authority::get_grant(&db, "oldest")
        .await
        .unwrap()
        .unwrap()
        .revoked_at
        .is_some());
    assert!(authority::get_grant(&db, "unrelated")
        .await
        .unwrap()
        .unwrap()
        .revoked_at
        .is_none());
}

async fn assert_revocation_action_required(
    db: &LocalDb,
    response: &remediation::Response,
    failure: remediation::RevocationFailure,
) {
    assert_eq!(response.revoked.leases, 1);
    assert_eq!(response.revoked.grants, 0);
    assert_eq!(
        response.revoked.failures.as_slice(),
        std::slice::from_ref(&failure)
    );
    assert_eq!(response.reported, 0);
    let incident = remediation::store::get_incident(db, &response.incident_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(incident.status, remediation::IncidentStatus::ActionRequired);
    let actions = remediation::store::actions_for(db, &response.incident_id)
        .await
        .unwrap();
    let entry = actions
        .iter()
        .find(|action| action.action == "revocation_incomplete")
        .expect("incomplete revocation must be journaled");
    assert_eq!(entry.detail.as_deref(), Some(failure.to_string().as_str()));
}

#[tokio::test]
async fn disclosure_with_failed_grant_lookup_requires_action() {
    let (temp, db) = common::migrated_db().await;
    let source = CredentialSource::GitHubInstallation {
        installation_id: 819203,
    };
    authority::insert_grant(&db, &disclosure_grant("bad-scope", &source, 1))
        .await
        .unwrap();
    db.execute(
        "UPDATE authority_grants SET scope_json = '{}' WHERE id = 'bad-scope'",
        (),
    )
    .await
    .unwrap();

    let lease = issue_disclosure_lease(&source, "failedlookup");
    let response = remediation::respond_in(
        &db,
        &Disclosure::declared(lease.secret_id().clone(), None),
        &empty_roots(&temp),
    )
    .await
    .unwrap();

    assert_revocation_action_required(&db, &response, remediation::RevocationFailure::GrantLookup)
        .await;
}

#[tokio::test]
async fn disclosure_with_failed_grant_revoke_requires_action() {
    let (temp, db) = common::migrated_db().await;
    let source = CredentialSource::GitHubInstallation {
        installation_id: 819204,
    };
    authority::insert_grant(&db, &disclosure_grant("blocked-revoke", &source, 1))
        .await
        .unwrap();
    db.execute_script(
        "CREATE TRIGGER block_disclosure_revoke BEFORE UPDATE OF revoked_at ON authority_grants
         BEGIN SELECT RAISE(ABORT, 'injected revocation failure'); END;",
    )
    .await
    .unwrap();

    let lease = issue_disclosure_lease(&source, "failedrevoke");
    let response = remediation::respond_in(
        &db,
        &Disclosure::declared(lease.secret_id().clone(), None),
        &empty_roots(&temp),
    )
    .await
    .unwrap();

    assert_revocation_action_required(
        &db,
        &response,
        remediation::RevocationFailure::GrantRevoke {
            grant_id: "blocked-revoke".into(),
        },
    )
    .await;
}
