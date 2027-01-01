use super::*;
use serde_json::json;

#[test]
fn relay_skip_marker_carries_its_composite_cursor() {
    let marker: RelayEvent = serde_json::from_value(json!({
        "id": 67241,
        "event_type": "cairn.relay_skipped",
        "payload": { "error": "payload_exceeds_hard_ceiling" },
        "received_at": "2026-07-08T17:35:12.732Z",
        "encrypted": false
    }))
    .unwrap();
    assert_eq!(event_cursor(&marker), "2026-07-08T17:35:12.732Z|67241");
}

#[test]
fn relay_response_controls_immediate_page_draining() {
    let more: RelayResponse = serde_json::from_value(json!({
        "events": [],
        "has_more": true
    }))
    .unwrap();
    assert!(more.has_more);
}

fn encrypted_event(id: i64) -> RelayEvent {
    RelayEvent {
        id,
        event_type: "issue_comment".into(),
        payload: json!("ciphertext"),
        received_at: "2026-08-12T21:30:00Z".into(),
        encrypted: true,
        ..Default::default()
    }
}

#[test]
fn malformed_encrypted_payload_is_not_key_mismatch_evidence() {
    let keys = SealingKeyset::default();
    let ctx = PageContext {
        request_cursor: None,
        channel_id: "ch-1",
        private_key: Some("unused"),
        sealing_keys: &keys,
        downgrade_after: None,
        downgrades_passed_through: None,
        key_rotated_at: None,
        app_slug: None,
    };
    let mut event = encrypted_event(1);
    event.payload = json!({"ciphertext": "not-a-string"});
    assert!(matches!(
        decrypt_event_payload(&event, &ctx),
        Err(RelayPayloadError::Malformed(message))
            if message == "encrypted relay payload was not a string"
    ));
    event.payload = json!("not base64");
    assert!(matches!(
        decrypt_event_payload(&event, &ctx),
        Err(RelayPayloadError::Malformed(message)) if message.starts_with("Invalid base64:")
    ));
}

#[test]
fn a_cursor_reaches_a_boundary_at_or_past_it() {
    let boundary = "2026-10-18T20:00:02.000Z|2";
    assert!(!reached(None, boundary));
    assert!(!reached(Some("2026-10-18T20:00:01.000Z|9"), boundary));
    assert!(!reached(Some("2026-10-18T20:00:02.000Z|1"), boundary));
    assert!(reached(Some("2026-10-18T20:00:02.000Z|2"), boundary));
    assert!(reached(Some("2026-10-18T20:00:03.000Z|1"), boundary));
}

#[test]
fn only_pre_rotation_mismatches_belong_to_a_dead_epoch() {
    let mut event = encrypted_event(73);
    event.received_at = "2026-08-12T21:30:00Z".into();
    assert!(is_dead_epoch_event(&event, Some("2026-08-12T21:31:00Z")));
    event.received_at = "2026-08-12T21:32:00Z".into();
    assert!(!is_dead_epoch_event(&event, Some("2026-08-12T21:31:00Z")));
    assert!(!is_dead_epoch_event(&event, None));
}

#[test]
fn repeated_key_mismatch_promotes_suspect_and_preserves_first_failure() {
    let event = encrypted_event(73);
    let mut channel = RelayChannel {
        last_event_sync: Some("previous|72".into()),
        ..Default::default()
    };

    record_key_mismatch(&mut channel, &event, "2026-08-12T21:31:00Z");
    assert_eq!(channel.health_state.as_deref(), Some("suspect"));
    assert_eq!(channel.consecutive_failures, Some(1));
    assert_eq!(channel.last_event_sync.as_deref(), Some("previous|72"));

    record_key_mismatch(&mut channel, &event, "2026-08-12T21:32:00Z");
    assert_eq!(channel.health_state.as_deref(), Some("key_mismatch"));
    assert_eq!(channel.health_reason.as_deref(), Some("relay_key_mismatch"));
    assert_eq!(channel.consecutive_failures, Some(2));
    assert_eq!(
        channel.first_failure_at.as_deref(),
        Some("2026-08-12T21:31:00Z")
    );
    assert_eq!(
        channel.last_failure_at.as_deref(),
        Some("2026-08-12T21:32:00Z")
    );
    assert_eq!(channel.failing_event_id.as_deref(), Some("73"));
    assert_eq!(
        channel.failing_event_at.as_deref(),
        Some(event.received_at.as_str())
    );
    assert_eq!(channel.last_event_sync.as_deref(), Some("previous|72"));
}

#[test]
fn successful_delivery_clears_evidence_and_finishes_recovery() {
    let mut channel = RelayChannel {
        health_state: Some("recovering".into()),
        health_reason: Some("relay_key_mismatch".into()),
        first_failure_at: Some("first".into()),
        last_failure_at: Some("last".into()),
        consecutive_failures: Some(4),
        failing_event_id: Some("73".into()),
        failing_event_at: Some("event-time".into()),
        ..Default::default()
    };

    record_successful_delivery(&mut channel, "2026-08-12T21:35:00Z");

    assert_eq!(channel.health_state.as_deref(), Some("healthy"));
    assert_eq!(channel.consecutive_failures, Some(0));
    assert_eq!(
        channel.last_successful_delivery_at.as_deref(),
        Some("2026-08-12T21:35:00Z")
    );
    assert!(channel.health_reason.is_none());
    assert!(channel.first_failure_at.is_none());
    assert!(channel.last_failure_at.is_none());
    assert!(channel.failing_event_id.is_none());
    assert!(channel.failing_event_at.is_none());
}

struct SealedFeed {
    public_key: String,
    private_key: String,
    sealing_public_key: String,
    sealing_keys: SealingKeyset,
}

impl SealedFeed {
    async fn new(db: &cairn_core_base::storage::LocalDb) -> Self {
        cairn_core_base::ingress::upsert_endpoint(
            db,
            &cairn_core_base::ingress::EndpointRecord {
                id: "src_bugs".into(),
                channel_id: "ch-1".into(),
                project_id: Some("p".into()),
                name: "bugs".into(),
                provider: "first-party".into(),
                topic: Some("cairn.bugs".into()),
                status: "active".into(),
                granted_at: Some("2026-10-18T00:00:00Z".into()),
                created_at: 1,
                revoked_at: None,
                url: None,
                rejected_count: 0,
                orphaned_at: None,
            },
        )
        .await
        .unwrap();
        let (public_key, private_key) = seal::generate_keypair();
        let sealing_seed = seal::generate_sealing_seed();
        Self {
            public_key,
            private_key: private_key.to_string(),
            sealing_public_key: seal::sealing_public_key(&sealing_seed).unwrap(),
            sealing_keys: SealingKeyset::from_seeds([sealing_seed.as_str()]),
        }
    }

    fn ctx(&self) -> PageContext<'_> {
        PageContext {
            request_cursor: None,
            channel_id: "ch-1",
            private_key: Some(&self.private_key),
            sealing_keys: &self.sealing_keys,
            downgrade_after: None,
            downgrades_passed_through: None,
            key_rotated_at: None,
            app_slug: Some("cairn-app"),
        }
    }

    fn sealed_v3_bug_event(&self, id: i64, report: i64, sealing_public_key: &str) -> RelayEvent {
        let event = self.bug_event(id, "src_bugs", report);
        RelayEvent {
            payload: json!(seal::seal_v3_random_for_test(
                &json!({"id": report, "title": "Sealed v3"}).to_string(),
                sealing_public_key,
                RelayAad {
                    channel_id: "ch-1",
                    endpoint_id: event.endpoint_id.as_deref(),
                    delivery_id: event.delivery_id.as_deref(),
                    event_type: &event.event_type,
                },
            )),
            encryption: Some("sealed-v3".into()),
            ..event
        }
    }

    fn poison_github_event(&self, id: i64) -> RelayEvent {
        let payload = json!({
            "action": "created",
            "repository": {"full_name": "not-a-repository-name"},
            "issue": {"number": 42},
            "comment": {"id": 99, "body": "@cairn-app please look", "html_url": "https://github.test/c/1", "user": {"login": "alice", "type": "User"}}
        });
        RelayEvent {
            id,
            event_type: "issue_comment".into(),
            payload: json!(seal::seal_v1_for_test(
                &payload.to_string(),
                &self.public_key
            )),
            received_at: format!("2026-10-18T20:00:{id:02}.000Z"),
            encrypted: true,
            ..Default::default()
        }
    }

    fn bug_event(&self, id: i64, endpoint_id: &str, report: i64) -> RelayEvent {
        RelayEvent {
            id,
            event_type: "bug.reported".into(),
            payload: json!(seal::seal_v1_for_test(
                &json!({"id": report, "title": "Wakes stopped"}).to_string(),
                &self.public_key
            )),
            received_at: format!("2026-10-18T20:00:{id:02}.000Z"),
            encrypted: true,
            endpoint_id: Some(endpoint_id.into()),
            delivery_id: Some(format!("bug-report:{report}")),
            verification: Some("first-party".into()),
            sender: None,
            encryption: None,
        }
    }

    fn sealed_v2_bug_event(&self, id: i64, report: i64) -> RelayEvent {
        RelayEvent {
            payload: json!(seal::seal_v2_for_test(
                &json!({"id": report, "title": "Sealed v2"}).to_string(),
                &self.public_key
            )),
            encryption: Some("sealed-v2".into()),
            ..self.bug_event(id, "src_bugs", report)
        }
    }
}

async fn serve_page(events: Vec<RelayEvent>) -> (String, tokio::task::JoinHandle<()>) {
    let events: Vec<Value> = events
        .into_iter()
        .map(|event| {
            json!({
                "id": event.id, "event_type": event.event_type, "payload": event.payload,
                "received_at": event.received_at, "encrypted": event.encrypted,
                "endpoint_id": event.endpoint_id, "delivery_id": event.delivery_id,
                "verification": event.verification, "encryption": event.encryption
            })
        })
        .collect();
    let app = axum::Router::new().route(
        "/events/{channel}",
        axum::routing::get(move || {
            let events = events.clone();
            async move { axum::Json(json!({"events": events, "has_more": false})) }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let task = cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, task)
}

async fn seed_channel(orch: &Orchestrator, feed: &SealedFeed, cursor: Option<String>) {
    use channel::testing::{store_key, store_secret, KeyKind};
    cairn_core::security::secret_store::open_for_test();
    store_secret("ch-1", "secret").unwrap();
    store_key("ch-1", KeyKind::X25519, &feed.public_key, &feed.private_key).unwrap();
    let public_key = feed.public_key.clone();
    channel::update_relay_channel(&orch.db.local, move |channel| {
        channel.channel_id = Some("ch-1".into());
        channel.public_key = Some(public_key);
        channel.last_event_sync = cursor;
    })
    .await
    .unwrap();
}

async fn seed_sync_channel(orch: &Orchestrator, feed: &SealedFeed, cursor: String) {
    assert!(orch.relay.claim_sealing_registration());
    seed_channel(orch, feed, Some(cursor)).await;
}

#[tokio::test]
async fn an_unreadable_key_or_secret_pauses_sync_until_it_reads_again() {
    use channel::testing::{forget_key, forget_secret, store_key, store_secret, KeyKind};
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
    let feed = SealedFeed::new(&db).await;
    let bug = feed.bug_event(3, "src_bugs", 8);
    seed_sync_channel(&orch, &feed, "2026-10-18T20:00:02.000Z|2".into()).await;
    let (url, server) = serve_page(vec![bug]).await;
    let row = channel::get_relay_channel(&db).await.unwrap();

    for (secret_lost, state, reason) in [
        (false, "key_mismatch", channel::KEY_UNREADABLE),
        (true, "unauthorized", channel::SECRET_UNREADABLE),
    ] {
        if secret_lost {
            forget_secret("ch-1");
        } else {
            forget_key("ch-1", KeyKind::X25519, &feed.public_key);
        }
        assert!(matches!(
            sync_once(&orch, &url).await,
            Err(SyncError::Unreadable(_))
        ));
        channel::ensure(&db, &orch.relay, &url).await.unwrap_err();
        let paused = channel::get_relay_channel(&db).await.unwrap();
        assert_eq!(paused.health_state.as_deref(), Some(state));
        assert_eq!(paused.health_reason.as_deref(), Some(reason));
        assert_eq!(paused.channel_id, row.channel_id);
        assert_eq!(paused.public_key, row.public_key);
        assert_eq!(paused.pending_public_key, None);
        assert_eq!(paused.last_event_sync, row.last_event_sync);
        store_secret("ch-1", "secret").unwrap();
        store_key("ch-1", KeyKind::X25519, &feed.public_key, &feed.private_key).unwrap();
    }

    sync_once(&orch, &url).await.unwrap();
    let resumed = channel::get_relay_channel(&db).await.unwrap();
    assert_eq!(resumed.health_state.as_deref(), Some("healthy"));
    assert_eq!(resumed.health_reason, None);
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM ingress_events WHERE status = 'ok'"
        )
        .await,
        1
    );
    server.abort();
}

#[test]
fn cursor_order_compares_instants_then_ids() {
    let cursor = Some("2026-10-18T20:00:01.114Z|9");
    let mut event = RelayEvent {
        id: 9,
        received_at: "2026-10-18T13:00:01.114000-07:00".into(),
        ..Default::default()
    };
    assert!(!is_after_request_cursor(&event, cursor).unwrap());
    event.id = 8;
    assert!(!is_after_request_cursor(&event, cursor).unwrap());
    event.id = 10;
    assert!(is_after_request_cursor(&event, cursor).unwrap());
    assert!(!is_after_request_cursor(&event, Some("2026-10-18T20:00:01.114Z")).unwrap());
    event.received_at = "2026-10-18T20:00:01.115Z".into();
    event.id = 1;
    assert!(is_after_request_cursor(&event, cursor).unwrap());
    event.received_at = "2026-10-18T20:00:01.113Z".into();
    event.id = 99;
    assert!(!is_after_request_cursor(&event, cursor).unwrap());
}

#[tokio::test]
async fn sync_drops_cursor_row_before_opening_and_writes_only_the_drain() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
    let feed = SealedFeed::new(&db).await;
    let mut replay = feed.bug_event(2, "src_bugs", 7);
    let cursor = event_cursor(&replay);
    replay.payload = json!("not a sealed body");
    seed_sync_channel(&orch, &feed, cursor).await;
    let before = channel::get_relay_channel(&db).await.unwrap();
    assert_eq!(before.drained_at, None);
    let (url, server) = serve_page(vec![replay]).await;
    let started = chrono::Utc::now();
    sync_once(&orch, &url).await.unwrap();
    let mut after = channel::get_relay_channel(&db).await.unwrap();
    let drained_at = after.drained_at.take().expect("the sync records its drain");
    assert!(chrono::DateTime::parse_from_rfc3339(&drained_at).unwrap() >= started);
    assert_eq!(after, before);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM ingress_events").await, 0);
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM fact_log WHERE source = 'ingress'"
        )
        .await,
        0
    );
    server.abort();
}

#[tokio::test]
async fn an_accepted_events_page_clears_only_an_existing_rejection() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
    let feed = SealedFeed::new(&db).await;
    seed_sync_channel(&orch, &feed, "2026-10-18T20:00:02.000Z|2".into()).await;
    channel::mark_rejected(&db).await.unwrap();
    let rejected = channel::get_relay_channel(&db).await.unwrap();
    let (url, server) = serve_page(vec![]).await;
    sync_once(&orch, &url).await.unwrap();
    let mut cleared = channel::get_relay_channel(&db).await.unwrap();
    assert!(cleared.drained_at.take().is_some());
    assert_eq!(
        cleared,
        RelayChannel {
            health_state: Some("healthy".into()),
            health_reason: None,
            first_failure_at: None,
            last_failure_at: None,
            ..rejected
        }
    );

    channel::update_relay_channel(&db, |channel| {
        channel.health_state = Some("suspect".into());
        channel.health_reason = Some("relay_key_mismatch".into());
        channel.first_failure_at = Some("2026-10-18T21:00:00Z".into());
        channel.last_failure_at = Some("2026-10-18T21:00:00Z".into());
        channel.consecutive_failures = Some(1);
    })
    .await
    .unwrap();
    let suspect = channel::get_relay_channel(&db).await.unwrap();
    sync_once(&orch, &url).await.unwrap();
    let mut after = channel::get_relay_channel(&db).await.unwrap();
    assert_ne!(after.drained_at, suspect.drained_at);
    after.drained_at = suspect.drained_at.clone();
    assert_eq!(after, suspect);
    server.abort();
}

#[tokio::test]
async fn sync_handles_only_the_new_row_after_a_replayed_cursor() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
    let feed = SealedFeed::new(&db).await;
    let mut replay = feed.bug_event(2, "src_bugs", 7);
    seed_sync_channel(&orch, &feed, event_cursor(&replay)).await;
    replay.payload = json!("not a sealed body");
    let new = feed.bug_event(3, "src_bugs", 8);
    let expected = event_cursor(&new);
    let (url, server) = serve_page(vec![replay, new]).await;
    sync_once(&orch, &url).await.unwrap();
    assert_eq!(count(&db, "SELECT COUNT(*) FROM ingress_events").await, 1);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM ingress_events WHERE delivery_id = 'bug-report:8' AND status = 'ok'").await, 1);
    assert_eq!(
        channel::get_relay_channel(&db)
            .await
            .unwrap()
            .last_event_sync,
        Some(expected)
    );
    server.abort();
}

#[tokio::test]
async fn replayed_delivery_and_skip_do_not_change_health_evidence() {
    for endpoint in ["src_bugs", "src_unknown"] {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
        let feed = SealedFeed::new(&db).await;
        let event = feed.bug_event(2, endpoint, 7);
        let cursor = event_cursor(&event);
        apply_page(&orch, vec![event], &feed.ctx()).await.unwrap();
        seed_sync_channel(&orch, &feed, cursor.clone()).await;
        channel::update_relay_channel(&db, |channel| {
            channel.last_successful_delivery_at = Some("2026-10-18T19:00:00Z".into());
            if endpoint == "src_bugs" {
                channel.health_state = Some("suspect".into());
                channel.health_reason = Some("relay_key_mismatch".into());
                channel.consecutive_failures = Some(1);
                channel.last_failure_at = Some("2026-10-18T21:00:00Z".into());
            }
        })
        .await
        .unwrap();
        let before = channel::get_relay_channel(&db).await.unwrap();
        let ctx = PageContext {
            request_cursor: Some(&cursor),
            ..feed.ctx()
        };
        let events = count(&db, "SELECT COUNT(*) FROM ingress_events").await;
        assert_eq!(
            apply_page(&orch, vec![feed.bug_event(2, endpoint, 7)], &ctx)
                .await
                .unwrap(),
            None
        );
        assert_eq!(channel::get_relay_channel(&db).await.unwrap(), before);
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM ingress_events").await,
            events
        );
    }
}

#[tokio::test]
async fn a_sealed_v2_endpoint_event_is_delivered() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
    let feed = SealedFeed::new(&db).await;
    let event = feed.sealed_v2_bug_event(8, 11);
    let event_cursor = event_cursor(&event);
    let cursor = apply_page(&orch, vec![event], &feed.ctx()).await.unwrap();
    assert_eq!(cursor.as_deref(), Some(event_cursor.as_str()));
    assert_eq!(
            count(&db, "SELECT COUNT(*) FROM ingress_events WHERE status = 'ok' AND delivery_id = 'bug-report:11'").await,
            1
        );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM fact_log WHERE source = 'ingress'"
        )
        .await,
        1
    );
    let channel = channel::get_relay_channel(&db).await.unwrap();
    assert_eq!(channel.health_state.as_deref(), Some("healthy"));
    assert_eq!(
        channel.last_event_sync.as_deref(),
        Some(event_cursor.as_str())
    );
}

#[tokio::test]
async fn a_sealed_v2_body_for_another_key_pauses_like_v1() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
    let feed = SealedFeed::new(&db).await;
    let (other_public, _) = seal::generate_keypair();
    let mut foreign = feed.sealed_v2_bug_event(9, 12);
    foreign.payload = json!(seal::seal_v2_for_test("{}", &other_public));
    apply_page(&orch, vec![foreign], &feed.ctx())
        .await
        .unwrap_err();
    let channel = channel::get_relay_channel(&db).await.unwrap();
    assert_eq!(channel.last_event_sync, None);
    assert_eq!(channel.health_state.as_deref(), Some("suspect"));
}

#[tokio::test]
async fn an_unknown_encryption_is_undeliverable_not_a_pause() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
    let feed = SealedFeed::new(&db).await;
    let mut event = feed.bug_event(10, "src_bugs", 13);
    event.encryption = Some("sealed-v9".into());
    let event_cursor = event_cursor(&event);
    let cursor = apply_page(&orch, vec![event], &feed.ctx()).await.unwrap();
    assert_eq!(cursor.as_deref(), Some(event_cursor.as_str()));
    let channel = channel::get_relay_channel(&db).await.unwrap();
    assert_eq!(channel.health_state.as_deref(), Some("skipping"));
    assert_eq!(
        channel.health_reason.as_deref(),
        Some("ingress_unknown_encryption")
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM ingress_events WHERE status = 'undeliverable'"
        )
        .await,
        1
    );
}

#[tokio::test]
async fn a_sealed_v3_endpoint_event_is_delivered() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
    let feed = SealedFeed::new(&db).await;
    let event = feed.sealed_v3_bug_event(8, 21, &feed.sealing_public_key);
    apply_page(&orch, vec![event], &feed.ctx()).await.unwrap();
    assert_eq!(
            count(&db, "SELECT COUNT(*) FROM ingress_events WHERE status = 'ok' AND delivery_id = 'bug-report:21'").await,
            1
        );
    let channel = channel::get_relay_channel(&db).await.unwrap();
    assert_eq!(channel.health_state.as_deref(), Some("healthy"));
}

#[tokio::test]
async fn a_sealed_v3_body_for_another_key_pauses() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
    let feed = SealedFeed::new(&db).await;
    let other = seal::sealing_public_key(&seal::generate_sealing_seed()).unwrap();
    apply_page(
        &orch,
        vec![feed.sealed_v3_bug_event(9, 22, &other)],
        &feed.ctx(),
    )
    .await
    .unwrap_err();
    let channel = channel::get_relay_channel(&db).await.unwrap();
    assert_eq!(channel.last_event_sync, None);
    assert_eq!(channel.health_state.as_deref(), Some("suspect"));
    assert_eq!(channel.health_reason.as_deref(), Some("relay_key_mismatch"));
}

#[tokio::test]
async fn a_sealed_v3_row_with_a_swapped_column_is_undeliverable_not_a_pause() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
    let feed = SealedFeed::new(&db).await;
    let mut event = feed.sealed_v3_bug_event(10, 23, &feed.sealing_public_key);
    event.delivery_id = Some("bug-report:99".into());
    let event_cursor = event_cursor(&event);
    let cursor = apply_page(&orch, vec![event], &feed.ctx()).await.unwrap();
    assert_eq!(cursor.as_deref(), Some(event_cursor.as_str()));
    let channel = channel::get_relay_channel(&db).await.unwrap();
    assert_eq!(channel.health_state.as_deref(), Some("skipping"));
    assert_eq!(channel.health_reason.as_deref(), Some("ingress_no_body"));
}

#[tokio::test]
async fn a_classical_row_past_the_sealing_boundary_pauses_the_channel() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
    let feed = SealedFeed::new(&db).await;
    let before = feed.sealed_v2_bug_event(2, 31);
    let boundary = event_cursor(&before);
    let ctx = PageContext {
        downgrade_after: Some(Some(&boundary)),
        ..feed.ctx()
    };
    let delivered = apply_page(&orch, vec![before], &ctx).await.unwrap();
    assert_eq!(delivered.as_deref(), Some(boundary.as_str()));

    apply_page(&orch, vec![feed.sealed_v2_bug_event(3, 32)], &ctx)
        .await
        .unwrap_err();
    let channel = channel::get_relay_channel(&db).await.unwrap();
    assert_eq!(channel.last_event_sync.as_deref(), Some(boundary.as_str()));
    assert_eq!(channel.health_state.as_deref(), Some("suspect"));
    assert_eq!(
        channel.health_reason.as_deref(),
        Some("ingress_downgraded_encryption")
    );
    assert_eq!(channel.failing_event_id.as_deref(), Some("3"));
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM ingress_events WHERE delivery_id = 'bug-report:32'"
        )
        .await,
        0
    );

    let mut hook = feed.poison_github_event(4);
    hook.encryption = Some("sealed-v1".into());
    apply_page(&orch, vec![hook], &ctx).await.unwrap_err();
    let channel = channel::get_relay_channel(&db).await.unwrap();
    assert_eq!(channel.last_event_sync.as_deref(), Some(boundary.as_str()));
    assert_eq!(channel.health_state.as_deref(), Some("key_mismatch"));
    assert_eq!(
        channel.health_reason.as_deref(),
        Some("ingress_downgraded_encryption")
    );

    let all = PageContext {
        downgrade_after: Some(None),
        ..feed.ctx()
    };
    assert!(matches!(
        decrypt_event_payload(&feed.sealed_v2_bug_event(1, 33), &all),
        Err(RelayPayloadError::Downgraded(encryption)) if encryption == "sealed-v2"
    ));
}

#[tokio::test]
async fn repair_passes_over_refused_downgrades_and_delivery_resumes() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
    let feed = SealedFeed::new(&db).await;
    let boundary = "2026-10-18T20:00:01.000Z|1".to_string();
    let repaired_through = "2026-10-18T20:00:03.000Z|3".to_string();
    let ctx = PageContext {
        downgrade_after: Some(Some(&boundary)),
        downgrades_passed_through: Some(&repaired_through),
        ..feed.ctx()
    };
    let refused = feed.sealed_v2_bug_event(2, 51);
    let mut hook = feed.poison_github_event(3);
    hook.encryption = Some("sealed-v2".into());
    let fresh = feed.sealed_v3_bug_event(4, 52, &feed.sealing_public_key);
    let fresh_cursor = event_cursor(&fresh);
    let cursor = apply_page(&orch, vec![refused, hook, fresh], &ctx)
        .await
        .unwrap();
    assert_eq!(cursor.as_deref(), Some(fresh_cursor.as_str()));
    assert_eq!(
            count(&db, "SELECT COUNT(*) FROM ingress_events WHERE status = 'undeliverable' AND delivery_id = 'bug-report:51'").await,
            1
        );
    assert_eq!(
            count(&db, "SELECT COUNT(*) FROM ingress_events WHERE status = 'ok' AND delivery_id = 'bug-report:52'").await,
            1
        );
    assert_eq!(
        channel::get_relay_channel(&db)
            .await
            .unwrap()
            .health_state
            .as_deref(),
        Some("healthy")
    );

    let late = feed.sealed_v2_bug_event(5, 53);
    apply_page(&orch, vec![late], &ctx).await.unwrap_err();
}

#[tokio::test]
async fn the_first_sync_registers_the_sealing_key_then_retires_the_classical_path() {
    use std::sync::{Arc, Mutex};
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
    let feed = SealedFeed::new(&db).await;
    let classical = feed.bug_event(2, "src_bugs", 41);
    let boundary = event_cursor(&classical);
    seed_channel(&orch, &feed, None).await;

    let deleted_through: Arc<Mutex<Vec<String>>> = Arc::default();
    let page = json!({"events": [{
            "id": classical.id, "event_type": classical.event_type, "payload": classical.payload,
            "received_at": classical.received_at, "encrypted": true,
            "endpoint_id": classical.endpoint_id, "delivery_id": classical.delivery_id,
            "verification": classical.verification, "encryption": "sealed-v1"
        }], "has_more": false});
    let app = axum::Router::new()
        .route(
            "/events/{channel}",
            axum::routing::get(move || {
                let page = page.clone();
                async move { axum::Json(page) }
            }),
        )
        .route(
            "/channels/{channel}/public-key",
            axum::routing::put(|axum::Json(body): axum::Json<Value>| async move {
                let sealing = body["sealingKey"]["publicKey"].as_str().unwrap();
                axum::Json(json!({
                    "rotation_cursor": {"received_at": "2026-10-18T20:00:02.000Z", "id": 2},
                    "sealing_key_id": seal::sealing_key_id_hex(sealing).unwrap(),
                }))
            }),
        )
        .route(
            "/channels/{channel}/classical-events",
            axum::routing::delete({
                let deleted_through = deleted_through.clone();
                move |axum::extract::Query(query): axum::extract::Query<
                    std::collections::HashMap<String, String>,
                >| {
                    let deleted_through = deleted_through.clone();
                    async move {
                        deleted_through
                            .lock()
                            .unwrap()
                            .push(query["through"].clone());
                        axum::Json(json!({"deleted": 1}))
                    }
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server =
        cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });

    sync_once(&orch, &url).await.unwrap();

    let channel = channel::get_relay_channel(&db).await.unwrap();
    assert!(channel.is_hybrid());
    assert_eq!(channel.sealing_boundary.as_deref(), Some(boundary.as_str()));
    let open = channel.open().unwrap().unwrap();
    assert!(!open.sealing_keyset().is_empty());
    assert_eq!(channel.last_event_sync.as_deref(), Some(boundary.as_str()));
    assert_eq!(
            count(&db, "SELECT COUNT(*) FROM ingress_events WHERE status = 'ok' AND delivery_id = 'bug-report:41'").await,
            1
        );
    assert_eq!(*deleted_through.lock().unwrap(), vec![boundary]);
    assert!(channel.classical_retired_at.is_some());
    assert_eq!(open.private_key(), None);
    assert_eq!(
        channel.public_key.as_deref(),
        Some(feed.public_key.as_str())
    );
    assert_eq!(open.unreadable(), None);
    server.abort();
}

#[test]
fn an_older_api_without_an_encryption_column_means_sealed_v1() {
    let event: RelayEvent = serde_json::from_value(json!({
        "id": 1, "event_type": "push", "payload": "x", "received_at": "t", "encrypted": true
    }))
    .unwrap();
    assert_eq!(event.encryption, None);
    let response: RelayResponse = serde_json::from_value(json!({"events": []})).unwrap();
    assert_eq!(response.retention_horizon, None);
}

#[test]
fn the_horizon_clamps_a_missing_or_older_cursor_only() {
    let horizon = "2026-10-01T00:00:00.000Z";
    assert!(precedes_horizon(None, horizon));
    assert!(precedes_horizon(
        Some("2026-09-30T23:59:59.000Z|4"),
        horizon
    ));
    assert!(!precedes_horizon(
        Some("2026-10-01T00:00:00.000Z|4"),
        horizon
    ));
    assert!(!precedes_horizon(
        Some("2026-10-02T00:00:00.000Z|4"),
        horizon
    ));
    assert!(!precedes_horizon(
        Some("2026-09-30T00:00:00.000Z"),
        "not a time"
    ));
    assert_eq!(
        horizon_cursor(horizon).as_deref(),
        Some("2026-09-30T23:59:59.999Z")
    );
}

#[test]
fn the_wait_after_a_sync_follows_the_doorbell_and_a_rejection() {
    assert_eq!(
        delay_after(&Err(SyncError::Rejected), 0, true),
        MAX_FAILURE_BACKOFF
    );
    assert_eq!(
        delay_after(&Err(SyncError::Failed("x".into())), 2, true),
        Duration::from_secs(30)
    );
}

async fn count(db: &cairn_core_base::storage::LocalDb, sql: &str) -> i64 {
    db.query_opt_i64(sql, ()).await.unwrap().unwrap_or(0)
}

#[tokio::test]
async fn a_persistently_failing_github_event_does_not_park_the_bug_event_behind_it() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
    let feed = SealedFeed::new(&db).await;
    let poison = feed.poison_github_event(1);
    let poison_cursor = event_cursor(&poison);

    let cursor = apply_page(&orch, vec![poison], &feed.ctx()).await.unwrap();
    assert_eq!(cursor.as_deref(), Some(poison_cursor.as_str()));
    let channel = channel::get_relay_channel(&db).await.unwrap();
    assert_eq!(
        channel.last_event_sync.as_deref(),
        Some(poison_cursor.as_str())
    );
    assert_eq!(channel.health_state.as_deref(), Some("skipping"));
    assert_eq!(
        channel.health_reason.as_deref(),
        Some("relay_event_processing_failed")
    );
    assert_eq!(channel.failing_event_id.as_deref(), Some("1"));
    assert_eq!(
        channel.failing_event_at.as_deref(),
        Some("2026-10-18T20:00:01.000Z")
    );
    assert_eq!(channel.undeliverable_since_healthy, 1);
    assert!(channel.first_failure_at.is_some());
    assert_eq!(channel.consecutive_failures, None);

    let bug = feed.bug_event(3, "src_bugs", 7);
    let bug_cursor = event_cursor(&bug);
    let cursor = apply_page(&orch, vec![feed.poison_github_event(2), bug], &feed.ctx())
        .await
        .unwrap();
    assert_eq!(cursor.as_deref(), Some(bug_cursor.as_str()));
    assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM ingress_events WHERE status = 'ok' AND delivery_id = 'bug-report:7'"
            )
            .await,
            1
        );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM fact_log WHERE source = 'ingress'"
        )
        .await,
        1
    );
    let channel = channel::get_relay_channel(&db).await.unwrap();
    assert_eq!(
        channel.last_event_sync.as_deref(),
        Some(bug_cursor.as_str())
    );
    assert_eq!(channel.health_state.as_deref(), Some("healthy"));
    assert_eq!(channel.undeliverable_since_healthy, 0);
    assert!(channel.failing_event_id.is_none());
    assert!(channel.last_successful_delivery_at.is_some());
}

#[tokio::test]
async fn a_linear_event_that_could_not_be_queued_is_replayed() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
    let feed = SealedFeed::new(&db).await;
    crate::linear::tests::connect(&db, "p", "org").await;
    let page = || {
        let body = crate::linear::tests::body("created", "session-1");
        let session = RelayEvent {
            event_type: crate::linear::SESSION_EVENT.into(),
            payload: json!(seal::seal_v1_for_test(&body.to_string(), &feed.public_key)),
            delivery_id: Some("linear-1".into()),
            verification: Some("linear".into()),
            ..feed.bug_event(2, "src_p", 1)
        };
        vec![session, feed.bug_event(3, "src_bugs", 8)]
    };
    db.execute_batch("CREATE TRIGGER refuse_inbox BEFORE INSERT ON linear_inbound BEGIN SELECT RAISE(ABORT, 'disk is full'); END")
            .await
            .unwrap();

    let error = apply_page(&orch, page(), &feed.ctx()).await.unwrap_err();
    assert!(error.contains("disk is full"), "{error}");
    let channel = channel::get_relay_channel(&db).await.unwrap();
    assert_eq!(channel.last_event_sync, None);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM ingress_events").await, 1);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM linear_sessions").await, 0);

    db.execute_batch("DROP TRIGGER refuse_inbox").await.unwrap();
    let cursor = apply_page(&orch, page(), &feed.ctx()).await.unwrap();
    assert_eq!(cursor.as_deref(), Some("2026-10-18T20:00:03.000Z|3"));
    assert_eq!(count(&db, "SELECT COUNT(*) FROM linear_inbound").await, 1);
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM ingress_events WHERE status = 'ok'"
        )
        .await,
        2
    );
}

#[tokio::test]
async fn a_key_mismatch_still_pauses_the_cursor() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
    let feed = SealedFeed::new(&db).await;
    let (other_public, _) = seal::generate_keypair();
    let mut foreign = feed.bug_event(5, "src_bugs", 9);
    foreign.payload = json!(seal::seal_v1_for_test("{}", &other_public));

    apply_page(
        &orch,
        vec![foreign, feed.bug_event(6, "src_bugs", 10)],
        &feed.ctx(),
    )
    .await
    .unwrap_err();

    let channel = channel::get_relay_channel(&db).await.unwrap();
    assert_eq!(channel.last_event_sync, None);
    assert_eq!(channel.health_state.as_deref(), Some("suspect"));
    assert_eq!(count(&db, "SELECT COUNT(*) FROM ingress_events").await, 0);
}

#[tokio::test]
async fn a_github_event_without_a_connected_app_is_a_visible_skip() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = cairn_core::routes::fixture::orchestrator(temp.path(), &[]).await;
    let feed = SealedFeed::new(&db).await;
    let ctx = PageContext {
        app_slug: None,
        ..feed.ctx()
    };
    let event = feed.poison_github_event(7);
    let cursor = apply_page(&orch, vec![event], &ctx).await.unwrap();
    assert_eq!(cursor.as_deref(), Some("2026-10-18T20:00:07.000Z|7"));
    let channel = channel::get_relay_channel(&db).await.unwrap();
    assert_eq!(channel.health_state.as_deref(), Some("skipping"));
    assert_eq!(
        channel.health_reason.as_deref(),
        Some("github_not_connected")
    );
}

#[test]
fn failure_backoff_grows_exponentially_and_is_capped() {
    assert_eq!(failure_backoff(1), Duration::from_secs(15));
    assert_eq!(failure_backoff(2), Duration::from_secs(30));
    assert_eq!(failure_backoff(3), Duration::from_secs(60));
    assert_eq!(failure_backoff(7), MAX_FAILURE_BACKOFF);
    assert_eq!(failure_backoff(100), MAX_FAILURE_BACKOFF);
}
