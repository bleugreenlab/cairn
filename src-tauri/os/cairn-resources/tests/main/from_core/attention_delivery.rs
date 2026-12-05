//! Moved from cairn-core `orchestrator/attention_delivery.rs` (`tests`).

use cairn_core::internal::orchestrator::attention_delivery::testing::*;
use cairn_core::internal::orchestrator::attention_delivery::*;
use cairn_core::internal::orchestrator::attention_push::Boundary;
use cairn_core::internal::orchestrator::attention_push::Wake;

#[tokio::test]
async fn ordinary_push_is_reference_first_without_rendering_the_resource() {
    let db = migrated_db().await;
    seed(&db, "active", None, None).await;
    db.execute_script(
        "UPDATE issues SET description='expensive body sentinel' WHERE id='issue-1';",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    let uri = "cairn://p/proj/2/1/builder/create-pr";
    let push = cairn_core::internal::orchestrator::attention_push::Push {
        id: "push-review".into(),
        recipient: "watcher".into(),
        content_ref: uri.into(),
        wake: Wake::Wake,
        boundary: Boundary::Event,
        key: "review:child-job".into(),
        created_at: 1,
        delivered_event_id: None,
        generation: 1,
    };

    let rendered = render_push_resolved(&orch, &push).await;

    assert!(rendered.contains(&format!("Read {uri}")), "{rendered}");
    assert!(!rendered.contains("expensive body sentinel"), "{rendered}");
}

#[tokio::test]
async fn compact_push_batch_preserves_delivery_order() {
    let orch = test_orchestrator(migrated_db().await);
    let make_push =
        |id: &str, uri: &str| cairn_core::internal::orchestrator::attention_push::Push {
            id: id.into(),
            recipient: "watcher".into(),
            content_ref: uri.into(),
            wake: Wake::Wake,
            boundary: Boundary::Event,
            key: format!("review:{id}"),
            created_at: 1,
            delivered_event_id: None,
            generation: 1,
        };
    let pushes = vec![
        make_push("first", "cairn://p/proj/1/1/first/create-pr"),
        make_push("second", "cairn://p/proj/2/1/second/create-pr"),
        make_push("third", "cairn://p/proj/3/1/third/create-pr"),
    ];

    let rendered = render_pushes_resolved(&orch, &pushes).await.unwrap();

    let first = rendered.find(&pushes[0].content_ref).unwrap();
    let second = rendered.find(&pushes[1].content_ref).unwrap();
    let third = rendered.find(&pushes[2].content_ref).unwrap();
    assert!(first < second && second < third, "{rendered}");
}

#[tokio::test]
async fn direct_push_keeps_frozen_message_content_inline() {
    let db = migrated_db().await;
    db.execute_script(
        "INSERT INTO messages
           (id, channel_type, channel_id, sender_run_id, sender_name,
            content, created_at)
         VALUES
           ('direct-message', 'direct', NULL, NULL,
            'cairn://p/proj/1/1/sender', 'frozen direct content', 1);",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    let push = cairn_core::internal::orchestrator::attention_push::Push {
        id: "direct-push".into(),
        recipient: "watcher".into(),
        content_ref: "cairn://p/proj/1/1/watcher/messages".into(),
        wake: Wake::Wake,
        boundary: Boundary::Event,
        key: "direct:direct-message".into(),
        created_at: 1,
        delivered_event_id: None,
        generation: 1,
    };

    let rendered = render_push_resolved(&orch, &push).await;

    assert!(rendered.contains("frozen direct content"), "{rendered}");
    assert!(rendered.contains("sender/messages"), "{rendered}");
}

#[tokio::test]
async fn superseded_schedule_push_carries_the_newest_reason_inline() {
    let db = migrated_db().await;
    seed(&db, "active", None, None).await;
    db.execute_script(
        "INSERT INTO runs(id, project_id, job_id, issue_id, created_at, updated_at)
         VALUES('run-watcher','p','watcher','parent',1,1);",
    )
    .await
    .unwrap();
    db.write(|conn| {
        Box::pin(async move {
            cairn_core::messages::delivery::insert_system_direct_push_with_key_conn(
                conn,
                "watcher",
                "run-watcher",
                "old scheduled reason",
                cairn_core::messages::queued::DeliveryUrgency::Steer,
                Some("schedule:rule-1"),
            )
            .await?;
            cairn_core::messages::delivery::insert_system_direct_push_with_key_conn(
                conn,
                "watcher",
                "run-watcher",
                "newest scheduled reason",
                cairn_core::messages::queued::DeliveryUrgency::Steer,
                Some("schedule:rule-1"),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();

    let pushes = cairn_core::internal::orchestrator::attention_push::list_pending(&db, "watcher")
        .await
        .unwrap();
    assert_eq!(pushes.len(), 1, "stable schedule key must coalesce");
    let orch = test_orchestrator(db);
    let rendered = render_push_resolved(&orch, &pushes[0]).await;
    assert_eq!(pushes[0].content_ref, "cairn://p/proj/1/1/watcher");
    assert!(
        rendered.starts_with("Attention update (wake): scheduled wake — newest scheduled reason"),
        "{rendered}"
    );
    assert!(rendered.contains("newest scheduled reason"), "{rendered}");
    assert!(!rendered.contains("old scheduled reason"), "{rendered}");
}

/// A system direct push names its message by fingerprint whatever key it
/// coalesces under. Recognizing these by a prefix list let every producer
/// added after the list reach its recipient as a bare pointer home.
#[tokio::test]
async fn every_keyed_system_direct_carries_its_message_inline() {
    let db = migrated_db().await;
    seed(&db, "active", None, None).await;
    db.execute_script(
        "INSERT INTO runs(id, project_id, job_id, issue_id, created_at, updated_at)
         VALUES('run-watcher','p','watcher','parent',1,1);",
    )
    .await
    .unwrap();
    let keys = [
        "automation:a",
        "condition:c",
        "gate:g",
        "tenet-verdict:v",
        "tenet-contradiction:x",
        "queue:q",
    ];
    db.write(move |conn| {
        Box::pin(async move {
            for key in keys {
                cairn_core::messages::delivery::insert_system_direct_push_with_key_conn(
                    conn,
                    "watcher",
                    "run-watcher",
                    &format!("body of {key}"),
                    cairn_core::messages::queued::DeliveryUrgency::Passive,
                    Some(key),
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .unwrap();

    let pushes = cairn_core::internal::orchestrator::attention_push::list_pending(&db, "watcher")
        .await
        .unwrap();
    assert_eq!(pushes.len(), keys.len());
    let orch = test_orchestrator(db);
    for push in &pushes {
        let rendered = render_push_resolved(&orch, push).await;
        assert!(
            rendered.contains(&format!("body of {}", push.key)),
            "{rendered}"
        );
    }
}
