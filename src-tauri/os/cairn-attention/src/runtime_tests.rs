use crate::{push, runtime::*, storage::*, wakes::*};
use cairn_db::turso::params;
use cairn_domain::{DeliveryUrgency, Message};
use conditions::{ConditionOutcome, WakeCondition};
use std::sync::{Arc, Mutex};

struct Host {
    db: Arc<LocalDb>,
    delivered: Mutex<Vec<String>>,
    nudges: Mutex<usize>,
}
impl RecipientHost for Host {
    fn ensure_thread_session<'a>(
        &'a self,
        conn: &'a TrackedConnection,
        thread_id: &'a str,
    ) -> BoxFuture<'a, DbResult<String>> {
        Box::pin(async move {
            conn.execute(
                "INSERT INTO session_attempts(thread_id) VALUES(?1)",
                params![thread_id],
            )
            .await?;
            Ok("job".into())
        })
    }
    fn job_is_fenced<'a>(
        &'a self,
        _: &'a TrackedConnection,
        job_id: &'a str,
    ) -> BoxFuture<'a, DbResult<bool>> {
        Box::pin(async move { Ok(job_id == "fenced") })
    }
    fn job_issue_is_resolved<'a>(
        &'a self,
        _: &'a TrackedConnection,
        job_id: &'a str,
    ) -> BoxFuture<'a, DbResult<bool>> {
        Box::pin(async move {
            match job_id {
                "unreadable" => Err(cairn_db::storage::DbError::internal("issue read failed")),
                other => Ok(other == "resolved"),
            }
        })
    }
}
impl AttentionHost for Host {
    fn evaluate_condition<'a>(&'a self, _: &'a WakeCondition) -> BoxFuture<'a, ConditionOutcome> {
        Box::pin(async move {
            ConditionOutcome::Matched {
                rows: "ready".into(),
                shown: 1,
                total: Some(1),
            }
        })
    }
    fn database_for_issue<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Arc<LocalDb>, String>> {
        Box::pin(async move { Ok(self.db.clone()) })
    }
    fn database_for_project<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Arc<LocalDb>> {
        Box::pin(async move { self.db.clone() })
    }
    fn database_for_job<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Arc<LocalDb>, String>> {
        Box::pin(async move { Ok(self.db.clone()) })
    }
    fn nudge(&self, _: &str, _: DeliveryUrgency) -> Result<(), String> {
        *self.nudges.lock().unwrap() += 1;
        Err("executor unavailable".into())
    }
    fn message<'a>(&'a self, _: &'a LocalDb, _: &'a str) -> BoxFuture<'a, Option<Message>> {
        Box::pin(async move { panic!("no message rendering expected") })
    }
    fn render_content<'a>(&'a self, _: ContentRequest<'a>) -> BoxFuture<'a, Option<String>> {
        Box::pin(async move { panic!("no content rendering expected") })
    }
    fn reference<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Option<cairn_common::references::ReferenceEntry>> {
        Box::pin(async move { panic!("no reference resolution expected") })
    }
    fn references_block<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Option<String>> {
        Box::pin(async move { panic!("no reference resolution expected") })
    }
    fn mark_thread_chapter<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a str,
        _: &'a str,
        _: &'a str,
        _: &'a str,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move { panic!("no chapter compaction expected") })
    }
    fn emit_change(&self, _: &str, _: Option<&str>) {}
    fn deliver<'a>(&'a self, request: DeliveryRequest<'a>) -> BoxFuture<'a, DeliveryOutcome> {
        Box::pin(async move {
            self.delivered.lock().unwrap().push(request.job_id.into());
            DeliveryOutcome::Persisted {
                message_id: request.message_id.unwrap_or("m").to_string(),
                job_id: request.job_id.to_string(),
            }
        })
    }
}
async fn fixture() -> (AttentionRuntime, Arc<Host>) {
    let db = Arc::new(migrated_test_db("attention-runtime.db").await);
    db.execute_script("INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
        INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','proj','/tmp',1,1);
        INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at) VALUES('thread','p','general','active','none',1,1);
        INSERT INTO jobs(id,project_id,thread_id,uri_segment,status,created_at,updated_at) VALUES('job','p','thread','thread','idle',1,1);
        INSERT INTO jobs(id,project_id,status,created_at,updated_at) VALUES('fenced','p','idle',1,1);
        INSERT INTO jobs(id,project_id,status,created_at,updated_at) VALUES('resolved','p','complete',1,1),('unreadable','p','idle',1,1),('active','p','idle',1,1);
        INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at) VALUES('run','p','job','live',1,1);").await.unwrap();
    db.exclusive(|conn| {
        Box::pin(async move {
            conn.execute("CREATE TABLE session_attempts(thread_id TEXT)", ())
                .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
    let host = Arc::new(Host {
        db: db.clone(),
        delivered: Mutex::new(vec![]),
        nudges: Mutex::new(0),
    });
    (AttentionRuntime::new(db, host.clone()), host)
}
async fn count(db: &LocalDb, sql: &str) -> i64 {
    db.query_one(sql.to_owned(), (), |row| row.i64(0))
        .await
        .unwrap()
}
fn event(job_id: &str) -> WakeEvent {
    WakeEvent {
        source: WakeSource::Process {
            reference: "process-1".into(),
        },
        fact_kind: "exited".into(),
        detail_uri: None,
        urgency: DeliveryUrgency::Queue,
        muted: crate::wakes::MutedDelivery::Drop,
        fact_key: None,
        delivery: WakeDelivery::Targeted {
            subscriber_job_id: job_id.into(),
            subscription_id: None,
            sender_name: None,
            message: "finished".into(),
            input_message_id: None,
            stored_message_id: None,
            reporter_uri: None,
        },
    }
}
#[tokio::test]
async fn closed_thread_preserves_one_shot_but_fenced_execution_consumes_it() {
    let (runtime, host) = fixture().await;
    let db = &host.db;
    for job in ["job", "fenced"] {
        subscribe_one_shot(db, job, "process", Some("process-1"), None, "agent")
            .await
            .unwrap();
    }
    db.execute("UPDATE threads SET status='closed'", ())
        .await
        .unwrap();
    assert_eq!(
        route_wake(&runtime, event("job")).await.unwrap(),
        WakeRouteAction::Dropped
    );
    assert_eq!(
        list_subscriptions_for_job(db, "job").await.unwrap().len(),
        1
    );
    assert_eq!(
        route_wake(&runtime, event("fenced")).await.unwrap(),
        WakeRouteAction::Dropped
    );
    assert!(list_subscriptions_for_job(db, "fenced")
        .await
        .unwrap()
        .is_empty());
    assert!(host.delivered.lock().unwrap().is_empty());
    db.execute("UPDATE threads SET status='active'", ())
        .await
        .unwrap();
    assert_eq!(
        route_wake(&runtime, event("job")).await.unwrap(),
        WakeRouteAction::Delivered
    );
    assert_eq!(
        route_wake(&runtime, event("job")).await.unwrap(),
        WakeRouteAction::Dropped
    );
    assert_eq!(*host.delivered.lock().unwrap(), ["job"]);
}
#[tokio::test]
async fn resolved_issue_drops_wake_and_spends_its_one_shot() {
    let (runtime, host) = fixture().await;
    let db = &host.db;
    for job in ["resolved", "unreadable", "active"] {
        subscribe_one_shot(db, job, "process", Some("process-1"), None, "agent")
            .await
            .unwrap();
    }
    assert_eq!(
        route_wake(&runtime, event("resolved")).await.unwrap(),
        WakeRouteAction::Dropped
    );
    assert!(
        list_subscriptions_for_job(db, "resolved")
            .await
            .unwrap()
            .is_empty(),
        "a resolved issue is never reopened (tenet 1465), so its one-shot is spent"
    );
    assert_eq!(
        route_wake(&runtime, event("unreadable")).await.unwrap(),
        WakeRouteAction::Dropped,
        "a read error fails closed"
    );
    assert_eq!(
        list_subscriptions_for_job(db, "unreadable")
            .await
            .unwrap()
            .len(),
        1,
        "an unread resolution spends nothing"
    );
    assert_eq!(
        route_wake(&runtime, event("active")).await.unwrap(),
        WakeRouteAction::Delivered
    );
    assert_eq!(*host.delivered.lock().unwrap(), ["active"]);
}

#[tokio::test]
async fn request_settlement_replay_spends_only_durably_delivered_assigned_watches() {
    let (runtime, host) = fixture().await;
    let db = &host.db;
    const KEY: &str = "request_settled:cairn://requests/1:done";
    db.execute_script(
        "INSERT INTO wake_subscriptions
            (id,job_id,source_kind,source_ref,fact_kinds_json,state,created_by,created_at,updated_at,one_shot,request_settlement_key)
         VALUES
            ('assigned','active','condition','cairn://requests/1','[\"request_settled\"]','active','agent',1,1,1,'request_settled:cairn://requests/1:done'),
            ('later','job','condition','cairn://requests/1','[\"request_settled\"]','active','agent',1,1,1,NULL),
            ('permanent','resolved','condition','cairn://requests/1','[\"request_settled\"]','active','agent',1,1,1,'request_settled:cairn://requests/1:done');
         INSERT INTO runner_events(id,runner_incarnation,kind,occurred_at_ms,detail_json)
         VALUES ('request_subscription_filed:assigned','fixture','request_subscription_filed',1000,
                 '{\"subscription_id\":\"assigned\",\"project_id\":\"p\"}');",
    ).await.unwrap();
    let event = WakeEvent {
        source: WakeSource::Condition {
            reference: "cairn://requests/1".into(),
        },
        fact_kind: "request_settled".into(),
        detail_uri: None,
        delivery: WakeDelivery::Broadcast {
            message: "done".into(),
        },
        urgency: DeliveryUrgency::Queue,
        muted: MutedDelivery::Drop,
        fact_key: Some(KEY.into()),
    };
    assert!(route_request_settlement(&runtime, &event).await.is_err());
    assert_eq!(*host.delivered.lock().unwrap(), ["active"]);
    assert_eq!(
        count(
            db,
            "SELECT count(*) FROM wake_subscriptions WHERE id='assigned'"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            db,
            "SELECT count(*) FROM wake_subscriptions WHERE id='permanent'"
        )
        .await,
        0
    );
    assert_eq!(
        count(
            db,
            "SELECT count(*) FROM runner_events WHERE kind='request_subscription_fired'"
        )
        .await,
        0
    );
    db.write(|conn| {
        Box::pin(async move {
            let receipt = receipt_conn(conn, KEY, &StableRecipient::Job("active".into()))
                .await?
                .unwrap();
            let message = receipt.message_id.unwrap();
            let (push, _) = crate::direct::settle_direct_for_job_conn(
                conn,
                "active",
                None,
                "system",
                "done",
                DeliveryUrgency::Queue,
                &message,
                None,
                cairn_domain::WakeCause::System,
            )
            .await?;
            settle_receipts_conn(conn, &[receipt.id], "active", Some(&message), Some(&push)).await
        })
    })
    .await
    .unwrap();
    assert_eq!(
        route_request_settlement(&runtime, &event).await.unwrap(),
        WakeRouteAction::Delivered
    );
    assert_eq!(
        route_request_settlement(&runtime, &event).await.unwrap(),
        WakeRouteAction::Dropped
    );
    assert_eq!(*host.delivered.lock().unwrap(), ["active"]);
    assert_eq!(
        count(
            db,
            "SELECT count(*) FROM wake_subscriptions WHERE id='assigned'"
        )
        .await,
        0
    );
    assert_eq!(
        count(
            db,
            "SELECT count(*) FROM wake_subscriptions WHERE id='later'"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            db,
            "SELECT count(*) FROM runner_events WHERE kind='request_subscription_fired'"
        )
        .await,
        1
    );
}

#[tokio::test]
async fn scheduled_occurrence_survives_failed_nudge_without_duplicate_delivery() {
    let (runtime, host) = fixture().await;
    let schedule = create_wake_schedule(&host.db, "thread", 300_000, "check later", "agent")
        .await
        .unwrap();
    let now = schedule.anchor_at;
    assert_eq!(
        fire_wake_schedule(&runtime, &schedule, now)
            .await
            .unwrap_err(),
        "executor unavailable"
    );
    assert_eq!(count(&host.db, "SELECT COUNT(*) FROM messages").await, 1);
    assert_eq!(push::list_pending(&host.db, "job").await.unwrap().len(), 1);
    assert!(
        !fire_wake_schedule(&runtime, &schedule, now).await.unwrap(),
        "stale caller snapshot must not replay committed occurrence"
    );
    assert_eq!(*host.nudges.lock().unwrap(), 1);
    assert_eq!(
        list_wake_schedules(&host.db, "thread").await.unwrap()[0].last_fired_occurrence_at,
        Some(now)
    );
    assert_live_schedule_settlement(&runtime, &host).await;
}

async fn assert_live_schedule_settlement(runtime: &AttentionRuntime, host: &Host) {
    let db = &host.db;
    let ready = schedules::create_live_wake_schedule(
        db,
        "thread",
        "check logs",
        "agent",
        "commit",
        "proj",
        0,
    )
    .await
    .unwrap();
    assert!(schedules::latch_live_wake_schedule(db, &ready.id, 100)
        .await
        .unwrap());
    let ready = schedules::load_active_wake_schedules(db)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.id == ready.id)
        .unwrap();
    assert!(!fire_wake_schedule(runtime, &ready, 99).await.unwrap());
    assert_eq!(
        fire_wake_schedule(runtime, &ready, 100).await.unwrap_err(),
        "executor unavailable"
    );
    assert!(!fire_wake_schedule(runtime, &ready, 101).await.unwrap());

    let waiting = schedules::create_live_wake_schedule(
        db,
        "thread",
        "check rollout",
        "agent",
        "cairn://p/proj/1",
        "proj",
        900,
    )
    .await
    .unwrap();
    assert!(schedules::mute_wake_schedule(db, "thread", &waiting.id)
        .await
        .unwrap());
    let reason = "issue closed without merging";
    assert_eq!(
        schedules::cancel_live_wake_schedule(runtime, &waiting, reason)
            .await
            .unwrap_err(),
        "executor unavailable"
    );
    assert!(
        !schedules::cancel_live_wake_schedule(runtime, &waiting, reason)
            .await
            .unwrap()
    );
    assert!(!schedules::latch_live_wake_schedule(db, &waiting.id, 200)
        .await
        .unwrap());
    assert!(!schedules::unmute_wake_schedule(db, "thread", &waiting.id)
        .await
        .unwrap());

    let persisted = list_wake_schedules(db, "thread").await.unwrap();
    let fired = persisted.iter().find(|row| row.id == ready.id).unwrap();
    assert_eq!(fired.state, "fired");
    assert_eq!(fired.last_fired_occurrence_at, Some(100));
    assert_eq!(fired.due_at(200), None);
    let cancelled = persisted.iter().find(|row| row.id == waiting.id).unwrap();
    assert_eq!(cancelled.state, "cancelled");
    assert_eq!(cancelled.live_cancel_reason.as_deref(), Some(reason));
    assert_eq!(cancelled.last_fired_occurrence_at, None);
    assert_eq!(count(db, "SELECT COUNT(*) FROM messages").await, 3);
    assert_eq!(push::list_pending(db, "job").await.unwrap().len(), 3);
    assert_eq!(*host.nudges.lock().unwrap(), 3);
}

#[tokio::test]
async fn conditional_edge_survives_failed_nudge_without_repeating_the_message() {
    let (runtime, host) = fixture().await;
    conditions::create_wake_condition(&host.db, "thread", "SELECT 1", "ready", false, "agent")
        .await
        .unwrap();
    assert_eq!(
        conditions::evaluate_thread_conditions(&runtime, "thread")
            .await
            .unwrap_err(),
        "executor unavailable"
    );
    let results = conditions::evaluate_thread_conditions(&runtime, "thread")
        .await
        .unwrap();
    assert!(
        !results[0].2,
        "the matched edge was committed before the failed nudge"
    );
    assert_eq!(count(&host.db, "SELECT COUNT(*) FROM messages").await, 1);
    assert_eq!(push::list_pending(&host.db, "job").await.unwrap().len(), 1);
    assert_eq!(*host.nudges.lock().unwrap(), 1);
}
#[tokio::test]
async fn failed_push_insert_rolls_back_host_session_work_message_and_schedule_cursor() {
    let (runtime, host) = fixture().await;
    let schedule = create_wake_schedule(&host.db, "thread", 300_000, "check later", "agent")
        .await
        .unwrap();
    host.db
        .exclusive(|conn| {
            Box::pin(async move {
                conn.execute("DROP TABLE attention_pushes", ()).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    assert!(fire_wake_schedule(&runtime, &schedule, schedule.anchor_at)
        .await
        .is_err());
    assert_eq!(
        count(&host.db, "SELECT COUNT(*) FROM session_attempts").await,
        0
    );
    assert_eq!(count(&host.db, "SELECT COUNT(*) FROM messages").await, 0);
    assert_eq!(
        list_wake_schedules(&host.db, "thread").await.unwrap()[0].last_fired_occurrence_at,
        None
    );
    assert_eq!(*host.nudges.lock().unwrap(), 0);
}

fn receipt() -> push::PushReceipt {
    push::PushReceipt {
        id: "push".into(),
        generation: 1,
    }
}

#[tokio::test]
async fn delivery_stamp_and_read_cursor_roll_back_together() {
    let db = migrated_test_db("attention-cursor.db").await;
    db.execute_script("INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
        INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','proj','/tmp',1,1);").await.unwrap();
    db.execute_script("INSERT INTO jobs(id,project_id,status,created_at,updated_at) VALUES('recipient','p','idle',1,1),('child','p','running',1,1);
        INSERT INTO runs(id,project_id,job_id,created_at,updated_at) VALUES('run','p','child',1,1);
        INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,created_at,updated_at) VALUES('turn-1','session','run','child',1,'completed',1,1);
        INSERT INTO events(id,run_id,sequence,timestamp,event_type,data,turn_id,created_at) VALUES('turn','run',1,1,'text','{}','turn-1',1);
        INSERT INTO attention_pushes(id,recipient,content_ref,wake,boundary,key,created_at) VALUES('push','recipient','cairn://p/proj/1','wake','event','catchup:child',1);").await.unwrap();
    let result: DbResult<()> = db
        .write(|conn| {
            Box::pin(async move {
                push::stamp_delivered_conn(conn, &[receipt()], "turn").await?;
                push::advance_read_cursors_conn(conn, &["push".into()]).await?;
                Err(DbError::Internal("carrying event aborted".into()))
            })
        })
        .await;
    assert!(result.is_err());
    assert_eq!(push::list_pending(&db, "recipient").await.unwrap().len(), 1);
    assert_eq!(
        push::read_cursor(&db, "recipient", "child").await.unwrap(),
        None
    );
    db.write(|conn| {
        Box::pin(async move {
            push::stamp_delivered_conn(conn, &[receipt()], "turn").await?;
            push::advance_read_cursors_conn(conn, &["push".into()]).await
        })
    })
    .await
    .unwrap();
    assert!(push::list_pending(&db, "recipient")
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        push::read_cursor(&db, "recipient", "child").await.unwrap(),
        Some(1)
    );
}
