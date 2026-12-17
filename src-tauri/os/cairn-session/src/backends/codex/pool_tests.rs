use super::*;

use std::sync::atomic::AtomicUsize;

fn scripted_client() -> Arc<AppServerClient> {
    Arc::new(AppServerClient::for_test_scripted(
        Vec::new(),
        Arc::new(Mutex::new(Vec::new())),
    ))
}

fn no_turn() -> Arc<Mutex<Option<String>>> {
    Arc::new(Mutex::new(None))
}

fn turn(id: &str) -> Arc<Mutex<Option<String>>> {
    Arc::new(Mutex::new(Some(id.to_string())))
}

fn call(
    server: &Arc<PooledAppServer>,
    thread: &str,
    run: &str,
) -> (PooledAttachment, Receiver<Value>) {
    server
        .attach_for_test(thread, AttachmentKind::OneShot, Some(run), None, no_turn())
        .unwrap()
}

fn notification(thread_id: &str, method: &str) -> Value {
    serde_json::json!({ "method": method, "params": { "threadId": thread_id } })
}

fn active_goal(thread: &str) -> Value {
    serde_json::json!({
        "threadId": thread, "objective": "keep going", "status": "active",
        "tokenBudget": null, "tokensUsed": 0, "timeUsedSeconds": 0,
        "createdAt": 0, "updatedAt": 0
    })
}

/// A client that answers every release request as Codex does, recording
/// each, and lists `loaded` for `thread/loaded/list`.
fn releasing_client(
    requests: Arc<Mutex<Vec<Value>>>,
    loaded: Arc<Mutex<Vec<String>>>,
) -> Arc<AppServerClient> {
    Arc::new(AppServerClient::for_test_responding(
        move |request| match request["method"].as_str() {
            Some("thread/goal/get") => Ok(serde_json::json!({ "result": { "goal": null } })),
            Some("thread/unsubscribe") => {
                Ok(serde_json::json!({ "result": { "status": "unsubscribed" } }))
            }
            Some("thread/loaded/list") => Ok(serde_json::json!({
                "result": { "data": lock(&loaded).clone(), "nextCursor": null }
            })),
            Some("turn/interrupt") => Ok(serde_json::json!({ "result": {} })),
            other => Err(format!("unexpected request {other:?}")),
        },
        requests,
    ))
}

fn methods(requests: &Mutex<Vec<Value>>) -> Vec<String> {
    lock(requests)
        .iter()
        .map(|request| request["method"].as_str().unwrap_or_default().to_string())
        .collect()
}

/// Each request's method, with the turn it names if it names one.
fn sent_turns(requests: &Mutex<Vec<Value>>) -> Vec<(String, Option<String>)> {
    lock(requests)
        .iter()
        .map(|request| {
            (
                request["method"].as_str().unwrap_or_default().to_string(),
                request["params"]["turnId"].as_str().map(str::to_string),
            )
        })
        .collect()
}

/// A build that panics under its key's init lock must not leave the key
/// unusable, nor the lock behind once nobody holds it; a refused build frees
/// its shard's id once its last ticket is gone, never to be reused.
#[test]
fn a_panicking_build_does_not_wedge_its_key() {
    let pool = Arc::new(CodexAppServerPool::default());
    let key = versioned_key("a", Some("1.0.0"));
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut ticket = pool.reserve_slot(&key);
        let _ = pool.start_shard(&mut ticket, |_| panic!("build panicked"));
    }));
    assert!(panicked.is_err());
    assert!(
        lock(&pool.pools).is_empty(),
        "the panicked shard's ticket gave it back"
    );

    let mut ticket = pool.reserve_slot(&key);
    let refused_id = ticket.server_id().to_string();
    let refused = pool.start_shard(&mut ticket, |_| Err("refused".to_string()));
    assert_eq!(refused.err().as_deref(), Some("refused"));
    drop(ticket);
    assert_ne!(pool.reserve_slot(&key).server_id(), refused_id);
    let mut other = pool.reserve_slot(&versioned_key("b", Some("1.0.0")));
    let _ = pool.start_shard(&mut other, |_| Err("refused".to_string()));
    assert!(
        lock(&pool.init_locks).len() <= 1,
        "unheld init locks are pruned"
    );
}

// The host maps a pooled thread's threadId back to its authenticated run,
// published before turn/start and ended by the release.
#[test]
fn a_binding_maps_its_run_and_ends_with_its_release() {
    let pool = CodexAppServerPool::default();
    let server = PooledAppServer::for_test(scripted_client());
    pool.insert_test_server("identity-a".to_string(), server.clone());

    let (one, _rx) = call(&server, "thread-1", "run-1");
    let (_two, _rx2) = call(&server, "thread-2", "run-2");
    assert_eq!(
        pool.binding_for_thread("thread-1"),
        Some(CallBinding {
            run_id: "run-1".to_string(),
            generation: one.identity().generation
        })
    );
    assert!(pool.binding_for_thread("thread-unknown").is_none());

    one.release();
    assert!(pool.binding_for_thread("thread-1").is_none());
    assert_eq!(
        pool.binding_for_thread("thread-2").map(|b| b.run_id),
        Some("run-2".to_string())
    );
}

// A notification carrying threadId lands only on its owner's channel.
#[test]
fn deliver_routes_notifications_by_thread_id() {
    let server = PooledAppServer::for_test(scripted_client());
    let (_a, rx_a) = call(&server, "thread-a", "run-a");
    let (_b, rx_b) = call(&server, "thread-b", "run-b");

    server.deliver(notification("thread-a", "item/agentMessage/delta"));
    server.deliver(notification("thread-b", "turn/completed"));
    server.deliver(notification("thread-a", "turn/completed"));

    let drained = |rx: &Receiver<Value>| -> Vec<String> {
        rx.try_iter()
            .map(|message| message["method"].as_str().unwrap().to_string())
            .collect()
    };
    assert_eq!(
        drained(&rx_a),
        ["item/agentMessage/delta", "turn/completed"]
    );
    assert_eq!(drained(&rx_b), ["turn/completed"]);
}

// A completion's thread routes its own notifications but binds no run: a
// stray tool call on it resolves to nothing, and dropping its attachment
// removes it.
#[test]
fn a_completion_routes_without_a_run_binding_and_cleans_up_on_drop() {
    let pool = CodexAppServerPool::default();
    let server = PooledAppServer::for_test(scripted_client());
    pool.insert_test_server("identity-a".to_string(), server.clone());

    let (completion, rx) = server
        .attach_for_test("thread-c", AttachmentKind::OneShot, None, None, no_turn())
        .unwrap();
    assert!(pool.binding_for_thread("thread-c").is_none());
    server.deliver(notification("thread-c", "turn/completed"));
    assert!(rx.try_recv().is_ok(), "its notifications still route");

    drop(completion);
    assert!(
        matches!(rx.recv(), Err(crossbeam_channel::RecvError)),
        "dropping the attachment deregisters the thread"
    );
    assert!(!server.router.is_routed("thread-c"));
}

// A server death closes every route before the loss is handled. A reader that
// unwinds through its attachment in between must not erase its binding, or
// its run would never be reported; an attachment released on a live route
// still ends its binding.
#[test]
fn a_route_closed_by_the_server_s_death_keeps_its_run_binding() {
    let host = Arc::new(TestPoolHost::default());
    let server = PooledAppServer::for_test_hosted(scripted_client(), host.clone());
    let (done, _rx) = call(&server, "thread-done", "run-done");
    let (live, _rx2) = call(&server, "thread-live", "run-live");

    drop(done);
    assert!(server.binding("thread-done").is_none());

    server.router.close();
    drop(live);
    assert_eq!(
        server.binding("thread-live").map(|b| b.run_id),
        Some("run-live".to_string())
    );
    server.channel_closed();
    let lost = lock(&host.lost);
    assert_eq!(lost.len(), 1);
    assert_eq!(
        lost[0].attachments[0].identity.run_id.as_deref(),
        Some("run-live")
    );
}

// A server-scoped lookup answers only for that server's own threads, and
// nothing answers for a server once it is lost.
#[test]
fn a_server_scoped_lookup_sees_only_that_server_s_threads() {
    let pool = CodexAppServerPool::default();
    let a = PooledAppServer::for_test(scripted_client());
    let b = PooledAppServer::for_test(scripted_client());
    assert_ne!(a.id(), b.id());
    pool.insert_test_server("identity-a".to_string(), a.clone());
    pool.insert_test_server("identity-b".to_string(), b.clone());
    let _on_a = call(&a, "thread-a", "run-a");
    let _on_b = call(&b, "thread-b", "run-b");

    assert_eq!(
        pool.binding_for_server_thread(a.id(), "thread-a")
            .map(|binding| binding.run_id),
        Some("run-a".to_string())
    );
    assert!(pool.binding_for_server_thread(a.id(), "thread-b").is_none());
    assert!(pool
        .binding_for_server_thread("codex-pool-unknown", "thread-a")
        .is_none());

    a.router.close();
    assert!(
        pool.binding_for_server_thread(a.id(), "thread-a").is_none(),
        "a closed server's credential speaks for nothing"
    );
}

// A finalized run's threads stop resolving on every server, retiring ones
// included, while its neighbours and its threads' routes stay; a server lost
// afterwards has nothing to report for it.
#[test]
fn releasing_a_run_ends_its_bindings_and_nothing_else() {
    let pool = CodexAppServerPool::default();
    let host = Arc::new(TestPoolHost::default());
    let live = PooledAppServer::for_test_hosted(scripted_client(), host.clone());
    let retiring = PooledAppServer::for_test(scripted_client());
    pool.insert_test_server("identity-a".to_string(), live.clone());
    lock(&pool.retiring).push(retiring.clone());
    let _a = call(&live, "thread-a", "run-ended");
    let _b = call(&live, "thread-b", "run-other");
    let _c = call(&retiring, "thread-c", "run-ended");

    pool.release_run("run-ended");

    for thread in ["thread-a", "thread-c"] {
        assert!(pool.binding_for_thread(thread).is_none(), "{thread}");
    }
    assert_eq!(
        pool.binding_for_thread("thread-b").map(|b| b.run_id),
        Some("run-other".to_string())
    );
    assert!(live.router.is_routed("thread-a"), "its reader winds down");
    pool.release_run("run-ended");

    live.channel_closed();
    let lost = lock(&host.lost);
    let runs: Vec<_> = lost[0]
        .attachments
        .iter()
        .map(|lost| lost.identity.run_id.clone().unwrap())
        .collect();
    assert_eq!(runs, ["run-other"], "the finalized run is not reported");
}

// After a swap, a drained old server is shut down at once, a busy one keeps
// serving its threads until the last is let go, and the current one is left
// alone. A retired server shut down drained is closed, not lost.
#[test]
fn retiring_closes_old_servers_once_drained_and_keeps_the_current_one() {
    let pool = CodexAppServerPool::default();
    let host = Arc::new(TestPoolHost::default());
    let idle_old = PooledAppServer::for_test(scripted_client());
    let busy_old = PooledAppServer::for_test_hosted(scripted_client(), host.clone());
    let current = PooledAppServer::for_test(scripted_client());
    pool.insert_test_server(versioned_key("a", Some("1.0.0")), idle_old.clone());
    pool.insert_test_server(versioned_key("b", None), busy_old.clone());
    pool.insert_test_server(versioned_key("a", Some("2.0.0")), current.clone());
    let (old_call, _rx) = call(&busy_old, "thread-old", "run-old");

    pool.retire_versions_except("2.0.0");

    assert!(idle_old.is_closed());
    assert!(!busy_old.is_closed());
    assert!(!current.is_closed());
    let keys: Vec<PoolKey> = lock(&pool.pools).keys().cloned().collect();
    assert_eq!(keys, vec![versioned_key("a", Some("2.0.0"))]);
    assert_eq!(
        pool.binding_for_thread("thread-old").map(|b| b.run_id),
        Some("run-old".to_string()),
        "a retiring server still attributes its threads"
    );

    drop(old_call);
    assert!(busy_old.settle_releases(Duration::from_secs(5)));
    assert!(busy_old.is_closed(), "shut down once its last release ran");
    assert_eq!(
        busy_old.reserve_for_test("thread-late").err(),
        Some(AttachRefused::ServerGone),
        "a thread that reaches a closed server is refused"
    );
    busy_old.channel_closed();
    assert!(lock(&host.lost).is_empty(), "planned cleanup is not a loss");
    assert!(!current.is_closed());
}

// Releasing a thread pauses an active goal, interrupts its live turn, and
// only then unsubscribes it, with its binding already ended; a second release
// sends nothing. The snapshot then reports the thread awaiting unload and
// names its key only by digest.
#[test]
fn release_pauses_interrupts_then_unsubscribes_once_with_the_binding_ended() {
    let cell: Arc<Mutex<Option<Arc<PooledAppServer>>>> = Arc::default();
    let bound_at_unsubscribe = Arc::new(Mutex::new(Vec::new()));
    let requests = Arc::new(Mutex::new(Vec::new()));
    let client = {
        let cell = cell.clone();
        let bound = bound_at_unsubscribe.clone();
        Arc::new(AppServerClient::for_test_responding(
            move |request| match request["method"].as_str() {
                Some("thread/goal/get") => {
                    let thread = request["params"]["threadId"].as_str().unwrap();
                    let goal = (thread == "thread-busy").then(|| active_goal(thread));
                    Ok(serde_json::json!({ "result": { "goal": goal } }))
                }
                Some("thread/goal/set") => Ok(serde_json::json!({ "result": {} })),
                Some("turn/interrupt") => Ok(serde_json::json!({ "result": {} })),
                Some("thread/unsubscribe") => {
                    let thread = request["params"]["threadId"].as_str().unwrap();
                    let server = lock(&cell).clone().unwrap();
                    lock(&bound).push(server.binding(thread).is_some());
                    Ok(serde_json::json!({ "result": { "status": "unsubscribed" } }))
                }
                other => Err(format!("unexpected request {other:?}")),
            },
            requests.clone(),
        ))
    };
    let server = PooledAppServer::for_test_in(
        client,
        Arc::new(TestPoolHost::default()),
        "codex-oauth:secret-account@codex-1.0.0",
        Weak::new(),
    );
    *lock(&cell) = Some(server.clone());
    let pool = CodexAppServerPool::default();
    pool.insert_test_server("codex-oauth:secret-account".to_string(), server.clone());
    let (busy, _rx) = server
        .attach_for_test(
            "thread-busy",
            AttachmentKind::Session,
            Some("run-busy"),
            Some("session-busy"),
            turn("turn-1"),
        )
        .unwrap();
    let (idle, _rx2) = call(&server, "thread-idle", "run-idle");

    busy.release();
    busy.release();
    idle.release();
    assert!(server.settle_releases(Duration::from_secs(5)));

    let sent: Vec<(String, Value)> = lock(&requests)
        .iter()
        .map(|request| {
            (
                request["method"].as_str().unwrap_or_default().to_string(),
                request["params"].clone(),
            )
        })
        .collect();
    assert_eq!(
        sent,
        vec![
            (
                "thread/goal/get".to_string(),
                serde_json::json!({ "threadId": "thread-busy" })
            ),
            (
                "thread/goal/set".to_string(),
                serde_json::json!({ "threadId": "thread-busy", "status": "paused" })
            ),
            (
                "turn/interrupt".to_string(),
                serde_json::json!({ "threadId": "thread-busy", "turnId": "turn-1" })
            ),
            (
                "thread/unsubscribe".to_string(),
                serde_json::json!({ "threadId": "thread-busy" })
            ),
            (
                "thread/goal/get".to_string(),
                serde_json::json!({ "threadId": "thread-idle" })
            ),
            (
                "thread/unsubscribe".to_string(),
                serde_json::json!({ "threadId": "thread-idle" })
            ),
        ],
        "the goal is paused before the interrupt, both before the unsubscribe, once each"
    );
    assert_eq!(
        *lock(&bound_at_unsubscribe),
        vec![false, false],
        "the binding ends before the unsubscribe"
    );
    assert!(!server.router.is_routed("thread-busy"));

    let snapshot = pool.snapshot();
    let only = &snapshot.servers[0];
    assert_eq!(only.live_threads, 0);
    let mut awaiting: Vec<&str> = only
        .awaiting_unload
        .iter()
        .map(|thread| thread.thread_id.as_str())
        .collect();
    awaiting.sort();
    assert_eq!(awaiting, vec!["thread-busy", "thread-idle"]);
    assert_eq!(only.key_digest.len(), 12);
    let rendered = serde_json::to_string(&snapshot).unwrap();
    assert!(!rendered.contains("secret-account"), "{rendered}");
}

// A goal turn Codex spawned just before the pause is one the reader never
// named; the release keeps reading until it appears, and interrupts it
// before unsubscribing.
#[test]
fn release_interrupts_a_goal_turn_that_appears_after_the_pause() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let reads = Arc::new(AtomicU64::new(0));
    let client = {
        let reads = reads.clone();
        Arc::new(AppServerClient::for_test_responding(
            move |request| match request["method"].as_str() {
                Some("thread/goal/get") => {
                    Ok(serde_json::json!({ "result": { "goal": active_goal("thread-goal") } }))
                }
                Some("thread/goal/set") => Ok(serde_json::json!({ "result": {} })),
                Some("thread/read") => {
                    let ended = serde_json::json!({ "id": "turn-1", "status": "completed" });
                    let turns = if reads.fetch_add(1, Ordering::SeqCst) == 0 {
                        serde_json::json!([ended])
                    } else {
                        serde_json::json!([ended, { "id": "turn-goal", "status": "inProgress" }])
                    };
                    Ok(serde_json::json!({
                        "result": { "thread": { "id": "thread-goal", "turns": turns } }
                    }))
                }
                Some("turn/interrupt") => match request["params"]["turnId"].as_str() {
                    Some("turn-goal") => Ok(serde_json::json!({ "result": {} })),
                    _ => Err(serde_json::json!({
                        "code": -32600, "message": "no active turn to interrupt"
                    })
                    .to_string()),
                },
                Some("thread/unsubscribe") => {
                    Ok(serde_json::json!({ "result": { "status": "unsubscribed" } }))
                }
                other => Err(format!("unexpected request {other:?}")),
            },
            requests.clone(),
        ))
    };
    let server = PooledAppServer::for_test(client.clone());
    let (session, _rx) = server
        .attach_for_test(
            "thread-goal",
            AttachmentKind::Session,
            Some("run-goal"),
            None,
            turn("turn-1"),
        )
        .unwrap();

    session.release();
    assert!(server.settle_releases(Duration::from_secs(10)));

    let turn = |turn: &str| Some(turn.to_string());
    assert_eq!(
        sent_turns(&requests),
        vec![
            ("thread/goal/get".to_string(), None),
            ("thread/goal/set".to_string(), None),
            ("turn/interrupt".to_string(), turn("turn-1")),
            ("thread/read".to_string(), None),
            ("thread/read".to_string(), None),
            ("turn/interrupt".to_string(), turn("turn-goal")),
            ("thread/unsubscribe".to_string(), None),
        ],
        "the spawned goal turn is found once listed and interrupted before the unsubscribe"
    );
    assert_eq!(
        client.take_interrupt_cause("turn-goal"),
        Some(cairn_models::interface::session::InterruptCause::ThreadRelease)
    );
}

// While a thread's release is unconfirmed it cannot be attached again on its
// server: a late unsubscribe would land on the newer owner. Once confirmed it
// can, and the older attachment can then neither release nor unbind it.
#[test]
fn a_thread_is_fenced_until_its_release_is_confirmed_and_a_stale_attachment_cannot_touch_its_successor(
) {
    let silent = Arc::new(Mutex::new(Vec::new()));
    let server =
        PooledAppServer::for_test(Arc::new(AppServerClient::for_test_silent(silent.clone())));
    let (old, _rx) = call(&server, "thread-x", "run-old");
    old.release_within(Duration::from_millis(50));
    assert!(matches!(
        server.reserve_for_test("thread-x").err(),
        Some(AttachRefused::ReleasePending { .. })
    ));
    assert!(server.settle_releases(Duration::from_secs(5)));
    assert_eq!(
        server.snapshot(false).release_uncertain,
        vec!["thread-x".to_string()]
    );
    assert!(
        matches!(
            server.reserve_for_test("thread-x").err(),
            Some(AttachRefused::ReleasePending { .. })
        ),
        "an unconfirmed release still fences the thread"
    );

    let requests = Arc::new(Mutex::new(Vec::new()));
    let server = PooledAppServer::for_test(releasing_client(requests.clone(), Arc::default()));
    let (old, _rx) = call(&server, "thread-y", "run-old");
    old.release();
    assert!(server.settle_releases(Duration::from_secs(5)));
    let (new, _rx) = server
        .attach_for_test(
            "thread-y",
            AttachmentKind::Session,
            Some("run-new"),
            None,
            turn("turn-new"),
        )
        .unwrap();
    assert!(new.identity().generation > old.identity().generation);
    let sent = lock(&requests).len();

    old.release();
    drop(old);
    assert!(server.settle_releases(Duration::from_secs(5)));
    assert_eq!(
        lock(&requests).len(),
        sent,
        "the stale attachment sent nothing"
    );
    assert!(new.is_current());
    assert_eq!(
        server.binding("thread-y").map(|b| b.run_id),
        Some("run-new".to_string())
    );
    assert!(server.router.is_routed("thread-y"));
}

// A thread an open reserved but never attached is let go: released on the
// server when the open had reached it there, simply freed when it had not.
#[test]
fn a_reservation_dropped_unattached_releases_only_what_it_opened() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let server = PooledAppServer::for_test(releasing_client(requests.clone(), Arc::default()));

    drop(server.reserve_for_test("thread-unopened").unwrap());
    assert!(server.reserve_for_test("thread-unopened").is_ok());

    let mut opened = server.reserve_for_test("thread-opened").unwrap();
    assert!(matches!(
        server.reserve_for_test("thread-opened").err(),
        Some(AttachRefused::Held(_))
    ));
    opened.opened();
    drop(opened);
    assert!(server.settle_releases(Duration::from_secs(5)));
    assert_eq!(
        methods(&requests),
        ["thread/goal/get", "thread/unsubscribe"],
        "only the opened thread is released"
    );
    assert_eq!(lock(&requests)[1]["params"]["threadId"], "thread-opened");
    assert!(server.reserve_for_test("thread-opened").is_ok());
}

// A silent server bounds every request of a release: the binding still ends,
// the thread is reported uncertain, and the attachment's next release
// retries rather than doing nothing.
#[test]
fn a_silent_server_bounds_the_release_and_leaves_it_retryable() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let server =
        PooledAppServer::for_test(Arc::new(AppServerClient::for_test_silent(requests.clone())));
    let (stuck, _rx) = server
        .attach_for_test(
            "thread-stuck",
            AttachmentKind::OneShot,
            Some("run-stuck"),
            None,
            turn("turn-1"),
        )
        .unwrap();

    stuck.release_within(Duration::from_millis(100));
    assert!(server.binding("thread-stuck").is_none());
    assert!(!server.router.is_routed("thread-stuck"));
    assert!(server.settle_releases(Duration::from_secs(5)));
    let snapshot = server.snapshot(false);
    assert_eq!(snapshot.release_uncertain, vec!["thread-stuck".to_string()]);
    assert!(snapshot.awaiting_unload.is_empty());

    let sent = lock(&requests).len();
    stuck.release_within(Duration::from_millis(50));
    assert!(server.settle_releases(Duration::from_secs(5)));
    assert!(
        lock(&requests).len() > sent,
        "an unconfirmed release is retried"
    );
    std::mem::forget(stuck);
}

// A server that stops reading its stdin blocks every write to it. A release
// writes nothing itself, so it returns at once with the binding and route
// gone; the release worker waits on the pipe instead. The barrier is the
// gate: nothing is asserted about the binding until the release has
// returned, and the release returns before the gate opens.
#[test]
fn a_server_that_stops_reading_cannot_hold_up_a_release() {
    let (unblock, gate) = crossbeam_channel::bounded::<()>(0);
    let server = PooledAppServer::for_test(Arc::new(AppServerClient::for_test_unread(gate)));
    let attachments: Vec<PooledAttachment> = ["thread-a", "thread-b"]
        .into_iter()
        .map(|thread| {
            let (attachment, _rx) = server
                .attach_for_test(
                    thread,
                    AttachmentKind::Session,
                    Some(&format!("run-{thread}")),
                    None,
                    turn("turn-1"),
                )
                .unwrap();
            attachment.release();
            attachment
        })
        .collect();
    for thread in ["thread-a", "thread-b"] {
        assert!(server.binding(thread).is_none(), "{thread}");
        assert!(!server.router.is_routed(thread), "{thread}");
    }
    assert!(
        !server.settle_releases(Duration::from_millis(200)),
        "the worker is still blocked on the unread pipe"
    );

    drop(unblock);
    assert!(server.settle_releases(Duration::from_secs(5)));
    assert_eq!(
        server.snapshot(false).release_uncertain,
        vec!["thread-a".to_string(), "thread-b".to_string()]
    );
    drop(attachments);
}

// A retiring server is shut down only once its releases have run, so an
// active goal is paused before the process goes. A release whose worker is
// blocked in a write the server never reads still returns at once, and the
// server stays up until that worker gives way.
#[test]
fn a_retiring_server_shuts_down_only_after_its_releases_ran() {
    let (unblock, gate) = crossbeam_channel::bounded::<()>(0);
    let server = PooledAppServer::for_test(Arc::new(AppServerClient::for_test_unread(gate)));
    let (a, _rx_a) = call(&server, "thread-a", "run-a");
    let (b, _rx_b) = call(&server, "thread-b", "run-b");
    server.retiring.store(true, Ordering::SeqCst);

    a.release();
    assert!(
        !server.settle_releases(Duration::from_millis(200)),
        "A's release worker is blocked in its write"
    );
    assert!(!server.is_closed(), "B's route still holds the server open");

    b.release();
    assert!(
        !server.is_closed(),
        "no route is left, but the releases have not run"
    );

    drop(unblock);
    assert!(server.settle_releases(Duration::from_secs(5)));
    assert!(
        server.is_closed(),
        "shut down once its releases ran, unconfirmed or not"
    );
    drop((a, b));
}

// Unsubscribing stops neither a turn nor a goal, so a confirmed unsubscribe
// after an unconfirmed interrupt leaves the thread uncertain and fenced. The
// sweep's retry still owes that turn its interrupt: it is fenced until Codex
// says the turn is no longer running, however often the unsubscribe answers.
#[test]
fn a_confirmed_unsubscribe_after_an_unconfirmed_interrupt_keeps_the_thread_fenced() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let interrupts = Arc::new(AtomicUsize::new(0));
    let client = {
        let interrupts = interrupts.clone();
        Arc::new(AppServerClient::for_test_responding(
            move |request| match request["method"].as_str() {
                Some("thread/goal/get") => Ok(serde_json::json!({ "result": { "goal": null } })),
                Some("turn/interrupt") => {
                    if interrupts.fetch_add(1, Ordering::SeqCst) < 2 {
                        Err("the server could not stop the turn".to_string())
                    } else {
                        Err(serde_json::json!({
                            "code": -32600, "message": "no active turn to interrupt"
                        })
                        .to_string())
                    }
                }
                Some("thread/unsubscribe") => {
                    Ok(serde_json::json!({ "result": { "status": "unsubscribed" } }))
                }
                other => Err(format!("unexpected request {other:?}")),
            },
            requests.clone(),
        ))
    };
    let server = PooledAppServer::for_test(client);
    let (session, _rx) = server
        .attach_for_test(
            "thread-hot",
            AttachmentKind::Session,
            Some("run-hot"),
            None,
            turn("turn-hot"),
        )
        .unwrap();

    session.release();
    assert!(server.settle_releases(Duration::from_secs(5)));

    assert_eq!(
        methods(&requests),
        ["thread/goal/get", "turn/interrupt", "thread/unsubscribe"]
    );
    assert_eq!(
        server.snapshot(false).release_uncertain,
        vec!["thread-hot".to_string()]
    );
    assert!(server.snapshot(false).awaiting_unload.is_empty());
    assert!(matches!(
        server.reserve_for_test("thread-hot").err(),
        Some(AttachRefused::ReleasePending { .. })
    ));

    // The sweep retries, and the turn's interrupt is still unconfirmed.
    server.retry_uncertain_releases();
    assert!(server.settle_releases(Duration::from_secs(5)));
    let interrupted_turns: Vec<Option<String>> = sent_turns(&requests)
        .into_iter()
        .filter(|(method, _)| method == "turn/interrupt")
        .map(|(_, turn)| turn)
        .collect();
    assert_eq!(
        interrupted_turns,
        vec![Some("turn-hot".to_string()); 2],
        "the retry interrupts the owed turn again"
    );
    assert!(
        matches!(
            server.reserve_for_test("thread-hot").err(),
            Some(AttachRefused::ReleasePending { .. })
        ),
        "still fenced: the turn may still be running"
    );

    // Once Codex says the turn is not running, the fence lifts.
    server.retry_uncertain_releases();
    assert!(server.settle_releases(Duration::from_secs(5)));
    assert!(server.snapshot(false).release_uncertain.is_empty());
    assert!(server.reserve_for_test("thread-hot").is_ok());
    std::mem::forget(session);
}

// A pause Codex applied but whose reply was lost leaves the search for a goal
// turn spawned before it owed. The retry reads the goal paused, still
// searches, and interrupts the spawned turn before the fence can lift.
#[test]
fn a_pause_whose_reply_was_lost_keeps_the_spawned_turn_search_owed() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let spawned = Arc::new(AtomicBool::new(false));
    let goal_set = Arc::new(AtomicBool::new(false));
    let client = {
        let spawned = spawned.clone();
        let goal_set = goal_set.clone();
        Arc::new(AppServerClient::for_test_responding(
            move |request| match request["method"].as_str() {
                Some("thread/goal/get") => {
                    let mut goal = active_goal("thread-goal");
                    if goal_set.load(Ordering::SeqCst) {
                        goal["status"] = serde_json::json!("paused");
                    }
                    Ok(serde_json::json!({ "result": { "goal": goal } }))
                }
                // Codex applies the pause, but its answer never arrives.
                Some("thread/goal/set") => {
                    goal_set.store(true, Ordering::SeqCst);
                    Err("codex app-server request thread/goal/set gave no answer before its deadline".to_string())
                }
                Some("thread/read") => {
                    let turns = if spawned.load(Ordering::SeqCst) {
                        serde_json::json!([{ "id": "turn-goal", "status": "inProgress" }])
                    } else {
                        serde_json::json!([])
                    };
                    Ok(serde_json::json!({
                        "result": { "thread": { "id": "thread-goal", "turns": turns } }
                    }))
                }
                Some("turn/interrupt") => Ok(serde_json::json!({ "result": {} })),
                Some("thread/unsubscribe") => {
                    Ok(serde_json::json!({ "result": { "status": "unsubscribed" } }))
                }
                other => Err(format!("unexpected request {other:?}")),
            },
            requests.clone(),
        ))
    };
    let server = PooledAppServer::for_test(client);
    let (session, _rx) = server
        .attach_for_test(
            "thread-goal",
            AttachmentKind::Session,
            Some("run-goal"),
            None,
            no_turn(),
        )
        .unwrap();

    session.release();
    assert!(server.settle_releases(Duration::from_secs(15)));
    assert!(
        matches!(
            server.reserve_for_test("thread-goal").err(),
            Some(AttachRefused::ReleasePending { .. })
        ),
        "an unanswered pause leaves the thread fenced"
    );

    // The goal turn the applied pause came too late for is now listed.
    spawned.store(true, Ordering::SeqCst);
    server.retry_uncertain_releases();
    assert!(server.settle_releases(Duration::from_secs(15)));
    assert!(
        sent_turns(&requests)
            .contains(&("turn/interrupt".to_string(), Some("turn-goal".to_string()))),
        "the retry still searched, though the goal read paused, and stopped the spawned turn"
    );
    assert!(server.reserve_for_test("thread-goal").is_ok());
    std::mem::forget(session);
}

// A notification for a thread nobody holds is dropped, not routed elsewhere.
#[test]
fn deliver_drops_notifications_for_unknown_threads() {
    let server = PooledAppServer::for_test(scripted_client());
    let (_live, rx) = call(&server, "thread-live", "run-live");

    server.deliver(notification("thread-gone", "turn/completed"));
    assert!(
        rx.try_recv().is_err(),
        "a message for an unknown thread must not reach a live thread"
    );
}

// One unanswered probe makes a server suspect, never lost: a slow server is
// not a dead one. A second in a row kills it and reports every bound
// attachment once, calls and sessions alike, with the turn each was on. An
// EOF arriving after that reports nothing more.
#[test]
fn two_unanswered_probes_in_a_row_lose_the_server_once() {
    let pool = Arc::new(CodexAppServerPool::default());
    let host = Arc::new(TestPoolHost::default());
    let server = PooledAppServer::for_test_in(
        Arc::new(AppServerClient::for_test_silent(Arc::default())),
        host.clone(),
        "identity-a",
        Arc::downgrade(&pool),
    );
    pool.insert_test_server("identity-a".to_string(), server.clone());
    let (_call, _rx) = call(&server, "thread-call", "run-call");
    let (_session, session_rx) = server
        .attach_for_test(
            "thread-session",
            AttachmentKind::Session,
            Some("run-session"),
            Some("session-1"),
            turn("turn-7"),
        )
        .unwrap();

    assert_eq!(
        server.check_health_within(Duration::from_millis(50)),
        Liveness::Suspect {
            consecutive_failures: 1
        }
    );
    assert!(!server.is_lost());
    assert!(lock(&host.lost).is_empty());

    assert_eq!(
        server.check_health_within(Duration::from_millis(50)),
        Liveness::Lost
    );
    assert!(server.is_lost());
    assert!(
        lock(&pool.pools).is_empty(),
        "the lost server left lookup before its host was told"
    );
    assert!(matches!(
        session_rx.recv_timeout(Duration::from_secs(1)),
        Err(crossbeam_channel::RecvTimeoutError::Disconnected)
    ));
    server.channel_closed();
    let lost = lock(&host.lost);
    assert_eq!(lost.len(), 1, "EOF after the probe reports nothing more");
    assert_eq!(lost[0].cause, ServerLossCause::Unresponsive);
    assert_eq!(*lock(&host.closed), vec![server.id().to_string()]);
    let mut reported: Vec<(AttachmentKind, Option<String>, Option<String>)> = lost[0]
        .attachments
        .iter()
        .map(|lost| {
            (
                lost.identity.kind,
                lost.identity.run_id.clone(),
                lost.live_turn.clone(),
            )
        })
        .collect();
    reported.sort_by(|a, b| a.1.cmp(&b.1));
    assert_eq!(
        reported,
        vec![
            (AttachmentKind::OneShot, Some("run-call".to_string()), None),
            (
                AttachmentKind::Session,
                Some("run-session".to_string()),
                Some("turn-7".to_string())
            ),
        ]
    );
}

// A probe that answers clears the failure count, so failures must be
// consecutive. Its answer also confirms which released threads the server
// has unloaded.
#[test]
fn an_answered_probe_resets_failures_and_confirms_unloads() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let loaded = Arc::new(Mutex::new(vec!["thread-kept".to_string()]));
    let answering = Arc::new(AtomicBool::new(false));
    let client = {
        let inner = releasing_client(requests.clone(), loaded.clone());
        let answering = answering.clone();
        Arc::new(AppServerClient::for_test_responding(
            move |request| {
                if request["method"] == "thread/loaded/list" && !answering.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(200));
                }
                inner
                    .send_request(
                        request["method"].as_str().unwrap(),
                        request["params"].clone(),
                    )
                    .map(|result| serde_json::json!({ "result": result }))
            },
            Arc::default(),
        ))
    };
    let server = PooledAppServer::for_test(client);
    for thread in ["thread-gone", "thread-kept"] {
        let (attachment, _rx) = call(&server, thread, "run");
        attachment.release();
    }
    assert!(server.settle_releases(Duration::from_secs(5)));
    assert_eq!(server.snapshot(false).awaiting_unload.len(), 2);

    assert!(matches!(
        server.check_health_within(Duration::from_millis(50)),
        Liveness::Suspect { .. }
    ));
    answering.store(true, Ordering::SeqCst);
    assert_eq!(
        server.check_health_within(Duration::from_secs(2)),
        Liveness::Responsive {
            loaded: vec!["thread-kept".to_string()]
        }
    );
    let snapshot = server.snapshot(false);
    assert_eq!(snapshot.consecutive_probe_failures, 0);
    assert_eq!(snapshot.confirmed_unloads, 1);
    assert_eq!(
        snapshot
            .awaiting_unload
            .iter()
            .map(|thread| thread.thread_id.as_str())
            .collect::<Vec<_>>(),
        ["thread-kept"]
    );
    assert!(matches!(
        server.check_health_within(Duration::from_millis(50)),
        Liveness::Responsive { .. }
    ));
    assert!(
        !server.is_lost(),
        "one earlier failure, then answers: never lost"
    );
}

// Checks that arrive while a probe is in flight wait for it: one request.
#[test]
fn concurrent_health_checks_share_one_probe() {
    let probes = Arc::new(AtomicUsize::new(0));
    let client = {
        let probes = probes.clone();
        Arc::new(AppServerClient::for_test_responding(
            move |request| {
                assert_eq!(request["method"], "thread/loaded/list");
                probes.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(300));
                Ok(serde_json::json!({ "result": { "data": [], "nextCursor": null } }))
            },
            Arc::default(),
        ))
    };
    let server = PooledAppServer::for_test(client);
    let checks: Vec<_> = (0..4)
        .map(|_| {
            let server = server.clone();
            std::thread::spawn(move || server.check_health_within(Duration::from_secs(3)))
        })
        .collect();
    for check in checks {
        assert_eq!(
            check.join().unwrap(),
            Liveness::Responsive { loaded: Vec::new() }
        );
    }
    assert_eq!(probes.load(Ordering::SeqCst), 1);
    assert_eq!(lock(&server.health).probes, 1);
}

// A probe whose write is blocked by a server that stopped reading still ends
// at its deadline, so the check returns; two such checks lose the server.
#[test]
fn a_probe_blocked_on_an_unread_pipe_still_times_out() {
    let (_unblock, gate) = crossbeam_channel::bounded::<()>(0);
    let host = Arc::new(TestPoolHost::default());
    let server = PooledAppServer::for_test_hosted(
        Arc::new(AppServerClient::for_test_unread(gate)),
        host.clone(),
    );
    let (_session, _rx) = server
        .attach_for_test(
            "thread-s",
            AttachmentKind::Session,
            Some("run-s"),
            None,
            no_turn(),
        )
        .unwrap();
    let started = Instant::now();
    let _ = server.check_health_within(Duration::from_millis(100));
    assert_eq!(
        server.check_health_within(Duration::from_millis(100)),
        Liveness::Lost
    );
    assert!(started.elapsed() < Duration::from_secs(3));
    assert_eq!(lock(&host.lost).len(), 1);
}

// A server collecting unconfirmed releases is drained: out of lookup, its
// other threads left running and uninterrupted, shut down once they go.
#[test]
fn recurring_unconfirmed_releases_drain_the_server_without_touching_neighbours() {
    let pool = Arc::new(CodexAppServerPool::default());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let server = PooledAppServer::for_test_in(
        Arc::new(AppServerClient::for_test_silent(requests.clone())),
        Arc::new(TestPoolHost::default()),
        "identity-a",
        Arc::downgrade(&pool),
    );
    pool.insert_test_server("identity-a".to_string(), server.clone());
    let (neighbour, _rx) = server
        .attach_for_test(
            "thread-neighbour",
            AttachmentKind::Session,
            Some("run-neighbour"),
            None,
            turn("turn-neighbour"),
        )
        .unwrap();
    for index in 0..UNCERTAIN_DRAIN_AT {
        let (stuck, _rx) = call(&server, &format!("thread-{index}"), "run");
        stuck.release_within(Duration::from_millis(20));
        std::mem::forget(stuck);
    }
    assert!(server.settle_releases(Duration::from_secs(5)));

    assert!(lock(&pool.pools).is_empty(), "the server left lookup");
    assert_eq!(lock(&pool.retiring).len(), 1);
    assert!(!server.is_closed(), "its neighbour still holds it open");
    assert!(neighbour.is_current());
    assert!(
        !lock(&requests)
            .iter()
            .any(|request| request["params"]["threadId"] == "thread-neighbour"),
        "nothing was sent for the neighbour"
    );

    neighbour.release_within(Duration::from_millis(20));
    assert!(server.settle_releases(Duration::from_secs(5)));
    assert!(server.is_closed(), "drained once its last thread went");
}

// A session's attachment is counted as one in the snapshot and is not ended
// by a turn's completion: only its release ends it.
#[test]
fn a_session_attachment_outlives_its_turns() {
    let server = PooledAppServer::for_test(scripted_client());
    let (session, rx) = server
        .attach_for_test(
            "thread-s",
            AttachmentKind::Session,
            Some("run-s"),
            Some("session-s"),
            no_turn(),
        )
        .unwrap();
    for _ in 0..2 {
        server.deliver(notification("thread-s", "turn/completed"));
        assert!(rx.try_recv().is_ok());
    }
    assert!(session.is_current());
    let snapshot = server.snapshot(false);
    assert_eq!((snapshot.live_threads, snapshot.sessions), (1, 1));
    assert_eq!(session.kind(), AttachmentKind::Session);
    assert_eq!(session.identity().session_id.as_deref(), Some("session-s"));
    std::mem::forget(session);
}

/// A client whose notification stream stays open while the returned sender
/// lives, answering a release as Codex does and anything else with `{}`.
fn streaming_client() -> (Arc<AppServerClient>, crossbeam_channel::Sender<Value>) {
    let (client, stream) = AppServerClient::for_test_with_notifications(
        |request| match request["method"].as_str() {
            Some("thread/goal/get") => Ok(serde_json::json!({ "result": { "goal": null } })),
            Some("thread/unsubscribe") => {
                Ok(serde_json::json!({ "result": { "status": "unsubscribed" } }))
            }
            _ => Ok(serde_json::json!({ "result": {} })),
        },
        Arc::default(),
    );
    (Arc::new(client), stream)
}

/// Start `ticket`'s shard on a streaming client, keeping its stream open in
/// `streams`.
fn start_on(
    pool: &Arc<CodexAppServerPool>,
    ticket: &mut SlotTicket,
    streams: &mut Vec<crossbeam_channel::Sender<Value>>,
) -> Arc<PooledAppServer> {
    let (client, stream) = streaming_client();
    streams.push(stream);
    pool.start_shard(ticket, |_| {
        Ok((
            client,
            Arc::new(TestPoolHost::default()) as Arc<dyn PoolHost>,
        ))
    })
    .unwrap()
}

/// The 64th slot on a key lands on its first server; the 65th mints a second
/// shard, which later tickets join before it has started. A thread whose
/// release is running or unconfirmed still counts toward the bound, and a
/// ticket given back makes room again.
#[test]
fn the_sixty_fifth_slot_on_a_key_opens_a_second_shard() {
    let pool = Arc::new(CodexAppServerPool::new(7));
    let key = versioned_key("a", Some("1.0.0"));
    let mut streams = Vec::new();
    let mut first = pool.reserve_slot(&key);
    assert!(first.new_shard());
    assert!(first.server_id().starts_with("codex-pool-7-"));
    let server = start_on(&pool, &mut first, &mut streams);
    assert_eq!(server.id(), first.server_id());
    {
        let mut slots = lock(&server.threads);
        for n in 0..31 {
            slots.insert(
                format!("releasing-{n}"),
                ThreadSlot::Releasing { generation: 1 },
            );
            slots.insert(
                format!("uncertain-{n}"),
                ThreadSlot::Uncertain {
                    generation: 1,
                    owed: Owed::default(),
                },
            );
        }
    }
    // 62 slots and one ticket: 63.
    let sixty_fourth = pool.reserve_slot(&key);
    assert!(!sixty_fourth.new_shard());
    assert_eq!(sixty_fourth.server_id(), server.id());
    assert_eq!(server.snapshot(false).tickets, 2);

    let sixty_fifth = pool.reserve_slot(&key);
    assert!(sixty_fifth.new_shard());
    assert_ne!(sixty_fifth.server_id(), server.id());
    let sixty_sixth = pool.reserve_slot(&key);
    assert_eq!(
        sixty_sixth.server_id(),
        sixty_fifth.server_id(),
        "a shard not started yet takes tickets too"
    );

    drop(sixty_fourth);
    assert_eq!(server.snapshot(false).tickets, 1);
    assert_eq!(
        pool.reserve_slot(&key).server_id(),
        server.id(),
        "a ticket given back makes room on the first server"
    );
    drop((sixty_fifth, sixty_sixth));
    assert_eq!(
        lock(&pool.pools)[&key].len(),
        1,
        "a minted shard whose every ticket is gone leaves lookup"
    );
}

#[test]
fn joinable_keys_name_only_keys_whose_next_slot_is_on_a_running_server() {
    let pool = Arc::new(CodexAppServerPool::default());
    let key = "identity-a".to_string();
    let mut streams = Vec::new();
    assert!(
        pool.joinable_keys().is_empty(),
        "no shards, nothing to join"
    );

    let mut first = pool.reserve_slot(&key);
    assert!(
        pool.joinable_keys().is_empty(),
        "the first shard is minted but not started"
    );
    let server = start_on(&pool, &mut first, &mut streams);
    assert_eq!(pool.joinable_keys(), HashSet::from([key.clone()]));
    assert!(
        !pool.reserve_slot(&key).new_shard(),
        "and reserve_slot agrees"
    );

    {
        let mut slots = lock(&server.threads);
        for n in 0..SHARD_THREADS - 1 {
            slots.insert(
                format!("filler-{n}"),
                ThreadSlot::Releasing { generation: 1 },
            );
        }
    }
    assert!(
        pool.joinable_keys().is_empty(),
        "a full server takes no join"
    );
    let pending = pool.reserve_slot(&key);
    assert!(pending.new_shard());
    assert!(
        pool.joinable_keys().is_empty(),
        "the next slot is on a shard not started yet"
    );
    drop(pending);

    lock(&server.threads).retain(|thread, _| !thread.starts_with("filler-"));
    assert_eq!(pool.joinable_keys(), HashSet::from([key.clone()]));
    server.retiring.store(true, Ordering::SeqCst);
    assert!(
        pool.joinable_keys().is_empty(),
        "a retiring server takes no join"
    );
    server.retiring.store(false, Ordering::SeqCst);
    server.lost.store(true, Ordering::SeqCst);
    assert!(
        pool.joinable_keys().is_empty(),
        "a lost server takes no join"
    );
    assert!(
        pool.reserve_slot(&key).new_shard(),
        "and reserve_slot agrees"
    );
    drop(first);
}

/// A thread held on one shard of a key, in any state, is refused on its
/// sibling, and the refused ticket gives its slot back; once its release is
/// confirmed, the sibling takes it. The check runs both ways.
#[test]
fn a_thread_held_on_one_shard_is_refused_on_its_sibling_until_released() {
    let pool = Arc::new(CodexAppServerPool::default());
    let key = "identity-a".to_string();
    let mut streams = Vec::new();
    let mut first = pool.reserve_slot(&key);
    let a = start_on(&pool, &mut first, &mut streams);
    {
        let mut slots = lock(&a.threads);
        for n in 0..SHARD_THREADS - 1 {
            slots.insert(
                format!("filler-{n}"),
                ThreadSlot::Releasing { generation: 1 },
            );
        }
    }
    let mut second = pool.reserve_slot(&key);
    assert!(second.new_shard());
    let b = start_on(&pool, &mut second, &mut streams);
    assert!(!Arc::ptr_eq(&a, &b));
    lock(&a.threads).retain(|thread, _| !thread.starts_with("filler-"));
    drop(second);

    let occupancy = |server: &PooledAppServer| {
        let threads = lock(&server.threads).len();
        threads + server.snapshot(false).tickets
    };
    let held = || {
        Some(AttachRefused::Held(RouteTaken {
            thread_id: "thread-t".to_string(),
        }))
    };
    let pending = || {
        Some(AttachRefused::ReleasePending {
            thread_id: "thread-t".to_string(),
        })
    };

    let (attachment, _rx) = a
        .attach(
            "thread-t",
            first,
            AttachmentKind::Session,
            Some("run-a"),
            None,
            no_turn(),
        )
        .unwrap();
    let before = occupancy(&b);
    assert_eq!(b.reserve("thread-t", b.ticket()).err(), held());
    assert_eq!(
        occupancy(&b),
        before,
        "the refused ticket gave its slot back"
    );
    drop(attachment);
    assert!(a.settle_releases(Duration::from_secs(5)));

    let reservation = a.reserve("thread-t", a.ticket()).unwrap();
    assert_eq!(
        b.reserve("thread-t", b.ticket()).err(),
        held(),
        "a bare reservation holds the thread"
    );
    drop(reservation);

    lock(&a.threads).insert(
        "thread-t".to_string(),
        ThreadSlot::Releasing { generation: 1 },
    );
    assert_eq!(b.reserve("thread-t", b.ticket()).err(), pending());
    lock(&a.threads).insert(
        "thread-t".to_string(),
        ThreadSlot::Uncertain {
            generation: 1,
            owed: Owed::default(),
        },
    );
    assert_eq!(b.reserve("thread-t", b.ticket()).err(), pending());
    lock(&a.threads).remove("thread-t");

    let (on_b, _rx) = b
        .attach(
            "thread-t",
            b.ticket(),
            AttachmentKind::Session,
            Some("run-b"),
            None,
            no_turn(),
        )
        .unwrap();
    assert_eq!(
        a.reserve("thread-t", a.ticket()).err(),
        held(),
        "held on the second shard, refused on the first"
    );
    drop(on_b);
    assert!(b.settle_releases(Duration::from_secs(5)));
    assert!(a.reserve("thread-t", a.ticket()).is_ok());
}

/// A thread still held on a retiring old-release server, whose key differs
/// from its replacement's, is refused on the new server until the old one
/// confirms its release; the old server then closes as before. A closed old
/// server still holding an unconfirmed release survives a later retirement
/// and fences the thread until its end drains it.
#[test]
fn a_thread_on_a_retiring_old_release_server_is_refused_on_the_new_one() {
    let pool = Arc::new(CodexAppServerPool::default());
    let old = versioned_key("a", Some("1"));
    let new = versioned_key("a", Some("2"));
    let mut streams = Vec::new();
    let mut ticket = pool.reserve_slot(&old);
    let old_server = start_on(&pool, &mut ticket, &mut streams);
    let (attachment, _rx) = old_server
        .attach(
            "thread-t",
            ticket,
            AttachmentKind::Session,
            Some("run-old"),
            None,
            no_turn(),
        )
        .unwrap();

    pool.retire_versions_except("2");
    let mut fresh = pool.reserve_slot(&new);
    let new_server = start_on(&pool, &mut fresh, &mut streams);
    drop(fresh);
    assert_eq!(
        new_server
            .reserve("thread-t", pool.reserve_slot(&new))
            .err(),
        Some(AttachRefused::Held(RouteTaken {
            thread_id: "thread-t".to_string()
        }))
    );

    // A release that has not settled yet, held deterministically.
    let parked = std::mem::replace(
        lock(&old_server.threads).get_mut("thread-t").unwrap(),
        ThreadSlot::Uncertain {
            generation: 0,
            owed: Owed::default(),
        },
    );
    assert_eq!(
        new_server
            .reserve("thread-t", pool.reserve_slot(&new))
            .err(),
        Some(AttachRefused::ReleasePending {
            thread_id: "thread-t".to_string()
        })
    );
    *lock(&old_server.threads).get_mut("thread-t").unwrap() = parked;

    drop(attachment);
    assert!(old_server.settle_releases(Duration::from_secs(5)));
    assert!(old_server.is_closed(), "the old server closes once let go");

    // Closed, but holding a release Codex never confirmed, with its process
    // not yet gone: a later retirement keeps it, so the thread stays fenced.
    lock(&old_server.threads).insert(
        "thread-t".to_string(),
        ThreadSlot::Uncertain {
            generation: 0,
            owed: Owed::default(),
        },
    );
    pool.retire_versions_except("2");
    assert_eq!(
        new_server
            .reserve("thread-t", pool.reserve_slot(&new))
            .err(),
        Some(AttachRefused::ReleasePending {
            thread_id: "thread-t".to_string()
        })
    );
    old_server.channel_closed();
    assert!(new_server
        .reserve("thread-t", pool.reserve_slot(&new))
        .is_ok());
}

/// A ticket becomes its thread's slot when the thread is reserved, so one
/// thread is never charged twice; refused, or dropped unused, it gives the
/// slot back.
#[test]
fn a_ticket_becomes_its_thread_s_slot_and_a_dropped_one_returns_it() {
    let pool = Arc::new(CodexAppServerPool::default());
    let key = "identity-a".to_string();
    let mut streams = Vec::new();
    let mut ticket = pool.reserve_slot(&key);
    let server = start_on(&pool, &mut ticket, &mut streams);
    let occupancy = |server: &PooledAppServer| {
        let threads = lock(&server.threads).len();
        threads + server.snapshot(false).tickets
    };
    assert_eq!(occupancy(&server), 1);

    let (attachment, _rx) = server
        .attach(
            "thread-1",
            ticket,
            AttachmentKind::Session,
            Some("run-1"),
            None,
            no_turn(),
        )
        .unwrap();
    assert_eq!(
        (
            server.snapshot(false).live_threads,
            server.snapshot(false).tickets
        ),
        (1, 0)
    );

    let held = pool.reserve_slot(&key);
    assert_eq!(
        server.reserve("thread-1", held).err(),
        Some(AttachRefused::Held(RouteTaken {
            thread_id: "thread-1".to_string()
        }))
    );
    assert_eq!(
        occupancy(&server),
        1,
        "the refused ticket gave its slot back"
    );

    let unused = pool.reserve_slot(&key);
    assert_eq!(occupancy(&server), 2);
    drop(unused);
    assert_eq!(occupancy(&server), 1);

    // An open that came back under another thread keeps its slot.
    let reservation = server
        .reserve("thread-stale", pool.reserve_slot(&key))
        .unwrap();
    let ticket = reservation.into_ticket();
    assert!(!lock(&server.threads).contains_key("thread-stale"));
    assert_eq!(occupancy(&server), 2);
    let (_fresh, _rx2) = server
        .attach(
            "thread-fresh",
            ticket,
            AttachmentKind::Session,
            Some("run-2"),
            None,
            no_turn(),
        )
        .unwrap();
    assert_eq!(occupancy(&server), 2);
    drop(attachment);
}

/// Across a release swap, no ticket lands on a retiring server; shards of the
/// old release each close once their last thread is let go, a shard minted on
/// the old key is never started, and the new release fills shards of its own.
#[test]
fn a_release_swap_retires_every_old_shard_and_fills_new_ones() {
    let pool = Arc::new(CodexAppServerPool::default());
    let old = versioned_key("a", Some("1"));
    let new = versioned_key("a", Some("2"));
    let mut streams = Vec::new();
    let mut held = Vec::new();
    let mut old_servers = Vec::new();
    for thread in ["thread-1", "thread-2"] {
        let mut ticket = pool.reserve_slot(&old);
        let server = start_on(&pool, &mut ticket, &mut streams);
        // Fill the shard, so the next ticket opens another.
        {
            let mut slots = lock(&server.threads);
            for n in 0..SHARD_THREADS - 1 {
                slots.insert(
                    format!("filler-{n}"),
                    ThreadSlot::Releasing { generation: 1 },
                );
            }
        }
        held.push(
            server
                .attach(
                    thread,
                    ticket,
                    AttachmentKind::Session,
                    Some("run"),
                    None,
                    no_turn(),
                )
                .unwrap(),
        );
        old_servers.push(server);
    }
    assert_ne!(old_servers[0].id(), old_servers[1].id());
    for server in &old_servers {
        lock(&server.threads).retain(|thread, _| !thread.starts_with("filler-"));
    }

    pool.retire_versions_except("2");
    for server in &old_servers {
        assert!(!server.is_closed(), "a busy old shard keeps serving");
    }
    let mut late = pool.reserve_slot(&old);
    assert!(late.new_shard(), "no ticket lands on a retiring shard");
    assert!(
        pool.start_shard(&mut late, |_| panic!("never built"))
            .is_err(),
        "a shard on a retired release is never started"
    );
    let mut fresh = pool.reserve_slot(&new);
    let current = start_on(&pool, &mut fresh, &mut streams);
    assert_eq!(pool.reserve_slot(&new).server_id(), current.id());

    for ((attachment, _rx), server) in held.into_iter().zip(&old_servers) {
        drop(attachment);
        assert!(server.settle_releases(Duration::from_secs(5)));
        assert!(
            server.is_closed(),
            "each old shard closes after its last thread"
        );
    }
    assert!(!current.is_closed());
}

/// A shard drained for recurring unconfirmed releases takes no new ticket.
#[test]
fn a_drained_shard_takes_no_ticket() {
    let pool = Arc::new(CodexAppServerPool::default());
    let key = "identity-a".to_string();
    let mut streams = Vec::new();
    let mut ticket = pool.reserve_slot(&key);
    let server = start_on(&pool, &mut ticket, &mut streams);
    let (_held, _rx) = server
        .attach(
            "thread-1",
            ticket,
            AttachmentKind::Session,
            Some("run"),
            None,
            no_turn(),
        )
        .unwrap();
    server.drain("test");
    let next = pool.reserve_slot(&key);
    assert!(next.new_shard());
    assert_ne!(next.server_id(), server.id());
    assert_eq!(
        pool.snapshot().servers.len(),
        1,
        "the drained shard is listed, retiring"
    );
    assert!(pool.snapshot().servers[0].retiring);
}

/// A release retired while a new shard's handshake is in flight: the shard
/// is never published in lookup, it is retiring, and it closes through the
/// ordinary path once its last ticket is given back.
#[test]
fn a_shard_whose_release_is_retired_mid_start_is_never_published() {
    let pool = Arc::new(CodexAppServerPool::default());
    let old = versioned_key("a", Some("1"));
    let mut ticket = pool.reserve_slot(&old);
    let joined = pool.reserve_slot(&old);
    let (client, _stream) = streaming_client();
    let refused = pool.start_shard(&mut ticket, |_| {
        // The swap lands while this server is being started.
        pool.retire_versions_except("2");
        Ok((
            client,
            Arc::new(TestPoolHost::default()) as Arc<dyn PoolHost>,
        ))
    });
    assert!(refused.is_err(), "the opener is refused");
    assert!(lock(&pool.pools).get(&old).is_none(), "never in lookup");
    let snapshot = pool.snapshot();
    assert_eq!(snapshot.servers.len(), 1);
    assert!(snapshot.servers[0].retiring);
    assert_ne!(
        pool.reserve_slot(&old).server_id(),
        ticket.server_id(),
        "no ticket lands on it"
    );
    let server = lock(&pool.retiring)[0].clone();
    drop(ticket);
    assert!(!server.is_closed(), "another ticket still holds it");
    drop(joined);
    assert!(
        server.is_closed(),
        "closed once its last ticket is given back"
    );
}
