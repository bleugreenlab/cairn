use super::*;
use cairn_core::internal::callback::delivery::{serve_delivery, ReplyOwner};
use std::sync::Arc;

fn write_request(bound_ms: Option<u64>, changes: serde_json::Value) -> McpCallbackRequest {
    McpCallbackRequest {
        tool: "write".into(),
        run_id: Some("run-1".into()),
        tool_use_id: Some("toolu_1".into()),
        callback_id: Some("cb-1".into()),
        answer_bound_ms: bound_ms,
        payload: serde_json::json!({ "changes": changes }),
        ..Default::default()
    }
}

fn three_changes() -> serde_json::Value {
    serde_json::json!([
        {"target": "cairn:~/todos", "mode": "append"},
        {"target": "cairn:~/plan", "mode": "patch"},
        {"target": "file:a.txt", "mode": "create"},
    ])
}

fn deadline_of<T>(raced: Raced<T>) -> DeadlineAnswer {
    match raced {
        Raced::AtDeadline(answer) => answer,
        Raced::Finished(_) => panic!("expected a deadline answer"),
    }
}

fn rendered(answer: &DeadlineAnswer) -> cairn_common::delivery::ChangeResultText {
    cairn_common::delivery::change_result_text(&answer.output.content)
}

/// A write still preparing at its deadline is abandoned and cancelled: its
/// answer says nothing ran and nothing will, and no effect can be admitted
/// for it afterwards.
#[tokio::test]
async fn a_preparing_write_at_its_deadline_is_aborted_and_takes_no_effect() {
    let delivery = Delivery::new();
    let request = write_request(Some(50), three_changes());
    let mut work = cairn_common::task::spawn(serve_delivery(
        delivery.clone(),
        std::future::pending::<()>(),
    ));
    let answer = deadline_of(race_answer(&request, &delivery, &mut work).await);

    assert_eq!(answer.action, DropAction::Abort);
    assert_eq!(answer.handle, None);
    assert!(work.await.unwrap_err().is_cancelled());
    assert!(!delivery.begin_effect(), "admission is revoked for good");
    assert!(!delivery.admit(&[0]));
    assert_eq!(delivery.reply_owner(), ReplyOwner::TimedOut);
    assert!(
        !delivery.claim_inline(),
        "a late result cannot take the answer back"
    );

    let shown = rendered(&answer);
    assert!(shown.is_error);
    let first = shown.text.lines().next().unwrap();
    assert!(
        first.starts_with("This write had not finished when its 50 ms answer bound passed."),
        "{first}"
    );
    assert!(
        first.contains("Nothing of it was applied and nothing will be"),
        "{first}"
    );
    assert!(first.contains("So far: 3 will not run."), "{first}");
}

/// A started write parked past its deadline answers what it has done so far,
/// item by item, naming its confirmed record; it finishes the item it is on
/// and admits nothing after the answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_started_write_answers_applied_running_and_will_not_run_and_runs_nothing_later() {
    let delivery = Delivery::new();
    let request = write_request(Some(100), three_changes());
    let release = Arc::new(tokio::sync::Notify::new());
    let mut work = {
        let (delivery, release) = (delivery.clone(), release.clone());
        cairn_common::task::spawn(serve_delivery(delivery.clone(), async move {
            delivery.note_items(3);
            assert!(delivery.begin_effect());
            delivery.note_recorded("toolu_1");
            assert!(delivery.admit(&[0]));
            delivery.note_item(0, ItemState::Applied);
            delivery.note_detail(0, "Added 1 todo\nmore lines");
            assert!(delivery.admit(&[1]));
            // Parked inside item 1 past the deadline.
            release.notified().await;
            delivery.note_item(1, ItemState::Applied);
            // The next boundary: the deadline's stop refuses it.
            delivery.admit(&[2])
        }))
    };
    let answer = deadline_of(race_answer(&request, &delivery, &mut work).await);
    assert_eq!(answer.action, DropAction::Finish);
    assert_eq!(answer.handle.as_deref(), Some("cairn:~/writes/cb-1"));

    let report: serde_json::Value = serde_json::from_str(&answer.output.content).unwrap();
    assert_eq!(report["applied"][0]["summary"], "applied: Added 1 todo");
    assert_eq!(report["unsettled"][0]["state"], "running");
    assert_eq!(report["unsettled"][1]["state"], "not_started");
    assert_eq!(report["deadline"]["outcome"], "cairn:~/writes/cb-1");
    assert_eq!(report["deadline"]["notice"], true);
    let shown = rendered(&answer);
    let first = shown.text.lines().next().unwrap();
    assert!(
        first.contains("Its outcome will be recorded at `cairn:~/writes/cb-1`"),
        "{first}"
    );
    assert!(
        first.ends_with("So far: 1 applied, 1 still running, 1 will not run."),
        "{first}"
    );
    assert!(!shown.text.contains("failed"), "{}", shown.text);

    release.notify_one();
    let admitted_later = work.await.unwrap();
    assert!(!admitted_later, "no item runs after the deadline answer");
    let snapshot = delivery.snapshot();
    assert_eq!(
        snapshot.items[1],
        ItemState::Applied,
        "the current item finished"
    );
    assert_eq!(snapshot.items[2], ItemState::NotStarted);
    assert!(
        !delivery.claim_inline(),
        "the late result is the work's own"
    );
}

/// A write whose effect landed while its bookkeeping is parked answers
/// applied, with its commit; one with no durable record names none.
#[tokio::test]
async fn applied_with_bookkeeping_pending_answers_applied_without_a_record() {
    let delivery = Delivery::new();
    let request = write_request(
        Some(50),
        serde_json::json!([{"target": "file:a.txt", "mode": "create"}]),
    );
    let mut work = {
        let delivery = delivery.clone();
        cairn_common::task::spawn(serve_delivery(delivery.clone(), async move {
            delivery.note_items(1);
            assert!(delivery.admit(&[0]));
            delivery.note_item(0, ItemState::Applied);
            delivery.note_commit("0123456789abcdef0123");
            std::future::pending::<()>().await
        }))
    };
    let answer = deadline_of(race_answer(&request, &delivery, &mut work).await);
    work.abort();
    assert_eq!(
        answer.handle, None,
        "no durable record, no confirmed handle"
    );
    let report: serde_json::Value = serde_json::from_str(&answer.output.content).unwrap();
    assert_eq!(
        report["applied"][0]["summary"],
        "applied in commit 0123456789ab"
    );
    assert_eq!(report["unsettled"], serde_json::json!([]));
    let first = rendered(&answer).text.lines().next().unwrap().to_string();
    assert!(
        first.contains("Cairn holds no confirmed outcome record"),
        "{first}"
    );
    assert!(first.ends_with("So far: 1 applied."), "{first}");
}

/// A result the work claimed at handoff just as the deadline passed is the
/// answer: the deadline yields to it instead of composing a second one.
#[tokio::test]
async fn a_result_claimed_at_handoff_as_the_deadline_passes_is_delivered_inline() {
    let delivery = Delivery::new();
    let request = write_request(Some(30), three_changes());
    let mut work = {
        let delivery = delivery.clone();
        cairn_common::task::spawn(async move {
            assert!(delivery.claim_inline());
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            "the real report"
        })
    };
    match race_answer(&request, &delivery, &mut work).await {
        Raced::Finished(Ok(result)) => assert_eq!(result, "the real report"),
        _ => panic!("the claimed result is delivered inline"),
    }
    assert_eq!(delivery.reply_owner(), ReplyOwner::InlineClaimed);
}

/// Only reads and writes under a finite bound are raced: `run` never is, an
/// unbounded blocking append is not, and a blocking append that carries a
/// finite bound is.
#[test]
fn run_and_unbounded_appends_are_never_raced() {
    let delivery = Delivery::new();
    let run = McpCallbackRequest {
        tool: "run".into(),
        answer_bound_ms: Some(10),
        payload: serde_json::json!({"commands": [{"command": "x"}]}),
        ..Default::default()
    };
    assert_eq!(answer_deadline(&run, &delivery), None);

    for target in [
        "cairn://p/CAIRN/1621/1/builder/tasks",
        "cairn:~/tasks",
        "cairn:~/questions",
    ] {
        let blocking = serde_json::json!([{"target": target, "mode": "append",
                                           "payload": {"description": "d", "prompt": "p"}}]);
        let mut request = write_request(None, blocking);
        // What cairn-cmd states for it: nothing, since its bound is unbounded.
        request.answer_bound_ms = cairn_common::callback_contract::stated_answer_bound_ms(&request);
        assert_eq!(
            answer_deadline(&request, &delivery),
            None,
            "{target}: an intentionally unbounded append stays unbounded"
        );
    }
    let background = serde_json::json!([{"target": "cairn:~/tasks", "mode": "append",
        "payload": {"description": "d", "prompt": "p", "background": true}}]);
    assert!(
        answer_deadline(&write_request(None, background), &delivery).is_some(),
        "a background task append waits for nothing, so it keeps its bound"
    );
    let blocking = serde_json::json!([{"target": "cairn://p/CAIRN/1621/1/builder/tasks", "mode": "append",
                                       "payload": {"description": "d", "prompt": "p"}}]);
    let carried = answer_deadline(&write_request(Some(5_000), blocking), &delivery).unwrap();
    let started = tokio::time::Instant::from_std(delivery.started_at().unwrap());
    assert_eq!(carried - started, Duration::from_secs(5));

    for tool in ["read", "read_batch", "write"] {
        let request = McpCallbackRequest {
            tool: tool.into(),
            ..Default::default()
        };
        assert!(answer_deadline(&request, &delivery).is_some(), "{tool}");
    }
    for tool in ["watch", "read_web", "read_resource", "process_info"] {
        let request = McpCallbackRequest {
            tool: tool.into(),
            ..Default::default()
        };
        assert_eq!(answer_deadline(&request, &delivery), None, "{tool}");
    }
}

/// A shorthand `cairn:~/tasks` append whose task outlives the host's
/// ordinary bound is not answered at that bound: the race waits, and the
/// call returns the task's result. (The task is a stand-in future here; the
/// classification and the race are the real ones.)
#[tokio::test]
async fn a_shorthand_task_append_outliving_the_host_bound_returns_its_result() {
    let mut request = write_request(
        None,
        serde_json::json!([{"target": "cairn:~/tasks", "mode": "append",
                            "payload": {"description": "d", "prompt": "p"}}]),
    );
    request.answer_bound_ms = cairn_common::callback_contract::stated_answer_bound_ms(&request);
    // Already past the bound a plain write gets.
    let plain = write_request(None, three_changes());
    let HostAnswerBound::Bounded(ordinary) = effective_answer_bound(&plain) else {
        panic!("a plain write is bounded");
    };
    let delivery = Delivery::started_ago(ordinary + Duration::from_secs(1));
    let mut work = cairn_common::task::spawn(serve_delivery(delivery.clone(), async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        "the task's result"
    }));
    match race_answer(&request, &delivery, &mut work).await {
        Raced::Finished(Ok(result)) => assert_eq!(result, "the task's result"),
        _ => panic!("a blocking task append is never answered at a deadline"),
    }
    assert_eq!(delivery.reply_owner(), ReplyOwner::Pending);
}

/// A read past its bound is cancelled and says so, naming what it read; its
/// late continuation cannot take the answer.
#[tokio::test]
async fn a_read_at_its_deadline_is_cancelled_and_names_its_targets() {
    let request = McpCallbackRequest {
        tool: "read_batch".into(),
        payload: serde_json::json!({"paths": ["file:src/lib.rs", "cairn://p/cairn/1"]}),
        ..Default::default()
    };
    // A read's bound is the host's own, which a stated bound cannot shorten:
    // start its delivery's clock that long ago, less 40 ms.
    let HostAnswerBound::Bounded(bound) = effective_answer_bound(&request) else {
        panic!("a read is bounded");
    };
    let delivery = Delivery::started_ago(bound - Duration::from_millis(40));
    let mut work = cairn_common::task::spawn(serve_delivery(
        delivery.clone(),
        std::future::pending::<()>(),
    ));
    let raced = tokio::time::timeout(
        Duration::from_secs(5),
        race_answer(&request, &delivery, &mut work),
    )
    .await
    .expect("answered at the deadline");
    let answer = deadline_of(raced);
    assert_eq!(answer.action, DropAction::Abort);
    assert!(work.await.unwrap_err().is_cancelled());
    assert!(!delivery.claim_inline());
    let envelope: cairn_common::read::ReadBatchEnvelope =
        serde_json::from_str(&answer.output.content).unwrap();
    assert!(
        envelope.text.starts_with("This read did not answer in "),
        "{}",
        envelope.text
    );
    assert!(
        envelope
            .text
            .contains("(reading `file:src/lib.rs`, `cairn://p/cairn/1`)"),
        "{}",
        envelope.text
    );
    assert!(
        envelope
            .text
            .contains("may still have been recorded as seeing its current version"),
        "a cairn: target may be a node artifact: {}",
        envelope.text
    );
    assert!(envelope.text.contains("Reading again is otherwise safe."));
    assert!(
        !envelope.text.contains("was stopped"),
        "it does not claim handed-off work was stopped"
    );
}

/// The read answer calls a repeat safe only where it is: a terminal read for
/// new output may have consumed that output, and says how to get it back.
#[test]
fn a_read_answer_names_what_a_repeat_would_not_return() {
    let read = |paths: serde_json::Value| McpCallbackRequest {
        tool: "read_batch".into(),
        payload: serde_json::json!({ "paths": paths }),
        ..Default::default()
    };
    let text = |paths| {
        let content = read_answer(&read(paths), Duration::from_secs(720));
        serde_json::from_str::<cairn_common::read::ReadBatchEnvelope>(&content)
            .unwrap()
            .text
    };

    let terminal = text(serde_json::json!([
        "cairn:~/terminal/dev?new=true",
        "file:a.rs"
    ]));
    assert!(
        terminal.contains("Reading `cairn:~/terminal/dev?new=true` for new output may already have consumed its unread output"),
        "{terminal}"
    );
    assert!(terminal.contains("offset=-N"), "{terminal}");
    assert!(!terminal.contains("node artifact"), "{terminal}");
    assert!(
        terminal.contains("Reading again is otherwise safe."),
        "{terminal}"
    );

    let plain = text(serde_json::json!([
        "file:a.rs",
        "cairn:~/terminal/dev?limit=20"
    ]));
    assert!(plain.contains("Reading again is safe."), "{plain}");
    assert!(!plain.contains("consumed"), "{plain}");

    assert!(claims_new_terminal_output(
        "cairn://p/x/1/1/n/terminal/dev?grep=x&new"
    ));
    assert!(!claims_new_terminal_output(
        "cairn:~/terminal/dev?new=false"
    ));
    assert!(!claims_new_terminal_output("cairn:~/todos?new=true"));
}

/// An inline wait on the operator is clamped to park before the delivery's
/// own deadline, keeping the answer reserve; with no raced delivery it is
/// left alone.
#[tokio::test]
async fn an_operator_wait_parks_before_the_deadline() {
    use cairn_common::callback_contract::ANSWER_RESERVE;
    let budget = Duration::from_secs(45);
    assert_eq!(
        cairn_core::internal::callback::delivery::inline_wait_budget(budget),
        budget
    );

    let delivery = Delivery::new();
    delivery.note_deadline(std::time::Instant::now() + ANSWER_RESERVE + Duration::from_secs(5));
    let clamped = serve_delivery(delivery.clone(), async {
        cairn_core::internal::callback::delivery::inline_wait_budget(budget)
    })
    .await;
    assert!(clamped <= Duration::from_secs(5), "{clamped:?}");
    assert!(clamped > Duration::from_secs(4), "{clamped:?}");

    let late = Delivery::new();
    late.note_deadline(std::time::Instant::now() + Duration::from_secs(1));
    let none = serve_delivery(late.clone(), async {
        cairn_core::internal::callback::delivery::inline_wait_budget(budget)
    })
    .await;
    assert_eq!(none, Duration::ZERO, "inside the reserve it parks at once");
}

/// A retransmission waiting on an earlier delivery of its call is answered
/// with that delivery's record, never as an unapplied write safe to repeat.
#[test]
fn a_retransmission_names_the_earlier_deliverys_record() {
    let delivery = Delivery::new();
    delivery.note_items(1);
    assert!(delivery.begin_effect());
    delivery.note_retransmission("toolu_1");
    let (action, snapshot) = delivery.on_deadline().unwrap();
    let request = write_request(
        Some(100),
        serde_json::json!([{"target": "cairn:~/todos", "mode": "append"}]),
    );
    let (content, handle) = write_answer(&request, action, &snapshot, Duration::from_secs(75));
    assert_eq!(handle.as_deref(), Some("cairn:~/writes/cb-1"));
    let shown = cairn_common::delivery::change_result_text(&content);
    let first = shown.text.lines().next().unwrap();
    assert!(first.contains("repeat delivery"), "{first}");
    assert!(first.contains("`cairn:~/writes/cb-1`"), "{first}");
    assert!(!shown.text.contains("will not run"), "{}", shown.text);
    assert!(!shown.text.contains("safe"), "{}", shown.text);
}

/// Admission racing the deadline: whatever the interleaving, every item the
/// deadline's snapshot calls not started is refused afterwards, and every
/// item admitted before it reads running in that snapshot.
#[test]
fn admission_racing_the_deadline_never_contradicts_the_answer() {
    const ITEMS: usize = 16;
    for round in 0..500 {
        let delivery = Delivery::new();
        delivery.note_items(ITEMS);
        let start = Arc::new(std::sync::Barrier::new(2));
        let writer = {
            let (delivery, start) = (delivery.clone(), start.clone());
            std::thread::spawn(move || {
                start.wait();
                (0..ITEMS).take_while(|&i| delivery.admit(&[i])).count()
            })
        };
        let deadline = {
            let (delivery, start) = (delivery.clone(), start.clone());
            std::thread::spawn(move || {
                start.wait();
                for _ in 0..(round % 7) {
                    std::hint::spin_loop();
                }
                delivery.on_deadline().expect("pending")
            })
        };
        let admitted = writer.join().unwrap();
        let (_, snapshot) = deadline.join().unwrap();
        for (index, state) in snapshot.items.iter().enumerate() {
            let expected = if index < admitted {
                ItemState::Running
            } else {
                ItemState::NotStarted
            };
            assert_eq!(*state, expected, "round {round}, item {index}");
        }
    }
}
