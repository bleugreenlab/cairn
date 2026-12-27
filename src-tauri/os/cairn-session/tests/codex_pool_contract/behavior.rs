use std::time::{Duration, Instant};

use cairn_models::interface::session::SessionStart;
use cairn_models::session::mcp::McpServers;
use cairn_models::wire::codex_app_server::ProviderTurnStatus;
use cairn_session::backends::codex::pool::{
    CodexAppServerPool, Liveness, PooledAppServer, PooledServerSnapshot, ServerLossCause,
};
use serde_json::json;

use crate::env::fixture_mcp;
use crate::fake_responses::{Gate, Mode};
use crate::harness::{Harness, Thread, WAIT};

fn snapshot(pool: &CodexAppServerPool, server: &PooledAppServer) -> PooledServerSnapshot {
    pool.snapshot()
        .servers
        .into_iter()
        .find(|s| s.server_id == server.id())
        .expect("shard not visible in pool snapshot")
}

fn resume(h: &Harness, key: &str, mcp: &McpServers, thread_id: &str) -> Thread {
    let ticket = h
        .pool
        .reserve_resume_slot(&key.to_owned(), thread_id)
        .expect("reserve the thread's resume owner");
    h.open(
        ticket,
        Some(mcp),
        SessionStart::Resume {
            session_id: uuid::Uuid::new_v4().to_string(),
            backend_id: thread_id.to_owned(),
        },
    )
}

struct HeldReply(Gate);

impl HeldReply {
    fn start(h: &Harness, thread: &mut Thread, prompt: &str) -> (Self, String) {
        let gate = Self(Gate::default());
        h.env
            .fake
            .queue_for(prompt, [Mode::Held(gate.0.clone(), Box::new(Mode::Normal))]);
        let turn = thread.begin(prompt);
        let started = Instant::now();
        loop {
            if h.env
                .fake
                .served()
                .iter()
                .any(|r| r.marker.as_deref() == Some(prompt))
            {
                return (gate, turn);
            }
            assert!(
                started.elapsed() < WAIT,
                "provider never accepted held turn {turn} on {}",
                thread.id()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for HeldReply {
    fn drop(&mut self) {
        self.0.open();
    }
}

#[test]
fn ephemeral_release_settles_on_first_pass() {
    let h = Harness::new();
    let mcp = fixture_mcp();
    let mut neighbor = h.start("shared", Some(&mcp));
    let owner = neighbor.attachment.server().clone();
    neighbor.run("durable neighbor before ephemeral calls");

    for i in 0..3 {
        let mut call = h.start("shared", None);
        assert_eq!(
            call.attachment.server().id(),
            owner.id(),
            "one-shot did not share the durable shard"
        );
        let held = if i == 0 {
            Some(HeldReply::start(&h, &mut call, "[[ephemeral-live-turn]]").0)
        } else {
            call.run("finish the one-shot before release");
            None
        };
        call.attachment.release();
        assert!(
            owner.settle_releases(WAIT),
            "release job for {} did not finish",
            call.id()
        );
        let state = snapshot(&h.pool, &owner);
        assert!(
            state.release_uncertain.is_empty(),
            "first release left an uncertain slot for {}: {state:?}",
            call.id()
        );
        assert_eq!(
            state.live_threads, 1,
            "release did not free the one-shot slot: {state:?}"
        );
        assert_eq!(state.releasing, 0);
        assert!(
            !state.retiring,
            "one-shot release retired the healthy shared shard"
        );
        drop(held);
    }

    assert!(
        neighbor.attachment.is_current(),
        "durable neighbor lost its attachment"
    );
    neighbor.run("durable neighbor after ephemeral releases");
    assert!(matches!(owner.check_health(), Liveness::Responsive { .. }));
}

#[test]
fn released_thread_resumes_on_draining_owner() {
    let h = Harness::new();
    let mcp = fixture_mcp();
    let mut first = h.start("shared", Some(&mcp));
    let owner = first.attachment.server().clone();
    let keep_alive = h.start("shared", Some(&mcp));
    assert_eq!(keep_alive.attachment.server().id(), owner.id());
    first.run("durable target before releasing");
    let previous = first.attachment.identity().clone();
    first.attachment.release();
    assert!(owner.settle_releases(WAIT));
    assert!(
        h.pool.released_thread_ids().contains(first.id()),
        "pool did not retain the released owner"
    );
    assert!(
        matches!(owner.check_health(), Liveness::Responsive { loaded } if loaded.contains(&previous.thread_id)),
        "Codex must still have the target loaded for the ownership regression"
    );

    owner.drain_for_test();
    let mut replacement = h.start("shared", Some(&mcp));
    assert_ne!(replacement.attachment.server().id(), owner.id());
    replacement.run("replacement ready");
    let resumed_ticket = h
        .pool
        .reserve_resume_slot(&"shared".to_owned(), &previous.thread_id)
        .expect("draining owner should accept an admitted resume");
    assert_eq!(
        resumed_ticket.server_id(),
        owner.id(),
        "the pool routed the resume away from the still-loaded draining owner"
    );
    assert!(resumed_ticket.is_loaded_owner());
    let mut resumed = h.open(
        resumed_ticket,
        Some(&mcp),
        SessionStart::Resume {
            session_id: previous.session_id.clone().unwrap(),
            backend_id: previous.thread_id.clone(),
        },
    );
    let current = resumed.attachment.identity();
    assert_eq!(current.server_id, previous.server_id);
    assert_eq!(current.thread_id, previous.thread_id);
    assert_eq!(current.session_id, previous.session_id);
    assert_ne!(current.generation, previous.generation);
    assert!(!first.attachment.is_current());
    assert!(resumed.attachment.is_current());
    resumed.run("durable target resumed on its draining owner");

    resumed.attachment.release();
    keep_alive.attachment.release();
    assert!(owner.settle_releases(WAIT));
    let deadline = Instant::now() + WAIT;
    while !owner.is_closed() {
        assert!(
            Instant::now() < deadline,
            "draining owner remained open after its last release"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    replacement.run("replacement remains responsive after owner drains");
}

#[test]
fn shared_serial_fork_resume_and_rewind() {
    let h = Harness::new();
    let mcp = fixture_mcp();
    let mut source = h.start("shared", Some(&mcp));
    let key = "shared".to_owned();
    let owner = source.attachment.server().clone();
    let kept = source.run("KEEP_POOL_CONTEXT");
    let removed = source.run("DROP_POOL_CONTEXT");
    assert_ne!(
        removed, kept,
        "serial submissions must start distinct turns"
    );

    let mut fork = h.open(
        h.pool.reserve_slot(&key),
        Some(&mcp),
        SessionStart::Fork {
            session_id: uuid::Uuid::new_v4().to_string(),
            source_backend_id: source.id().to_owned(),
        },
    );
    assert_eq!(fork.attachment.server().id(), owner.id());
    assert_ne!(fork.id(), source.id());
    fork.run("FORK_POOL_PROMPT");
    let fork_request = h.env.fake.served().pop().unwrap().body.to_string();
    assert!(
        fork_request.contains("KEEP_POOL_CONTEXT") && fork_request.contains("DROP_POOL_CONTEXT"),
        "fork did not inherit both completed source turns: {fork_request}"
    );

    source.attachment.release();
    assert!(owner.settle_releases(WAIT));
    let mut resumed = resume(&h, &key, &mcp, source.id());
    assert_eq!(resumed.id(), source.id());
    resumed.run("RESUMED_POOL_PROMPT");
    resumed.attachment.release();
    assert!(owner.settle_releases(WAIT));

    let ticket = h.pool.reserve_resume_slot(&key, source.id()).unwrap();
    let rewind = serde_json::from_value(json!({
        "provider": "codex",
        "threadId": source.id(),
        "beforeTurnId": removed,
    }))
    .unwrap();
    let mut rewound = h.open(
        ticket,
        Some(&mcp),
        SessionStart::Rewind {
            session_id: uuid::Uuid::new_v4().to_string(),
            rewind,
        },
    );
    assert_eq!(rewound.id(), source.id());
    assert_eq!(rewound.attachment.server().id(), owner.id());
    rewound.run("REPLACEMENT_POOL_PROMPT");
    let replacement_request = h.env.fake.served().pop().unwrap().body.to_string();
    assert!(replacement_request.contains("KEEP_POOL_CONTEXT"));
    assert!(!replacement_request.contains("DROP_POOL_CONTEXT"));
    assert!(!replacement_request.contains("RESUMED_POOL_PROMPT"));

    fork.run("FORK_AFTER_SOURCE_REWIND");
    let unchanged_fork = h.env.fake.served().pop().unwrap().body.to_string();
    assert!(unchanged_fork.contains("DROP_POOL_CONTEXT"));
    assert!(!unchanged_fork.contains("REPLACEMENT_POOL_PROMPT"));
}

#[test]
fn shared_interrupt_and_release_leave_active_neighbor_alone() {
    use cairn_models::interface::session::InterruptCause;
    let h = Harness::new();
    let mcp = fixture_mcp();
    let mut neighbor = h.start("shared", Some(&mcp));
    let mut target = h.start("shared", Some(&mcp));
    let owner = target.attachment.server().clone();
    assert_eq!(owner.id(), neighbor.attachment.server().id());
    let (held_neighbor, neighbor_turn) = HeldReply::start(&h, &mut neighbor, "[[neighbor-held]]");
    let (held_target, target_turn) = HeldReply::start(&h, &mut target, "[[target-held]]");

    target
        .control()
        .interrupt(InterruptCause::OperatorStop)
        .expect("interrupt the target turn");
    target.finish(&target_turn, ProviderTurnStatus::Interrupted);
    drop(held_target);

    let mut releasing = h.start("shared", Some(&mcp));
    assert_eq!(owner.id(), releasing.attachment.server().id());
    let (held_release, release_turn) = HeldReply::start(&h, &mut releasing, "[[release-held]]");
    releasing.attachment.release();
    assert!(owner.settle_releases(WAIT));
    assert!(
        snapshot(&h.pool, &owner).release_uncertain.is_empty(),
        "live release did not settle"
    );
    assert!(
        h.env.sent().iter().any(|line| {
            serde_json::from_str::<serde_json::Value>(line).is_ok_and(|request| {
                request["method"] == "turn/interrupt"
                    && request["params"]["threadId"] == releasing.id()
                    && request["params"]["turnId"] == release_turn
            })
        }),
        "pool release did not interrupt its own live turn"
    );
    assert!(neighbor.attachment.is_current());
    drop(held_release);
    drop(held_neighbor);
    neighbor.finish(&neighbor_turn, ProviderTurnStatus::Completed);
    neighbor.run("neighbor still accepts subsequent work");
}

#[test]
fn server_exit_reports_only_lost_shard_attachments() {
    check_loss(ServerLossCause::Exited);
}

#[cfg(unix)]
#[test]
fn stopped_server_reaches_pool_liveness_lost() {
    check_loss(ServerLossCause::Unresponsive);
}

fn check_loss(cause: ServerLossCause) {
    let h = Harness::new();
    let mcp = fixture_mcp();
    let first = h.start("affected", Some(&mcp));
    let second = h.start("affected", Some(&mcp));
    let mut neighbor = h.start("unaffected", Some(&mcp));
    let owner = first.attachment.server().clone();
    assert_eq!(second.attachment.server().id(), owner.id());
    assert_ne!(neighbor.attachment.server().id(), owner.id());
    assert!(matches!(owner.check_health(), Liveness::Responsive { .. }));
    let client = owner.router().client();
    match cause {
        ServerLossCause::Exited => client.shutdown(),
        #[cfg(unix)]
        ServerLossCause::Unresponsive => {
            use nix::sys::signal::{kill, Signal};
            use nix::unistd::Pid;

            {
                let child = client.child_handle();
                let mut child = child.lock().unwrap();
                let child = child.as_mut().expect("app-server child is tracked");
                assert!(
                    child.try_wait().unwrap().is_none(),
                    "app-server exited before SIGSTOP"
                );
                let pid = i32::try_from(child.id()).unwrap();
                assert!(pid > 0);
                kill(Pid::from_raw(pid), Signal::SIGSTOP)
                    .expect("stop only the tracked app-server child");
            }
            let deadline = Instant::now() + WAIT;
            let mut saw_suspect = false;
            loop {
                match owner.check_health() {
                    Liveness::Suspect {
                        consecutive_failures: 1,
                    } => saw_suspect = true,
                    Liveness::Lost => break,
                    Liveness::Responsive { .. } | Liveness::Suspect { .. } => {}
                }
                assert!(
                    Instant::now() < deadline,
                    "stopped server never reached pool Liveness::Lost"
                );
            }
            assert!(
                saw_suspect,
                "pool did not report a failed health probe before Liveness::Lost"
            );
        }
        #[cfg(not(unix))]
        ServerLossCause::Unresponsive => unreachable!(),
    }

    let loss = h
        .losses
        .recv_timeout(WAIT)
        .expect("pool did not report lost attachments");
    assert_eq!(loss.cause, cause);
    assert_eq!(loss.server_id, owner.id());
    assert_eq!(loss.attachments.len(), 2);
    for thread in [&first, &second] {
        assert!(!thread.attachment.is_current());
        assert!(
            loss.attachments
                .iter()
                .any(|lost| &lost.identity == thread.attachment.identity()),
            "pool loss omitted attachment: {:?}",
            thread.attachment.identity()
        );
    }
    assert!(neighbor.attachment.is_current());
    neighbor.run("independent shard after pool loss");
}
