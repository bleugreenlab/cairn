use super::*;
use crate::dispatcher::Dispatcher;
use crate::runtime::FleetRuntime;
use crate::testing::targeted_request;
use crate::{queue, unix_time_ms, RequestIdentity};
use cairn_common::executor_protocol::{CellOutcome, ResidencyHolder, RESIDENCY_ACQUIRE_ATTEMPT_ID};
use cairn_common::wire_vocabulary::CellAdmissionKind;
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use std::collections::HashMap;
use tokio::sync::oneshot;

fn with_dispatcher<T>(pool: &FleetRuntime<()>, act: impl FnOnce(&mut Dispatcher) -> T) -> T {
    act(&mut pool.placing.lock().unwrap().core)
}

pub(super) fn claim_entry(
    pool: &FleetRuntime<()>,
    key: &RequestIdentity,
    executor_id: &str,
    generation: u64,
    requesting_job_id: Option<&str>,
) -> oneshot::Receiver<CellOutcome> {
    let (entry_id, receiver) = enqueue_entry(pool, key, requesting_job_id);
    assert!(
        pool.queue.offer(
            &entry_id,
            executor_id,
            executor_id,
            generation,
            unix_time_ms()
        ),
        "a freshly queued entry can be offered"
    );
    assert_eq!(
        pool.queue
            .claim(&entry_id, executor_id, generation, unix_time_ms()),
        queue::ClaimVerdict::Granted,
        "the machine the entry was offered to can claim it"
    );
    receiver
}

pub(super) fn enqueue_entry(
    pool: &FleetRuntime<()>,
    key: &RequestIdentity,
    requesting_job_id: Option<&str>,
) -> (String, oneshot::Receiver<CellOutcome>) {
    let mut request = targeted_request("linux");
    request.request_id.clone_from(&key.0);
    request.attempt_id.clone_from(&key.1);
    request.requesting_job_id = requesting_job_id.map(str::to_string);
    request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
    pool.queue
        .enqueue(
            queue::NewEntry {
                request,
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                seat: crate::seat::Seat::Ordinary,
            },
            unix_time_ms(),
        )
        .expect("a fresh request identity enqueues")
}

#[test]
fn the_waiting_report_names_exactly_the_requests_with_a_live_waiter() {
    let pool = FleetRuntime::<()>::default();
    let (live_tx, _live_rx) = oneshot::channel::<CellOutcome>();
    let (abandoned_tx, abandoned_rx) = oneshot::channel::<CellOutcome>();
    drop(abandoned_rx);
    drop((live_tx, abandoned_tx));
    let live_key = ("live".to_string(), "attempt".to_string());
    let abandoned_key = ("abandoned".to_string(), "attempt".to_string());
    let _live_holder = claim_entry(&pool, &live_key, COLOCATED_EXECUTOR_ID, 1, None);
    drop(claim_entry(
        &pool,
        &abandoned_key,
        COLOCATED_EXECUTOR_ID,
        1,
        None,
    ));
    assert_eq!(
        pool.waiting_request_ids(COLOCATED_EXECUTOR_ID, 1),
        vec!["live".to_string()]
    );

    let holder = ResidencyHolder::Job {
        job_id: "job-1".into(),
    };
    let _acquire_rx = claim_entry(
        &pool,
        &(
            residency_queue_entry_id(&holder),
            RESIDENCY_ACQUIRE_ATTEMPT_ID.into(),
        ),
        COLOCATED_EXECUTOR_ID,
        1,
        None,
    );
    assert_eq!(
        pool.waiting_request_ids(COLOCATED_EXECUTOR_ID, 1),
        vec!["live".to_string(), residency_queue_entry_id(&holder)]
    );

    drop(_live_holder);
    pool.queue
        .fail_claims_for(COLOCATED_EXECUTOR_ID, "test teardown", unix_time_ms());
    pool.pending_residency.lock().unwrap().clear();
    assert!(pool
        .waiting_request_ids(COLOCATED_EXECUTOR_ID, 1)
        .is_empty());
}

#[test]
fn a_waiting_report_never_asserts_liveness_for_another_link() {
    let pool = FleetRuntime::<()>::default();
    let holder = ResidencyHolder::Job {
        job_id: "shared-job".into(),
    };
    let shared_entry_id = residency_queue_entry_id(&holder);

    let _remote_rx = claim_entry(
        &pool,
        &(shared_entry_id.clone(), "remote".into()),
        "remote-executor",
        1,
        None,
    );
    let _stale_rx = claim_entry(
        &pool,
        &(shared_entry_id.clone(), "stale".into()),
        COLOCATED_EXECUTOR_ID,
        1,
        None,
    );

    assert_eq!(
        pool.waiting_request_ids("remote-executor", 1),
        vec![shared_entry_id.clone()],
        "the link that owns the waiter is told about it"
    );
    assert!(
        pool.waiting_request_ids(COLOCATED_EXECUTOR_ID, 2)
            .is_empty(),
        "a live waiter on another link, and on a bounced generation of this one, must not \
             assert liveness for an entry queued here"
    );
    assert_eq!(
        pool.waiting_request_ids(COLOCATED_EXECUTOR_ID, 1),
        vec![shared_entry_id],
        "the generation that does own a waiter still hears about it"
    );
}

#[test]
fn a_waiting_report_names_a_reserved_entry_until_its_hold_ends() {
    use crate::dispatcher::{Candidate, Waiting};
    use cairn_common::executor_protocol::{
        Allowance, AnnouncedRoom, CellCommandClass, CompileSlots, DiskRoom, MemoryRoom, Need,
        ResourceReservation, ResourceReservationSource,
    };
    const GIB: u64 = 1 << 30;
    let now = unix_time_ms();
    let need = Need::of(
        &ResourceReservation {
            memory_bytes: 8 * GIB,
            disk_growth_bytes: GIB,
            concurrency_units: 8,
            source: ResourceReservationSource::Learned,
            ..ResourceReservation::default()
        },
        CellCommandClass::Other,
        cairn_common::wire_vocabulary::CellAdmissionKind::Command,
        false,
        cairn_common::pipe_health::PipeFloorWork::Process,
        true,
        None,
        CompileSlots::of(8),
    );
    let busy = AnnouncedRoom {
        slots: CompileSlots::of(32),
        compiling: 0,
        test_cores: 0,
        standing: Default::default(),
        cores: Allowance {
            limit: 32,
            committed: 32,
        },
        memory: Some(MemoryRoom {
            available_bytes: 64 * GIB,
            owed_bytes: 0,
            total_bytes: 64 * GIB,
        }),
        memory_budget: None,
        disk: Some(DiskRoom {
            free_bytes: 1_000 * GIB,
            watermark_bytes: 10 * GIB,
            reserved_bytes: 0,
            inodes: None,
        }),
        disk_budget: None,
        reclaimable_memory_bytes: 0,
        alone: None,
        cell_room: None,
        provisioning: Vec::new(),
        holds: Vec::new(),
        closures: Vec::new(),
        transient_work: None,
    };
    let candidates = |machines: &[&str]| {
        machines
            .iter()
            .map(|machine| {
                (
                    machine.to_string(),
                    Candidate {
                        need: need.clone(),
                        os: String::new(),
                        warm: false,
                        preference: Default::default(),
                        key: Default::default(),
                        away: false,
                        idle_fallback: Default::default(),
                        hosted: None,
                    },
                )
            })
            .collect::<HashMap<_, _>>()
    };
    let reserved = |machines: &[&str]| {
        let pool = FleetRuntime::<()>::default();
        let key = ("held".to_string(), "attempt".to_string());
        let (entry_id, waiter) = enqueue_entry(&pool, &key, None);
        let waiting = Waiting {
            entry_id: entry_id.clone(),
            seat: crate::seat::Seat::cadence(now),
            priority: cairn_common::wire_vocabulary::CellPriority::ReviewCheck,
            queued_at_unix_ms: now,
            sequence: 0,
            horizon_unix_ms: now + 3_600_000,
            reserve_from_unix_ms: now,
            pinned_interactive_compile: None,
            candidates: candidates(machines),
            warm_home: None,
            may_spill: true,
        };
        with_dispatcher(&pool, |core| {
            let mut admit = |_: &str, _: &str| true;
            for machine in machines {
                core.attach_link(machine, 1, now, &mut admit);
                core.set_room(machine, 1, 1, busy.clone(), now, &mut admit);
            }
            let joined = core.enqueue(waiting, now, &mut admit);
            assert_eq!(joined.assigned.len(), 1);
            assert!(joined.assigned[0].reserve);
            assert_eq!(joined.assigned[0].executor_id, "exec");
            core.decline(&entry_id, "exec", 1, now, &mut admit);
            assert_eq!(core.reserved_on(&entry_id), Some("exec"));
        });
        (pool, entry_id, waiter)
    };
    let named = |pool: &FleetRuntime<()>, executor_id: &str, generation: u64| {
        pool.waiting_request_ids(executor_id, generation)
    };
    let held = vec!["held".to_string()];

    let (pool, entry_id, _waiter) = reserved(&["exec", "other"]);
    assert_eq!(named(&pool, "exec", 1), held);
    assert!(named(&pool, "other", 1).is_empty(), "another link");
    assert!(named(&pool, "exec", 2).is_empty(), "another generation");
    with_dispatcher(&pool, |core| {
        core.claimed(&entry_id, "other", now, &mut |_, _| true)
    });
    assert!(named(&pool, "exec", 1).is_empty(), "claimed elsewhere");

    let (pool, entry_id, _waiter) = reserved(&["exec"]);
    with_dispatcher(&pool, |core| {
        core.withdraw(&entry_id, now, &mut |_, _| true)
    });
    assert!(named(&pool, "exec", 1).is_empty(), "withdrawn");

    let (pool, _, waiter) = reserved(&["exec"]);
    drop(waiter);
    assert!(named(&pool, "exec", 1).is_empty(), "its waiter went away");

    let (pool, entry_id, _waiter) = reserved(&["exec", "other"]);
    with_dispatcher(&pool, |core| {
        let moved = core.set_candidates(&entry_id, candidates(&["other"]), now, &mut |_, _| true);
        assert!(moved.assigned[0].reserve);
    });
    assert!(
        named(&pool, "exec", 1).is_empty(),
        "moved to another machine"
    );
    assert_eq!(
        named(&pool, "other", 1),
        held,
        "asked of the machine it moved to"
    );

    let (pool, entry_id, _waiter) = reserved(&["exec"]);
    let read_first = pool.reserved_on_link("exec", 1);
    assert!(pool.queue.offer(&entry_id, "exec", "exec", 1, now));
    assert_eq!(
        pool.queue.waiting_request_ids("exec", 1, &read_first),
        held,
        "re-offered between the two reads"
    );
    assert_eq!(named(&pool, "exec", 1), held, "offered");

    let (pool, _, _waiter) = reserved(&["exec"]);
    with_dispatcher(&pool, |core| core.detach("exec", 1, now, &mut |_, _| true));
    assert!(named(&pool, "exec", 1).is_empty(), "its link ended");
}
