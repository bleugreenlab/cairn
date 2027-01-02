use crate::dispatcher::shared_room::SharedBudget;
use crate::runtime::FleetRuntime;
use tokio::sync::mpsc;

type Fleet = FleetRuntime<()>;
use cairn_common::executor_protocol::ExecutorMessage;
use std::collections::{BTreeMap, BTreeSet, HashMap};

fn charged_retry() -> (Fleet, u64, u64) {
    let fleet = Fleet::default().open_admission_for_test();
    let (older, current) = {
        let mut placing = fleet.lock_placing();
        let ledger = &mut placing.core.shared_memory;
        ledger
            .configure(BTreeMap::from([(
                "host".into(),
                BTreeSet::from(["a".into(), "b".into()]),
            )]))
            .unwrap();
        ledger.recover("host");
        ledger.refresh(
            "host",
            SharedBudget {
                ceiling_bytes: 100,
                unmatched_owned_bytes: 0,
                sampled_owned_floor_bytes: 0,
                valid_until_unix_ms: 1000,
            },
        );
        let older = ledger
            .charge_offer("entry", "a", 1, 20, 20, false, false, 0)
            .unwrap()
            .unwrap();
        ledger.mark_granted("entry", "a", 1);
        let current = ledger
            .charge_offer("entry", "a", 1, 20, 20, false, false, 0)
            .unwrap()
            .unwrap();
        (older, current)
    };
    (fleet, older, current)
}

fn ids(fleet: &Fleet) -> Vec<u64> {
    fleet
        .lock_placing()
        .core
        .shared_memory
        .obligations()
        .map(|o| o.id)
        .collect()
}

#[test]
fn cancellation_before_grant_releases_only_the_current_exact_token() {
    let (fleet, older, current) = charged_retry();
    let pending = fleet.hold_shared_grant(Some(current));
    drop(pending);
    assert_eq!(ids(&fleet), [older]);
}

#[test]
fn rejected_send_releases_current_but_queued_grant_retains_debt() {
    for reject in [true, false] {
        let (fleet, older, current) = charged_retry();
        let (sender, receiver) = mpsc::unbounded_channel::<()>();
        let receiver = (!reject).then_some(receiver);
        let mut pending = fleet.hold_shared_grant(Some(current));
        let sent = sender.send(()).is_ok();
        assert_eq!(sent, !reject);
        if sent {
            pending.delivered();
        }
        drop(pending);
        assert_eq!(
            ids(&fleet),
            if reject {
                vec![older]
            } else {
                vec![older, current]
            }
        );
        drop(receiver);
    }
}

#[test]
fn headroom_release_journal_only_records_the_generation_sent_to() {
    use crate::runner_events::{RunnerEventKind, RunnerEvents};

    let (id, mut machine) = crate::testing::fleet_entry_at("m", "linux", 0, &[], 100);
    let (sender, mut receiver) = mpsc::unbounded_channel();
    machine.sender = sender;
    machine.generation = 2;
    let connections = HashMap::from([(id, machine)]);
    let journal = RunnerEvents::default();
    super::release_headroom(&connections, "entry", "m", 1, &journal, 101);
    assert!(receiver.try_recv().is_err());
    assert!(journal.recent().is_empty());

    super::release_headroom(&connections, "entry", "m", 2, &journal, 102);
    assert!(matches!(
        receiver.try_recv().unwrap(),
        ExecutorMessage::ReleaseHeadroom { entry_id } if entry_id == "entry"
    ));
    let events = journal.recent();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kind, RunnerEventKind::HeadroomReleaseSent);
    assert_eq!(events[0].executor_id.as_deref(), Some("m"));
    assert_eq!(events[0].generation, Some(2));
    assert_eq!(events[0].occurred_at_ms, 102);
    assert_eq!(events[0].detail["entryId"], "entry");
}

#[test]
fn requeued_designated_headroom_charge_is_not_released_by_grant_guard() {
    let (fleet, older, current) = charged_retry();
    fleet
        .lock_placing()
        .core
        .shared_memory
        .set_headroom(current, true);
    drop(fleet.hold_shared_grant(Some(current)));
    assert_eq!(ids(&fleet), [older, current]);
}
