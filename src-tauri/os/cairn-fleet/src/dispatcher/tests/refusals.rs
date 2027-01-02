use super::*;

#[test]
fn a_refusal_stands_until_the_figures_it_was_given_under_change() {
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("m", 1);
    dispatcher.set_room("m", 1, 1, room(32, 64), 0, &mut yes());
    let effects = dispatcher.enqueue(waiting(0, &["m"], &need(1, 8)), 0, &mut yes());
    assert_eq!(effects.assigned.len(), 1);
    dispatcher.decline("e0", "m", 1, 0, &mut yes());

    let effects = dispatcher.set_room("m", 1, 2, room(32, 64), 0, &mut yes());
    assert_eq!(effects, Effects::default());
    assert!(dispatcher.refusal_stands("e0", "m"));
    let effects = dispatcher.deadline_reached(5 * HOUR, &mut yes());
    assert!(effects.assigned.is_empty(), "{effects:?}");
    assert!(dispatcher.stranded(5 * HOUR).is_empty());

    let effects = dispatcher.set_room("m", 1, 3, room(32, 48), 5 * HOUR, &mut yes());
    assert!(!dispatcher.refusal_stands("e0", "m"));
    assert_eq!(effects.assigned.len(), 1);
    assert_eq!(effects.assigned[0].seq, 3);
}

#[test]
fn a_restarted_machine_has_refused_nothing() {
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("m", 1);
    dispatcher.set_room("m", 1, 6_851, room(32, 64), 0, &mut yes());
    let effects = dispatcher.enqueue(waiting(0, &["m"], &need(1, 8)), 0, &mut yes());
    assert_eq!(offered(&effects), vec!["e0"]);
    dispatcher.decline("e0", "m", 6_851, 0, &mut yes());
    assert!(dispatcher.refusal_stands("e0", "m"));

    dispatcher.detach("m", 1, 0, &mut yes());
    dispatcher.attach("m", 2);
    let effects = dispatcher.set_room("m", 2, 1, room(32, 64), 0, &mut yes());
    assert!(!dispatcher.refusal_stands("e0", "m"));
    assert_eq!(offered(&effects), vec!["e0"], "the new process is asked");
    assert!(dispatcher.stranded(0).is_empty());
}

#[test]
fn an_idle_machine_refusing_one_entry_is_offered_the_next_that_fits() {
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("m", 1);
    let each = need(8, 8);
    for id in 0..4 {
        dispatcher.enqueue(waiting(id, &["m"], &each), 0, &mut yes());
    }
    let effects = dispatcher.set_room("m", 1, 1, room(16, 64), 0, &mut yes());
    assert_eq!(offered(&effects), vec!["e0", "e1"]);
    let effects = dispatcher.decline("e0", "m", 1, 0, &mut yes());
    assert_eq!(offered(&effects), vec!["e2"], "e0's share goes to e2");
    assert_eq!(
        dispatcher.claimed("e2", "m", 0, &mut yes()),
        Effects::default()
    );
    assert!(dispatcher.stranded(0).is_empty());
    let effects = dispatcher.decline("e1", "m", 1, 0, &mut yes());
    assert_eq!(
        offered(&effects),
        vec!["e3"],
        "the claim between the refusals reset their count"
    );
    assert!(dispatcher.stranded(0).is_empty());
}

#[test]
fn a_braked_machine_names_what_waits_on_it_and_why() {
    use cairn_common::executor_protocol::{DeclineReason, RoomClosure, RoomScope};
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("m", 1);
    let mut braked = room(32, 128);
    braked.closures.push(RoomClosure {
        scope: RoomScope::NonInteractive,
        reason: DeclineReason::Pressure,
        detail: Some("cpu 94%".into()),
        disk: None,
        conditions: Vec::new(),
    });
    braked.cores.committed = 32;
    dispatcher.set_room("m", 1, 1, braked, 0, &mut yes());
    dispatcher.enqueue(waiting(0, &["m"], &need(8, 8)), 0, &mut yes());
    let waiting: Vec<String> = dispatcher
        .waiting_on("m")
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert_eq!(waiting, vec!["e0".to_string()]);
    let holds = dispatcher.holds_on("e0", "m");
    assert_eq!(holds.len(), 1);
    assert_eq!(holds[0].reason, DeclineReason::Pressure);
    assert_eq!(dispatcher.holds_of("e0"), vec![("m".to_string(), 1, holds)]);

    dispatcher.attach("n", 1);
    let offered = dispatcher.set_room("n", 1, 1, room(32, 128), 0, &mut yes());
    let mut placed = offered.assigned.iter().map(|a| a.entry_id.as_str());
    assert!(
        placed.all(|id| id != "e0") || dispatcher.waiting_on("m").is_empty(),
        "an offered entry is no longer waiting"
    );
}

#[test]
fn a_scoped_closure_holds_only_the_work_it_covers() {
    use cairn_common::executor_protocol::{DeclineReason, RoomClosure, RoomScope};
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("m", 1);
    let mut full = busy(32, 128);
    full.closures.push(RoomClosure {
        scope: RoomScope::NonInteractiveCompile,
        reason: DeclineReason::Pressure,
        detail: Some("compile brake".into()),
        disk: None,
        conditions: Vec::new(),
    });
    dispatcher.set_room("m", 1, 1, full, 0, &mut yes());
    let mut compile = need(8, 8);
    compile.compile = true;
    dispatcher.enqueue(waiting(0, &["m"], &compile), 0, &mut yes());
    dispatcher.enqueue(waiting(1, &["m"], &need(8, 8)), 0, &mut yes());
    assert_eq!(dispatcher.waiting_on("m").len(), 2);
    assert_eq!(
        dispatcher.holds_on("e0", "m").len(),
        1,
        "the compile is braked"
    );
    assert!(
        dispatcher.holds_on("e1", "m").is_empty(),
        "the plain request waits for capacity, not for the compile brake"
    );
}
