use cairn_common::executor_protocol::{AnnouncedRoom, ProvisioningRoomHold};

use super::*;

fn with_cell_room(mut figures: AnnouncedRoom, claims: &[&str]) -> AnnouncedRoom {
    figures.cell_room = Some(cairn_common::executor_protocol::CellAdmissionRoom {
        warm: Vec::new(),
        claims: claims.iter().map(|claim| (*claim).to_string()).collect(),
    });
    figures
}

#[test]
fn provisioning_offers_hold_project_room_until_the_executor_posts_it() {
    let room = |cores, memory_gib| with_cell_room(room(cores, memory_gib), &[]);
    let mut d = Dispatcher::default();
    d.attach("machine", 1);
    d.set_room("machine", 1, 1, room(8, 8), 0, &mut yes());

    let mut cold = need(1, 1);
    cold.provisions = Some("p".into());
    let first = d.enqueue(waiting(0, &["machine"], &cold), 1, &mut yes());
    assert_eq!(assigned_to(&first), [("e0", "machine")]);
    let second = d.enqueue(waiting(1, &["machine"], &cold), 2, &mut yes());
    assert!(second.assigned.is_empty());
    let warm = d.enqueue(waiting(2, &["machine"], &need(1, 1)), 3, &mut yes());
    assert_eq!(assigned_to(&warm), [("e2", "machine")]);

    let intervening = d.set_room("machine", 1, 2, room(9, 8), 4, &mut yes());
    assert!(intervening.assigned.is_empty());
    d.claimed("e0", "machine", 5, &mut yes());
    let mut held = room(8, 8);
    held.provisioning.push(ProvisioningRoomHold {
        project_id: "p".into(),
        request_id: "request-0".into(),
        since_unix_ms: 4,
    });
    let update = d.set_room("machine", 1, 3, held, 6, &mut yes());
    assert!(update.assigned.is_empty());
    let released = d.set_room("machine", 1, 4, room(8, 8), 7, &mut yes());
    assert_eq!(assigned_to(&released), [("e1", "machine")]);
}

#[test]
fn a_claim_leaves_no_project_hold_that_no_frame_will_clear() {
    let mut cold = need(1, 1);
    cold.provisions = Some("p".into());

    let mut d = Dispatcher::default();
    d.attach("machine", 1);
    d.set_room("machine", 1, 1, room(8, 8), 0, &mut yes());
    let first = d.enqueue(waiting(0, &["machine"], &cold), 1, &mut yes());
    assert_eq!(assigned_to(&first), [("e0", "machine")]);
    d.claimed("e0", "machine", 2, &mut yes());
    let second = d.enqueue(waiting(1, &["machine"], &cold), 3, &mut yes());
    assert_eq!(assigned_to(&second), [("e1", "machine")]);
    assert!(d.stranded(4).is_empty());

    let mut d = Dispatcher::default();
    d.attach("machine", 1);
    d.set_room(
        "machine",
        1,
        1,
        with_cell_room(room(8, 8), &[]),
        0,
        &mut yes(),
    );
    let first = d.enqueue(waiting(0, &["machine"], &cold), 1, &mut yes());
    assert_eq!(assigned_to(&first), [("e0", "machine")]);
    assert!(d
        .enqueue(waiting(1, &["machine"], &cold), 2, &mut yes())
        .assigned
        .is_empty());
    let named = d.set_room(
        "machine",
        1,
        2,
        with_cell_room(room(8, 8), &["e0"]),
        3,
        &mut yes(),
    );
    assert_eq!(assigned_to(&named), [("e1", "machine")]);
    d.claimed("e0", "machine", 4, &mut yes());
    d.claimed("e1", "machine", 5, &mut yes());
    let third = d.enqueue(waiting(2, &["machine"], &cold), 6, &mut yes());
    assert!(third.assigned.is_empty());
    let settled = d.set_room(
        "machine",
        1,
        3,
        with_cell_room(room(8, 8), &[]),
        7,
        &mut yes(),
    );
    assert_eq!(assigned_to(&settled), [("e2", "machine")]);
    assert!(d.stranded(8).is_empty());
}

#[test]
fn warm_inventory_is_debited_per_offer_and_reconciled_by_claim_id() {
    use cairn_common::executor_protocol::{CellAdmissionRoom, WarmCellRoom};

    let mut d = Dispatcher::default();
    d.attach("machine", 1);
    let announced = |available, claims| {
        let mut figures = room(8, 8);
        figures.cell_room = Some(CellAdmissionRoom {
            warm: vec![WarmCellRoom {
                project_id: "p".into(),
                repository_key: "path:/repo".into(),
                available,
            }],
            claims,
        });
        figures
    };
    let mut figures = announced(2, Vec::new());
    figures.provisioning.push(ProvisioningRoomHold {
        project_id: "p".into(),
        request_id: "cold".into(),
        since_unix_ms: 0,
    });
    d.set_room("machine", 1, 1, figures.clone(), 0, &mut yes());
    let mut work = need(1, 1);
    work.provisions = Some("p".into());
    work.warm_repository_key = Some("path:/repo".into());

    for id in 0..2 {
        assert_eq!(
            d.enqueue(waiting(id, &["machine"], &work), 1, &mut yes())
                .assigned
                .len(),
            1
        );
    }
    assert!(d
        .enqueue(waiting(2, &["machine"], &work), 2, &mut yes())
        .assigned
        .is_empty());

    figures.cores.limit += 1;
    assert!(d
        .set_room("machine", 1, 2, figures.clone(), 3, &mut yes())
        .assigned
        .is_empty());
    let cell_room = figures.cell_room.as_mut().unwrap();
    cell_room.warm[0].available = 1;
    cell_room.claims.push("e0".into());
    assert!(d
        .set_room("machine", 1, 3, figures, 4, &mut yes())
        .assigned
        .is_empty());
    d.claimed("e0", "machine", 5, &mut yes());
    assert_eq!(
        assigned_to(&d.withdraw("e1", 6, &mut yes())),
        [("e2", "machine")]
    );
}
