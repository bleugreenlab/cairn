use super::describe_room_short;
use cairn_common::executor_protocol::{
    fits, Allowance, AloneHold, AloneReason, AloneRoom, AnnouncedRoom, CompileSlots, MemoryRoom,
    Need, RoomShort,
};
use cairn_common::pipe_health::PipeFloorWork;

const GIB: u64 = 1 << 30;

fn room() -> AnnouncedRoom {
    AnnouncedRoom {
        standing: Default::default(),
        slots: CompileSlots { slots: 1, width: 8 },
        compiling: 0,
        test_cores: 0,
        cores: Allowance {
            limit: 14,
            committed: 6,
        },
        memory: Some(MemoryRoom {
            available_bytes: 40 * GIB,
            owed_bytes: 0,
            total_bytes: 48 * GIB,
        }),
        memory_budget: Some(Allowance {
            limit: 40 * GIB,
            committed: 0,
        }),
        disk: None,
        disk_budget: None,
        reclaimable_memory_bytes: 0,
        alone: None,
        cell_room: None,
        provisioning: Vec::new(),
        holds: Vec::new(),
        closures: Vec::new(),
        transient_work: None,
    }
}

fn compile() -> Need {
    Need {
        exclusive: false,
        stated: false,
        memory_bytes: 4 * GIB,
        budget_memory_bytes: 4 * GIB,
        cores: 8,
        charged_cores: 8,
        disk_bytes: 0,
        compile: true,
        unclassified: false,
        interactive: false,
        work: PipeFloorWork::Process,
        needs_build_volume: false,
        provisions: None,
        warm_repository_key: None,
        admission: Default::default(),
    }
}

fn describe(room: &AnnouncedRoom, need: &Need) -> String {
    let short = fits(room, need).unwrap_err();
    assert_eq!(short, RoomShort::Capacity);
    describe_room_short(&short, need, room)
}

#[test]
fn exhausted_compile_slot_is_named_not_units() {
    let mut room = room();
    room.compiling = 1;
    assert_eq!(describe(&room, &compile()), "1 compile slot, 0 of 1 free");
}

#[test]
fn short_memory_budget_alone_names_only_the_budget() {
    let mut room = room();
    room.memory_budget = Some(Allowance {
        limit: 40 * GIB,
        committed: 38 * GIB,
    });
    assert_eq!(
        describe(&room, &compile()),
        "4.0 GiB of memory budget, 2.0 GiB free"
    );
}

#[test]
fn short_units_are_counted_net_of_test_cores() {
    let mut room = room();
    room.cores.committed = 12;
    room.test_cores = 3;
    assert_eq!(describe(&room, &compile()), "8 unit(s), 5 of 14 free");
}

#[test]
fn a_lane_running_alone_is_named_not_a_memory_shortfall() {
    let mut room = room();
    room.alone = Some(AloneRoom {
        hold: AloneHold {
            request_id: "ab9af0a3".into(),
            reason: AloneReason::CommandSetsJobs,
        },
        charge_bytes: 0,
    });
    let need = compile();
    let short = fits(&room, &need).unwrap_err();
    assert!(matches!(short, RoomShort::Memory(_)));
    let words = describe_room_short(&short, &need, &room);
    assert_eq!(
        words,
        "its alone hold to clear (request ab9af0a3 runs alone: it sets its own build jobs, \
         which nothing priced; outside compiles, exclusive work, and background unclassified work wait; \
         interactive non-compile work can run when memory fits)"
    );
    assert!(!words.contains("of memory"));
}
