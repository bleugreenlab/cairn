use super::runner::render_runner_scratch;
use std::collections::VecDeque;
use std::path::PathBuf;

use cairn_common::executor_protocol::StoragePressureBand;

use cairn_core::scratch::residences::{
    Census, Entry, Footprint, Owner, PressurePass, Removal, Report, Tally,
};

const GIB: u64 = 1 << 30;
const HOUR_MS: u64 = 60 * 60 * 1_000;
const AT: u64 = 1_800_000_000_000;

fn entry(name: &str, owner: Owner, logical: u64, exclusive: u64) -> Entry {
    Entry {
        name: name.into(),
        path: PathBuf::from(name),
        owner,
        footprint: Some(Footprint {
            logical_bytes: logical,
            exclusive_bytes: exclusive,
            newest_write_unix_ms: AT - 48 * HOUR_MS,
        }),
    }
}

#[test]
fn the_runner_scratch_section_names_owners_removals_and_the_last_pass() {
    let report = Report {
        census: Some(Census {
            measured_at_unix_ms: AT - 60_000,
            entries: vec![
                entry("triome-45-measure", Owner::Unowned, 146 * GIB, 12 * GIB),
                entry("fishlab", Owner::Unowned, 85 * GIB, 85 * GIB),
                entry(
                    "cairn.5727.1.builder",
                    Owner::Live {
                        jobs: vec!["j".into()],
                    },
                    GIB,
                    GIB,
                ),
            ],
        }),
        removals: VecDeque::from([Removal {
            name: "cairn.4897.1.builder".into(),
            why: "its issue merged".into(),
            footprint: Footprint::default(),
            at_unix_ms: AT - 3 * HOUR_MS,
        }]),
        quiet_removals: VecDeque::from([Removal {
            name: "tm7-runs".into(),
            why: "unowned, seven days quiet".into(),
            footprint: Footprint {
                logical_bytes: 3 * GIB,
                exclusive_bytes: 2 * GIB,
                newest_write_unix_ms: AT - 200 * HOUR_MS,
            },
            at_unix_ms: AT - HOUR_MS,
        }]),
        quiet_reclaimed: Tally {
            count: 4,
            logical_bytes: 9 * GIB,
            exclusive_bytes: 5 * GIB,
        },
        pressure: Some(PressurePass {
            at_unix_ms: AT - 120_000,
            band: StoragePressureBand::Pressure,
            free_bytes_before: 22 * GIB,
            free_bytes_after: 34 * GIB,
            asked_bytes: 42 * GIB,
            credited_bytes: 12 * GIB,
            removed: Vec::new(),
            kept_live: Tally::default(),
            kept_quiet: Tally::default(),
            kept_small: Tally {
                count: 1,
                logical_bytes: 99,
                exclusive_bytes: 8192,
            },
        }),
    };

    let rendered = render_runner_scratch(&report, AT);
    #[allow(clippy::single_element_loop)]
    for expected in
        ["  - `cairn.4897.1.builder` 3h ago: 0 B, frees at least 0 B, its issue merged\n"]
    {
        assert!(
            rendered.contains(expected),
            "missing {expected:?} in\n{rendered}"
        );
    }
}
