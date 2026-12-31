use crate::thread_seed::chapters::first_sentence;
use crate::thread_seed::compose::RECENCY_FLOOR_TURNS;
use crate::thread_seed::eras::{era_fold_end, ERA_MIN_SOURCE_TOKENS};
use crate::thread_seed::mentions::{mentions_uri, Mentions};
use crate::thread_seed::recent::{block_text, largest_fitting};
use crate::transcript::{EventRow, TurnBlock};

fn whole_history_fold_end(
    weights: &[usize],
    live_start: usize,
    floor_start: usize,
    verbatim_budget: usize,
) -> Option<usize> {
    let live: usize = weights[live_start..].iter().sum();
    if live <= verbatim_budget || live_start >= floor_start {
        return None;
    }
    let target = ERA_MIN_SOURCE_TOKENS.max(live.saturating_sub(verbatim_budget / 2));
    let (mut taken, mut end) = (0, live_start);
    while end < floor_start && taken < target {
        taken += weights[end];
        end += 1;
    }
    (end > live_start).then_some(end)
}

#[test]
fn the_era_fold_ends_where_the_whole_history_rule_does() {
    let mut state = 0x2545_f491_4f6c_dd1du64;
    let mut next = |bound: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % bound as u64) as usize
    };
    for _ in 0..5_000 {
        let len = 1 + next(80);
        let heavy = [40, 600, 4_000, 30_000][next(4)];
        let weights: Vec<usize> = (0..len).map(|_| next(heavy)).collect();
        let live_start = next(len);
        let floor_start = len.saturating_sub(RECENCY_FLOOR_TURNS);
        let budget = [0, 300, 6_000, 12_000, 40_000][next(5)];
        assert_eq!(
            era_fold_end(len, live_start, floor_start, budget, |index| weights[index]),
            whole_history_fold_end(&weights, live_start, floor_start, budget),
            "weights {weights:?} live from {live_start} under {budget}"
        );
    }
}

#[test]
fn a_long_history_is_folded_from_its_newest_turns_without_weighing_the_rest() {
    let len = 10_000;
    let mut weighed = 0;
    era_fold_end(len, 0, len - RECENCY_FLOOR_TURNS, 12_000, |_| {
        weighed += 1;
        1_000
    });
    assert!(weighed <= 15, "weighed {weighed} turns");
}

#[test]
fn the_largest_fitting_count_matches_a_walk_in_logarithmic_probes() {
    for ceiling in [0usize, 1, 2, 7, 64, 1_000, 15_000] {
        for floor in [0usize, 1] {
            if floor > ceiling {
                continue;
            }
            for answer in [0usize, 1, 2, 3, 63, 500, 14_999, usize::MAX] {
                let expected = answer.clamp(floor, ceiling);
                let mut probes = 0;
                let found = largest_fitting(floor, ceiling, |count| {
                    probes += 1;
                    count <= answer
                });
                assert_eq!(found, expected, "floor {floor} ceiling {ceiling}");
                assert!(probes <= 2 * (usize::BITS - ceiling.leading_zeros()) as usize + 1);
            }
        }
    }
}

#[test]
fn an_indexed_mention_answers_as_the_search_does() {
    let payloads = [
        "see cairn://p/prj/33 and cairn://p/prj/3/1/builder",
        "cairn://p/prj/t/31x cairn://p/other/7",
        "cairn://p/prj/ cairn://p//4 cairn://p/averyveryverylongprojectkey/9",
        "cairn://p/prj/5",
    ];
    let rows: Vec<EventRow> = payloads
        .iter()
        .map(|data| EventRow {
            run_id: "run".to_string(),
            sequence: 0,
            event_type: "assistant".to_string(),
            data: (*data).to_string(),
            turn_id: None,
            created_at: 0,
        })
        .collect();
    let blocks: Vec<TurnBlock<'_>> = rows
        .iter()
        .map(|row| TurnBlock {
            turn_id: None,
            number: None,
            events: vec![row],
        })
        .collect();
    let uris = [
        "cairn://p/prj/3",
        "cairn://p/prj/33",
        "cairn://p/prj/31",
        "cairn://p/prj/5",
        "cairn://p/other/7",
        "cairn://p/averyveryverylongprojectkey/9",
        "cairn://p/prj/4",
        "cairn://p/prj",
        "cairn://p/cairn/t/general",
    ];
    let mentions = Mentions::index(
        &blocks,
        uris.iter().copied().filter(|uri| *uri != "cairn://p/prj/5"),
    );
    for (index, block) in blocks.iter().enumerate() {
        for uri in uris {
            assert_eq!(
                mentions.names(index, uri),
                mentions_uri(&block_text(block), uri),
                "turn {index}, {uri}"
            );
        }
    }
}

#[test]
fn an_overview_skips_the_clock_stamp_and_the_system_reminder() {
    let content = "[Fri 23:19 PST — resumed after 1m]\n\n<system-reminder>noise</system-reminder>\nLand the residency lease change. Then look at the panel.";
    assert_eq!(first_sentence(content), "Land the residency lease change");
}
