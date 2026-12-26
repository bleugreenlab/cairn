use super::*;

const CEILING: usize = 50_000;
const CONTEXT: RunOutputBudget = RunOutputBudget::Context {
    byte_ceiling: CEILING,
};

fn context(outcomes: &[ItemOutcome]) -> String {
    let composed = compose_run_output(outcomes, CONTEXT);
    assert_eq!(composed.over_ceiling, None);
    composed.text
}

fn outcome(header: &str, body: &str, succeeded: bool) -> ItemOutcome {
    ItemOutcome {
        header: header.to_string(),
        body: body.to_string(),
        succeeded,
        exit_code: None,
        ended: cairn_common::read::RunItemEnd::Exited,
        suspended: false,
        images: Vec::new(),
        tracked_modifications: None,
        data: None,
        whole: false,
    }
}

#[test]
fn run_envelope_round_trips_text_and_images() {
    let image = ImageBlock::inline("image/png", "b64");
    let json = run_envelope("=== look ===\nAX tree".to_string(), vec![image.clone()]);
    let parsed: RunBatchEnvelope = serde_json::from_str(&json).expect("valid envelope JSON");
    assert_eq!(parsed.text, "=== look ===\nAX tree");
    assert_eq!(parsed.images, vec![image]);
}

fn with_images(header: &str, body: &str, images: Vec<ImageBlock>) -> ItemOutcome {
    ItemOutcome {
        images,
        ..outcome(header, body, true)
    }
}

fn image_at(composed: &ComposedRun, data: &str) -> Option<usize> {
    composed
        .images
        .iter()
        .find(|image| image.data == data)
        .unwrap_or_else(|| panic!("image {data} was dropped"))
        .at
}

#[test]
fn images_arrive_in_item_order_each_after_its_own_item() {
    let outcomes = vec![
        with_images("look", "tree", vec![ImageBlock::inline("image/png", "a")]),
        ItemOutcome::failed("echo".to_string(), "out"),
        with_images("look2", "tree2", vec![ImageBlock::inline("image/png", "b")]),
    ];
    for budget in [
        CONTEXT,
        RunOutputBudget::Whole {
            byte_ceiling: view::WHOLE_RUN_ITEM_BYTE_CEILING,
            batch_wire_ceiling: WHOLE_RUN_BATCH_WIRE_BYTES,
        },
    ] {
        let composed = compose_run_output(&outcomes, budget);
        let order: Vec<_> = composed.images.iter().map(|i| i.data.as_str()).collect();
        assert_eq!(order, ["a", "b"], "{budget:?}");
        let a = image_at(&composed, "a").expect("pinned to its item");
        assert_eq!(&composed.text[..a], "=== look ===\ntree", "{budget:?}");
        assert!(composed.text[a..].starts_with("\n=== echo ==="));
        assert_eq!(image_at(&composed, "b"), None, "{budget:?}");
    }
}

#[test]
fn every_composed_placement_joins_back_to_the_composed_text() {
    let png = |data: &str| ImageBlock::inline("image/png", data);
    let lines = |n: usize| {
        (0..n)
            .map(|i| format!("line-{i}"))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let big = lines(9_000);
    let at_line = |line: &str| big.find(&format!("{line}\n")).unwrap();
    let batches: Vec<Vec<ItemOutcome>> = vec![
        vec![with_images("look", "caption", vec![png("a").placed_at(0)])],
        vec![with_images(
            "look",
            "before\nafter",
            vec![png("a").placed_at(7)],
        )],
        vec![
            with_images("look", "tree", vec![png("a")]),
            with_images("look2", "caption", vec![png("b").placed_at(0)]),
            with_images("look3", "x\ny", vec![png("c").placed_at(2), png("d")]),
        ],
        vec![
            with_images(
                "flood",
                &big,
                vec![
                    png("head").placed_at(at_line("line-3")),
                    png("middle").placed_at(at_line("line-4000")),
                    png("tail").placed_at(at_line("line-8990")),
                    png("trailing"),
                ],
            ),
            with_images("after", "done", vec![png("e")]),
        ],
        (0..400)
            .map(|i| {
                with_images(
                    &format!("cmd-{i}"),
                    &"x".repeat(2_000),
                    vec![png(&format!("o{i}"))],
                )
            })
            .collect(),
        vec![
            with_images("huge", &"h\n".repeat(1_024), vec![png("r").placed_at(10)]),
            outcome("small", "S", true),
        ],
    ];
    for outcomes in &batches {
        for budget in [
            CONTEXT,
            RunOutputBudget::Whole {
                byte_ceiling: 1_024,
                batch_wire_ceiling: 1 << 20,
            },
        ] {
            let composed = compose_run_output(outcomes, budget);
            let images = outcomes.iter().map(|o| o.images.len()).sum::<usize>();
            assert_eq!(
                composed.images.len(),
                images,
                "{budget:?}: no image is dropped"
            );
            let output = composed.output();
            let joined = output
                .blocks()
                .into_iter()
                .filter_map(|block| match block {
                    cairn_common::read::OrderedBlock::Text(text) => Some(text),
                    cairn_common::read::OrderedBlock::Image(_) => None,
                })
                .collect::<Vec<_>>()
                .join("\n");
            assert_eq!(joined, composed.text, "{budget:?}");
        }
    }
}

#[test]
fn an_anchored_image_keeps_its_place_under_the_item_header() {
    let composed = compose_run_output(
        &[
            with_images(
                "cairn://mcp/stub/look",
                "caption",
                vec![ImageBlock::inline("image/png", "a").placed_at(0)],
            ),
            outcome("echo after", "after", true),
        ],
        CONTEXT,
    );
    let a = image_at(&composed, "a").unwrap();
    assert_eq!(&composed.text[..a], "=== cairn://mcp/stub/look ===\n");
    assert!(composed.text[a..].starts_with("caption\n=== echo after ==="));
}

#[test]
fn compose_multi_fair_budget_surfaces_both_segments() {
    let huge = format!("HEADLINE-OF-DIFF\n{}\nTAIL-OF-DIFF", "d".repeat(100_000));
    let outcomes = vec![
        outcome("git diff --stat", "1 file changed", true),
        outcome("git diff", &huge, true),
    ];
    let text = context(&outcomes);
    assert!(text.contains("=== git diff --stat ===\n1 file changed"));
    assert!(text.contains("=== git diff ==="));
    assert!(text.contains("TAIL-OF-DIFF"));
    assert!(text.len() <= CEILING);
}

#[test]
fn compose_multi_starved_item_does_not_omit_later_items() {
    let flood = "f".repeat(100_000);
    let outcomes = vec![
        outcome("flood", &flood, true),
        outcome("item-two", "SECOND-OUTPUT", true),
        outcome("item-three", "THIRD-OUTPUT", true),
    ];
    let text = context(&outcomes);
    assert!(text.contains("=== item-two ===\nSECOND-OUTPUT"));
    assert!(text.contains("=== item-three ===\nTHIRD-OUTPUT"));
    assert!(text.len() <= CEILING);
}

#[test]
fn compose_single_tail_biased_keeps_head_and_tail() {
    let body = format!("HEAD-SENTINEL\n{}\nTAIL-SENTINEL", "m".repeat(CEILING * 2));
    let text = context(&[outcome("big", &body, true)]);
    assert!(text.starts_with("HEAD-SENTINEL"));
    assert!(text.ends_with("TAIL-SENTINEL"));
    assert!(text.len() <= CEILING);
}

fn whole(header: &str, body: &str) -> ItemOutcome {
    ItemOutcome {
        whole: true,
        ..outcome(header, body, true)
    }
}

#[test]
fn compose_single_whole_item_is_never_capped() {
    let body = format!("[{}]", vec!["0.0123456789"; 20_000].join(","));
    assert!(body.len() > CEILING * 4);
    assert_eq!(context(&[whole("embed", &body)]), body);
}

#[test]
fn compose_multi_whole_item_renders_in_full_outside_the_shared_budget() {
    let reply = "7".repeat(CEILING / 2);
    let flood = format!("HEAD\n{}\nTAIL", "f".repeat(100_000));
    let alone = context(&[outcome("flood", &flood, true), outcome("b", "B", true)]);
    let text = context(&[
        outcome("flood", &flood, true),
        whole("cairn://models/embed", &reply),
        outcome("b", "B", true),
    ]);
    assert!(text.contains(&format!("=== cairn://models/embed ===\n{reply}\n")));
    assert!(text.len() <= CEILING, "{} > {CEILING}", text.len());
    let without_reply = text.replace(&format!("=== cairn://models/embed ===\n{reply}\n"), "");
    assert!(without_reply.len() <= alone.len());
    assert!(without_reply.contains("TAIL") && without_reply.contains("=== b ===\nB"));
}

#[test]
fn compose_multi_omits_only_as_last_resort() {
    let big = "x".repeat(2_000);
    let outcomes: Vec<ItemOutcome> = (0..400)
        .map(|i| outcome(&format!("cmd-{i}"), &big, true))
        .collect();
    let text = context(&outcomes);
    assert!(text.len() <= CEILING);
}

#[test]
fn water_fill_donates_surplus_to_large_item() {
    let natural = vec![100, 100, 100_000];
    let alloc = water_fill_budgets(&natural, CEILING);
    assert_eq!(alloc[0], 100, "small item keeps full size");
    assert_eq!(alloc[1], 100, "small item keeps full size");
    assert!(
        alloc[2] >= CEILING - 1_000,
        "large item absorbs the surplus: {}",
        alloc[2]
    );
    assert!(alloc.iter().sum::<usize>() <= CEILING);
}

fn for_code(outcomes: &[ItemOutcome]) -> ComposedRun {
    compose_run_output(
        outcomes,
        RunOutputBudget::Whole {
            byte_ceiling: view::WHOLE_RUN_ITEM_BYTE_CEILING,
            batch_wire_ceiling: WHOLE_RUN_BATCH_WIRE_BYTES,
        },
    )
}

#[test]
fn whole_budget_carries_a_body_past_the_context_cap_unelided() {
    let body = format!("{{\"rows\":[{}]}}", vec!["\"r\""; 15_000].join(","));
    assert!(body.len() > 60_000);
    let composed = for_code(&[outcome("cairn://mcp/cairn-bugs/list_reports", &body, true)]);
    assert_eq!(composed.text, body);
    assert_eq!(composed.over_ceiling, None);
}

#[test]
fn whole_budget_never_water_fills_or_omits_items() {
    let flood = "f".repeat(20_000);
    let outcomes: Vec<ItemOutcome> = (0..8)
        .map(|i| outcome(&format!("c{i}"), &flood, true))
        .chain([outcome("empty", "", true)])
        .collect();
    let composed = for_code(&outcomes);
    assert!(composed.text.len() > CEILING);
    for i in 0..8 {
        assert!(composed.text.contains(&format!("=== c{i} ===\n{flood}")));
    }
    assert_eq!(composed.over_ceiling, None);
}

#[test]
fn whole_budget_refuses_an_item_past_the_ceiling_by_type() {
    let outcomes = vec![
        outcome("small", "S", true),
        outcome("huge", &"h".repeat(2_048), true),
        whole("cairn://models/embed", &"7".repeat(4_096)),
    ];
    let composed = compose_run_output(
        &outcomes,
        RunOutputBudget::Whole {
            byte_ceiling: 1_024,
            batch_wire_ceiling: 1 << 20,
        },
    );
    assert_eq!(
        composed.over_ceiling,
        Some(OverCeiling {
            ceiling_bytes: 1_024,
            batch_ceiling_bytes: 1 << 20,
            items: vec![OverCeilingItem {
                index: 1,
                header: "huge".to_string(),
                bytes: 2_048,
            }],
        })
    );
    assert!(composed.text.contains("=== small ===\nS\n"));
    assert!(!composed.text.contains(&"h".repeat(2_048)));
    assert!(composed.text.ends_with(&"7".repeat(4_096)));
}

#[test]
fn whole_budget_refuses_items_that_would_carry_the_batch_past_its_wire_budget() {
    let outcomes = vec![
        outcome("a", &"a".repeat(900), true),
        outcome("b", &"b".repeat(900), true),
        outcome("c", &"c".repeat(900), true),
        outcome("quotes", &"\"".repeat(100), true),
        whole("cairn://models/embed", &"7".repeat(300)),
        outcome("tiny", "t", true),
    ];
    let composed = compose_run_output(
        &outcomes,
        RunOutputBudget::Whole {
            byte_ceiling: 1_024,
            batch_wire_ceiling: 2_048,
        },
    );
    let refused = |index: usize, header: &str, bytes: usize| OverCeilingItem {
        index,
        header: header.to_string(),
        bytes,
    };
    assert_eq!(
        composed.over_ceiling,
        Some(OverCeiling {
            ceiling_bytes: 1_024,
            batch_ceiling_bytes: 2_048,
            items: vec![
                refused(2, "c", 900),
                refused(3, "quotes", 100),
                refused(4, "cairn://models/embed", 300),
            ],
        })
    );
    assert!(composed
        .text
        .contains(&format!("=== a ===\n{}\n", "a".repeat(900))));
    assert!(composed
        .text
        .contains(&format!("=== b ===\n{}\n", "b".repeat(900))));
    assert!(!composed.text.contains(&"\"".repeat(100)));
    assert!(composed.text.ends_with("=== tiny ===\nt"));
}

#[test]
fn the_batch_wire_budget_fits_one_relay_frame() {
    let quotes = "\"".repeat(3 << 20);
    let outcomes = vec![outcome("one", &quotes, true), outcome("two", &quotes, true)];
    let composed = for_code(&outcomes);
    assert_eq!(
        composed.over_ceiling.as_ref().map(|over| over
            .items
            .iter()
            .map(|item| item.index)
            .collect::<Vec<_>>()),
        Some(vec![1])
    );
    let envelope = run_envelope_with_data(
        composed.text,
        Vec::new(),
        None,
        composed.over_ceiling,
        Vec::new(),
        None,
    );
    let frame = serde_json::to_string(&envelope).unwrap();
    assert!(
        frame.len() < RELAY_RESPONSE_BYTE_BUDGET,
        "{} bytes on the wire",
        frame.len()
    );
}

#[test]
fn strip_streamable_tail_recognizes_last_n_line_forms() {
    let cases = [
        ("cargo build | tail -50", "cargo build", 50),
        ("cargo build | tail -n 50", "cargo build", 50),
        ("cargo build | tail -n50", "cargo build", 50),
        ("cargo build | tail --lines=50", "cargo build", 50),
        ("cargo build | tail --lines 50", "cargo build", 50),
        ("cargo build | tail", "cargo build", DEFAULT_TAIL_LINES),
        ("cargo build 2>&1 | tail -20", "cargo build 2>&1", 20),
        (
            "cd src-tauri && cargo test -p cairn-core --lib 'analytics::tests::' 2>&1 | tail -40",
            "cd src-tauri && cargo test -p cairn-core --lib 'analytics::tests::' 2>&1",
            40,
        ),
        ("cat log | grep err | tail -5", "cat log | grep err", 5),
    ];
    for (command, head, lines) in cases {
        let (stripped, tail) = strip_streamable_tail(command)
            .unwrap_or_else(|| panic!("should strip trailing tail: {command}"));
        assert_eq!(stripped, head, "head mismatch for {command}");
        assert_eq!(tail.lines, lines, "line count mismatch for {command}");
    }
}

#[test]
fn strip_streamable_tail_leaves_unrecognized_or_unsafe_forms_untouched() {
    let untouched = [
        "cargo build",
        "cargo build | tail -f",
        "cargo build | tail -c 100",
        "cargo build | tail -n +50",
        "cargo build | tail -50 log.txt",
        "cargo build | tail -5 | grep x",
        "cargo build | tail -q",
        "cargo build | head -50",
        "cargo build |& tail -5",
        "cargo build || tail -5",
        "(cargo build | tail -5)",
        "echo 'a | tail -5'",
        "echo setup && make | tail -20",
        "cd - && make | tail -20",
        "echo start ; make | tail -5",
        "set -o pipefail; cargo build | tail -5",
        "make | tail -5 & echo done",
    ];
    for command in untouched {
        assert!(
            strip_streamable_tail(command).is_none(),
            "should leave untouched: {command}"
        );
    }
}

#[test]
fn output_tail_keeps_last_n_lines() {
    let tail = OutputTail { lines: 2 };
    assert_eq!(tail.apply("a\nb\nc\nd"), "c\nd");
    assert_eq!(tail.apply("only\none"), "only\none");
    assert_eq!(tail.apply("x\ny"), "x\ny");
    assert_eq!(tail.apply(""), "");
}

#[test]
fn output_tail_zero_lines_is_empty() {
    assert_eq!(OutputTail { lines: 0 }.apply("a\nb\nc"), "");
}
