use cairn_core::internal::resource_support::values::seed_tokens;
use cairn_tenets::{TenetStatus, TenetView};

use super::{record, tenet, with_recent_evidence};
use crate::thread_seed::record::render_thread_record;
use crate::thread_seed::tenets::{
    recency_rank, tenet_first_sentence, RankedTenet, TENET_AWAITING_BUDGET_TOKENS,
    TENET_FULL_BUDGET_TOKENS, TENET_INDEX_BUDGET_TOKENS,
};

fn render_tenets(tenets: Vec<TenetView>) -> String {
    let ranked = recency_rank(&tenets);
    render_thread_record(&record(tenets), &ranked).text
}

#[test]
fn hundreds_of_tenets_render_within_bounded_sections_with_overflow_pointers() {
    let statement = |number: i64| {
        format!(
            "Rule {number} says the thread keeps doing this one thing a particular way. {}",
            "More rationale-ish words. ".repeat(6)
        )
    };
    let mut tenets: Vec<TenetView> = (1..=520)
        .map(|number| tenet(number, TenetStatus::Approved, &statement(number)))
        .collect();
    tenets
        .extend((521..=570).map(|number| tenet(number, TenetStatus::Proposed, &statement(number))));
    let ranked = recency_rank(&tenets);
    let rendered = render_thread_record(&record(tenets), &ranked);
    let text = &rendered.text;

    let tenet_section = &text[text.find("## Tenets").unwrap()..];
    let ceiling =
        TENET_AWAITING_BUDGET_TOKENS + TENET_FULL_BUDGET_TOKENS + TENET_INDEX_BUDGET_TOKENS + 100;
    assert!(
        seed_tokens(tenet_section) <= ceiling,
        "{} tokens against {ceiling}",
        seed_tokens(tenet_section)
    );

    let awaiting =
        &text[text.find("### Awaiting verdict").unwrap()..text.find("### Approved").unwrap()];
    assert!(seed_tokens(awaiting) <= TENET_AWAITING_BUDGET_TOKENS + 10);
    assert!(awaiting.contains("- **#521** (proposed"), "{awaiting}");
    let shown_awaiting = awaiting.matches("(proposed ").count();
    assert!(
        shown_awaiting > 0 && shown_awaiting < 50,
        "{shown_awaiting}"
    );
    assert!(
        awaiting.contains(&format!(
            "_{} more awaiting a verdict → `cairn://p/prj/tenets?status=proposed&thread=topic`_\n",
            50 - shown_awaiting
        )),
        "{awaiting}"
    );

    let index = &text[text.find("### Tenet index").unwrap()..text.find("\nFull text:").unwrap()];
    assert!(seed_tokens(index) <= TENET_INDEX_BUDGET_TOKENS + 10);
    let shown_index = index.matches(" · approved · ").count();
    let shown_full = text.matches("(approved by ").count();
    assert!(shown_index > 0, "{index}");
    assert!(
        index.contains(&format!(
            "_{} older not listed → `cairn://p/prj/tenets?thread=topic`_\n",
            520 - shown_full - shown_index
        )),
        "{index}"
    );
    assert!(
        index.contains(&format!("- #{} · approved · ", 520 - shown_full)),
        "{index}"
    );

    let sections = rendered.sections;
    assert_eq!(
        sections.intent
            + sections.journal
            + sections.headlines
            + sections.tenets_awaiting
            + sections.tenets_full
            + sections.tenets_related
            + sections.tenets_index,
        text.len() as i64
    );
    assert!(sections.tenets_awaiting > 0 && sections.tenets_index > 0);
    assert_eq!(sections.tenets_related, 0);
}

#[test]
fn an_approved_tenet_renders_in_full_with_its_verdict() {
    let mut successor = tenet(4, TenetStatus::Approved, "Ship the lease change");
    successor.row.rationale = Some("Leases expire; tokens do not.".into());
    successor.row.comment = Some("Do it this week".into());
    successor.row.supersedes = vec![2];
    let rendered = render_tenets(vec![successor]);
    assert!(
        rendered.contains(
            "- **#4** (approved by anonymous device d-1, 2023-11-14) — Ship the lease change\n  rationale: Leases expire; tokens do not.\n  comment: Do it this week\n  supersedes #2\n"
        ),
        "{rendered}"
    );
}

#[test]
fn sections_render_in_order_with_the_pointer_after_the_index() {
    let rendered = render_tenets(vec![
        tenet(1, TenetStatus::Approved, "Keep leases"),
        tenet(2, TenetStatus::Declined, "Drop leases"),
        tenet(3, TenetStatus::Proposed, "Add a timeout"),
    ]);
    assert!(
        rendered.contains("- **#3** (proposed 2023-11-03) — Add a timeout\n"),
        "{rendered}"
    );
}

#[test]
fn declined_and_superseded_tenets_always_land_in_the_index_and_ended_records_never_render() {
    let rendered = render_tenets(vec![
        tenet(1, TenetStatus::Superseded, "Old rule"),
        tenet(2, TenetStatus::Declined, "Rejected idea"),
        tenet(3, TenetStatus::Withdrawn, "Withdrawn idea"),
        tenet(4, TenetStatus::Retired, "Finished report"),
    ]);
    assert!(!rendered.contains("Finished report"), "{rendered}");
    assert!(
        rendered.contains("- #2 · declined · Rejected idea\n"),
        "{rendered}"
    );
    assert!(!rendered.contains("Withdrawn idea"), "{rendered}");
}

#[test]
fn the_budget_fills_most_recent_first_and_overflow_moves_to_the_index() {
    let long = "word ".repeat(400);
    let tenets: Vec<TenetView> = (1..=12)
        .map(|number| {
            tenet(
                number,
                TenetStatus::Approved,
                &format!("Rule {number}. {long}"),
            )
        })
        .collect();
    let rendered = render_tenets(tenets);
    let full = &rendered
        [rendered.find("### Approved").unwrap()..rendered.find("### Tenet index").unwrap()];
    assert!(
        seed_tokens(full) <= TENET_FULL_BUDGET_TOKENS + 10,
        "{}",
        seed_tokens(full)
    );
}

#[test]
fn an_index_line_carries_the_first_sentence_capped_at_160_characters() {
    let capped = tenet_first_sentence(&"x".repeat(400), 160);
    assert_eq!(capped.chars().count(), 160);
}

#[test]
fn related_tenets_fill_the_budget_after_own_and_never_reach_the_index() {
    let own = with_recent_evidence(
        tenet(1, TenetStatus::Approved, "Keep leases"),
        1_768_435_200,
    );
    let mut related = tenet(10, TenetStatus::Approved, "Near rule");
    related.proposing_thread = "prj/other".into();
    related.row.proposing_thread_id = "t-other".into();
    let ranked = vec![
        RankedTenet {
            tenet: own.clone(),
            own: true,
        },
        RankedTenet {
            tenet: related,
            own: false,
        },
    ];
    let rendered = render_thread_record(
        &record(vec![own, tenet(2, TenetStatus::Declined, "Drop leases")]),
        &ranked,
    )
    .text;
    let index = rendered.find("### Tenet index\n").unwrap();
    assert!(
        rendered.contains(
            "- **#10** (prj/other, approved by anonymous device d-1, 2023-11-14) — Near rule\n"
        ),
        "{rendered}"
    );
    assert!(
        rendered.contains("  evidence: contradicts cairn://p/prj/5012 (0.82, 01-15)\n"),
        "{rendered}"
    );
    assert!(!rendered[index..].contains("#10"), "{rendered}");
}
