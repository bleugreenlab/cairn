use super::runner::render_blocked_questions;
use cairn_fleet::purpose::PurposeKey;
use cairn_fleet::purpose::{
    Confirmation, DebtPlacement, DebtRowState, ItemPhase, PurposeDebtRow, RetirementCause,
};

#[test]
fn blocked_questions_name_unplaced_and_reloaded_debts() {
    let fleet = cairn_fleet::Fleet::<()>::default();
    let unplaced = PurposeKey::main_cadence("p", "rust-tests", "linux");
    fleet.admit_purpose_for_test(&unplaced, &("queued".into(), "q".into()), 10);
    fleet.admit_purpose_for_test(&unplaced, &("newer".into(), "n".into()), 20);
    let reloaded = PurposeKey::main_cadence("p", "rust-tests", "macos");
    fleet.reload_purpose_debts_for_test(
        vec![PurposeDebtRow {
            key: reloaded.clone(),
            request: ("stranded".into(), "s".into()),
            state: DebtRowState::Live,
            phase: ItemPhase::Dispatched,
            placement: DebtPlacement {
                executor_id: "remote-mac".into(),
                generation: 4,
                dispatched_at_unix_ms: 5,
                awaiting_post_boot_account: false,
            },
            cause: None::<RetirementCause>,
            confirmation: None::<Confirmation>,
            retired_at_unix_ms: None,
        }],
        1_000,
    );

    let all = render_blocked_questions(&fleet.blocked_questions(None, 2_000), None);
    assert!(all.contains(&format!("### {unplaced}")), "{all}");
    assert!(
        all.contains("- Machine: never placed on a machine"),
        "{all}"
    );
    assert!(all.contains(&format!("### {reloaded}")), "{all}");
    assert!(all.contains("- Machine: on remote-mac"), "{all}");

    let one = render_blocked_questions(&fleet.blocked_questions(Some("remote-mac"), 2_000), None);
    assert!(!one.contains("never placed"), "{one}");
    assert_eq!(
        render_blocked_questions(&fleet.blocked_questions(Some("elsewhere"), 2_000), None),
        "",
        "a machine holding no debt renders nothing"
    );
}
