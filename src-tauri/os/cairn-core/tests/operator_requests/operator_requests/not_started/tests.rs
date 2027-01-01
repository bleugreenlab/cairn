use cairn_core::operator_requests::not_started::*;
use cairn_fleet::operator_adoptions::OperatorActStanding;

#[test]
fn the_notice_names_the_wait_the_acceptance_and_what_not_to_do() {
    let standing = OperatorActStanding::Waiting {
        since_ms: Some(0),
        wait: Some(
            "waiting to be placed since 1970-01-01T00:00:00Z (1200s); request r runs alone".into(),
        ),
    };
    let text = notice("cairn://requests/7", "local", &standing, 0, 1_200_000);
    assert!(text.starts_with("[Run request not started] cairn://requests/7 on local: no machine has taken it: it is waiting to be placed"), "{text}");
    assert!(text.contains("accepted it at 00:00Z"), "{text}");
    assert!(text.contains("do not file it again"), "{text}");

    let preparing = OperatorActStanding::Preparing {
        on: "local".into(),
        phase: cairn_common::executor_protocol::PreparationPhase::Waiting,
        detail: Some(
            "for other compiles here to end: the command sets its own build jobs, so it runs alone"
                .into(),
        ),
        since_ms: 0,
    };
    let text = notice("cairn://requests/7", "local", &preparing, 0, 60_000);
    assert!(
        text.contains("`local` is preparing it (waiting to start: for other compiles"),
        "{text}"
    );
    assert!(text.contains("the command has not started"), "{text}");
}
