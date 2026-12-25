use cairn_core::internal::backends::BackendFailure;
use cairn_session::backends::claude::StderrWatch;

fn watch_over(lines: &str) -> Option<BackendFailure> {
    StderrWatch::spawn(Box::new(std::io::Cursor::new(lines.to_string()))).settle()
}

#[test]
fn settle_reports_a_diagnosis_the_process_printed_before_exiting() {
    // WHY: Without the join, EOF classification can outrun the stderr drain.
    assert_eq!(
        watch_over(
            "(node:1) ExperimentalWarning: stream/web\n\
                 No conversation found with session ID: 5c7fe52a-b0bd-4f3b-8bde-d7af9a2b2b93"
        ),
        Some(BackendFailure::SessionUnresolvable)
    );
}

#[test]
fn settle_reports_nothing_for_a_silent_or_ordinary_exit() {
    assert_eq!(watch_over("some unrelated warning\nand another"), None);
}

#[test]
fn the_drain_records_the_session_id_collision_as_in_use() {
    assert_eq!(
        watch_over("Error: Session ID 30fb0390-c508-4345-b87a-fd0f2f10f1b5 is already in use."),
        Some(BackendFailure::SessionIdInUse)
    );
}
