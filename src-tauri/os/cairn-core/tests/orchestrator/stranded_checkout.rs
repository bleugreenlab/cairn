use cairn_core::internal::orchestrator::stranded_checkout::because;
use cairn_core_base::merge_requests::checkout::LeftBehind;

#[test]
fn the_reason_names_the_files_and_what_to_do() {
    assert_eq!(
        because("main", &LeftBehind::Untracked(vec!["added.rs".into()])).unwrap(),
        "main now adds files where you have added.rs, which git does not track. Move it aside, then run `git checkout main`"
    );
    assert!(because("main", &LeftBehind::Unknown("boom".into()))
        .unwrap()
        .contains("could not tell"));
    assert_eq!(because("main", &LeftBehind::TrackedEdits), None);
}
