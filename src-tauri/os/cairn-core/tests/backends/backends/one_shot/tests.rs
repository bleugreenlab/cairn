use cairn_core::internal::backends::one_shot::*;
use cairn_core::internal::backends::CompletionRequest;
use std::path::PathBuf;

#[test]
fn a_cli_one_shot_gets_at_least_the_floor() {
    use std::time::Duration;
    let request = |secs| CompletionRequest {
        system: None,
        messages: Vec::new(),
        model: "m".into(),
        project_id: None,
        options: Default::default(),
        output_schema: None,
        timeout: Duration::from_secs(secs),
        requirements: Default::default(),
        segments: Vec::new(),
        segment_codec: None,
        segment_frame: None,
    };
    assert_eq!(one_shot_timeout(&request(90)), Duration::from_secs(90));
}

#[test]
fn a_scratch_directory_is_removed_when_dropped() {
    let guard = response_scratch_dir().unwrap();
    let path = PathBuf::from(guard.path());
    assert!(path.is_dir());
    drop(guard);
    assert!(!path.exists());
}
