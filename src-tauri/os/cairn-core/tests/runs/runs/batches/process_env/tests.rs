use super::*;

#[test]
fn a_placed_batch_carries_the_run_its_commands_act_with() {
    assert_eq!(
        placed_process_env(
            Some("run-7"),
            Some("cairn://p/cairn/t/thread"),
            None,
            Some("agent/cairn-3381-builder-0"),
            None
        ),
        [
            ("CAIRN_RUN_ID".into(), "run-7".into()),
            ("CAIRN_HOME_URI".into(), "cairn://p/cairn/t/thread".into()),
            (
                "CAIRN_WORKTREE_BRANCH".into(),
                "agent/cairn-3381-builder-0".into()
            )
        ]
    );
    assert_eq!(
        placed_process_env(
            Some("run-7"),
            Some("cairn://p/cairn/t/thread"),
            Some("main"),
            None,
            None
        ),
        [
            ("CAIRN_RUN_ID".into(), "run-7".into()),
            ("CAIRN_HOME_URI".into(), "cairn://p/cairn/t/thread".into()),
            ("CAIRN_WORKTREE_BRANCH".into(), "main".into())
        ]
    );
}
#[test]
fn an_unowned_batch_states_no_run_at_all() {
    assert!(placed_process_env(None, None, None, None, None).is_empty());
    assert!(placed_process_env(Some(""), None, None, None, None).is_empty());
}
#[test]
fn a_pinned_batch_hands_its_shells_its_name_or_platform_only() {
    use cairn_common::executor_protocol::ExecutorSelector;
    let pinned = |selector: ExecutorSelector| {
        placed_process_env(None, None, None, None, Some(&selector))
            .into_iter()
            .find(|(key, _)| key == "CAIRN_BATCH_EXECUTOR")
            .map(|(_, value)| value)
    };
    assert_eq!(
        pinned(ExecutorSelector {
            os: Some("linux".into()),
            required_toolchains: vec!["rust".into()],
            ..ExecutorSelector::default()
        })
        .as_deref(),
        Some(r#"{"os":"linux"}"#)
    );
    assert_eq!(
        pinned(ExecutorSelector {
            name: Some("fedora".into()),
            ..ExecutorSelector::default()
        })
        .as_deref(),
        Some(r#"{"name":"fedora"}"#)
    );
    assert_eq!(
        pinned(ExecutorSelector {
            required_toolchains: vec!["rust".into()],
            ..ExecutorSelector::default()
        }),
        None
    );
}
