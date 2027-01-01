use cairn_core::runs::batches::sandbox_policy::testing::*;
use cairn_core::runs::batches::sandbox_policy::*;
use cairn_core_base::services::sandbox;

#[test]
fn resident_policy_serialization_carries_only_explicit_grants() {
    use cairn_core::authorization::fence::Crossing;
    let checkout = std::path::Path::new("/work/wt");
    let explicit = std::path::Path::new("/etc/hosts");
    let defaults = sandbox::default_writable_extra();
    for readonly in [false, true] {
        let mut policy = run_fence_policy(checkout, readonly, vec![]);
        let serialized = serde_json::to_value(resident_sandbox_policy(&policy)).unwrap();
        assert_eq!(serialized["writableExtra"], serde_json::json!([]));
        let wire: cairn_common::executor_protocol::ResidentSandboxPolicy =
            serde_json::from_value(serialized).unwrap();
        for default in &defaults {
            assert!(!wire
                .writable_extra
                .contains(&default.to_string_lossy().into_owned()));
        }
        apply_session_grants(&mut policy, &[Crossing::write_outside(explicit).descriptor]);
        let serialized = serde_json::to_value(resident_sandbox_policy(&policy)).unwrap();
        assert_eq!(
            serialized["writableExtra"],
            serde_json::json!([explicit.to_string_lossy()])
        );
        assert_eq!(serialized["worktreeWritable"], !readonly);
    }
}

#[test]
fn safe_jj_workspace_refresh_status_command_rejects_extra_shell_work() {
    assert!(!is_safe_jj_workspace_refresh_status_command(
        "jj workspace update-stale; touch outside && jj st"
    ));
    assert!(!is_safe_jj_workspace_refresh_status_command(
        "jj workspace update-stale && jj log"
    ));
}

#[test]
fn session_grants_reach_a_policy_only_as_a_bounded_grant() {
    use cairn_core::authorization::fence::Crossing;
    let read = std::path::Path::new("/outside/known_hosts");
    // WHY: Landlock grants only a path that exists.
    let write = std::path::Path::new("/etc/hosts");
    let granted = vec![
        Crossing::read_denied(read).descriptor,
        Crossing::write_outside(write).descriptor,
        Crossing::write_outside(std::path::Path::new("/home/dev/.cairn")).descriptor,
        "git status --short".to_string(),
    ];
    let checkout = std::path::Path::new("/work/wt");
    let baseline = sandbox::SandboxPolicy::for_run(checkout, &[], vec![]);
    let mut policy = baseline.clone();

    apply_session_grants(&mut policy, &granted);

    let mut expected = baseline.writable_extra;
    expected.push(write.to_path_buf());
    assert_eq!(policy.writable_extra, expected);
    assert_eq!(policy.readable_extra, vec![read.to_path_buf()]);
}

#[test]
fn safe_jj_workspace_refresh_status_carveout_grants_only_repo_pointer_target() {
    let dir = tempfile::tempdir().unwrap();
    let worktree = dir.path().join("ws");
    let jj_dir = worktree.join(".jj");
    let store_repo = dir.path().join("store").join(".jj").join("repo");
    std::fs::create_dir_all(&jj_dir).unwrap();
    std::fs::create_dir_all(&store_repo).unwrap();
    std::fs::write(jj_dir.join("repo"), "../../store/.jj/repo\n").unwrap();

    let mut policy = {
        let mut policy =
            sandbox::SandboxPolicy::for_run(std::path::Path::new("/"), &[], Vec::new());
        policy.worktree = worktree.clone();
        policy.writable_extra = vec![];
        policy.deny_read = vec![];
        policy.writable_regex = vec![];
        policy.worktree_writable = true;
        policy.socket_resolvable = vec![];
        policy.control_sockets = Vec::new();
        policy.readable_extra = vec![];
        policy.violation_tag = sandbox::ViolationTag::fresh();
        policy.reach = Default::default();
        policy.withheld_logins = sandbox::withheld_from_fenced_runs();
        policy
    };
    apply_safe_jj_workspace_refresh_status_carveout(
        &mut policy,
        &worktree,
        Some("jj workspace update-stale && jj st"),
    );

    assert_eq!(
        policy.writable_extra,
        vec![store_repo.canonicalize().unwrap()]
    );
}

#[test]
fn safe_jj_workspace_refresh_status_carveout_rejects_other_commands() {
    let dir = tempfile::tempdir().unwrap();
    let worktree = dir.path().join("ws");
    let jj_dir = worktree.join(".jj");
    let store_repo = dir.path().join("store").join(".jj").join("repo");
    std::fs::create_dir_all(&jj_dir).unwrap();
    std::fs::create_dir_all(&store_repo).unwrap();
    std::fs::write(jj_dir.join("repo"), "../../store/.jj/repo\n").unwrap();

    let mut policy = {
        let mut policy =
            sandbox::SandboxPolicy::for_run(std::path::Path::new("/"), &[], Vec::new());
        policy.worktree = worktree.clone();
        policy.writable_extra = vec![];
        policy.deny_read = vec![];
        policy.writable_regex = vec![];
        policy.worktree_writable = true;
        policy.socket_resolvable = vec![];
        policy.control_sockets = Vec::new();
        policy.readable_extra = vec![];
        policy.violation_tag = sandbox::ViolationTag::fresh();
        policy.reach = Default::default();
        policy.withheld_logins = sandbox::withheld_from_fenced_runs();
        policy
    };
    apply_safe_jj_workspace_refresh_status_carveout(
        &mut policy,
        &worktree,
        Some("jj workspace update-stale && jj st && touch outside"),
    );

    assert!(policy.writable_extra.is_empty());
}
