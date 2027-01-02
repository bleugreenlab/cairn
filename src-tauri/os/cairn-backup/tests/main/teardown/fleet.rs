use cairn_backup::teardown::{
    attest_local_roots, validate_confirmed_remote_set, FleetTeardownIssue, FleetTeardownIssueKind,
    FleetTeardownReceipt, LocalExecutorStop, LocalExecutorTeardown, RemoteExecutorTarget,
};
use cairn_common::executor_protocol::{MachineRole, RemotePlatform};

use cairn_common::workspace_teardown::RemoteTeardownScope;

#[test]
fn local_root_attestation_requires_the_launch_marker_and_excludes_protected_trees() {
    use cairn_common::executor_paths::{
        write_build_root_marker, BuildRootDeclaration, ExecutorPaths,
    };

    let directory = tempfile::tempdir().unwrap();
    let home = directory.path().join("home");
    let build = directory.path().join("build");
    let weights = build.join("weights");
    std::fs::create_dir(&home).unwrap();
    std::fs::create_dir_all(&weights).unwrap();
    let paths = ExecutorPaths::new(&home).with_build_root(&build);
    let launch_home = home.canonicalize().unwrap();
    let declaration = BuildRootDeclaration {
        path: build.clone(),
        id: "launch-build".into(),
    };

    assert!(attest_local_roots(&paths, &launch_home, Some(&declaration), &[], &[]).is_err());
    write_build_root_marker(&build, &declaration.id).unwrap();
    let roots = attest_local_roots(&paths, &launch_home, Some(&declaration), &[], &[]).unwrap();
    assert_eq!(roots.executor_home, Some(launch_home.clone()));
    assert_eq!(roots.build_root, Some(build.canonicalize().unwrap()));
    assert!(attest_local_roots(
        &paths,
        &launch_home,
        Some(&declaration),
        std::slice::from_ref(&weights),
        &[],
    )
    .is_err());
    #[cfg(unix)]
    {
        let alias = directory.path().join("shared-weights");
        std::os::unix::fs::symlink(&weights, &alias).unwrap();
        assert!(
            attest_local_roots(&paths, &launch_home, Some(&declaration), &[alias], &[]).is_err()
        );
    }
}

#[test]
fn deletion_blocks_on_unproven_stop_not_on_unobserved_delivery() {
    let mut receipt = FleetTeardownReceipt {
        local: LocalExecutorTeardown {
            stop: LocalExecutorStop::Stopped,
            ..Default::default()
        },
        remotes: Vec::new(),
        issues: vec![FleetTeardownIssue {
            kind: FleetTeardownIssueKind::DeliveryUnobserved,
            executor_id: Some("remote".into()),
        }],
    };
    assert!(!receipt.has_deletion_blockers());
    for kind in [
        FleetTeardownIssueKind::LocalStopUnproven,
        FleetTeardownIssueKind::UnsafeLocalRoot,
        FleetTeardownIssueKind::ConfirmedRemoteSetMismatch,
        FleetTeardownIssueKind::ConfigurationFailed,
        FleetTeardownIssueKind::ExecutionStopFailed,
        FleetTeardownIssueKind::ResidentStopFailed,
        FleetTeardownIssueKind::LeaseReleaseFailed,
        FleetTeardownIssueKind::RevocationFailed,
        FleetTeardownIssueKind::ListenerStopFailed,
    ] {
        receipt.issues.push(FleetTeardownIssue {
            kind,
            executor_id: None,
        });
        assert!(receipt.has_deletion_blockers(), "{kind:?}");
        receipt.issues.pop();
    }
}

#[test]
fn confirmation_requires_the_exact_enrollment_set_not_the_online_set() {
    let targets = [
        RemoteExecutorTarget {
            executor_id: "a".into(),
            name: "A".into(),
            platform: RemotePlatform::DarwinArm64,
            role: MachineRole::default(),
            online: true,
        },
        RemoteExecutorTarget {
            executor_id: "b".into(),
            name: "B".into(),
            platform: RemotePlatform::WindowsX86_64,
            role: MachineRole::default(),
            online: false,
        },
    ];
    let scope = |ids: &[&str]| {
        RemoteTeardownScope::ConfirmedRemotes(ids.iter().map(|id| (*id).to_owned()).collect())
    };

    assert_eq!(
        validate_confirmed_remote_set(&scope(&["b", "a"]), &targets),
        Ok(())
    );
    for changed in [scope(&["a"]), scope(&["a", "b", "c"]), scope(&["a", "c"])] {
        assert_eq!(
            validate_confirmed_remote_set(&changed, &targets),
            Err(FleetTeardownIssueKind::ConfirmedRemoteSetMismatch)
        );
    }
    assert_eq!(
        validate_confirmed_remote_set(&RemoteTeardownScope::LocalOnly, &targets),
        Ok(())
    );
}
