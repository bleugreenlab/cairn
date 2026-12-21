use cairn_common::executor_protocol::{MachineRole, RemotePlatform};
pub use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteExecutorTarget {
    pub executor_id: String,
    pub name: String,
    pub platform: RemotePlatform,
    pub role: MachineRole,
    pub online: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LocalExecutorStop {
    #[default]
    NotAttempted,
    Stopped,
    Unproven,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalExecutorTeardown {
    pub executor_home: Option<std::path::PathBuf>,
    pub build_root: Option<std::path::PathBuf>,
    pub stop: LocalExecutorStop,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RemoteExecutorTeardownStatus {
    Delivered,
    OfflineManualRequired,
    RevocationFailed,
    LeftEnrolled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteExecutorTeardown {
    pub target: RemoteExecutorTarget,
    pub status: RemoteExecutorTeardownStatus,
    pub left_on_host: crate::fleet::management::LeftOnHost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum FleetTeardownIssueKind {
    ConfirmedRemoteSetMismatch,
    RemoteEnrollmentInProgress,
    ConfigurationFailed,
    UnsafeLocalRoot,
    LocalStopUnproven,
    ExecutionStopFailed,
    ResidentStopFailed,
    LeaseReleaseFailed,
    RevocationFailed,
    ListenerStopFailed,
    DeliveryUnobserved,
}

impl FleetTeardownIssueKind {
    pub const fn blocks_deletion(&self) -> bool {
        match self {
            Self::ConfirmedRemoteSetMismatch
            | Self::RemoteEnrollmentInProgress
            | Self::ConfigurationFailed
            | Self::UnsafeLocalRoot
            | Self::LocalStopUnproven
            | Self::ExecutionStopFailed
            | Self::ResidentStopFailed
            | Self::LeaseReleaseFailed
            | Self::RevocationFailed
            | Self::ListenerStopFailed => true,
            Self::DeliveryUnobserved => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FleetTeardownIssue {
    pub kind: FleetTeardownIssueKind,
    pub executor_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FleetTeardownReceipt {
    pub local: LocalExecutorTeardown,
    pub remotes: Vec<RemoteExecutorTeardown>,
    pub issues: Vec<FleetTeardownIssue>,
}

impl FleetTeardownReceipt {
    pub fn has_deletion_blockers(&self) -> bool {
        self.issues.iter().any(|issue| issue.kind.blocks_deletion())
    }
}

#[derive(Default)]
pub struct FleetTeardownStopReport {
    pub local: LocalExecutorTeardown,
    pub issues: Vec<FleetTeardownIssue>,
}

#[async_trait::async_trait]
pub trait FleetTeardownHost: Sync {
    async fn validate_and_fence(
        &self,
        scope: &cairn_common::workspace_teardown::RemoteTeardownScope,
    ) -> Result<Vec<RemoteExecutorTarget>, FleetTeardownIssueKind>;

    async fn stop_fenced_owners(&self) -> FleetTeardownStopReport;

    async fn settle_remote_enrollments(
        &self,
        reconnect_window: std::time::Duration,
    ) -> (Vec<RemoteExecutorTeardown>, Vec<FleetTeardownIssue>);

    fn left_enrolled(&self) -> Vec<RemoteExecutorTeardown>;
}

pub async fn teardown_fleet_executors(
    host: &dyn FleetTeardownHost,
    opts: cairn_common::workspace_teardown::FleetTeardownOptions,
) -> FleetTeardownReceipt {
    use cairn_common::workspace_teardown::RemoteTeardownScope;

    if let Err(kind) = host.validate_and_fence(&opts.remote_scope).await {
        return FleetTeardownReceipt {
            local: LocalExecutorTeardown::default(),
            remotes: Vec::new(),
            issues: vec![FleetTeardownIssue {
                kind,
                executor_id: None,
            }],
        };
    }

    let FleetTeardownStopReport { local, mut issues } = host.stop_fenced_owners().await;
    let remotes = match &opts.remote_scope {
        RemoteTeardownScope::LocalOnly => host.left_enrolled(),
        RemoteTeardownScope::ConfirmedRemotes(_) => {
            let (remotes, remote_issues) = host
                .settle_remote_enrollments(opts.bounded_reconnect_window())
                .await;
            issues.extend(remote_issues);
            remotes
        }
    };
    if local.stop != LocalExecutorStop::Stopped
        && !issues
            .iter()
            .any(|issue| issue.kind == FleetTeardownIssueKind::LocalStopUnproven)
    {
        issues.push(FleetTeardownIssue {
            kind: FleetTeardownIssueKind::LocalStopUnproven,
            executor_id: None,
        });
    }
    FleetTeardownReceipt {
        local,
        remotes,
        issues,
    }
}

pub fn validate_confirmed_remote_set(
    scope: &cairn_common::workspace_teardown::RemoteTeardownScope,
    targets: &[RemoteExecutorTarget],
) -> Result<(), FleetTeardownIssueKind> {
    use cairn_common::workspace_teardown::RemoteTeardownScope;

    match scope {
        RemoteTeardownScope::LocalOnly => Ok(()),
        RemoteTeardownScope::ConfirmedRemotes(confirmed) => {
            let enrolled: std::collections::BTreeSet<_> =
                targets.iter().map(|target| &target.executor_id).collect();
            if enrolled.len() == targets.len() && confirmed.iter().eq(enrolled) {
                Ok(())
            } else {
                Err(FleetTeardownIssueKind::ConfirmedRemoteSetMismatch)
            }
        }
    }
}

pub async fn list_enrolled_remote_executors(
    orch: &crate::orchestrator::Orchestrator,
) -> Result<Vec<RemoteExecutorTarget>, FleetTeardownIssueKind> {
    let configured = crate::config::settings::read_fleet_strict(&orch.config_dir)
        .map_err(|_| FleetTeardownIssueKind::ConfigurationFailed)?;
    let runner = orch.anon_device_manager.device_id();
    let enrolled = cairn_core_base::account::executor_enrollment::enrolled_remote_identities(
        &orch.db.local,
        &runner,
    )
    .await
    .map_err(|_| FleetTeardownIssueKind::ConfigurationFailed)?;
    let mut targets = Vec::with_capacity(enrolled.len());
    for (id, device_id) in enrolled {
        let config = configured
            .remote_executors
            .values()
            .find(|config| config.executor_id == id && config.device_id == device_id)
            .ok_or(FleetTeardownIssueKind::ConfigurationFailed)?;
        targets.push(RemoteExecutorTarget {
            name: config.display_name.clone(),
            platform: config.platform,
            role: configured.machine_role(&id),
            online: orch.fleet.managed_generation(&id, &device_id).is_some(),
            executor_id: id,
        });
    }
    targets.sort_unstable_by(|a, b| (&a.name, &a.executor_id).cmp(&(&b.name, &b.executor_id)));
    Ok(targets)
}

pub fn attest_local_roots(
    paths: &cairn_common::executor_paths::ExecutorPaths,
    canonical_launch_home: &std::path::Path,
    build_declaration: Option<&cairn_common::executor_paths::BuildRootDeclaration>,
    protected_trees: &[std::path::PathBuf],
    protected_ancestors: &[std::path::PathBuf],
) -> Result<LocalExecutorTeardown, FleetTeardownIssueKind> {
    use cairn_common::executor_paths::{read_build_root_marker, BUILD_ROOT_MARKER};
    use FleetTeardownIssueKind::UnsafeLocalRoot;

    let canonical = |path: &std::path::Path| {
        if !path.is_absolute() {
            return Err(UnsafeLocalRoot);
        }
        path.canonicalize().map_err(|_| UnsafeLocalRoot)
    };
    let home = canonical(paths.home())?;
    if home != canonical_launch_home || home.parent().is_none() || !home.is_dir() {
        return Err(UnsafeLocalRoot);
    }
    let build_root = canonical(paths.build_root())?;
    if build_root != home {
        let declaration = build_declaration.ok_or(UnsafeLocalRoot)?;
        if declaration.path != paths.build_root()
            || declaration.id.trim().is_empty()
            || !build_root.is_dir()
            || build_root.parent().is_none()
            || home.starts_with(&build_root)
            || !build_root
                .join(BUILD_ROOT_MARKER)
                .symlink_metadata()
                .is_ok_and(|metadata| metadata.file_type().is_file())
            || !read_build_root_marker(&build_root).is_ok_and(|marker| marker == declaration.id)
        {
            return Err(UnsafeLocalRoot);
        }
    }

    for root in [&home, &build_root] {
        for protected in protected_trees {
            let protected = canonical(protected)?;
            if root.starts_with(&protected) || protected.starts_with(root) {
                return Err(UnsafeLocalRoot);
            }
        }
        for protected in protected_ancestors {
            if canonical(protected)?.starts_with(root) {
                return Err(UnsafeLocalRoot);
            }
        }
    }

    Ok(LocalExecutorTeardown {
        build_root: (!build_root.starts_with(&home)).then_some(build_root),
        executor_home: Some(home),
        stop: LocalExecutorStop::NotAttempted,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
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
                attest_local_roots(&paths, &launch_home, Some(&declaration), &[alias], &[])
                    .is_err()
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
}
