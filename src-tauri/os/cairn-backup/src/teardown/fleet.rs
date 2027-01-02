use cairn_common::executor_protocol::{MachineRole, RemotePlatform};
use cairn_common::workspace_teardown::RemoteExecutorSummary;
pub use cairn_common::workspace_teardown::{FleetTeardownIssue, FleetTeardownIssueKind};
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

impl RemoteExecutorTarget {
    pub fn summary(&self) -> RemoteExecutorSummary {
        RemoteExecutorSummary {
            executor_id: self.executor_id.clone(),
            name: self.name.clone(),
            platform: serde_json::to_value(self.platform)
                .ok()
                .and_then(|value| value.as_str().map(str::to_owned))
                .unwrap_or_default(),
            role: self.role.as_str().to_owned(),
            online: self.online,
        }
    }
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
    pub left_on_host: cairn_fleet::management::LeftOnHost,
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
    orch: &cairn_core::internal::orchestrator::Orchestrator,
) -> Result<Vec<RemoteExecutorTarget>, FleetTeardownIssueKind> {
    let configured = cairn_config::settings::read_fleet_strict(&orch.config_dir)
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
