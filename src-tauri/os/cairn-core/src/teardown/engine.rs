use std::path::{Path, PathBuf};

use cairn_common::identity::AppearanceSnapshot;
use cairn_common::workspace_teardown::{
    DeletedDataClass, EscrowWarning, ExportError, ExportReport, ExportSpec, ExternalMcpEntry,
    KeychainScope, LocalRemoval, PairedPhone, PhaseDetail, PhaseState, ProviderCliLogin,
    RemoteClientTarget, RemoteExecutorSummary, RemoteStoreKind, RemoteTeardownScope,
    SharedResourceKept, TeardownError, TeardownMode, TeardownOutcome, TeardownPhase,
    TeardownPlanPreview, TeardownProgressEvent, UntouchedRemoteStore,
};

use super::export::scrub::{
    render_receipt_markdown, scrub_receipt, ExportScrub, LeftoverReason, ReceiptLeftover,
    ReceiptProjection, ReceiptRevocation,
};
use super::fence::{FencePhase, TeardownFence, WrittenReceipt};
use super::keychain::WipePlan;
use super::{ExportProgress, FleetTeardownReceipt, LocalExecutorTeardown, QuiesceGuard};

pub trait TeardownProgressSink: Sync {
    fn emit(&self, event: TeardownProgressEvent);
}

#[derive(Default)]
pub struct ExternalRevocation {
    pub revocations: Vec<ReceiptRevocation>,
    pub leftovers: Vec<ReceiptLeftover>,
}

#[async_trait::async_trait]
pub trait WorkspaceTeardownHost: Sync {
    async fn existing_fence(&self) -> Option<TeardownFence>;

    async fn quiesce(&self) -> Result<QuiesceGuard, TeardownError>;

    async fn collect_scrub(&self, exporting: bool) -> Result<ExportScrub, TeardownError>;

    async fn export(
        &self,
        spec: &ExportSpec,
        teardown_roots: &[PathBuf],
        progress: &dyn ExportProgress,
    ) -> Result<ExportReport, ExportError>;

    async fn write_fence(&self, fence: &TeardownFence) -> Result<(), TeardownError>;

    async fn stop_ingress(&self);

    async fn revoke_remote_clients(&self) -> Result<Vec<String>, ()>;

    async fn seal_transport(&self);

    async fn revoke_external(&self, preview: &TeardownPlanPreview) -> ExternalRevocation;

    async fn fleet(&self, scope: &RemoteTeardownScope) -> FleetTeardownReceipt;

    async fn write_receipt(
        &self,
        export_folder: Option<&Path>,
        removals: &[PathBuf],
        json: &str,
        markdown: &str,
    ) -> Result<WrittenReceipt, TeardownError>;

    async fn wipe_keychain(&self, scope: &KeychainScope, receipt: &WrittenReceipt);

    async fn arm_helper(
        &self,
        preview: &TeardownPlanPreview,
        fence: &TeardownFence,
        receipt: &WrittenReceipt,
        local: &LocalExecutorTeardown,
    ) -> Result<(), TeardownError>;
}

struct Progress<'a>(&'a dyn TeardownProgressSink);

impl Progress<'_> {
    fn phase(&self, phase: TeardownPhase, state: PhaseState, detail: Option<PhaseDetail>) {
        log::info!(
            "workspace teardown: {} {}",
            phase.as_str(),
            match state {
                PhaseState::Started => "started",
                PhaseState::Completed => "completed",
                PhaseState::Failed => "failed",
                PhaseState::Skipped => "skipped",
            }
        );
        self.0.emit(TeardownProgressEvent {
            phase,
            state,
            detail,
        });
    }
}

struct ExportCounts<'a>(&'a Progress<'a>);

impl ExportProgress for ExportCounts<'_> {
    fn captured(&self, databases: u64) {
        self.0.phase(
            TeardownPhase::Export,
            PhaseState::Started,
            Some(PhaseDetail::ExportCaptured { databases }),
        );
    }
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub async fn run_teardown(
    host: &dyn WorkspaceTeardownHost,
    preview: TeardownPlanPreview,
    appearance: &AppearanceSnapshot,
    sink: &dyn TeardownProgressSink,
) -> Result<TeardownOutcome, TeardownError> {
    let progress = Progress(sink);
    if let Some(fence) = host.existing_fence().await {
        return resume(host, &preview, appearance, &progress, fence).await;
    }

    let guard = host.quiesce().await?;
    let scrub = host.collect_scrub(preview.export.is_some()).await?;
    let export_folder = match &preview.export {
        Some(spec) => {
            progress.phase(TeardownPhase::Export, PhaseState::Started, None);
            match host
                .export(spec, &preview.removal_paths(), &ExportCounts(&progress))
                .await
            {
                Ok(report) => {
                    progress.phase(TeardownPhase::Export, PhaseState::Completed, None);
                    Some(report.canonical_folder)
                }
                Err(error) => {
                    progress.phase(TeardownPhase::Export, PhaseState::Failed, None);
                    return Err(error.into());
                }
            }
        }
        None => {
            progress.phase(TeardownPhase::Export, PhaseState::Skipped, None);
            None
        }
    };

    let fence = TeardownFence::new(preview.act_digest, preview.mode, now_ms());
    host.write_fence(&fence).await?;
    guard.commit();

    let record = handoff(host, &preview, &progress).await;
    let receipt = write_receipt(
        host,
        &preview,
        appearance,
        &progress,
        &scrub,
        export_folder.as_deref(),
        &record,
    )
    .await?;
    settle_handoff(host, &preview, &progress, fence, &receipt, record).await
}

async fn settle_handoff(
    host: &dyn WorkspaceTeardownHost,
    preview: &TeardownPlanPreview,
    progress: &Progress<'_>,
    mut fence: TeardownFence,
    receipt: &WrittenReceipt,
    record: HandoffRecord,
) -> Result<TeardownOutcome, TeardownError> {
    if record.halted() {
        progress.phase(TeardownPhase::LocalTeardown, PhaseState::Skipped, None);
        return Ok(outcome(receipt, false, true, record.fleet.issues));
    }
    fence.receipt_dir = Some(receipt.dir.clone());
    fence.receipt_stem = Some(receipt.stem.clone());
    fence.executor_home = record.fleet.local.executor_home.clone();
    fence.build_root = record.fleet.local.build_root.clone();
    fence.phase = FencePhase::ReceiptWritten;
    host.write_fence(&fence).await?;
    finish(host, preview, progress, fence, receipt, &record.fleet).await
}

struct HandoffRecord {
    revoked: Result<Vec<String>, ()>,
    external: ExternalRevocation,
    fleet: FleetTeardownReceipt,
}

impl HandoffRecord {
    fn halted(&self) -> bool {
        self.revoked.is_err() || self.fleet.has_deletion_blockers()
    }
}

async fn handoff(
    host: &dyn WorkspaceTeardownHost,
    preview: &TeardownPlanPreview,
    progress: &Progress<'_>,
) -> HandoffRecord {
    progress.phase(TeardownPhase::StopIngress, PhaseState::Started, None);
    host.stop_ingress().await;
    let revoked = host.revoke_remote_clients().await;
    host.seal_transport().await;
    progress.phase(
        TeardownPhase::StopIngress,
        if revoked.is_ok() {
            PhaseState::Completed
        } else {
            PhaseState::Failed
        },
        revoked
            .as_ref()
            .ok()
            .map(|ids| PhaseDetail::ClientsRevoked {
                count: ids.len() as u64,
            }),
    );

    progress.phase(TeardownPhase::RevokeExternal, PhaseState::Started, None);
    let external = host.revoke_external(preview).await;
    progress.phase(
        TeardownPhase::RevokeExternal,
        PhaseState::Completed,
        Some(PhaseDetail::ExternalRevoked {
            revoked: external.revocations.iter().filter(|r| r.revoked).count() as u64,
            remaining: external.leftovers.len() as u64,
        }),
    );

    progress.phase(TeardownPhase::TeardownFleet, PhaseState::Started, None);
    let fleet = host.fleet(&preview.remote_scope).await;
    let delivered = fleet
        .remotes
        .iter()
        .filter(|remote| remote.status == super::RemoteExecutorTeardownStatus::Delivered)
        .count() as u64;
    let offline = fleet
        .remotes
        .iter()
        .filter(|remote| {
            remote.status == super::RemoteExecutorTeardownStatus::OfflineManualRequired
        })
        .count() as u64;
    progress.phase(
        TeardownPhase::TeardownFleet,
        if fleet.has_deletion_blockers() {
            PhaseState::Failed
        } else {
            PhaseState::Completed
        },
        Some(PhaseDetail::RemotesSettled { delivered, offline }),
    );
    HandoffRecord {
        revoked,
        external,
        fleet,
    }
}

async fn write_receipt(
    host: &dyn WorkspaceTeardownHost,
    preview: &TeardownPlanPreview,
    appearance: &AppearanceSnapshot,
    progress: &Progress<'_>,
    scrub: &ExportScrub,
    export_folder: Option<&Path>,
    record: &HandoffRecord,
) -> Result<WrittenReceipt, TeardownError> {
    progress.phase(TeardownPhase::WriteReceipt, PhaseState::Started, None);
    let projection = receipt_projection(preview, appearance, export_folder, record);
    let written = async {
        let json =
            scrub_receipt(&projection, scrub).map_err(|_| TeardownError::ReceiptWriteFailed)?;
        let markdown =
            render_receipt_markdown(&json, scrub).map_err(|_| TeardownError::ReceiptWriteFailed)?;
        host.write_receipt(export_folder, &preview.removal_paths(), &json, &markdown)
            .await
    }
    .await;
    progress.phase(
        TeardownPhase::WriteReceipt,
        if written.is_ok() {
            PhaseState::Completed
        } else {
            PhaseState::Failed
        },
        None,
    );
    written.map_err(|_| TeardownError::ReceiptWriteFailed)
}

fn receipt_projection(
    preview: &TeardownPlanPreview,
    appearance: &AppearanceSnapshot,
    export_folder: Option<&Path>,
    record: &HandoffRecord,
) -> ReceiptProjection {
    let verification = &appearance.evidence().verification;
    let revoked = record.revoked.as_ref().ok().cloned().unwrap_or_default();
    let listed: std::collections::BTreeSet<_> = preview
        .remote_clients
        .iter()
        .map(|client| client.enrollment_id.as_str())
        .collect();
    let remote_clients_left = if record.revoked.is_err() {
        preview.remote_clients.clone()
    } else {
        Vec::new()
    };
    let mut leftovers = record.external.leftovers.clone();
    leftovers.extend(preview.remote_clients.iter().map(|client| ReceiptLeftover {
        locator: client.display_name.clone(),
        reason: LeftoverReason::RemovePairedServerOnDevice,
    }));
    leftovers.extend(preview.paired_phones.iter().map(|phone| ReceiptLeftover {
        locator: phone.display_name.clone(),
        reason: LeftoverReason::RemovePairingInCompanionApp,
    }));
    leftovers.extend(
        preview
            .untouched_remote_stores
            .iter()
            .filter(|store| store.rotate_credentials)
            .map(|store| ReceiptLeftover {
                locator: store.locator.clone(),
                reason: LeftoverReason::AccessKeysRemainValidAtProvider,
            }),
    );
    leftovers.extend(
        preview
            .external_mcp_entries
            .iter()
            .map(|entry| ReceiptLeftover {
                locator: entry.removal_command.clone(),
                reason: LeftoverReason::RemoveExternalMcpEntry,
            }),
    );
    ReceiptProjection {
        principal: appearance.principal().clone(),
        method: verification.method(),
        verified_at: verification.verified_at(),
        mode: preview.mode,
        export_folder: export_folder.map(Path::to_path_buf),
        revocations: record.external.revocations.clone(),
        leftovers,
        remote_executors: record.fleet.remotes.clone(),
        fleet_issues: record.fleet.issues.clone(),
        revoked_not_in_preview: revoked
            .iter()
            .filter(|id| !listed.contains(id.as_str()))
            .cloned()
            .collect(),
        remote_clients_revoked: revoked,
        remote_clients_left,
        paired_phones: preview.paired_phones.clone(),
        untouched_remote_stores: preview.untouched_remote_stores.clone(),
        escrow: preview.escrow_warning.clone(),
        external_mcp_entries: preview.external_mcp_entries.clone(),
        untouched_provider_clis: preview
            .keychain_scope
            .as_ref()
            .map(|scope| scope.untouched_provider_clis.clone())
            .unwrap_or_else(|| ProviderCliLogin::ALL.to_vec()),
        planned_local_removals: preview.local_paths_to_remove.clone(),
        shared_kept: preview.shared_kept.clone(),
        keychain_planned: preview.keychain_scope.clone(),
        deletion_halted: record.halted(),
    }
}

async fn finish(
    host: &dyn WorkspaceTeardownHost,
    preview: &TeardownPlanPreview,
    progress: &Progress<'_>,
    mut fence: TeardownFence,
    receipt: &WrittenReceipt,
    fleet: &FleetTeardownReceipt,
) -> Result<TeardownOutcome, TeardownError> {
    progress.phase(TeardownPhase::LocalTeardown, PhaseState::Started, None);
    if fence.phase < FencePhase::KeychainWiped {
        if let Some(scope) = preview
            .keychain_scope
            .as_ref()
            .filter(|_| preview.canonical_home)
        {
            host.wipe_keychain(scope, receipt).await;
        }
        fence.phase = FencePhase::KeychainWiped;
        host.write_fence(&fence).await?;
    }
    let local = LocalExecutorTeardown {
        executor_home: fence.executor_home.clone(),
        build_root: fence.build_root.clone(),
        stop: fleet.local.stop,
    };
    let armed = host.arm_helper(preview, &fence, receipt, &local).await;
    progress.phase(
        TeardownPhase::LocalTeardown,
        if armed.is_ok() {
            PhaseState::Completed
        } else {
            PhaseState::Failed
        },
        None,
    );
    armed?;
    Ok(outcome(receipt, true, false, fleet.issues.clone()))
}

async fn resume(
    host: &dyn WorkspaceTeardownHost,
    preview: &TeardownPlanPreview,
    appearance: &AppearanceSnapshot,
    progress: &Progress<'_>,
    fence: TeardownFence,
) -> Result<TeardownOutcome, TeardownError> {
    if fence.phase >= FencePhase::ReceiptWritten {
        let receipt = fence.receipt().ok_or(TeardownError::ReceiptWriteFailed)?;
        let mut fleet = host.fleet(&RemoteTeardownScope::LocalOnly).await;
        if fleet.has_deletion_blockers() {
            return Ok(outcome(&receipt, false, true, fleet.issues));
        }
        fleet.local.executor_home = fleet.local.executor_home.or(fence.executor_home.clone());
        fleet.local.build_root = fleet.local.build_root.or(fence.build_root.clone());
        return finish(host, preview, progress, fence, &receipt, &fleet).await;
    }
    let scrub = host.collect_scrub(false).await?;
    let record = handoff(host, preview, progress).await;
    let receipt = write_receipt(host, preview, appearance, progress, &scrub, None, &record).await?;
    settle_handoff(host, preview, progress, fence, &receipt, record).await
}

fn outcome(
    receipt: &WrittenReceipt,
    helper_armed: bool,
    deletion_halted: bool,
    fleet_issues: Vec<super::FleetTeardownIssue>,
) -> TeardownOutcome {
    TeardownOutcome {
        receipt_path: receipt.json.clone(),
        helper_armed,
        deletion_halted,
        fleet_issues,
    }
}

pub struct PreviewInputs {
    pub mode: TeardownMode,
    pub export: Option<ExportSpec>,
    pub remote_executors: Vec<RemoteExecutorSummary>,
    pub remote_scope: RemoteTeardownScope,
    pub remote_clients: Vec<RemoteClientTarget>,
    pub paired_phones: Vec<PairedPhone>,
    pub untouched_remote_stores: Vec<UntouchedRemoteStore>,
    pub escrow_warning: Option<EscrowWarning>,
    pub external_mcp_entries: Vec<ExternalMcpEntry>,
    pub cairn_home: PathBuf,
    pub canonical_home: bool,
    pub env: String,
    pub bundle_id: String,
    pub user_home: PathBuf,
    pub executor_home: Option<PathBuf>,
    pub build_root: Option<PathBuf>,
    pub mac_key_blobs: Vec<PathBuf>,
    pub cli_link: Option<PathBuf>,
    pub app_bundle: Option<PathBuf>,
    pub keychain: Option<WipePlan>,
    pub wipe_keychain: bool,
}

const HOME_CLASSES: [DeletedDataClass; 7] = [
    DeletedDataClass::WorkspaceDatabase,
    DeletedDataClass::ThreadDatabases,
    DeletedDataClass::TranscriptsAndAttachments,
    DeletedDataClass::SecretStore,
    DeletedDataClass::ProviderAccounts,
    DeletedDataClass::McpSecrets,
    DeletedDataClass::RemoteGuiTlsIdentity,
];

pub fn app_data_dir(user_home: &Path, bundle_id: &str) -> PathBuf {
    user_home
        .join("Library")
        .join("Application Support")
        .join(bundle_id)
}

pub fn assemble_preview(inputs: PreviewInputs) -> Result<TeardownPlanPreview, TeardownError> {
    let PreviewInputs {
        mode,
        export,
        remote_executors,
        remote_scope,
        remote_clients,
        paired_phones,
        untouched_remote_stores,
        escrow_warning,
        external_mcp_entries,
        cairn_home,
        canonical_home,
        env,
        bundle_id,
        user_home,
        executor_home,
        build_root,
        mac_key_blobs,
        cli_link,
        app_bundle,
        keychain,
        wipe_keychain,
    } = inputs;
    let mut removals = vec![LocalRemoval {
        class: DeletedDataClass::WorkspaceDatabase,
        path: cairn_home.clone(),
    }];
    let mut push = |class, path: PathBuf| {
        if !removals
            .iter()
            .any(|removal| path.starts_with(&removal.path))
        {
            removals.push(LocalRemoval { class, path });
        }
    };
    if let Some(home) = executor_home {
        push(DeletedDataClass::LocalExecutorHome, home);
    }
    if let Some(root) = build_root {
        push(DeletedDataClass::BuildRoot, root);
    }
    let app_data = app_data_dir(&user_home, &bundle_id);
    let key_file = super::keychain::secret_store_key_file(&user_home, &env);
    let mut shared_kept = Vec::new();
    if canonical_home {
        push(DeletedDataClass::AppData, app_data);
        for folder in ["Caches", "Logs"] {
            push(
                DeletedDataClass::LogsAndCaches,
                user_home.join("Library").join(folder).join(&bundle_id),
            );
        }
        if let Some(link) = cli_link {
            push(DeletedDataClass::CliShims, link);
        }
        if mode == TeardownMode::FullUninstall {
            if let Some(bundle) = app_bundle {
                push(DeletedDataClass::AppBundle, bundle);
            }
        }
    } else {
        for blob in mac_key_blobs {
            push(DeletedDataClass::MacApprovalKey, blob);
        }
        shared_kept.push(SharedResourceKept {
            class: DeletedDataClass::KeychainItems,
            locator: format!("computer.cairn.*.{env}"),
        });
        shared_kept.push(SharedResourceKept {
            class: DeletedDataClass::AppData,
            locator: app_data.to_string_lossy().into_owned(),
        });
        shared_kept.push(SharedResourceKept {
            class: DeletedDataClass::SecretStore,
            locator: key_file.to_string_lossy().into_owned(),
        });
        if mode == TeardownMode::FullUninstall {
            shared_kept.push(SharedResourceKept {
                class: DeletedDataClass::AppBundle,
                locator: "Cairn.app".into(),
            });
        }
    }
    let keychain_scope = keychain
        .filter(|_| canonical_home && wipe_keychain)
        .map(|plan| KeychainScope {
            env: env.clone(),
            services: plan.services(),
            spared: plan.spared_cairn_services(),
            untouched_provider_clis: ProviderCliLogin::ALL.to_vec(),
        });

    for store in &untouched_remote_stores {
        if matches!(
            store.kind,
            RemoteStoreKind::BackupFolder | RemoteStoreKind::ExternalArchive
        ) {
            let kept = Path::new(&store.locator);
            if removals
                .iter()
                .any(|removal| kept.starts_with(&removal.path) || removal.path.starts_with(kept))
            {
                return Err(TeardownError::PlanUnavailable);
            }
        }
    }

    let mut classes: Vec<_> = HOME_CLASSES
        .into_iter()
        .chain(removals.iter().map(|removal| removal.class))
        .chain(
            keychain_scope
                .iter()
                .map(|_| DeletedDataClass::KeychainItems),
        )
        .collect();
    classes.sort();
    classes.dedup();

    Ok(TeardownPlanPreview {
        act_digest: [0; 32],
        mode,
        remote_scope,
        data_classes_deleted: classes,
        export,
        remote_executors,
        remote_clients,
        paired_phones,
        untouched_remote_stores,
        escrow_warning,
        local_paths_to_remove: removals,
        shared_kept,
        keychain_scope,
        external_mcp_entries,
        canonical_home,
    }
    .seal())
}

pub fn is_canonical_home(cairn_home: &Path, default_home: &Path) -> bool {
    let resolve = |path: &Path| path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    resolve(cairn_home) == resolve(default_home)
}

#[cfg(test)]
mod tests;
