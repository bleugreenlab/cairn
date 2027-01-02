use cairn_backup::teardown::fence::{FencePhase, TeardownFence, WrittenReceipt};
use cairn_backup::teardown::ExportProgress;
use cairn_common::workspace_teardown::{
    DeletedDataClass, ExportError, ExportReport, ExportSpec, KeychainScope, PhaseState,
    RemoteClientTarget, RemoteStoreKind, RemoteTeardownScope, TeardownError, TeardownMode,
    TeardownPhase, TeardownPlanPreview, TeardownProgressEvent, UntouchedRemoteStore,
};
use cairn_core::security::export_scrub::ExportScrub;
use cairn_core_base::quiesce::QuiesceGuard;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, PrincipalRef,
    VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
};

use cairn_backup::teardown::engine::*;
use cairn_backup::teardown::{
    FleetTeardownIssue, FleetTeardownIssueKind, FleetTeardownReceipt, LocalExecutorStop,
    LocalExecutorTeardown,
};
use cairn_core::security::export_scrub::ExportScrubSeed;
use cairn_core_base::keychain_items::{ItemId, WipePlan};
use cairn_core_base::quiesce::QuiesceGate;

#[derive(Default)]
struct Script {
    persisted: Mutex<Option<TeardownFence>>,
    fence: Option<TeardownFence>,
    export_fails: bool,
    revoke_fails: bool,
    fleet_blocks: bool,
    receipt_fails: bool,
}

struct RecordingHost {
    calls: Mutex<Vec<&'static str>>,
    gate: Arc<QuiesceGate>,
    fences: Mutex<Vec<TeardownFence>>,
    receipts: Mutex<Vec<String>>,
    script: Script,
}

impl RecordingHost {
    fn new(script: Script) -> Self {
        Self {
            calls: Mutex::default(),
            gate: Arc::default(),
            fences: Mutex::default(),
            receipts: Mutex::default(),
            script,
        }
    }

    fn record(&self, call: &'static str) {
        self.calls.lock().unwrap().push(call);
    }

    fn calls(&self) -> Vec<&'static str> {
        self.calls.lock().unwrap().clone()
    }
}

fn receipt() -> WrittenReceipt {
    WrittenReceipt {
        dir: "/receipts".into(),
        stem: "cairn-uninstall-receipt".into(),
        json: "/receipts/cairn-uninstall-receipt.json".into(),
    }
}

#[async_trait::async_trait]
impl WorkspaceTeardownHost for RecordingHost {
    async fn existing_fence(&self) -> Option<TeardownFence> {
        self.record("existing_fence");
        self.script
            .fence
            .clone()
            .or_else(|| self.script.persisted.lock().unwrap().clone())
    }

    async fn quiesce(&self) -> Result<QuiesceGuard, TeardownError> {
        self.record("quiesce");
        self.gate.close().ok_or(TeardownError::AlreadyRunning)
    }

    async fn collect_scrub(&self, _exporting: bool) -> Result<ExportScrub, TeardownError> {
        self.record("collect_scrub");
        let mut seed = ExportScrubSeed::default();
        seed.add_sensitive(b"fixture-live-credential-0001").unwrap();
        Ok(seed.finish().unwrap())
    }

    async fn export(
        &self,
        spec: &ExportSpec,
        _teardown_roots: &[PathBuf],
        progress: &dyn ExportProgress,
    ) -> Result<ExportReport, ExportError> {
        self.record("export");
        progress.captured(1);
        if self.script.export_fails {
            return Err(ExportError::Capture);
        }
        Ok(ExportReport {
            canonical_folder: spec.destination.clone(),
            sqlite_paths: Vec::new(),
            manifest_json: spec.destination.join("manifest.json"),
            manifest_markdown: None,
            counts: Default::default(),
            redaction_notes: Vec::new(),
            omission_notes: Vec::new(),
            s3_pointers: Vec::new(),
        })
    }

    async fn write_fence(&self, fence: &TeardownFence) -> Result<(), TeardownError> {
        self.record("write_fence");
        self.fences.lock().unwrap().push(fence.clone());
        *self.script.persisted.lock().unwrap() = Some(fence.clone());
        Ok(())
    }

    async fn stop_ingress(&self) {
        self.record("stop_ingress");
    }

    async fn revoke_remote_clients(&self) -> Result<Vec<String>, ()> {
        self.record("revoke_remote_clients");
        if self.script.revoke_fails {
            Err(())
        } else {
            Ok(vec!["rc_listed".into(), "rc_extra".into()])
        }
    }

    async fn seal_transport(&self) {
        self.record("seal_transport");
    }

    async fn revoke_external(&self, _preview: &TeardownPlanPreview) -> ExternalRevocation {
        self.record("revoke_external");
        ExternalRevocation::default()
    }

    async fn fleet(&self, _scope: &RemoteTeardownScope) -> FleetTeardownReceipt {
        self.record("fleet");
        FleetTeardownReceipt {
            local: LocalExecutorTeardown {
                executor_home: Some("/exec".into()),
                build_root: None,
                stop: LocalExecutorStop::Stopped,
            },
            remotes: Vec::new(),
            issues: if self.script.fleet_blocks {
                vec![FleetTeardownIssue {
                    kind: FleetTeardownIssueKind::LocalStopUnproven,
                    executor_id: None,
                }]
            } else {
                Vec::new()
            },
        }
    }

    async fn write_receipt(
        &self,
        _export_folder: Option<&Path>,
        _removals: &[PathBuf],
        json: &str,
        _markdown: &str,
    ) -> Result<WrittenReceipt, TeardownError> {
        self.record("write_receipt");
        if self.script.receipt_fails {
            return Err(TeardownError::ReceiptWriteFailed);
        }
        self.receipts.lock().unwrap().push(json.to_owned());
        Ok(receipt())
    }

    async fn wipe_keychain(&self, _scope: &KeychainScope, _receipt: &WrittenReceipt) {
        self.record("wipe_keychain");
    }

    async fn arm_helper(
        &self,
        _preview: &TeardownPlanPreview,
        _fence: &TeardownFence,
        _receipt: &WrittenReceipt,
        _local: &LocalExecutorTeardown,
    ) -> Result<(), TeardownError> {
        self.record("arm_helper");
        Ok(())
    }
}

#[derive(Default)]
struct Sink(Mutex<Vec<TeardownProgressEvent>>);

impl TeardownProgressSink for Sink {
    fn emit(&self, event: TeardownProgressEvent) {
        self.0.lock().unwrap().push(event);
    }
}

fn appearance() -> AppearanceSnapshot {
    let verification = VerificationRecord::new(
        VerificationMethod::NodeSession,
        VerificationStatus::Verified,
        None,
        None,
        Some("session-1".into()),
        None,
        VerificationStrength::new("session-bound").unwrap(),
        7,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::ResourcePatch,
        Address::Resource {
            node: "cairn://p/teardown-fixture/1/1/builder".into(),
        },
        verification,
        7,
        None,
    )
    .unwrap();
    AppearanceSnapshot::new(
        PrincipalRef::Machine {
            device_id: "this-mac".into(),
        },
        evidence,
        Vec::new(),
        None,
    )
    .unwrap()
}

fn inputs(canonical_home: bool, mode: TeardownMode) -> PreviewInputs {
    PreviewInputs {
        mode,
        export: None,
        remote_executors: Vec::new(),
        remote_scope: RemoteTeardownScope::LocalOnly,
        remote_clients: vec![RemoteClientTarget {
            enrollment_id: "rc_listed".into(),
            display_name: "Laptop".into(),
        }],
        paired_phones: Vec::new(),
        untouched_remote_stores: Vec::new(),
        escrow_warning: None,
        external_mcp_entries: Vec::new(),
        cairn_home: "/Users/op/.cairn".into(),
        canonical_home,
        env: "prod".into(),
        bundle_id: "com.cairn.desktop".into(),
        user_home: "/Users/op".into(),
        executor_home: Some("/Users/op/.cairn-exec".into()),
        build_root: Some("/Users/op/.cairn/build".into()),
        mac_key_blobs: vec![
            "/Users/op/Library/Application Support/com.cairn.desktop/mac-key/mk_1.json".into(),
        ],
        cli_link: Some("/Users/op/.local/bin/cairn".into()),
        app_bundle: Some("/Applications/Cairn.app".into()),
        keychain: Some(WipePlan {
            delete: vec![ItemId {
                service: "computer.cairn.mcp.prod".into(),
                account: "k".into(),
            }],
            kept: vec![ItemId {
                service: "computer.cairn.mcp.dev".into(),
                account: "k".into(),
            }],
        }),
        wipe_keychain: true,
    }
}

fn preview() -> TeardownPlanPreview {
    assemble_preview(inputs(true, TeardownMode::FullUninstall)).unwrap()
}

const HANDOFF: [&str; 9] = [
    "write_fence",
    "stop_ingress",
    "revoke_remote_clients",
    "seal_transport",
    "revoke_external",
    "fleet",
    "write_receipt",
    "write_fence",
    "wipe_keychain",
];

#[tokio::test]
async fn a_teardown_runs_every_step_in_order_and_arms_the_helper_last() {
    let host = RecordingHost::new(Script::default());
    let sink = Sink::default();
    let outcome = run_teardown(&host, preview(), &appearance(), &sink)
        .await
        .unwrap();
    let mut expected = vec!["existing_fence", "quiesce", "collect_scrub"];
    expected.extend(HANDOFF);
    expected.extend(["write_fence", "arm_helper"]);
    assert_eq!(host.calls(), expected);
    assert!(outcome.helper_armed && !outcome.deletion_halted);
    assert!(host.gate.is_sealed());
    let phases: Vec<_> = host
        .fences
        .lock()
        .unwrap()
        .iter()
        .map(|f| f.phase)
        .collect();
    assert_eq!(
        phases,
        [
            FencePhase::Fenced,
            FencePhase::ReceiptWritten,
            FencePhase::KeychainWiped
        ]
    );
    let receipt: serde_json::Value =
        serde_json::from_str(&host.receipts.lock().unwrap()[0]).unwrap();
    assert_eq!(
        receipt["revokedNotInPreview"],
        serde_json::json!(["rc_extra"])
    );
    assert!(receipt["principal"].to_string().contains("this-mac"));
    assert_eq!(
        receipt["method"],
        serde_json::to_value(VerificationMethod::NodeSession).unwrap()
    );
    assert_eq!(receipt["verifiedAt"], 7);
    assert!(sink
        .0
        .lock()
        .unwrap()
        .iter()
        .any(|event| event.phase == TeardownPhase::LocalTeardown
            && event.state == PhaseState::Completed));
}

#[tokio::test]
async fn a_failed_export_reopens_admission_and_leaves_no_fence() {
    let host = RecordingHost::new(Script {
        export_fails: true,
        ..Default::default()
    });
    let mut preview = preview();
    preview.export = Some(ExportSpec {
        destination: "/exports/Cairn Export".into(),
        sqlite: true,
        json_markdown: false,
    });
    let preview = preview.seal();
    let error = run_teardown(&host, preview, &appearance(), &Sink::default())
        .await
        .unwrap_err();
    assert_eq!(
        error,
        TeardownError::ExportFailed {
            kind: ExportError::Capture
        }
    );
    assert_eq!(
        host.calls(),
        ["existing_fence", "quiesce", "collect_scrub", "export"]
    );
    assert!(!host.gate.is_closed());
    assert!(host.gate.admit().is_some());
    assert!(host.fences.lock().unwrap().is_empty());
}

#[tokio::test]
async fn deletion_blockers_or_a_failed_revocation_halt_after_the_receipt() {
    for script in [
        Script {
            fleet_blocks: true,
            ..Default::default()
        },
        Script {
            revoke_fails: true,
            ..Default::default()
        },
    ] {
        let host = RecordingHost::new(script);
        let outcome = run_teardown(&host, preview(), &appearance(), &Sink::default())
            .await
            .unwrap();
        assert!(!outcome.helper_armed && outcome.deletion_halted);
        let calls = host.calls();
        assert!(calls.contains(&"write_receipt"));
        assert!(!calls.contains(&"wipe_keychain") && !calls.contains(&"arm_helper"));
        assert!(host.gate.is_sealed());
        let receipt: serde_json::Value =
            serde_json::from_str(&host.receipts.lock().unwrap()[0]).unwrap();
        assert_eq!(receipt["deletionHalted"], true);
    }
}

#[tokio::test]
async fn a_retry_after_a_halt_reruns_the_handoff_and_halts_again() {
    for script in [
        Script {
            fleet_blocks: true,
            ..Default::default()
        },
        Script {
            revoke_fails: true,
            ..Default::default()
        },
    ] {
        let host = RecordingHost::new(script);
        for attempt in 0..2 {
            let outcome = run_teardown(&host, preview(), &appearance(), &Sink::default())
                .await
                .unwrap();
            assert!(
                outcome.deletion_halted && !outcome.helper_armed,
                "{attempt}"
            );
        }
        let calls = host.calls();
        assert_eq!(calls.iter().filter(|call| **call == "fleet").count(), 2);
        assert_eq!(
            calls
                .iter()
                .filter(|call| **call == "revoke_remote_clients")
                .count(),
            2
        );
        assert!(!calls.contains(&"wipe_keychain") && !calls.contains(&"arm_helper"));
        assert!(host
            .fences
            .lock()
            .unwrap()
            .iter()
            .all(|fence| fence.phase == FencePhase::Fenced));
    }
}

#[tokio::test]
async fn a_failed_receipt_write_stays_fenced_and_hands_nothing_off() {
    let host = RecordingHost::new(Script {
        receipt_fails: true,
        ..Default::default()
    });
    let error = run_teardown(&host, preview(), &appearance(), &Sink::default())
        .await
        .unwrap_err();
    assert_eq!(error, TeardownError::ReceiptWriteFailed);
    let calls = host.calls();
    assert!(!calls.contains(&"wipe_keychain") && !calls.contains(&"arm_helper"));
    assert_eq!(host.fences.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_restart_after_the_keychain_wipe_arms_without_opening_secrets() {
    let mut fence = TeardownFence::new([1; 32], TeardownMode::FullUninstall, 1);
    fence.phase = FencePhase::KeychainWiped;
    fence.receipt_dir = Some("/receipts".into());
    fence.receipt_stem = Some("cairn-uninstall-receipt".into());
    let host = RecordingHost::new(Script {
        fence: Some(fence),
        ..Default::default()
    });
    let outcome = run_teardown(&host, preview(), &appearance(), &Sink::default())
        .await
        .unwrap();
    assert_eq!(host.calls(), ["existing_fence", "fleet", "arm_helper"]);
    assert!(outcome.helper_armed);
    assert_eq!(outcome.receipt_path, receipt().json);
}

#[test]
fn a_non_canonical_home_spares_shared_resources() {
    let canonical = assemble_preview(inputs(true, TeardownMode::FullUninstall)).unwrap();
    let classes = |preview: &TeardownPlanPreview| {
        preview
            .local_paths_to_remove
            .iter()
            .map(|removal| removal.class)
            .collect::<Vec<_>>()
    };
    for class in [
        DeletedDataClass::AppData,
        DeletedDataClass::LogsAndCaches,
        DeletedDataClass::CliShims,
        DeletedDataClass::AppBundle,
        DeletedDataClass::LocalExecutorHome,
    ] {
        assert!(classes(&canonical).contains(&class), "{class:?}");
    }
    assert!(!classes(&canonical).contains(&DeletedDataClass::BuildRoot));
    assert!(canonical
        .data_classes_deleted
        .contains(&DeletedDataClass::RemoteGuiTlsIdentity));
    assert_eq!(
        canonical.keychain_scope.as_ref().unwrap().services,
        ["computer.cairn.mcp.prod"]
    );
    assert!(canonical.shared_kept.is_empty());

    let spared = assemble_preview(PreviewInputs {
        cairn_home: "/Users/op/.cairn-dev-slug".into(),
        ..inputs(false, TeardownMode::FullUninstall)
    })
    .unwrap();
    for class in [
        DeletedDataClass::AppData,
        DeletedDataClass::LogsAndCaches,
        DeletedDataClass::CliShims,
        DeletedDataClass::AppBundle,
    ] {
        assert!(!classes(&spared).contains(&class), "{class:?}");
    }
    assert!(classes(&spared).contains(&DeletedDataClass::MacApprovalKey));
    assert!(spared.keychain_scope.is_none());
    let kept: Vec<_> = spared.shared_kept.iter().map(|kept| kept.class).collect();
    assert_eq!(
        kept,
        [
            DeletedDataClass::KeychainItems,
            DeletedDataClass::AppData,
            DeletedDataClass::SecretStore,
            DeletedDataClass::AppBundle
        ]
    );
    let reset = assemble_preview(inputs(true, TeardownMode::ResetToBlankSlate)).unwrap();
    assert!(!classes(&reset).contains(&DeletedDataClass::AppBundle));
}

#[test]
fn an_untouched_backup_folder_inside_a_removal_root_refuses_the_plan() {
    let mut planned = inputs(true, TeardownMode::ResetToBlankSlate);
    planned.untouched_remote_stores = vec![UntouchedRemoteStore {
        kind: RemoteStoreKind::BackupFolder,
        locator: "/Users/op/.cairn/backups".into(),
        rotate_credentials: false,
    }];
    assert_eq!(
        assemble_preview(planned).unwrap_err(),
        TeardownError::PlanUnavailable
    );
}
