use cairn_common::identity::PrincipalRef;
use cairn_common::workspace_teardown::export::ExportError;
use cairn_common::workspace_teardown::{
    EscrowWarning, ExternalMcpEntry, FleetTeardownIssue, KeychainScope, LocalRemoval, PairedPhone,
    ProviderCliLogin, RemoteClientTarget, SharedResourceKept, TeardownMode, UntouchedRemoteStore,
};
use cairn_core::security::export_scrub::ExportScrub;
use serde::Serialize;
use serde_json::Value;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReceiptProjection {
    pub principal: PrincipalRef,
    pub method: cairn_common::identity::VerificationMethod,
    pub verified_at: i64,
    pub mode: TeardownMode,
    pub export_folder: Option<std::path::PathBuf>,
    pub revocations: Vec<ReceiptRevocation>,
    pub leftovers: Vec<ReceiptLeftover>,
    pub remote_executors: Vec<crate::teardown::RemoteExecutorTeardown>,
    pub fleet_issues: Vec<FleetTeardownIssue>,
    pub remote_clients_revoked: Vec<String>,
    pub revoked_not_in_preview: Vec<String>,
    pub remote_clients_left: Vec<RemoteClientTarget>,
    pub paired_phones: Vec<PairedPhone>,
    pub untouched_remote_stores: Vec<UntouchedRemoteStore>,
    pub escrow: Option<EscrowWarning>,
    pub external_mcp_entries: Vec<ExternalMcpEntry>,
    pub untouched_provider_clis: Vec<ProviderCliLogin>,
    pub planned_local_removals: Vec<LocalRemoval>,
    pub shared_kept: Vec<SharedResourceKept>,
    pub keychain_planned: Option<KeychainScope>,
    pub deletion_halted: bool,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReceiptRevocation {
    pub credential: cairn_common::identity::CredentialRef,
    pub revoked: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum LeftoverReason {
    TokensRemainValidAtProvider,
    ProviderLoginRemainsValid,
    ApiKeyRemainsValidAtProvider,
    AccessKeysRemainValidAtProvider,
    RemovePairingInCompanionApp,
    RemovePairedServerOnDevice,
    RemoveExternalMcpEntry,
    RevocationFailed,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReceiptLeftover {
    pub locator: String,
    pub reason: LeftoverReason,
}

pub fn render_receipt_markdown(
    scrubbed_json: &str,
    scrub: &ExportScrub,
) -> Result<String, ExportError> {
    let value: Value = serde_json::from_str(scrubbed_json).map_err(|_| ExportError::scrub())?;
    let mut out = String::from("# Cairn teardown receipt\n\n");
    render_markdown_value(&value, 0, &mut out);
    scrub.check_rendered(out)
}

fn render_markdown_value(value: &Value, depth: usize, out: &mut String) {
    let indent = "  ".repeat(depth);
    match value {
        Value::Object(fields) => {
            for (key, item) in fields {
                match item {
                    Value::Object(_) | Value::Array(_) => {
                        out.push_str(&format!("{indent}- **{key}**\n"));
                        render_markdown_value(item, depth + 1, out);
                    }
                    scalar => {
                        out.push_str(&format!("{indent}- **{key}**: {}\n", scalar_text(scalar)))
                    }
                }
            }
        }
        Value::Array(items) if items.is_empty() => out.push_str(&format!("{indent}- none\n")),
        Value::Array(items) => {
            for item in items {
                match item {
                    Value::Object(_) | Value::Array(_) => {
                        out.push_str(&format!("{indent}-\n"));
                        render_markdown_value(item, depth + 1, out);
                    }
                    scalar => out.push_str(&format!("{indent}- {}\n", scalar_text(scalar))),
                }
            }
        }
        scalar => out.push_str(&format!("{indent}- {}\n", scalar_text(scalar))),
    }
}

fn scalar_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.replace('\n', " "),
        Value::Null => "none".into(),
        other => other.to_string(),
    }
}

pub fn scrub_receipt(
    receipt: &ReceiptProjection,
    scrub: &ExportScrub,
) -> Result<String, ExportError> {
    let value = serde_json::to_value(receipt).map_err(|_| ExportError::scrub())?;
    scrub.checked_json(value)
}
