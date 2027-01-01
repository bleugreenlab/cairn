use std::sync::atomic::{AtomicU64, Ordering};

use cairn_common::identity::PrincipalRef;
use cairn_common::security::registry::{ExportInventoryError, ExportMatchSeed, ExportMatcher};
use cairn_common::workspace_teardown::export::{ExportError, SecretLocator};
use cairn_common::workspace_teardown::{
    EscrowWarning, ExternalMcpEntry, FleetTeardownIssue, KeychainScope, LocalRemoval, PairedPhone,
    ProviderCliLogin, RemoteClientTarget, SharedResourceKept, TeardownMode, UntouchedRemoteStore,
};
use serde::Serialize;
use serde_json::{Map, Value};

#[derive(Default)]
#[doc(hidden)]
pub struct ExportScrubSeed {
    seed: ExportMatchSeed,
    lenient: bool,
}

impl ExportScrubSeed {
    pub(crate) fn lenient() -> Self {
        Self {
            seed: ExportMatchSeed::default(),
            lenient: true,
        }
    }

    pub(crate) fn add_credential(
        &mut self,
        locator: &SecretLocator,
        value: &[u8],
    ) -> Result<(), ExportError> {
        if self.lenient {
            return self.add_sensitive(value);
        }
        self.seed
            .add_credential(value)
            .map_err(|error| match error {
                ExportInventoryError::Unmatchable => ExportError::Scrub {
                    locator: Some(locator.clone()),
                },
                ExportInventoryError::Limit => ExportError::scrub(),
            })
    }

    #[doc(hidden)]
    pub fn add_sensitive(&mut self, value: &[u8]) -> Result<(), ExportError> {
        self.seed
            .add_sensitive(value)
            .map_err(|_| ExportError::scrub())
    }

    #[doc(hidden)]
    pub fn finish(self) -> Result<ExportScrub, ExportError> {
        Ok(ExportScrub {
            matcher: self.seed.finish().map_err(|_| ExportError::scrub())?,
            replacements: AtomicU64::new(0),
        })
    }
}

pub struct ExportScrub {
    matcher: ExportMatcher,
    replacements: AtomicU64,
}

impl ExportScrub {
    pub(crate) fn text(&self, value: String) -> String {
        let observed = self.matcher.observe(value);
        let count = observed
            .detections()
            .entries()
            .iter()
            .map(|entry| entry.count as u64)
            .sum();
        self.replacements.fetch_add(count, Ordering::Relaxed);
        observed.into_inner()
    }

    #[doc(hidden)]
    pub fn is_unchanged(&self, value: &str) -> bool {
        self.matcher
            .observe(value.to_owned())
            .detections()
            .is_empty()
    }

    pub(crate) fn replacements(&self) -> u64 {
        self.replacements.load(Ordering::Relaxed)
    }

    pub(crate) fn json(&self, value: Value) -> Value {
        match value {
            Value::String(text) => Value::String(self.text(text)),
            Value::Array(items) => {
                Value::Array(items.into_iter().map(|item| self.json(item)).collect())
            }
            Value::Object(fields) => {
                let mut clean = Map::new();
                for (key, item) in fields {
                    let base = self.text(key);
                    let mut key = base.clone();
                    let mut suffix = 2;
                    while clean.contains_key(&key) {
                        key = format!("{base} ({suffix})");
                        suffix += 1;
                    }
                    clean.insert(key, self.json(item));
                }
                Value::Object(clean)
            }
            other => other,
        }
    }

    pub(crate) fn checked_json(&self, value: Value) -> Result<String, ExportError> {
        let clean = self.json(value);
        let rendered = serde_json::to_string_pretty(&clean).map_err(|_| ExportError::scrub())?;
        self.check_rendered(rendered)
    }

    pub(crate) fn check_rendered(&self, rendered: String) -> Result<String, ExportError> {
        if self.is_unchanged(&rendered) {
            Ok(rendered)
        } else {
            Err(ExportError::scrub())
        }
    }
}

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

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub fn lenient_seed() -> ExportScrubSeed {
        ExportScrubSeed::lenient()
    }

    pub fn add_credential(
        seed: &mut ExportScrubSeed,
        locator: &SecretLocator,
        value: &[u8],
    ) -> Result<(), ExportError> {
        seed.add_credential(locator, value)
    }

    pub fn checked_json(scrub: &ExportScrub, value: Value) -> Result<String, ExportError> {
        scrub.checked_json(value)
    }
}
