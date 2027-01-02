use std::collections::HashMap;
use std::path::PathBuf;

use cairn_common::installation_move::{ordinary_start_refusal, ExportChoices};
use cairn_models::accounts::{account_lease_scope, login_name, ProviderAuth};
use cairn_secret_store::unsaved_renewal::{record_path, Outstanding};
use serde::Serialize;

use super::export::blocking;
use super::BuildIdentity;
use crate::backup::migrate::{self, PreflightRequest, Severity};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::security::local_verification::operator_scope;
use cairn_core::security::mcp_oauth::{login_scopes, retry_unsaved_renewals};
use cairn_core::security::secret_store;
use cairn_core::security::security_key_acts::{active_mac_key, now_ms};

pub const CHECK_COMMAND: &str = "installation_move_check";

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectChoice {
    pub id: String,
    pub key: String,
    pub workspace: bool,
    pub carried: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MoveCheck {
    pub build: BuildIdentity,
    pub bytes_needed_there: u64,
    pub refusals: Vec<String>,
    pub credentials_waiting: Vec<String>,
    pub enter_again: Vec<String>,
    pub originals_remain: Vec<String>,
    pub sign_in_again: Vec<String>,
    pub second_signer: bool,
    pub projects: Vec<ProjectChoice>,
    pub warnings: Vec<String>,
}

impl MoveCheck {
    pub fn refusal(&self) -> Option<String> {
        let mut all = self.refusals.clone();
        if !self.credentials_waiting.is_empty() {
            all.push(format!(
                "These credentials have not reached the secret store yet: {}",
                self.credentials_waiting.join(", ")
            ));
        }
        (!all.is_empty()).then(|| all.join("\n"))
    }
}

fn too_little_space(free: u64, needed: u64) -> Option<String> {
    let gb = |bytes: u64| bytes.div_ceil(1_000_000_000);
    (free < needed).then(|| {
        format!(
            "This machine has {} GB free, and making the copy needs about {} GB. Free some space, or leave a large repository behind",
            free / 1_000_000_000,
            gb(needed)
        )
    })
}

pub(super) fn refuse_open_sign_ins(orch: &Orchestrator) -> Result<(), String> {
    if orch.subscriptions().pending_sign_ins().is_empty() {
        Ok(())
    } else {
        Err("A provider sign-in is still open. Finish or cancel it first".into())
    }
}

// WHY: the provider logins go first, because the MCP retry then lists every record that is left.
async fn retry_recorded_renewals(orch: &Orchestrator) -> Result<Vec<String>, String> {
    let held = orch.clone();
    blocking(move || {
        held.subscriptions().retry_unsaved_renewals(&held);
        Ok(())
    })
    .await?;
    let left = retry_unsaved_renewals().await?;
    if left.is_empty() {
        return Ok(Vec::new());
    }
    let owners = record_owners(orch).await?;
    let home = secret_store::home()?;
    let mut logins = Vec::new();
    let mut refusals = Vec::new();
    for unsaved in left {
        let path = match &unsaved {
            Outstanding::Login(renewal) => record_path(&home, &renewal.scope),
            Outstanding::Unreadable { path, .. } => path.clone(),
        };
        match owners.get(&path) {
            Some(name) => logins.push(name.as_str()),
            None => refusals.push(format!(
                "The record of a sign-in's last renewal is left over from a sign-in that Cairn no longer has. Delete this file, then check again: {}",
                path.display()
            )),
        }
    }
    if !logins.is_empty() {
        refusals.push(format!(
            "The last renewal of these sign-ins may not have been saved. Sign in to them again, or remove them: {}",
            logins.join(", ")
        ));
    }
    Ok(refusals)
}

// WHY: a record's file is named after its login, so its owner is known even when it cannot be read. A
// working sign-in is no evidence: its refresh token may be spent while its access token still works.
async fn record_owners(orch: &Orchestrator) -> Result<HashMap<PathBuf, String>, String> {
    let home = secret_store::home()?;
    let accounts = orch
        .provider_metadata()?
        .map(|metadata| metadata.store.accounts)
        .unwrap_or_default()
        .into_iter()
        .map(|account| {
            let scope = account_lease_scope(account.api_provider, &account.id);
            (scope, login_name(&account))
        });
    Ok(login_scopes()
        .await?
        .into_iter()
        .chain(accounts)
        .map(|(scope, name)| (record_path(&home, &scope), name))
        .collect())
}

// WHY: this changes nothing about the installation, so it can run as often as the operator likes. Its
// only network calls are ordinary renewals of logins whose last renewal may not have been saved.
pub async fn check(
    orch: &Orchestrator,
    choices: &ExportChoices,
    build: BuildIdentity,
) -> Result<MoveCheck, String> {
    let mut refusals: Vec<String> = ordinary_start_refusal(&orch.config_dir)
        .into_iter()
        .collect();
    if build.source_commit.is_none() {
        refusals.push("This version of Cairn does not say which commit it was built from, so it cannot be compared with the one on the other machine. Install a published version, or rebuild it with `bun scripts/manual-rebuild.ts`".into());
    }
    let request = PreflightRequest {
        leave_behind: choices.leave_behind.clone(),
        archive_path_chosen: choices.archive_path_chosen,
    };
    let audit = migrate::preflight(
        &orch.db.local,
        &orch.config_dir,
        orch.bucket_store.as_deref(),
        &request,
    )
    .await?;
    let mut warnings = Vec::new();
    for finding in &audit.findings {
        let text = match &finding.project {
            Some(project) => format!("{project}: {}", finding.detail),
            None => finding.detail.clone(),
        };
        match finding.severity {
            Severity::Blocker => refusals.push(text),
            Severity::Warning => warnings.push(text),
        }
    }

    let left = secret_store::credentials_left()?;
    refusals.extend(refuse_open_sign_ins(orch).err());
    refusals.extend(retry_recorded_renewals(orch).await?);

    let db = &orch.db.local;
    let scope = operator_scope(orch)?;
    let mac_key = active_mac_key(db, &scope, now_ms())
        .await
        .map_err(|error| format!("This Mac's approval key could not be read: {error}"))?;
    if mac_key.is_none() {
        refusals.push(
            "This Mac has no approval key. Set one up in Settings before you move Cairn".into(),
        );
    }
    let second_signer = !cairn_db::storage::security_keys::active_keys(db, &scope)
        .await
        .map_err(|error| format!("The security keys could not be read: {error}"))?
        .is_empty();

    let size = migrate::move_size(&orch.config_dir, db.path(), &audit).await?;
    let home = orch.config_dir.clone();
    let free = blocking(move || {
        cairn_common::volume::space(&home)
            .map(|space| space.free_bytes)
            .map_err(|error| format!("The free space on this machine could not be read: {error}"))
    })
    .await?;
    refusals.extend(too_little_space(free, size.needed_here()));
    let sign_in_again = orch
        .provider_metadata()?
        .map(|metadata| metadata.store.accounts)
        .unwrap_or_default()
        .into_iter()
        .filter(|account| matches!(account.auth, ProviderAuth::AgyProfile { .. }))
        .map(|account| account.label)
        .collect();
    Ok(MoveCheck {
        build,
        bytes_needed_there: size.needed_there(),
        refusals,
        credentials_waiting: left.waiting,
        enter_again: left.enter_again,
        originals_remain: left.originals,
        sign_in_again,
        second_signer,
        projects: audit
            .projects
            .into_iter()
            .map(|project| ProjectChoice {
                id: project.id,
                key: project.key,
                workspace: project.workspace,
                carried: project.carried,
            })
            .collect(),
        warnings,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backup::migrate::MoveSize;

    #[tokio::test(flavor = "multi_thread")]
    async fn provider_logins_are_retried_and_every_record_left_is_named() {
        use cairn_models::accounts::ApiProvider;
        use cairn_models::subscription::testing::TempHomes;
        use cairn_secret_store::{lease::acquire_credential_lease, unsaved_renewal};

        secret_store::open_for_test();
        let homes = TempHomes::new(tempfile::tempdir().unwrap().keep());
        let (orch, _) = cairn_core::operator_requests::testing::capturing_fixture_with_model_tools(
            std::sync::Arc::new(homes.clone()),
            None,
        )
        .await;
        assert_eq!(retry_recorded_renewals(&orch).await, Ok(Vec::new()));
        assert_eq!(homes.renewals_retried(), 1);

        let account = orch
            .add_account(
                ApiProvider::Anthropic,
                "Work".into(),
                ProviderAuth::ClaudeProfile { oauth: None },
                None,
            )
            .unwrap();
        let home = secret_store::home().unwrap();
        let record = |scope: &str| {
            let lease = acquire_credential_lease(&home, scope, std::time::Duration::ZERO).unwrap();
            drop(unsaved_renewal::begin(&lease, "recorded").unwrap());
            record_path(&home, scope)
        };
        let owned = record(&account_lease_scope(ApiProvider::Anthropic, &account.id));
        for unreadable in [false, true] {
            if unreadable {
                std::fs::write(&owned, "{").unwrap();
            }
            let refusals = retry_recorded_renewals(&orch).await.unwrap();
            assert_eq!(refusals.len(), 1, "{refusals:?}");
            assert!(
                refusals[0].ends_with("or remove them: Claude account Work"),
                "{refusals:?}"
            );
        }
        std::fs::remove_file(&owned).unwrap();

        let orphan = record("claude-oauth-gone");
        for unreadable in [false, true] {
            if unreadable {
                std::fs::write(&orphan, "{").unwrap();
            }
            let refusals = retry_recorded_renewals(&orch).await.unwrap();
            assert_eq!(refusals.len(), 1, "{refusals:?}");
            assert!(refusals[0].contains("Delete this file"), "{refusals:?}");
            assert!(refusals[0].ends_with(&orphan.display().to_string()));
        }
    }

    #[test]
    fn a_copy_needs_the_database_twice_only_where_it_cannot_be_cloned() {
        let size = |clones| MoveSize {
            database: 83,
            copied: 30,
            reserve: 10,
            clones,
        };
        assert_eq!(size(true).needed_here(), 40);
        assert_eq!(size(false).needed_here(), 123);
        assert_eq!(size(true).needed_there(), 236);
        assert_eq!(too_little_space(40, 40), None);
        assert!(too_little_space(39_000_000_000, 40_000_000_000)
            .unwrap()
            .contains("39 GB free"));
    }
}
