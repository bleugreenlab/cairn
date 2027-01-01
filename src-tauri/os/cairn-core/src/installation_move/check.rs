use cairn_common::installation_move::{can_finish, ordinary_start_refusal, ExportChoices};
use cairn_models::accounts::ProviderAuth;
use serde::Serialize;

use super::export::blocking;
use super::BuildIdentity;
use crate::backup::migrate::{self, PreflightRequest, Severity};
use crate::orchestrator::Orchestrator;
use crate::security::local_verification::operator_scope;
use crate::security::mcp_oauth::retry_unsaved_renewals;
use crate::security::secret_store;
use crate::security::security_key_acts::{active_mac_key, now_ms};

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
    pub can_finish: bool,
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

// WHY: this changes nothing about the installation, so it can run as often as the operator likes. Its
// one network call is an ordinary renewal of a login whose last renewal may not have been saved.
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
    let unsaved = retry_unsaved_renewals().await?;
    if !unsaved.is_empty() {
        refusals.push(format!(
            "The last renewal of these sign-ins may not have been saved. Sign in to them again: {}",
            unsaved.join(", ")
        ));
    }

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
        can_finish: can_finish(),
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
