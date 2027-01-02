use std::path::{Path, PathBuf};

use cairn_common::auth::SECRET_STORE_FILE;
use cairn_common::installation_move::{read_record, stage_home, MovePhase, MoveRecord, MoveTerms};
use cairn_common::mac_key::Assertion;
use cairn_common::move_override::{OverrideQuestion, OverrideTerms};
use cairn_common::operator_act::{escaped_len, MAX_TEXT_BYTES};
use cairn_core::security::security_key_acts::{
    prepare_operator_act, verify_operator_act, IssuedChallenge, PresentedProof, Signer,
    DESKTOP_OPERATOR_CREDENTIAL_REF,
};
use cairn_core_base::account::device_enrollment::remote_client;
use cairn_core_base::backup::{now_ms, DB_SUBJECT};
use cairn_core_base::issues::authorship::{desktop_appearance, desktop_credential};
use cairn_db::storage::backups::{self, BackupOutcome, BackupStream};
use cairn_db::storage::installation_moves::{self, MoveAct, MoveEvent};
use cairn_db::storage::security_key_ceremonies as ceremonies;
use cairn_db::storage::security_keys::SecurityKeyScope;
use cairn_db::storage::LocalDb;
use cairn_models::accounts::{store::read_provider_metadata, ProviderAuth};
use cairn_secret_store::custody::KeyCustody;
use serde::Serialize;

use super::approval::approved_terms;
use super::going_back::{has, write};
use super::old_copy::{data_key, DataKey};

pub const OVERRIDE_COMMAND: &str = "installation_move_override";

// WHY: the caller holds the owner lock of this home, and of the one being prepared beside it.
pub struct Overriding<'a> {
    pub home: &'a Path,
    pub db: &'a LocalDb,
    pub custody: &'a dyn KeyCustody,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Described {
    pub move_id: String,
    pub statement: Vec<String>,
    pub signed: bool,
}

struct Closed {
    record: MoveRecord,
    approved: MoveTerms,
    key: DataKey,
}

fn resolved(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

// WHY: the old home of a return that stopped early carries no mark. The path in the approval it was
// moved away under is what tells it from a home whose installation is still elsewhere.
fn refuse_another_place(home: &Path, approved: &MoveTerms) -> Result<(), String> {
    if resolved(home) == resolved(Path::new(&approved.source_home)) {
        return Ok(());
    }
    Err(format!(
        "{} is not where this installation ran when it moved away ({}), so it may have been replaced by one that came back. It is not started again",
        home.display(),
        approved.source_home
    ))
}

fn refuse_a_newer_one(home: &Path) -> Result<(), String> {
    let stage = stage_home(home)?;
    if stage.symlink_metadata().is_err() {
        return Ok(());
    }
    let newer = match read_record(&stage)? {
        Some(record) => matches!(
            record.state,
            MovePhase::Installed { .. } | MovePhase::Arrived
        ),
        None => stage.join("cairn.db").exists(),
    };
    if newer {
        return Err("The installation that came back from the other machine is already installed beside this one, and it is newer. Finish bringing it back instead".into());
    }
    Ok(())
}

fn at(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms).map_or_else(
        || "an unknown time".into(),
        |at| at.format("%Y-%m-%d %H:%M UTC").to_string(),
    )
}

struct Costs<'a> {
    other_machine: &'a str,
    released_at_ms: i64,
    backups: &'a [(String, i64)],
    accounts: &'a [String],
    key_checked: bool,
}

const NAMED_BACKUPS: usize = 3;

fn sentences(costs: &Costs<'_>, named: usize) -> Vec<String> {
    let there = costs.other_machine;
    let backups = if costs.backups.is_empty() {
        "This Mac had recorded no backup before the move.".to_string()
    } else {
        let mut newest: Vec<_> = costs.backups.iter().collect();
        newest.sort_by_key(|(_, made)| std::cmp::Reverse(*made));
        let mut listed: Vec<String> = newest
            .iter()
            .take(NAMED_BACKUPS)
            .map(|(destination, made)| format!("{destination}, {}", at(*made)))
            .collect();
        match newest.len().saturating_sub(NAMED_BACKUPS) {
            0 => {}
            1 => listed.push("and an older one in 1 other place".into()),
            more => listed.push(format!("and older ones in {more} other places")),
        }
        format!(
            "Newest backups this Mac had recorded before the move: {}.",
            listed.join("; ")
        )
    };
    let mut accounts: Vec<String> = costs.accounts[..named].to_vec();
    match costs.accounts.len() - named {
        0 => {}
        1 => accounts.push("1 more account".into()),
        more => accounts.push(format!("{more} more accounts")),
    }
    accounts.push("MCP servers you signed in to".into());
    let mut said = vec![
        format!(
            "Start Cairn on this Mac again from the copy it kept when it moved to {there} on {}. Everything done on {there} since then is missing here.",
            at(costs.released_at_ms)
        ),
        format!(
            "{backups} This Mac did not check for newer ones. Backups {there} made stay where they are, and this Mac starts its own set."
        ),
        format!(
            "Switch {there} off or wipe it first. If it starts again, two copies run as one installation."
        ),
        format!("A key you revoked on {there} since the move may still be accepted here."),
        format!(
            "These will probably need signing in again: {}. API keys keep working unless you changed them.",
            accounts.join(", ")
        ),
    ];
    if !costs.key_checked {
        said.push("Cairn could not check that this Mac still holds the key to its stored secrets. Without it, nothing that was signed in or saved here can be used.".into());
    }
    said
}

fn statement(costs: &Costs<'_>) -> Vec<String> {
    (0..=costs.accounts.len())
        .rev()
        .map(|named| sentences(costs, named))
        .find(|said| escaped_len(&said.join(" ")) <= MAX_TEXT_BYTES)
        .unwrap_or_else(|| sentences(costs, 0))
}

// WHY: a provider replaces a subscription's refresh token each time it is used, so the other machine has
// probably spent the ones kept here. An API key stays the same.
fn subscription_accounts(home: &Path) -> Vec<String> {
    let accounts = match read_provider_metadata(home) {
        Ok(Some(metadata)) => metadata.store.accounts,
        Ok(None) => return Vec::new(),
        Err(error) => {
            log::warn!("the accounts to sign in to again cannot be listed: {error}");
            return vec!["every Claude and Codex subscription account".into()];
        }
    };
    accounts
        .iter()
        .filter_map(|account| match account.auth {
            ProviderAuth::ClaudeProfile { .. } => Some(format!("Claude account {}", account.label)),
            ProviderAuth::OAuthToken { .. } => Some(format!("Codex account {}", account.label)),
            _ => None,
        })
        .collect()
}

async fn recorded_backups(db: &LocalDb) -> Result<Vec<(String, i64)>, String> {
    let failed = |error: cairn_db::storage::DbError| format!("read the recorded backups: {error}");
    let mut found = Vec::new();
    for (destination, stream, subject) in backups::subjects(db).await.map_err(failed)? {
        if stream != BackupStream::Db || subject != DB_SUBJECT {
            continue;
        }
        let newest = backups::latest_run(db, &destination, stream, &subject, &[BackupOutcome::Ok])
            .await
            .map_err(failed)?;
        found.extend(newest.map(|run| (destination, run.started_at)));
    }
    Ok(found)
}

impl Overriding<'_> {
    async fn closed(&self) -> Result<Closed, String> {
        let home = self.home;
        let record = read_record(home)?.ok_or("This installation has not moved")?;
        let MovePhase::Released { packet, .. } = &record.state else {
            return Err(
                "This installation has not released its key to another machine, so there is nothing to override"
                    .into(),
            );
        };
        if record.return_trip.is_some() {
            return Err("This home was replaced by an installation that came back, or belongs to the machine it left again, so it is not started again".into());
        }
        let approved = approved_terms(self.db, &record.move_id).await?.ok_or(
            "This move's approval is missing, so Cairn cannot tell whether this home was replaced",
        )?;
        refuse_another_place(home, &approved)?;
        refuse_a_newer_one(home)?;
        let gone = "so this copy cannot be started again. Restore a backup instead";
        if !home.join(SECRET_STORE_FILE).is_file() {
            return Err(format!("This home's stored secrets were deleted, {gone}"));
        }
        let key = data_key(self.custody, &packet.key_id);
        match key {
            DataKey::Held | DataKey::NotChecked => {}
            DataKey::Gone => {
                return Err(format!(
                    "The key to this home's stored secrets was deleted, {gone}"
                ))
            }
            DataKey::Another => {
                return Err(format!(
                    "This machine now holds the key of another Cairn installation, {gone}"
                ))
            }
        }
        Ok(Closed {
            record,
            approved,
            key,
        })
    }

    async fn statement(&self, closed: &Closed) -> Result<Vec<String>, String> {
        Ok(statement(&Costs {
            other_machine: &closed.approved.target_name,
            released_at_ms: closed.record.since_ms,
            backups: &recorded_backups(self.db).await?,
            accounts: &subscription_accounts(self.home),
            key_checked: closed.key == DataKey::Held,
        }))
    }

    async fn finished(&self) -> Result<Option<String>, String> {
        match read_record(self.home)? {
            Some(MoveRecord {
                move_id,
                state: MovePhase::Abandoned,
                ..
            }) if has(self.db, &move_id, MoveAct::Overridden).await? => Ok(Some(move_id)),
            _ => Ok(None),
        }
    }

    pub async fn describe(&self) -> Result<Described, String> {
        if let Some(move_id) = self.finished().await? {
            return Ok(Described {
                move_id,
                statement: Vec::new(),
                signed: true,
            });
        }
        let closed = self.closed().await?;
        Ok(Described {
            statement: self.statement(&closed).await?,
            signed: has(self.db, &closed.record.move_id, MoveAct::Overridden).await?,
            move_id: closed.record.move_id,
        })
    }

    async fn installation(&self) -> Result<String, String> {
        self.db
            .query_opt_text("SELECT device_id FROM anon_device WHERE singleton = 1", ())
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "This installation has no identity row".into())
    }

    // WHY: none means that the override is signed already and is now finished. The journal row comes
    // before the record, so a stop between them leaves a home that still refuses to start.
    pub async fn ask(&self) -> Result<Option<OverrideQuestion>, String> {
        if self.finished().await?.is_some() {
            return Ok(None);
        }
        let closed = self.closed().await?;
        if has(self.db, &closed.record.move_id, MoveAct::Overridden).await? {
            reopen(self.home, closed.record)?;
            return Ok(None);
        }
        let installation_id = self.installation().await?;
        let terms = OverrideTerms {
            move_id: closed.record.move_id.clone(),
            machine: cairn_core_base::account::device::machine_device_name(),
            home: resolved(self.home).to_string_lossy().into_owned(),
            released_at_ms: closed.record.since_ms,
            backup_instance_id: uuid::Uuid::new_v4().to_string(),
            statement: self.statement(&closed).await?,
        };
        let (scope, desktop) = signer(&installation_id)?;
        let (challenge, _) = prepare_operator_act(
            self.db,
            &scope,
            Signer::MacKey,
            &desktop,
            OVERRIDE_COMMAND,
            |id, issued, expires| terms.encode(&installation_id, id.as_str(), issued, expires),
        )
        .await?;
        let IssuedChallenge::MacKey(challenge) = challenge else {
            return Err("Only this Mac's key can approve this".into());
        };
        Ok(Some(OverrideQuestion {
            installation_id,
            terms,
            challenge,
        }))
    }

    pub async fn answer(
        &self,
        question: &OverrideQuestion,
        signed: Assertion,
    ) -> Result<(), String> {
        let OverrideQuestion {
            installation_id,
            terms,
            ..
        } = question;
        let closed = self.closed().await?;
        let (scope, desktop) = signer(installation_id)?;
        let (verified, context) = verify_operator_act(
            self.db,
            &scope,
            OVERRIDE_COMMAND,
            &PresentedProof::MacKey(signed),
            &desktop,
            |id, issued, expires| terms.encode(installation_id, id.as_str(), issued, expires),
        )
        .await?;
        let event = MoveEvent {
            id: uuid::Uuid::new_v4().to_string(),
            move_id: terms.move_id.clone(),
            act: MoveAct::Overridden,
            principal: verified.principal,
            appearance: verified.appearance,
            detail: serde_json::json!({ "terms": terms, "ceremonyId": verified.proof.ceremony_id }),
            at: chrono::Utc::now().timestamp(),
        };
        let proof = verified.proof;
        let (runner, instance) = (installation_id.clone(), terms.backup_instance_id.clone());
        self.db
            .exclusive(move |conn| {
                let (scope, proof, context, event) =
                    (scope.clone(), proof.clone(), context.clone(), event.clone());
                let (runner, instance) = (runner.clone(), instance.clone());
                Box::pin(async move {
                    ceremonies::consume_operator_act_conn(conn, &scope, &proof, &context).await?;
                    installation_moves::record_conn(conn, &event).await?;
                    ceremonies::keep_operator_act_proof_conn(conn, &proof, &event.id).await?;
                    remote_client::retire_reservations_conn(conn, &runner).await?;
                    // WHY: the other machine's backups may be the only copy of what was done there.
                    // Under its id, this machine's clean-up would count and delete them.
                    backups::set_instance_id_conn(conn, &instance, now_ms()).await
                })
            })
            .await
            .map_err(|error| format!("The old copy was not opened again: {error}"))?;
        reopen(self.home, closed.record)
    }
}

fn signer(
    installation_id: &str,
) -> Result<(SecurityKeyScope, cairn_common::identity::AppearanceSnapshot), String> {
    let failed = |error: cairn_db::storage::DbError| error.to_string();
    let now = now_ms();
    let credential = desktop_credential(DESKTOP_OPERATOR_CREDENTIAL_REF, now).map_err(failed)?;
    Ok((
        SecurityKeyScope::new(installation_id, DESKTOP_OPERATOR_CREDENTIAL_REF)
            .map_err(|error| error.to_string())?,
        desktop_appearance(installation_id, credential, now).map_err(failed)?,
    ))
}

fn reopen(home: &Path, mut record: MoveRecord) -> Result<(), String> {
    record.state = MovePhase::Abandoned;
    record.since_ms = now_ms();
    write(home, &record)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn costs<'a>(backups: &'a [(String, i64)], accounts: &'a [String]) -> Costs<'a> {
        Costs {
            other_machine: "halo",
            released_at_ms: 1_799_053_920_000,
            backups,
            accounts,
            key_checked: true,
        }
    }

    #[test]
    fn the_statement_says_what_is_lost_and_what_to_do_first() {
        let backups = [("nas".to_string(), 1_799_031_600_000)];
        let accounts = [
            "Claude account Work".to_string(),
            "Codex account Main".into(),
        ];
        assert_eq!(
            statement(&costs(&backups, &accounts)),
            [
                "Start Cairn on this Mac again from the copy it kept when it moved to halo on 2027-01-04 09:12 UTC. Everything done on halo since then is missing here.",
                "Newest backups this Mac had recorded before the move: nas, 2027-01-04 03:00 UTC. This Mac did not check for newer ones. Backups halo made stay where they are, and this Mac starts its own set.",
                "Switch halo off or wipe it first. If it starts again, two copies run as one installation.",
                "A key you revoked on halo since the move may still be accepted here.",
                "These will probably need signing in again: Claude account Work, Codex account Main, MCP servers you signed in to. API keys keep working unless you changed them.",
            ]
        );
        let unknown = statement(&Costs {
            key_checked: false,
            ..costs(&[], &[])
        });
        assert!(unknown[1].starts_with(
            "This Mac had recorded no backup before the move. This Mac did not check"
        ));
        assert!(unknown[4].contains("again: MCP servers"));
        assert!(unknown[5].contains("could not check"));
    }

    #[test]
    fn a_long_list_of_accounts_is_cut_with_a_count_and_still_fits() {
        let accounts: Vec<String> = (0..300)
            .map(|n| format!("Claude account caf\u{e9} {n}"))
            .collect();
        let said = statement(&costs(&[], &accounts));
        assert!(escaped_len(&said.join(" ")) <= MAX_TEXT_BYTES);
        assert!(
            said[4].contains("caf\u{e9} 0,") && said[4].contains(" more accounts, MCP servers")
        );

        let endless = vec!["x".repeat(MAX_TEXT_BYTES)];
        assert!(statement(&costs(&[], &endless))[4].contains("again: 1 more account, MCP"));
    }
}
