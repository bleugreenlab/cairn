use cairn_common::identity::{AppearanceSnapshot, PrincipalPosition, PrincipalRef};
use serde_json::Value;

use super::{DbError, DbResult, LocalDb, RowExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EscrowAct {
    RecoveryCodeIssued,
    RecoveryCodeConfirmed,
    OpenbaoConfigured,
    OpenbaoVerified,
    BackupConfigured,
    Restored,
    RestoreRefused,
    Reset,
}

impl EscrowAct {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::RecoveryCodeIssued => "recovery_code_issued",
            Self::RecoveryCodeConfirmed => "recovery_code_confirmed",
            Self::OpenbaoConfigured => "openbao_configured",
            Self::OpenbaoVerified => "openbao_verified",
            Self::BackupConfigured => "backup_configured",
            Self::Restored => "restored",
            Self::RestoreRefused => "restore_refused",
            Self::Reset => "reset",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        [
            Self::RecoveryCodeIssued,
            Self::RecoveryCodeConfirmed,
            Self::OpenbaoConfigured,
            Self::OpenbaoVerified,
            Self::BackupConfigured,
            Self::Restored,
            Self::RestoreRefused,
            Self::Reset,
        ]
        .into_iter()
        .find(|act| act.as_str() == text)
    }

    fn outcome(self) -> &'static str {
        match self {
            Self::RestoreRefused => "refused",
            _ => "done",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct EscrowEvent {
    pub id: String,
    pub act: EscrowAct,
    pub principal: PrincipalRef,
    pub appearance: AppearanceSnapshot,
    pub detail: Value,
    pub at: i64,
}

const ACT: &str = "escrow act";

pub(super) fn attribution(
    act: &str,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> DbResult<()> {
    principal
        .validate_at(PrincipalPosition::DecisionActor)
        .map_err(|e| DbError::internal(format!("invalid {act} principal: {e}")))?;
    appearance
        .validate()
        .map_err(|e| DbError::internal(format!("invalid {act} appearance: {e}")))?;
    if appearance.principal() != principal {
        return Err(DbError::internal(format!(
            "{act} principal does not match its appearance's principal"
        )));
    }
    Ok(())
}

pub(super) fn to_json<T: serde::Serialize>(value: &T) -> DbResult<String> {
    serde_json::to_string(value).map_err(|e| DbError::internal(e.to_string()))
}

pub(super) fn from_json<T: serde::de::DeserializeOwned>(
    act: &str,
    what: &str,
    json: &str,
) -> DbResult<T> {
    serde_json::from_str(json)
        .map_err(|e| DbError::internal(format!("unreadable {act} {what}: {e}")))
}

const INSERT: &str = "INSERT INTO secret_store_escrow_events \
    (id,act,outcome,principal_json,appearance_json,detail_json,at) \
    VALUES (?1,?2,?3,?4,?5,?6,?7)";

type EventParams = (
    String,
    &'static str,
    &'static str,
    String,
    String,
    String,
    i64,
);

fn event_params(event: &EscrowEvent) -> DbResult<EventParams> {
    Ok((
        event.id.clone(),
        event.act.as_str(),
        event.act.outcome(),
        to_json(&event.principal)?,
        to_json(&event.appearance)?,
        to_json(&event.detail)?,
        event.at,
    ))
}

pub async fn record(
    db: &LocalDb,
    act: EscrowAct,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    detail: &Value,
    at: i64,
) -> DbResult<EscrowEvent> {
    attribution(ACT, principal, appearance)?;
    let event = EscrowEvent {
        id: uuid::Uuid::new_v4().to_string(),
        act,
        principal: principal.clone(),
        appearance: appearance.clone(),
        detail: detail.clone(),
        at,
    };
    db.execute(INSERT, event_params(&event)?).await?;
    Ok(event)
}

pub async fn record_backup_configuration(
    db: &LocalDb,
    destination_id: &str,
    previous_event_id: Option<&str>,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    detail: Value,
    approval: Option<(
        &super::security_keys::SecurityKeyScope,
        &super::security_key_ceremonies::KeyProof,
    )>,
) -> DbResult<()> {
    use super::security_key_ceremonies::{consume_for_proof_conn, CeremonyContext, SecretStoreAct};

    attribution(ACT, principal, appearance)?;
    let params = event_params(&EscrowEvent {
        id: uuid::Uuid::new_v4().to_string(),
        act: EscrowAct::BackupConfigured,
        principal: principal.clone(),
        appearance: appearance.clone(),
        detail,
        at: chrono::Utc::now().timestamp(),
    })?;
    let destination_id = destination_id.to_owned();
    let previous_event_id = previous_event_id.map(str::to_owned);
    let approval = approval.map(|(scope, proof)| (scope.clone(), proof.clone()));
    db.exclusive(move |conn| {
        let (destination_id, previous_event_id, approval, params) = (
            destination_id.clone(),
            previous_event_id.clone(),
            approval.clone(),
            params.clone(),
        );
        Box::pin(async move {
            let latest = {
                let mut rows = conn
                    .query(
                        "SELECT id FROM secret_store_escrow_events WHERE act = 'backup_configured' \
                         AND json_extract(detail_json, '$.destinationId') = ?1 ORDER BY rowid DESC LIMIT 1",
                        (destination_id,),
                    )
                    .await?;
                rows.next().await?.map(|row| row.text(0)).transpose()?
            };
            if latest != previous_event_id {
                return Err(DbError::internal(
                    "Sealed backup settings changed. Refresh and try again.",
                ));
            }
            if let Some((scope, proof)) = approval {
                let expected = CeremonyContext::SecretStore(SecretStoreAct::ConfigureBackup);
                let ceremony = consume_for_proof_conn(
                    conn,
                    &scope,
                    &proof,
                    expected.purpose(),
                    chrono::Utc::now().timestamp_millis(),
                )
                .await?;
                if ceremony.context != expected {
                    return Err(DbError::internal("the approval was issued for another act"));
                }
            }
            conn.execute(INSERT, params).await?;
            Ok(())
        })
    })
    .await
}

fn event(row: &crate::turso::Row) -> DbResult<EscrowEvent> {
    let act_text = row.text(1)?;
    let act = EscrowAct::parse(&act_text)
        .ok_or_else(|| DbError::internal(format!("unknown escrow act {act_text}")))?;
    let principal: PrincipalRef = from_json(ACT, "principal", &row.text(2)?)?;
    let appearance: AppearanceSnapshot = from_json(ACT, "appearance", &row.text(3)?)?;
    attribution(ACT, &principal, &appearance)?;
    Ok(EscrowEvent {
        id: row.text(0)?,
        act,
        principal,
        appearance,
        detail: from_json(ACT, "detail", &row.text(4)?)?,
        at: row.i64(5)?,
    })
}

pub async fn list(db: &LocalDb, limit: i64) -> DbResult<Vec<EscrowEvent>> {
    db.query_all(
        "SELECT id,act,principal_json,appearance_json,detail_json,at \
         FROM secret_store_escrow_events ORDER BY at DESC, rowid DESC LIMIT ?1",
        (limit,),
        event,
    )
    .await
}

#[derive(Debug, Default, PartialEq)]
pub struct RecoveryCodeEvents {
    pub issued: Option<EscrowEvent>,
    pub confirmed: Option<EscrowEvent>,
}

pub async fn recovery_code_events(db: &LocalDb, code_id: &str) -> DbResult<RecoveryCodeEvents> {
    let events = db
        .query_all(
            "SELECT id,act,principal_json,appearance_json,detail_json,at
             FROM secret_store_escrow_events
             WHERE rowid IN (
                 (SELECT rowid FROM secret_store_escrow_events
                  WHERE act = 'recovery_code_issued'
                    AND CASE WHEN json_valid(detail_json) THEN json_extract(detail_json, '$.codeId') END = ?1
                  ORDER BY at DESC, rowid DESC LIMIT 1),
                 (SELECT rowid FROM secret_store_escrow_events
                  WHERE act = 'recovery_code_confirmed'
                    AND CASE WHEN json_valid(detail_json) THEN json_extract(detail_json, '$.codeId') END = ?1
                  ORDER BY at DESC, rowid DESC LIMIT 1)
             )",
            (code_id.to_owned(),),
            event,
        )
        .await?;
    let mut recovery = RecoveryCodeEvents::default();
    for event in events {
        match event.act {
            EscrowAct::RecoveryCodeIssued => recovery.issued = Some(event),
            EscrowAct::RecoveryCodeConfirmed => recovery.confirmed = Some(event),
            _ => unreachable!(),
        }
    }
    Ok(recovery)
}

pub async fn latest_backup_configuration(
    db: &LocalDb,
    destination_id: &str,
) -> DbResult<Option<EscrowEvent>> {
    db.query_opt(
        "SELECT id,act,principal_json,appearance_json,detail_json,at \
             FROM secret_store_escrow_events WHERE act = 'backup_configured' \
             AND json_extract(detail_json, '$.destinationId') = ?1 ORDER BY rowid DESC LIMIT 1",
        (destination_id.to_string(),),
        event,
    )
    .await
}

#[cfg(test)]
mod tests {
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceTransport, CredentialRef, ProofAlgorithm,
        VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
        DEVICE_OWNER_AUTHENTICATION_ISSUER,
    };
    use serde_json::json;

    use super::*;
    use crate::storage::{MigrationRunner, TURSO_MIGRATIONS};

    fn operator() -> (PrincipalRef, AppearanceSnapshot) {
        let principal = PrincipalRef::Human {
            issuer: "https://identity.example".into(),
            subject: "operator".into(),
            organization: None,
        };
        let verification = VerificationRecord::new(
            VerificationMethod::JwtOperator,
            VerificationStatus::Verified,
            Some("https://identity.example".into()),
            Some("operator".into()),
            None,
            None,
            VerificationStrength::new("strong").unwrap(),
            1,
            vec![ProofAlgorithm::Ed25519],
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::AuthenticatedOperator,
            Address::Invoke { origin: None },
            verification,
            1,
            None,
        )
        .unwrap();
        let appearance =
            AppearanceSnapshot::new(principal.clone(), evidence, vec![], None).unwrap();
        (principal, appearance)
    }

    #[tokio::test]
    async fn confirmation_migration_preserves_rows_and_append_only_guards() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("escrow.turso.db"))
            .await
            .unwrap();
        let original = *TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == "secret_store_escrow_events")
            .unwrap();
        let confirmation = *TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == "secret_store_recovery_confirmation")
            .unwrap();
        MigrationRunner::new(vec![original]).run(&db).await.unwrap();

        let (principal, appearance) = operator();
        let legacy = record(
            &db,
            EscrowAct::RecoveryCodeIssued,
            &principal,
            &appearance,
            &json!({"codeId": "legacy"}),
            1,
        )
        .await
        .unwrap();
        let refused = record(
            &db,
            EscrowAct::RestoreRefused,
            &principal,
            &appearance,
            &json!({"reason": "test"}),
            1,
        )
        .await
        .unwrap();
        let before = vec![refused, legacy.clone()];
        assert_eq!(list(&db, 10).await.unwrap(), before);

        MigrationRunner::new(vec![original, confirmation])
            .run(&db)
            .await
            .unwrap();
        assert_eq!(list(&db, 10).await.unwrap(), before);
        let legacy_lookup = recovery_code_events(&db, "legacy").await.unwrap();
        assert_eq!(legacy_lookup.issued, Some(legacy));
        assert_eq!(legacy_lookup.confirmed, None);

        for sql in [
            "UPDATE secret_store_escrow_events SET at = 2",
            "DELETE FROM secret_store_escrow_events",
        ] {
            let error = db.execute(sql, ()).await.unwrap_err();
            assert!(error
                .to_string()
                .contains("the secret store escrow journal is append-only"));
        }
        assert_eq!(list(&db, 10).await.unwrap(), before);

        let schema_objects = db
            .query_all(
                "SELECT name FROM sqlite_schema
                 WHERE tbl_name = 'secret_store_escrow_events' AND sql IS NOT NULL
                   AND type IN ('index', 'trigger') ORDER BY name",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            schema_objects,
            [
                "secret_store_escrow_events_at",
                "secret_store_escrow_events_code",
                "secret_store_escrow_events_no_delete",
                "secret_store_escrow_events_no_update",
            ]
        );
    }

    #[tokio::test]
    async fn recovery_events_match_exact_id_outside_the_recent_journal() {
        let db = crate::storage::migrated_test_db("recovery-code-events").await;
        let (principal, appearance) = operator();
        let issued = record(
            &db,
            EscrowAct::RecoveryCodeIssued,
            &principal,
            &appearance,
            &json!({"codeId": "current", "confirmationRequired": true}),
            1,
        )
        .await
        .unwrap();
        let confirmed = record(
            &db,
            EscrowAct::RecoveryCodeConfirmed,
            &principal,
            &appearance,
            &json!({"codeId": "current", "source": "dialog"}),
            2,
        )
        .await
        .unwrap();
        let restored = record(
            &db,
            EscrowAct::RecoveryCodeConfirmed,
            &principal,
            &appearance,
            &json!({"codeId": "restored", "source": "restore"}),
            3,
        )
        .await
        .unwrap();
        for at in 4..25 {
            record(
                &db,
                EscrowAct::RecoveryCodeConfirmed,
                &principal,
                &appearance,
                &json!({"codeId": "current-other", "source": "dialog"}),
                at,
            )
            .await
            .unwrap();
        }
        assert!(list(&db, 20).await.unwrap().iter().all(|row| row.at >= 4));
        assert_eq!(
            recovery_code_events(&db, "current").await.unwrap(),
            RecoveryCodeEvents {
                issued: Some(issued),
                confirmed: Some(confirmed),
            }
        );
        assert_eq!(
            recovery_code_events(&db, "restored").await.unwrap(),
            RecoveryCodeEvents {
                issued: None,
                confirmed: Some(restored),
            }
        );
        assert_eq!(
            recovery_code_events(&db, "missing").await.unwrap(),
            RecoveryCodeEvents::default()
        );
    }

    #[tokio::test]
    async fn backup_consent_is_destination_scoped_and_uses_the_last_act() {
        let db = crate::storage::migrated_test_db("backup-enrollment").await;
        let principal = PrincipalRef::Machine {
            device_id: "test-device".into(),
        };
        let verification = VerificationRecord::new(
            VerificationMethod::DeviceOwnerAuthentication,
            VerificationStatus::Verified,
            Some(DEVICE_OWNER_AUTHENTICATION_ISSUER.into()),
            None,
            None,
            Some(CredentialRef::new("desktop_operator_credential").unwrap()),
            VerificationStrength::new("local_shared_secret").unwrap(),
            1_000,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::AuthenticatedDesktop,
            Address::Desktop {
                device_id: "test-device".into(),
            },
            verification,
            1_000,
            None,
        )
        .unwrap();
        let appearance =
            AppearanceSnapshot::new(principal.clone(), evidence, Vec::new(), None).unwrap();

        let set = async |id: &str, enabled: bool| {
            record(
                &db,
                EscrowAct::BackupConfigured,
                &principal,
                &appearance,
                &serde_json::json!({
                    "destinationId": id,
                    "target": "directory path=%2Fbackup",
                    "enabled": enabled
                }),
                1,
            )
            .await
            .unwrap()
        };
        let approved = set("nas", true).await;
        let off = serde_json::json!({
            "destinationId": "nas",
            "target": "directory path=%2Fbackup",
            "enabled": false,
        });
        let revoke = || {
            record_backup_configuration(
                &db,
                "nas",
                Some(&approved.id),
                &principal,
                &appearance,
                off.clone(),
                None,
            )
        };
        let (left, right) = tokio::join!(revoke(), revoke());
        let err = match (left, right) {
            (Ok(()), Err(err)) | (Err(err), Ok(())) => err,
            other => panic!("only one update may consume the predecessor: {other:?}"),
        };
        assert!(err.to_string().contains("settings changed"));
        let revoked = latest_backup_configuration(&db, "nas")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(revoked.detail, off);
        let offsite = set("offsite", true).await;
        assert_eq!(
            latest_backup_configuration(&db, "nas").await.unwrap(),
            Some(revoked)
        );
        assert_eq!(
            latest_backup_configuration(&db, "offsite").await.unwrap(),
            Some(offsite)
        );
        assert_eq!(
            latest_backup_configuration(&db, "unknown").await.unwrap(),
            None
        );
    }
}
