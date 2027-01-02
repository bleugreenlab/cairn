use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use serde_json::Value;

use super::secret_store_events::{attribution, from_json, to_json};
use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MoveAct {
    Approved,
    Quieted,
    Abandoned,
    Released,
    Lifted,
    Installed,
    Started,
    Retired,
    Overridden,
}

impl MoveAct {
    const ALL: [Self; 9] = [
        Self::Approved,
        Self::Quieted,
        Self::Abandoned,
        Self::Released,
        Self::Lifted,
        Self::Installed,
        Self::Started,
        Self::Retired,
        Self::Overridden,
    ];

    pub fn closes_release(self) -> bool {
        matches!(self, Self::Lifted | Self::Overridden)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Approved => "approved",
            Self::Quieted => "quieted",
            Self::Abandoned => "abandoned",
            Self::Released => "released",
            Self::Lifted => "lifted",
            Self::Installed => "installed",
            Self::Started => "started",
            Self::Retired => "retired",
            Self::Overridden => "overridden",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|act| act.as_str() == text)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MoveEvent {
    pub id: String,
    pub move_id: String,
    pub act: MoveAct,
    pub principal: PrincipalRef,
    pub appearance: AppearanceSnapshot,
    pub detail: Value,
    pub at: i64,
}

pub async fn record(db: &LocalDb, event: &MoveEvent) -> DbResult<()> {
    let event = event.clone();
    db.write(move |conn| {
        let event = event.clone();
        Box::pin(async move { record_conn(conn, &event).await })
    })
    .await
}

pub async fn record_conn(conn: &TrackedConnection, event: &MoveEvent) -> DbResult<()> {
    attribution("installation move", &event.principal, &event.appearance)?;
    conn.execute(
        "INSERT INTO installation_move_events \
         (id,move_id,act,principal_json,appearance_json,detail_json,at) \
         VALUES (?1,?2,?3,?4,?5,?6,?7)",
        (
            event.id.clone(),
            event.move_id.clone(),
            event.act.as_str(),
            to_json(&event.principal)?,
            to_json(&event.appearance)?,
            to_json(&event.detail)?,
            event.at,
        ),
    )
    .await?;
    Ok(())
}

pub async fn list(db: &LocalDb, move_id: &str) -> DbResult<Vec<MoveEvent>> {
    db.query_all(
        "SELECT id,move_id,act,principal_json,appearance_json,detail_json,at \
         FROM installation_move_events WHERE move_id = ?1 ORDER BY rowid",
        (move_id.to_string(),),
        |row| {
            let act = row.text(2)?;
            let principal = from_json("installation move", "principal", &row.text(3)?)?;
            let appearance = from_json("installation move", "appearance", &row.text(4)?)?;
            attribution("installation move", &principal, &appearance)?;
            Ok(MoveEvent {
                id: row.text(0)?,
                move_id: row.text(1)?,
                act: MoveAct::parse(&act)
                    .ok_or_else(|| DbError::internal(format!("unknown installation move {act}")))?,
                principal,
                appearance,
                detail: from_json("installation move", "detail", &row.text(5)?)?,
                at: row.i64(6)?,
            })
        },
    )
    .await
}

pub async fn newest_detail(db: &LocalDb, act: MoveAct) -> DbResult<Option<Value>> {
    db.query_opt_text(
        "SELECT detail_json FROM installation_move_events WHERE act = ?1 \
         ORDER BY rowid DESC LIMIT 1",
        (act.as_str(),),
    )
    .await?
    .map(|text| from_json("installation move", "detail", &text))
    .transpose()
}

// WHY: read before migrations run, so the table may not exist yet. `retired` is written only on the
// machine an installation went back from, and closes that copy as a release closes the source.
pub async fn unresolved_release(db: &LocalDb) -> DbResult<Option<String>> {
    let journaled = db
        .query_opt(
            "SELECT 1 FROM sqlite_schema \
             WHERE type = 'table' AND name = 'installation_move_events'",
            (),
            |row| row.i64(0),
        )
        .await?
        .is_some();
    if !journaled {
        return Ok(None);
    }
    let steps = db
        .query_all(
            "SELECT move_id, act FROM installation_move_events \
             WHERE act IN ('released','retired','lifted','overridden') ORDER BY rowid",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await?;
    let mut standing = Vec::new();
    for (move_id, act) in steps {
        standing.retain(|released| *released != move_id);
        if !MoveAct::parse(&act).is_some_and(MoveAct::closes_release) {
            standing.push(move_id);
        }
    }
    Ok(standing.pop())
}

#[cfg(any(test, feature = "test-utils"))]
pub fn fixture_event(move_id: &str, act: MoveAct) -> MoveEvent {
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceTransport, CredentialRef, VerificationMethod,
        VerificationRecord, VerificationStatus, VerificationStrength,
    };
    let principal = PrincipalRef::Machine {
        device_id: "test-device".into(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::DesktopCredential,
        VerificationStatus::Verified,
        None,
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
    MoveEvent {
        id: uuid::Uuid::new_v4().to_string(),
        move_id: move_id.to_string(),
        act,
        appearance: AppearanceSnapshot::new(principal.clone(), evidence, Vec::new(), None).unwrap(),
        principal,
        detail: serde_json::json!({}),
        at: 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_release_stands_until_it_is_lifted() {
        let db = crate::storage::migrated_test_db("installation-moves").await;
        assert_eq!(unresolved_release(&db).await.unwrap(), None);
        let mut written = Vec::new();
        for (move_id, act, standing) in [
            ("move-1", MoveAct::Approved, None),
            ("move-1", MoveAct::Released, Some("move-1")),
            ("move-1", MoveAct::Retired, Some("move-1")),
            ("move-1", MoveAct::Lifted, None),
            ("move-2", MoveAct::Released, Some("move-2")),
        ] {
            let event = fixture_event(move_id, act);
            record(&db, &event).await.unwrap();
            written.push(event);
            assert_eq!(unresolved_release(&db).await.unwrap().as_deref(), standing);
        }
        assert_eq!(list(&db, "move-1").await.unwrap(), written[..4]);
        for sql in [
            "UPDATE installation_move_events SET act = 'lifted'",
            "DELETE FROM installation_move_events",
        ] {
            assert!(db
                .execute(sql, ())
                .await
                .unwrap_err()
                .to_string()
                .contains("append-only"));
        }
    }

    #[tokio::test]
    async fn a_lift_or_an_override_clears_only_the_release_of_its_own_move() {
        let db = crate::storage::migrated_test_db("installation-move-lifts").await;
        for (move_id, act, standing) in [
            ("move-1", MoveAct::Released, Some("move-1")),
            ("move-0", MoveAct::Lifted, Some("move-1")),
            ("move-2", MoveAct::Released, Some("move-2")),
            ("move-2", MoveAct::Lifted, Some("move-1")),
            ("move-2", MoveAct::Lifted, Some("move-1")),
            ("move-1", MoveAct::Lifted, None),
            ("move-3", MoveAct::Lifted, None),
            ("move-3", MoveAct::Released, Some("move-3")),
            ("move-4", MoveAct::Retired, Some("move-4")),
            ("move-3", MoveAct::Overridden, Some("move-4")),
            ("move-4", MoveAct::Overridden, None),
        ] {
            record(&db, &fixture_event(move_id, act)).await.unwrap();
            assert_eq!(
                unresolved_release(&db).await.unwrap().as_deref(),
                standing,
                "after {move_id} {act:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_database_without_the_journal_has_no_release() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("empty.turso.db"))
            .await
            .unwrap();
        assert_eq!(unresolved_release(&db).await.unwrap(), None);
    }
}
