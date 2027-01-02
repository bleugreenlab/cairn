use serde::{Deserialize, Serialize};

use super::security_key_ceremonies::lower_hex;
use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::{Row, Value};

const ID_PREFIX: &str = "bxs_";

macro_rules! text_enum {
    ($name:ident { $($variant:ident => $text:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        pub enum $name { $($variant),+ }

        impl $name {
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $text),+ }
            }

            fn parse(text: &str) -> DbResult<Self> {
                match text {
                    $($text => Ok(Self::$variant),)+
                    other => Err(DbError::internal(format!("unreadable box setup value {other}"))),
                }
            }
        }
    };
}

text_enum!(SetupState {
    Waiting => "waiting",
    Paired => "paired",
    Approved => "approved",
    Proceeding => "proceeding",
    Installed => "installed",
    Ticketed => "ticketed",
    Joined => "joined",
    Closed => "closed",
});

text_enum!(ClosedReason {
    Cancelled => "cancelled",
    Expired => "expired",
    Idle => "idle",
    ClockWentBack => "clock_went_back",
    HostRestarted => "host_restarted",
    CustodyLost => "custody_lost",
    RecordMismatch => "record_mismatch",
    ApprovalMismatch => "approval_mismatch",
    RemovalMismatch => "removal_mismatch",
    ChangeRefused => "change_refused",
});

text_enum!(ChallengeFor {
    Install => "install",
    Join => "join",
});

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BoxSetup {
    pub id: String,
    pub revision: u64,
    pub state: SetupState,
    pub closed_reason: Option<ClosedReason>,
    pub box_pin: Option<[u8; 32]>,
    pub stick_id: String,
    pub other_box_tried: bool,
    pub removal_asked_at_ms: Option<i64>,
    pub removal_seen_at_ms: Option<i64>,
    pub act_json: Option<String>,
    pub ceremony_id: Option<String>,
    pub executor_id: Option<String>,
    pub replaces_executor_id: Option<String>,
    pub removal_json: Option<String>,
    pub connected_at_ms: Option<i64>,
    pub connection: Option<u64>,
    pub created_at_ms: i64,
    pub expires_at_ms: i64,
    pub box_challenge: Option<[u8; 32]>,
    pub box_challenge_for: Option<ChallengeFor>,
    pub removal_asked_boot_ms: Option<i64>,
    pub approval_accepted: bool,
    pub approval_keys_digest: [u8; 32],
    pub closed_from: Option<SetupState>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the {field} must be {min} to {max} characters without a zero byte")]
pub struct DoesNotFit {
    pub field: &'static str,
    pub min: usize,
    pub max: usize,
}

impl BoxSetup {
    pub fn new(
        stick_id: String,
        now_ms: i64,
        expires_at_ms: i64,
        approval_keys_digest: [u8; 32],
    ) -> Self {
        let mut bytes = [0u8; 16];
        rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut bytes);
        Self {
            id: format!("{ID_PREFIX}{}", lower_hex(&bytes)),
            revision: 1,
            state: SetupState::Waiting,
            closed_reason: None,
            box_pin: None,
            stick_id,
            other_box_tried: false,
            removal_asked_at_ms: None,
            removal_seen_at_ms: None,
            act_json: None,
            ceremony_id: None,
            executor_id: None,
            replaces_executor_id: None,
            removal_json: None,
            connected_at_ms: None,
            connection: None,
            created_at_ms: now_ms,
            expires_at_ms,
            box_challenge: None,
            box_challenge_for: None,
            removal_asked_boot_ms: None,
            approval_accepted: false,
            approval_keys_digest,
            closed_from: None,
        }
    }

    // WHY: these repeat the table's own length checks, which are reached only after the sealed file has been written.
    pub fn check(&self) -> Result<(), DoesNotFit> {
        for (field, text, min, max) in [
            ("act", &self.act_json, 2, 65_536),
            ("executor id", &self.executor_id, 1, 200),
            ("replaced executor id", &self.replaces_executor_id, 1, 200),
            ("removal order", &self.removal_json, 2, 8192),
        ] {
            let fits = text.as_ref().is_none_or(|text| {
                !text.contains('\0') && (min..=max).contains(&text.chars().count())
            });
            if !fits {
                return Err(DoesNotFit { field, min, max });
            }
        }
        Ok(())
    }

    pub fn close(&mut self, reason: ClosedReason) {
        self.closed_from = Some(self.state);
        self.state = SetupState::Closed;
        self.closed_reason = Some(reason);
    }
}

const COLUMNS: &str = "id,revision,state,closed_reason,box_pin,stick_id,other_box_tried,\
     removal_asked_at_ms,removal_seen_at_ms,act_json,ceremony_id,executor_id,\
     replaces_executor_id,removal_json,connected_at_ms,connection,created_at_ms,\
     expires_at_ms,box_challenge,box_challenge_for,removal_asked_boot_ms,approval_accepted,\
     approval_keys_digest,closed_from";

fn unreadable() -> DbError {
    DbError::internal("unreadable box setup")
}

fn bytes(text: &str) -> DbResult<[u8; 32]> {
    if text.len() != 64 || !text.is_ascii() {
        return Err(unreadable());
    }
    let mut bytes = [0; 32];
    for (byte, digits) in bytes.iter_mut().zip(text.as_bytes().as_chunks::<2>().0) {
        *byte = std::str::from_utf8(digits)
            .ok()
            .and_then(|digits| u8::from_str_radix(digits, 16).ok())
            .ok_or_else(unreadable)?;
    }
    Ok(bytes)
}

fn setup(row: &Row) -> DbResult<BoxSetup> {
    Ok(BoxSetup {
        id: row.text(0)?,
        revision: u64::try_from(row.i64(1)?).map_err(|_| unreadable())?,
        state: SetupState::parse(&row.text(2)?)?,
        closed_reason: row
            .opt_text(3)?
            .map(|reason| ClosedReason::parse(&reason))
            .transpose()?,
        box_pin: row.opt_text(4)?.map(|text| bytes(&text)).transpose()?,
        stick_id: row.text(5)?,
        other_box_tried: row.i64(6)? != 0,
        removal_asked_at_ms: row.opt_i64(7)?,
        removal_seen_at_ms: row.opt_i64(8)?,
        act_json: row.opt_text(9)?,
        ceremony_id: row.opt_text(10)?,
        executor_id: row.opt_text(11)?,
        replaces_executor_id: row.opt_text(12)?,
        removal_json: row.opt_text(13)?,
        connected_at_ms: row.opt_i64(14)?,
        connection: row
            .opt_i64(15)?
            .map(u64::try_from)
            .transpose()
            .map_err(|_| unreadable())?,
        created_at_ms: row.i64(16)?,
        expires_at_ms: row.i64(17)?,
        box_challenge: row.opt_text(18)?.map(|text| bytes(&text)).transpose()?,
        box_challenge_for: row
            .opt_text(19)?
            .map(|kind| ChallengeFor::parse(&kind))
            .transpose()?,
        removal_asked_boot_ms: row.opt_i64(20)?,
        approval_accepted: row.i64(21)? != 0,
        approval_keys_digest: bytes(&row.text(22)?)?,
        closed_from: row
            .opt_text(23)?
            .map(|state| SetupState::parse(&state))
            .transpose()?,
    })
}

fn values(setup: &BoxSetup) -> DbResult<Vec<Value>> {
    let text = |value: &Option<String>| value.clone().map_or(Value::Null, Value::Text);
    let integer = |value: Option<i64>| value.map_or(Value::Null, Value::Integer);
    let connection = setup
        .connection
        .map(i64::try_from)
        .transpose()
        .map_err(|_| unreadable())?;
    Ok(vec![
        Value::Text(setup.id.clone()),
        Value::Integer(i64::try_from(setup.revision).map_err(|_| unreadable())?),
        Value::Text(setup.state.as_str().into()),
        setup
            .closed_reason
            .map_or(Value::Null, |reason| Value::Text(reason.as_str().into())),
        setup
            .box_pin
            .map_or(Value::Null, |pin| Value::Text(lower_hex(&pin))),
        Value::Text(setup.stick_id.clone()),
        Value::Integer(i64::from(setup.other_box_tried)),
        integer(setup.removal_asked_at_ms),
        integer(setup.removal_seen_at_ms),
        text(&setup.act_json),
        text(&setup.ceremony_id),
        text(&setup.executor_id),
        text(&setup.replaces_executor_id),
        text(&setup.removal_json),
        integer(setup.connected_at_ms),
        integer(connection),
        Value::Integer(setup.created_at_ms),
        Value::Integer(setup.expires_at_ms),
        setup
            .box_challenge
            .map_or(Value::Null, |challenge| Value::Text(lower_hex(&challenge))),
        setup
            .box_challenge_for
            .map_or(Value::Null, |kind| Value::Text(kind.as_str().into())),
        integer(setup.removal_asked_boot_ms),
        Value::Integer(i64::from(setup.approval_accepted)),
        Value::Text(lower_hex(&setup.approval_keys_digest)),
        setup
            .closed_from
            .map_or(Value::Null, |state| Value::Text(state.as_str().into())),
    ])
}

pub async fn insert(db: &LocalDb, new: &BoxSetup) -> DbResult<()> {
    let values = values(new)?;
    db.write(move |conn| {
        let values = values.clone();
        Box::pin(async move {
            conn.execute(
                &format!(
                    "INSERT INTO box_setups({COLUMNS}) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,\
                     ?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24)"
                ),
                values,
            )
            .await?;
            Ok(())
        })
    })
    .await
}

pub async fn advance(db: &LocalDb, next: &BoxSetup) -> DbResult<bool> {
    if next.revision < 2 {
        return Err(DbError::internal(
            "a box setup advances from a stored revision",
        ));
    }
    let values = values(next)?;
    db.write(move |conn| {
        let values = values.clone();
        Box::pin(async move { advance_conn(conn, values).await })
    })
    .await
}

async fn advance_conn(conn: &TrackedConnection, values: Vec<Value>) -> DbResult<bool> {
    let changed = conn
        .execute(
            "UPDATE box_setups SET revision=?2,state=?3,closed_reason=?4,box_pin=?5,\
             other_box_tried=?7,removal_asked_at_ms=?8,removal_seen_at_ms=?9,act_json=?10,\
             ceremony_id=?11,executor_id=?12,replaces_executor_id=?13,removal_json=?14,\
             connected_at_ms=?15,connection=?16,expires_at_ms=?18,box_challenge=?19,\
             box_challenge_for=?20,removal_asked_boot_ms=?21,approval_accepted=?22,closed_from=?24 \
             WHERE id=?1 AND revision=?2-1 AND state<>'closed' AND stick_id=?6 AND created_at_ms=?17 \
             AND approval_keys_digest=?23",
            values,
        )
        .await?;
    Ok(changed == 1)
}

pub async fn close(db: &LocalDb, id: &str, revision: u64, reason: ClosedReason) -> DbResult<bool> {
    let id = id.to_owned();
    let revision = i64::try_from(revision).map_err(|_| unreadable())?;
    db.write(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            let changed = conn
                .execute(
                    "UPDATE box_setups SET closed_from=state,state='closed',closed_reason=?3 \
                     WHERE id=?1 AND revision=?2 AND state<>'closed'",
                    vec![
                        Value::Text(id),
                        Value::Integer(revision),
                        Value::Text(reason.as_str().into()),
                    ],
                )
                .await?;
            Ok(changed == 1)
        })
    })
    .await
}

pub async fn get(db: &LocalDb, id: &str) -> DbResult<Option<BoxSetup>> {
    db.query_opt(
        format!("SELECT {COLUMNS} FROM box_setups WHERE id=?1"),
        (id.to_owned(),),
        setup,
    )
    .await
}

pub async fn open(db: &LocalDb) -> DbResult<Vec<BoxSetup>> {
    db.query_all(
        format!(
            "SELECT {COLUMNS} FROM box_setups WHERE state NOT IN ('closed','joined') \
             ORDER BY created_at_ms,id"
        ),
        (),
        setup,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{migrated_test_db, names_protected_table};

    fn paired(from: &BoxSetup) -> BoxSetup {
        BoxSetup {
            revision: from.revision + 1,
            state: SetupState::Paired,
            box_pin: Some([0xab; 32]),
            connected_at_ms: Some(1500),
            connection: Some(2),
            box_challenge: Some([0xcd; 32]),
            box_challenge_for: Some(ChallengeFor::Join),
            removal_asked_boot_ms: Some(7),
            approval_accepted: true,
            ..from.clone()
        }
    }

    #[tokio::test]
    async fn applying_one_change_twice_changes_nothing_the_second_time() {
        let db = migrated_test_db("box-setups-advance").await;
        let first = BoxSetup::new("stick".into(), 1000, 9000, [7; 32]);
        insert(&db, &first).await.unwrap();
        assert_eq!(get(&db, &first.id).await.unwrap(), Some(first.clone()));

        let second = paired(&first);
        assert!(advance(&db, &second).await.unwrap());
        assert_eq!(get(&db, &first.id).await.unwrap(), Some(second.clone()));
        assert!(!advance(&db, &second).await.unwrap());
        let skipped = BoxSetup {
            revision: 4,
            ..second.clone()
        };
        assert!(!advance(&db, &skipped).await.unwrap());
        assert_eq!(get(&db, &first.id).await.unwrap(), Some(second));
    }

    #[tokio::test]
    async fn a_closed_setup_stays_closed() {
        let db = migrated_test_db("box-setups-closed").await;
        let first = BoxSetup::new("stick".into(), 1000, 9000, [7; 32]);
        insert(&db, &first).await.unwrap();
        assert!(advance(&db, &paired(&first)).await.unwrap());
        let stored = get(&db, &first.id).await.unwrap().unwrap();

        assert!(!close(&db, &first.id, 1, ClosedReason::Cancelled)
            .await
            .unwrap());
        assert!(close(&db, &first.id, 2, ClosedReason::Cancelled)
            .await
            .unwrap());
        assert!(!close(&db, &first.id, 2, ClosedReason::Expired)
            .await
            .unwrap());
        assert!(!advance(
            &db,
            &BoxSetup {
                revision: 3,
                ..stored
            }
        )
        .await
        .unwrap());
        assert!(open(&db).await.unwrap().is_empty());
        let closed = get(&db, &first.id).await.unwrap().unwrap();
        assert_eq!(closed.closed_reason, Some(ClosedReason::Cancelled));
        assert_eq!(closed.closed_from, Some(SetupState::Paired));
    }

    #[tokio::test]
    async fn a_row_cannot_claim_an_approval_or_pairing_it_does_not_name() {
        let db = migrated_test_db("box-setups-shape").await;
        for state in [SetupState::Paired, SetupState::Approved, SetupState::Closed] {
            let mut wrong = BoxSetup::new("stick".into(), 1000, 9000, [7; 32]);
            wrong.state = state;
            if state == SetupState::Approved {
                wrong.box_pin = Some([1; 32]);
                wrong.connected_at_ms = Some(1000);
                wrong.connection = Some(1);
            }
            assert!(insert(&db, &wrong).await.is_err(), "{}", state.as_str());
        }
    }

    #[tokio::test]
    async fn the_check_agrees_with_the_table_at_every_limit() {
        type Field = fn(&mut BoxSetup) -> &mut Option<String>;
        let db = migrated_test_db("box-setups-limits").await;
        let fields: [(Field, usize, usize); 4] = [
            (|row| &mut row.act_json, 2, 65_536),
            (|row| &mut row.executor_id, 1, 200),
            (|row| &mut row.replaces_executor_id, 1, 200),
            (|row| &mut row.removal_json, 2, 8192),
        ];
        for (field, min, max) in fields {
            for letter in ["x", "\u{e9}", "\u{1f600}"] {
                for (length, fits) in [(min - 1, false), (min, true), (max, true), (max + 1, false)]
                {
                    let mut row = BoxSetup::new("stick".into(), 1000, 9000, [7; 32]);
                    row.replaces_executor_id = Some("old".into());
                    row.removal_json = Some("{}".into());
                    *field(&mut row) = Some(letter.repeat(length));
                    assert_eq!(row.check().is_ok(), fits, "{letter} {length}");
                    let stored = insert(&db, &row).await;
                    assert_eq!(stored.is_ok(), fits, "{letter} {length}");
                    if let Err(error) = stored {
                        assert!(error.is_constraint(), "{error}");
                    }
                }
            }
            let mut row = BoxSetup::new("stick".into(), 1000, 9000, [7; 32]);
            for with_zero in ["\0", "\0abc", "abc\0"] {
                *field(&mut row) = Some(with_zero.into());
                assert!(row.check().is_err());
            }
        }
    }

    #[test]
    fn generic_reads_refuse_the_table() {
        assert_eq!(
            names_protected_table("SELECT act_json FROM Box_Setups"),
            Some("box_setups")
        );
    }
}
