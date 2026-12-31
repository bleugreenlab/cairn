use std::collections::{HashMap, HashSet};

use crate::push::{direct_message_id_from_key, direct_push_key, turn_run_went_live, Wake};
use crate::storage::{DbResult, RowExt, TrackedConnection};
use cairn_db::turso::{Row, Value};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnPlace {
    pub session_id: String,
    pub sequence: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unproven {
    NoRecord,
    ClientRecipient,
    NoRecipientJob,
    LaunchNeverStarted,
}

impl Unproven {
    pub fn describe(self) -> &'static str {
        match self {
            Self::NoRecord => "no delivery record",
            Self::ClientRecipient => "a client's reads are not recorded",
            Self::NoRecipientJob => "the recipient was not recorded",
            Self::LaunchNeverStarted => "its launch ended without starting",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredReceipt {
    Delivered {
        at: Option<i64>,
        turn: Option<TurnPlace>,
    },
    AwaitingLaunch,
    Queued {
        since: i64,
        passive: bool,
    },
    Retired {
        reason: String,
    },
    Unknown(Unproven),
}

impl StoredReceipt {
    fn rank(&self) -> u8 {
        match self {
            Self::Delivered { .. } => 0,
            Self::AwaitingLaunch => 1,
            Self::Queued { .. } => 2,
            Self::Retired { .. } => 3,
            Self::Unknown(_) => 4,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecipientReceipt {
    pub job_id: Option<String>,
    pub receipt: StoredReceipt,
}

struct StoredPush {
    recipient: String,
    key: String,
    wake: Option<Wake>,
    created_at: i64,
    stamped: bool,
    retirement_reason: Option<String>,
    event_at: Option<i64>,
    turn_id: Option<String>,
    turn_state: Option<String>,
    turn_start_reason: Option<String>,
    turn_started: bool,
    turn: Option<TurnPlace>,
}

impl StoredPush {
    fn from_row(row: &Row) -> DbResult<Self> {
        Ok(Self {
            recipient: row.text(0)?,
            key: row.text(1)?,
            wake: Wake::from_db(&row.text(2)?),
            created_at: row.i64(3)?,
            stamped: row.opt_text(4)?.is_some(),
            retirement_reason: row.opt_text(5)?,
            event_at: row.opt_i64(6)?,
            turn_id: row.opt_text(7)?,
            turn_state: row.opt_text(8)?,
            turn_start_reason: row.opt_text(9)?,
            turn_started: row.opt_i64(10)?.is_some(),
            turn: match (row.opt_text(11)?, row.opt_i64(12)?) {
                (Some(session_id), Some(sequence)) => Some(TurnPlace {
                    session_id,
                    sequence,
                }),
                _ => None,
            },
        })
    }

    async fn receipt(&self, conn: &TrackedConnection) -> DbResult<StoredReceipt> {
        if self.stamped {
            return self.stamped_receipt(conn).await;
        }
        Ok(match &self.retirement_reason {
            Some(reason) => StoredReceipt::Retired {
                reason: reason.clone(),
            },
            None => StoredReceipt::Queued {
                since: self.created_at,
                passive: self.wake == Some(Wake::Passive),
            },
        })
    }

    async fn stamped_receipt(&self, conn: &TrackedConnection) -> DbResult<StoredReceipt> {
        let delivered = StoredReceipt::Delivered {
            at: self.event_at,
            turn: self.turn.clone(),
        };
        let (Some(turn_id), Some(state)) = (&self.turn_id, &self.turn_state) else {
            return Ok(delivered);
        };
        // WHY: a queued launch holds its deliveries stamped until a process takes the turn,
        // so a stamp alone does not prove delivery.
        let unproven = match state.as_str() {
            "pending" => StoredReceipt::AwaitingLaunch,
            "running" if self.turn_start_reason.as_deref() == Some("retry") => {
                StoredReceipt::AwaitingLaunch
            }
            "cancelled" | "failed" | "interrupted" if !self.turn_started => {
                StoredReceipt::Unknown(Unproven::LaunchNeverStarted)
            }
            _ => return Ok(delivered),
        };
        Ok(if turn_run_went_live(conn, turn_id).await? {
            delivered
        } else {
            unproven
        })
    }
}

const PUSH_COLUMNS: &str =
    "SELECT p.recipient, p.key, p.wake, p.created_at, p.delivered_event_id, p.retirement_reason,
            e.created_at, t.id, t.state, t.start_reason, t.started_at, t.session_id, t.sequence
       FROM attention_pushes p
       LEFT JOIN events e ON e.id = p.delivered_event_id
       LEFT JOIN turns t ON t.id = e.turn_id";

fn pushes_by_key_sql(n: usize) -> String {
    format!(
        "{PUSH_COLUMNS} WHERE p.key IN ({})",
        cairn_db::sql::placeholders(n)
    )
}

fn pushes_by_prefix_sql() -> String {
    format!("{PUSH_COLUMNS} WHERE p.key >= ?1 AND p.key < ?2")
}

fn recipients_sql(n: usize) -> String {
    format!(
        "SELECT message_id, position, recipient_job_id, recipient_client_id
           FROM message_recipients WHERE message_id IN ({})",
        cairn_db::sql::placeholders(n)
    )
}

fn stored_keys(message_id: &str) -> Vec<String> {
    let key = direct_push_key(message_id, None);
    let canonical = cairn_uri::canonicalize_uri_identity(&key);
    if canonical == key {
        vec![key]
    } else {
        vec![canonical, key]
    }
}

type Found = HashMap<(String, String), StoredReceipt>;

async fn keep_strongest(
    conn: &TrackedConnection,
    found: &mut Found,
    message_id: &str,
    push: StoredPush,
) -> DbResult<()> {
    let receipt = push.receipt(conn).await?;
    let slot = (message_id.to_string(), push.recipient);
    if found
        .get(&slot)
        .is_none_or(|held| receipt.rank() < held.rank())
    {
        found.insert(slot, receipt);
    }
    Ok(())
}

async fn read_pushes(
    conn: &TrackedConnection,
    sql: &str,
    binds: Vec<Value>,
) -> DbResult<Vec<StoredPush>> {
    let mut rows = conn.query(sql, binds).await?;
    let mut pushes = Vec::new();
    while let Some(row) = rows.next().await? {
        pushes.push(StoredPush::from_row(&row)?);
    }
    Ok(pushes)
}

pub async fn load_receipts_conn(
    conn: &TrackedConnection,
    message_ids: &[String],
) -> DbResult<HashMap<String, Vec<RecipientReceipt>>> {
    let mut recipients = Vec::new();
    for chunk in message_ids.chunks(cairn_db::sql::IN_LIST_CHUNK) {
        let binds: Vec<Value> = chunk.iter().cloned().map(Value::Text).collect();
        let mut rows = conn.query(&recipients_sql(chunk.len()), binds).await?;
        while let Some(row) = rows.next().await? {
            recipients.push((
                row.text(0)?,
                row.i64(1)?,
                row.opt_text(2)?,
                row.opt_text(3)?.is_some(),
            ));
        }
    }
    recipients.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));

    let addressed: HashSet<&str> = recipients
        .iter()
        .filter(|(_, _, job, _)| job.is_some())
        .map(|(message, ..)| message.as_str())
        .collect();
    let messages_by_key: HashMap<String, &str> = addressed
        .iter()
        .flat_map(|message| {
            stored_keys(message)
                .into_iter()
                .map(move |key| (key, *message))
        })
        .collect();
    let keys: Vec<String> = messages_by_key.keys().cloned().collect();
    let mut found = Found::new();
    for chunk in keys.chunks(cairn_db::sql::IN_LIST_CHUNK) {
        let binds = chunk.iter().cloned().map(Value::Text).collect();
        for push in read_pushes(conn, &pushes_by_key_sql(chunk.len()), binds).await? {
            if let Some(message) = messages_by_key.get(&push.key) {
                keep_strongest(conn, &mut found, message, push).await?;
            }
        }
    }

    let unmatched: HashSet<&str> = recipients
        .iter()
        .filter_map(|(message, _, job, _)| {
            let slot = (message.clone(), job.clone()?);
            (!found.contains_key(&slot)).then_some(message.as_str())
        })
        .collect();
    for message in unmatched {
        for key in stored_keys(message) {
            let carrier = direct_message_id_from_key(&key).map(str::to_string);
            let binds = vec![
                Value::Text(format!("{key}:")),
                Value::Text(format!("{key};")),
            ];
            for push in read_pushes(conn, &pushes_by_prefix_sql(), binds).await? {
                if direct_message_id_from_key(&push.key) == carrier.as_deref() {
                    keep_strongest(conn, &mut found, message, push).await?;
                }
            }
        }
    }

    let mut receipts: HashMap<String, Vec<RecipientReceipt>> = HashMap::new();
    for (message, _, job_id, client) in recipients {
        let receipt = match &job_id {
            Some(job) => found
                .get(&(message.clone(), job.clone()))
                .cloned()
                .unwrap_or(StoredReceipt::Unknown(Unproven::NoRecord)),
            None if client => StoredReceipt::Unknown(Unproven::ClientRecipient),
            None => StoredReceipt::Unknown(Unproven::NoRecipientJob),
        };
        receipts
            .entry(message)
            .or_default()
            .push(RecipientReceipt { job_id, receipt });
    }
    Ok(receipts)
}

pub async fn turn_uri_conn(
    conn: &TrackedConnection,
    job_id: &str,
    turn: &TurnPlace,
) -> DbResult<Option<String>> {
    let numbers = cairn_db::storage::address_lookup::job_turn_numbers(conn, job_id).await?;
    let Some(number) = numbers.number(&turn.session_id, turn.sequence) else {
        return Ok(None);
    };
    Ok(cairn_db::lineage::home_uri_for_job_conn(conn, job_id)
        .await?
        .map(|home| format!("{home}/chat/turn/{number}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::LocalDb;
    use cairn_db::turso::params;

    const SEED: &str = "
        INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
        INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
          VALUES('p','w','P','proj','/tmp/p',1,1);
        INSERT INTO jobs(id,project_id,status,created_at,updated_at)
          VALUES('a','p','running',1,1),('b','p','running',1,1);
        INSERT INTO sessions(id,job_id,status,created_at,updated_at) VALUES('s','a','active',1,1);
        INSERT INTO runs(id,project_id,job_id,status,session_id,created_at,updated_at,started_at)
          VALUES('live','p','a','live','s',1,1,5),('waiting','p','a','live','s',1,1,NULL);";

    async fn seeded(name: &str) -> LocalDb {
        let db = cairn_db::storage::migrated_test_db(name).await;
        db.execute_script(SEED).await.unwrap();
        db
    }

    async fn message(db: &LocalDb, id: &str, job: Option<&str>, client: Option<&str>) {
        db.execute(
            "INSERT INTO messages(id,channel_type,sender_name,content,created_at)
             VALUES(?1,'direct','peer','x',10)",
            (id,),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO message_recipients(message_id,position,recipient_job_id,created_at,recipient_client_id)
             VALUES(?1,0,?2,10,?3)",
            params![id, job, client],
        )
        .await
        .unwrap();
    }

    async fn push(db: &LocalDb, key: &str, job: &str, wake: &str, event: Option<&str>) {
        db.execute(
            "INSERT INTO attention_pushes(id,recipient,content_ref,wake,boundary,key,created_at,delivered_event_id)
             VALUES(?1 || ?2,?2,'ref',?3,'event',?1,20,?4)",
            params![key, job, wake, event],
        )
        .await
        .unwrap();
    }

    async fn carried(
        db: &LocalDb,
        id: &str,
        sequence: i64,
        turn: (&str, &str, Option<i64>),
        run: &str,
    ) {
        let (state, reason, started) = turn;
        db.execute(
            "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,started_at,created_at,updated_at)
             VALUES('turn-' || ?1,'s',?2,'a',?3,?4,?5,?6,1,1)",
            params![id, run, sequence, state, reason, started],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,created_at,turn_id)
             VALUES('event-' || ?1,?2,'s',?3,30,'attention:delivery','{}',30,'turn-' || ?1)",
            params![id, run, sequence],
        )
        .await
        .unwrap();
        message(db, id, Some("a"), None).await;
        push(
            db,
            &format!("direct:{id}"),
            "a",
            "wake",
            Some(&format!("event-{id}")),
        )
        .await;
    }

    async fn receipt(db: &LocalDb, id: &str) -> StoredReceipt {
        let id = id.to_string();
        db.read(move |conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut loaded = load_receipts_conn(conn, std::slice::from_ref(&id)).await?;
                Ok(loaded.remove(&id).unwrap().remove(0).receipt)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_stamp_is_delivery_only_once_its_launch_reached_a_process() {
        let db = seeded("receipt-stamps.db").await;
        let delivered = |sequence| StoredReceipt::Delivered {
            at: Some(30),
            turn: Some(TurnPlace {
                session_id: "s".into(),
                sequence,
            }),
        };
        for (id, sequence, turn, run, expected) in [
            (
                "done",
                1,
                ("complete", "initial", Some(5)),
                "live",
                delivered(1),
            ),
            (
                "held",
                2,
                ("pending", "initial", None),
                "waiting",
                StoredReceipt::AwaitingLaunch,
            ),
            (
                "taken",
                3,
                ("pending", "initial", None),
                "live",
                delivered(3),
            ),
            (
                "retry",
                4,
                ("running", "retry", Some(5)),
                "waiting",
                StoredReceipt::AwaitingLaunch,
            ),
            (
                "never",
                5,
                ("cancelled", "initial", None),
                "waiting",
                StoredReceipt::Unknown(Unproven::LaunchNeverStarted),
            ),
            (
                "cut",
                6,
                ("cancelled", "initial", Some(5)),
                "live",
                delivered(6),
            ),
        ] {
            carried(&db, id, sequence, turn, run).await;
            assert_eq!(receipt(&db, id).await, expected, "{id}");
        }

        message(&db, "gone", Some("a"), None).await;
        push(&db, "direct:gone", "a", "wake", Some("deleted-event")).await;
        assert_eq!(
            receipt(&db, "gone").await,
            StoredReceipt::Delivered {
                at: None,
                turn: None
            }
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_unstamped_or_missing_push_never_reads_as_delivered() {
        let db = seeded("receipt-unstamped.db").await;
        let queued = |passive| StoredReceipt::Queued { since: 20, passive };
        for (id, job, client) in [
            ("woken", Some("a"), None),
            ("quiet", Some("a"), None),
            ("resolved", Some("a"), None),
            ("absent", Some("a"), None),
            ("other-job", Some("a"), None),
            ("client", None, Some("client-1")),
            ("legacy", None, None),
        ] {
            message(&db, id, job, client).await;
        }
        push(&db, "direct:woken", "a", "wake", None).await;
        push(&db, "direct:quiet", "a", "passive", None).await;
        push(&db, "direct:resolved", "a", "wake", None).await;
        push(&db, "direct:other-job", "b", "wake", None).await;
        db.execute(
            "UPDATE attention_pushes SET retired_at=40, retirement_reason='review_resolved' WHERE key='direct:resolved'",
            (),
        )
        .await
        .unwrap();
        for (id, expected) in [
            ("woken", queued(false)),
            ("quiet", queued(true)),
            (
                "resolved",
                StoredReceipt::Retired {
                    reason: "review_resolved".into(),
                },
            ),
            ("absent", StoredReceipt::Unknown(Unproven::NoRecord)),
            ("other-job", StoredReceipt::Unknown(Unproven::NoRecord)),
            ("client", StoredReceipt::Unknown(Unproven::ClientRecipient)),
            ("legacy", StoredReceipt::Unknown(Unproven::NoRecipientJob)),
        ] {
            assert_eq!(receipt(&db, id).await, expected, "{id}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_suffixed_key_belongs_to_its_own_message_only() {
        let db = seeded("receipt-suffixes.db").await;
        message(&db, "m", Some("a"), None).await;
        message(&db, "m-2", Some("a"), None).await;
        message(&db, "m:part", Some("a"), None).await;
        push(&db, "direct:m-2", "a", "wake", None).await;
        push(&db, "direct:m:part:input_message:i", "a", "passive", None).await;
        assert_eq!(
            receipt(&db, "m").await,
            StoredReceipt::Unknown(Unproven::NoRecord)
        );
        assert_eq!(
            receipt(&db, "m:part").await,
            StoredReceipt::Queued {
                since: 20,
                passive: true
            }
        );
        push(&db, "direct:m:operator_message:o", "a", "wake", None).await;
        assert_eq!(
            receipt(&db, "m").await,
            StoredReceipt::Queued {
                since: 20,
                passive: false
            }
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn receipts_load_through_indexes() {
        let db = seeded("receipt-plans.db").await;
        let text = |values: &[&str]| -> Vec<Value> {
            values
                .iter()
                .map(|value| Value::Text((*value).into()))
                .collect()
        };
        for sql in [pushes_by_key_sql(2), pushes_by_prefix_sql()] {
            let plan =
                cairn_db::storage::query_plan(&db, &sql, text(&["direct:a", "direct:b"])).await;
            assert!(plan.contains("idx_attention_pushes_key"), "{plan}");
            assert!(!plan.contains("SCAN"), "{plan}");
        }
        let plan = cairn_db::storage::query_plan(&db, &recipients_sql(2), text(&["a", "b"])).await;
        assert!(!plan.contains("SCAN"), "{plan}");
    }
}
