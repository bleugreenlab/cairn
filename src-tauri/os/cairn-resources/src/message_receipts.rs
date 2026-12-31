use std::collections::HashMap;

use cairn_attention::receipts::{
    load_receipts_conn, turn_uri_conn, RecipientReceipt, StoredReceipt, TurnPlace,
};
use cairn_core::messages::delivery::{delivery_refusal, DeliveryRefusal};
use cairn_db::storage::LocalDb;

pub(super) enum Receipt {
    Stored(StoredReceipt),
    Refused(DeliveryRefusal),
}

pub(super) struct MessageReceipt {
    job_id: Option<String>,
    receipt: Receipt,
}

impl MessageReceipt {
    fn state(&self) -> &'static str {
        match &self.receipt {
            Receipt::Refused(_) => "refused",
            Receipt::Stored(StoredReceipt::Delivered { .. }) => "delivered",
            Receipt::Stored(StoredReceipt::AwaitingLaunch | StoredReceipt::Queued { .. }) => {
                "queued"
            }
            Receipt::Stored(StoredReceipt::Retired { .. }) => "retired",
            Receipt::Stored(StoredReceipt::Unknown(_)) => "unknown",
        }
    }

    pub(super) async fn describe(&self, db: &LocalDb, now: i64) -> String {
        let state = self.state();
        match &self.receipt {
            Receipt::Refused(refusal) => format!("{state} \u{b7} {}", refusal.describe()),
            Receipt::Stored(StoredReceipt::Delivered { at, turn }) => {
                let at = at
                    .and_then(cairn_core::internal::clock::stamp_with_seconds)
                    .map_or_else(|| " \u{b7} time not recorded".into(), |at| format!(" {at}"));
                let turn = match (&self.job_id, turn) {
                    (Some(job), Some(turn)) => turn_uri(db, job, turn).await,
                    _ => None,
                };
                let turn = turn.map(|uri| format!(" \u{b7} {uri}")).unwrap_or_default();
                format!("{state}{at}{turn}")
            }
            Receipt::Stored(StoredReceipt::AwaitingLaunch) => {
                format!("{state} \u{b7} launch not started")
            }
            Receipt::Stored(StoredReceipt::Queued { since, passive }) => {
                let age = cairn_platform::clock::format_elapsed((now - since).max(0));
                let passive = if *passive { " \u{b7} passive" } else { "" };
                format!("{state} {age}{passive}")
            }
            Receipt::Stored(StoredReceipt::Retired { reason }) => {
                format!("{state} \u{b7} {}", reason.replace('_', " "))
            }
            Receipt::Stored(StoredReceipt::Unknown(why)) => {
                format!("{state} \u{b7} {}", why.describe())
            }
        }
    }
}

async fn turn_uri(db: &LocalDb, job: &str, turn: &TurnPlace) -> Option<String> {
    let (job, turn) = (job.to_string(), turn.clone());
    db.read(move |conn| {
        let (job, turn) = (job.clone(), turn.clone());
        Box::pin(async move { turn_uri_conn(conn, &job, &turn).await })
    })
    .await
    .inspect_err(|error| log::warn!("Could not resolve a receipt's turn: {error}"))
    .ok()
    .flatten()
}

pub(super) async fn load(
    db: &LocalDb,
    message_ids: Vec<String>,
) -> Result<HashMap<String, Vec<MessageReceipt>>, String> {
    let stored = db
        .read(move |conn| {
            let message_ids = message_ids.clone();
            Box::pin(async move { load_receipts_conn(conn, &message_ids).await })
        })
        .await
        .map_err(|error| error.to_string())?;
    let mut refusals: HashMap<String, Option<DeliveryRefusal>> = HashMap::new();
    let mut settled = HashMap::with_capacity(stored.len());
    for (message, recipients) in stored {
        let mut receipts = Vec::with_capacity(recipients.len());
        for RecipientReceipt { job_id, receipt } in recipients {
            let refusal = match (&job_id, &receipt) {
                (Some(job), StoredReceipt::Queued { .. }) => match refusals.get(job) {
                    Some(refusal) => *refusal,
                    None => {
                        let refusal = delivery_refusal(db, job).await?;
                        refusals.insert(job.clone(), refusal);
                        refusal
                    }
                },
                _ => None,
            };
            receipts.push(MessageReceipt {
                job_id,
                receipt: refusal.map_or(Receipt::Stored(receipt), Receipt::Refused),
            });
        }
        settled.insert(message, receipts);
    }
    Ok(settled)
}

pub(super) fn rollup(receipts: &[MessageReceipt]) -> String {
    let counts: Vec<(usize, &str)> = ["delivered", "queued", "refused", "retired", "unknown"]
        .into_iter()
        .map(|state| {
            let count = receipts
                .iter()
                .filter(|receipt| receipt.state() == state)
                .count();
            (count, state)
        })
        .filter(|(count, _)| *count > 0)
        .collect();
    match counts.as_slice() {
        [(count, state)] => format!("{count}/{} {state}", receipts.len()),
        _ => counts
            .iter()
            .map(|(count, state)| format!("{count} {state}"))
            .collect::<Vec<_>>()
            .join(" \u{b7} "),
    }
}
