use crate::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NoticeDelivery {
    Delivered,
    Queued,
    Undeliverable,
    Pending,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnerNotice {
    pub delivery: NoticeDelivery,
    pub reason: Option<String>,
}

pub async fn owner_notice(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
) -> Result<Option<OwnerNotice>, String> {
    db.query_opt(
        "SELECT delivery, reason FROM branch_conflict_episodes
         WHERE project_id=?1 AND branch=?2 AND closed_at IS NULL",
        params![project_id, branch],
        |row| {
            let delivery = match row.text(0)?.as_str() {
                "delivered" => NoticeDelivery::Delivered,
                "queued" => NoticeDelivery::Queued,
                "undeliverable" => NoticeDelivery::Undeliverable,
                _ => NoticeDelivery::Pending,
            };
            Ok(OwnerNotice {
                delivery,
                reason: row.opt_text(1)?,
            })
        },
    )
    .await
    .map_err(|e| e.to_string())
}

pub async fn status(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
) -> Result<Option<String>, String> {
    Ok(owner_notice(db, project_id, branch).await?.map(|notice| {
        let said = match notice.delivery {
            NoticeDelivery::Delivered => "Its owning agent received the conflict notice.",
            NoticeDelivery::Queued => "A conflict notice is queued for its owning agent.",
            NoticeDelivery::Undeliverable => "Its owning agent cannot be resumed.",
            NoticeDelivery::Pending => {
                "Its owning agent has not yet been notified; delivery will be retried."
            }
        };
        match notice.reason {
            Some(reason) => format!("This branch has conflicts. {said} Reason: {reason}"),
            None => format!("This branch has conflicts. {said}"),
        }
    }))
}
