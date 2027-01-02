use cairn_domain::Wake;

use crate::storage::{DbError, DbResult, RowExt};

pub const CHILD_STALL_PUSH_PREFIX: &str = "child-stalled";
pub const CHILD_UNRESUMED_PUSH_PREFIX: &str = "child-unresumed";
pub const CHILD_UNOWNED_PUSH_PREFIX: &str = "child-unowned";
pub const CHILD_UNHANDED_PUSH_PREFIX: &str = "child-unhanded";
pub const CHILD_UNPLACED_PUSH_PREFIX: &str = "child-unplaced";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Boundary {
    Event,
    Turn,
}

impl Boundary {
    pub fn as_str(self) -> &'static str {
        match self {
            Boundary::Event => "event",
            Boundary::Turn => "turn",
        }
    }

    pub fn from_db(value: &str) -> Option<Self> {
        match value {
            "event" => Some(Boundary::Event),
            "turn" => Some(Boundary::Turn),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Push {
    pub id: String,
    pub recipient: String,
    pub content_ref: String,
    pub wake: Wake,
    pub boundary: Boundary,
    pub key: String,
    pub created_at: i64,
    pub delivered_event_id: Option<String>,
    pub generation: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PushReceipt {
    pub id: String,
    pub generation: i64,
}

impl From<&Push> for PushReceipt {
    fn from(push: &Push) -> Self {
        Self {
            id: push.id.clone(),
            generation: push.generation,
        }
    }
}

pub fn now_ts() -> i64 {
    chrono::Utc::now().timestamp()
}

pub(super) fn push_from_row(row: &cairn_db::turso::Row) -> DbResult<Push> {
    push_from_row_offset(row, 0)
}

pub fn push_from_row_offset(row: &cairn_db::turso::Row, base: usize) -> DbResult<Push> {
    let wake = row.text(base + 3)?;
    let boundary = row.text(base + 4)?;
    Ok(Push {
        id: row.text(base)?,
        recipient: row.text(base + 1)?,
        content_ref: row.text(base + 2)?,
        wake: Wake::from_db(&wake)
            .ok_or_else(|| DbError::Row(format!("invalid push wake: {wake}")))?,
        boundary: Boundary::from_db(&boundary)
            .ok_or_else(|| DbError::Row(format!("invalid push boundary: {boundary}")))?,
        key: row.text(base + 5)?,
        created_at: row.i64(base + 6)?,
        delivered_event_id: row.opt_text(base + 7)?,
        generation: row.i64(base + 8)?,
    })
}
