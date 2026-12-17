//! Turn models for database records

use crate::models::{Turn, TurnEndReason, TurnStartReason, TurnState, TurnYieldReason};
use crate::storage::{DbError, DbResult, RowExt};

#[derive(Debug, Clone)]
pub struct DbTurn {
    pub id: String,
    pub session_id: String,
    pub run_id: Option<String>,
    pub job_id: Option<String>,
    pub sequence: i32,
    pub predecessor_id: Option<String>,
    pub state: String,
    pub yield_reason: Option<String>,
    pub end_reason: Option<String>,
    pub start_reason: String,
    pub created_at: i32,
    pub started_at: Option<i32>,
    pub ended_at: Option<i32>,
    pub updated_at: i32,
}

#[derive(Debug)]
pub struct NewTurn<'a> {
    pub id: &'a str,
    pub session_id: &'a str,
    pub run_id: Option<&'a str>,
    pub job_id: Option<&'a str>,
    pub sequence: i32,
    pub predecessor_id: Option<&'a str>,
    pub state: &'a str,
    pub yield_reason: Option<&'a str>,
    pub start_reason: &'a str,
    pub created_at: i32,
    pub started_at: Option<i32>,
    pub ended_at: Option<i32>,
    pub updated_at: i32,
}

#[derive(Debug, Default)]
pub struct UpdateTurnChangeset<'a> {
    pub run_id: Option<Option<&'a str>>,
    pub state: Option<&'a str>,
    pub yield_reason: Option<Option<&'a str>>,
    pub end_reason: Option<Option<&'a str>>,
    pub started_at: Option<Option<i32>>,
    pub ended_at: Option<Option<i32>>,
    pub updated_at: Option<i32>,
}

pub fn turn_from_row(row: &crate::turso::Row) -> DbResult<Turn> {
    let state = row.text(6)?.parse::<TurnState>().map_err(DbError::Row)?;
    let yield_reason = row
        .opt_text(7)?
        .map(|value| value.parse::<TurnYieldReason>().map_err(DbError::Row))
        .transpose()?;
    let end_reason = row
        .opt_text(8)?
        .map(|value| value.parse::<TurnEndReason>().map_err(DbError::Row))
        .transpose()?;
    let start_reason = row
        .text(9)?
        .parse::<TurnStartReason>()
        .map_err(DbError::Row)?;

    Ok(Turn {
        id: row.text(0)?,
        session_id: row.text(1)?,
        run_id: row.opt_text(2)?,
        job_id: row.opt_text(3)?,
        sequence: row.i64(4)? as i32,
        predecessor_id: row.opt_text(5)?,
        state,
        yield_reason,
        end_reason,
        start_reason,
        created_at: row.i64(10)?,
        started_at: row.opt_i64(11)?,
        ended_at: row.opt_i64(12)?,
        updated_at: row.i64(13)?,
    })
}
