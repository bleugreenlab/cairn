//! Fixtures `tenet_ruling_import` shares between cairn-core's and cairn-resources' test
//! binaries; each compiles this file, using what its own tests need.

#![allow(dead_code, unused_imports)]

use crate::common;
use crate::common::orchestrator;
use cairn_common::identity::PrincipalRef;
use cairn_core::internal::db::DbState;
use cairn_core::internal::services::EventEmitter;
use cairn_core::internal::storage::{LocalDb, RowExt, SearchIndex};
use cairn_core::tenets::{AnswerSource, TenetOrigin, TenetStatus};
use cairn_core::threads::db_store;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

pub const NOW: i64 = 1_800_000_000;

#[derive(Default)]
pub struct Recorder(pub Mutex<Vec<Value>>);

impl EventEmitter for Recorder {
    fn emit(&self, _event: &str, payload: Value) -> Result<(), String> {
        self.0.lock().unwrap().push(payload);
        Ok(())
    }

    fn emit_empty(&self, _event: &str) -> Result<(), String> {
        Ok(())
    }
}

pub fn thread(letter: &str) -> String {
    format!("imp-{letter}")
}

pub async fn ruling_row(store: &LocalDb, slug: &str, text: &str, status: &str, at: i64) {
    store
        .execute_script(format!(
            "INSERT INTO _cairn_rulings(slug,text,status,rationale,provenance,created_at,updated_at)
             VALUES ('{slug}','{text}','{status}','Because {slug}','[\"cairn://p/imp/{at}\"]',{at},{})",
            at + 1
        ))
        .await
        .unwrap();
}

pub async fn arc(db: &LocalDb, letter: &str, at: i64, rulings: Value) {
    let thread_id = thread(letter);
    db.execute_script(format!(
        "INSERT INTO jobs (id, thread_id, project_id, status, node_name, uri_segment, created_at, updated_at)
         VALUES ('j-{thread_id}', '{thread_id}', 'p-imp', 'idle', 'thread', 'thread', 1, 1)"
    ))
    .await
    .unwrap();
    db.execute(
        "INSERT INTO artifacts (id, job_id, artifact_type, data, version, output_name, created_at, updated_at, confirmed)
         VALUES (?1, ?2, 'arc', ?3, 1, 'arc', ?4, ?4, 1)",
        (
            format!("a-{thread_id}"),
            format!("j-{thread_id}"),
            json!({"current_intent": "x", "rulings": rulings}).to_string(),
            at,
        ),
    )
    .await
    .unwrap();
}

pub struct Imported {
    pub number: i64,
    pub thread: String,
    pub slug: String,
    pub statement: String,
    pub status: String,
    pub verdict: Option<String>,
    pub answer_source: Option<String>,
    pub answered_at: Option<i64>,
    pub answered_by: Option<String>,
    pub origin: String,
    pub legacy: Value,
    pub proposer: PrincipalRef,
    pub created_at: i64,
    pub updated_at: i64,
    pub rationale: Option<String>,
}

pub async fn imported(db: &LocalDb) -> Vec<Imported> {
    db.query_all(
        "SELECT number, proposing_thread_id, slug, statement, status, verdict,
                answer_source, answered_at, answered_by_json, origin,
                legacy_json, proposer_principal_json, created_at, updated_at, rationale
         FROM tenets WHERE project_id = 'p-imp' ORDER BY number",
        (),
        |row| {
            Ok(Imported {
                number: row.i64(0)?,
                thread: row.text(1)?,
                slug: row.text(2)?,
                statement: row.text(3)?,
                status: row.text(4)?,
                verdict: row.opt_text(5)?,
                answer_source: row.opt_text(6)?,
                answered_at: row.opt_i64(7)?,
                answered_by: row.opt_text(8)?,
                origin: row.text(9)?,
                legacy: serde_json::from_str(&row.text(10)?).unwrap(),
                proposer: serde_json::from_str(&row.text(11)?).unwrap(),
                created_at: row.i64(12)?,
                updated_at: row.i64(13)?,
                rationale: row.opt_text(14)?,
            })
        },
    )
    .await
    .unwrap()
}

pub async fn count(db: &LocalDb, sql: &str) -> i64 {
    db.query_one(sql.to_string(), (), |row| row.i64(0))
        .await
        .unwrap()
}
