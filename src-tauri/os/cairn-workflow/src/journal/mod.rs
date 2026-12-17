use cairn_db::turso::params;
use sha2::{Digest, Sha256};

use crate::storage::{LocalDb, RowExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JournalStatus {
    Success,
    Failure,
}

impl JournalStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            JournalStatus::Success => "success",
            JournalStatus::Failure => "failure",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalEntry {
    pub prompt_hash: String,
    pub result_json: Option<String>,
    pub status: JournalStatus,
}

pub fn hash_prompt(prompt: &str) -> String {
    format!("{:x}", Sha256::digest(prompt.as_bytes()))
}

pub async fn get_entry(
    db: &LocalDb,
    run_id: &str,
    ordinal: i64,
) -> Result<Option<JournalEntry>, String> {
    let run_id = run_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT prompt_hash, result_json, status FROM workflow_journal \
                     WHERE run_id = ?1 AND ordinal = ?2",
                    params![run_id.as_str(), ordinal],
                )
                .await?;
            if let Some(row) = rows.next().await? {
                let status = if row.text(2)? == "success" {
                    JournalStatus::Success
                } else {
                    JournalStatus::Failure
                };
                Ok(Some(JournalEntry {
                    prompt_hash: row.text(0)?,
                    result_json: row.opt_text(1)?,
                    status,
                }))
            } else {
                Ok(None)
            }
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn store_entry(
    db: &LocalDb,
    run_id: &str,
    ordinal: i64,
    prompt_hash: &str,
    result_json: Option<&str>,
    status: JournalStatus,
) -> Result<(), String> {
    let id = format!("{run_id}#{ordinal}");
    let run_id = run_id.to_string();
    let prompt_hash = prompt_hash.to_string();
    let result_json = result_json.map(str::to_string);
    let status_str = status.as_str();
    let now = chrono::Utc::now().timestamp();
    db.write(|conn| {
        let id = id.clone();
        let run_id = run_id.clone();
        let prompt_hash = prompt_hash.clone();
        let result_json = result_json.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT OR REPLACE INTO workflow_journal \
                 (id, run_id, ordinal, prompt_hash, result_json, status, created_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    id.as_str(),
                    run_id.as_str(),
                    ordinal,
                    prompt_hash.as_str(),
                    result_json.as_deref(),
                    status_str,
                    now
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallLink {
    pub workflow_run_id: String,
    pub ordinal: i64,
    pub prompt_hash: String,
}

pub async fn store_call_link(
    db: &LocalDb,
    call_run_id: &str,
    link: &CallLink,
) -> Result<(), String> {
    let call_run_id = call_run_id.to_string();
    let workflow_run_id = link.workflow_run_id.clone();
    let ordinal = link.ordinal;
    let prompt_hash = link.prompt_hash.clone();
    let now = chrono::Utc::now().timestamp();
    db.write(|conn| {
        let call_run_id = call_run_id.clone();
        let workflow_run_id = workflow_run_id.clone();
        let prompt_hash = prompt_hash.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT OR REPLACE INTO workflow_call \
                 (run_id, workflow_run_id, ordinal, prompt_hash, created_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    call_run_id.as_str(),
                    workflow_run_id.as_str(),
                    ordinal,
                    prompt_hash.as_str(),
                    now
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn load_call_link(db: &LocalDb, call_run_id: &str) -> Result<Option<CallLink>, String> {
    let call_run_id = call_run_id.to_string();
    db.read(|conn| {
        let call_run_id = call_run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT workflow_run_id, ordinal, prompt_hash FROM workflow_call \
                     WHERE run_id = ?1",
                    params![call_run_id.as_str()],
                )
                .await?;
            if let Some(row) = rows.next().await? {
                Ok(Some(CallLink {
                    workflow_run_id: row.text(0)?,
                    ordinal: row.i64(1)?,
                    prompt_hash: row.text(2)?,
                }))
            } else {
                Ok(None)
            }
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn delete_call_link(db: &LocalDb, call_run_id: &str) -> Result<(), String> {
    let call_run_id = call_run_id.to_string();
    db.write(|conn| {
        let call_run_id = call_run_id.clone();
        Box::pin(async move {
            conn.execute(
                "DELETE FROM workflow_call WHERE run_id = ?1",
                params![call_run_id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

// WHY: `workflow_call` is private runner state that never replicates, so
// callers pass the private database.
pub async fn list_undelivered_call_run_ids(db: &LocalDb) -> Result<Vec<String>, String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query("SELECT run_id FROM workflow_call", ()).await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(row.text(0)?);
            }
            Ok(out)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    use tempfile::tempdir;

    async fn test_db() -> LocalDb {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("workflow-journal.db"))
            .await
            .unwrap();
        db
    }

    #[tokio::test]
    async fn store_and_get_roundtrips_a_success() {
        let db = test_db().await;
        let hash = hash_prompt("do the thing");
        store_entry(
            &db,
            "run-1",
            3,
            &hash,
            Some("{\"score\":42}"),
            JournalStatus::Success,
        )
        .await
        .unwrap();

        let entry = get_entry(&db, "run-1", 3).await.unwrap().unwrap();
        assert_eq!(entry.prompt_hash, hash);
        assert_eq!(entry.result_json.as_deref(), Some("{\"score\":42}"));
        assert_eq!(entry.status, JournalStatus::Success);
        assert_eq!(get_entry(&db, "run-1", 4).await.unwrap(), None);
    }

    #[tokio::test]
    async fn failure_journals_null_result() {
        let db = test_db().await;
        store_entry(
            &db,
            "run-1",
            0,
            &hash_prompt("p"),
            None,
            JournalStatus::Failure,
        )
        .await
        .unwrap();
        let entry = get_entry(&db, "run-1", 0).await.unwrap().unwrap();
        assert_eq!(entry.result_json, None);
        assert_eq!(entry.status, JournalStatus::Failure);
    }

    #[tokio::test]
    async fn call_link_roundtrips_and_deletes() {
        let db = test_db().await;
        assert_eq!(load_call_link(&db, "call-run").await.unwrap(), None);
        let link = CallLink {
            workflow_run_id: "wf-run".to_string(),
            ordinal: 5,
            prompt_hash: hash_prompt("analyze the corpus"),
        };
        store_call_link(&db, "call-run", &link).await.unwrap();
        assert_eq!(load_call_link(&db, "call-run").await.unwrap(), Some(link));
        delete_call_link(&db, "call-run").await.unwrap();
        assert_eq!(load_call_link(&db, "call-run").await.unwrap(), None);
    }

    #[tokio::test]
    async fn overwrite_at_same_ordinal_replaces_the_row() {
        let db = test_db().await;
        let first = hash_prompt("first prompt");
        store_entry(
            &db,
            "run-1",
            0,
            &first,
            Some("\"a\""),
            JournalStatus::Success,
        )
        .await
        .unwrap();
        let second = hash_prompt("changed prompt");
        store_entry(
            &db,
            "run-1",
            0,
            &second,
            Some("\"b\""),
            JournalStatus::Success,
        )
        .await
        .unwrap();
        let entry = get_entry(&db, "run-1", 0).await.unwrap().unwrap();
        assert_eq!(entry.prompt_hash, second);
        assert_eq!(entry.result_json.as_deref(), Some("\"b\""));
    }
}
