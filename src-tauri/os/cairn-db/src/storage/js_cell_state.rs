use super::{DbError, LocalDb, RowExt};
use crate::turso::params;

pub const MAX_KEY_BYTES: usize = 128;
pub const MAX_VALUE_BYTES: usize = 1024 * 1024;
pub const MAX_KEYS_PER_OWNER: usize = 128;
pub const MAX_OWNER_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum JsCellStateOwner {
    Job(String),
    Thread(String),
}

impl JsCellStateOwner {
    fn column(&self) -> &'static str {
        match self {
            Self::Job(_) => "job_id",
            Self::Thread(_) => "thread_id",
        }
    }

    fn id(&self) -> &str {
        match self {
            Self::Job(id) | Self::Thread(id) => id,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum JsCellStateError {
    #[error("state key is empty")]
    EmptyKey,
    #[error("state key is {bytes} bytes; the limit is {MAX_KEY_BYTES}")]
    KeyTooLong { bytes: usize },
    #[error("state value is {bytes} bytes of JSON; the limit is {MAX_VALUE_BYTES}")]
    ValueTooLarge { bytes: usize },
    #[error("state already holds {MAX_KEYS_PER_OWNER} keys; remove one before storing a new key")]
    TooManyKeys,
    #[error("storing this would hold {bytes} bytes of state; the limit is {MAX_OWNER_BYTES}")]
    OwnerFull { bytes: usize },
    #[error(transparent)]
    Db(#[from] DbError),
}

impl JsCellStateError {
    pub fn is_refusal(&self) -> bool {
        !matches!(self, Self::Db(_))
    }
}

fn check_key(key: &str) -> Result<(), JsCellStateError> {
    match key.len() {
        0 => Err(JsCellStateError::EmptyKey),
        bytes if bytes > MAX_KEY_BYTES => Err(JsCellStateError::KeyTooLong { bytes }),
        _ => Ok(()),
    }
}

pub fn encode(key: &str, value: &serde_json::Value) -> Result<String, JsCellStateError> {
    check_key(key)?;
    let value_json = serde_json::to_string(value)
        .map_err(|error| DbError::internal(format!("unencodable state value: {error}")))?;
    if value_json.len() > MAX_VALUE_BYTES {
        return Err(JsCellStateError::ValueTooLarge {
            bytes: value_json.len(),
        });
    }
    Ok(value_json)
}

pub fn admit(
    keys: usize,
    held: usize,
    existing: Option<usize>,
    bytes: usize,
) -> Result<(), JsCellStateError> {
    if existing.is_none() && keys >= MAX_KEYS_PER_OWNER {
        return Err(JsCellStateError::TooManyKeys);
    }
    let total = held - existing.unwrap_or(0) + bytes;
    if total > MAX_OWNER_BYTES {
        return Err(JsCellStateError::OwnerFull { bytes: total });
    }
    Ok(())
}

pub async fn store(
    db: &LocalDb,
    owner: &JsCellStateOwner,
    key: &str,
    value: &serde_json::Value,
    now_ms: i64,
) -> Result<(), JsCellStateError> {
    let value_json = encode(key, value)?;
    let bytes = key.len() + value_json.len();
    let column = owner.column();
    let owner_id = owner.id().to_string();
    let key = key.to_string();
    let usage_sql = format!(
        "SELECT COUNT(*), COALESCE(SUM(bytes), 0), \
                COALESCE(SUM(CASE WHEN key = ?2 THEN bytes END), -1) \
         FROM js_cell_state WHERE {column} = ?1"
    );
    let guard_sql = format!(
        "INSERT INTO js_cell_state_owners ({column}, updated_at_ms) VALUES (?1, ?2) \
         ON CONFLICT({column}) DO UPDATE SET updated_at_ms = excluded.updated_at_ms"
    );
    let upsert_sql = format!(
        "INSERT INTO js_cell_state ({column}, key, bytes, updated_at_ms, value_json) \
         VALUES (?1, ?2, ?3, ?4, ?5) \
         ON CONFLICT({column}, key) DO UPDATE SET bytes = excluded.bytes, \
         updated_at_ms = excluded.updated_at_ms, value_json = excluded.value_json"
    );
    db.write(move |conn| {
        let (usage_sql, guard_sql, upsert_sql) =
            (usage_sql.clone(), guard_sql.clone(), upsert_sql.clone());
        let (owner_id, key, value_json) = (owner_id.clone(), key.clone(), value_json.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(&usage_sql, params![owner_id.clone(), key.clone()])
                .await?;
            let row = rows
                .next()
                .await?
                .ok_or_else(|| DbError::internal("state usage returned no row"))?;
            let (keys, held, existing) = (row.i64(0)?, row.i64(1)?, row.i64(2)?);
            drop(rows);
            let existing = usize::try_from(existing).ok();
            if let Err(refusal) = admit(keys as usize, held as usize, existing, bytes) {
                return Ok(Err(refusal));
            }
            // WHY: rewriting the owner's guard row makes concurrent stores conflict, so a
            // race cannot exceed a quota.
            conn.execute(&guard_sql, params![owner_id.clone(), now_ms])
                .await?;
            conn.execute(
                &upsert_sql,
                params![owner_id, key, bytes as i64, now_ms, value_json],
            )
            .await?;
            Ok(Ok(()))
        })
    })
    .await?
}

pub async fn load(
    db: &LocalDb,
    owner: &JsCellStateOwner,
    key: &str,
) -> Result<Option<serde_json::Value>, JsCellStateError> {
    check_key(key)?;
    let stored = db
        .query_opt(
            format!(
                "SELECT value_json FROM js_cell_state WHERE {} = ?1 AND key = ?2",
                owner.column()
            ),
            (owner.id().to_string(), key.to_string()),
            |row| row.text(0),
        )
        .await?;
    stored
        .map(|json| {
            serde_json::from_str(&json).map_err(|error| {
                JsCellStateError::Db(DbError::Row(format!("unreadable state value: {error}")))
            })
        })
        .transpose()
}

pub async fn remove(
    db: &LocalDb,
    owner: &JsCellStateOwner,
    key: &str,
) -> Result<bool, JsCellStateError> {
    check_key(key)?;
    let removed = db
        .execute(
            format!(
                "DELETE FROM js_cell_state WHERE {} = ?1 AND key = ?2",
                owner.column()
            ),
            (owner.id(), key),
        )
        .await?;
    Ok(removed > 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{migrated_test_db, race_on_threads, race_runtime, TEST_PROJECT_SQL};
    use serde_json::json;

    const OWNERS_SQL: &str = "\
        INSERT INTO issues (id,project_id,number,title,status,attention,created_at,updated_at)
            VALUES ('i','project',1,'T','active','none',1,1);
        INSERT INTO jobs (id,issue_id,project_id,status,uri_segment,node_name,created_at,updated_at)
            VALUES ('job-a','i','project','running','a','a',1,1);
        INSERT INTO jobs (id,issue_id,project_id,status,uri_segment,node_name,created_at,updated_at)
            VALUES ('job-b','i','project','running','b','b',1,1);
        INSERT INTO threads (id,project_id,name,status,attention,created_at,updated_at)
            VALUES ('thread-a','project','a','active','none',1,1);
        INSERT INTO threads (id,project_id,name,status,attention,created_at,updated_at)
            VALUES ('thread-b','project','b','active','none',1,1);";

    async fn seeded(name: &str) -> LocalDb {
        let db = migrated_test_db(name).await;
        db.execute_script(TEST_PROJECT_SQL).await.unwrap();
        db.execute_script(OWNERS_SQL).await.unwrap();
        db
    }

    fn job(id: &str) -> JsCellStateOwner {
        JsCellStateOwner::Job(id.into())
    }

    fn thread(id: &str) -> JsCellStateOwner {
        JsCellStateOwner::Thread(id.into())
    }

    async fn count(db: &LocalDb, sql: &'static str) -> i64 {
        db.query_one(sql, (), |row| row.i64(0)).await.unwrap()
    }

    #[tokio::test]
    async fn state_round_trips_and_is_isolated_per_owner() {
        let db = seeded("js-cell-state-isolation").await;
        let owners = [
            job("job-a"),
            job("job-b"),
            thread("thread-a"),
            thread("thread-b"),
        ];
        for (n, owner) in owners.iter().enumerate() {
            assert_eq!(load(&db, owner, "k").await.unwrap(), None);
            store(
                &db,
                owner,
                "k",
                &json!({"n": n, "s": "ü", "a": [1.5, null]}),
                10,
            )
            .await
            .unwrap();
        }
        for (n, owner) in owners.iter().enumerate() {
            assert_eq!(
                load(&db, owner, "k").await.unwrap(),
                Some(json!({"n": n, "s": "ü", "a": [1.5, null]}))
            );
        }
        store(&db, &job("job-a"), "k", &json!("replaced"), 20)
            .await
            .unwrap();
        assert_eq!(
            load(&db, &job("job-a"), "k").await.unwrap(),
            Some(json!("replaced"))
        );
        assert_eq!(
            load(&db, &thread("thread-a"), "k").await.unwrap(),
            Some(json!({"n": 2, "s": "ü", "a": [1.5, null]}))
        );
        assert_eq!(
            count(
                &db,
                "SELECT updated_at_ms FROM js_cell_state WHERE job_id = 'job-a'"
            )
            .await,
            20
        );
        assert!(remove(&db, &job("job-a"), "k").await.unwrap());
        assert!(!remove(&db, &job("job-a"), "k").await.unwrap());
        assert_eq!(load(&db, &job("job-a"), "k").await.unwrap(), None);
        assert!(store(&db, &job("missing"), "k", &json!(1), 1)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn keys_and_values_are_bounded() {
        let db = seeded("js-cell-state-bounds").await;
        let owner = job("job-a");
        assert!(matches!(
            store(&db, &owner, "", &json!(1), 1).await,
            Err(JsCellStateError::EmptyKey)
        ));
        let longest = "é".repeat(MAX_KEY_BYTES / 2);
        store(&db, &owner, &longest, &json!(1), 1).await.unwrap();
        let over = format!("{longest}x");
        assert!(matches!(
            store(&db, &owner, &over, &json!(1), 1).await,
            Err(JsCellStateError::KeyTooLong { bytes: 129 })
        ));
        assert!(matches!(
            load(&db, &owner, &over).await,
            Err(JsCellStateError::KeyTooLong { .. })
        ));
        let largest = json!("x".repeat(MAX_VALUE_BYTES - 2));
        store(&db, &owner, "v", &largest, 1).await.unwrap();
        let refused = store(
            &db,
            &owner,
            "v2",
            &json!("x".repeat(MAX_VALUE_BYTES - 1)),
            1,
        )
        .await;
        assert!(
            matches!(refused, Err(JsCellStateError::ValueTooLarge { bytes }) if bytes == MAX_VALUE_BYTES + 1),
            "{refused:?}"
        );
        assert!(refused.unwrap_err().is_refusal());
        assert_eq!(load(&db, &owner, "v2").await.unwrap(), None);
        assert_eq!(load(&db, &owner, "v").await.unwrap(), Some(largest));
    }

    #[tokio::test]
    async fn an_owner_holds_at_most_128_keys() {
        let db = seeded("js-cell-state-keys").await;
        let owner = thread("thread-a");
        for n in 0..MAX_KEYS_PER_OWNER {
            store(&db, &owner, &format!("k{n}"), &json!(n), 1)
                .await
                .unwrap();
        }
        assert!(matches!(
            store(&db, &owner, "one-more", &json!(0), 2).await,
            Err(JsCellStateError::TooManyKeys)
        ));
        store(&db, &owner, "k0", &json!("replaced"), 2)
            .await
            .unwrap();
        store(&db, &thread("thread-b"), "one-more", &json!(0), 2)
            .await
            .unwrap();
        assert!(remove(&db, &owner, "k1").await.unwrap());
        store(&db, &owner, "one-more", &json!(0), 3).await.unwrap();
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM js_cell_state WHERE thread_id = 'thread-a'"
            )
            .await,
            MAX_KEYS_PER_OWNER as i64
        );
    }

    #[tokio::test]
    async fn an_owner_holds_at_most_eight_mebibytes() {
        let db = seeded("js-cell-state-bytes").await;
        let owner = job("job-a");
        let full = json!("x".repeat(MAX_VALUE_BYTES - 2));
        let mut held = 0;
        for n in 0..MAX_OWNER_BYTES / MAX_VALUE_BYTES - 1 {
            let key = format!("k{n:02}");
            store(&db, &owner, &key, &full, 1).await.unwrap();
            held += key.len() + MAX_VALUE_BYTES;
        }
        let rest = MAX_OWNER_BYTES - held - "last".len();
        store(&db, &owner, "last", &json!("y".repeat(rest - 2)), 1)
            .await
            .unwrap();
        assert_eq!(
            count(
                &db,
                "SELECT SUM(bytes) FROM js_cell_state WHERE job_id = 'job-a'"
            )
            .await,
            MAX_OWNER_BYTES as i64
        );
        let refused = store(&db, &owner, "z", &json!(0), 2).await;
        assert!(
            matches!(refused, Err(JsCellStateError::OwnerFull { bytes }) if bytes == MAX_OWNER_BYTES + 2),
            "{refused:?}"
        );
        assert!(matches!(
            store(&db, &owner, "last", &json!("y".repeat(rest)), 2).await,
            Err(JsCellStateError::OwnerFull { .. })
        ));
        store(&db, &owner, "last", &json!(0), 2).await.unwrap();
        store(&db, &owner, "z", &json!(0), 2).await.unwrap();
    }

    #[test]
    fn racing_stores_never_pass_the_key_quota() {
        let runtime = race_runtime();
        let db = runtime.block_on(seeded("js-cell-state-race"));
        let owner = job("job-a");
        runtime.block_on(async {
            for n in 0..MAX_KEYS_PER_OWNER - 2 {
                store(&db, &owner, &format!("k{n}"), &json!(n), 1)
                    .await
                    .unwrap();
            }
        });
        let racers = 8;
        let outcomes = race_on_threads((0..racers).map(|n| {
            let (db, owner, runtime) = (&db, &owner, &runtime);
            move || runtime.block_on(store(db, owner, &format!("race{n}"), &json!(n), 2))
        }));
        let accepted = outcomes.iter().filter(|outcome| outcome.is_ok()).count();
        assert_eq!(accepted, 2, "{outcomes:?}");
        assert!(outcomes.iter().all(|outcome| match outcome {
            Ok(()) => true,
            Err(error) => matches!(error, JsCellStateError::TooManyKeys),
        }));
        assert_eq!(
            runtime.block_on(count(
                &db,
                "SELECT COUNT(*) FROM js_cell_state WHERE job_id = 'job-a'"
            )),
            MAX_KEYS_PER_OWNER as i64
        );
    }

    #[tokio::test]
    async fn state_goes_with_its_job_or_thread() {
        let db = seeded("js-cell-state-cascade").await;
        for owner in [
            job("job-a"),
            job("job-b"),
            thread("thread-a"),
            thread("thread-b"),
        ] {
            store(&db, &owner, "k", &json!(1), 1).await.unwrap();
        }
        db.execute("DELETE FROM jobs WHERE id = 'job-a'", ())
            .await
            .unwrap();
        db.execute("DELETE FROM threads WHERE id = 'thread-a'", ())
            .await
            .unwrap();
        assert_eq!(count(&db, "SELECT COUNT(*) FROM js_cell_state").await, 2);
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM js_cell_state_owners").await,
            2
        );
        assert_eq!(load(&db, &job("job-b"), "k").await.unwrap(), Some(json!(1)));
        assert_eq!(
            load(&db, &thread("thread-b"), "k").await.unwrap(),
            Some(json!(1))
        );
    }

    #[tokio::test]
    async fn a_row_has_exactly_one_owner() {
        let db = seeded("js-cell-state-owner-check").await;
        for owners in ["NULL, NULL", "'job-a', 'thread-a'"] {
            let entry = db
                .execute(
                    format!(
                        "INSERT INTO js_cell_state (job_id, thread_id, key, bytes, updated_at_ms, value_json) \
                         VALUES ({owners}, 'k', 2, 1, '1')"
                    ),
                    (),
                )
                .await;
            assert!(entry.is_err(), "{owners}");
            let guard = db
                .execute(
                    format!(
                        "INSERT INTO js_cell_state_owners (job_id, thread_id, updated_at_ms) \
                         VALUES ({owners}, 1)"
                    ),
                    (),
                )
                .await;
            assert!(guard.is_err(), "{owners}");
        }
    }
}
