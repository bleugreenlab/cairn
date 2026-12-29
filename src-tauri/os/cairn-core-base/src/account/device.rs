use std::time::Duration;

use crate::storage::{DbError, DbResult, LocalDb, RowExt};

const STARTUP_RETRY_FOR: Duration = Duration::from_secs(10);
const STARTUP_RETRY_EVERY: Duration = Duration::from_millis(250);

const CURRENT_ID: &str = "SELECT device_id FROM anon_device WHERE singleton = 1";

const LIVE_INSTALLATION_IDS: &str =
    "SELECT installation_id FROM security_keys WHERE state = 'active'
     UNION
     SELECT runner_device_id FROM executor_enrollments WHERE revoked_at IS NULL";

pub fn machine_device_name() -> String {
    let host = hostname::get()
        .ok()
        .and_then(|h| h.into_string().ok())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown-host".to_string());
    format!("{host} ({})", std::env::consts::OS)
}

pub async fn installation_device_id(local: &LocalDb) -> Result<String, String> {
    read_or_create(local)
        .await
        .map_err(|error| error.to_string())
}

pub async fn installation_device_id_at_startup(local: &LocalDb) -> Result<String, String> {
    let deadline = tokio::time::Instant::now() + STARTUP_RETRY_FOR;
    loop {
        match read_or_create(local).await {
            Ok(id) => return Ok(id),
            Err(error) if error.is_transient() && tokio::time::Instant::now() < deadline => {
                log::warn!("reading this installation's device id failed; retrying: {error}");
                tokio::time::sleep(STARTUP_RETRY_EVERY).await;
            }
            Err(error) => {
                return Err(format!(
                    "Cairn could not establish this installation's identity: {error}"
                ))
            }
        }
    }
}

async fn read_or_create(local: &LocalDb) -> DbResult<String> {
    let stored = local.query_opt(CURRENT_ID, (), |row| row.text(0)).await?;
    if let Some(id) = stored {
        return Ok(id);
    }
    create(local).await
}

async fn create(local: &LocalDb) -> DbResult<String> {
    local
        .exclusive(|conn| {
            Box::pin(async move {
                let mut rows = conn.query(CURRENT_ID, ()).await?;
                if let Some(row) = rows.next().await? {
                    return row.text(0);
                }
                drop(rows);
                let mut rows = conn.query(LIVE_INSTALLATION_IDS, ()).await?;
                let mut tied = Vec::new();
                while let Some(row) = rows.next().await? {
                    tied.push(row.text(0)?);
                }
                drop(rows);
                if !tied.is_empty() {
                    return Err(DbError::Internal(identity_lost(&tied)));
                }
                let id = uuid::Uuid::new_v4().to_string();
                let now = chrono::Utc::now().timestamp();
                conn.execute(
                    "INSERT INTO anon_device (device_id, created_at, updated_at)
                     VALUES (?1, ?2, ?2)",
                    (id.as_str(), now),
                )
                .await?;
                Ok(id)
            })
        })
        .await
}

fn identity_lost(tied: &[String]) -> String {
    let named = match tied {
        [id] => format!(" Those records name the installation {id}."),
        _ => String::new(),
    };
    format!(
        "the database has no identity row, but it holds approval keys or enrolled devices that belong to an installation.{named} This usually means an incomplete restore or move. Restore a good backup of the database; Cairn does not create a new identity over these records."
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{migrated_test_db, race_on_threads, race_runtime};
    use cairn_db::storage::{MigrationRunner, TURSO_MIGRATIONS};

    async fn enroll(db: &LocalDb, kind: &str, runner: &str, revoked_at: Option<i64>) {
        db.execute(
            "INSERT INTO executor_enrollments (device_kind, enrolled_endpoint_id, device_id,
                 runner_device_id, credential_hash, enrolled_at, revoked_at, updated_at, expires_at)
             VALUES (?1, ?2, 'd', ?2, ?2, 1, ?3, 1, 1)",
            (kind, runner, revoked_at),
        )
        .await
        .unwrap();
    }

    async fn add_key(db: &LocalDb, installation: &str, state: &str) {
        let id = format!("security-key:sk_{}", uuid::Uuid::new_v4().simple());
        let revoked_at = (state == "revoked").then_some(2_i64);
        db.execute(
            "INSERT INTO security_keys (id, kind, installation_id, credential_scope, label,
                 credential_id, public_key_cose, algorithm, rp_id, sign_count, attestation_format,
                 aaguid, state, created_at_ms, activated_at_ms, revoked_at_ms)
             VALUES (?1, 'fido2', ?2, 'scope', 'key', randomblob(16), randomblob(32), 'es256',
                 'cairn', 0, 'none', zeroblob(16), ?3, 1, 1, ?4)",
            (id.as_str(), installation, state, revoked_at),
        )
        .await
        .unwrap();
    }

    async fn rows(db: &LocalDb) -> i64 {
        db.query_opt_i64("SELECT COUNT(*) FROM anon_device", ())
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn a_new_database_gets_one_id_and_keeps_it() {
        let db = migrated_test_db("device-id-new.db").await;
        let first = installation_device_id_at_startup(&db).await.unwrap();
        assert_eq!(installation_device_id(&db).await.unwrap(), first);
        assert_eq!(rows(&db).await, 1);
    }

    #[test]
    fn concurrent_first_uses_share_one_id() {
        let runtime = race_runtime();
        for round in 0..20 {
            let db = runtime.block_on(migrated_test_db(&format!("device-id-race-{round}.db")));
            let (rt, db) = (&runtime, &db);
            let ids = race_on_threads(
                (0..16).map(|_| move || rt.block_on(installation_device_id(db)).unwrap()),
            );
            assert!(ids.iter().all(|id| *id == ids[0]), "round {round}: {ids:?}");
            assert_eq!(rt.block_on(rows(db)), 1, "round {round}");
        }
    }

    #[tokio::test]
    async fn a_second_row_is_refused() {
        let db = migrated_test_db("device-id-second.db").await;
        installation_device_id(&db).await.unwrap();
        db.execute(
            "INSERT INTO anon_device (device_id, created_at, updated_at) VALUES ('other', 1, 1)",
            (),
        )
        .await
        .unwrap_err();
    }

    #[tokio::test]
    async fn a_lost_row_beside_a_live_key_refuses_and_names_the_installation() {
        let db = migrated_test_db("device-id-lost-key.db").await;
        add_key(&db, "install-1", "active").await;
        let error = installation_device_id_at_startup(&db).await.unwrap_err();
        assert!(error.contains("install-1"), "{error}");
        assert!(error.contains("Restore a good backup"), "{error}");
        assert_eq!(rows(&db).await, 0);
    }

    #[tokio::test]
    async fn a_lost_row_beside_records_that_disagree_names_no_installation() {
        let db = migrated_test_db("device-id-lost-many.db").await;
        add_key(&db, "install-1", "active").await;
        enroll(&db, "companion", "install-2", None).await;
        let error = installation_device_id(&db).await.unwrap_err();
        assert!(!error.contains("install-"), "{error}");
        assert_eq!(rows(&db).await, 0);
    }

    #[tokio::test]
    async fn revoked_records_do_not_hold_an_identity() {
        let db = migrated_test_db("device-id-revoked.db").await;
        add_key(&db, "install-1", "revoked").await;
        enroll(&db, "companion", "install-1", Some(2)).await;
        installation_device_id(&db).await.unwrap();
        assert_eq!(rows(&db).await, 1);
    }

    #[tokio::test]
    async fn a_database_with_several_rows_keeps_the_earliest_as_current() {
        const NAME: &str = "anon_device_single_row";
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open(dir.path().join("two-rows.db")).await.unwrap();
        let before: Vec<_> = TURSO_MIGRATIONS
            .iter()
            .filter(|migration| migration.name() != NAME)
            .cloned()
            .collect();
        assert_eq!(before.len() + 1, TURSO_MIGRATIONS.len());
        MigrationRunner::new(before).run(&db).await.unwrap();
        for (id, created_at) in [("a-later", 2), ("z-earliest", 1), ("zz-same-time", 1)] {
            db.execute(
                "INSERT INTO anon_device (device_id, created_at, updated_at) VALUES (?1, ?2, 1)",
                (id, created_at),
            )
            .await
            .unwrap();
        }
        MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
            .run(&db)
            .await
            .unwrap();
        assert_eq!(installation_device_id(&db).await.unwrap(), "z-earliest");
        assert_eq!(rows(&db).await, 3);
    }
}
