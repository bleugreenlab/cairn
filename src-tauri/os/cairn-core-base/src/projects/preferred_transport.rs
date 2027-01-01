use cairn_common::conversation_provider::ConversationProvider;
use cairn_common::identity::AppearanceSnapshot;
use cairn_common::requests::{settings_address, SettingsProject};
use cairn_db::storage::requests;
use sha2::{Digest, Sha256};

use crate::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectTransport {
    pub project: SettingsProject,
    pub preferred: Option<ConversationProvider>,
}

impl ProjectTransport {
    pub fn digest(&self) -> String {
        let baseline = serde_json::json!([self.project.id, self.preferred]).to_string();
        format!("{:x}", Sha256::digest(baseline))
    }
}

pub async fn by_key(db: &LocalDb, key: &str) -> DbResult<Option<ProjectTransport>> {
    read(db, "lower(key) = lower(?1)", key).await
}

pub async fn by_id(db: &LocalDb, project_id: &str) -> DbResult<Option<ProjectTransport>> {
    read(db, "id = ?1", project_id).await
}

async fn read(
    db: &LocalDb,
    predicate: &'static str,
    value: &str,
) -> DbResult<Option<ProjectTransport>> {
    let value = value.to_string();
    db.read(move |conn| {
        let value = value.clone();
        Box::pin(async move { read_conn(conn, predicate, &value).await })
    })
    .await
}

async fn read_conn(
    conn: &TrackedConnection,
    predicate: &str,
    value: &str,
) -> DbResult<Option<ProjectTransport>> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT id, key, preferred_operator_transport FROM projects WHERE {predicate}"
            ),
            (value,),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    Ok(Some(ProjectTransport {
        project: SettingsProject {
            id: row.text(0)?,
            key: row.text(1)?,
        },
        preferred: row
            .opt_text(2)?
            .map(|stored| stored.parse())
            .transpose()
            .map_err(|error| DbError::Row(format!("{error}")))?,
    }))
}

// WHY: the save and the drafts it overtakes commit together, so no later save or draft can
// fall between them and be judged against this value.
pub async fn save(
    db: &LocalDb,
    project_id: &str,
    from_digest: Option<&str>,
    next: Option<ConversationProvider>,
    workspace: &str,
    appearance: AppearanceSnapshot,
    now: i64,
) -> DbResult<()> {
    let project_id = project_id.to_string();
    let from_digest = from_digest.map(str::to_string);
    let workspace = workspace.to_string();
    db.exclusive(move |conn| {
        let (project_id, from_digest) = (project_id.clone(), from_digest.clone());
        let (workspace, appearance) = (workspace.clone(), appearance.clone());
        Box::pin(async move {
            let mut saved = read_conn(conn, "id = ?1", &project_id)
                .await?
                .ok_or_else(|| DbError::Row("the project no longer exists".into()))?;
            if from_digest.is_some_and(|expected| expected != saved.digest()) {
                return Err(DbError::Row(
                    "Settings changed; read this section and propose again".into(),
                ));
            }
            conn.execute(
                "UPDATE projects SET preferred_operator_transport = ?2 WHERE id = ?1",
                cairn_db::turso::params![project_id, next.map(ConversationProvider::id)],
            )
            .await?;
            saved.preferred = next;
            requests::stale_settings_drafts_conn(
                conn,
                &workspace,
                &settings_address(
                    Some(&saved.project.key),
                    cairn_uri::SettingsSection::Channels,
                ),
                requests::DraftBaseline::Section(&saved.digest()),
                now,
                appearance,
            )
            .await
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_override_saves_clears_and_refuses_a_stale_base() {
        let db = crate::storage::migrated_test_db("project-preferred-transport.db").await;
        db.execute_batch(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('one', 'ws', 'One', 'ONE', '/tmp/one', 1, 1),
                      ('two', 'ws', 'Two', 'TWO', '/tmp/two', 1, 1);",
        )
        .await
        .unwrap();
        let unset = by_key(&db, "one").await.unwrap().unwrap();
        assert_eq!(unset.preferred, None);

        let save = |from: Option<String>, next| {
            let appearance =
                crate::issues::authorship::installation_machine_appearance("desk", 1_000).unwrap();
            let db = &db;
            async move { save(db, "one", from.as_deref(), next, "default", appearance, 1).await }
        };
        save(Some(unset.digest()), Some(ConversationProvider::Telegram))
            .await
            .unwrap();
        let set = by_id(&db, "one").await.unwrap().unwrap();
        assert_eq!(set.preferred, Some(ConversationProvider::Telegram));
        assert_eq!(by_id(&db, "two").await.unwrap().unwrap().preferred, None);
        assert!(
            save(Some(unset.digest()), Some(ConversationProvider::IMessage))
                .await
                .is_err()
        );

        save(None, None).await.unwrap();
        assert_ne!(set.digest(), unset.digest());
        assert_eq!(by_id(&db, "one").await.unwrap().unwrap(), unset);
        assert!(db
            .execute(
                "UPDATE projects SET preferred_operator_transport = 'sms' WHERE id = 'one'",
                (),
            )
            .await
            .is_err());
    }
}
