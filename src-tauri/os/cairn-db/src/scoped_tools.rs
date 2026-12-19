use std::sync::Arc;

use serde_json::Value;

use crate::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::{params, Row};

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ToolOwner {
    Thread(String),
    Node(String),
}

impl ToolOwner {
    fn scope(&self) -> (&'static str, &'static str, &str) {
        match self {
            Self::Thread(id) => ("thread_tools", "thread_id", id),
            Self::Node(id) => ("node_tools", "job_id", id),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ToolRow {
    pub name: String,
    pub definition: Value,
}

fn decode(row: &Row) -> DbResult<ToolRow> {
    Ok(ToolRow {
        name: row.text(0)?,
        definition: serde_json::from_str(&row.text(1)?)
            .map_err(|error| DbError::Row(format!("Invalid stored tool definition: {error}")))?,
    })
}

pub async fn list(db: &LocalDb, owner: &ToolOwner) -> DbResult<Vec<ToolRow>> {
    let owner = owner.clone();
    db.read(move |conn| Box::pin(async move { read_conn(conn, &owner, None).await }))
        .await
}

pub async fn read_conn(
    conn: &TrackedConnection,
    owner: &ToolOwner,
    name: Option<&str>,
) -> DbResult<Vec<ToolRow>> {
    let (table, key, id) = owner.scope();
    let sql = format!(
        "SELECT name, definition FROM {table} WHERE {key} = ?1{} ORDER BY name",
        if name.is_some() { " AND name = ?2" } else { "" }
    );
    let mut rows = match name {
        Some(name) => conn.query(&sql, params![id, name]).await?,
        None => conn.query(&sql, params![id]).await?,
    };
    let mut tools = Vec::new();
    while let Some(row) = rows.next().await? {
        tools.push(decode(&row)?);
    }
    Ok(tools)
}

pub async fn get(db: &LocalDb, owner: &ToolOwner, name: &str) -> DbResult<Option<ToolRow>> {
    let (table, key, id) = owner.scope();
    let id = id.to_owned();
    let name = name.to_owned();
    db.read(move |conn| {
        Box::pin(async move {
            let sql =
                format!("SELECT name, definition FROM {table} WHERE {key} = ?1 AND name = ?2");
            let mut rows = conn.query(&sql, params![id, name]).await?;
            rows.next().await?.map(|row| decode(&row)).transpose()
        })
    })
    .await
}

pub async fn create(
    db: &LocalDb,
    owner: &ToolOwner,
    name: &str,
    definition: Value,
) -> Result<ToolRow, String> {
    cairn_uri::validate_tool_name(name)?;
    let (table, key, id) = owner.scope();
    let sql = format!(
        "INSERT INTO {table} ({key}, name, definition) VALUES (?1, ?2, ?3)
         ON CONFLICT ({key}, name) DO NOTHING"
    );
    let count = db
        .execute(sql, params![id, name, definition.to_string()])
        .await
        .map_err(|error| error.to_string())?;
    if count == 0 {
        return Err(format!("Tool '{name}' already exists"));
    }
    Ok(ToolRow {
        name: name.to_owned(),
        definition,
    })
}

pub async fn patch(
    db: &LocalDb,
    owner: &ToolOwner,
    name: &str,
    validate_patch: impl Fn(Value) -> Result<Value, String> + Send + Sync + 'static,
) -> Result<ToolRow, String> {
    cairn_uri::validate_tool_name(name)?;
    let (table, key, id) = owner.scope();
    let id = id.to_owned();
    let name = name.to_owned();
    let validate_patch = Arc::new(validate_patch);
    db.write(move |conn| {
        let (id, name, validate_patch) = (id.clone(), name.clone(), validate_patch.clone());
        Box::pin(async move {
            let select =
                format!("SELECT name, definition FROM {table} WHERE {key} = ?1 AND name = ?2");
            let mut rows = conn
                .query(&select, params![id.as_str(), name.as_str()])
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(Err(format!("Tool '{name}' not found")));
            };
            let previous = decode(&row)?;
            drop(rows);
            let definition = match validate_patch(previous.definition) {
                Ok(definition) => definition,
                Err(error) => return Ok(Err(error)),
            };
            let update =
                format!("UPDATE {table} SET definition = ?3 WHERE {key} = ?1 AND name = ?2");
            conn.execute(&update, params![id, name, definition.to_string()])
                .await?;
            Ok(Ok(ToolRow {
                name: previous.name,
                definition,
            }))
        })
    })
    .await
    .map_err(|error| error.to_string())?
}

pub async fn delete(db: &LocalDb, owner: &ToolOwner, name: &str) -> Result<(), String> {
    let (table, key, id) = owner.scope();
    let sql = format!("DELETE FROM {table} WHERE {key} = ?1 AND name = ?2");
    let count = db
        .execute(sql, params![id, name])
        .await
        .map_err(|error| error.to_string())?;
    if count == 0 {
        return Err(format!("Tool '{name}' not found"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::TEST_PROJECT_SQL;
    use serde_json::json;

    #[tokio::test]
    async fn definitions_survive_reopen_and_follow_their_owners() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("tools.db");
        let db = LocalDb::open_migrated_for_test(path.clone()).await.unwrap();
        db.execute_batch(&format!(
            "{TEST_PROJECT_SQL}
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
                 VALUES ('owner', 'project', 'thread', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
                 VALUES ('owner', 'project', 'complete', 1, 1);"
        ))
        .await
        .unwrap();
        let thread = ToolOwner::Thread("owner".into());
        let node = ToolOwner::Node("owner".into());
        let first = json!({"command": "pwd"});
        let second = json!({"command": "true"});
        create(&db, &thread, "inspect", first.clone())
            .await
            .unwrap();
        create(&db, &node, "inspect", second.clone()).await.unwrap();
        assert!(create(&db, &thread, "inspect", second.clone())
            .await
            .is_err());
        assert!(create(&db, &thread, "not_valid", second.clone())
            .await
            .is_err());
        assert_eq!(
            patch(&db, &thread, "inspect", |_| Err("invalid patch".into())).await,
            Err("invalid patch".into())
        );
        assert_eq!(
            get(&db, &thread, "inspect")
                .await
                .unwrap()
                .unwrap()
                .definition,
            first
        );
        patch(&db, &thread, "inspect", |mut definition| {
            definition["description"] = json!("Working directory");
            Ok(definition)
        })
        .await
        .unwrap();

        drop(db);
        let db = LocalDb::open_migrated_for_test(path).await.unwrap();
        let rows = list(&db, &thread).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].definition["description"], "Working directory");
        assert_eq!(
            get(&db, &node, "inspect")
                .await
                .unwrap()
                .unwrap()
                .definition,
            second
        );
        db.execute("DELETE FROM jobs WHERE id = 'owner'", ())
            .await
            .unwrap();
        assert!(list(&db, &node).await.unwrap().is_empty());
        assert!(delete(&db, &node, "inspect").await.is_err());
        assert_eq!(list(&db, &thread).await.unwrap().len(), 1);
        db.execute("DELETE FROM threads WHERE id = 'owner'", ())
            .await
            .unwrap();
        assert!(list(&db, &thread).await.unwrap().is_empty());
    }
}
