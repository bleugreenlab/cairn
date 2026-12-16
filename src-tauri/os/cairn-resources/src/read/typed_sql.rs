//! Read-only SQL as typed rows for code, such as a JS cell's `db(sql)`.
//!
//! It reaches the same databases a `?sql=` read reaches, by the same target
//! resolution, read-only policy, time bound and row limits; it only skips the
//! rendering. Its statement arrives as a value rather than in a query string,
//! so it is never URL-decoded.

use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::sql_policy;
use cairn_core::internal::resource_support::sql_values::{
    maintenance_interruption, maintenance_retry_note, read_sql_rows_window, TypedSqlError,
    TypedSqlErrorKind, TypedSqlRead, TypedSqlRows,
};
use cairn_core::internal::storage::DbError;
use cairn_uri::CairnResource;

const DATABASE_TARGETS: &str =
    "a typed SQL read takes a database URI: cairn://db, or a thread's .../db (cairn:~/db from a thread)";

pub(crate) async fn read_typed_sql(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    read: &TypedSqlRead,
) -> Result<TypedSqlRows, TypedSqlError> {
    let target = read.target.trim();
    if target.contains(['?', '#']) {
        return Err(TypedSqlError::refused(format!(
            "{target}: {DATABASE_TARGETS}, without a query; the statement is passed on its own"
        )));
    }
    let resolved = super::resolve_read_target(orch, request, target)
        .await
        .map_err(TypedSqlError::refused)?;
    let (db, database) = match resolved.resource {
        CairnResource::Db => (orch.db.local.clone(), "cairn://db".to_string()),
        CairnResource::ThreadDb { project, home } => {
            sql_policy::refuse_retired_rulings(&read.sql).map_err(TypedSqlError::refused)?;
            let database = format!("{}/db", cairn_uri::build_thread_uri(&project, &home));
            match super::open_thread_store(orch, &project, &home).await {
                Ok(Some(db)) => (db, database),
                Ok(None) => {
                    return Err(TypedSqlError::refused(format!(
                        "{database} has not been created yet; write CREATE TABLE SQL to it first"
                    )))
                }
                Err(error) => return Err(TypedSqlError::refused(error)),
            }
        }
        CairnResource::DevDb => {
            return Err(TypedSqlError::refused(
                "cairn://dev/db relays rendered rows from another instance; a typed SQL read reads this instance's cairn://db or a thread's .../db",
            ))
        }
        _ => {
            return Err(TypedSqlError::refused(format!(
                "{}: {DATABASE_TARGETS}",
                resolved.identity
            )))
        }
    };
    sql_policy::validate_read_only_sql(&read.sql).map_err(TypedSqlError::refused)?;

    let ad_hoc = super::agent_sql_read(
        orch,
        request,
        &[QueryParam {
            key: "sql".to_string(),
            value: read.sql.clone(),
        }],
    )
    .await;
    let window = read.window();
    let started = std::time::Instant::now();
    let outcome = read_sql_rows_window(&db, ad_hoc, &read.sql, window).await;
    let page = match outcome {
        Ok(page) => page,
        Err(DbError::ReadBoundExceeded { bound, elapsed, .. }) => {
            return Err(TypedSqlError {
                kind: TypedSqlErrorKind::BoundExceeded,
                message: super::sql_read_bound_refusal(&database, &read.sql, bound, elapsed),
            })
        }
        Err(DbError::ReadInterruptedForMaintenance {
            elapsed,
            attempts,
            still_closed_after,
            ..
        }) => {
            return Err(TypedSqlError {
                kind: TypedSqlErrorKind::Maintenance,
                message: format!(
                    "{} Narrow it (an indexed predicate, a LIMIT) so it finishes between folds.",
                    maintenance_interruption(elapsed, attempts, still_closed_after)
                ),
            })
        }
        Err(error) => {
            return Err(TypedSqlError {
                kind: TypedSqlErrorKind::Failed,
                message: format!("SQL query failed after {:.1?}: {error}", started.elapsed()),
            })
        }
    };
    Ok(TypedSqlRows {
        database,
        columns: page.value.columns,
        rows: page.value.rows,
        window,
        cut: page.value.cut,
        elapsed: page.elapsed,
        notes: page.retried.iter().map(maintenance_retry_note).collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::internal::resource_support::sql_values::{
        SqlRowsCut, DB_SQL_MAX_LIMIT, TYPED_SQL_MAX_BYTES,
    };
    use cairn_db::turso::Value;

    fn request() -> McpCallbackRequest {
        McpCallbackRequest {
            tool: "read".to_string(),
            payload: serde_json::json!({}),
            ..Default::default()
        }
    }

    fn read(target: &str, sql: &str) -> TypedSqlRead {
        TypedSqlRead {
            target: target.to_string(),
            sql: sql.to_string(),
            offset: 0,
            limit: None,
            max_bytes: None,
        }
    }

    #[tokio::test]
    async fn typed_rows_keep_types_nulls_and_window() {
        let (orch, _dir) = super::super::tests::db_projection_orch().await;
        let mut query = read(
            "cairn://db",
            "SELECT id, label, note, data, amount FROM db_projection_rows ORDER BY id;",
        );
        query.offset = 0;
        query.limit = Some(2);
        let rows = read_typed_sql(&orch, &request(), &query).await.unwrap();
        assert_eq!(rows.database, "cairn://db");
        assert_eq!(rows.columns, ["id", "label", "note", "data", "amount"]);
        assert_eq!(
            rows.rows[0],
            [
                Value::Integer(1),
                Value::Text("alpha".into()),
                Value::Null,
                Value::Blob(Vec::new()),
                Value::Real(1.25),
            ]
        );
        assert_eq!(rows.rows.len(), 2);
        assert_eq!(rows.cut, Some(SqlRowsCut::RowLimit));
        let json = rows.to_js_json();
        assert_eq!(json["rows"][0][2], serde_json::Value::Null);
        assert_eq!(
            json["rows"][1][3],
            serde_json::json!({"$blob": {"encoding": "base64", "data": "AAECCv8="}})
        );
        assert_eq!(json["hasMore"], true);
        assert_eq!(json["cut"], "rowLimit");
        assert_eq!(json["limit"], 2);

        query.offset = 2;
        let rest = read_typed_sql(&orch, &request(), &query).await.unwrap();
        assert_eq!(rest.rows.len(), 1);
        assert_eq!(rest.rows[0][1], Value::Text("charlie".into()));
        assert_eq!(rest.cut, None);
        assert_eq!(rest.to_js_json()["hasMore"], false);
    }

    #[tokio::test]
    async fn limits_clamp_to_the_sql_read_ceilings_and_the_byte_budget_cuts_explicitly() {
        let (orch, _dir) = super::super::tests::db_projection_orch().await;
        let mut query = read(
            "cairn://db",
            "SELECT label FROM db_projection_rows ORDER BY id",
        );
        query.limit = Some(usize::MAX);
        query.max_bytes = Some(usize::MAX);
        let all = read_typed_sql(&orch, &request(), &query).await.unwrap();
        assert_eq!(all.window.limit, DB_SQL_MAX_LIMIT);
        assert_eq!(all.window.max_bytes, TYPED_SQL_MAX_BYTES);
        assert_eq!(all.rows.len(), 3);

        // "alpha" and "bravo" are 10 bytes; "charlie" would make 17.
        query.max_bytes = Some(12);
        let cut = read_typed_sql(&orch, &request(), &query).await.unwrap();
        assert_eq!(cut.rows.len(), 2);
        assert_eq!(cut.cut, Some(SqlRowsCut::ByteBudget));
        assert_eq!(cut.to_js_json()["cut"], "byteBudget");
    }

    #[tokio::test]
    async fn integers_past_js_precision_are_exact_strings() {
        let (orch, _dir) = super::super::tests::db_projection_orch().await;
        let query = read(
            "cairn://db",
            "SELECT 9007199254740991 AS safe, 9007199254740992 AS past, -9223372036854775808 AS min, 0.1 AS tenth, 1e308 * 10 AS inf",
        );
        let rows = read_typed_sql(&orch, &request(), &query).await.unwrap();
        let json = rows.to_js_json();
        let row = &json["rows"][0];
        assert_eq!(row[0], serde_json::json!(9_007_199_254_740_991_i64));
        assert_eq!(row[1], serde_json::json!({"$integer": "9007199254740992"}));
        assert_eq!(
            row[2],
            serde_json::json!({"$integer": "-9223372036854775808"})
        );
        assert_eq!(serde_json::to_string(&row[3]).unwrap(), "0.1");
        assert_eq!(row[4], serde_json::json!({"$real": "Infinity"}));
    }

    #[tokio::test]
    async fn refuses_what_a_sql_read_refuses_before_it_runs() {
        let (orch, _dir) = super::super::tests::db_projection_orch().await;
        let refusal = |target: &'static str, sql: &'static str| {
            let orch = &orch;
            async move {
                read_typed_sql(orch, &request(), &read(target, sql))
                    .await
                    .unwrap_err()
            }
        };

        let write = refusal("cairn://db", "DELETE FROM db_projection_rows").await;
        assert_eq!(write.kind, TypedSqlErrorKind::Refused);
        let two = refusal("cairn://db", "SELECT 1; SELECT 2").await;
        assert_eq!(two.kind, TypedSqlErrorKind::Refused);

        let queried = refusal("cairn://db?sql=SELECT 1", "SELECT 1").await;
        assert!(queried.message.contains("without a query"), "{queried}");
        let not_db = refusal("cairn://skills", "SELECT 1").await;
        assert!(not_db.message.contains("database URI"), "{not_db}");
        let dev = refusal("cairn://dev/db", "SELECT 1").await;
        assert!(dev.message.contains("cairn://dev/db"), "{dev}");

        // Percent escapes are literal SQL text, never decoded.
        let literal = read_typed_sql(&orch, &request(), &read("cairn://db", "SELECT '%41'"))
            .await
            .unwrap();
        assert_eq!(literal.rows[0][0], Value::Text("%41".into()));

        let failed = refusal("cairn://db", "SELECT nope FROM db_projection_rows").await;
        assert_eq!(failed.kind, TypedSqlErrorKind::Failed);
    }
}
