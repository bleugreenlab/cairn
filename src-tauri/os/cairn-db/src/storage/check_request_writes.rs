use super::{DbResult, LocalDb, TrackedConnection};

pub async fn write_check_request_change(
    db: &LocalDb,
    sql: impl Into<String>,
    params: impl crate::turso::IntoParams,
) -> DbResult<u64> {
    db.execute(sql, params).await
}

pub async fn check_request_change_conn(
    conn: &TrackedConnection,
    sql: impl AsRef<str>,
    params: impl crate::turso::IntoParams,
) -> DbResult<u64> {
    Ok(conn.execute(sql, params).await?)
}
