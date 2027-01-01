use std::time::Duration;

use cairn_core_base::storage::{AdHocRead, DbError, LocalDb};
use cairn_db::storage::metrics::AlertOp;
use cairn_db::turso::Value;

use crate::routes::TriggerClause;
use cairn_core_base::resource_support::{
    sql_policy::{parameter_count, sql_tokens, validate_read_only_sql},
    sql_values::enter_query_only,
};

const QUERY_BOUND: Duration = Duration::from_millis(250);
const READ_DEADLINE: Duration = Duration::from_secs(1);

#[derive(Debug, thiserror::Error)]
pub(super) enum QueryReadError {
    #[error("the application database is busy or under maintenance; try again shortly")]
    Deferred,
    #[error("{0}")]
    Query(String),
}

#[derive(Debug, Clone)]
pub(super) struct QuerySpec {
    sql: String,
    op: AlertOp,
    negate: bool,
    pub(super) threshold: f64,
}

impl QuerySpec {
    pub(super) fn parse(clause: &TriggerClause) -> Result<Self, String> {
        let sql = clause
            .get("sql")
            .and_then(serde_json::Value::as_str)
            .ok_or("query gate requires a SQL string in `sql`")?
            .trim();
        validate_read_only_sql(sql)?;
        if !matches!(
            sql_tokens(sql).first().map(String::as_str),
            Some("SELECT" | "WITH")
        ) {
            return Err("query gate SQL must be a SELECT or read-only WITH statement".into());
        }
        if parameter_count(sql) != 0 {
            return Err("query gate SQL cannot use bind parameters".into());
        }
        let comparison = clause
            .get("comparison")
            .and_then(serde_json::Value::as_str)
            .ok_or("query gate requires a string `comparison`")?;
        let (op, negate) = if comparison == "!=" {
            (AlertOp::Eq, true)
        } else {
            (
                AlertOp::parse(comparison)
                    .map_err(|_| "query gate comparison must be one of <, <=, >, >=, =, !=")?,
                false,
            )
        };
        let threshold = clause
            .get("threshold")
            .and_then(serde_json::Value::as_f64)
            .filter(|value| value.is_finite())
            .ok_or("query gate requires a finite numeric `threshold`")?;
        Ok(Self {
            sql: sql.to_owned(),
            op,
            negate,
            threshold,
        })
    }

    pub(super) fn matches(&self, reading: f64) -> bool {
        reading.is_finite() && (self.op.holds(reading, self.threshold) != self.negate)
    }

    pub(super) async fn read(&self, db: &LocalDb) -> Result<f64, QueryReadError> {
        let read = db.read_ad_hoc(
            AdHocRead {
                bound: QUERY_BOUND,
                on_behalf_of: None,
            },
            |conn| {
                let sql = self.sql.clone();
                Box::pin(async move {
                    enter_query_only(conn).await;
                    let mut rows = conn.query(&sql, ()).await?;
                    let Some(row) = rows.next().await? else {
                        return Err(DbError::internal("query gate SQL returned no rows"));
                    };
                    if row.column_count() != 1 {
                        return Err(DbError::internal(
                            "query gate SQL must return exactly one column",
                        ));
                    }
                    let value = match row.get_value(0)? {
                        Value::Integer(value) => value as f64,
                        Value::Real(value) if value.is_finite() => value,
                        _ => {
                            return Err(DbError::internal(
                                "query gate SQL must return a finite numeric value",
                            ));
                        }
                    };
                    if rows.next().await?.is_some() {
                        return Err(DbError::internal(
                            "query gate SQL must return exactly one row",
                        ));
                    }
                    Ok(value)
                })
            },
        );
        tokio::time::timeout(READ_DEADLINE, read)
            .await
            .map_err(|_| QueryReadError::Deferred)?
            .map(|outcome| outcome.value)
            .map_err(|error| match error {
                DbError::ReadBoundExceeded { bound, .. } => {
                    QueryReadError::Query(format!("query gate SQL timed out after {bound:?}"))
                }
                error if error.is_transient() => QueryReadError::Deferred,
                error => QueryReadError::Query(error.to_string()),
            })
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod testing {
    use super::{LocalDb, TriggerClause};

    pub struct QuerySpec(super::QuerySpec);

    impl QuerySpec {
        pub fn parse(clause: &TriggerClause) -> Result<Self, String> {
            super::QuerySpec::parse(clause).map(Self)
        }

        pub fn comparison(&self) -> &'static str {
            if self.0.negate {
                "!="
            } else {
                self.0.op.as_str()
            }
        }

        pub fn matches(&self, reading: f64) -> bool {
            self.0.matches(reading)
        }

        pub async fn read(&self, db: &LocalDb) -> Result<f64, String> {
            self.0.read(db).await.map_err(|error| error.to_string())
        }
    }
}
