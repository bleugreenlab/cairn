use super::*;

#[doc(hidden)]
pub struct ThreadSql<'a> {
    db: &'a LocalDb,
}

#[doc(hidden)]
pub struct ThreadWriter<'a> {
    db: &'a LocalDb,
    owner: &'a str,
}

impl<'a> ThreadSql<'a> {
    #[doc(hidden)]
    pub fn new(db: &'a LocalDb) -> Self {
        Self { db }
    }

    #[doc(hidden)]
    pub fn writer(&self, owner: &'a str) -> ThreadWriter<'a> {
        ThreadWriter { db: self.db, owner }
    }

    #[doc(hidden)]
    pub async fn read(
        &self,
        owner: &str,
        sql: &str,
        params: Vec<Value>,
    ) -> Result<StatementResult, String> {
        let scope = SqlScope::Thread(owner.to_owned());
        let sql = sql.to_owned();
        self.db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = scope.query(conn, &sql, params).await?;
                    let mut result = StatementResult {
                        columns: rows.column_names(),
                        ..StatementResult::default()
                    };
                    while let Some(row) = rows.next().await? {
                        result.rows.push(row_values(&row)?);
                    }
                    Ok(result)
                })
            })
            .await
            .map_err(|error| error.to_string())
    }
}

impl ThreadWriter<'_> {
    #[doc(hidden)]
    pub async fn execute(
        &self,
        sql: &str,
        params: Vec<Vec<Value>>,
    ) -> Result<Vec<StatementResult>, String> {
        let batch = parse_batch(sql, params).map_err(|error| error.to_string())?;
        let ddl = batch
            .iter()
            .filter(|statement| statement.is_schema_change())
            .count();
        let owner = self.owner.to_owned();
        transact(self.db, self.owner, ddl, move |conn| {
            let (owner, batch) = (owner.clone(), batch.clone());
            Box::pin(async move {
                let mut results = Vec::with_capacity(batch.len());
                for statement in &batch {
                    results.push(statement.execute(conn, &owner).await?);
                }
                Ok(results)
            })
        })
        .await
        .map_err(|error| error.to_string())
    }
}
