use cairn_common::adjustment::Adjustment;

use super::{LocalDb, RowExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Numbered {
    CheckRequest,
    CheckObservation,
    Message,
    OperatorMessage,
    OperatorRequest,
    RunBatch,
}

impl Numbered {
    fn table(self) -> &'static str {
        match self {
            Self::CheckRequest => "check_requests",
            Self::CheckObservation => "check_result_observations",
            Self::Message => "messages",
            Self::OperatorMessage => "operator_messages",
            Self::OperatorRequest => "requests",
            Self::RunBatch => "run_batch_requests",
        }
    }

    fn id_column(self) -> &'static str {
        match self {
            Self::RunBatch => "request_id",
            _ => "id",
        }
    }

    fn counter_kind(self) -> &'static str {
        match self {
            Self::CheckRequest => "check_request",
            Self::CheckObservation => "check_observation",
            Self::Message => "message",
            Self::OperatorMessage => "operator_message",
            Self::OperatorRequest => "operator_request",
            Self::RunBatch => "run_batch",
        }
    }

    fn scope_column(self) -> Option<&'static str> {
        match self {
            Self::CheckRequest | Self::CheckObservation => Some("project_id"),
            Self::RunBatch => Some("job_id"),
            Self::Message | Self::OperatorMessage | Self::OperatorRequest => None,
        }
    }

    fn by_number(self) -> &'static super::address_lookup::KeyStep {
        use super::address_lookup as steps;
        match self {
            Self::CheckRequest => &steps::CHECK_REQUEST_BY_NUMBER,
            Self::CheckObservation => &steps::CHECK_OBSERVATION_BY_NUMBER,
            Self::Message => &steps::MESSAGE_BY_NUMBER,
            Self::OperatorMessage => &steps::OPERATOR_MESSAGE_BY_NUMBER,
            Self::OperatorRequest => &steps::OPERATOR_REQUEST_BY_NUMBER,
            Self::RunBatch => &steps::RUN_BATCH_BY_NUMBER,
        }
    }

    pub fn noun(self) -> &'static str {
        match self {
            Self::CheckRequest => "check request",
            Self::CheckObservation => "check observation",
            Self::Message => "message",
            Self::OperatorMessage => "operator message",
            Self::OperatorRequest => "operator request",
            Self::RunBatch => "run batch",
        }
    }
}

pub fn parse_number(segment: &str) -> Option<u64> {
    let digits = !segment.is_empty()
        && segment.len() <= 19
        && segment.bytes().all(|byte| byte.is_ascii_digit())
        && !segment.starts_with('0');
    digits.then(|| segment.parse().ok()).flatten()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved {
    pub id: String,
    pub number: u64,
    pub legacy: bool,
}

fn scope_clause(kind: Numbered) -> String {
    kind.scope_column()
        .map(|column| format!(" AND {column} = ?2"))
        .unwrap_or_default()
}

const AMBIGUOUS_SHOWN: usize = 5;

pub async fn id_for_number(
    db: &LocalDb,
    kind: Numbered,
    scope: Option<&str>,
    number: u64,
) -> Result<Option<String>, String> {
    let wide = i64::try_from(number).map_err(|error| error.to_string())?;
    let scope = match (kind.scope_column(), scope) {
        (Some(_), None) => return Ok(None),
        (Some(_), Some(scope)) => Some(scope.to_string()),
        (None, _) => None,
    };
    let step = kind.by_number();
    let result = db
        .read(move |conn| {
            let scope = scope.clone();
            Box::pin(async move {
                let rows = match scope {
                    Some(scope) => step.fetch_all(conn, (wide, scope)).await?,
                    None => step.fetch_all(conn, (wide,)).await?,
                };
                rows.iter()
                    .map(|row| row.text(0))
                    .collect::<super::DbResult<Vec<_>>>()
            })
        })
        .await;
    let mut ids = result.map_err(|error| format!("look up {} {number}: {error}", kind.noun()))?;
    if ids.len() <= 1 {
        return Ok(ids.pop());
    }
    let more = if ids.len() > AMBIGUOUS_SHOWN {
        ids.truncate(AMBIGUOUS_SHOWN);
        ", and more"
    } else {
        ""
    };
    let listed = ids
        .iter()
        .map(|id| format!("`{id}`"))
        .collect::<Vec<_>>()
        .join(", ");
    Err(format!(
        "{} {number} is ambiguous: more than one row took that number ({listed}{more}). Address the one you mean by its storage id.",
        kind.noun()
    ))
}

pub async fn reserve(db: &LocalDb, kind: Numbered, scope: &str) -> super::DbResult<u64> {
    let counter = kind.counter_kind();
    let scope_value = scope.to_string();
    let last = db
        .write(move |conn| {
            let binds = vec![
                turso::Value::Text(counter.to_string()),
                turso::Value::Text(scope_value.clone()),
            ];
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO address_counters (kind, scope, last)
                     SELECT ?1, ?2, 0
                      WHERE NOT EXISTS (SELECT 1 FROM address_counters
                                         WHERE kind = ?1 AND scope = ?2)",
                    binds.clone(),
                )
                .await?;
                conn.execute(
                    "UPDATE address_counters SET last = last + 1 WHERE kind = ?1 AND scope = ?2",
                    binds.clone(),
                )
                .await?;
                let mut rows = conn
                    .query(
                        "SELECT last FROM address_counters WHERE kind = ?1 AND scope = ?2",
                        binds,
                    )
                    .await?;
                let row = rows
                    .next()
                    .await?
                    .ok_or_else(|| super::DbError::internal("address counter vanished"))?;
                row.i64(0)
            })
        })
        .await?;
    u64::try_from(last)
        .map_err(|error| super::DbError::Row(format!("{} counter {last}: {error}", kind.noun())))
}

pub async fn allocated_max(db: &LocalDb, kind: Numbered, scope: &str) -> Result<u64, String> {
    let last = db
        .query_opt(
            "SELECT last FROM address_counters WHERE kind = ?1 AND scope = ?2",
            (kind.counter_kind().to_string(), scope.to_string()),
            |row| row.i64(0),
        )
        .await
        .map_err(|error| format!("read {} allocated counter: {error}", kind.noun()))?
        .unwrap_or(0);
    u64::try_from(last).map_err(|error| format!("{} counter {last}: {error}", kind.noun()))
}

pub async fn number_of(
    db: &LocalDb,
    kind: Numbered,
    scope: Option<&str>,
    id: &str,
) -> Result<Option<u64>, String> {
    let map = |row: &turso::Row| row.opt_i64(0);
    let result = match (kind.scope_column(), scope) {
        (Some(_), Some(scope)) => {
            let sql = format!(
                "SELECT number FROM {} WHERE {} = ?1{}",
                kind.table(),
                kind.id_column(),
                scope_clause(kind)
            );
            db.query_opt(sql, (id.to_string(), scope.to_string()), map)
                .await
        }
        _ => {
            let sql = format!(
                "SELECT number FROM {} WHERE {} = ?1",
                kind.table(),
                kind.id_column()
            );
            db.query_opt(sql, (id.to_string(),), map).await
        }
    };
    result
        .map(|number| {
            number
                .flatten()
                .and_then(|number| u64::try_from(number).ok())
        })
        .map_err(|error| format!("read the number of {} {id}: {error}", kind.noun()))
}

pub async fn resolve(
    db: &LocalDb,
    kind: Numbered,
    scope: Option<&str>,
    segment: &str,
) -> Result<Option<Resolved>, String> {
    if let Some(number) = parse_number(segment) {
        return Ok(id_for_number(db, kind, scope, number)
            .await?
            .map(|id| Resolved {
                id,
                number,
                legacy: false,
            }));
    }
    Ok(number_of(db, kind, scope, segment)
        .await?
        .map(|number| Resolved {
            id: segment.to_string(),
            number,
            legacy: true,
        }))
}

pub fn legacy_adjustment(received: &str, canonical: &str) -> Adjustment {
    Adjustment::new(
        "address",
        format!("`{received}`"),
        format!("`{canonical}`"),
        "addressed by its number; the storage-id link still resolves to the same row",
    )
}

pub fn with_legacy_line(
    resolved: &Resolved,
    received: &str,
    canonical: &str,
    body: String,
) -> String {
    if resolved.legacy {
        format!("{}\n\n{body}", legacy_adjustment(received, canonical))
    } else {
        body
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_number_is_plain_positive_digits() {
        assert_eq!(parse_number("12"), Some(12));
        assert_eq!(parse_number("1"), Some(1));
        for not in [
            "",
            "0",
            "012",
            "+1",
            "-1",
            "1a",
            "2ceba732",
            "99999999999999999999",
        ] {
            assert_eq!(parse_number(not), None, "{not}");
        }
    }

    #[tokio::test]
    async fn allocated_max_survives_gaps_and_keeps_scopes_and_kinds_separate() {
        let db = crate::storage::migrated_test_db("address-allocated-max").await;
        assert_eq!(
            allocated_max(&db, Numbered::CheckObservation, "p")
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            reserve(&db, Numbered::CheckObservation, "p").await.unwrap(),
            1
        );
        assert_eq!(
            reserve(&db, Numbered::CheckObservation, "p").await.unwrap(),
            2
        );
        assert_eq!(
            allocated_max(&db, Numbered::CheckObservation, "p")
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            allocated_max(&db, Numbered::CheckObservation, "q")
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            allocated_max(&db, Numbered::CheckRequest, "p")
                .await
                .unwrap(),
            0
        );
    }

    #[tokio::test]
    async fn a_segment_resolves_by_number_or_by_legacy_id_within_its_scope() {
        let db = crate::storage::migrated_test_db("address-numbers").await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','default','P','p','/tmp/p',1,1), ('q','default','Q','q','/tmp/q',1,1);
             INSERT INTO check_requests(id, project_id, suite, consumer, requester_ref, priority, state,
                                        accepted_at_ms, state_since_ms, updated_ms)
               VALUES('2ceba732-1436-45ad-aca2-7ecac587b852','p','s','requested','operator','review_check','recorded',1,1,1),
                     ('other','q','s','requested','operator','review_check','recorded',2,2,2);",
        )
        .await
        .unwrap();
        let uuid = "2ceba732-1436-45ad-aca2-7ecac587b852";
        assert_eq!(
            resolve(&db, Numbered::CheckRequest, Some("p"), "1")
                .await
                .unwrap(),
            Some(Resolved {
                id: uuid.into(),
                number: 1,
                legacy: false
            })
        );
        assert_eq!(
            resolve(&db, Numbered::CheckRequest, Some("p"), uuid)
                .await
                .unwrap(),
            Some(Resolved {
                id: uuid.into(),
                number: 1,
                legacy: true
            })
        );
        assert_eq!(
            resolve(&db, Numbered::CheckRequest, Some("q"), "1")
                .await
                .unwrap()
                .map(|r| r.id),
            Some("other".to_string())
        );
        assert_eq!(
            resolve(&db, Numbered::CheckRequest, Some("q"), uuid)
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            resolve(&db, Numbered::CheckRequest, Some("p"), "9")
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            number_of(&db, Numbered::CheckRequest, None, uuid)
                .await
                .unwrap(),
            Some(1)
        );

        let resolved = resolve(&db, Numbered::CheckRequest, Some("p"), uuid)
            .await
            .unwrap()
            .unwrap();
        let body = with_legacy_line(
            &resolved,
            &format!("cairn://p/p/check-requests/{uuid}"),
            "cairn://p/p/check-requests/1",
            "# Check request 1".into(),
        );
        let mut lines = body.lines();
        assert_eq!(
            lines.next(),
            Some(
                "Adjusted: `address` `cairn://p/p/check-requests/2ceba732-1436-45ad-aca2-7ecac587b852` \u{2192} `cairn://p/p/check-requests/1` (addressed by its number; the storage-id link still resolves to the same row)."
            )
        );
        assert_eq!(body.matches("Adjusted:").count(), 1);

        for id in ["b1", "b2", "b1", "b3"] {
            db.execute(
                "INSERT OR IGNORE INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms)
                 VALUES(?1, 'job', 'run', 'p', 1)",
                (id.to_string(),),
            )
            .await
            .unwrap();
        }
        for (id, number) in [("b1", 1), ("b2", 2), ("b3", 3)] {
            assert_eq!(
                number_of(&db, Numbered::RunBatch, Some("job"), id)
                    .await
                    .unwrap(),
                Some(number),
                "{id}"
            );
        }

        let repeated = db
            .execute(
                "INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms, number)
                 VALUES('twin', 'job', 'run', 'p', 2, 2)",
                (),
            )
            .await;
        assert!(repeated.is_err(), "a repeated run batch number was stored");

        db.execute_script(
            "DROP INDEX idx_run_batch_requests_number;
             CREATE INDEX idx_run_batch_requests_number ON run_batch_requests(job_id, number);
             INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms, number)
               VALUES('twin', 'job', 'run', 'p', 2, 2);",
        )
        .await
        .unwrap();
        let refusal = resolve(&db, Numbered::RunBatch, Some("job"), "2")
            .await
            .unwrap_err();
        assert!(
            refusal.starts_with("run batch 2 is ambiguous")
                && refusal.contains("`b2`")
                && refusal.contains("`twin`"),
            "{refusal}"
        );
        assert_eq!(
            resolve(&db, Numbered::RunBatch, Some("job"), "twin")
                .await
                .unwrap()
                .map(|r| (r.id, r.number)),
            Some(("twin".to_string(), 2))
        );
    }

    #[test]
    fn racing_writers_each_take_their_own_number() {
        const WRITERS: usize = 6;
        const ROUNDS: usize = 20;
        let runtime = crate::storage::race_runtime();
        let db = runtime.block_on(async {
            let db = crate::storage::migrated_test_db("address-numbers-race").await;
            db.execute_script(
                "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                   VALUES('p','default','P','p','/tmp/p',1,1);",
            )
            .await
            .unwrap();
            db
        });
        let observe = |id: String, number: Option<u64>| {
            let number = number.map_or(turso::Value::Null, |n| turso::Value::Integer(n as i64));
            db.execute(
                "INSERT INTO check_result_observations(id, project_id, commit_sha, tree_hash, check_name,
                    input_hash, environment_fingerprint, exit_code, verdict, complete, reusable,
                    parser_version, result_schema_version, ran_at, duration_ms, cadence, output_tail, number)
                 VALUES(?1, 'p', 'c', 't', 'rust', ?1, 'env', 0, 'passed', 1, 1, 1, 1, 1, 1, 'manual', 'ok', ?2)",
                vec![turso::Value::Text(id), number],
            )
        };
        for round in 0..ROUNDS {
            let handle = runtime.handle();
            let outcomes = crate::storage::race_on_threads((0..WRITERS).map(|writer| {
                let db = &db;
                let observe = &observe;
                move || {
                    handle.block_on(async move {
                        let key = format!("{round}-{writer}");
                        db.execute(
                            "INSERT INTO messages(id, channel_type, sender_name, content, created_at)
                             VALUES(?1, 'project', 'a', 'raced', 1)",
                            (format!("m{key}"),),
                        )
                        .await
                        .map_err(|error| format!("message {key}: {error}"))?;
                        db.execute(
                            "INSERT OR IGNORE INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms)
                             VALUES(?1, 'job', 'run', 'p', 1)",
                            (format!("b{key}"),),
                        )
                        .await
                        .map_err(|error| format!("batch {key}: {error}"))?;
                        observe(format!("t{key}"), None)
                            .await
                            .map_err(|error| format!("triggered observation {key}: {error}"))?;
                        let drawn = reserve(db, Numbered::CheckObservation, "p")
                            .await
                            .map_err(|error| format!("reserve {key}: {error}"))?;
                        observe(format!("r{key}"), Some(drawn))
                            .await
                            .map_err(|error| format!("drawn observation {key}: {error}"))?;
                        Ok::<_, String>(())
                    })
                }
            }));
            for outcome in outcomes {
                outcome.unwrap();
            }
        }

        let written = (WRITERS * ROUNDS) as i64;
        for (sql, expected) in [
            (
                "SELECT COUNT(*), COUNT(DISTINCT number), MAX(number) FROM messages",
                written,
            ),
            (
                "SELECT COUNT(*), COUNT(DISTINCT number), MAX(number) FROM run_batch_requests WHERE job_id = 'job'",
                written,
            ),
            (
                "SELECT COUNT(*), COUNT(DISTINCT number), MAX(number) FROM check_result_observations WHERE project_id = 'p'",
                2 * written,
            ),
        ] {
            let counts = runtime
                .block_on(db.query_one(sql, (), |row| {
                    Ok((row.i64(0)?, row.i64(1)?, row.i64(2)?))
                }))
                .unwrap();
            assert_eq!(counts, (expected, expected, expected), "{sql}");
        }
    }
}
