//! The short numbers that address check requests, check observations,
//! messages, operator messages, operator requests and run batches.
//!
//! Each of those rows keeps its UUID or hex storage id as its primary key and
//! protocol correlation value, and takes a `number` in its insert's own
//! statement (the `address_counters` triggers). The number is the only id a
//! canonical address renders. A legacy address naming the storage id still
//! resolves to the same row, and its reply names the mapping on one
//! `Adjusted:` line ([`legacy_adjustment`]).
//!
//! On the private store each number is UNIQUE within its scope, so a writer
//! that would repeat one fails rather than aliasing two rows. A team replica
//! keeps non-unique indexes, because two runners writing one replica before a
//! pull can mint the same number; there [`id_for_number`] refuses the
//! ambiguity instead.
//!
//! A writer whose transaction runs long draws its number first with
//! [`reserve`] and inserts the row carrying it, so the trigger never fires
//! inside that transaction.

use cairn_common::adjustment::Adjustment;

use super::{LocalDb, RowExt};

/// A resource kind addressed by a short number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Numbered {
    /// `cairn://p/{project}/check-requests/{n}`, numbered per project.
    CheckRequest,
    /// `cairn://p/{project}/check-observations/{n}`, numbered per project.
    CheckObservation,
    /// `cairn://p/{project}/messages/{n}`, numbered per database.
    Message,
    /// `cairn://operator/messages/{n}`, numbered per install.
    OperatorMessage,
    /// `cairn://requests/{n}`, numbered per install.
    OperatorRequest,
    /// `.../batches/{n}`, numbered per calling job (node or task).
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

    /// The `address_counters.kind` this kind counts under.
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

    /// The column a number is unique within, or `None` for one count per
    /// database.
    fn scope_column(self) -> Option<&'static str> {
        match self {
            Self::CheckRequest | Self::CheckObservation => Some("project_id"),
            Self::RunBatch => Some("job_id"),
            Self::Message | Self::OperatorMessage | Self::OperatorRequest => None,
        }
    }

    /// The key step a number resolves through (`address_lookup`).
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

    /// What the kind is called in a reply.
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

/// The number an address segment spells: plain ASCII digits, no sign, no
/// leading zero, at least 1.
pub fn parse_number(segment: &str) -> Option<u64> {
    let digits = !segment.is_empty()
        && segment.len() <= 19
        && segment.bytes().all(|byte| byte.is_ascii_digit())
        && !segment.starts_with('0');
    digits.then(|| segment.parse().ok()).flatten()
}

/// One addressed row: its storage id, its number, and whether the address
/// named it by the legacy storage id rather than the number.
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

/// The most storage ids an ambiguity refusal names.
const AMBIGUOUS_SHOWN: usize = 5;

/// The storage id of the row a number names within `scope`.
///
/// Two runners on one team replica can mint the same number before a pull.
/// A number that names more than one row is refused, naming each row's
/// storage id (which still addresses it), so an address never silently opens
/// a row other than the one its reply was about.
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

/// Draw the next number of `scope` (the empty string for a kind counted per
/// database) in its own short transaction, for a writer that then inserts its
/// row with that number set, which the insert trigger leaves alone.
///
/// The trigger bumps the scope's one counter row inside the insert's own
/// transaction, and Turso raises a write-write conflict eagerly: a long
/// transaction holding that row fails every other writer of the scope until it
/// commits, and itself fails whenever another writer committed a bump after its
/// snapshot began, re-running its whole body each time. A fresh check
/// observation writes its whole test manifest in one transaction, and under
/// concurrent lanes that exhausted its retries and threw the verdict away.
/// Drawn here, the counter is held for two statements. A transaction that fails
/// after drawing leaves a gap, which numbering already allows: a counter never
/// moves back.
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

/// The highest allocated number in this counter's scope, even after rows are
/// deleted. Reservations can leave gaps, so this is not proof a row existed.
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

/// The number a stored row took, or `None` when no row has that id (in
/// `scope`, for a scoped kind).
pub async fn number_of(
    db: &LocalDb,
    kind: Numbered,
    scope: Option<&str>,
    id: &str,
) -> Result<Option<u64>, String> {
    let map = |row: &turso::Row| row.opt_i64(0);
    // A storage id is unique on its own; the scope only narrows a lookup that
    // must stay inside one project or job.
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

/// Resolve an address segment: a number within `scope`, or a legacy storage
/// id. `None` when neither names a row.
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

/// The one line a reply carries when its address named a row by the legacy
/// storage id: the address as given, and the numbered address it is cited by.
pub fn legacy_adjustment(received: &str, canonical: &str) -> Adjustment {
    Adjustment::new(
        "address",
        format!("`{received}`"),
        format!("`{canonical}`"),
        "addressed by its number; the storage-id link still resolves to the same row",
    )
}

/// `body` with the legacy mapping on its first line when `resolved` came from
/// a storage id, unchanged otherwise.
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
        // Each project counts its own; a number or id from another is not found.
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
        // Unscoped, a storage id still names its row: what a filing reads back.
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

        // The run ledger writes with `INSERT OR IGNORE`, and an outer conflict
        // policy overrides every one inside a trigger: the counter must still
        // move, so each batch of a job takes its own number, and a repeated
        // insert of one batch takes none.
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

        // The private store refuses a row that repeats its scope's number.
        let repeated = db
            .execute(
                "INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms, number)
                 VALUES('twin', 'job', 'run', 'p', 2, 2)",
                (),
            )
            .await;
        assert!(repeated.is_err(), "a repeated run batch number was stored");

        // A number two rows share (a team replica's race, whose indexes are
        // not unique) is refused, naming both, never resolved to either; each
        // still opens by its storage id.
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

    /// Writers racing on one scope from several threads each take their own
    /// number, whether the insert trigger mints it or the writer drew it with
    /// [`reserve`], and none of them fails for it.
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
