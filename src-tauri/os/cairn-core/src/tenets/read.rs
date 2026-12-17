//! The read projection: a stored tenet plus what it means.
//!
//! Derived fields are computed here rather than stored: the successor from the
//! project's `tenet_supersessions` rows, the gated executions from `execution_gates`, and
//! the labels a surface prints beside a verdict.

use std::collections::HashMap;

use cairn_common::identity::display::PrincipalAliases;
use cairn_common::identity::PrincipalRef;
use serde::Serialize;

use super::policy::{release_label, TenetRelease};
use super::{
    tenet_uri, AnswerSource, TenetOrigin, TenetRow, TenetStatus, Verdict, TABLE, TENET_GATE_FACT,
};
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

const COLUMNS: &str = "t.id, t.project_id, t.number, t.proposing_thread_id, t.slug, t.statement,
    t.status, t.verdict, t.comment, t.answered_by_json, t.answer_source, t.answered_at,
    t.origin, t.legacy_json, t.contradiction_alerted_at,
    t.proposer_principal_json, t.created_at, t.updated_at, t.rationale, t.revision,
    t.answered_revision";

/// A `SELECT` of every stored column from `tenets t` under `filter`.
pub(super) fn select_sql(filter: &str) -> String {
    format!("SELECT {COLUMNS} FROM {TABLE} t WHERE {filter}")
}

fn json_column<T: serde::de::DeserializeOwned>(
    value: Option<String>,
    column: &str,
) -> DbResult<Option<T>> {
    value
        .map(|text| {
            serde_json::from_str(&text)
                .map_err(|error| DbError::Row(format!("tenets.{column}: {error}")))
        })
        .transpose()
}

/// Decode one row selected with [`select_sql`]. `supersedes` lives in its own
/// table, so it is left empty here: [`row_conn`] and the views fill it.
pub(super) fn decode(row: &cairn_db::turso::Row) -> DbResult<TenetRow> {
    let status = row.text(6)?;
    let origin = row.text(12)?;
    let answer_source = row.opt_text(10)?;
    Ok(TenetRow {
        id: row.text(0)?,
        project_id: row.text(1)?,
        number: row.i64(2)?,
        proposing_thread_id: row.text(3)?,
        slug: row.opt_text(4)?,
        statement: row.text(5)?,
        rationale: row.opt_text(18)?,
        status: TenetStatus::parse(&status)
            .ok_or_else(|| DbError::Row(format!("tenets.status: unknown {status}")))?,
        verdict: match row.opt_text(7)? {
            Some(verdict) => Some(
                Verdict::parse(&verdict)
                    .ok_or_else(|| DbError::Row(format!("tenets.verdict: unknown {verdict}")))?,
            ),
            None => None,
        },
        comment: row.opt_text(8)?,
        answered_by: json_column(row.opt_text(9)?, "answered_by_json")?,
        answer_source: match answer_source {
            Some(source) => {
                Some(AnswerSource::parse(&source).ok_or_else(|| {
                    DbError::Row(format!("tenets.answer_source: unknown {source}"))
                })?)
            }
            None => None,
        },
        answered_at: row.opt_i64(11)?,
        supersedes: Vec::new(),
        revision: row.i64(19)?,
        answered_revision: row.opt_i64(20)?,
        origin: TenetOrigin::parse(&origin)
            .ok_or_else(|| DbError::Row(format!("tenets.origin: unknown {origin}")))?,
        legacy: json_column(row.opt_text(13)?, "legacy_json")?,
        contradiction_alerted_at: row.opt_i64(14)?,
        proposer: json_column(Some(row.text(15)?), "proposer_principal_json")?
            .ok_or_else(|| DbError::Row("tenets.proposer_principal_json: missing".into()))?,
        created_at: row.i64(16)?,
        updated_at: row.i64(17)?,
    })
}

/// The row for tenet `number` in `project_id`, read on the caller's connection.
pub(crate) async fn row_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    number: i64,
) -> DbResult<Option<TenetRow>> {
    let mut rows = conn
        .query(
            &select_sql("t.project_id = ?1 AND t.number = ?2"),
            cairn_db::turso::params![project_id, number],
        )
        .await?;
    let Some(mut tenet) = rows.next().await?.map(|row| decode(&row)).transpose()? else {
        return Ok(None);
    };
    drop(rows);
    let mut rows = conn
        .query(
            "SELECT superseded_number FROM tenet_supersessions
             WHERE tenet_id = ?1 ORDER BY superseded_number",
            cairn_db::turso::params![tenet.id.as_str()],
        )
        .await?;
    while let Some(row) = rows.next().await? {
        tenet.supersedes.push(row.i64(0)?);
    }
    Ok(Some(tenet))
}

/// What a tenet address finds in one database.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum TenetLookup {
    /// The tenet's PROJECT has no row here: this host cannot see it, which is
    /// silence, never evidence that the tenet is gone.
    Unreachable,
    /// The project is here and the tenet is not: it never existed, or it was
    /// an unanswered proposal deleted with its thread.
    Missing,
    Found(Box<TenetRow>),
}

/// Look up tenet `number` of the project keyed `project_key`.
pub(crate) async fn lookup_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_key: &str,
    number: i64,
) -> DbResult<TenetLookup> {
    let mut rows = conn
        .query(
            "SELECT id FROM projects WHERE key = ?1 COLLATE NOCASE LIMIT 1",
            cairn_db::turso::params![cairn_uri::canonical_project(project_key)],
        )
        .await?;
    let Some(project_id) = rows.next().await?.map(|row| row.text(0)).transpose()? else {
        return Ok(TenetLookup::Unreachable);
    };
    drop(rows);
    Ok(match row_conn(conn, &project_id, number).await? {
        Some(row) => TenetLookup::Found(Box::new(row)),
        None => TenetLookup::Missing,
    })
}

/// An execution held (or once held) on a tenet's verdict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TenetGate {
    pub execution_id: String,
    /// The gated issue's canonical URI, when the execution belongs to one.
    pub issue: Option<String>,
    pub exec_seq: Option<i64>,
    /// This tenet's gate is met. The execution may still wait on its other
    /// gates.
    pub satisfied: bool,
    /// The execution has started: every gate it waited on is met, or it was
    /// released by hand.
    pub released: bool,
    /// Still waiting on THIS tenet: its gate is unmet and not foreclosed, and
    /// the execution has not released.
    pub held: bool,
    pub foreclosed: bool,
}

/// One automatic evidence judgement about a tenet. Agents never write these.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TenetEvidence {
    pub source_uri: String,
    /// `supports`, `contradicts`, or `retires`.
    pub sign: String,
    /// The probability of the chosen sign. Measured when `measured_by` is set;
    /// otherwise the judge reported it about itself.
    pub confidence: f64,
    /// `native` or `logprobs`, as the models facet's `decide` measured it.
    /// `None` for a row written before evidence was judged through `decide`.
    pub measured_by: Option<String>,
    pub evaluated_at: i64,
    /// The proposing thread's judgment that this row misreads the work, when
    /// it made one. The row and its sign stand either way.
    pub dismissal: Option<EvidenceDismissal>,
    /// For a `retires` row, the retired names from the merged diff that the
    /// tenet's text carries; empty otherwise.
    pub matched_terms: Vec<String>,
}

/// A proposing thread's dismissal of one evidence row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EvidenceDismissal {
    pub at: i64,
    pub by_thread_id: String,
    /// `project/name` of the dismissing thread, or its id when the thread row
    /// is gone.
    pub by: String,
    pub reason: String,
}

impl TenetEvidence {
    /// The confidence with how it was measured, as an expanded evidence line
    /// prints it: `0.82 logprobs`, or `0.82 self-reported` for a row that
    /// predates measurement.
    pub fn measurement(&self) -> String {
        format!(
            "{:.2} {}",
            self.confidence,
            self.measured_by.as_deref().unwrap_or("self-reported")
        )
    }
}

/// A tenet the operator recorded as superseded by an already-approved one,
/// after its verdict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AddedSupersession {
    pub number: i64,
    /// Who added it, printed the way an answerer is.
    pub added_by: Option<String>,
    pub added_at: i64,
}

/// A tenet as every surface reads it.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TenetView {
    #[serde(flatten)]
    pub row: TenetRow,
    pub uri: String,
    pub project_key: String,
    /// `project/name` of the proposing thread, or its id when the thread row
    /// is gone.
    pub proposing_thread: String,
    /// The bare name of the proposing thread, when its row resolves.
    pub proposing_thread_name: Option<String>,
    /// The approved tenet that replaced this one.
    pub superseded_by: Option<i64>,
    /// The entries of `supersedes` the operator added after this tenet was
    /// approved, rather than ones its proposal named.
    pub supersedes_added: Vec<AddedSupersession>,
    /// Who answered, as it is always printed beside the verdict.
    pub answerer_label: Option<String>,
    /// What this project's tenet gates release on.
    pub policy_label: String,
    pub gates: Vec<TenetGate>,
    /// Every revision, oldest first: revision 1 is the proposal as made.
    pub revisions: Vec<super::TenetRevision>,
    /// The rewording of this approved tenet awaiting the operator, also in
    /// `revisions`.
    pub rewording: Option<super::TenetRevision>,
    /// Automatic evidence judgements, newest first.
    pub evidence: Vec<TenetEvidence>,
    /// How many of the proposing thread's tenets the operator answered
    /// `your_call`, so a reader can calibrate how often the thread is simply
    /// trusted.
    pub thread_your_calls: i64,
}

/// How the answerer reads beside a verdict.
pub fn answerer_label(
    source: Option<AnswerSource>,
    principal: Option<&PrincipalRef>,
) -> Option<String> {
    let label = || PrincipalAliases::default().display(principal, None).label;
    match source? {
        AnswerSource::Principal => Some(format!("signed in as {}", label())),
        AnswerSource::Device => Some(format!("anonymous device {}", label())),
        AnswerSource::Migrated => Some("migrated ruling".to_string()),
    }
}

/// The filter a surface's `status` name selects: its statuses, whether it
/// reads oldest first, and whether it takes the rewordings awaiting the
/// operator. `pending` is the inbox, worked oldest first: unanswered proposals
/// and rewordings of approved tenets. `log` is everything the operator has
/// decided. Every surface spells the filter this way, the resource's
/// `?status=` and the Tenets tab alike.
pub fn status_filter(value: Option<&str>) -> Result<TenetFilter, String> {
    let selecting =
        |statuses: Vec<TenetStatus>, oldest_first: bool, rewordings: bool| TenetFilter {
            statuses,
            oldest_first,
            rewordings,
            ..TenetFilter::default()
        };
    match value {
        None => Ok(TenetFilter::default()),
        Some("pending") => Ok(selecting(vec![TenetStatus::Proposed], true, true)),
        Some("log") => Ok(selecting(
            vec![
                TenetStatus::Approved,
                TenetStatus::Declined,
                TenetStatus::Superseded,
            ],
            false,
            false,
        )),
        Some(other) => TenetStatus::parse(other)
            .map(|status| selecting(vec![status], status == TenetStatus::Proposed, false))
            .ok_or_else(|| {
                format!(
                    "unknown tenet status `{other}`: expected proposed, approved, declined, withdrawn, superseded, pending, or log"
                )
            }),
    }
}

/// Resolve the thread selected by a tenets filter within its project.
pub async fn thread_for_home(
    db: &LocalDb,
    project_id: &str,
    home: &cairn_uri::ThreadHome,
) -> Result<String, String> {
    let project = project_id.to_string();
    let wanted = home.clone();
    db.read(|conn| {
        Box::pin(
            async move { crate::threads::thread_id_by_home_conn(conn, &project, &wanted).await },
        )
    })
    .await
    .map_err(|error| format!("Failed to resolve thread {}: {error}", home.path()))?
    .ok_or_else(|| format!("no thread named `{}` in this project", home.path()))
}

/// A narrowing of a project's tenets.
#[derive(Debug, Clone, Default)]
pub struct TenetFilter {
    /// Keep only these statuses. Empty keeps every status.
    pub statuses: Vec<TenetStatus>,
    /// Also keep every tenet with a rewording awaiting the operator, whatever
    /// `statuses` says.
    pub rewordings: bool,
    pub thread_id: Option<String>,
    pub slug: Option<String>,
    /// Case-insensitive substring of the statement.
    pub search: Option<String>,
    /// Oldest first, the order an inbox is worked in, a rewording by when it
    /// opened. Newest first by number otherwise.
    pub oldest_first: bool,
    /// Matching tenets skipped, in the order above, before `limit` applies.
    pub offset: usize,
    pub limit: Option<usize>,
}

struct ProjectFacts {
    key: String,
    release: TenetRelease,
}

async fn project_facts(db: &LocalDb, project_id: &str) -> Result<ProjectFacts, String> {
    db.query_opt(
        "SELECT key, tenet_release FROM projects WHERE id = ?1",
        (project_id.to_string(),),
        |row| Ok((row.text(0)?, row.text(1)?)),
    )
    .await
    .map_err(|error| format!("Failed to load project: {error}"))?
    .map(|(key, release)| ProjectFacts {
        key,
        release: TenetRelease::parse(&release).unwrap_or(TenetRelease::Answered),
    })
    .ok_or_else(|| format!("project not found: {project_id}"))
}

async fn load_rows(db: &LocalDb, filter: &str, key: String) -> Result<Vec<TenetRow>, String> {
    db.query_all(select_sql(filter), (key,), decode)
        .await
        .map_err(|error| format!("Failed to read tenets: {error}"))
}

/// Project the rows of ONE project into views.
async fn project_views(
    db: &LocalDb,
    project_id: &str,
    rows: Vec<TenetRow>,
) -> Result<Vec<TenetView>, String> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let facts = project_facts(db, project_id).await?;
    let pid = project_id.to_string();
    let threads: HashMap<String, String> = db
        .query_all(
            "SELECT id, name FROM threads WHERE project_id = ?1",
            (pid.clone(),),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("Failed to read threads: {error}"))?
        .into_iter()
        .collect();
    // Who replaced whom, and how often each thread was trusted, read across
    // the whole project rather than only the rows being projected.
    struct Link {
        successor: i64,
        successor_status: String,
        superseded: i64,
        added_by: Option<PrincipalRef>,
        added_at: Option<i64>,
    }
    let links = db
        .query_all(
            "SELECT t.number, t.status, s.superseded_number, s.added_by_json, s.added_at
             FROM tenet_supersessions s JOIN tenets t ON t.id = s.tenet_id
             WHERE s.project_id = ?1
             ORDER BY s.superseded_number",
            (pid.clone(),),
            |row| {
                Ok(Link {
                    successor: row.i64(0)?,
                    successor_status: row.text(1)?,
                    superseded: row.i64(2)?,
                    added_by: json_column(row.opt_text(3)?, "tenet_supersessions.added_by_json")?,
                    added_at: row.opt_i64(4)?,
                })
            },
        )
        .await
        .map_err(|error| format!("Failed to read tenet supersessions: {error}"))?;
    let mut supersedes: HashMap<i64, Vec<i64>> = HashMap::new();
    let mut added: HashMap<i64, Vec<AddedSupersession>> = HashMap::new();
    let mut superseded_by: HashMap<i64, i64> = HashMap::new();
    for link in links {
        supersedes
            .entry(link.successor)
            .or_default()
            .push(link.superseded);
        if matches!(link.successor_status.as_str(), "approved" | "superseded") {
            superseded_by
                .entry(link.superseded)
                .or_insert(link.successor);
        }
        if let Some(added_at) = link.added_at {
            let added_by = link.added_by.as_ref().and_then(|principal| {
                AnswerSource::for_answerer(principal)
                    .ok()
                    .and_then(|source| answerer_label(Some(source), Some(principal)))
            });
            added
                .entry(link.successor)
                .or_default()
                .push(AddedSupersession {
                    number: link.superseded,
                    added_by,
                    added_at,
                });
        }
    }
    let mut your_calls: HashMap<String, i64> = HashMap::new();
    for thread in db
        .query_all(
            "SELECT proposing_thread_id FROM tenets
             WHERE project_id = ?1 AND verdict = 'your_call'",
            (pid.clone(),),
            |row| row.text(0),
        )
        .await
        .map_err(|error| format!("Failed to read tenets: {error}"))?
    {
        *your_calls.entry(thread).or_default() += 1;
    }
    let gates = gates_by_tenet(db, project_id).await?;
    let thread_label = |thread_id: &str| match threads.get(thread_id) {
        Some(name) => format!("{}/{name}", facts.key),
        None => thread_id.to_string(),
    };
    let mut evidence = evidence_by_tenet(db, project_id, thread_label).await?;
    let ids: Vec<String> = rows.iter().map(|row| row.id.clone()).collect();
    let mut revisions = super::revisions::revisions_by_tenet(db, &ids, thread_label).await?;
    let policy_label = release_label(facts.release);

    Ok(rows
        .into_iter()
        .map(|mut row| {
            row.supersedes = supersedes.remove(&row.number).unwrap_or_default();
            let uri = tenet_uri(&facts.key, row.number);
            let name = threads.get(&row.proposing_thread_id).cloned();
            let revisions = revisions.remove(&row.id).unwrap_or_default();
            let rewording = revisions
                .iter()
                .find(|revision| revision.state == super::RevisionState::Awaiting)
                .cloned();
            TenetView {
                uri: uri.clone(),
                project_key: facts.key.clone(),
                proposing_thread: match &name {
                    Some(name) => format!("{}/{name}", facts.key),
                    None => row.proposing_thread_id.clone(),
                },
                proposing_thread_name: name,
                superseded_by: superseded_by.get(&row.number).copied(),
                supersedes_added: added.remove(&row.number).unwrap_or_default(),
                answerer_label: answerer_label(row.answer_source, row.answered_by.as_ref()),
                policy_label: policy_label.clone(),
                gates: gates.get(&uri).cloned().unwrap_or_default(),
                revisions,
                rewording,
                evidence: evidence.remove(&row.id).unwrap_or_default(),
                thread_your_calls: your_calls
                    .get(&row.proposing_thread_id)
                    .copied()
                    .unwrap_or(0),
                row,
            }
        })
        .collect())
}

/// Every evidence row in the project, keyed by tenet id, newest first.
/// `thread_label` names a dismissing thread.
async fn evidence_by_tenet(
    db: &LocalDb,
    project_id: &str,
    thread_label: impl Fn(&str) -> String,
) -> Result<HashMap<String, Vec<TenetEvidence>>, String> {
    let rows = db
        .query_all(
            "SELECT tenet_id, source_uri, sign, confidence, measured_by, evaluated_at,
                    dismissed_at, dismissed_by_thread_id, dismissed_reason, detail
             FROM tenet_evidence WHERE project_id = ?1
             ORDER BY evaluated_at DESC, id",
            (project_id.to_string(),),
            |row| {
                let dismissed = match (row.opt_i64(6)?, row.opt_text(7)?, row.opt_text(8)?) {
                    (Some(at), Some(by_thread_id), Some(reason)) => {
                        Some((at, by_thread_id, reason))
                    }
                    _ => None,
                };
                let matched_terms = row
                    .opt_text(9)?
                    .and_then(|detail| serde_json::from_str::<serde_json::Value>(&detail).ok())
                    .and_then(|detail| {
                        detail["matched_terms"].as_array().map(|terms| {
                            terms
                                .iter()
                                .filter_map(|term| term.as_str().map(str::to_string))
                                .collect()
                        })
                    })
                    .unwrap_or_default();
                Ok((
                    row.text(0)?,
                    TenetEvidence {
                        source_uri: row.text(1)?,
                        sign: row.text(2)?,
                        confidence: row.f64(3)?,
                        measured_by: row.opt_text(4)?,
                        evaluated_at: row.i64(5)?,
                        dismissal: None,
                        matched_terms,
                    },
                    dismissed,
                ))
            },
        )
        .await
        .map_err(|error| format!("Failed to read tenet evidence: {error}"))?;
    let rows = rows.into_iter().map(|(tenet, mut item, dismissed)| {
        item.dismissal = dismissed.map(|(at, by_thread_id, reason)| EvidenceDismissal {
            at,
            by: thread_label(&by_thread_id),
            by_thread_id,
            reason,
        });
        (tenet, item)
    });
    let mut out: HashMap<String, Vec<TenetEvidence>> = HashMap::new();
    for (tenet, item) in rows {
        out.entry(tenet).or_default().push(item);
    }
    Ok(out)
}

/// Every execution gate in the project that names a tenet, keyed by the
/// tenet's canonical URI.
async fn gates_by_tenet(
    db: &LocalDb,
    project_id: &str,
) -> Result<HashMap<String, Vec<TenetGate>>, String> {
    let rows: Vec<(String, TenetGate)> = db
        .query_all(
            "SELECT json_extract(g.predicate_json, '$.tenet'), e.id, e.seq, e.released_at,
                    g.foreclosed_at, p.key, i.number, g.satisfied_at
             FROM execution_gates g
             JOIN executions e ON e.id = g.execution_id
             LEFT JOIN issues i ON i.id = e.issue_id
             LEFT JOIN projects p ON p.id = i.project_id
             WHERE (e.project_id = ?1 OR i.project_id = ?1)
               AND json_extract(g.predicate_json, '$.fact') = ?2
             ORDER BY e.started_at, g.seq",
            (project_id.to_string(), TENET_GATE_FACT.to_string()),
            |row| {
                let released = row.opt_i64(3)?.is_some();
                let foreclosed = row.opt_i64(4)?.is_some();
                let satisfied = row.opt_i64(7)?.is_some();
                let issue = row
                    .opt_text(5)?
                    .zip(row.opt_i64(6)?)
                    .map(|(key, number)| cairn_uri::build_issue_uri(&key, number as i32));
                Ok((
                    row.text(0)?,
                    TenetGate {
                        execution_id: row.text(1)?,
                        issue,
                        exec_seq: row.opt_i64(2)?,
                        satisfied,
                        released,
                        held: !satisfied && !foreclosed && !released,
                        foreclosed,
                    },
                ))
            },
        )
        .await
        .map_err(|error| format!("Failed to read tenet gates: {error}"))?;
    let mut out: HashMap<String, Vec<TenetGate>> = HashMap::new();
    for (tenet, gate) in rows {
        let tenet = match cairn_uri::parse_uri(&tenet) {
            Some(resource) => resource.to_uri(),
            None => tenet,
        };
        out.entry(tenet).or_default().push(gate);
    }
    Ok(out)
}

/// Resolve an address key, a number or a migrated ruling's slug, to the
/// tenet's canonical number.
pub async fn resolve_number(
    db: &LocalDb,
    project_id: &str,
    key: &str,
) -> Result<Option<i64>, String> {
    if let Ok(number) = key.parse::<i64>() {
        return Ok((number > 0).then_some(number));
    }
    let (project_id, slug) = (project_id.to_string(), key.to_string());
    db.read(move |conn| {
        Box::pin(async move {
            use cairn_db::storage::address_lookup::TENET_BY_SLUG;
            TENET_BY_SLUG
                .fetch_one(conn, (project_id, slug))
                .await?
                .map(|row| row.i64(1))
                .transpose()
        })
    })
    .await
    .map_err(|error| format!("Failed to resolve tenet {key}: {error}"))
}

/// The thread id that proposed the tenet at `key` (a number or a migrated
/// ruling's slug), without reading the rest of it.
pub async fn proposing_thread_id(
    db: &LocalDb,
    project_id: &str,
    key: &str,
) -> Result<Option<String>, String> {
    let Some(number) = resolve_number(db, project_id, key).await? else {
        return Ok(None);
    };
    db.query_opt(
        "SELECT proposing_thread_id FROM tenets WHERE project_id = ?1 AND number = ?2",
        (project_id.to_string(), number),
        |row| row.text(0),
    )
    .await
    .map_err(|error| format!("Failed to read tenet {key}: {error}"))
}

/// One tenet, by number.
pub async fn get(db: &LocalDb, project_id: &str, number: i64) -> Result<Option<TenetView>, String> {
    let rows = db
        .query_all(
            select_sql("t.project_id = ?1 AND t.number = ?2"),
            (project_id.to_string(), number),
            decode,
        )
        .await
        .map_err(|error| format!("Failed to read tenet: {error}"))?;
    Ok(project_views(db, project_id, rows)
        .await?
        .into_iter()
        .next())
}

/// Decode the addressed rows without constructing their evidence or gate views.
pub async fn rows_by_ids(
    conn: &cairn_core_base::storage::TrackedConnection,
    ids: Vec<String>,
) -> DbResult<Vec<TenetRow>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let binds = vec!["?"; ids.len()].join(", ");
    let sql = select_sql(&format!("t.id IN ({binds})"));
    let mut rows = conn.query(&sql, ids).await?;
    let mut result = Vec::new();
    while let Some(row) = rows.next().await? {
        result.push(decode(&row)?);
    }
    Ok(result)
}

/// A project's tenets under `filter`.
pub async fn list(
    db: &LocalDb,
    project_id: &str,
    filter: &TenetFilter,
) -> Result<Vec<TenetView>, String> {
    Ok(list_counted(db, project_id, filter).await?.0)
}

/// [`list`], with how many tenets match `filter` before its `offset` and
/// `limit` window.
pub async fn list_counted(
    db: &LocalDb,
    project_id: &str,
    filter: &TenetFilter,
) -> Result<(Vec<TenetView>, usize), String> {
    let mut rows = load_rows(db, "t.project_id = ?1", project_id.to_string()).await?;
    let search = filter.search.as_deref().map(str::to_lowercase);
    let awaiting = if filter.rewordings || filter.oldest_first {
        super::revisions::awaiting_by_tenet(db, project_id).await?
    } else {
        HashMap::new()
    };
    rows.retain(|row| {
        (filter.statuses.is_empty()
            || filter.statuses.contains(&row.status)
            || (filter.rewordings && awaiting.contains_key(&row.id)))
            && filter
                .thread_id
                .as_deref()
                .is_none_or(|thread| row.proposing_thread_id == thread)
            && filter
                .slug
                .as_deref()
                .is_none_or(|slug| row.slug.as_deref() == Some(slug))
            && search
                .as_deref()
                .is_none_or(|needle| row.statement.to_lowercase().contains(needle))
    });
    if filter.oldest_first {
        // A rewording joins the inbox when it opened, not when its tenet was
        // first proposed.
        rows.sort_by_key(|row| {
            let opened = match row.status {
                TenetStatus::Proposed => row.created_at,
                _ => awaiting.get(&row.id).copied().unwrap_or(row.created_at),
            };
            (opened, row.number)
        });
    } else {
        rows.sort_by_key(|row| std::cmp::Reverse(row.number));
    }
    let total = rows.len();
    rows.drain(..filter.offset.min(total));
    if let Some(limit) = filter.limit {
        rows.truncate(limit);
    }
    Ok((project_views(db, project_id, rows).await?, total))
}

/// Every tenet a thread proposed, oldest first.
pub async fn for_thread(db: &LocalDb, thread_id: &str) -> Result<Vec<TenetView>, String> {
    let mut rows = load_rows(db, "t.proposing_thread_id = ?1", thread_id.to_string()).await?;
    rows.sort_by_key(|row| row.number);
    let Some(project_id) = rows.first().map(|row| row.project_id.clone()) else {
        return Ok(Vec::new());
    };
    project_views(db, &project_id, rows).await
}

/// How many of a project's proposals and rewordings await the operator's
/// verdict.
pub async fn pending_count(db: &LocalDb, project_id: &str) -> Result<i64, String> {
    db.query_one(
        "SELECT (SELECT COUNT(*) FROM tenets WHERE project_id = ?1 AND status = 'proposed')
              + (SELECT COUNT(*) FROM tenet_revisions
                  WHERE project_id = ?1 AND state = 'awaiting')",
        (project_id.to_string(),),
        |row| row.i64(0),
    )
    .await
    .map_err(|error| format!("Failed to count tenets: {error}"))
}
