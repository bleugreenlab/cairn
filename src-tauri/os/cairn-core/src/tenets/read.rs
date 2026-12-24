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
    t.answered_revision, t.answer_appearance_json, t.parent_tenet_id, t.is_root, t.placed_at,
    t.placed_by_thread_id, t.needs_subtree_review_at, t.subtree_review_cause_tenet_id";

pub(super) fn select_sql(filter: &str) -> String {
    format!("SELECT {COLUMNS} FROM {TABLE} t WHERE {filter}")
}

pub(super) fn json_column<T: serde::de::DeserializeOwned>(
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
        answer_appearance: json_column(row.opt_text(21)?, "answer_appearance_json")?,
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
        structure: super::RowStructure {
            parent_tenet_id: row.opt_text(22)?,
            is_root: row.i64(23)? != 0,
            placed_at: row.opt_i64(24)?,
            placed_by_thread_id: row.opt_text(25)?,
            needs_subtree_review_at: row.opt_i64(26)?,
            subtree_review_cause_tenet_id: row.opt_text(27)?,
        },
    })
}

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

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum TenetLookup {
    Unreachable,
    Missing,
    Found(Box<TenetRow>),
}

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TenetGate {
    pub execution_id: String,
    pub issue: Option<String>,
    pub exec_seq: Option<i64>,
    pub satisfied: bool,
    pub released: bool,
    pub held: bool,
    pub foreclosed: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TenetEvidence {
    pub source_uri: String,
    pub sign: String,
    pub confidence: f64,
    pub measured_by: Option<String>,
    pub evaluated_at: i64,
    pub dismissal: Option<EvidenceDismissal>,
    pub matched_terms: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EvidenceDismissal {
    pub at: i64,
    pub by_thread_id: String,
    pub by: String,
    pub reason: String,
}

impl TenetEvidence {
    pub fn measurement(&self) -> String {
        format!(
            "{:.2} {}",
            self.confidence,
            self.measured_by.as_deref().unwrap_or("self-reported")
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AddedSupersession {
    pub number: i64,
    pub added_by: Option<String>,
    pub added_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TenetView {
    #[serde(flatten)]
    pub row: TenetRow,
    pub uri: String,
    pub project_key: String,
    pub proposing_thread: String,
    pub proposing_thread_name: Option<String>,
    pub superseded_by: Option<i64>,
    pub supersedes_added: Vec<AddedSupersession>,
    pub answerer_label: Option<String>,
    pub policy_label: String,
    pub gates: Vec<TenetGate>,
    pub revisions: Vec<super::TenetRevision>,
    pub rewording: Option<super::TenetRevision>,
    pub evidence: Vec<TenetEvidence>,
    pub thread_your_calls: i64,
    #[serde(flatten)]
    pub tree: super::TenetTreeFields,
}

impl TenetView {
    pub fn retirement(&self) -> Option<&super::TenetRevision> {
        self.revisions.iter().find(|revision| {
            revision.proposed_retire && revision.state == super::RevisionState::Approved
        })
    }
}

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
                TenetStatus::Retired,
            ],
            false,
            false,
        )),
        Some(other) => TenetStatus::parse(other)
            .map(|status| selecting(vec![status], status == TenetStatus::Proposed, false))
            .ok_or_else(|| {
                format!(
                    "unknown tenet status `{other}`: expected proposed, approved, declined, withdrawn, superseded, retired, pending, or log"
                )
            }),
    }
}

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

#[derive(Debug, Clone, Default)]
pub struct TenetFilter {
    pub statuses: Vec<TenetStatus>,
    pub rewordings: bool,
    pub thread_id: Option<String>,
    pub slug: Option<String>,
    pub search: Option<String>,
    pub parent: Option<super::TreeParent>,
    pub governs: Option<String>,
    pub needs_review: bool,
    pub oldest_first: bool,
    pub offset: usize,
    pub limit: Option<usize>,
}

impl TenetFilter {
    fn structural(&self) -> bool {
        self.parent.is_some() || self.governs.is_some() || self.needs_review
    }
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

async fn project_views(
    db: &LocalDb,
    project_id: &str,
    rows: Vec<TenetRow>,
    forest: Option<super::tree::Forest>,
) -> Result<Vec<TenetView>, String> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let facts = project_facts(db, project_id).await?;
    let forest = match forest {
        Some(forest) => forest,
        None => super::tree::Forest::load(db, project_id, &facts.key).await?,
    };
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
            let tree = forest.fields(&row, rewording.as_ref());
            TenetView {
                tree,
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

pub async fn fold_approved_passages<T: Send + 'static>(
    db: &LocalDb,
    project_id: &str,
    mut state: T,
    mut visit: impl FnMut(&mut T, i64, &str, &str) + Send + 'static,
) -> DbResult<(T, bool)> {
    const MAX_PASSAGES: usize = 4096;
    const MAX_PASSAGE_BYTES: i64 = 256 * 1024;
    const MAX_TOTAL_BYTES: usize = 8 * 1024 * 1024;

    let project_id = project_id.to_owned();
    db.read(move |conn| {
        Box::pin(async move {
            let sql = format!(
                "SELECT number,
                        CASE WHEN length(CAST(statement AS BLOB)) <= ?3 THEN statement END,
                        CASE WHEN length(CAST(COALESCE(rationale, '') AS BLOB)) <= ?3
                             THEN COALESCE(rationale, '') END
                 FROM {TABLE} INDEXED BY tenets_status WHERE project_id = ?1 AND status = ?2
                 ORDER BY answered_at, rowid LIMIT ?4"
            );
            let mut rows = conn
                .query(
                    &sql,
                    cairn_db::turso::params![
                        project_id,
                        TenetStatus::Approved.as_str(),
                        MAX_PASSAGE_BYTES,
                        (MAX_PASSAGES + 1) as i64
                    ],
                )
                .await?;
            let mut bytes = 0;
            let mut partial = false;
            for i in 0..=MAX_PASSAGES {
                let Some(row) = rows.next().await? else {
                    break;
                };
                if i == MAX_PASSAGES {
                    return Ok((state, true));
                }
                let (Some(statement), Some(rationale)) = (row.opt_text(1)?, row.opt_text(2)?)
                else {
                    partial = true;
                    continue;
                };
                bytes += statement.len() + rationale.len();
                if bytes > MAX_TOTAL_BYTES {
                    return Ok((state, true));
                }
                visit(&mut state, row.i64(0)?, &statement, &rationale);
            }
            Ok((state, partial))
        })
    })
    .await
}

pub async fn get(db: &LocalDb, project_id: &str, number: i64) -> Result<Option<TenetView>, String> {
    let rows = db
        .query_all(
            select_sql("t.project_id = ?1 AND t.number = ?2"),
            (project_id.to_string(), number),
            decode,
        )
        .await
        .map_err(|error| format!("Failed to read tenet: {error}"))?;
    Ok(project_views(db, project_id, rows, None)
        .await?
        .into_iter()
        .next())
}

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

pub async fn list(
    db: &LocalDb,
    project_id: &str,
    filter: &TenetFilter,
) -> Result<Vec<TenetView>, String> {
    Ok(list_counted(db, project_id, filter).await?.0)
}

pub async fn list_counted(
    db: &LocalDb,
    project_id: &str,
    filter: &TenetFilter,
) -> Result<(Vec<TenetView>, usize), String> {
    let mut rows = load_rows(db, "t.project_id = ?1", project_id.to_string()).await?;
    let forest = if filter.structural() {
        let facts = project_facts(db, project_id).await?;
        let forest = super::tree::Forest::load(db, project_id, &facts.key).await?;
        rows.retain(|row| {
            filter
                .parent
                .is_none_or(|parent| forest.matches(&row.id, parent))
                && filter
                    .governs
                    .as_deref()
                    .is_none_or(|query| forest.governs_matches(&row.id, query))
                && (!filter.needs_review || forest.needs_review(&row.id))
        });
        Some(forest)
    } else {
        None
    };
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
    Ok((project_views(db, project_id, rows, forest).await?, total))
}

pub async fn for_thread(db: &LocalDb, thread_id: &str) -> Result<Vec<TenetView>, String> {
    let mut rows = load_rows(db, "t.proposing_thread_id = ?1", thread_id.to_string()).await?;
    rows.sort_by_key(|row| row.number);
    let Some(project_id) = rows.first().map(|row| row.project_id.clone()) else {
        return Ok(Vec::new());
    };
    project_views(db, &project_id, rows, None).await
}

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tenets::testing::{fixture, PROJECT};

    #[tokio::test]
    async fn approved_passage_matches_survive_more_than_384_newer_approvals() {
        let db = fixture("approved-passage-matches").await;
        db.execute_script(
            "WITH RECURSIVE numbers(n) AS (
                VALUES (1) UNION ALL SELECT n + 1 FROM numbers WHERE n < 387
             )
             INSERT INTO tenets (
                id, project_id, number, proposing_thread_id, statement, rationale,
                status, verdict, answered_at, origin, proposer_principal_json, created_at, updated_at
             )
             SELECT 'tenet-' || n, 'p', n, 't-design', 'A standing decision',
                    CASE WHEN n IN (1, 387) THEN 'See src/old.rs' END,
                    CASE WHEN n = 387 THEN 'retired' ELSE 'approved' END,
                    'yes', n, 'standing', '{}', n, n
             FROM numbers;",
        )
        .await
        .unwrap();

        let (matches, partial) =
            fold_approved_passages(&db, PROJECT, Vec::new(), |numbers, number, _, rationale| {
                if rationale.contains("src/old.rs") {
                    numbers.push(number);
                }
            })
            .await
            .unwrap();
        assert_eq!(matches, vec![1]);
        assert!(!partial);
    }
}
