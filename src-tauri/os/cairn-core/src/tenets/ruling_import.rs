use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use cairn_common::identity::PrincipalRef;
use cairn_db::turso::params;
use serde_json::{json, Value};

use super::{emit_changed, insert_conn, AnswerSource, NewTenet, TenetOrigin, TenetStatus, Verdict};
use cairn_core_base::db::DbState;
use cairn_core_base::services::EventEmitter;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_core_base::threads::store::LegacyRulingRow;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ImportReport {
    pub projects: Vec<ProjectImport>,
    pub errors: Vec<String>,
}

impl ImportReport {
    pub fn inserted(&self) -> usize {
        self.projects.iter().map(|project| project.inserted).sum()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProjectImport {
    pub project_key: String,
    pub inserted: usize,
    pub threads: usize,
    pub slug_collisions: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Source {
    Table = 0,
    Arc = 1,
}

#[derive(Debug, Clone)]
struct Candidate {
    thread_id: String,
    thread_name: String,
    source: Source,
    id: i64,
    slug: String,
    text: String,
    status: String,
    rationale: String,
    provenance: Value,
    created_at: i64,
    updated_at: i64,
}

impl Candidate {
    fn legacy_key(&self) -> String {
        format!("{}:{}", self.thread_id, self.slug)
    }

    fn same_ruling(&self, other: &Candidate) -> bool {
        self.text == other.text
            && self.status == other.status
            && self.rationale == other.rationale
            && self.provenance == other.provenance
    }
}

struct ThreadRow {
    id: String,
    name: String,
    project_id: String,
    project_key: String,
}

pub async fn import_thread_rulings(
    db: &DbState,
    emitter: &dyn EventEmitter,
    now: i64,
) -> ImportReport {
    let mut report = ImportReport::default();
    for store in db.all_dbs().await {
        import_database(&store, emitter, now, &mut report).await;
    }
    report
}

pub async fn import_database(
    db: &LocalDb,
    emitter: &dyn EventEmitter,
    now: i64,
    report: &mut ImportReport,
) {
    let threads = match db
        .query_all(
            "SELECT t.id, t.name, t.project_id, p.key
             FROM threads t JOIN projects p ON p.id = t.project_id
             ORDER BY p.key, t.id",
            (),
            |row| {
                Ok(ThreadRow {
                    id: row.text(0)?,
                    name: row.text(1)?,
                    project_id: row.text(2)?,
                    project_key: row.text(3)?,
                })
            },
        )
        .await
    {
        Ok(threads) => threads,
        Err(error) => {
            let message = format!("ruling import could not list threads: {error}");
            tracing::error!("{message}");
            report.errors.push(message);
            return;
        }
    };
    let ledger: HashSet<String> = match db
        .query_all("SELECT thread_id FROM tenet_ruling_imports", (), |row| {
            row.text(0)
        })
        .await
    {
        Ok(rows) => rows.into_iter().collect(),
        Err(error) => {
            let message = format!("ruling import could not read its ledger: {error}");
            tracing::error!("{message}");
            report.errors.push(message);
            return;
        }
    };
    log_orphan_arcs(db).await;

    let mut by_project: Vec<(String, String, Vec<ThreadRow>)> = Vec::new();
    for thread in threads {
        match by_project.last_mut() {
            Some((project_id, _, rows)) if *project_id == thread.project_id => rows.push(thread),
            _ => by_project.push((
                thread.project_id.clone(),
                thread.project_key.clone(),
                vec![thread],
            )),
        }
    }
    for (project_id, project_key, threads) in by_project {
        import_project(
            db,
            emitter,
            now,
            &project_id,
            &project_key,
            threads,
            &ledger,
            report,
        )
        .await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn import_project(
    db: &LocalDb,
    emitter: &dyn EventEmitter,
    now: i64,
    project_id: &str,
    project_key: &str,
    threads: Vec<ThreadRow>,
    ledger: &HashSet<String>,
    report: &mut ImportReport,
) {
    let mut candidates: Vec<Candidate> = Vec::new();
    let mut reconciled: Vec<(String, PathBuf)> = Vec::new();
    for thread in &threads {
        if !cairn_core_base::threads::store::is_valid_thread_id(&thread.id) {
            tracing::warn!(thread = %thread.id, "ruling import skipped a thread with an invalid id");
            continue;
        }
        let path = cairn_core_base::threads::store::store_path(&thread.id);
        let store = match cairn_core_base::threads::store::inspect_legacy(&path).await {
            Ok(store) => store,
            Err(error) => {
                let message = format!(
                    "ruling import could not read thread {project_key}/{}'s store: {error}",
                    thread.name
                );
                tracing::error!("{message}");
                report.errors.push(message);
                continue;
            }
        };
        let table_gone = store.as_ref().is_none_or(|store| !store.rulings_table);
        if ledger.contains(&thread.id) && table_gone {
            cairn_core_base::threads::store::mark_rulings_imported(&path);
            continue;
        }

        let mut thread_candidates: Vec<Candidate> = Vec::new();
        if let Some(store) = &store {
            for row in &store.rulings {
                merge(&mut thread_candidates, table_candidate(thread, row));
            }
        }
        let include_arc = match &store {
            None => true,
            Some(store) => !store.arc_rulings_copied || store.rulings_dropped,
        };
        if include_arc {
            match arc_candidates(db, thread).await {
                Ok(arc) => {
                    for candidate in arc {
                        merge(&mut thread_candidates, candidate);
                    }
                }
                Err(error) => {
                    let message = format!(
                        "ruling import could not read thread {project_key}/{}'s arc: {error}",
                        thread.name
                    );
                    tracing::error!("{message}");
                    report.errors.push(message);
                    continue;
                }
            }
        }
        candidates.extend(thread_candidates);
        reconciled.push((thread.id.clone(), path));
    }
    if reconciled.is_empty() {
        return;
    }

    let outcome = write_project(db, now, project_id, project_key, candidates, &reconciled).await;
    match outcome {
        Ok((inserted, slug_collisions)) => {
            for (_, path) in &reconciled {
                cairn_core_base::threads::store::mark_rulings_imported(path);
            }
            if inserted > 0 {
                emit_changed(emitter, project_id, "insert");
            }
            report.projects.push(ProjectImport {
                project_key: project_key.to_string(),
                inserted,
                threads: reconciled.len(),
                slug_collisions,
            });
        }
        Err(error) => {
            let message = format!(
                "ruling import for project {project_key} rolled back; its thread stores keep their rulings until the next boot: {error}"
            );
            tracing::error!("{message}");
            report.errors.push(message);
        }
    }
}

async fn write_project(
    db: &LocalDb,
    now: i64,
    project_id: &str,
    project_key: &str,
    candidates: Vec<Candidate>,
    reconciled: &[(String, PathBuf)],
) -> Result<(usize, usize), String> {
    let project_id = project_id.to_string();
    let project_key = project_key.to_string();
    let thread_ids: Vec<String> = reconciled.iter().map(|(id, _)| id.clone()).collect();
    db.write(move |conn| {
        let project_id = project_id.clone();
        let project_key = project_key.clone();
        let mut candidates = candidates.clone();
        let thread_ids = thread_ids.clone();
        Box::pin(async move {
            let mut present: HashSet<String> = HashSet::new();
            let mut taken: HashMap<String, String> = HashMap::new();
            {
                let mut rows = conn
                    .query(
                        "SELECT slug, proposing_thread_id, origin,
                                json_extract(legacy_json, '$.legacy_key')
                         FROM tenets WHERE project_id = ?1",
                        params![project_id.as_str()],
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    if let Some(slug) = row.opt_text(0)? {
                        taken.insert(slug, row.text(1)?);
                    }
                    if row.text(2)? == TenetOrigin::MigratedRuling.as_str() {
                        if let Some(key) = row.opt_text(3)? {
                            present.insert(key);
                        }
                    }
                }
            }
            candidates.retain(|candidate| !present.contains(&candidate.legacy_key()));
            candidates.sort_by(|a, b| {
                (a.created_at, &a.thread_id, a.source, a.id).cmp(&(
                    b.created_at,
                    &b.thread_id,
                    b.source,
                    b.id,
                ))
            });

            let mut collisions = 0;
            for candidate in &candidates {
                let slug = match taken.get(&candidate.slug) {
                    None => candidate.slug.clone(),
                    Some(holder) => {
                        let renamed = (2..)
                            .map(|n| format!("{}-{n}", candidate.slug))
                            .find(|slug| !taken.contains_key(slug))
                            .expect("an unbounded suffix search finds a free slug");
                        tracing::warn!(
                            project = %project_key,
                            slug = %candidate.slug,
                            holder_thread = %holder,
                            thread = %candidate.thread_id,
                            renamed = %renamed,
                            "migrated ruling slug already held in this project; imported under a suffixed slug"
                        );
                        collisions += 1;
                        renamed
                    }
                };
                taken.insert(slug.clone(), candidate.thread_id.clone());
                let tenet = new_tenet(&project_id, &project_key, candidate, slug, now);
                let (id, _) = insert_conn(conn, &tenet).await?;
                conn.execute(
                    "UPDATE tenets SET created_at = ?1, updated_at = ?2 WHERE id = ?3",
                    params![candidate.created_at, candidate.updated_at, id.as_str()],
                )
                .await?;
            }
            for thread_id in &thread_ids {
                conn.execute(
                    "INSERT OR IGNORE INTO tenet_ruling_imports (thread_id, project_id, imported_at)
                     VALUES (?1, ?2, ?3)",
                    params![thread_id.as_str(), project_id.as_str(), now],
                )
                .await?;
            }
            Ok((candidates.len(), collisions))
        })
    })
    .await
    .map_err(|error| error.to_string())
}

fn new_tenet(
    project_id: &str,
    project_key: &str,
    candidate: &Candidate,
    slug: String,
    now: i64,
) -> NewTenet {
    let (status, verdict) = match candidate.status.as_str() {
        "rejected" => (TenetStatus::Declined, Verdict::No),
        "superseded" => (TenetStatus::Superseded, Verdict::Yes),
        _ => (TenetStatus::Approved, Verdict::Yes),
    };
    NewTenet {
        project_id: project_id.to_string(),
        proposing_thread_id: candidate.thread_id.clone(),
        slug: Some(slug),
        statement: candidate.text.clone(),
        rationale: Some(candidate.rationale.clone())
            .filter(|rationale| !rationale.trim().is_empty()),
        status,
        verdict: Some(verdict),
        comment: None,
        answered_by: None,
        answer_source: Some(AnswerSource::Migrated),
        answered_at: Some(candidate.updated_at),
        supersedes: Vec::new(),
        origin: TenetOrigin::MigratedRuling,
        legacy: Some(json!({
            "provenance": candidate.provenance,
            "legacy_key": candidate.legacy_key(),
            "original_slug": candidate.slug,
        })),
        proposer: PrincipalRef::Agent {
            node: cairn_uri::build_thread_uri(
                project_key,
                &cairn_uri::ThreadHome::top(&candidate.thread_name),
            ),
            run_id: None,
        },
        now,
    }
}

fn merge(thread: &mut Vec<Candidate>, mut candidate: Candidate) {
    let base = candidate.slug.clone();
    let mut collision = 0;
    loop {
        match thread
            .iter()
            .find(|existing| existing.slug == candidate.slug)
        {
            None => {
                thread.push(candidate);
                return;
            }
            Some(existing) if existing.same_ruling(&candidate) => return,
            Some(_) => {
                collision += 1;
                candidate.slug = if collision == 1 {
                    format!("{base}-legacy")
                } else {
                    format!("{base}-legacy-{collision}")
                };
            }
        }
    }
}

fn table_candidate(thread: &ThreadRow, row: &LegacyRulingRow) -> Candidate {
    Candidate {
        thread_id: thread.id.clone(),
        thread_name: thread.name.clone(),
        source: Source::Table,
        id: row.id,
        slug: row.slug.clone(),
        text: row.text.clone(),
        status: row.status.clone(),
        rationale: row.rationale.clone(),
        provenance: serde_json::from_str(&row.provenance).unwrap_or_else(|_| json!([])),
        created_at: row.created_at,
        updated_at: row.updated_at,
    }
}

async fn arc_candidates(db: &LocalDb, thread: &ThreadRow) -> Result<Vec<Candidate>, String> {
    let jobs = db
        .query_all(
            "SELECT id FROM jobs WHERE thread_id = ?1 ORDER BY created_at, id",
            (thread.id.clone(),),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?;
    let mut out = Vec::new();
    for job in jobs {
        let latest = db
            .query_opt(
                "SELECT data, created_at, updated_at FROM artifacts
                 WHERE job_id = ?1 AND output_name = ?2
                   AND json_valid(data) AND json_type(data, '$.rulings') IS NOT NULL
                 ORDER BY version DESC LIMIT 1",
                (
                    job.clone(),
                    crate::threads::intent_import::RETIRED_ARC_NAME.to_string(),
                ),
                |row| Ok((row.text(0)?, row.i64(1)?, row.i64(2)?)),
            )
            .await
            .map_err(|error| error.to_string())?;
        let Some((data, created_at, updated_at)) = latest else {
            continue;
        };
        let data: Value = serde_json::from_str(&data).map_err(|error| error.to_string())?;
        let rulings = data
            .get("rulings")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for (index, ruling) in rulings.iter().enumerate() {
            match arc_candidate(thread, ruling, index, created_at, updated_at) {
                Some(candidate) => out.push(candidate),
                None => tracing::warn!(
                    thread = %thread.id,
                    job = %job,
                    index,
                    "ruling import skipped an arc ruling with no text"
                ),
            }
        }
    }
    Ok(out)
}

fn arc_candidate(
    thread: &ThreadRow,
    ruling: &Value,
    index: usize,
    created_at: i64,
    updated_at: i64,
) -> Option<Candidate> {
    let text = ruling
        .get("text")
        .and_then(Value::as_str)
        .or_else(|| ruling.as_str())
        .map(str::trim)
        .filter(|text| !text.is_empty())?
        .to_string();
    let slug = ruling
        .get("slug")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|slug| !slug.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| derive_slug(&text, index));
    let status = ruling
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("accepted")
        .to_string();
    let rationale = ruling
        .get("rationale")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    Some(Candidate {
        thread_id: thread.id.clone(),
        thread_name: thread.name.clone(),
        source: Source::Arc,
        id: index as i64,
        slug,
        text,
        status,
        rationale,
        provenance: normalized_provenance(ruling.get("provenance")),
        created_at,
        updated_at,
    })
}

fn normalized_provenance(value: Option<&Value>) -> Value {
    match value {
        Some(Value::Array(items)) => Value::Array(items.clone()),
        Some(Value::String(uri)) if !uri.trim().is_empty() => json!([uri]),
        _ => json!([]),
    }
}

fn derive_slug(text: &str, index: usize) -> String {
    let slug = text
        .to_ascii_lowercase()
        .chars()
        .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '-' })
        .collect::<String>()
        .split('-')
        .filter(|part| !part.is_empty())
        .take(8)
        .collect::<Vec<_>>()
        .join("-");
    if slug.chars().any(|ch| ch.is_ascii_alphabetic()) {
        slug
    } else {
        format!("ruling-{}", index + 1)
    }
}

async fn log_orphan_arcs(db: &LocalDb) {
    let orphans = db
        .query_all(
            "SELECT DISTINCT a.job_id FROM artifacts a JOIN jobs j ON j.id = a.job_id
             WHERE a.output_name = ?1 AND j.thread_id IS NULL
               AND json_valid(a.data) AND json_array_length(a.data, '$.rulings') > 0",
            (crate::threads::intent_import::RETIRED_ARC_NAME.to_string(),),
            |row| row.text(0),
        )
        .await;
    match orphans {
        Ok(jobs) => {
            for job in jobs {
                tracing::warn!(job = %job, "ruling import skipped an arc with rulings on a job that belongs to no thread");
            }
        }
        Err(error) => tracing::warn!(%error, "ruling import could not look for orphan arcs"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn candidate(slug: &str, text: &str) -> Candidate {
        Candidate {
            thread_id: "t".into(),
            thread_name: "n".into(),
            source: Source::Table,
            id: 1,
            slug: slug.into(),
            text: text.into(),
            status: "accepted".into(),
            rationale: "r".into(),
            provenance: json!([]),
            created_at: 1,
            updated_at: 1,
        }
    }

    #[test]
    fn merge_skips_identical_rulings_and_suffixes_different_ones() {
        let mut thread = Vec::new();
        merge(&mut thread, candidate("same", "A"));
        merge(&mut thread, candidate("same", "A"));
        merge(&mut thread, candidate("same", "B"));
        merge(&mut thread, candidate("same", "C"));
        let slugs: Vec<_> = thread.iter().map(|c| c.slug.as_str()).collect();
        assert_eq!(slugs, ["same", "same-legacy", "same-legacy-2"]);
    }

    #[test]
    fn derives_stable_valid_slug() {
        assert_eq!(
            derive_slug("The Arc's collections dissolve!", 0),
            "the-arc-s-collections-dissolve"
        );
        assert_eq!(derive_slug("123", 2), "ruling-3");
    }

    #[test]
    fn statuses_map_onto_verdicts() {
        let mut row = candidate("s", "Text");
        for (status, expected, verdict) in [
            ("accepted", TenetStatus::Approved, Verdict::Yes),
            ("rejected", TenetStatus::Declined, Verdict::No),
            ("superseded", TenetStatus::Superseded, Verdict::Yes),
        ] {
            row.status = status.into();
            let tenet = new_tenet("p", "proj", &row, "s".into(), 9);
            assert_eq!(tenet.status, expected);
            assert_eq!(tenet.verdict, Some(verdict));
        }
    }

    #[test]
    fn the_rationale_is_written_to_its_column_and_not_to_legacy() {
        let mut row = candidate("s", "Text");
        row.rationale = "Because leases expire.\n\nTokens do not.".into();
        row.provenance = json!(["cairn://p/proj/3"]);
        let tenet = new_tenet("p", "proj", &row, "s".into(), 9);
        assert_eq!(
            tenet.rationale.as_deref(),
            Some("Because leases expire.\n\nTokens do not.")
        );
        let legacy = tenet
            .legacy
            .expect("a migrated ruling keeps its import record");
        assert_eq!(
            legacy,
            json!({
                "provenance": ["cairn://p/proj/3"],
                "legacy_key": "t:s",
                "original_slug": "s",
            })
        );

        row.rationale = "  ".into();
        assert_eq!(new_tenet("p", "proj", &row, "s".into(), 9).rationale, None);
    }
}
