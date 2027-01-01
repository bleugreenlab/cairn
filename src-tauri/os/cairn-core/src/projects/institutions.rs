use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_impact::{Corpus, TermIndex};
use tokio::sync::Mutex;

const MAX_AGE: Duration = Duration::from_secs(60 * 60);
const MAX_PROJECTS: usize = 4;

#[derive(Clone, Default)]
pub struct TenetWords {
    pub corpus: Corpus,
    pub terms: TermIndex,
    pub partial: bool,
}

#[derive(Clone, Default)]
pub struct Institution {
    pub tenets: Arc<TenetWords>,
    pub issues: Arc<Corpus>,
}

struct Held {
    institution: Institution,
    tenets_stamp: (i64, i64),
    last_issue: i64,
    built: Instant,
    used: Instant,
}

#[derive(Default)]
pub struct Institutions {
    held: Mutex<HashMap<String, Held>>,
}

impl Institutions {
    pub async fn current(
        &self,
        db: &LocalDb,
        project: &str,
        project_id: &str,
    ) -> Result<Institution, String> {
        let failed = |error: cairn_core_base::storage::DbError| error.to_string();
        let mut projects = self.held.lock().await;
        projects.retain(|_, held| held.used.elapsed() < MAX_AGE && held.built.elapsed() < MAX_AGE);
        // WHY: this seeks tenets_status alone; an approval or a retirement moves the count or date.
        let tenets_stamp = db
            .query_one(
                "SELECT count(*), COALESCE(max(answered_at), 0) FROM tenets INDEXED BY tenets_status
                  WHERE project_id = ?1 AND status = 'approved'",
                params![project_id],
                |row| Ok((row.i64(0)?, row.i64(1)?)),
            )
            .await
            .map_err(failed)?;
        let held = projects
            .entry(project_id.to_owned())
            .or_insert_with(|| Held {
                institution: Institution::default(),
                tenets_stamp: (-1, -1),
                last_issue: 0,
                built: Instant::now(),
                used: Instant::now(),
            });
        if held.tenets_stamp != tenets_stamp {
            held.institution.tenets = Arc::new(tenets(db, project, project_id).await?);
            held.tenets_stamp = tenets_stamp;
        }
        let new_issues = db
            .query_all(
                "SELECT number, title FROM issues WHERE project_id = ?1 AND number > ?2 ORDER BY number",
                params![project_id, held.last_issue],
                |row| Ok((row.i64(0)?, row.text(1)?)),
            )
            .await
            .map_err(failed)?;
        if let Some((last, _)) = new_issues.last() {
            held.last_issue = *last;
            let corpus = Arc::make_mut(&mut held.institution.issues);
            for (number, title) in &new_issues {
                if let Ok(number) = i32::try_from(*number) {
                    corpus.add(&cairn_uri::build_issue_uri(project, number), "", title);
                }
            }
        }
        held.used = Instant::now();
        let current = held.institution.clone();
        while projects.len() > MAX_PROJECTS {
            let oldest = projects
                .iter()
                .min_by_key(|(_, held)| held.used)
                .map(|(id, _)| id.clone());
            let Some(oldest) = oldest else { break };
            projects.remove(&oldest);
        }
        Ok(current)
    }
}

async fn tenets(db: &LocalDb, project: &str, project_id: &str) -> Result<TenetWords, String> {
    let project = project.to_owned();
    let (mut words, partial) = cairn_tenets::fold_approved_passages(
        db,
        project_id,
        TenetWords::default(),
        move |words, number, statement, rationale| {
            let uri = cairn_uri::build_project_tenet_uri(&project, &number.to_string());
            words.corpus.add(&uri, statement, rationale);
            words.terms.add(&uri, &format!("{statement}\n{rationale}"));
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    words.partial = partial;
    Ok(words)
}
