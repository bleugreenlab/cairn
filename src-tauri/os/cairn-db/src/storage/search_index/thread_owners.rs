use std::collections::{BTreeSet, HashMap};

use super::search_document::SearchDocument;
use crate::models::SearchContentType;
use crate::storage::{DbResult, LocalDb, RowExt};

#[derive(Debug, Default)]
pub(super) struct ThreadOwners {
    jobs: HashMap<String, String>,
    issues: HashMap<String, String>,
}

const THREAD_JOBS_SQL: &str = "SELECT id, thread_id FROM jobs WHERE thread_id IS NOT NULL";

const JOB_THREAD_SQL: &str = "SELECT thread_id FROM jobs WHERE id = ?1 AND thread_id IS NOT NULL";

const ISSUE_THREADS_SQL: &str = "WITH RECURSIVE owner(id, thread_id) AS (
         SELECT id, parent_thread_id FROM issues WHERE parent_thread_id IS NOT NULL
         UNION
         SELECT child.id, owner.thread_id
           FROM owner JOIN issues child ON child.parent_issue_id = owner.id
          WHERE child.parent_thread_id IS NULL
     )
     SELECT id, thread_id FROM owner";

const ISSUE_THREAD_SQL: &str = "WITH RECURSIVE up(id, parent_issue_id, thread_id, depth) AS (
         SELECT id, parent_issue_id, parent_thread_id, 0 FROM issues WHERE id = ?1
         UNION ALL
         SELECT parent.id, parent.parent_issue_id, parent.parent_thread_id, up.depth + 1
           FROM up JOIN issues parent ON parent.id = up.parent_issue_id
          WHERE up.thread_id IS NULL AND up.depth < 64
     )
     SELECT thread_id FROM up WHERE thread_id IS NOT NULL LIMIT 1";

const ISSUE_SUBTREE_THREADS_SQL: &str = "WITH RECURSIVE sub(id, thread_id) AS (
         SELECT ?1, ?2
         UNION
         SELECT child.id, COALESCE(child.parent_thread_id, sub.thread_id)
           FROM sub JOIN issues child ON child.parent_issue_id = sub.id
     )
     SELECT id, thread_id FROM sub";

impl ThreadOwners {
    pub(super) async fn load_all(db: &LocalDb) -> DbResult<Self> {
        let pair = |row: &turso::Row| Ok((row.text(0)?, row.text(1)?));
        let jobs = db.query_all(THREAD_JOBS_SQL, (), pair).await?;
        let issues = db.query_all(ISSUE_THREADS_SQL, (), pair).await?;
        Ok(Self {
            jobs: jobs.into_iter().collect(),
            issues: issues.into_iter().collect(),
        })
    }

    pub(super) async fn load_for<'a>(
        db: &LocalDb,
        documents: impl Iterator<Item = &'a SearchDocument>,
    ) -> DbResult<Self> {
        let mut job_ids = BTreeSet::new();
        let mut issue_ids = BTreeSet::new();
        for document in documents {
            job_ids.extend(document.job_id.clone());
            issue_ids.extend(document.issue_id.clone());
            issue_ids.extend(document.party_issues.iter().cloned());
        }
        if job_ids.is_empty() && issue_ids.is_empty() {
            return Ok(Self::default());
        }
        db.read(|conn| {
            Box::pin(async move {
                let mut owners = Self::default();
                for job_id in job_ids {
                    let mut rows = conn.query(JOB_THREAD_SQL, (job_id.as_str(),)).await?;
                    if let Some(row) = rows.next().await? {
                        owners.jobs.insert(job_id, row.text(0)?);
                    }
                }
                for issue_id in issue_ids {
                    let mut rows = conn.query(ISSUE_THREAD_SQL, (issue_id.as_str(),)).await?;
                    if let Some(row) = rows.next().await? {
                        owners.issues.insert(issue_id, row.text(0)?);
                    }
                }
                Ok(owners)
            })
        })
        .await
    }

    pub(super) fn tag(&self, document: &mut SearchDocument) {
        if document.content_type == SearchContentType::ThreadRow {
            return;
        }
        let derived = document
            .job_id
            .as_ref()
            .and_then(|job_id| self.jobs.get(job_id))
            .or_else(|| {
                document
                    .issue_id
                    .as_ref()
                    .and_then(|issue_id| self.issues.get(issue_id))
            })
            .cloned();
        document.thread_id = match document.content_type {
            SearchContentType::Message => derived.or(document.thread_id.take()),
            _ => derived,
        };
        let party_threads: Vec<String> = document
            .party_issues
            .iter()
            .filter_map(|issue_id| self.issues.get(issue_id).cloned())
            .collect();
        for thread_id in party_threads {
            document.push_party_thread(thread_id);
        }
    }

    pub(super) fn tag_all(&self, documents: &mut [SearchDocument]) {
        for document in documents {
            self.tag(document);
        }
    }
}

pub(super) async fn issue_subtree_threads(
    db: &LocalDb,
    issue_ids: Vec<String>,
) -> DbResult<HashMap<String, Option<String>>> {
    if issue_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let issue_ids: BTreeSet<String> = issue_ids.into_iter().collect();
    db.read(|conn| {
        Box::pin(async move {
            let mut threads = HashMap::new();
            for issue_id in issue_ids {
                let mut rows = conn.query(ISSUE_THREAD_SQL, (issue_id.as_str(),)).await?;
                let thread_id = match rows.next().await? {
                    Some(row) => Some(row.text(0)?),
                    None => None,
                };
                drop(rows);
                let mut rows = conn
                    .query(
                        ISSUE_SUBTREE_THREADS_SQL,
                        turso::params![issue_id.as_str(), thread_id.as_deref()],
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    threads.insert(row.text(0)?, row.opt_text(1)?);
                }
            }
            Ok(threads)
        })
    })
    .await
}

pub(super) async fn issue_project(db: &LocalDb, issue_id: &str) -> DbResult<Option<String>> {
    db.query_opt(
        "SELECT project_id FROM issues WHERE id = ?1",
        (issue_id.to_string(),),
        |row| row.text(0),
    )
    .await
}
