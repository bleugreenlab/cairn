use std::collections::HashMap;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::route_feedback::{self as feedback, RouteFeedbackRow};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_uri::{build_thread_uri, parse_uri};
use serde_json::Value;

use super::{BATCH, ENGAGEMENT_HORIZON_SECONDS};

#[doc(hidden)]
pub fn cites_event(text: &str, id: i64) -> bool {
    let lower = text.to_lowercase();
    let id = id.to_string();
    let boundary_after = |end: usize| {
        !lower[end..]
            .chars()
            .next()
            .is_some_and(|next| next.is_ascii_digit())
    };
    let found = |needle: &str, word_start: bool| {
        lower.match_indices(needle).any(|(start, matched)| {
            let before_ok = !word_start
                || !lower[..start]
                    .chars()
                    .next_back()
                    .is_some_and(char::is_alphanumeric);
            before_ok && boundary_after(start + matched.len())
        })
    };
    found(&format!("events/{id}"), false)
        || found(&format!("event #{id}"), true)
        || found(&format!("event {id}"), true)
}

fn like_needles(id: i64) -> [String; 3] {
    [
        format!("%events/{id}%"),
        format!("%event #{id}%"),
        format!("%event {id}%"),
    ]
}

pub(super) async fn project_id(db: &LocalDb, key: &str) -> Result<Option<String>, String> {
    db.query_opt_text(
        "SELECT id FROM projects WHERE key = ?1",
        (key.to_lowercase(),),
    )
    .await
    .map_err(|error| error.to_string())
}

struct Candidate {
    created_at: i64,
    text: String,
    thread_id: Option<String>,
    principal: Option<String>,
}

async fn candidates(
    db: &LocalDb,
    project_id: &str,
    id: i64,
    from: i64,
    to: i64,
) -> Result<Vec<Candidate>, String> {
    let [a, b, c] = like_needles(id);
    let mut found = db
        .query_all(
            "SELECT m.created_at, m.content, j.thread_id FROM messages m
               JOIN runs r ON r.id = m.sender_run_id
               JOIN jobs j ON j.id = r.job_id
              WHERE m.created_at BETWEEN ?1 AND ?2 AND j.project_id = ?3 AND j.thread_id IS NOT NULL
                AND (m.content LIKE ?4 OR m.content LIKE ?5 OR m.content LIKE ?6)",
            (
                from,
                to,
                project_id.to_string(),
                a.clone(),
                b.clone(),
                c.clone(),
            ),
            |row| {
                Ok(Candidate {
                    created_at: row.i64(0)?,
                    text: row.text(1)?,
                    thread_id: row.opt_text(2)?,
                    principal: None,
                })
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    let authored = |row: &cairn_db::turso::Row| {
        Ok(Candidate {
            created_at: row.i64(0)?,
            text: row.text(1)?,
            thread_id: None,
            principal: row.opt_text(2)?,
        })
    };
    found.extend(
        db.query_all(
            "SELECT created_at, title || char(10) || COALESCE(description, ''), author_principal_json FROM issues
              WHERE project_id = ?3 AND created_at BETWEEN ?1 AND ?2 AND author_principal_json IS NOT NULL
                AND (title LIKE ?4 OR title LIKE ?5 OR title LIKE ?6
                     OR description LIKE ?4 OR description LIKE ?5 OR description LIKE ?6)",
            (from, to, project_id.to_string(), a.clone(), b.clone(), c.clone()),
            authored,
        )
        .await
        .map_err(|error| error.to_string())?,
    );
    found.extend(
        db.query_all(
            "SELECT created_at, COALESCE(title, '') || char(10) || content, author_principal_json FROM posts
              WHERE (project_id = ?3 OR project_id IS NULL) AND created_at BETWEEN ?1 AND ?2
                AND (content LIKE ?4 OR content LIKE ?5 OR content LIKE ?6
                     OR title LIKE ?4 OR title LIKE ?5 OR title LIKE ?6)",
            (from, to, project_id.to_string(), a.clone(), b.clone(), c.clone()),
            authored,
        )
        .await
        .map_err(|error| error.to_string())?,
    );
    found.extend(
        db.query_all(
            "SELECT created_at, content, author_principal_json FROM post_comments
              WHERE created_at BETWEEN ?1 AND ?2 AND (content LIKE ?3 OR content LIKE ?4 OR content LIKE ?5)",
            (from, to, a, b, c),
            authored,
        )
        .await
        .map_err(|error| error.to_string())?,
    );
    found.retain(|candidate| cites_event(&candidate.text, id));
    found.sort_by_key(|candidate| candidate.created_at);
    Ok(found)
}

async fn principal_thread(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    principal: &str,
) -> Option<String> {
    let principal: Value = serde_json::from_str(principal).ok()?;
    if let Some(run_id) = principal.get("run_id").and_then(Value::as_str) {
        let thread = db
            .query_opt_text(
                "SELECT j.thread_id FROM runs r JOIN jobs j ON j.id = r.job_id WHERE r.id = ?1 AND j.project_id = ?2 AND j.thread_id IS NOT NULL",
                (run_id.to_string(), project_id.to_string()),
            )
            .await
            .ok()
            .flatten();
        if thread.is_some() {
            return thread;
        }
    }
    let node = principal.get("node").and_then(Value::as_str)?;
    thread_id_for_uri(db, project_id, project_key, node).await
}

pub(crate) async fn thread_id_for_uri(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    uri: &str,
) -> Option<String> {
    let (project, home) = cairn_uri::thread_root(&parse_uri(uri)?)?;
    if !project.eq_ignore_ascii_case(project_key) {
        return None;
    }
    cairn_core_base::threads::queries::by_home(db, project_id, &home)
        .await
        .ok()
        .map(|thread| thread.id)
}

async fn citing_threads(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    row: &RouteFeedbackRow,
) -> Result<Vec<String>, String> {
    let window = (row.event_at, row.event_at + ENGAGEMENT_HORIZON_SECONDS);
    let mut threads = Vec::new();
    for candidate in candidates(db, project_id, row.event_id, window.0, window.1).await? {
        let thread = match (candidate.thread_id, candidate.principal) {
            (Some(thread), _) => Some(thread),
            (None, Some(principal)) => {
                principal_thread(db, project_id, project_key, &principal).await
            }
            (None, None) => None,
        };
        if let Some(thread) = thread {
            if !threads.contains(&thread) {
                threads.push(thread);
            }
        }
    }
    Ok(threads)
}

pub(super) async fn check_engagement(orch: &Orchestrator, now: i64) -> Result<u64, String> {
    let local = &orch.db.local;
    let due = feedback::pending_engagement(local, now - ENGAGEMENT_HORIZON_SECONDS, BATCH)
        .await
        .map_err(|error| error.to_string())?;
    let registry = cairn_core::routes::FactRegistry::default();
    let mut projects: HashMap<String, Option<String>> = HashMap::new();
    let mut checked = 0;
    for row in due {
        let db = orch.db.for_project(&row.project_key).await;
        let project = match projects.get(&row.project_key) {
            Some(project) => project.clone(),
            None => {
                let found = project_id(&db, &row.project_key).await?;
                projects.insert(row.project_key.clone(), found.clone());
                found
            }
        };
        let (engaged, engaged_by) = match project {
            None => (false, None),
            Some(project_id) => {
                let citing = citing_threads(&db, &project_id, &row.project_key, &row).await?;
                match row.recipient_thread.as_deref() {
                    Some(recipient) => {
                        let recipient_id =
                            thread_id_for_uri(&db, &project_id, &row.project_key, recipient).await;
                        let cited = recipient_id.as_ref().is_some_and(|id| citing.contains(id));
                        let mut engaged = cited;
                        if !engaged {
                            if let Some(fact) =
                                cairn_core_base::storage::get_fact(local, row.event_id)
                                    .await
                                    .map_err(|e| e.to_string())?
                            {
                                if let Some(spec) = registry.source(&fact.source) {
                                    for signal in spec.engagement_signals {
                                        engaged |= signal(
                                            local,
                                            &fact,
                                            recipient,
                                            row.event_at,
                                            row.event_at + ENGAGEMENT_HORIZON_SECONDS,
                                        )
                                        .await?;
                                    }
                                }
                            }
                        }
                        (engaged, None)
                    }
                    None => match citing.first() {
                        Some(thread_id) => {
                            let by = cairn_core_base::threads::queries::get(&db, thread_id)
                                .await
                                .map_err(|error| error.to_string())?
                                .map(|thread| {
                                    build_thread_uri(
                                        &row.project_key,
                                        &cairn_core_base::threads::queries::home_of(&thread),
                                    )
                                });
                            (true, by)
                        }
                        None => (false, None),
                    },
                }
            }
        };
        feedback::stamp_engagement(local, row.id, engaged, engaged_by, now)
            .await
            .map_err(|error| error.to_string())?;
        checked += 1;
    }
    Ok(checked)
}
