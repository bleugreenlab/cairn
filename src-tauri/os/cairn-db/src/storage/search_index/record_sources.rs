use super::search_document::{derive_role, epoch_seconds, normalize_search_body, SearchDocument};
use crate::models::SearchContentType;
use crate::storage::{DbError, DbResult, LocalDb, RowExt};

pub(super) struct SearchRebuildSnapshot {
    pub(super) documents: Vec<SearchDocument>,
    pub(super) pending_outbox_ids: Vec<String>,
}

// WHY: the single-row drain and the rebuild read these SELECTs by column position, so
// every source keeps the same column order.
macro_rules! issues_select {
    () => {
        "SELECT i.id, 'issue', i.project_id, i.id, NULL, i.title,
                COALESCE(i.description, '') || COALESCE(char(10) || 'labels: ' || (
                    SELECT group_concat(l.name, ', ')
                      FROM issue_labels il JOIN labels l ON l.id = il.label_id
                     WHERE il.issue_id = i.id), ''),
                i.created_at
         FROM issues i"
    };
}

macro_rules! comments_select {
    () => {
        "SELECT c.id, 'comment', i.project_id, c.issue_id, NULL,
                CASE WHEN c.source = 'user' THEN 'User Comment' ELSE 'Agent Comment' END,
                c.content,
                c.created_at
         FROM comments c
         JOIN issues i ON i.id = c.issue_id"
    };
}

macro_rules! artifacts_select {
    () => {
        "SELECT a.id, 'artifact', j.project_id, j.issue_id, a.job_id,
                COALESCE(
                    NULLIF(trim(CASE WHEN json_type(a.data, '$.title') = 'text'
                                     THEN json_extract(a.data, '$.title') END,
                                ' ' || char(9) || char(10) || char(11) || char(12)
                                    || char(13)), ''),
                    a.artifact_type
                ),
                COALESCE(
                    json_extract(a.data, '$.content'),
                    CASE WHEN json_extract(a.data, '$.body') IS NOT NULL THEN
                        COALESCE(json_extract(a.data, '$.title') || char(10), '')
                            || json_extract(a.data, '$.body')
                    END,
                    json_extract(a.data, '$.summary'),
                    json_extract(a.data, '$.title'),
                    ''
                ),
                a.created_at
         FROM artifacts a
         JOIN jobs j ON j.id = a.job_id
         WHERE a.job_id IS NOT NULL"
    };
}

macro_rules! notices_select {
    () => {
        "SELECT n.id, 'notice', n.project_id, NULL, NULL, 'Standing notice', n.text, n.created_at
         FROM resource_notices n"
    };
}

macro_rules! requests_select {
    () => {
        "SELECT r.id, 'request',
                COALESCE(CASE WHEN r.kind = 'fenced_command' AND json_valid(r.target)
                              THEN json_extract(r.target, '$.project_id') END, ''),
                NULL, NULL,
                COALESCE((
                    SELECT NULLIF(trim(substr(rr.rationale, 1, min(120, instr(rr.rationale || char(10), char(10)) - 1))), '')
                    FROM request_requesters rr WHERE rr.request_id = r.id
                    ORDER BY rr.created_at, rr.id LIMIT 1
                ), 'Operator request'),
                r.kind || char(10) || COALESCE(CASE WHEN r.kind = 'fenced_command' AND json_valid(r.target)
                              THEN json_extract(r.target, '$.command') END, '')
                    || char(10) || COALESCE((
                        SELECT group_concat(rr.rationale, char(10) ORDER BY rr.created_at, rr.id)
                        FROM request_requesters rr WHERE rr.request_id = r.id
                    ), ''),
                r.created_at
         FROM requests r"
    };
}

macro_rules! questions_select {
    () => {
        "SELECT p.id, 'question', COALESCE(j.project_id, r.project_id),
                COALESCE(j.issue_id, r.issue_id), j.id,
                COALESCE(json_extract(p.questions, '$[0].question'), 'Question'),
                COALESCE((
                    SELECT group_concat(json_extract(q.value, '$.question'), char(10))
                    FROM json_each(p.questions) q
                ), '') || char(10) || COALESCE((
                    SELECT group_concat(json_extract(o.value, '$.label'), char(10))
                    FROM json_each(p.questions) q, json_each(q.value, '$.options') o
                ), '') || char(10) || COALESCE(p.response, ''),
                COALESCE(p.answered_at, p.withdrawn_at, p.created_at)
         FROM prompts p JOIN runs r ON r.id = p.run_id
         JOIN jobs j ON j.id = COALESCE(p.job_id, r.job_id)
         WHERE p.uri_segment IS NOT NULL AND (p.response IS NOT NULL OR p.withdrawn_at IS NOT NULL)"
    };
}

macro_rules! threads_select {
    () => {
        "SELECT t.id, 'thread', t.project_id, NULL, NULL, t.name,
                COALESCE(t.jurisdiction, '')
                    || char(10) || COALESCE(t.definition, ''),
                t.updated_at
         FROM threads t"
    };
}

macro_rules! tenets_select {
    () => {
        "SELECT t.id, 'tenet', t.project_id, NULL, NULL, t.statement,
                t.statement || char(10) || char(10) || COALESCE(t.rationale, '')
                    || COALESCE(char(10) || char(10) || 'verdict: ' || t.verdict, '')
                    || COALESCE(char(10) || 'comment: ' || t.comment, ''),
                t.created_at
         FROM tenets t"
    };
}

macro_rules! messages_select {
    () => {
        "SELECT m.id, 'message',
                CASE m.channel_type
                    WHEN 'project' THEN (
                        SELECT p.id FROM projects p WHERE lower(p.key) = lower(m.channel_id))
                    WHEN 'issue' THEN (
                        SELECT p.id FROM projects p
                         WHERE lower(p.key) = lower(substr(m.channel_id, 1, instr(m.channel_id, '/') - 1)))
                    WHEN 'thread' THEN (SELECT t.project_id FROM threads t WHERE t.id = m.channel_id)
                    ELSE (
                        SELECT COALESCE(ri.project_id, rj.project_id)
                          FROM message_recipients r
                          JOIN jobs rj ON rj.id = r.recipient_job_id
                          LEFT JOIN issues ri ON ri.id = rj.issue_id
                         WHERE r.message_id = m.id
                         ORDER BY r.position LIMIT 1)
                END,
                CASE m.channel_type
                    WHEN 'issue' THEN (
                        SELECT i.id FROM issues i JOIN projects p ON p.id = i.project_id
                         WHERE lower(p.key) = lower(substr(m.channel_id, 1, instr(m.channel_id, '/') - 1))
                           AND i.number = CAST(substr(m.channel_id, instr(m.channel_id, '/') + 1) AS INTEGER))
                    WHEN 'direct' THEN (
                        SELECT COALESCE(rj.issue_id, rp.issue_id)
                          FROM message_recipients r
                          JOIN jobs rj ON rj.id = r.recipient_job_id
                          LEFT JOIN jobs rp ON rp.id = rj.parent_job_id
                         WHERE r.message_id = m.id
                         ORDER BY r.position LIMIT 1)
                END,
                NULL,
                m.sender_name,
                m.content,
                m.created_at,
                NULL,
                NULL,
                CASE
                    WHEN m.sender_name IN ('system', 'main cadence', 'default-branch watch')
                      OR m.sender_name LIKE 'route:%' THEN 'system'
                    WHEN m.sender_run_id IS NOT NULL THEN 'agent'
                    WHEN m.sender_appearance_json IS NOT NULL THEN
                        CASE WHEN (CASE WHEN json_valid(m.sender_appearance_json)
                                        THEN json_extract(m.sender_appearance_json, '$.principal.kind')
                                   END) IN ('human', 'machine')
                             THEN 'operator' ELSE 'agent' END
                    WHEN m.sender_name IN ('operator', 'external')
                      OR m.sender_name LIKE 'operator via %' THEN 'operator'
                    ELSE 'agent'
                END,
                CASE m.channel_type
                    WHEN 'thread' THEN m.channel_id
                    WHEN 'direct' THEN (
                        SELECT COALESCE(rj.thread_id, rp.thread_id)
                          FROM message_recipients r
                          JOIN jobs rj ON rj.id = r.recipient_job_id
                          LEFT JOIN jobs rp ON rp.id = rj.parent_job_id
                         WHERE r.message_id = m.id
                         ORDER BY r.position LIMIT 1)
                END,
                (SELECT group_concat(
                            r.position || char(31) || COALESCE(rj.id, '') || char(31)
                              || COALESCE(rj.thread_id, rp.thread_id, '') || char(31)
                              || COALESCE(rj.issue_id, rp.issue_id, ''),
                            char(30))
                   FROM message_recipients r
                   LEFT JOIN jobs rj ON rj.id = r.recipient_job_id
                   LEFT JOIN jobs rp ON rp.id = rj.parent_job_id
                  WHERE r.message_id = m.id),
                (SELECT COALESCE(sj.id, '') || char(31) || COALESCE(sj.thread_id, sp.thread_id, '')
                          || char(31) || COALESCE(sj.issue_id, sp.issue_id, '')
                   FROM runs s
                   JOIN jobs sj ON sj.id = s.job_id
                   LEFT JOIN jobs sp ON sp.id = sj.parent_job_id
                  WHERE s.id = m.sender_run_id)
         FROM messages m"
    };
}

pub(super) fn source_query(source_table: &str) -> Option<&'static str> {
    match source_table {
        "issues" => Some(concat!(issues_select!(), " WHERE i.id = ?1")),
        "posts" => Some(
            "SELECT CAST(id AS TEXT), 'post', COALESCE(project_id, ''), NULL, NULL,
                    COALESCE(title, 'Post'), content, created_at
             FROM posts WHERE id = CAST(?1 AS INTEGER)",
        ),
        "post_comments" => Some(
            "SELECT CAST(c.id AS TEXT), 'post_comment', COALESCE(p.project_id, ''), NULL, NULL,
                    'Post Comment', c.content, c.created_at
             FROM post_comments c JOIN posts p ON p.id = c.post_id
             WHERE c.id = CAST(?1 AS INTEGER)",
        ),
        "comments" => Some(concat!(comments_select!(), " WHERE c.id = ?1")),
        "artifacts" => Some(concat!(artifacts_select!(), " AND a.id = ?1")),
        "resource_notices" => Some(concat!(notices_select!(), " WHERE n.id = ?1")),
        "requests" => Some(concat!(requests_select!(), " WHERE r.id = ?1")),
        "prompts" => Some(concat!(questions_select!(), " AND p.id = ?1")),
        "threads" => Some(concat!(threads_select!(), " WHERE t.id = ?1")),
        "tenets" => Some(concat!(tenets_select!(), " WHERE t.id = ?1")),
        "messages" => Some(concat!(messages_select!(), " WHERE m.id = ?1")),
        _ => None,
    }
}

#[derive(Clone, Copy)]
struct RebuildSource {
    table: &'static str,
    bound: &'static str,
    select: &'static str,
}

const REBUILD_SOURCES: [RebuildSource; 11] = [
    RebuildSource {
        table: "resource_notices",
        bound: "WHERE n.rowid > ?1 AND n.rowid <= ?2",
        select: notices_select!(),
    },
    RebuildSource {
        table: "requests",
        bound: "WHERE r.rowid > ?1 AND r.rowid <= ?2",
        select: requests_select!(),
    },
    RebuildSource {
        table: "prompts",
        bound: "AND p.rowid > ?1 AND p.rowid <= ?2",
        select: questions_select!(),
    },
    RebuildSource {
        table: "threads",
        bound: "WHERE t.rowid > ?1 AND t.rowid <= ?2",
        select: threads_select!(),
    },
    RebuildSource {
        table: "issues",
        bound: "WHERE i.rowid > ?1 AND i.rowid <= ?2",
        select: issues_select!(),
    },
    RebuildSource {
        table: "comments",
        bound: "WHERE c.rowid > ?1 AND c.rowid <= ?2",
        select: comments_select!(),
    },
    RebuildSource {
        table: "artifacts",
        bound: "AND a.rowid > ?1 AND a.rowid <= ?2",
        select: artifacts_select!(),
    },
    RebuildSource {
        table: "messages",
        bound: "WHERE m.rowid > ?1 AND m.rowid <= ?2",
        select: messages_select!(),
    },
    RebuildSource {
        table: "posts",
        bound: "WHERE posts.rowid > ?1 AND posts.rowid <= ?2",
        select: "SELECT CAST(id AS TEXT), 'post', COALESCE(project_id, ''), NULL, NULL,
                        COALESCE(title, 'Post'), content, created_at FROM posts",
    },
    RebuildSource {
        table: "post_comments",
        bound: "WHERE c.rowid > ?1 AND c.rowid <= ?2",
        select: "SELECT CAST(c.id AS TEXT), 'post_comment', COALESCE(p.project_id, ''),
                        NULL, NULL, 'Post Comment', c.content, c.created_at
                 FROM post_comments c JOIN posts p ON p.id = c.post_id",
    },
    RebuildSource {
        table: "tenets",
        bound: "WHERE t.rowid > ?1 AND t.rowid <= ?2",
        select: tenets_select!(),
    },
];

pub(super) type RebuildVisit<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = DbResult<()>> + Send + 'a>>;

pub(super) async fn visit_rebuild_sources<'a>(
    db: &LocalDb,
    mut visit: impl FnMut(Vec<SearchDocument>) -> RebuildVisit<'a> + Send,
) -> DbResult<()> {
    for source in REBUILD_SOURCES {
        if matches!(source.table, "posts" | "post_comments")
            && db
                .query_opt_i64(
                    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
                    (source.table,),
                )
                .await?
                .is_none()
        {
            continue;
        }
        let Some(high_water) = db
            .query_opt_i64(
                format!(
                    "SELECT rowid FROM {} WHERE rowid <= ?1 ORDER BY rowid DESC LIMIT 1",
                    source.table
                ),
                (i64::MAX,),
            )
            .await?
        else {
            continue;
        };
        let bounds = format!(
            "SELECT MAX(rowid) FROM (SELECT rowid FROM {}
             WHERE rowid > ?1 AND rowid <= ?2 ORDER BY rowid LIMIT 512)",
            source.table,
        );
        let select = format!("{} {}", source.select, source.bound);
        let mut after = i64::MIN;
        while after < high_water {
            let Some(end) = db
                .query_opt(&bounds, (after, high_water), |row| row.opt_i64(0))
                .await?
                .flatten()
            else {
                break;
            };
            let batch = db
                .query_all(&select, (after, end), row_to_search_document)
                .await?;
            visit(batch.into_iter().flatten().collect()).await?;
            after = end;
        }
    }
    Ok(())
}

pub(super) async fn load_rebuild_snapshot(db: &LocalDb) -> DbResult<SearchRebuildSnapshot> {
    let pending_outbox_ids = db
        .query_all(
            "SELECT id FROM search_outbox WHERE status = 'pending'",
            (),
            |row| row.text(0),
        )
        .await?;
    let mut documents = Vec::new();
    visit_rebuild_sources(db, |batch| {
        documents.extend(batch);
        Box::pin(async { Ok(()) })
    })
    .await?;
    Ok(SearchRebuildSnapshot {
        documents,
        pending_outbox_ids,
    })
}

pub(super) fn row_to_search_document(row: &turso::Row) -> DbResult<Option<SearchDocument>> {
    let Some(project_id) = row.opt_text(2)? else {
        return Ok(None);
    };
    let Some(body) = row.opt_text(6)? else {
        return Ok(None);
    };

    let content_type = row
        .text(1)?
        .parse::<SearchContentType>()
        .map_err(DbError::Search)?;
    let title = row.text(5)?;
    let mut role = derive_role(&content_type, &title);
    let mut thread_id = None;
    let mut parties = MessageParties::default();
    if content_type == SearchContentType::Message {
        role = row.opt_text(10)?.unwrap_or_default();
        thread_id = row.opt_text(11)?;
        parties = message_parties(row.opt_text(12)?.as_deref(), row.opt_text(13)?.as_deref());
    }
    let mut document = SearchDocument {
        turn_id: None,
        source_id: row.text(0)?,
        content_type,
        project_id,
        issue_id: row.opt_text(3)?,
        job_id: row.opt_text(4)?,
        thread_id,
        role,
        title,
        body: normalize_search_body(&body),
        operator_authored: None,
        authored_event: None,
        created_at: epoch_seconds(row.i64(7)?),
        party_threads: Vec::new(),
        party_issues: Vec::new(),
        recipient_jobs: parties.recipient_jobs,
    };
    for thread_id in parties.threads {
        document.push_party_thread(thread_id);
    }
    for issue_id in parties.issues {
        document.push_party_issue(issue_id);
    }
    Ok(Some(document))
}

#[derive(Debug, Default, PartialEq)]
pub(super) struct MessageParties {
    pub(super) recipient_jobs: Vec<String>,
    pub(super) threads: Vec<String>,
    pub(super) issues: Vec<String>,
}

pub(super) fn message_parties(recipients: Option<&str>, sender: Option<&str>) -> MessageParties {
    const UNIT: char = '\u{1f}';
    const RECORD: char = '\u{1e}';
    let present = |value: &str| (!value.is_empty()).then(|| value.to_string());
    let mut ordered: Vec<(i64, Vec<&str>)> = recipients
        .unwrap_or_default()
        .split(RECORD)
        .filter_map(|record| {
            let fields: Vec<&str> = record.split(UNIT).collect();
            (fields.len() == 4).then(|| (fields[0].parse().unwrap_or(i64::MAX), fields))
        })
        .collect();
    ordered.sort_by_key(|(position, _)| *position);
    let mut parties = MessageParties::default();
    let mut push = |job: &str, thread: &str, issue: &str, recipient: bool| {
        if recipient {
            parties.recipient_jobs.extend(present(job));
        }
        parties.threads.extend(present(thread));
        parties.issues.extend(present(issue));
    };
    for (_, fields) in &ordered {
        push(fields[1], fields[2], fields[3], true);
    }
    if let Some(sender) = sender {
        let fields: Vec<&str> = sender.split(UNIT).collect();
        if fields.len() == 3 {
            push(fields[0], fields[1], fields[2], false);
        }
    }
    parties
}
