//! A thread's place in the thread tree (tenet 1510), as its root read and its
//! seed show it: a parent's bounded Child threads section, and a child's
//! Reporting to your parent section.
//!
//! Both are read from live state when composed. Nothing here wakes anyone: a
//! child's headlines and questions are passive on its parent, which sees them
//! the next time it reads its root or composes its seed.

use cairn_db::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

/// A child's charter as one line in its parent's section.
const CHARTER_CHARS: usize = 160;
/// Unread live headlines shown per child, oldest first; the rest are one link
/// away. Oldest first, so acknowledging through the last one shown never
/// passes over an unread line that was not shown.
const HEADLINES_PER_CHILD: usize = 3;
/// Pending questions shown per child; the rest are one link away.
const QUESTIONS_PER_CHILD: usize = 3;

struct Child {
    id: String,
    name: String,
    jurisdiction: Option<String>,
    open_issues: i64,
    questions: Vec<String>,
    /// How far the parent has read the child's headlines (0: never).
    seen_through: i64,
}

/// `text` cut to `max` characters on one line, with an ellipsis when cut.
fn one_line(text: &str, max: usize) -> String {
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if flat.chars().count() <= max {
        return flat;
    }
    let mut cut: String = flat.chars().take(max.saturating_sub(1)).collect();
    cut.push('…');
    cut
}

/// The section a thread's root read and seed carry for its place in the
/// tree, or empty for a top-level thread with no child threads.
pub(crate) async fn section(db: &LocalDb, thread_id: &str) -> String {
    let id = thread_id.to_string();
    let loaded = db
        .read(move |conn| {
            let id = id.clone();
            Box::pin(async move { load(conn, &id).await })
        })
        .await;
    match loaded {
        Ok(Some(Place::Child {
            child_uri,
            parent_uri,
            own,
            parent,
        })) => cairn_core::threads::reporting::child_section(
            &child_uri,
            &parent_uri,
            own.as_deref(),
            parent.as_deref(),
        ),
        Ok(Some(Place::Parent { uri, open, closed })) => parent_section(&uri, open, closed).await,
        Ok(None) => String::new(),
        Err(error) => format!(
            "\n## Child threads\n\n_Could not read this thread's place in the tree: {error}_\n"
        ),
    }
}

/// The threads this thread has asked the operator for that do not exist yet
/// (tenet 1527): a section beside the child list, never inside it, read from
/// the request records themselves. Empty when there are none.
pub(crate) async fn requested_section(db: &LocalDb, thread_id: &str) -> String {
    use cairn_common::requests::{RequestFilter, RequestKind, RequestState};
    let id = thread_id.to_string();
    let home = db
        .read(move |conn| {
            let id = id.clone();
            Box::pin(async move { cairn_db::lineage::home_for_thread_conn(conn, &id).await })
        })
        .await;
    let Ok(Some((project, home))) = home else {
        return String::new();
    };
    let origin = cairn_uri::build_thread_uri(&project, &home);
    let mut lines = Vec::new();
    for status in [
        RequestState::Open,
        RequestState::Accepted,
        RequestState::Acting,
    ] {
        let Ok(requests) = cairn_db::storage::requests::list_requests(
            db,
            cairn_core::authorization::WORKSPACE_ID,
            &RequestFilter {
                status: Some(status),
                kind: Some(RequestKind::CreateThread),
                requester: Some(origin.clone()),
                ..Default::default()
            },
            Some(50),
        )
        .await
        else {
            continue;
        };
        for request in requests {
            let Ok(act) =
                cairn_core::operator_requests::create_thread::decode_act(request.target.as_deref())
            else {
                continue;
            };
            let asked = chrono::DateTime::from_timestamp(request.created_at, 0)
                .map(|at| at.format("%Y-%m-%d %H:%M UTC").to_string())
                .unwrap_or_default();
            let state = match status {
                RequestState::Open => "with the operator",
                _ => "accepted, being created",
            };
            lines.push((
                request.created_at,
                format!(
                    "- `{}` · requested {asked} · {} · {state}\n",
                    act.name, request.uri
                ),
            ));
        }
    }
    if lines.is_empty() {
        return String::new();
    }
    lines.sort();
    let mut out = String::from(
        "\n## Requested threads\n\n_These threads do not exist yet; each request is with the operator, and its verdict will wake you._\n\n",
    );
    for (_, line) in lines {
        out.push_str(&line);
    }
    out
}

enum Place {
    Child {
        child_uri: String,
        parent_uri: String,
        own: Option<String>,
        parent: Option<String>,
    },
    Parent {
        uri: String,
        open: Vec<Child>,
        closed: i64,
    },
}

async fn load(
    conn: &cairn_db::storage::TrackedConnection,
    thread_id: &str,
) -> cairn_db::storage::DbResult<Option<Place>> {
    let Some((project, home)) = cairn_db::lineage::home_for_thread_conn(conn, thread_id).await?
    else {
        return Ok(None);
    };
    let uri = cairn_uri::build_thread_uri(&project, &home);
    if let Some(parent_home) = home.parent_home() {
        let mut rows = conn
            .query(
                "SELECT t.jurisdiction, parent.jurisdiction FROM threads t
                   JOIN threads parent ON parent.id = t.parent_thread_id
                  WHERE t.id = ?1",
                params![thread_id],
            )
            .await?;
        let (own, parent) = match rows.next().await? {
            Some(row) => (row.opt_text(0)?, row.opt_text(1)?),
            None => (None, None),
        };
        return Ok(Some(Place::Child {
            child_uri: uri,
            parent_uri: cairn_uri::build_thread_uri(&project, &parent_home),
            own,
            parent,
        }));
    }
    let mut rows = conn
        .query(
            "SELECT c.id, c.name, c.jurisdiction, c.status,
                    (SELECT count(*) FROM issues i
                      WHERE i.parent_thread_id = c.id AND i.dismissed_at IS NULL
                        AND i.status IN ('active', 'waiting'))
               FROM threads c
              WHERE c.parent_thread_id = ?1
              ORDER BY c.name",
            params![thread_id],
        )
        .await?;
    let mut open = Vec::new();
    let mut closed = 0;
    while let Some(row) = rows.next().await? {
        if row.text(3)? != "active" {
            closed += 1;
            continue;
        }
        open.push(Child {
            id: row.text(0)?,
            name: row.text(1)?,
            jurisdiction: row.opt_text(2)?,
            open_issues: row.i64(4)?,
            questions: Vec::new(),
            seen_through: 0,
        });
    }
    drop(rows);
    if open.is_empty() && closed == 0 {
        return Ok(None);
    }
    // The parent's own cursor on each child; the operator's never counts here.
    let mut cursors = conn
        .query(
            "SELECT child_thread_id, seen_through_id FROM parent_headline_cursors
              WHERE parent_thread_id = ?1",
            params![thread_id],
        )
        .await?;
    while let Some(row) = cursors.next().await? {
        let (child_id, through) = (row.text(0)?, row.i64(1)?);
        if let Some(child) = open.iter_mut().find(|child| child.id == child_id) {
            child.seen_through = through;
        }
    }
    drop(cursors);
    for child in &mut open {
        // A child's open questions, asked by its session or its tasks: each
        // is answered at its own address, so the address is what is listed.
        let mut asked = conn
            .query(
                "SELECT j.id, p.uri_segment FROM prompts p
                   JOIN runs r ON r.id = p.run_id
                   JOIN jobs j ON j.id = COALESCE(p.job_id, r.job_id)
                  WHERE j.thread_id = ?1 AND j.issue_id IS NULL
                    AND p.response IS NULL AND p.withdrawn_at IS NULL
                    AND p.uri_segment IS NOT NULL
                  ORDER BY p.created_at",
                params![child.id.as_str()],
            )
            .await?;
        let mut pending = Vec::new();
        while let Some(row) = asked.next().await? {
            pending.push((row.text(0)?, row.text(1)?));
        }
        drop(asked);
        for (job_id, segment) in pending {
            if let Some(home) = cairn_db::lineage::home_uri_for_job_conn(conn, &job_id).await? {
                child.questions.push(format!("{home}/questions/{segment}"));
            }
        }
    }
    Ok(Some(Place::Parent { uri, open, closed }))
}

async fn parent_section(uri: &str, open: Vec<Child>, closed: i64) -> String {
    let mut out = format!(
        "\n## Child threads\n\n\
         _Each works inside your charter and reports to you: its headlines and questions come here, not to the operator. A new question wakes you with a message; headlines never do. Below are each child's unread headlines, oldest first: once read, patch the child's `db/headlines` with `{{seen:{{through:N}}}}` (N the last one you read), which is your cursor alone and lets the oldest read lines give way at the child's ten-line cap. Answer a child's question at its address, or, if it needs the operator, ask your own question with `source:\"<its address>\"`; steer a child by appending `{{content}}` to it; ask for a new one by appending `{{name, jurisdiction}}` to {uri}/threads, which files a request: the thread does not exist yet, the request is with the operator, and the verdict will wake you; close one by patching it with `{{status:\"closed\"}}`._\n\n"
    );
    if open.is_empty() {
        out.push_str("_No open child threads._\n");
    }
    let now = chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    for child in open {
        let child_uri = format!("{uri}/{}", child.name);
        let charter = child
            .jurisdiction
            .as_deref()
            .map(|text| one_line(text, CHARTER_CHARS))
            .unwrap_or_else(|| "(no charter)".to_string());
        let questions = match child.questions.len() {
            0 => String::new(),
            1 => " · 1 open question".to_string(),
            n => format!(" · {n} open questions"),
        };
        let issues = match child.open_issues {
            0 => String::new(),
            1 => " · 1 open issue".to_string(),
            n => format!(" · {n} open issues"),
        };
        out.push_str(&format!(
            "- [{}]({child_uri}) — {charter}{questions}{issues}\n",
            child.name
        ));
        for question in child.questions.iter().take(QUESTIONS_PER_CHILD) {
            out.push_str(&format!("  - asks: {question}\n"));
        }
        if child.questions.len() > QUESTIONS_PER_CHILD {
            out.push_str(&format!(
                "  - {} more open questions: {child_uri}/questions\n",
                child.questions.len() - QUESTIONS_PER_CHILD
            ));
        }
        let (lines, more) = unread_headlines(&child.id, child.seen_through, &now).await;
        for (id, line, reference) in &lines {
            out.push_str(&format!(
                "  - #{id} · unread — {} ({reference})\n",
                one_line(line, 250)
            ));
        }
        if more > 0 {
            out.push_str(&format!(
                "  - {more} more unread headlines: {child_uri}/db?sql=SELECT id, line, ref FROM headlines WHERE id > {} AND until > '{now}' ORDER BY id\n",
                child.seen_through
            ));
        }
        if let Some((last, _, _)) = lines.last() {
            out.push_str(&format!(
                "  - read them? patch {child_uri}/db/headlines with {{seen:{{through:{last}}}}}\n"
            ));
        }
    }
    if closed > 0 {
        out.push_str(&format!(
            "- {closed} closed child thread(s): {uri}/threads\n"
        ));
    }
    out
}

/// A child's oldest live headlines its parent has not read (id past
/// `seen_through`), at most [`HEADLINES_PER_CHILD`], and how many more unread
/// are live. A child whose store is not created yet has none.
async fn unread_headlines(
    thread_id: &str,
    seen_through: i64,
    now: &str,
) -> (Vec<(i64, String, String)>, usize) {
    let Ok(Some(store)) = cairn_core_base::threads::store::open_existing(thread_id).await else {
        return (Vec::new(), 0);
    };
    let rows = store
        .query_all(
            "SELECT id, line, ref FROM headlines WHERE until > ?1 AND id > ?2 ORDER BY id",
            params![now.to_string(), seen_through],
            |row| Ok((row.i64(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .unwrap_or_default();
    let more = rows.len().saturating_sub(HEADLINES_PER_CHILD);
    (rows.into_iter().take(HEADLINES_PER_CHILD).collect(), more)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_charter_is_cut_to_one_line_of_160_characters() {
        let charter = "word ".repeat(100);
        let line = one_line(&charter, CHARTER_CHARS);
        assert_eq!(line.chars().count(), CHARTER_CHARS);
        assert!(line.ends_with('…'));
        assert_eq!(one_line("short\ncharter", CHARTER_CHARS), "short charter");
    }
}
