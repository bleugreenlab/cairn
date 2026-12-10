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
/// Live headlines shown per child; the rest are one link away.
const HEADLINES_PER_CHILD: usize = 3;
/// Pending questions shown per child; the rest are one link away.
const QUESTIONS_PER_CHILD: usize = 3;

struct Child {
    id: String,
    name: String,
    jurisdiction: Option<String>,
    open_issues: i64,
    questions: Vec<String>,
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
        })) => reporting_section(&child_uri, &parent_uri, own.as_deref(), parent.as_deref()),
        Ok(Some(Place::Parent { uri, open, closed })) => parent_section(&uri, open, closed).await,
        Ok(None) => String::new(),
        Err(error) => format!(
            "\n## Child threads\n\n_Could not read this thread's place in the tree: {error}_\n"
        ),
    }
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
        });
    }
    drop(rows);
    if open.is_empty() && closed == 0 {
        return Ok(None);
    }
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

/// What a child thread is told about reporting, in place of the
/// operator-directed instructions a top-level thread follows.
fn reporting_section(
    child_uri: &str,
    parent_uri: &str,
    own: Option<&str>,
    parent: Option<&str>,
) -> String {
    format!(
        "\n## Reporting to your parent\n\n\
         You are a child thread of {parent_uri} (tenet 1510): you work inside its charter and report to it, not to the operator.\n\n\
         - Your charter: {own}\n\
         - Your parent's charter: {parent}\n\
         - Your headlines (`cairn:~/db/headlines`) are read by your parent, not the operator. Write them for it.\n\
         - A question you ask (`cairn:~/questions`, or a background ask) is asked of your parent, which answers it or raises it with the operator itself.\n\
         - A claim you append to `cairn://operator`, or a tenet you append to `cairn:@/tenets`, is delivered to your parent as a message instead: nothing reaches the operator's channels and no tenet is proposed. Your parent raises it with the operator, or proposes it, under its own authority. You need not name a `via` channel, and one you name is not used. You may also simply append `{{content}}` to {parent_uri}.\n\
         - If one of your turns fails and nothing automatic restarts it, your parent is told, not the operator, and steers or closes you.\n\
         - The operator may still open {child_uri} and talk to you directly; a message they type there is theirs, as in any thread.\n\
         - You have no child threads of your own. Repository changes are issues you file, branching from the base, as for any thread.\n",
        own = own.unwrap_or("(none written)"),
        parent = parent.unwrap_or("(none written)"),
    )
}

async fn parent_section(uri: &str, open: Vec<Child>, closed: i64) -> String {
    let mut out = format!(
        "\n## Child threads\n\n\
         _Each works inside your charter and reports to you: its headlines and questions come here, not to the operator. A new question wakes you with a message; headlines never do. Answer a child's question at its address; steer a child by appending `{{content}}` to it; create one by appending `{{name, jurisdiction}}` to {uri}/threads; close one by patching it with `{{status:\"closed\"}}`._\n\n"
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
        let (lines, more) = live_headlines(&child.id, &now).await;
        for (line, reference) in lines {
            out.push_str(&format!("  - {} ({reference})\n", one_line(&line, 250)));
        }
        if more > 0 {
            out.push_str(&format!(
                "  - {more} more live headlines: {child_uri}/db/headlines\n"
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

/// A child's newest live headlines, at most [`HEADLINES_PER_CHILD`], and how
/// many more are live. A child whose store is not created yet has none.
async fn live_headlines(thread_id: &str, now: &str) -> (Vec<(String, String)>, usize) {
    let Ok(Some(store)) = cairn_core::threads::db_store::open_existing(thread_id).await else {
        return (Vec::new(), 0);
    };
    let rows = store
        .query_all(
            "SELECT line, ref FROM headlines WHERE until > ?1 ORDER BY id DESC",
            params![now.to_string()],
            |row| Ok((row.text(0)?, row.text(1)?)),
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
