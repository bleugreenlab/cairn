use cairn_core_base::storage::{DbResult, RowExt};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;
use cairn_uri::ThreadHome;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Handler {
    pub thread_id: String,
    pub home: ThreadHome,
}

impl Handler {
    pub fn uri(&self, project_key: &str) -> String {
        cairn_uri::build_thread_uri(project_key, &self.home)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Routed {
    To(Handler),
    Refused(String),
}

fn is_profile_link(token: &str) -> bool {
    token.contains("linear.app/") && token.contains("/profiles/")
}

// WHY: only mentions that open the message can redirect it. Further in, `@name/package` is far
// more often a dependency or a person than an instruction to Cairn.
fn leading_mentions(text: &str) -> impl Iterator<Item = &str> {
    text.split_whitespace()
        .take_while(|token| token.starts_with('@') || is_profile_link(token))
        .filter(|token| !is_profile_link(token))
        .map(|token| token.trim_start_matches('@').trim_end_matches([':', ',']))
        .filter(|token| !token.is_empty())
}

fn home_of(segments: &[&str]) -> Option<ThreadHome> {
    match segments {
        [name] => Some(ThreadHome::top(*name)),
        [parent, child] => Some(ThreadHome::nested(*parent, *child)),
        _ => None,
    }
}

async fn is_open(conn: &TrackedConnection, thread_id: &str) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT status FROM threads WHERE id = ?1",
            params![thread_id],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => row.text(0)? == "active",
        None => false,
    })
}

pub async fn open_thread_conn(
    conn: &TrackedConnection,
    project_id: &str,
    thread_id: &str,
) -> DbResult<Option<Handler>> {
    let mut rows = conn
        .query(
            "SELECT project_id FROM threads WHERE id = ?1",
            params![thread_id],
        )
        .await?;
    let owned = match rows.next().await? {
        Some(row) => row.text(0)? == project_id,
        None => false,
    };
    drop(rows);
    if !owned || !is_open(conn, thread_id).await? {
        return Ok(None);
    }
    Ok(cairn_db::lineage::home_for_thread_conn(conn, thread_id)
        .await?
        .map(|(_, home)| Handler {
            thread_id: thread_id.to_string(),
            home,
        }))
}

async fn named(
    conn: &TrackedConnection,
    project_id: &str,
    home: &ThreadHome,
) -> DbResult<Option<Handler>> {
    Ok(
        cairn_db::lineage::resolve_thread_home_in_project_conn(conn, project_id, home)
            .await?
            .map(|thread| Handler {
                thread_id: thread.thread_id,
                home: thread.canonical_home,
            }),
    )
}

async fn is_project(conn: &TrackedConnection, key: &str) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM projects WHERE key = ?1",
            params![cairn_uri::canonical_project(key)],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

async fn addressed(
    conn: &TrackedConnection,
    project_id: &str,
    project_key: &str,
    text: &str,
) -> DbResult<Option<Routed>> {
    for mention in leading_mentions(text) {
        let segments: Vec<&str> = mention.split('/').collect();
        let found = if segments.len() == 1 {
            // WHY: a bare name that is no thread is a person or the app itself, so it is passed
            // over instead of refused.
            match home_of(&segments) {
                Some(home) => named(conn, project_id, &home).await?,
                None => None,
            }
        } else if segments[0].eq_ignore_ascii_case(project_key) {
            let rest = match &segments[1..] {
                ["t", rest @ ..] => rest,
                rest => rest,
            };
            let thread = match home_of(rest) {
                Some(home) => named(conn, project_id, &home).await?,
                None => None,
            };
            if thread.is_none() {
                return Ok(Some(Routed::Refused(format!(
                    "There is no Cairn thread `@{mention}` in this project."
                ))));
            }
            thread
        } else if is_project(conn, segments[0]).await? {
            return Ok(Some(Routed::Refused(format!(
                "This Linear workspace is connected to the Cairn project `{project_key}`, so it cannot reach `@{mention}`."
            ))));
        } else {
            None
        };
        if let Some(handler) = found {
            return Ok(Some(if is_open(conn, &handler.thread_id).await? {
                Routed::To(handler)
            } else {
                Routed::Refused(format!("The Cairn thread `@{mention}` is closed."))
            }));
        }
    }
    Ok(None)
}

pub async fn resolve_conn(
    conn: &TrackedConnection,
    project_id: &str,
    project_key: &str,
    configured: Option<&str>,
    text: &str,
) -> DbResult<Routed> {
    if let Some(routed) = addressed(conn, project_id, project_key, text).await? {
        return Ok(routed);
    }
    if let Some(thread_id) = configured {
        if let Some(handler) = open_thread_conn(conn, project_id, thread_id).await? {
            return Ok(Routed::To(handler));
        }
    }
    default_conn(conn, project_id).await.map(|root| match root {
        Some(handler) => Routed::To(handler),
        None => Routed::Refused(
            "No open Cairn thread handles Linear for this project, so nobody has picked this up."
                .into(),
        ),
    })
}

pub async fn default_conn(conn: &TrackedConnection, project_id: &str) -> DbResult<Option<Handler>> {
    let root = ThreadHome::top(cairn_uri::thread_name::ROOT_THREAD_NAME);
    match named(conn, project_id, &root).await? {
        Some(handler) if is_open(conn, &handler.thread_id).await? => Ok(Some(handler)),
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mentions(text: &str) -> Vec<&str> {
        leading_mentions(text).collect()
    }

    #[test]
    fn only_mentions_that_open_the_message_count() {
        assert_eq!(
            mentions("@Cairn @cairn/t/channels: fix it"),
            ["Cairn", "cairn/t/channels"]
        );
        assert_eq!(
            mentions("https://linear.app/acme/profiles/cairn @harness, look"),
            ["harness"]
        );
        assert!(mentions("please bump @cairn/sdk").is_empty());
        assert!(mentions("").is_empty());
    }
}
