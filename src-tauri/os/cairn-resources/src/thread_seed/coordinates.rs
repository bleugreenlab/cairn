use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;

use crate::transcript::DigestCoordinate;

pub(super) async fn current_session_id(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> Option<String> {
    let mut rows = conn
        .query(
            "SELECT current_session_id FROM jobs WHERE id = ?1 LIMIT 1",
            params![job_id],
        )
        .await
        .ok()?;
    rows.next().await.ok()??.opt_text(0).ok()?
}

pub(super) async fn job_thread_id(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> Option<String> {
    let mut rows = conn
        .query("SELECT thread_id FROM jobs WHERE id = ?1", params![job_id])
        .await
        .ok()?;
    rows.next().await.ok()??.get::<String>(0).ok()
}

pub(super) struct NodeCoordinates {
    pub(super) base_uri: String,
    pub(super) project_key: String,
    thread_name: Option<String>,
    pub(super) thread_home: Option<cairn_uri::ThreadHome>,
    pub(super) number: i32,
    exec_seq: i32,
    pub(super) label: String,
    pub(super) status: String,
}

impl NodeCoordinates {
    pub(super) fn digest_coordinate(&self) -> DigestCoordinate<'_> {
        match self.thread_name.as_deref() {
            Some(name) => DigestCoordinate::Thread { name },
            None => DigestCoordinate::Issue {
                number: self.number,
                exec_seq: self.exec_seq,
            },
        }
    }
}

pub(super) async fn job_turn_numbers(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> std::collections::HashMap<String, i32> {
    cairn_db::storage::address_lookup::job_turn_number_map(conn, job_id)
        .await
        .unwrap_or_default()
}

pub(super) async fn node_coordinates(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> Option<NodeCoordinates> {
    let base_uri = cairn_core_base::jobs::queries::home_uri_for_job_conn(conn, job_id)
        .await
        .ok()
        .flatten()?;
    let mut rows = conn
        .query(
            "SELECT p.key, i.number, COALESCE(e.seq, 1),
                    COALESCE(j.node_name, j.uri_segment), j.status, t.name,
                    (SELECT tp.name FROM threads tp WHERE tp.id = t.parent_thread_id)
             FROM jobs j
             LEFT JOIN issues i ON i.id = j.issue_id
             LEFT JOIN jobs parent ON j.parent_job_id = parent.id
             LEFT JOIN threads t ON t.id = COALESCE(j.thread_id, parent.thread_id)
             JOIN projects p ON p.id = COALESCE(i.project_id, j.project_id)
             LEFT JOIN executions e ON e.id = j.execution_id
             WHERE j.id = ?1 LIMIT 1",
            params![job_id],
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    let thread_home = match row.opt_text(5).ok()? {
        Some(name) => Some(cairn_db::lineage::thread_home(name, row.opt_text(6).ok()?)),
        None => None,
    };
    Some(NodeCoordinates {
        base_uri,
        project_key: row.text(0).ok()?,
        thread_name: thread_home.as_ref().map(|home| home.path()),
        thread_home,
        number: row.opt_i64(1).ok()?.unwrap_or_default() as i32,
        exec_seq: row.opt_i64(2).ok()?.unwrap_or_default() as i32,
        label: row
            .opt_text(3)
            .ok()?
            .unwrap_or_else(|| "thread".to_string()),
        status: row.text(4).ok()?,
    })
}
