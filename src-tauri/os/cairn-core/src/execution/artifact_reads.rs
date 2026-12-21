use cairn_db::turso::params;

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

pub async fn record_read(
    orch: &Orchestrator,
    run_id: &str,
    job_id: &str,
    output_name: Option<&str>,
    version: i64,
) -> Result<(), String> {
    let reader =
        cairn_core_base::run_context::authenticated_agent_for_run(&orch.db, run_id).await?;
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    record_read_for_job(&db, &reader.job_id, job_id, output_name, version).await
}

pub(crate) async fn record_read_for_job(
    db: &LocalDb,
    reader_job_id: &str,
    job_id: &str,
    output_name: Option<&str>,
    version: i64,
) -> Result<(), String> {
    let (reader, job, chain) = (
        reader_job_id.to_string(),
        job_id.to_string(),
        output_name.map(str::to_string),
    );
    db.write(move |conn| {
        let (reader, job, chain) = (reader.clone(), job.clone(), chain.clone());
        Box::pin(
            async move { record_read_conn(conn, &reader, &job, chain.as_deref(), version).await },
        )
    })
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn record_read_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    reader_job_id: &str,
    job_id: &str,
    output_name: Option<&str>,
    version: i64,
) -> cairn_core_base::storage::DbResult<()> {
    conn.execute(
        "INSERT INTO artifact_reads (reader_job_id, job_id, output_name, version, read_at)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT (job_id, output_name, reader_job_id)
         DO UPDATE SET version = excluded.version, read_at = excluded.read_at",
        params![
            reader_job_id,
            job_id,
            output_name.unwrap_or(""),
            version,
            chrono::Utc::now().timestamp()
        ],
    )
    .await?;
    Ok(())
}

pub(crate) async fn last_read(
    db: &LocalDb,
    reader_job_id: &str,
    job_id: &str,
    output_name: Option<&str>,
) -> Result<Option<i64>, String> {
    let (reader, job, chain) = (
        reader_job_id.to_string(),
        job_id.to_string(),
        output_name.unwrap_or("").to_string(),
    );
    db.read(move |conn| {
        let (reader, job, chain) = (reader.clone(), job.clone(), chain.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT version FROM artifact_reads
                      WHERE reader_job_id = ?1 AND job_id = ?2 AND output_name = ?3",
                    params![reader.as_str(), job.as_str(), chain.as_str()],
                )
                .await?;
            match rows.next().await? {
                Some(row) => Ok(Some(row.i64(0)?)),
                None => Ok(None),
            }
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub fn version_diff(from_version: i64, from: &str, to_version: i64, to: &str) -> String {
    let with_newline = |text: &str| {
        if text.ends_with('\n') {
            text.to_string()
        } else {
            format!("{text}\n")
        }
    };
    let (from, to) = (with_newline(from), with_newline(to));
    diffy::DiffOptions::new()
        .set_original_filename(format!("v{from_version}"))
        .set_modified_filename(format!("v{to_version}"))
        .create_patch(&from, &to)
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_diff_is_headed_by_the_two_versions() {
        let diff = version_diff(1, "# Plan\n\nstep one", 2, "# Plan\n\nstep two");
        assert!(diff.starts_with("--- v1\n+++ v2\n@@"), "{diff}");
        assert!(diff.contains("-step one\n+step two\n"), "{diff}");
    }
}
