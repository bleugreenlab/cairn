//! Engine materialization authority for durable content normalization.

use crate::{callback::types::McpCallbackRequest, orchestrator::Orchestrator};
use cairn_core_base::durable_content::{
    normalize_json_with, normalize_text_with, DurableImageAuthority, ReadFuture, StoreFuture,
};
use cairn_core_base::{attachments, storage::LocalDb};
use cairn_core_base::{routing, run_context};
use serde_json::Value;

const MATERIALIZATION_READ_CAP: u64 = 32 * 1024 * 1024;

struct RunAuthority<'a> {
    orch: &'a Orchestrator,
    db: std::sync::Arc<LocalDb>,
    run_id: String,
    job_id: String,
    project_id: String,
    /// Where images this run promotes are addressed from — the run's issue when
    /// it has one, so a promoted image's URI names where it came from.
    scope: attachments::AttachmentScope,
    head: tokio::sync::OnceCell<String>,
}

impl RunAuthority<'_> {
    /// The coordinate this run's cells are materialized at, resolved live from
    /// the store.
    ///
    /// Run placement resolves a slot's coordinate exactly this way, so a
    /// materialization selected here and the run that produced it agree by
    /// construction rather than by coincidence. The recorded `jobs.base_commit`
    /// row is the coordinate the branch was cut at and does not track a base
    /// advance; selecting a residency by it asks for a coordinate the run has
    /// already moved off, and the read silently finds nothing.
    ///
    /// Resolution is deferred to the first candidate because normalization runs
    /// over every message and the overwhelming majority carry no image path at
    /// all. One normalization pass resolves one coordinate.
    async fn head(&self) -> Option<&str> {
        self.head
            .get_or_try_init(|| async {
                let request = McpCallbackRequest {
                    run_id: Some(self.run_id.clone()),
                    ..Default::default()
                };
                crate::runs::branch::resolve_current_for_read(self.orch, &request)
                    .await
                    .map(|resolution| resolution.commit_id)
            })
            .await
            .map_err(|error: String| {
                log::debug!(
                    "durable image read for run {}: logical head unresolvable ({error})",
                    self.run_id
                );
            })
            .ok()
            .map(String::as_str)
    }
}

impl DurableImageAuthority for RunAuthority<'_> {
    fn read<'a>(&'a self, path: &'a str) -> ReadFuture<'a> {
        Box::pin(async move {
            let base_commit = self.head().await?;
            let repository = cairn_common::executor_protocol::RepositoryIdentity {
                project_id: self.project_id.to_string(),
                repository_id: self.project_id.to_string(),
                object_format: cairn_common::executor_protocol::GitObjectFormat::Sha1,
            };
            let candidate = self
                .orch
                .fleet
                .select_materialization_read_candidate(
                    &self.run_id,
                    &self.job_id,
                    &self.project_id,
                    &repository,
                    base_commit,
                )
                .ok()?;
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            match self
                .orch
                .fleet
                .read_resident_materialization(
                    &candidate.executor_id,
                    candidate.generation,
                    cairn_common::executor_protocol::MaterializationReadRequest {
                        fence: candidate.fence,
                        cell_id: candidate.cell_id,
                        project_id: self.project_id.to_string(),
                        repository,
                        base_commit: base_commit.to_string(),
                        materialization_generation: candidate.materialization_generation,
                        path: path.to_string(),
                        deadline_unix_ms: now.saturating_add(30_000),
                        byte_cap: MATERIALIZATION_READ_CAP,
                    },
                )
                .await
            {
                cairn_common::executor_protocol::MaterializationReadResult::Bytes { bytes } => {
                    Some(bytes)
                }
                cairn_common::executor_protocol::MaterializationReadResult::Failed { .. } => None,
            }
        })
    }

    fn store<'a>(&'a self, bytes: Vec<u8>, file_name: String) -> StoreFuture<'a> {
        Box::pin(async move {
            attachments::store_attachment_bytes(
                &self.db,
                &self.scope,
                bytes,
                &file_name,
                None,
                &attachments::AttachmentProvenance::default(),
            )
            .await
            .map(|stored| stored.uri)
            .map_err(|error| format!("Failed to make durable image content: {error}"))
        })
    }
}

async fn authority_for_request<'a>(
    orch: &'a Orchestrator,
    request: &'a McpCallbackRequest,
    project_key: &'a str,
) -> Result<Option<RunAuthority<'a>>, String> {
    let Some(run_id) = request.run_id.as_deref() else {
        return Ok(None);
    };
    let (run, db) = run_context::lookup_run_routed(&orch.db, request).await?;
    if !run.project_key.eq_ignore_ascii_case(project_key) {
        return Ok(None);
    }
    Ok(Some(RunAuthority {
        orch,
        db,
        run_id: run_id.to_string(),
        job_id: run.job_id,
        scope: attachments::AttachmentScope::new(run.project_id.clone(), project_key)
            .in_issue(run.issue_number),
        project_id: run.project_id,
        head: tokio::sync::OnceCell::new(),
    }))
}

async fn authority_for_run<'a>(
    orch: &'a Orchestrator,
    run_id: &str,
) -> Result<Option<RunAuthority<'a>>, String> {
    let db = routing::owning_db_for_run(&orch.db, run_id)
        .await
        .map_err(|error| error.to_string())?;
    let run = run_context::lookup_run_by_id(&db, run_id).await?;
    Ok(Some(RunAuthority {
        orch,
        db,
        run_id: run_id.to_string(),
        job_id: run.job_id,
        scope: attachments::AttachmentScope::new(run.project_id.clone(), run.project_key)
            .in_issue(run.issue_number),
        project_id: run.project_id,
        head: tokio::sync::OnceCell::new(),
    }))
}

pub async fn normalize_text(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project_key: &str,
    input: &str,
) -> Result<String, String> {
    let Some(authority) = authority_for_request(orch, request, project_key).await? else {
        return Ok(input.to_string());
    };
    normalize_text_with(&authority, input).await
}

pub async fn normalize_json(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project_key: &str,
    value: &mut Value,
) -> Result<(), String> {
    let Some(authority) = authority_for_request(orch, request, project_key).await? else {
        return Ok(());
    };
    normalize_json_with(&authority, value).await
}

pub(crate) async fn normalize_json_for_run(
    orch: &Orchestrator,
    run_id: &str,
    value: &mut Value,
) -> Result<(), String> {
    let Some(authority) = authority_for_run(orch, run_id).await? else {
        return Ok(());
    };
    normalize_json_with(&authority, value).await
}
