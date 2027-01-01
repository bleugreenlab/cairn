mod destination;
#[doc(hidden)]
pub mod layout;
mod live_secrets;
mod readable;
mod schema;
#[doc(hidden)]
pub mod scrub;
mod sqlite;

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use sqlite::testing as sqlite_testing;

use std::path::{Path, PathBuf};

use cairn_common::workspace_teardown::{ExportError, ExportReport, ExportSpec};

use crate::orchestrator::Orchestrator;

use self::destination::Staging;
use self::layout::{ThreadLayout, MAIN_DB};

fn export_failure(stage: &'static str, error: ExportError) -> ExportError {
    tracing::warn!(stage, outcome = %error, "workspace export failed");
    error
}

pub async fn preflight_workspace_export(
    orch: &Orchestrator,
    spec: &ExportSpec,
    teardown_roots: &[PathBuf],
) -> Result<PathBuf, ExportError> {
    validate_formats(spec).map_err(|error| export_failure("validate_formats", error))?;
    destination::preflight(orch, &spec.destination, teardown_roots)
        .await
        .map_err(|error| export_failure("destination_preflight", error))
}

pub trait ExportProgress: Sync {
    fn captured(&self, databases: u64);
}

pub struct NoExportProgress;

impl ExportProgress for NoExportProgress {
    fn captured(&self, _databases: u64) {}
}

pub async fn export_workspace_data(
    orch: &Orchestrator,
    spec: &ExportSpec,
    teardown_roots: &[PathBuf],
    progress: &dyn ExportProgress,
) -> Result<ExportReport, ExportError> {
    let canonical = preflight_workspace_export(orch, spec, teardown_roots).await?;
    if canonical != spec.destination {
        return Err(export_failure(
            "destination_recheck",
            ExportError::DestinationChanged,
        ));
    }
    let mut seed = live_secrets::collect(orch, scrub::ExportScrubSeed::default())
        .await
        .map_err(|error| export_failure("collect_live_credentials", error))?;
    let staging = Staging::new(orch, &canonical, teardown_roots)
        .await
        .map_err(|error| export_failure("prepare_staging", error))?;
    let raw = staging.intermediate().join("raw");
    create_directory(raw.clone()).await?;
    let main = sqlite::capture_main(&orch.db.local, &raw).await?;
    let mut threads = sqlite::capture_threads(&main, orch.config_dir_path()).await?;
    threads.sort_by(|a, b| (&a.project_key, &a.thread_id).cmp(&(&b.project_key, &b.thread_id)));
    progress.captured(threads.len() as u64 + 1);

    sqlite::collect_sensitive(&main, &mut seed)
        .await
        .map_err(|error| export_failure("collect_workspace_sensitive_values", error))?;
    for thread in &threads {
        sqlite::collect_sensitive(&thread.db, &mut seed)
            .await
            .map_err(|error| export_failure("collect_thread_sensitive_values", error))?;
    }
    let scrub = seed
        .finish()
        .map_err(|error| export_failure("prepare_scrub", error))?;

    let projected = if spec.sqlite {
        staging.output().to_path_buf()
    } else {
        staging.intermediate().join("projected")
    };
    let mut layout = ThreadLayout::default();
    let thread_stores = threads.len() as u64;
    let mut workspace_rows = 0;
    let mut thread_rows = 0;
    let mut files = Vec::with_capacity(threads.len() + 1);
    for (relative, source) in
        std::iter::once((PathBuf::from(MAIN_DB), main)).chain(threads.into_iter().map(|thread| {
            let project = thread.project_key.as_deref();
            let thread_id = scrub
                .is_unchanged(&thread.thread_id)
                .then_some(thread.thread_id.as_str());
            let relative = if project.is_none_or(|key| scrub.is_unchanged(key)) {
                layout.allocate(project, thread_id)
            } else {
                layout.allocate(None, None)
            };
            (relative, thread.db)
        }))
    {
        let file = projected.join(&relative);
        let directory = file
            .parent()
            .ok_or_else(|| export_failure("projection_path", ExportError::Write))?;
        create_directory(directory.to_path_buf()).await?;
        let rows = sqlite::project(&source, &file, &scrub)
            .await
            .map_err(|error| export_failure("sqlite_projection", error))?;
        if relative == Path::new(MAIN_DB) {
            workspace_rows = rows;
        } else {
            thread_rows += rows;
        }
        files.push((relative, file));
    }

    let render_orch = orch.clone();
    let render_spec = spec.clone();
    let (staging, mut report) = tokio::task::spawn_blocking(move || {
        let mut output = |path: &Path, bytes: &[u8]| staging.write_artifact(path, bytes);
        let mut records = readable::render(&render_orch, &render_spec, &files, &scrub, &mut output)
            .map_err(|error| export_failure("render_readable", error))?;
        records.record_sqlite_projection(workspace_rows, thread_rows, thread_stores);
        let sqlite_paths = if render_spec.sqlite {
            files.into_iter().map(|(relative, _)| relative).collect()
        } else {
            Vec::new()
        };
        let report = readable::manifest(&render_spec, sqlite_paths, records, &scrub, &mut output)
            .map_err(|error| export_failure("write_manifest", error))?;
        Ok::<_, ExportError>((staging, report))
    })
    .await
    .map_err(|_| export_failure("render_worker", ExportError::Write))??;
    report.canonical_folder = staging
        .publish(orch, teardown_roots)
        .await
        .map_err(|error| export_failure("publish_artifacts", error))?;
    Ok(report)
}

pub async fn collect_teardown_scrub(
    orch: &Orchestrator,
    exporting: bool,
) -> Result<scrub::ExportScrub, ExportError> {
    let seed = if exporting {
        scrub::ExportScrubSeed::default()
    } else {
        scrub::ExportScrubSeed::lenient()
    };
    live_secrets::collect(orch, seed).await?.finish()
}

async fn create_directory(path: PathBuf) -> Result<(), ExportError> {
    tokio::task::spawn_blocking(move || std::fs::create_dir_all(path))
        .await
        .map_err(|_| export_failure("create_directory_worker", ExportError::Write))?
        .map_err(|error| {
            tracing::warn!(stage = "create_directory", kind = ?error.kind(), "workspace export failed");
            ExportError::Write
        })
}

fn validate_formats(spec: &ExportSpec) -> Result<(), ExportError> {
    if spec.sqlite || spec.json_markdown {
        Ok(())
    } else {
        Err(ExportError::NoFormats)
    }
}
