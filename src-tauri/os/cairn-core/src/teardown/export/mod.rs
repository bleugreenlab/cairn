mod destination;
mod layout;
mod live_secrets;
mod readable;
mod schema;
pub(crate) mod scrub;
mod sqlite;
#[cfg(all(test, unix))]
mod tests;

use std::path::{Path, PathBuf};

use cairn_common::workspace_teardown::{ExportError, ExportReport, ExportSpec};

use crate::orchestrator::Orchestrator;

use self::destination::Staging;
use self::layout::{ThreadLayout, MAIN_DB};

pub async fn preflight_workspace_export(
    orch: &Orchestrator,
    spec: &ExportSpec,
    teardown_roots: &[PathBuf],
) -> Result<PathBuf, ExportError> {
    validate_formats(spec)?;
    destination::preflight(orch, &spec.destination, teardown_roots).await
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
        return Err(ExportError::DestinationChanged);
    }
    let mut seed = live_secrets::collect(orch, scrub::ExportScrubSeed::default()).await?;
    let staging = Staging::new(orch, &canonical, teardown_roots).await?;
    let raw = staging.intermediate().join("raw");
    create_directory(raw.clone()).await?;
    let main = sqlite::capture_main(&orch.db.local, &raw).await?;
    sqlite::collect_stored_jwts(&main, &mut seed).await?;
    let mut threads = sqlite::capture_threads(&main, orch.config_dir_path()).await?;
    threads.sort_by(|a, b| (&a.project_key, &a.thread_id).cmp(&(&b.project_key, &b.thread_id)));
    progress.captured(threads.len() as u64 + 1);

    sqlite::collect_sensitive(&main, &mut seed).await?;
    for thread in &threads {
        sqlite::collect_sensitive(&thread.db, &mut seed).await?;
    }
    let scrub = seed.finish()?;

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
        create_directory(file.parent().ok_or(ExportError::Write)?.to_path_buf()).await?;
        let rows = sqlite::project(&source, &file, &scrub).await?;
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
        let mut records =
            readable::render(&render_orch, &render_spec, &files, &scrub, &mut output)?;
        records.record_sqlite_projection(workspace_rows, thread_rows, thread_stores);
        let sqlite_paths = if render_spec.sqlite {
            files.into_iter().map(|(relative, _)| relative).collect()
        } else {
            Vec::new()
        };
        let report = readable::manifest(&render_spec, sqlite_paths, records, &scrub, &mut output)?;
        Ok::<_, ExportError>((staging, report))
    })
    .await
    .map_err(|_| ExportError::Write)??;
    report.canonical_folder = staging.publish(orch, teardown_roots).await?;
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
        .map_err(|_| ExportError::Write)?
        .map_err(|_| ExportError::Write)
}

fn validate_formats(spec: &ExportSpec) -> Result<(), ExportError> {
    if spec.sqlite || spec.json_markdown {
        Ok(())
    } else {
        Err(ExportError::NoFormats)
    }
}
