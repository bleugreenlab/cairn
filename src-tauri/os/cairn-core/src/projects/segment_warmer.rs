use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{LazyLock, Mutex, TryLockError};
use std::time::{Duration, Instant};

use cairn_codec::objects::{ObjectReadError, ObjectReadLimits, ObjectStore};
use cairn_core_base::git::object_read::{visible_entries, ContentEntry};
use cairn_core_base::storage::run_db_blocking;
use cairn_domain::decision::SegmentSource;
use cairn_models::decide::segments::{warm_segments, SegmentIds, SegmentTarget};
use cairn_models::interface::complete::{Complete, CompletionError};
use cairn_models::interface::{CatalogOffer, ModelScope, Models};
use cairn_models::types::catalog::{ModelAvailability, VerbKind, INFERENCE_BACKEND_KEY};

use crate::backends::inference::{packer_endpoints, segments_endpoint};
use crate::config::project_settings::untrusted_checkout;
use crate::orchestrator::{inference_route, Orchestrator};
use cairn_core_base::project_source_context::ProjectSourceContext;

#[doc(hidden)]
pub const FRAME: &str = "inkling-file-v1";
#[doc(hidden)]
pub const PREFERRED_CODEC: &str = "rht_lm_k3v2";
#[doc(hidden)]
pub const DEADLINE: Duration = Duration::from_secs(20);
// WHY: a packer builds about 3.3 KiB/s and one request may use three quarters of the time left,
// so 48 KiB is what a single packer can finish inside DEADLINE.
#[doc(hidden)]
pub const MAX_FILE_BYTES: usize = 48 * 1024;
#[doc(hidden)]
pub const MAX_WAVE_BYTES: usize = 48 * 1024;
const MAX_IGNORE_BYTES: usize = 512 * 1024;
const EXPIRED: &str = "the wave deadline passed before packing";
#[doc(hidden)]
pub const MAX_FILES: usize = 16;
#[doc(hidden)]
pub const MAX_CANDIDATES: usize = 32;
const MAX_DEPTH: usize = 32;
const MAX_WAVES: usize = 2;

static WAVES: LazyLock<Admission> = LazyLock::new(Admission::default);

#[derive(Default)]
#[doc(hidden)]
pub struct Admission(Mutex<BTreeSet<String>>);

#[doc(hidden)]
pub struct Wave<'a> {
    admission: &'a Admission,
    project: String,
}

impl Admission {
    pub fn try_enter(&self, project: &str) -> Option<Wave<'_>> {
        let mut active = match self.0.try_lock() {
            Ok(active) => active,
            Err(TryLockError::WouldBlock | TryLockError::Poisoned(_)) => return None,
        };
        if active.len() >= MAX_WAVES || !active.insert(project.to_string()) {
            return None;
        }
        Some(Wave {
            admission: self,
            project: project.to_string(),
        })
    }
}

impl Drop for Wave<'_> {
    fn drop(&mut self) {
        self.admission.0.lock().unwrap().remove(&self.project);
    }
}

pub(crate) fn start(
    orch: &Orchestrator,
    project: &str,
    repository: &Path,
    old: Option<&str>,
    tip: &str,
) {
    if old == Some(tip) {
        return;
    }
    let Some(wave) = WAVES.try_enter(project) else {
        return;
    };
    let deadline = Instant::now() + DEADLINE;
    let (orch, repository, old, tip) = (
        orch.clone(),
        repository.to_path_buf(),
        old.map(str::to_owned),
        tip.to_owned(),
    );
    cairn_common::task::spawn(async move {
        let mut worker = tokio::task::spawn_blocking(move || {
            if Instant::now() < deadline {
                if let Err(error) = warm(
                    &orch,
                    &wave.project,
                    &repository,
                    old.as_deref(),
                    &tip,
                    deadline,
                ) {
                    log::debug!("segment warmer for {}: {error}", wave.project);
                }
            }
            drop(wave);
        });
        match tokio::time::timeout_at(deadline.into(), &mut worker).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => log::debug!("segment warmer worker: {error}"),
            // WHY: abort only cancels a worker that has not started. A running one reports the
            // deadline itself, so logging here would report it twice.
            Err(_) => worker.abort(),
        }
    });
}

#[doc(hidden)]
pub fn candidates(
    offers: impl IntoIterator<Item = CatalogOffer>,
) -> Vec<(String, Option<&'static str>)> {
    let mut candidates = Vec::new();
    for offer in offers {
        if offer.provider != INFERENCE_BACKEND_KEY
            || !matches!(
                offer.availability_for(VerbKind::Complete),
                Some(ModelAvailability::Loaded { .. })
            )
        {
            continue;
        }
        let Some(selected) = offer.selected(VerbKind::Complete) else {
            continue;
        };
        let Some(caps) = selected.completion_segments() else {
            continue;
        };
        if caps.segment_frames.iter().any(|frame| frame == FRAME) {
            let codec = caps
                .segment_codecs
                .iter()
                .any(|codec| codec == PREFERRED_CODEC)
                .then_some(PREFERRED_CODEC);
            candidates.push((selected.model, codec));
        }
    }
    candidates.sort_unstable_by(|a, b| (a.1.is_none(), a).cmp(&(b.1.is_none(), b)));
    candidates
}

fn warm(
    orch: &Orchestrator,
    project: &str,
    repository: &Path,
    old: Option<&str>,
    tip: &str,
    deadline: Instant,
) -> Result<(), String> {
    let catalog = orch.catalog(&ModelScope {
        project_id: Some(project.to_string()),
    })?;
    let mut target = None;
    for (model, codec) in candidates(catalog.models().into_iter().flat_map(|entry| entry.offers)) {
        if Instant::now() >= deadline {
            return Err(EXPIRED.into());
        }
        match run_db_blocking(|| {
            inference_route::resident_completion_route(orch, &model, codec, FRAME)
        }) {
            Ok(Some(route)) => {
                target = Some((route, codec));
                break;
            }
            Ok(None) => {}
            Err(error) => log::debug!("segment warmer route for {project}: {error}"),
        }
    }
    let Some((route, codec)) = target else {
        return Ok(());
    };
    let db = run_db_blocking(|| async {
        cairn_core_base::routing::owning_db_for_project(&orch.db, project)
            .await
            .map_err(|error| error.to_string())
    })?;
    let config = ProjectSourceContext::load_blocking(&db, project)?;
    if untrusted_checkout(&config.source()).is_some() {
        return Ok(());
    }
    if Instant::now() >= deadline {
        return Err(EXPIRED.into());
    }
    let readable = crate::projects::impact::readable(orch, &config.checkout);
    let repository_readable = (repository != config.checkout)
        .then(|| crate::projects::impact::readable(orch, repository));
    let mut sources = Vec::new();
    let result = visit_sources(
        repository,
        old,
        tip,
        deadline,
        |path| readable(path) && repository_readable.as_ref().is_none_or(|read| read(path)),
        |source| sources.push(source),
    );
    if sources.is_empty() {
        return result;
    }
    if let Err(error) = orch.segment_ids.restore(&route.served_name) {
        log::debug!("segment warmer cache restore for {project}: {error}");
    }
    pack_sources(
        orch.models_runtime().complete.as_ref(),
        &route,
        codec,
        &orch.segment_ids,
        project,
        &sources,
        deadline,
    );
    if Instant::now() < deadline {
        if let Err(error) = orch.segment_ids.persist(&route.served_name) {
            log::debug!("segment warmer cache persist for {project}: {error}");
        }
    }
    result
}

fn pack_sources(
    complete: &dyn Complete,
    route: &inference_route::Route,
    codec: Option<&str>,
    ids: &SegmentIds,
    project: &str,
    sources: &[SegmentSource],
    deadline: Instant,
) {
    let endpoint = segments_endpoint(route);
    let packers = packer_endpoints(route);
    let target = SegmentTarget {
        endpoint: &endpoint,
        packers: &packers,
        model: &route.served_name,
        codec,
        frame: Some(FRAME),
    };
    let timeout = || {
        deadline
            .checked_duration_since(Instant::now())
            .ok_or(CompletionError::Timeout)
    };
    warm_segments(complete, target, sources, ids, &timeout, &|error| {
        let reason = match error {
            CompletionError::Timeout => "request timed out",
            CompletionError::SegmentsMissing { .. } => "server evicted a segment",
            CompletionError::Withdrawn(_) => "deployment withdrew",
            CompletionError::Unreachable(_) => "deployment could not be reached",
            CompletionError::InvalidResponse(_) => "server returned an invalid response",
            _ => "segment packing failed",
        };
        log::debug!("segment warmer for {project}: {reason}");
    });
}

fn regular(mode: u16) -> bool {
    matches!(mode, 0o100644 | 0o100755)
}

fn canonical(path: &str) -> bool {
    !path.contains(['\\', ':'])
        && path
            .split('/')
            .all(|part| !part.is_empty() && !part.starts_with('.'))
}

fn source_path(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path);
    matches!(name, "Makefile" | "Justfile" | "CMakeLists.txt")
        || cairn_domain::detect_language(name).is_some_and(|lang| lang != "dotenv")
}

#[doc(hidden)]
pub fn visit_sources(
    repo: &Path,
    old: Option<&str>,
    tip: &str,
    deadline: Instant,
    readable: impl Fn(&str) -> bool,
    mut pack: impl FnMut(SegmentSource),
) -> Result<(), String> {
    let store = ObjectStore::new(repo, None)?;
    let limits = ObjectReadLimits {
        deadline,
        max_path_depth: Some(MAX_DEPTH),
        max_blob_bytes: Some(MAX_FILE_BYTES),
        ..ObjectReadLimits::default()
    };
    let ignore_limits = ObjectReadLimits {
        max_blob_bytes: Some(MAX_IGNORE_BYTES),
        ..limits.clone()
    };
    let parent;
    let old = match old {
        Some(old) => old,
        None => {
            parent = store.commit_parents(tip)?;
            let Some(first) = parent.first() else {
                return Ok(());
            };
            first
        }
    };
    let changed = store
        .name_status(old, tip, &limits)
        .map_err(|error| error.to_string())?;
    let mut entries = changed
        .into_iter()
        .filter_map(|entry| {
            let mode = entry.new_mode.filter(|mode| regular(*mode))?;
            if entry.new_oid == entry.old_oid
                || !canonical(&entry.path)
                || !source_path(&entry.path)
                || !readable(&entry.path)
            {
                return None;
            }
            Some(ContentEntry {
                path: entry.path,
                oid: entry.new_oid?,
                mode,
            })
        })
        .take(MAX_CANDIDATES)
        .collect::<Vec<_>>();
    let mut directories = BTreeSet::new();
    let mut ignore_blobs = BTreeMap::new();
    for entry in &entries {
        for directory in Path::new(&entry.path).ancestors().skip(1) {
            let directory = directory.to_str().ok_or("invalid ignore directory")?;
            if directories.insert(directory) {
                if directories.len() > MAX_CANDIDATES * 4 {
                    return Err("too many ignore directories".into());
                }
                let entries = store
                    .entries_at_commit(tip, directory, &limits)
                    .map_err(|error| error.to_string())?;
                if let Some(ignore) = entries
                    .into_iter()
                    .find(|entry| entry.name == ".gitignore" && regular(entry.mode))
                {
                    let path = if directory.is_empty() {
                        ".gitignore".into()
                    } else {
                        format!("{directory}/.gitignore")
                    };
                    if !readable(&path) {
                        return Ok(());
                    }
                    ignore_blobs.insert(path, ignore.oid);
                }
            }
        }
    }
    entries.extend(ignore_blobs.into_iter().map(|(path, oid)| ContentEntry {
        path,
        oid,
        mode: 0o100644,
    }));
    let visible = visible_entries(entries, "", |oid| {
        store.blob(oid, &ignore_limits).map(Into::into)
    })
    .map_err(|error| error.to_string())?;
    let mut sources = Vec::new();
    for entry in visible {
        if Instant::now() >= deadline {
            break;
        }
        if !canonical(&entry.path) {
            continue;
        }
        let bytes = match store.blob(&entry.oid, &limits) {
            Ok(bytes) => bytes,
            Err(ObjectReadError::BlobLimitExceeded { .. }) => continue,
            Err(error) => return Err(error.to_string()),
        };
        if bytes.is_empty()
            || bytes
                .iter()
                .any(|byte| byte.is_ascii_control() && !matches!(byte, b'\n' | b'\r' | b'\t' | 12))
        {
            continue;
        }
        if let Ok(content) = String::from_utf8(bytes) {
            sources.push(SegmentSource {
                path: entry.path,
                content,
            });
        }
    }
    sources.sort_unstable_by(|a, b| {
        (a.content.len(), a.path.as_str()).cmp(&(b.content.len(), b.path.as_str()))
    });
    let mut wave_bytes = 0;
    for source in sources.into_iter().take(MAX_FILES) {
        wave_bytes += source.content.len();
        if wave_bytes > MAX_WAVE_BYTES {
            break;
        }
        pack(source);
    }
    Ok(())
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub fn warm(
        orch: &Orchestrator,
        project: &str,
        repository: &Path,
        old: Option<&str>,
        tip: &str,
        deadline: Instant,
    ) -> Result<(), String> {
        super::warm(orch, project, repository, old, tip, deadline)
    }

    pub fn pack_sources(
        complete: &dyn Complete,
        route: &inference_route::Route,
        codec: Option<&str>,
        ids: &SegmentIds,
        project: &str,
        sources: &[SegmentSource],
        deadline: Instant,
    ) {
        super::pack_sources(complete, route, codec, ids, project, sources, deadline);
    }
}
