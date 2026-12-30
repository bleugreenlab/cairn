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

const FRAME: &str = "inkling-file-v1";
const PREFERRED_CODEC: &str = "rht_lm_k3v2";
const DEADLINE: Duration = Duration::from_secs(20);
// WHY: a packer builds about 3.3 KiB/s and one request may use three quarters of the time left,
// so 48 KiB is what a single packer can finish inside DEADLINE.
const MAX_FILE_BYTES: usize = 48 * 1024;
const MAX_WAVE_BYTES: usize = 48 * 1024;
const MAX_IGNORE_BYTES: usize = 512 * 1024;
const EXPIRED: &str = "the wave deadline passed before packing";
const MAX_FILES: usize = 16;
const MAX_CANDIDATES: usize = 32;
const MAX_DEPTH: usize = 32;
const MAX_WAVES: usize = 2;

static WAVES: LazyLock<Admission> = LazyLock::new(Admission::default);

#[derive(Default)]
struct Admission(Mutex<BTreeSet<String>>);

struct Wave<'a> {
    admission: &'a Admission,
    project: String,
}

impl Admission {
    fn try_enter(&self, project: &str) -> Option<Wave<'_>> {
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

fn candidates(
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

fn visit_sources(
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

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_codec::testutil::{commit_all, git, init_repo, write_file};
    use cairn_models::interface::complete::{CompletionCall, CompletionReply, CompletionWire};
    use cairn_models::types::catalog::{SegmentCapabilities, ServedVerb, Verb, Wire};
    use cairn_models::wire::decisions::http::DecisionsEndpoint;
    use serde_json::{json, Value};

    fn offer(
        model: &str,
        availability: ModelAvailability,
        frame: &str,
        codecs: &[&str],
    ) -> CatalogOffer {
        CatalogOffer {
            availability: None,
            availability_by_verb: [(VerbKind::Complete, availability)].into(),
            provider: INFERENCE_BACKEND_KEY.into(),
            model: model.into(),
            slug: None,
            context_window: None,
            modalities: None,
            pricing: None,
            serves: vec![ServedVerb {
                verb: Verb::Complete(SegmentCapabilities {
                    supports_segments: true,
                    segment_codecs: codecs.iter().map(|codec| (*codec).into()).collect(),
                    segment_frames: vec![frame.into()],
                }),
                wire: Wire::OpenAiChatCompletions,
            }],
            serving_account_ids: Vec::new(),
            canonical: None,
            identity_note: None,
        }
    }

    #[test]
    fn only_resident_completion_offers_with_the_frame_are_eligible() {
        let loaded = ModelAvailability::Loaded {
            pool: "pool".into(),
        };
        let cold = offer(
            "cold",
            ModelAvailability::Loadable {
                pool: "pool".into(),
                expected_load_ms: None,
            },
            FRAME,
            &[PREFERRED_CODEC],
        );
        let wrong_frame = offer("wrong", loaded.clone(), "other", &[PREFERRED_CODEC]);
        assert!(candidates([cold.clone(), wrong_frame.clone()]).is_empty());
        assert_eq!(
            candidates([
                offer("a", loaded.clone(), FRAME, &["fallback"]),
                cold,
                wrong_frame,
                offer("z", loaded.clone(), FRAME, &["fallback", PREFERRED_CODEC]),
                offer("default", loaded, FRAME, &[]),
            ]),
            [
                ("z".into(), Some(PREFERRED_CODEC)),
                ("a".into(), None),
                ("default".into(), None)
            ]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn no_resident_offer_exits_before_resolving_the_project_or_commit() {
        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        tokio::task::spawn_blocking(move || {
            warm(
                &orch,
                "nonexistent-project",
                Path::new("nonexistent-repository"),
                None,
                "not-a-commit",
                Instant::now() + DEADLINE,
            )
            .unwrap();
            assert!(orch.segment_ids.is_empty());
        })
        .await
        .unwrap();
    }

    #[test]
    fn wave_admission_never_queues_and_is_released_on_drop() {
        let admission = Admission::default();
        let a = admission.try_enter("a").unwrap();
        assert!(admission.try_enter("a").is_none());
        let b = admission.try_enter("b").unwrap();
        assert!(admission.try_enter("c").is_none());
        drop(a);
        assert!(admission.try_enter("c").is_some());
        drop(b);
        assert!(admission.try_enter("b").is_some());
    }

    #[test]
    fn sealed_delta_reads_raw_committed_text_and_skips_ineligible_files() {
        let repo = tempfile::tempdir().unwrap();
        let path = repo.path();
        init_repo(path);
        write_file(path, ".gitignore", b"ignored.rs\n");
        write_file(path, "src/.gitignore", b"nested.rs\n");
        write_file(path, "old.rs", b"old\n");
        write_file(path, "removed.rs", b"removed\n");
        let base = commit_all(path, "base");
        write_file(path, "old.rs", b"prior commit\n");
        commit_all(path, "prior");
        std::fs::remove_file(path.join("removed.rs")).unwrap();
        let raw = "  héllo\r\n\t";
        for (name, bytes) in [
            ("src/a.rs", raw.as_bytes()),
            ("src/fenced.rs", b"fenced"),
            ("src/nested.rs", b"ignored"),
            (".hidden/a.rs", b"hidden"),
            ("ignored.rs", b"ignored"),
            ("bin.rs", b"bin\0ary"),
            ("invalid.rs", b"\xff"),
            ("empty.rs", b""),
            ("identity.pem", b"non-source text"),
            ("local.env", b"dotenv"),
        ] {
            write_file(path, name, bytes);
        }
        write_file(path, "large.rs", &vec![b'x'; MAX_FILE_BYTES + 1]);
        git(path, &["add", "-f", "src/nested.rs", "ignored.rs"]);
        let tip = commit_all(path, "sealed");
        write_file(path, "src/a.rs", b"uncommitted");
        let mut seen = Vec::new();
        visit_sources(
            path,
            None,
            &tip,
            Instant::now() + DEADLINE,
            |path| path != "src/fenced.rs",
            |source| seen.push(source),
        )
        .unwrap();
        assert_eq!(
            seen,
            [SegmentSource {
                path: "src/a.rs".into(),
                content: raw.into()
            }]
        );
        seen.clear();
        visit_sources(
            path,
            Some(&base),
            &tip,
            Instant::now() + DEADLINE,
            |path| path != "src/fenced.rs",
            |source| seen.push(source),
        )
        .unwrap();
        assert_eq!(
            seen.iter()
                .map(|source| source.path.as_str())
                .collect::<Vec<_>>(),
            ["src/a.rs", "old.rs"]
        );
    }

    #[test]
    fn a_wave_takes_the_smallest_files_that_fit_its_byte_budget() {
        let repo = tempfile::tempdir().unwrap();
        let path = repo.path();
        init_repo(path);
        write_file(
            path,
            ".gitignore",
            &b"unrelated\n".repeat(MAX_FILE_BYTES / 8),
        );
        let base = commit_all(path, "base");
        let changed = |files: &[(&str, usize)]| {
            for (name, size) in files {
                write_file(path, name, &vec![b'x'; *size]);
            }
            let tip = commit_all(path, "changed");
            let mut seen = Vec::new();
            visit_sources(
                path,
                Some(&base),
                &tip,
                Instant::now() + DEADLINE,
                |_| true,
                |source| seen.push(source.path),
            )
            .unwrap();
            seen
        };
        assert_eq!(
            changed(&[("a.rs", MAX_FILE_BYTES + 1), ("b.rs", MAX_FILE_BYTES)]),
            ["b.rs"]
        );
        assert_eq!(
            changed(&[
                ("c.rs", MAX_WAVE_BYTES / 2),
                ("d.rs", MAX_WAVE_BYTES / 4),
                ("e.rs", MAX_WAVE_BYTES / 4),
                ("f.rs", MAX_WAVE_BYTES / 2 + 1),
            ]),
            ["d.rs", "e.rs", "c.rs"]
        );
    }

    #[test]
    fn small_delta_in_a_large_directory_still_warms() {
        let repo = tempfile::tempdir().unwrap();
        let path = repo.path();
        init_repo(path);
        for index in 0..2_100 {
            write_file(path, &format!("file{index:04}.rs"), b"unchanged");
        }
        let base = commit_all(path, "large directory");
        write_file(path, "file2099.rs", b"changed");
        let tip = commit_all(path, "small delta");
        let mut seen = Vec::new();
        visit_sources(
            path,
            Some(&base),
            &tip,
            Instant::now() + DEADLINE,
            |_| true,
            |source| seen.push(source.path),
        )
        .unwrap();
        assert_eq!(seen, ["file2099.rs"]);
    }

    #[test]
    fn file_cap_and_deadline_bound_packing() {
        let repo = tempfile::tempdir().unwrap();
        let path = repo.path();
        init_repo(path);
        write_file(path, "base.rs", b"base");
        let base = commit_all(path, "base");
        for index in 0..MAX_CANDIDATES + 1 {
            write_file(path, &format!("{index:02}.rs"), b"text");
        }
        let tip = commit_all(path, "many files");
        let mut count = 0;
        visit_sources(
            path,
            Some(&base),
            &tip,
            Instant::now() + DEADLINE,
            |_| true,
            |_| count += 1,
        )
        .unwrap();
        assert_eq!(count, MAX_FILES);
        visit_sources(
            path,
            Some(&base),
            &tip,
            Instant::now(),
            |_| true,
            |_| panic!("expired wave packed a file"),
        )
        .unwrap_err();
    }

    #[derive(Default)]
    struct Transport(Mutex<Vec<(DecisionsEndpoint, Value)>>);

    impl Complete for Transport {
        fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
            let CompletionWire::Segments(endpoint) = call.wire else {
                panic!("warming must only build segments");
            };
            let mut calls = self.0.lock().unwrap();
            calls.push((endpoint.clone(), call.body));
            if calls.len() == 1 {
                return Err(CompletionError::Upstream("HTTP 503".into()));
            }
            Ok(CompletionReply::Segment(
                serde_json::from_value(json!({"segment": "resident-id", "built": true})).unwrap(),
            ))
        }
    }

    fn route(segment_packers: Vec<String>) -> inference_route::Route {
        inference_route::Route {
            deployment: "glimmer".into(),
            pool: "studio".into(),
            api_base: "http://localhost/v1".into(),
            served_name: "served".into(),
            decide_wire: Default::default(),
            decide_measured_by: crate::models::decision::MeasuredBy::Logprobs,
            segment_packers,
            context_length: None,
            api_key: Some(cairn_common::executor_protocol::DeploymentApiKey::new(
                "deployment-secret".into(),
            )),
            withdrawal: Default::default(),
        }
    }

    #[test]
    fn warming_builds_on_the_routes_packers_without_its_key() {
        let transport = Transport::default();
        let ids = SegmentIds::default();
        let source = SegmentSource {
            path: "a.rs".into(),
            content: "text".into(),
        };
        pack_sources(
            &transport,
            &route(vec!["http://sp1:8010".into(), "http://sp2:8010".into()]),
            None,
            &ids,
            "project",
            &[source],
            Instant::now() + DEADLINE,
        );
        assert_eq!(ids.len(), 1);
        let calls = transport.0.lock().unwrap();
        let mut urls: Vec<_> = calls
            .iter()
            .map(|(packer, _)| packer.url.as_str())
            .collect();
        urls.sort_unstable();
        assert_eq!(
            urls,
            [
                "http://sp1:8010/v1/systemone",
                "http://sp2:8010/v1/systemone"
            ],
            "the second packer answers for the first"
        );
        for (packer, _) in calls.iter() {
            assert_eq!(
                packer.headers,
                [("content-type".to_string(), "application/json".to_string())]
            );
        }
    }

    #[test]
    fn packing_failure_does_not_stop_the_wave_and_success_matches_foreground_keys() {
        let repo = tempfile::tempdir().unwrap();
        let path = repo.path();
        init_repo(path);
        write_file(path, "base.rs", b"base");
        let base = commit_all(path, "base");
        write_file(path, "a.rs", b"refused");
        let raw = "  let text = \"é\";\r\n";
        write_file(path, "src/b.rs", raw.as_bytes());
        let tip = commit_all(path, "new");
        let transport = Transport::default();
        let ids = SegmentIds::default();
        let route = route(vec![]);
        let deadline = Instant::now() + DEADLINE;
        let pack = |sources: &[SegmentSource]| {
            pack_sources(
                &transport,
                &route,
                Some(PREFERRED_CODEC),
                &ids,
                "project",
                sources,
                deadline,
            );
        };
        let mut sources = Vec::new();
        visit_sources(
            path,
            Some(&base),
            &tip,
            deadline,
            |_| true,
            |source| sources.push(source),
        )
        .unwrap();
        pack(&sources);
        assert_eq!(ids.len(), 1);
        pack(&[SegmentSource {
            path: "src/b.rs".into(),
            content: raw.into(),
        }]);
        let calls = transport.0.lock().unwrap();
        assert_eq!(
            calls.len(),
            2,
            "a warmed segment is reused without a request"
        );
        assert_eq!(
            calls[1].1,
            json!({"path": "src/b.rs", "content": raw, "model": "served", "codec": PREFERRED_CODEC, "frame": FRAME})
        );
    }
}
