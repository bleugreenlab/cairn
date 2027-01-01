use cairn_codec::testutil::{commit_all, git, init_repo, write_file};
use cairn_core::internal::orchestrator::inference_route;
use cairn_core::projects::segment_warmer::testing::{pack_sources, warm};
use cairn_core::projects::segment_warmer::{
    candidates, visit_sources, Admission, DEADLINE, FRAME, MAX_CANDIDATES, MAX_FILES,
    MAX_FILE_BYTES, MAX_WAVE_BYTES, PREFERRED_CODEC,
};
use cairn_domain::decision::SegmentSource;
use cairn_models::decide::segments::SegmentIds;
use cairn_models::interface::complete::{
    Complete, CompletionCall, CompletionError, CompletionReply, CompletionWire,
};
use cairn_models::interface::CatalogOffer;
use cairn_models::types::catalog::{
    ModelAvailability, SegmentCapabilities, ServedVerb, Verb, VerbKind, Wire, INFERENCE_BACKEND_KEY,
};
use cairn_models::wire::decisions::http::DecisionsEndpoint;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Mutex;
use std::time::Instant;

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
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    crate::common::unit_test_defaults(&orch);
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
        decide_measured_by: cairn_core::models::decision::MeasuredBy::Logprobs,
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
