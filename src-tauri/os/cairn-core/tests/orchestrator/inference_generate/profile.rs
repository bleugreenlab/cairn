use cairn_common::executor_protocol::{StartTiming, WeightTotals};
use cairn_core::internal::orchestrator::inference_control::FootprintSource;
use cairn_core::internal::orchestrator::inference_control::LoadRow;
use cairn_core::internal::orchestrator::inference_generate::profile::*;
use cairn_core::internal::orchestrator::inference_generate::summary::DraftSummary;
use cairn_core::internal::orchestrator::inference_verify::VerificationRow;
use serde_json::json;

const GIB: u64 = 1 << 30;

fn verification() -> VerificationRow {
    VerificationRow {
        id: "v1".into(),
        profile: "qwen3-embed".into(),
        profile_digest: "0123456789abcdef0123456789abcdef".into(),
        pool: "bbs".into(),
        deployment: "verify-qwen3-embed-bbs".into(),
        machines: vec!["bbs".into()],
        requested_by: "cairn://p/prj/7/1/profiler".into(),
        started_at: 10,
        finished_at: Some(20),
        outcome: "passed".into(),
        stage: "done".into(),
        reason: None,
        load_ms: Some(240_000),
        footprint: Some([("bbs".to_string(), 18 * GIB)].into()),
        footprint_source: Some("engine_tree".into()),
        timing: Some(StartTiming {
            total_ms: 240_000,
            download_ms: 180_000,
            prepare_ms: 18_000,
            engine_load_ms: Some(42_000),
            steps: Vec::new(),
            weights: WeightTotals {
                transferred: 16_800_000_000,
                cached: 0,
                total: Some(16_800_000_000),
                files_fetched: 4,
                files_cached: 0,
                by_source: Vec::new(),
                reused: Vec::new(),
            },
        }),
        context_tokens: Some(32_768),
        endpoint_max_tokens: Some(32_768),
        kv_tokens: Some(120_000),
        ttft_ms: Some(180),
        decode_tps: Some(85.24),
        prefill_tps: Some(1520.0),
        embed_tps: None,
        decide_ms: None,
        engine_version: Some("b4567 (0a1b2c3d4e)".into()),
        generation_id: Some("g1".into()),
        run_id: None,
        created_deployment: true,
        cause: None,
    }
}

fn load() -> LoadRow {
    LoadRow {
        profile: "qwen3-embed".into(),
        requested_at: 11,
        sent_at: Some(12),
        finished_at: 15,
        healthy: true,
        load_ms: Some(240_000),
        reason: None,
        footprint: Some([("bbs".to_string(), 18 * GIB)].into()),
        peak: Some([("bbs".to_string(), 21 * GIB)].into()),
        footprint_source: Some(FootprintSource::EngineTree),
        timing: None,
    }
}

fn draft_summary() -> DraftSummary {
    serde_json::from_value(json!({
            "engine": {"kind": "container", "server": "llamaCpp", "pinned": "ghcr.io/ggml-org/llama.cpp@sha256:0123456789abcdef"},
            "weights": [{"repo": "Qwen/Qwen3-Embedding-4B-GGUF", "revision": "0123456789abcdef0123"}],
            "quantization": "Q8_0",
            "downloadBytes": 16_800_000_000u64,
            "memory": {
                "kind": "discrete",
                "perMachineBytes": 20 * GIB,
                "machinesNeeded": 1,
                "machines": [{"name": "bbs", "totalBytes": 24 * GIB, "usableBytes": 22 * GIB}],
            },
            "sources": [],
            "unknown": [],
        }))
        .unwrap()
}

#[test]
fn the_profile_shows_what_the_trial_measured_and_nothing_machine_shaped() {
    let summary = draft_summary();
    let content = render_content(&verification(), Some(&load()), Some(&summary));
    for measured in [
            "| Engine load | 42s, start to healthy with the weights already on the machines |",
            "| One-time download | 16.8 GB in 3m 0s, the weights' first download onto the machines, not part of a load |",
            "| Memory once settled | bbs: 18.0 GiB of 22.0 GiB usable (24.0 GiB total) |",
            "| Peak memory while loading | bbs: 21.0 GiB of 22.0 GiB usable (24.0 GiB total) |",
            "| Context | 32768 tokens |",
            "| KV cache | 120000 tokens |",
            "| Time to first token | 180 ms |",
            "| Decode | 85.2 tok/s |",
            "| Prefill | 1520.0 tok/s |",
            "| Engine version | b4567 |",
            "## Checked and passed",
            "- It started on bbs and reported healthy.",
            "- Its memory was read from the engine's own processes.",
        ] {
            assert!(content.contains(measured), "{measured} missing from:\n{content}");
        }
    let lower = content.to_ascii_lowercase();
    for forbidden in [
        "sha",
        "digest",
        "{",
        "```",
        "cairn://inference",
        "0123456789abcdef",
        "0a1b2c3d4e",
    ] {
        assert!(!lower.contains(forbidden), "{forbidden} in:\n{content}");
    }
}

#[test]
fn an_unmeasured_figure_says_so() {
    let mut bare = verification();
    bare.timing = None;
    bare.load_ms = Some(61_000);
    bare.footprint = None;
    bare.context_tokens = None;
    bare.kv_tokens = None;
    bare.decode_tps = None;
    bare.prefill_tps = None;
    bare.ttft_ms = None;
    bare.embed_tps = Some(900.0);
    bare.footprint_source = None;
    let content = render_content(&bare, None, None);
    for said in [
        "| Engine load | 1m 1s from start to healthy, not split from the download |",
        "| One-time download | not measured apart from the load |",
        "| Memory once settled | not measured |",
        "| Peak memory while loading | not measured from the engine itself |",
        "| Context | not measured |",
        "| Embedding | 900.0 tok/s |",
        "- It answered an embedding request.",
    ] {
        assert!(content.contains(said), "{said} missing from:\n{content}");
    }
    assert!(!content.contains("Decode"), "{content}");
}

mod saving {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Duration;

    use cairn_core::artifacts::writes::store_artifact;
    use cairn_core::execution::checkpoints::{
        confirm_gated_artifact, ConfirmError, Confirmed, Confirmer,
    };
    use cairn_core::internal::orchestrator::inference_generate::launch::AGENT_MODE;
    use cairn_core::internal::orchestrator::inference_generate::profile::*;
    use cairn_core::internal::orchestrator::inference_generate::promotion::load_owned;
    use cairn_core::internal::orchestrator::inference_generate::{
        get_generation, insert_generation, write_generated, GenerationRow, RUNNING, VERIFIED,
    };
    use cairn_core::internal::orchestrator::inference_models::testing::FakeHub;
    use cairn_core::internal::orchestrator::inference_models::{register, HUGGING_FACE};
    use cairn_core::internal::orchestrator::Orchestrator;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{migrated_test_db, LocalDb, RowExt, SearchIndex};
    use cairn_db::turso::params;
    use serde_json::json;

    const HOME: &str = "cairn://p/prj/7/1/generator";
    const SHA: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const ARGS: &str = r#"-m, "{weights}""#;
    const ARGS_2: &str = r#"-m, "{weights}", -c, "4096""#;

    fn profile_yaml(args: &str) -> String {
        format!(
            r#"
id: a
model:
  name: Qwen/Qwen3-Embedding-4B
  weights:
    - {{repo: Qwen/Qwen3-Embedding-4B-GGUF, revision: abc, path: Qwen3-Embedding-4B-Q8_0.gguf, sha256: {SHA}}}
servedName: Qwen/Qwen3-Embedding-4B
engine: {{kind: container, image: "ghcr.io/ggml-org/llama.cpp@sha256:{SHA}", server: llamaCpp, args: [{args}]}}
requirements:
  machines: 1
  memory: {{kind: discrete, vram: 8000000000, host: 0}}
"#
        )
    }

    async fn draft(db: &LocalDb, args: &str) {
        write_generated(db, HOME, "j1", &json!({ "profile": profile_yaml(args) }))
            .await
            .unwrap();
    }

    async fn seeded(name: &str) -> Orchestrator {
        let root = tempfile::tempdir().unwrap().keep();
        let state = Arc::new(DbState::new(
            Arc::new(migrated_test_db(name).await),
            Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
        ));
        let orch = Orchestrator::builder(
            state,
            Arc::new(TestServicesBuilder::new().build()),
            root,
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        let db = &orch.db.local;
        db.execute_script(
                "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1);
                 INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
                   VALUES ('p','w','P','prj','/tmp/p',1,1);
                 INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                   VALUES ('i','p',7,'Generate profile','active',1,1);
                 INSERT INTO jobs (id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment)
                   VALUES ('j1','i','p','Generator','running',1,1,'generator');
                 INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at)
                   VALUES ('r1','i','p','j1','live',1,1);",
            )
            .await
            .unwrap();
        let mut hub = FakeHub::fixtures();
        hub.bodies.insert(
                format!("{HUGGING_FACE}/api/models?filter=base_model:quantized:Qwen/Qwen3-Embedding-4B&limit=100"),
                "[]".into(),
            );
        register(db, &hub, "Qwen/Qwen3-Embedding-4B", None)
            .await
            .unwrap();
        insert_generation(
            db,
            &GenerationRow {
                id: "g1".into(),
                project_id: "p".into(),
                issue_id: Some("i".into()),
                job_id: "j1".into(),
                mode: AGENT_MODE.into(),
                execution_id: Some("e-g1".into()),
                attempts: 0,
                draft_revision: 0,
                draft_digest: None,
                verification_id: None,
                cleanup_pending: false,
                node_uri: HOME.into(),
                model: "Qwen/Qwen3-Embedding-4B".into(),
                pool: "bbs".into(),
                state: RUNNING.into(),
                draft_profile: None,
                draft_written_at: None,
                profile_artifact_id: None,
                profile_revision: None,
                profile_surface_digest: None,
                profile_verification_id: None,
                profile_confirmed_at: None,
                hardware: BTreeMap::new(),
                outcome: None,
                started_at: 1,
                finished_at: None,
            },
        )
        .await
        .unwrap();
        draft(db, ARGS).await;
        orch
    }

    async fn pass(db: &LocalDb, id: &str) {
        let generation = g1(db).await;
        db.execute(
            "INSERT INTO inference_verifications
                   (id, profile_id, profile_digest, pool_id, deployment_id, machines_json,
                    requested_by, started_at, finished_at, outcome, stage, generation_id)
                 VALUES (?1, 'a', ?2, 'bbs', ?3, '[\"bbs\"]', ?4, 1, 2, 'passed', 'done', 'g1')",
            params![
                id,
                generation.draft_digest.unwrap(),
                format!("verify-{id}"),
                HOME
            ],
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE inference_generations SET verification_id = ?1 WHERE id = 'g1'",
            params![id],
        )
        .await
        .unwrap();
    }

    async fn g1(db: &LocalDb) -> GenerationRow {
        get_generation(db, "g1").await.unwrap().unwrap()
    }

    async fn promoted(db: &LocalDb) -> Option<String> {
        load_owned(db).await.unwrap().remove("a").unwrap().promoted
    }

    async fn versions(db: &LocalDb) -> Vec<(String, bool)> {
        db.query_all(
            "SELECT id, confirmed FROM artifacts WHERE job_id = 'j1' AND output_name = 'profile'
                  ORDER BY version",
            (),
            |row| Ok((row.text(0)?, row.i64(1)? != 0)),
        )
        .await
        .unwrap()
    }

    async fn write_in_turn(orch: &Orchestrator) -> Result<String, String> {
        let (rendered, binding) = render_for_write(orch, "j1", &json!({}))
            .await?
            .expect("j1 runs a generation");
        let stored = store_artifact(
            orch,
            "j1",
            PROFILE_ARTIFACT,
            PROFILE_ARTIFACT,
            rendered.to_string(),
            false,
            false,
            None,
        )
        .await?;
        bind(orch, &binding, &stored.artifact_id).await?;
        Ok(stored.artifact_id)
    }

    async fn write(orch: &Orchestrator) -> Result<String, String> {
        let _turn = profile_turn().await;
        write_in_turn(orch).await
    }

    fn operator() -> Confirmer {
        Confirmer::Operator(cairn_common::identity::PrincipalRef::Human {
            issuer: "test".into(),
            subject: "operator".into(),
            organization: None,
        })
    }

    async fn confirm(orch: &Orchestrator) -> Result<Confirmed, ConfirmError> {
        confirm_gated_artifact(orch, "j1", &operator(), None).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn confirming_saves_exactly_the_profile_the_pass_rendered() {
        let orch = seeded("profile-confirm-saves").await;
        let db = orch.db.local.clone();

        let refusal = write(&orch).await.unwrap_err();
        assert!(refusal.contains("no passing verification"), "{refusal}");
        let refusal = {
            let _turn = profile_turn().await;
            render_for_write(&orch, "j1", &json!({"content": "mine"}))
                .await
                .unwrap_err()
        };
        assert_eq!(refusal, SEND_EMPTY);
        assert!(versions(&db).await.is_empty());

        pass(&db, "v1").await;
        let v1 = write(&orch).await.unwrap();
        let bound = g1(&db).await;
        assert_eq!(bound.profile_artifact_id.as_deref(), Some(v1.as_str()));
        assert_eq!(bound.profile_verification_id.as_deref(), Some("v1"));
        assert_eq!(bound.profile_revision, Some(bound.draft_revision));
        assert!(bound.is_open() && bound.profile_confirmed_at.is_none());

        let refusal = write(&orch).await.unwrap_err();
        assert!(refusal.contains("already written"), "{refusal}");
        assert_eq!(versions(&db).await, vec![(v1.clone(), false)]);

        assert!(matches!(
            confirm(&orch).await.unwrap(),
            Confirmed::Now { .. }
        ));
        assert_eq!(versions(&db).await, vec![(v1.clone(), true)]);
        let saved = g1(&db).await;
        assert_eq!(saved.state, VERIFIED);
        assert!(saved.profile_confirmed_at.is_some());
        assert_eq!(saved.profile_artifact_id.as_deref(), Some(v1.as_str()));
        assert_eq!(promoted(&db).await.as_deref(), Some("v1"));

        let refusal = write(&orch).await.unwrap_err();
        assert!(refusal.contains("has ended"), "{refusal}");
        assert_eq!(versions(&db).await, vec![(v1, true)]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stale_profile_is_refused_and_the_revision_s_profile_saves() {
        let orch = seeded("profile-confirm-stale").await;
        let db = orch.db.local.clone();
        pass(&db, "v1").await;
        let v1 = write(&orch).await.unwrap();

        db.execute(
            "UPDATE inference_generations SET profile_surface_digest = 'elsewhere' WHERE id = 'g1'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            confirm(&orch).await.unwrap_err(),
            ConfirmError::Superseded(STALE.into())
        );
        assert_eq!(versions(&db).await, vec![(v1.clone(), false)]);
        assert!(g1(&db).await.is_open());
        assert_eq!(promoted(&db).await, None);

        draft(&db, ARGS_2).await;
        assert!(confirm(&orch).await.is_err());
        assert_eq!(versions(&db).await, vec![(v1.clone(), false)]);
        let revised = g1(&db).await;
        assert!(revised.is_open() && revised.profile_artifact_id.is_none());
        assert_eq!(promoted(&db).await, None);
        let refusal = write(&orch).await.unwrap_err();
        assert!(refusal.contains("no passing verification"), "{refusal}");

        pass(&db, "v2").await;
        let v2 = write(&orch).await.unwrap();
        assert!(matches!(
            confirm(&orch).await.unwrap(),
            Confirmed::Now { .. }
        ));
        assert_eq!(versions(&db).await, vec![(v1, false), (v2.clone(), true)]);
        let saved = g1(&db).await;
        assert_eq!(saved.state, VERIFIED);
        assert_eq!(saved.profile_artifact_id.as_deref(), Some(v2.as_str()));
        assert_eq!(promoted(&db).await.as_deref(), Some("v2"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_confirmation_waits_for_the_write_in_progress_and_saves_what_it_bound() {
        let orch = seeded("profile-confirm-race").await;
        let db = orch.db.local.clone();
        pass(&db, "v1").await;
        let v1 = write(&orch).await.unwrap();
        let stray = store_artifact(
            &orch,
            "j1",
            PROFILE_ARTIFACT,
            PROFILE_ARTIFACT,
            "{}".into(),
            false,
            false,
            None,
        )
        .await
        .unwrap()
        .artifact_id;
        assert_eq!(
            confirm(&orch).await.unwrap_err(),
            ConfirmError::Superseded(STALE.into()),
            "the bound version is no longer the latest"
        );
        assert_eq!(
            versions(&db).await,
            vec![(v1.clone(), false), (stray.clone(), false)]
        );
        assert!(g1(&db).await.is_open());

        let turn = profile_turn().await;
        let (rendered, binding) = render_for_write(&orch, "j1", &json!({}))
            .await
            .unwrap()
            .unwrap();
        let confirming = cairn_common::task::spawn({
            let orch = orch.clone();
            async move { confirm(&orch).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!confirming.is_finished(), "the confirmation waits its turn");
        assert!(g1(&db).await.is_open());
        let v3 = store_artifact(
            &orch,
            "j1",
            PROFILE_ARTIFACT,
            PROFILE_ARTIFACT,
            rendered.to_string(),
            false,
            false,
            None,
        )
        .await
        .unwrap()
        .artifact_id;
        bind(&orch, &binding, &v3).await.unwrap();
        drop(turn);

        assert!(matches!(
            confirming.await.unwrap().unwrap(),
            Confirmed::Now { .. }
        ));
        assert_eq!(
            versions(&db).await,
            vec![(v1, false), (stray, false), (v3.clone(), true)]
        );
        let saved = g1(&db).await;
        assert_eq!(saved.state, VERIFIED);
        assert_eq!(saved.profile_artifact_id.as_deref(), Some(v3.as_str()));
        assert_eq!(promoted(&db).await.as_deref(), Some("v1"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_write_queued_behind_a_confirmation_stores_nothing() {
        let orch = seeded("profile-write-queued").await;
        let db = orch.db.local.clone();
        pass(&db, "v1").await;
        let v1 = write(&orch).await.unwrap();

        let turn = profile_turn().await;
        let confirming = cairn_common::task::spawn({
            let orch = orch.clone();
            async move { confirm(&orch).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let writing = cairn_common::task::spawn({
            let orch = orch.clone();
            async move { write(&orch).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!confirming.is_finished() && !writing.is_finished());
        drop(turn);

        assert!(matches!(
            confirming.await.unwrap().unwrap(),
            Confirmed::Now { .. }
        ));
        let refusal = writing.await.unwrap().unwrap_err();
        assert!(refusal.contains("has ended"), "{refusal}");
        assert_eq!(versions(&db).await, vec![(v1, true)]);
        assert_eq!(g1(&db).await.state, VERIFIED);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_retried_confirmation_finishes_what_a_crash_left() {
        let orch = seeded("profile-confirm-retry").await;
        let db = orch.db.local.clone();
        pass(&db, "v1").await;
        let v1 = write(&orch).await.unwrap();

        let saved = {
            let _turn = profile_turn().await;
            before_confirm(&orch, &db, "j1").await.unwrap().unwrap()
        };
        assert_eq!(saved.artifact_id, v1);
        assert_eq!(g1(&db).await.state, VERIFIED);
        assert_eq!(versions(&db).await, vec![(v1.clone(), false)]);

        assert!(matches!(
            confirm(&orch).await.unwrap(),
            Confirmed::Now { .. }
        ));
        assert_eq!(versions(&db).await, vec![(v1.clone(), true)]);
        assert_eq!(promoted(&db).await.as_deref(), Some("v1"));

        confirm(&orch).await.unwrap();
        assert_eq!(versions(&db).await, vec![(v1, true)]);
        assert_eq!(g1(&db).await.state, VERIFIED);
    }
}
