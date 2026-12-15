use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use cairn_config::settings::{CheckInRiskSettings, CheckInScoringMode};
use cairn_db::storage::check_in_risk as db_store;
use cairn_db::storage::{migrated_test_db, LocalDb};
use cairn_db::turso::params;
use cairn_models::interface::retention::{RequiredBy, ZdrBasis, ZeroDataRetention};
use cairn_models::types::catalog::Wire;
use cairn_symbols::symbols::rust_arm0::{CheckInSymbolDelta, ModifiedApiSymbol, RepSUnit};
use tempfile::TempDir;

use super::*;
use crate::models::decision::{
    decision_usage, Decision, DecisionAnswer, MeasuredBy, OptionProbability,
};
use crate::orchestrator::decide::OfferView;
use crate::orchestrator::DecideOutcome;

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .output()
        .expect("git command should run");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn write_file(root: &Path, rel: &str, content: &str) {
    let full = root.join(rel);
    if let Some(parent) = full.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(full, content).unwrap();
}

/// Create a minimal multi-crate Rust fixture repository with base and head commits.
fn build_fixture_repo() -> (TempDir, String, String) {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    git(root, &["init", "-b", "main"]);

    write_file(
        root,
        "Cargo.toml",
        "[workspace]\nmembers = [\"crates/crate_a\", \"crates/crate_b\"]\n",
    );
    write_file(
        root,
        "crates/crate_a/Cargo.toml",
        "[package]\nname = \"crate-a\"\nversion = \"0.1.0\"\n",
    );
    write_file(
        root,
        "crates/crate_a/src/lib.rs",
        "pub struct Job {\n    pub id: u64,\n}\n",
    );
    write_file(
        root,
        "crates/crate_b/Cargo.toml",
        "[package]\nname = \"crate-b\"\nversion = \"0.1.0\"\n\n[dependencies]\ncrate-a = { path = \"../crate_a\" }\n",
    );
    write_file(
        root,
        "crates/crate_b/src/lib.rs",
        "use crate_a::Job;\npub fn make_job() -> Job {\n    Job { id: 1 }\n}\n",
    );
    write_file(
        root,
        "crates/crate_b/tests/job_test.rs",
        "use crate_a::Job;\n#[test]\nfn test_job() {\n    let _ = Job { id: 2 };\n}\n",
    );

    git(root, &["add", "."]);
    git(root, &["commit", "-m", "base"]);
    let base_sha = git(root, &["rev-parse", "HEAD"]);

    // Head commit adds a field to `Job` without updating crate_b or its test.
    write_file(
        root,
        "crates/crate_a/src/lib.rs",
        "pub struct Job {\n    pub id: u64,\n    pub priority: u8,\n}\n",
    );
    git(root, &["add", "."]);
    git(root, &["commit", "-m", "add priority field"]);
    let head_sha = git(root, &["rev-parse", "HEAD"]);

    (dir, base_sha, head_sha)
}

async fn setup_db_with_project(name: &str, repo_path: &Path) -> Arc<LocalDb> {
    let db = migrated_test_db(name).await;
    db.execute(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) \
         VALUES ('proj1', 'default', 'Proj1', 'proj1', ?1, 1, 1)",
        params![repo_path.to_string_lossy().to_string()],
    )
    .await
    .unwrap();
    Arc::new(db)
}

async fn wait_for_settled(
    service: &CheckInRiskService,
    id: &RiskRecordId,
) -> CheckInRiskEvaluationRow {
    for _ in 0..200 {
        if let Some(row) = service.get_evaluation(id).await.unwrap() {
            if row.status != CheckInEvalStatus::Pending {
                return row;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("evaluation {} did not settle in time", id.0);
}

struct RecordingFakeScorer {
    seen: Mutex<Vec<(String, String)>>,
    fail_msg: Option<String>,
    p_compile: f64,
    p_lint: f64,
    p_test: f64,
}

impl RecordingFakeScorer {
    fn ok(p_compile: f64, p_lint: f64, p_test: f64) -> Arc<Self> {
        Arc::new(Self {
            seen: Mutex::new(Vec::new()),
            fail_msg: None,
            p_compile,
            p_lint,
            p_test,
        })
    }

    fn failing(msg: &str) -> Arc<Self> {
        Arc::new(Self {
            seen: Mutex::new(Vec::new()),
            fail_msg: Some(msg.to_string()),
            p_compile: 0.0,
            p_lint: 0.0,
            p_test: 0.0,
        })
    }

    fn seen_units(&self) -> Vec<(String, String)> {
        self.seen.lock().unwrap().clone()
    }
}

#[async_trait]
impl CheckInRiskScorer for RecordingFakeScorer {
    async fn score_unit(
        &self,
        unit: &RepSUnit,
        _answerer_model: &str,
        _timeout: Duration,
    ) -> Result<UnitScore, String> {
        self.seen
            .lock()
            .unwrap()
            .push((unit.unit_id.clone(), unit.prefix_key.clone()));
        if let Some(ref msg) = self.fail_msg {
            return Err(msg.clone());
        }
        Ok(UnitScore {
            unit_id: unit.unit_id.clone(),
            path: unit.path.clone(),
            crate_name: unit.crate_name.clone(),
            p_compile: self.p_compile,
            p_lint: self.p_lint,
            p_test: self.p_test,
            latency_ms: 42,
            cost_usd: Some(0.0005),
            measured_by: MeasuredBy::Native,
        })
    }
}

#[tokio::test]
async fn end_to_end_shadow_evaluation_populates_findings_localization_and_delta() {
    let (repo_dir, base_sha, head_sha) = build_fixture_repo();
    let db = setup_db_with_project("check-in-e2e.db", repo_dir.path()).await;
    let fake = RecordingFakeScorer::ok(0.88, 0.12, 0.25);

    let service = CheckInRiskService::with_custom_scorer(
        db.clone(),
        CheckInRiskSettings::default(),
        fake.clone(),
    );

    let key = CheckInRiskKey {
        project_id: "proj1".to_string(),
        head_sha: head_sha.clone(),
        base_commit_sha: base_sha.clone(),
    };
    let record_id = service
        .evaluate_check_in(
            key.clone(),
            CheckInEvalMeta {
                queue_entry_id: Some("entry-1".to_string()),
            },
        )
        .await
        .unwrap();

    // Idempotent second call returns exact same RiskRecordId.
    let same_id = service
        .evaluate_check_in(key, CheckInEvalMeta::default())
        .await
        .unwrap();
    assert_eq!(record_id, same_id);

    let row = wait_for_settled(&service, &record_id).await;
    assert_eq!(
        row.status,
        CheckInEvalStatus::Complete,
        "err={:?}",
        row.error_text
    );
    assert!(row.shadow_only);
    assert_eq!(row.calibrator_version, "uncalibrated");
    assert_eq!(row.p_joint, None);
    assert_eq!(row.p_compile, Some(0.88));
    assert!(row.arm0_finding_count >= 2);
    // FlaggedFilesOnly sends only flagged untouched reverse-importer files (not clean edited lib.rs).
    let seen = fake.seen_units();
    assert_eq!(
        seen.len(),
        2,
        "expected only the 2 Arm-0 flagged files scored, got {seen:?}"
    );
    assert!(seen.iter().all(|(uid, _)| uid.contains("crate_b")));

    let loc_crates: Vec<LocalizedCrate> = serde_json::from_str(&row.localized_crates_json).unwrap();
    let crate_b = loc_crates
        .iter()
        .find(|c| c.crate_name == "crate_b")
        .expect("crate_b should be localized");
    assert!(crate_b.is_unedited_reverse_importer);
    assert!(crate_b.in_test_code);

    let delta: CheckInSymbolDelta =
        serde_json::from_str(row.symbol_delta_json.as_deref().unwrap()).unwrap();
    assert_eq!(delta.base_commit_sha, base_sha);
    assert_eq!(delta.head_sha, head_sha);
    assert!(delta.edited_crates.contains(&"crate_a".to_string()));
    assert!(delta
        .reverse_importer_crates
        .contains(&"crate_b".to_string()));
    assert!(delta
        .modified_api_symbols
        .iter()
        .any(|s| s.name == "Job" && s.kind == "struct"));
}

#[tokio::test]
async fn scoring_mode_small_pr_fallback_and_prefix_grouping() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    git(root, &["init", "-b", "main"]);
    write_file(
        root,
        "Cargo.toml",
        "[package]\nname = \"solo\"\nversion = \"0.1.0\"\n",
    );
    for i in 1..=5 {
        write_file(
            root,
            &format!("src/f{i}.rs"),
            &format!("pub fn f{i}() -> u32 {{ {i} }}\n"),
        );
    }
    write_file(
        root,
        "src/lib.rs",
        "pub mod f1;\npub mod f2;\npub mod f3;\npub mod f4;\npub mod f5;\n",
    );
    git(root, &["add", "."]);
    git(root, &["commit", "-m", "base"]);
    let base_sha = git(root, &["rev-parse", "HEAD"]);

    // Commit with 2 clean edited files (<= 4) -> small-PR fallback fires.
    write_file(root, "src/f1.rs", "pub fn f1() -> u32 { 10 }\n");
    write_file(root, "src/f2.rs", "pub fn f2() -> u32 { 20 }\n");
    git(root, &["add", "."]);
    git(root, &["commit", "-m", "two clean edits"]);
    let small_head = git(root, &["rev-parse", "HEAD"]);

    // Commit with 5 clean edited files (> 4) -> silent Arm 0 skips decide.
    write_file(root, "src/f3.rs", "pub fn f3() -> u32 { 30 }\n");
    write_file(root, "src/f4.rs", "pub fn f4() -> u32 { 40 }\n");
    write_file(root, "src/f5.rs", "pub fn f5() -> u32 { 50 }\n");
    git(root, &["add", "."]);
    git(root, &["commit", "-m", "five clean edits"]);
    let large_head = git(root, &["rev-parse", "HEAD"]);

    let db = setup_db_with_project("check-in-fallback.db", root).await;
    let fake_small = RecordingFakeScorer::ok(0.1, 0.05, 0.05);
    let svc_small = CheckInRiskService::with_custom_scorer(
        db.clone(),
        CheckInRiskSettings {
            scoring_mode: CheckInScoringMode::FlaggedFilesOnly,
            small_pr_fallback_max_files: Some(4),
            ..CheckInRiskSettings::default()
        },
        fake_small.clone(),
    );
    let id_small = svc_small
        .evaluate_check_in(
            CheckInRiskKey {
                project_id: "proj1".to_string(),
                head_sha: small_head,
                base_commit_sha: base_sha.clone(),
            },
            CheckInEvalMeta::default(),
        )
        .await
        .unwrap();
    let row_small = wait_for_settled(&svc_small, &id_small).await;
    assert_eq!(row_small.status, CheckInEvalStatus::Complete);
    assert_eq!(row_small.scored_unit_count, 2);

    let fake_large = RecordingFakeScorer::ok(0.1, 0.05, 0.05);
    let svc_large = CheckInRiskService::with_custom_scorer(
        db,
        CheckInRiskSettings {
            scoring_mode: CheckInScoringMode::FlaggedFilesOnly,
            small_pr_fallback_max_files: Some(4),
            ..CheckInRiskSettings::default()
        },
        fake_large.clone(),
    );
    let id_large = svc_large
        .evaluate_check_in(
            CheckInRiskKey {
                project_id: "proj1".to_string(),
                head_sha: large_head,
                base_commit_sha: base_sha,
            },
            CheckInEvalMeta::default(),
        )
        .await
        .unwrap();
    let row_large = wait_for_settled(&svc_large, &id_large).await;
    assert_eq!(row_large.status, CheckInEvalStatus::Complete);
    assert_eq!(row_large.scored_unit_count, 0);
    assert!(fake_large.seen_units().is_empty());

    // Prefix bucket ordering: largest bucket first.
    let make_unit = |id: &str, pkey: &str| RepSUnit {
        unit_id: id.to_string(),
        path: id.to_string(),
        crate_name: "c".to_string(),
        role: cairn_symbols::symbols::rust_arm0::RepSRole::Edited,
        prefix_key: pkey.to_string(),
        prefix: String::new(),
        suffix: String::new(),
        prefix_tokens: 1,
        suffix_tokens: 1,
        total_tokens: 2,
        has_arm0_findings: true,
        in_test_code: false,
    };
    let u1 = make_unit("a", "small:1");
    let u2 = make_unit("b", "big:2");
    let u3 = make_unit("c", "big:2");
    let u4 = make_unit("d", "big:2");
    let buckets = group_units_by_prefix(vec![&u1, &u2, &u3, &u4]);
    assert_eq!(buckets.len(), 2);
    assert_eq!(buckets[0].len(), 3);
    assert_eq!(buckets[0][0].prefix_key, "big:2");
    assert_eq!(buckets[1].len(), 1);
}

#[tokio::test]
async fn zdr_enforcement_native_and_logprobs_and_fail_open_on_unreachable_model() {
    let unit = RepSUnit {
        unit_id: "src/lib.rs".to_string(),
        path: "src/lib.rs".to_string(),
        crate_name: "alpha".to_string(),
        role: cairn_symbols::symbols::rust_arm0::RepSRole::Edited,
        prefix_key: "alpha:1234".to_string(),
        prefix: "# Crate Prefix".to_string(),
        suffix: "## File".to_string(),
        prefix_tokens: 10,
        suffix_tokens: 10,
        total_tokens: 20,
        has_arm0_findings: true,
        in_test_code: false,
    };

    let make_outcome = |measured_by: MeasuredBy, zdr: Option<ZeroDataRetention>| DecideOutcome {
        decision: Decision {
            provider: "openrouter".to_string(),
            model: "liquid/d1.3-ultra".to_string(),
            answers: vec![
                DecisionAnswer::Choice {
                    name: "compile".to_string(),
                    measured_by,
                    pick: "yes".to_string(),
                    confidence: Some(0.9),
                    probabilities: vec![
                        OptionProbability {
                            value: "yes".to_string(),
                            probability: 0.91,
                        },
                        OptionProbability {
                            value: "no".to_string(),
                            probability: 0.09,
                        },
                    ],
                },
                DecisionAnswer::Choice {
                    name: "lint".to_string(),
                    measured_by,
                    pick: "no".to_string(),
                    confidence: Some(0.8),
                    probabilities: vec![
                        OptionProbability {
                            value: "yes".to_string(),
                            probability: 0.14,
                        },
                        OptionProbability {
                            value: "no".to_string(),
                            probability: 0.86,
                        },
                    ],
                },
                DecisionAnswer::Choice {
                    name: "test_logic".to_string(),
                    measured_by,
                    pick: "no".to_string(),
                    confidence: Some(0.75),
                    probabilities: vec![
                        OptionProbability {
                            value: "yes".to_string(),
                            probability: 0.22,
                        },
                        OptionProbability {
                            value: "no".to_string(),
                            probability: 0.78,
                        },
                    ],
                },
            ],
            prompt_tokens: None,
            usage: decision_usage(None, None, None),
        },
        offer: OfferView {
            provider: "openrouter".to_string(),
            model: "liquid/d1.3-ultra".to_string(),
            measured_by,
            wire: Wire::OpenAiDecisions,
        },
        latency_ms: 120,
        cost_source: None,
        zero_data_retention: zdr,
    };

    // Missing ZDR proof MUST be refused (tenet #1329).
    let no_zdr = parse_decide_outcome(&unit, &make_outcome(MeasuredBy::Native, None));
    assert!(no_zdr.is_err());

    let zdr = Some(ZeroDataRetention {
        required_by: RequiredBy::Call,
        satisfied_by: ZdrBasis::OperatorHardware,
        detail: "operator hardware".to_string(),
    });
    // Both MeasuredBy::Native and MeasuredBy::Logprobs parse identically.
    let native =
        parse_decide_outcome(&unit, &make_outcome(MeasuredBy::Native, zdr.clone())).unwrap();
    let logprobs = parse_decide_outcome(&unit, &make_outcome(MeasuredBy::Logprobs, zdr)).unwrap();
    assert_eq!(native.p_compile, logprobs.p_compile);
    assert_eq!(native.p_lint, logprobs.p_lint);
    assert_eq!(native.p_test, logprobs.p_test);

    // Unreachable model endpoint fails open: evaluate_check_in returns Ok(RiskRecordId) and
    // marks row `failed` asynchronously without failing Check-In.
    let (repo_dir, base_sha, head_sha) = build_fixture_repo();
    let db = setup_db_with_project("check-in-failopen.db", repo_dir.path()).await;
    let svc = CheckInRiskService::with_custom_scorer(
        db,
        CheckInRiskSettings::default(),
        RecordingFakeScorer::failing("503 endpoint unreachable"),
    );
    let rec = svc
        .evaluate_check_in(
            CheckInRiskKey {
                project_id: "proj1".to_string(),
                head_sha,
                base_commit_sha: base_sha,
            },
            CheckInEvalMeta::default(),
        )
        .await
        .expect("evaluate_check_in must not fail when model is unreachable");
    let row = wait_for_settled(&svc, &rec).await;
    assert_eq!(row.status, CheckInEvalStatus::Failed);
    assert!(row
        .error_text
        .as_deref()
        .unwrap_or("")
        .contains("503 endpoint unreachable"));
}

#[tokio::test]
async fn calibrator_slot_applies_matching_model_and_falls_back_on_mismatch() {
    let (repo_dir, base_sha, head_sha) = build_fixture_repo();
    let db = setup_db_with_project("check-in-calibrator.db", repo_dir.path()).await;

    let mut weights = BTreeMap::new();
    weights.insert("p_compile_max".to_string(), 2.5);
    weights.insert("arm0_compile_count".to_string(), 0.5);
    let spec = JointCalibratorSpec {
        calibrator_version: "platt-v1".to_string(),
        answerer_model: "openrouter/liquid/d1.3-ultra".to_string(),
        preparer_version: Some(PREPARER_VERSION.to_string()),
        model: CalibratorModelSpec::LogisticPlatt {
            intercept: -1.0,
            weights,
        },
    };
    db_store::upsert_calibrator(
        &db,
        CheckInRiskCalibratorRow {
            calibrator_version: "platt-v1".to_string(),
            answerer_model: "openrouter/liquid/d1.3-ultra".to_string(),
            preparer_version: PREPARER_VERSION.to_string(),
            spec_json: serde_json::to_string(&spec).unwrap(),
            created_at_ms: 1000,
            active: true,
        },
    )
    .await
    .unwrap();

    // Matching answerer_model produces calibrated p_joint = Some(...).
    let svc_match = CheckInRiskService::with_custom_scorer(
        db.clone(),
        CheckInRiskSettings {
            answerer_model: Some("openrouter/liquid/d1.3-ultra".to_string()),
            calibrator_version: "platt-v1".to_string(),
            ..CheckInRiskSettings::default()
        },
        RecordingFakeScorer::ok(0.8, 0.1, 0.1),
    );
    let id_match = svc_match
        .evaluate_check_in(
            CheckInRiskKey {
                project_id: "proj1".to_string(),
                head_sha: head_sha.clone(),
                base_commit_sha: base_sha.clone(),
            },
            CheckInEvalMeta::default(),
        )
        .await
        .unwrap();
    let row_match = wait_for_settled(&svc_match, &id_match).await;
    assert_eq!(row_match.status, CheckInEvalStatus::Complete);
    assert_eq!(row_match.calibrator_version, "platt-v1");
    let pj = row_match
        .p_joint
        .expect("matching calibrator must produce p_joint");
    assert!((0.0..=1.0).contains(&pj) && pj > 0.5);

    // Mismatched answerer_model falls back safely to uncalibrated (p_joint = None).
    let svc_mismatch = CheckInRiskService::with_custom_scorer(
        db,
        CheckInRiskSettings {
            answerer_model: Some("inference/openjev/OpenJev-1.1".to_string()),
            calibrator_version: "platt-v1".to_string(),
            ..CheckInRiskSettings::default()
        },
        RecordingFakeScorer::ok(0.8, 0.1, 0.1),
    );
    let id_mismatch = svc_mismatch
        .evaluate_check_in(
            CheckInRiskKey {
                project_id: "proj1".to_string(),
                head_sha,
                base_commit_sha: base_sha,
            },
            CheckInEvalMeta::default(),
        )
        .await
        .unwrap();
    let row_mismatch = wait_for_settled(&svc_mismatch, &id_mismatch).await;
    assert_eq!(row_mismatch.status, CheckInEvalStatus::Complete);
    assert_eq!(row_mismatch.calibrator_version, "uncalibrated");
    assert_eq!(row_mismatch.p_joint, None);
}

#[tokio::test]
async fn structural_coupling_pure_and_store_wrapper() {
    let delta_a = CheckInSymbolDelta {
        base_commit_sha: "base-same".to_string(),
        head_sha: "head-a".to_string(),
        edited_files: vec!["crates/a/src/lib.rs".to_string()],
        edited_crates: vec!["a".to_string()],
        modified_api_symbols: vec![ModifiedApiSymbol {
            crate_name: "a".to_string(),
            source_path: "crates/a/src/lib.rs".to_string(),
            kind: "struct".to_string(),
            owner: None,
            name: "Job".to_string(),
        }],
        reverse_importer_files: vec!["crates/b/src/consumer.rs".to_string()],
        reverse_importer_crates: vec!["b".to_string(), "c".to_string()],
        reverse_importers_by_source_file: BTreeMap::from([(
            "crates/a/src/lib.rs".to_string(),
            vec!["crates/b/src/consumer.rs".to_string()],
        )]),
        file_crate_map: BTreeMap::from([
            ("crates/a/src/lib.rs".to_string(), "a".to_string()),
            ("crates/b/src/consumer.rs".to_string(), "b".to_string()),
        ]),
        ..CheckInSymbolDelta::default()
    };

    let delta_b = CheckInSymbolDelta {
        base_commit_sha: "base-same".to_string(),
        head_sha: "head-b".to_string(),
        edited_files: vec!["crates/b/src/consumer.rs".to_string()],
        edited_crates: vec!["b".to_string()],
        modified_api_symbols: vec![],
        reverse_importer_files: vec![],
        reverse_importer_crates: vec!["c".to_string()],
        file_crate_map: BTreeMap::from([("crates/b/src/consumer.rs".to_string(), "b".to_string())]),
        ..CheckInSymbolDelta::default()
    };

    let delta_disjoint = CheckInSymbolDelta {
        base_commit_sha: "base-other".to_string(),
        head_sha: "head-z".to_string(),
        edited_files: vec!["crates/z/src/lib.rs".to_string()],
        edited_crates: vec!["z".to_string()],
        modified_api_symbols: vec![],
        reverse_importer_files: vec![],
        reverse_importer_crates: vec![],
        file_crate_map: BTreeMap::from([("crates/z/src/lib.rs".to_string(), "z".to_string())]),
        ..CheckInSymbolDelta::default()
    };

    let coupled = compute_structural_coupling(&delta_a, &delta_b);
    assert_eq!(coupled.validity, CouplingValidity::ExactBase);
    assert!(coupled.score > 0.0 && coupled.score <= 1.0);
    assert_eq!(coupled.a_api_to_b_importers.len(), 1);
    assert_eq!(coupled.a_api_to_b_importers[0].symbol_name, "Job");
    assert_eq!(
        coupled.mutual_reverse_importer_overlap,
        vec!["c".to_string()]
    );

    let disjoint = compute_structural_coupling(&delta_a, &delta_disjoint);
    assert_eq!(disjoint.validity, CouplingValidity::CrossBaseApproximation);
    assert_eq!(disjoint.score, 0.0);
    assert!(disjoint.shared_edited_files.is_empty());
    assert!(disjoint.a_api_to_b_importers.is_empty());

    // Store wrapper round-trip via LocalDb
    let db = migrated_test_db("check-in-coupling-store.db").await;
    db.execute_script(cairn_db::storage::TEST_PROJECT_SQL)
        .await
        .unwrap();
    let rec_a = db_store::get_or_insert_pending(
        &db,
        db_store::NewPendingEvaluation {
            key: CheckInRiskKey {
                project_id: "project".to_string(),
                head_sha: "head-a".to_string(),
                base_commit_sha: "base-same".to_string(),
            },
            evaluator_profile_id: "p1".to_string(),
            meta: CheckInEvalMeta::default(),
            preparer_version: PREPARER_VERSION.to_string(),
            calibrator_version: "uncalibrated".to_string(),
            answerer_model: "openrouter/liquid/d1.3-ultra".to_string(),
            scoring_mode: "flagged-files-only".to_string(),
            created_at_ms: 1,
        },
    )
    .await
    .unwrap()
    .id;
    let rec_b = db_store::get_or_insert_pending(
        &db,
        db_store::NewPendingEvaluation {
            key: CheckInRiskKey {
                project_id: "project".to_string(),
                head_sha: "head-b".to_string(),
                base_commit_sha: "base-same".to_string(),
            },
            evaluator_profile_id: "p1".to_string(),
            meta: CheckInEvalMeta::default(),
            preparer_version: PREPARER_VERSION.to_string(),
            calibrator_version: "uncalibrated".to_string(),
            answerer_model: "openrouter/liquid/d1.3-ultra".to_string(),
            scoring_mode: "flagged-files-only".to_string(),
            created_at_ms: 2,
        },
    )
    .await
    .unwrap()
    .id;

    for (id, d) in [(&rec_a, &delta_a), (&rec_b, &delta_b)] {
        db_store::mark_evaluation_complete(
            &db,
            db_store::CompletedEvaluationUpdate {
                id: id.clone(),
                calibrator_version: "uncalibrated".to_string(),
                arm0_finding_count: 0,
                arm0_findings_json: "[]".to_string(),
                p_compile: None,
                p_lint: None,
                p_test: None,
                p_joint: None,
                localized_crates_json: "[]".to_string(),
                localized_files_json: "[]".to_string(),
                modified_api_symbols_json: "[]".to_string(),
                reverse_importer_crates_json: "[]".to_string(),
                symbol_delta_json: Some(serde_json::to_string(d).unwrap()),
                scored_unit_count: 0,
                latency_ms: 5,
                cost_usd: None,
                completed_at_ms: 10,
            },
        )
        .await
        .unwrap();
    }

    let from_db = compute_structural_coupling_for_records(&db, &rec_a, &rec_b)
        .await
        .unwrap();
    assert_eq!(from_db, coupled);
}

#[tokio::test]
async fn calibrator_fallback_does_not_occupy_requested_calibrated_profile() {
    let (repo_dir, base_sha, head_sha) = build_fixture_repo();
    let db = setup_db_with_project("check-in-cal-profile.db", repo_dir.path()).await;

    // Request "platt-v2" before it exists in DB -> must fall back under `uncalibrated` profile.
    let svc = CheckInRiskService::with_custom_scorer(
        db.clone(),
        CheckInRiskSettings {
            answerer_model: Some("openrouter/liquid/d1.3-ultra".to_string()),
            calibrator_version: "platt-v2".to_string(),
            ..CheckInRiskSettings::default()
        },
        RecordingFakeScorer::ok(0.8, 0.1, 0.1),
    );
    let key = CheckInRiskKey {
        project_id: "proj1".to_string(),
        head_sha: head_sha.clone(),
        base_commit_sha: base_sha.clone(),
    };
    let id_uncal = svc
        .evaluate_check_in(key.clone(), CheckInEvalMeta::default())
        .await
        .unwrap();
    let row_uncal = wait_for_settled(&svc, &id_uncal).await;
    assert_eq!(row_uncal.calibrator_version, "uncalibrated");
    assert!(row_uncal.evaluator_profile_id.ends_with("|uncalibrated"));
    assert_eq!(row_uncal.p_joint, None);

    // Install matching "platt-v2" calibrator later -> same commit pair MUST re-evaluate
    // under a new calibrated RiskRecordId.
    let mut weights = BTreeMap::new();
    weights.insert("p_compile_max".to_string(), 2.0);
    let spec = JointCalibratorSpec {
        calibrator_version: "platt-v2".to_string(),
        answerer_model: "openrouter/liquid/d1.3-ultra".to_string(),
        preparer_version: Some(PREPARER_VERSION.to_string()),
        model: CalibratorModelSpec::LogisticPlatt {
            intercept: -0.5,
            weights,
        },
    };
    db_store::upsert_calibrator(
        &db,
        CheckInRiskCalibratorRow {
            calibrator_version: "platt-v2".to_string(),
            answerer_model: "openrouter/liquid/d1.3-ultra".to_string(),
            preparer_version: PREPARER_VERSION.to_string(),
            spec_json: serde_json::to_string(&spec).unwrap(),
            created_at_ms: 2000,
            active: true,
        },
    )
    .await
    .unwrap();

    let id_cal = svc
        .evaluate_check_in(key, CheckInEvalMeta::default())
        .await
        .unwrap();
    assert_ne!(id_cal, id_uncal);
    let row_cal = wait_for_settled(&svc, &id_cal).await;
    assert_eq!(row_cal.calibrator_version, "platt-v2");
    assert!(row_cal.evaluator_profile_id.ends_with("|platt-v2"));
    assert!(row_cal.p_joint.is_some());
}

#[test]
fn coupling_uses_source_qualified_importers_and_does_not_bleed_across_crates() {
    // PR A edits APIs in crate `a` (`Job`) AND crate `x` (`Other`), with verified
    // importer edge ONLY from `crates/b/src/consumer.rs` -> `crates/a/src/lib.rs`.
    let delta_a = CheckInSymbolDelta {
        base_commit_sha: "base1".to_string(),
        head_sha: "head-a".to_string(),
        edited_files: vec![
            "crates/a/src/lib.rs".to_string(),
            "crates/x/src/lib.rs".to_string(),
        ],
        edited_crates: vec!["a".to_string(), "x".to_string()],
        modified_api_symbols: vec![
            ModifiedApiSymbol {
                crate_name: "a".to_string(),
                source_path: "crates/a/src/lib.rs".to_string(),
                kind: "struct".to_string(),
                owner: None,
                name: "Job".to_string(),
            },
            ModifiedApiSymbol {
                crate_name: "x".to_string(),
                source_path: "crates/x/src/lib.rs".to_string(),
                kind: "struct".to_string(),
                owner: None,
                name: "Other".to_string(),
            },
        ],
        reverse_importer_files: vec!["crates/b/src/consumer.rs".to_string()],
        reverse_importer_crates: vec!["b".to_string(), "y".to_string()],
        file_crate_map: BTreeMap::from([
            ("crates/a/src/lib.rs".to_string(), "a".to_string()),
            ("crates/x/src/lib.rs".to_string(), "x".to_string()),
            ("crates/b/src/consumer.rs".to_string(), "b".to_string()),
        ]),
        reverse_importers_by_source_file: BTreeMap::from([(
            "crates/a/src/lib.rs".to_string(),
            vec!["crates/b/src/consumer.rs".to_string()],
        )]),
        reverse_importers_by_crate: BTreeMap::from([(
            "a".to_string(),
            vec!["crates/b/src/consumer.rs".to_string()],
        )]),
    };

    // PR B edits ONLY `crates/b/src/consumer.rs` (importing `a`, NOT `x`).
    let delta_b = CheckInSymbolDelta {
        base_commit_sha: "base1".to_string(),
        head_sha: "head-b".to_string(),
        edited_files: vec!["crates/b/src/consumer.rs".to_string()],
        edited_crates: vec!["b".to_string()],
        file_crate_map: BTreeMap::from([("crates/b/src/consumer.rs".to_string(), "b".to_string())]),
        ..CheckInSymbolDelta::default()
    };

    let coupling = compute_structural_coupling(&delta_a, &delta_b);
    assert_eq!(coupling.a_api_to_b_importers.len(), 1);
    assert_eq!(coupling.a_api_to_b_importers[0].symbol_name, "Job");
    assert_eq!(coupling.a_api_to_b_importers[0].source_crate, "a");
}

#[tokio::test]
async fn bucket_scoring_cancels_queued_buckets_on_early_error() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FailFastScorer {
        calls: AtomicUsize,
    }

    #[async_trait]
    impl CheckInRiskScorer for FailFastScorer {
        async fn score_unit(
            &self,
            unit: &RepSUnit,
            _answerer_model: &str,
            _timeout: Duration,
        ) -> Result<UnitScore, String> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if unit.prefix_key == "fail:1" {
                return Err("boom".to_string());
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
            Ok(UnitScore {
                unit_id: unit.unit_id.clone(),
                path: unit.path.clone(),
                crate_name: unit.crate_name.clone(),
                p_compile: 0.1,
                p_lint: 0.1,
                p_test: 0.1,
                latency_ms: 500,
                cost_usd: None,
                measured_by: MeasuredBy::Native,
            })
        }
    }

    let make_unit = |id: &str, pkey: &str| RepSUnit {
        unit_id: id.to_string(),
        path: id.to_string(),
        crate_name: pkey.to_string(),
        role: cairn_symbols::symbols::rust_arm0::RepSRole::Edited,
        prefix_key: pkey.to_string(),
        prefix: String::new(),
        suffix: String::new(),
        prefix_tokens: 1,
        suffix_tokens: 1,
        total_tokens: 2,
        has_arm0_findings: true,
        in_test_code: false,
    };

    // 4 separate buckets (> CROSS_BUCKET_CONCURRENCY=2), so queued buckets must never run
    // once bucket "fail:1" fails immediately.
    let arm0 = cairn_symbols::symbols::rust_arm0::Arm0Output {
        preparer_version: PREPARER_VERSION.to_string(),
        findings: Vec::new(),
        symbol_delta: CheckInSymbolDelta::default(),
        prefixes: BTreeMap::new(),
        units: vec![
            make_unit("u1", "fail:1"),
            make_unit("u2", "slow:2"),
            make_unit("u3", "queued:3"),
            make_unit("u4", "queued:4"),
        ],
        edited_rust_files: 4,
        edited_rust_lines: 4,
        untouched_flagged_files: 0,
    };

    let scorer = Arc::new(FailFastScorer {
        calls: AtomicUsize::new(0),
    });
    let res = scorer::score_and_localize(
        &arm0,
        &CheckInRiskSettings {
            scoring_mode: CheckInScoringMode::AllEditedAndFlagged,
            ..CheckInRiskSettings::default()
        },
        "openrouter/liquid/d1.3-ultra",
        scorer.clone(),
        &UncalibratedCalibrator,
    )
    .await;
    assert!(res.is_err());

    // Wait briefly and confirm queued buckets did NOT keep issuing requests after error.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let total_calls = scorer.calls.load(Ordering::SeqCst);
    assert!(
        total_calls <= 2,
        "expected queued buckets to be cancelled on early error, got {total_calls} calls"
    );
}

#[tokio::test]
async fn cargo_only_change_populates_symbol_delta_without_rust_scoring_units() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    git(root, &["init", "-b", "main"]);
    write_file(
        root,
        "Cargo.toml",
        "[workspace]\nmembers = [\"crates/crate_a\"]\n",
    );
    write_file(
        root,
        "crates/crate_a/Cargo.toml",
        "[package]\nname = \"crate-a\"\nversion = \"0.1.0\"\n",
    );
    write_file(root, "crates/crate_a/src/lib.rs", "pub fn ok() {}\n");
    git(root, &["add", "."]);
    git(root, &["commit", "-m", "base"]);
    let base_sha = git(root, &["rev-parse", "HEAD"]);

    // Cargo-only edit: add a feature flag in crates/crate_a/Cargo.toml.
    write_file(
        root,
        "crates/crate_a/Cargo.toml",
        "[package]\nname = \"crate-a\"\nversion = \"0.1.0\"\n\n[features]\nfast = []\n",
    );
    git(root, &["add", "."]);
    git(root, &["commit", "-m", "cargo-only feature"]);
    let head_sha = git(root, &["rev-parse", "HEAD"]);

    let db = setup_db_with_project("check-in-cargo-only.db", root).await;
    let fake = RecordingFakeScorer::ok(0.5, 0.5, 0.5);
    let svc =
        CheckInRiskService::with_custom_scorer(db, CheckInRiskSettings::default(), fake.clone());
    let id = svc
        .evaluate_check_in(
            CheckInRiskKey {
                project_id: "proj1".to_string(),
                head_sha,
                base_commit_sha: base_sha.clone(),
            },
            CheckInEvalMeta::default(),
        )
        .await
        .unwrap();
    let row = wait_for_settled(&svc, &id).await;
    assert_eq!(row.status, CheckInEvalStatus::Complete);
    assert_eq!(row.scored_unit_count, 0);
    assert!(fake.seen_units().is_empty());

    let delta: CheckInSymbolDelta =
        serde_json::from_str(row.symbol_delta_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        delta.edited_files,
        vec!["crates/crate_a/Cargo.toml".to_string()]
    );
    assert_eq!(delta.edited_crates, vec!["crate_a".to_string()]);
    assert_eq!(
        delta
            .file_crate_map
            .get("crates/crate_a/Cargo.toml")
            .map(String::as_str),
        Some("crate_a")
    );

    // Coupling against another PR editing the same manifest or crate must be non-zero.
    let other_delta = CheckInSymbolDelta {
        base_commit_sha: base_sha,
        head_sha: "other-head".to_string(),
        edited_files: vec!["crates/crate_a/Cargo.toml".to_string()],
        edited_crates: vec!["crate_a".to_string()],
        file_crate_map: BTreeMap::from([(
            "crates/crate_a/Cargo.toml".to_string(),
            "crate_a".to_string(),
        )]),
        ..CheckInSymbolDelta::default()
    };
    let coupling = compute_structural_coupling(&delta, &other_delta);
    assert_eq!(coupling.validity, CouplingValidity::ExactBase);
    assert!(coupling.score > 0.0);
    assert_eq!(
        coupling.shared_edited_files,
        vec!["crates/crate_a/Cargo.toml".to_string()]
    );
    assert_eq!(coupling.shared_edited_crates, vec!["crate_a".to_string()]);
}

#[tokio::test]
async fn preparer_to_coupling_end_to_end_prevents_substring_bleed_across_crates() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    git(root, &["init", "-b", "main"]);
    write_file(
        root,
        "Cargo.toml",
        "[workspace]\nmembers = [\"crates/crate_a\", \"crates/crate_x\", \"crates/crate_b\"]\n",
    );
    write_file(
        root,
        "crates/crate_a/Cargo.toml",
        "[package]\nname = \"crate-a\"\nversion = \"0.1.0\"\n",
    );
    write_file(
        root,
        "crates/crate_a/src/lib.rs",
        "pub struct RemoteConfig { pub a: u32 }\n",
    );
    write_file(
        root,
        "crates/crate_x/Cargo.toml",
        "[package]\nname = \"crate-x\"\nversion = \"0.1.0\"\n",
    );
    write_file(
        root,
        "crates/crate_x/src/lib.rs",
        "pub struct Config { pub x: u32 }\n",
    );
    write_file(
        root,
        "crates/crate_b/Cargo.toml",
        "[package]\nname = \"crate-b\"\nversion = \"0.1.0\"\n\n[dependencies]\ncrate-a = { path = \"../crate_a\" }\ncrate-x = { path = \"../crate_x\" }\n",
    );
    write_file(
        root,
        "crates/crate_b/src/lib.rs",
        "use crate_a::RemoteConfig;\npub fn build_cfg() -> RemoteConfig { RemoteConfig { a: 1 } }\n",
    );
    git(root, &["add", "."]);
    git(root, &["commit", "-m", "base"]);
    let base_sha = git(root, &["rev-parse", "HEAD"]);

    // PR A edits both crate_a::RemoteConfig and crate_x::Config.
    write_file(
        root,
        "crates/crate_a/src/lib.rs",
        "pub struct RemoteConfig { pub a: u32, pub b: u32 }\n",
    );
    write_file(
        root,
        "crates/crate_x/src/lib.rs",
        "pub struct Config { pub x: u32, pub y: u32 }\n",
    );
    git(root, &["add", "."]);
    git(root, &["commit", "-m", "pr-a"]);
    let head_a = git(root, &["rev-parse", "HEAD"]);

    // PR B (from same base) edits ONLY crate_b/src/lib.rs (consumer of crate_a::RemoteConfig).
    git(root, &["checkout", "-b", "pr-b", &base_sha]);
    write_file(
        root,
        "crates/crate_b/src/lib.rs",
        "use crate_a::RemoteConfig;\npub fn build_cfg() -> RemoteConfig { RemoteConfig { a: 99 } }\n",
    );
    git(root, &["add", "."]);
    git(root, &["commit", "-m", "pr-b"]);
    let head_b = git(root, &["rev-parse", "HEAD"]);

    let db = setup_db_with_project("check-in-e2e-coupling.db", root).await;
    let prep_a = snapshot::prepare_check_in_snapshot(
        &db,
        root.to_path_buf(),
        "proj1",
        &base_sha,
        &head_a,
        cairn_symbols::symbols::rust_arm0::Arm0Config::default(),
    )
    .await
    .unwrap();
    let prep_b = snapshot::prepare_check_in_snapshot(
        &db,
        root.to_path_buf(),
        "proj1",
        &base_sha,
        &head_b,
        cairn_symbols::symbols::rust_arm0::Arm0Config::default(),
    )
    .await
    .unwrap();

    let coupling =
        compute_structural_coupling(&prep_a.arm0.symbol_delta, &prep_b.arm0.symbol_delta);
    assert_eq!(coupling.validity, CouplingValidity::ExactBase);
    assert_eq!(
        coupling.a_api_to_b_importers.len(),
        1,
        "expected only crate_a::RemoteConfig hit, got {:?}",
        coupling.a_api_to_b_importers
    );
    assert_eq!(coupling.a_api_to_b_importers[0].symbol_name, "RemoteConfig");
    assert_eq!(coupling.a_api_to_b_importers[0].source_crate, "crate_a");
}

#[tokio::test]
async fn unverified_method_call_does_not_create_directional_api_coupling() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    git(root, &["init", "-b", "main"]);

    write_file(
        root,
        "Cargo.toml",
        "[workspace]\nmembers = [\"crates/crate_x\", \"crates/crate_b\"]\nresolver = \"2\"\n",
    );
    write_file(
        root,
        "crates/crate_x/Cargo.toml",
        "[package]\nname = \"crate-x\"\nversion = \"0.1.0\"\n",
    );
    write_file(
        root,
        "crates/crate_x/src/lib.rs",
        "pub struct Client;\nimpl Client { pub fn rebalance_queue(&self) {} }\n",
    );
    write_file(
        root,
        "crates/crate_b/Cargo.toml",
        "[package]\nname = \"crate-b\"\nversion = \"0.1.0\"\n\n[dependencies]\ncrate-x = { path = \"../crate_x\" }\n",
    );
    write_file(
        root,
        "crates/crate_b/src/lib.rs",
        "struct Local;\nimpl Local { fn rebalance_queue(&self) {} }\npub fn run() { let l = Local; l.rebalance_queue(); }\n",
    );
    git(root, &["add", "."]);
    git(root, &["commit", "-m", "base"]);
    let base_sha = git(root, &["rev-parse", "HEAD"]);

    // Single-crate PR A edits ONLY crate_x::Client::rebalance_queue (0 -> 1 args).
    write_file(
        root,
        "crates/crate_x/src/lib.rs",
        "pub struct Client;\nimpl Client { pub fn rebalance_queue(&self, _force: bool) {} }\n",
    );
    git(root, &["add", "."]);
    git(root, &["commit", "-m", "pr-a"]);
    let head_a = git(root, &["rev-parse", "HEAD"]);

    // PR B edits crate_b/src/lib.rs (which has no `use crate_x::...`, only `local.rebalance_queue()`).
    git(root, &["checkout", "-b", "pr-b", &base_sha]);
    write_file(
        root,
        "crates/crate_b/src/lib.rs",
        "struct Local;\nimpl Local { fn rebalance_queue(&self) {} }\npub fn run() { let l = Local; l.rebalance_queue(); }\npub fn extra() {}\n",
    );
    git(root, &["add", "."]);
    git(root, &["commit", "-m", "pr-b"]);
    let head_b = git(root, &["rev-parse", "HEAD"]);

    let db = setup_db_with_project("check-in-method-heuristic.db", root).await;
    let prep_a = snapshot::prepare_check_in_snapshot(
        &db,
        root.to_path_buf(),
        "proj1",
        &base_sha,
        &head_a,
        cairn_symbols::symbols::rust_arm0::Arm0Config::default(),
    )
    .await
    .unwrap();
    let prep_b = snapshot::prepare_check_in_snapshot(
        &db,
        root.to_path_buf(),
        "proj1",
        &base_sha,
        &head_b,
        cairn_symbols::symbols::rust_arm0::Arm0Config::default(),
    )
    .await
    .unwrap();

    // Heuristic omission candidate is kept for Arm-0 scoring, with no directional provenance.
    let heuristic_hits: Vec<_> = prep_a
        .arm0
        .findings
        .iter()
        .filter(|f| f.path == "crates/crate_b/src/lib.rs" && f.code == "omission_call_arity")
        .collect();
    assert_eq!(heuristic_hits.len(), 1);
    assert!(heuristic_hits[0].origin_source_path.is_none());
    assert!(heuristic_hits[0].origin_crate_name.is_none());
    assert!(prep_a.arm0.symbol_delta.reverse_importer_files.is_empty());

    // Coupling MUST NOT report a directional API hit from crate_x to crate_b.
    let coupling =
        compute_structural_coupling(&prep_a.arm0.symbol_delta, &prep_b.arm0.symbol_delta);
    assert_eq!(coupling.validity, CouplingValidity::ExactBase);
    assert!(
        coupling.a_api_to_b_importers.is_empty(),
        "unverified method call heuristic must not produce directional API hit: {:?}",
        coupling.a_api_to_b_importers
    );

    // Flat reverse_importer_files alone (without source-qualified maps) must not promote either.
    let mut flat_only = prep_a.arm0.symbol_delta.clone();
    flat_only.reverse_importer_files = vec!["crates/crate_b/src/lib.rs".to_string()];
    let flat_coupling = compute_structural_coupling(&flat_only, &prep_b.arm0.symbol_delta);
    assert!(flat_coupling.a_api_to_b_importers.is_empty());
}
