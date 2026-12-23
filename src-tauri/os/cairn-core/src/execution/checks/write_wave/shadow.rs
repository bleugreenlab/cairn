use std::time::{Duration, Instant};

use cairn_codec::objects::{ObjectReadLimits, ObjectStore};
use cairn_core_base::storage::{run_db_blocking, LocalDb};
use cairn_db::turso::params;
use cairn_domain::decision::{
    DecisionAnswer, DecisionOption, DecisionQuestion, QuestionKind, SegmentSource,
};
use cairn_impact::{shadow_context, shadow_unit, BranchChange};
use instinct_ir_core::{Calibration, Decision, ModelScores, BRIDGE_TOKEN_IDS};
use tokio::sync::Semaphore;

use crate::config::project_settings::{parse_project_settings, untrusted_checkout};
use crate::config::project_source::{resolve, Revision};
use crate::config::project_source_context::ProjectSourceContext;
use crate::config::tree_readers::ObjectRepoTree;
use crate::orchestrator::decide::{DecideRequest, DecisionFailure};
use crate::orchestrator::Orchestrator;
use crate::runs::branch::BranchResolution;

use super::RunContext;

const CODEC: &str = "midloop_k322_v2";
const FRAME: &str = "frame/2.4";
const POINT: &str = "recall_95";
const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_UNITS: usize = 12;
static SLOTS: Semaphore = Semaphore::const_new(2);

pub(super) fn start(
    orch: &Orchestrator,
    run: &RunContext,
    branch: &BranchResolution,
    commit: &str,
) {
    if run.project_id != branch.project_id {
        return;
    }
    let started = Instant::now();
    let deadline = started + TIMEOUT;
    try_spawn(&SLOTS, deadline, || {
        let (orch, run) = (orch.clone(), run.clone());
        let branch = BranchResolution {
            commit_id: commit.to_string(),
            ..branch.clone()
        };
        move || {
            score_sealed(&orch, &run, &branch, started, deadline, |project, model| {
                orch.resident_shadow_offer(project, model, CODEC, FRAME)
            })
        }
    });
}

fn try_spawn<F>(slots: &'static Semaphore, deadline: Instant, prepare: impl FnOnce() -> F) -> bool
where
    F: FnOnce() + Send + 'static,
{
    let Ok(permit) = slots.try_acquire() else {
        return false;
    };
    let work = prepare();
    cairn_common::task::spawn(async move {
        let mut worker = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            if Instant::now() < deadline {
                work();
            }
        });
        if tokio::time::timeout_at(deadline.into(), &mut worker)
            .await
            .is_err()
        {
            worker.abort();
        }
    });
    true
}

fn score_sealed(
    orch: &Orchestrator,
    run: &RunContext,
    branch: &BranchResolution,
    started: Instant,
    deadline: Instant,
    find_offer: impl FnOnce(&str, &str) -> Option<cairn_models::interface::SelectedOffer>,
) {
    let Ok(db) = run_db_blocking(|| async {
        cairn_core_base::routing::owning_db_for_job(&orch.db, &run.job_id)
            .await
            .map_err(|error| error.to_string())
    }) else {
        return;
    };
    let Ok(config) = ProjectSourceContext::load_blocking(&db, &branch.project_id) else {
        return;
    };
    let source = config.source();
    if untrusted_checkout(&source).is_some() {
        return;
    }
    let reader = ObjectRepoTree {
        repo: branch.object_repository_path.clone(),
    };
    let Some(shadow) = resolve(
        &source,
        Revision::At {
            commit: &branch.default_commit_id,
            reader: &reader,
        },
    )
    .ok()
    .and_then(|resolved| resolved.bytes)
    .and_then(|bytes| String::from_utf8(bytes).ok())
    .and_then(|yaml| parse_project_settings(&yaml).ok())
    .and_then(|(settings, _)| settings.instinct_shadow) else {
        return;
    };
    let model = shadow.model.id();
    let Some(offer) = find_offer(&branch.project_id, model) else {
        return;
    };
    let Ok(crate::projects::impact::ImpactView::Ready { graph, .. }) =
        run_db_blocking(|| crate::projects::impact::current(orch, &db, &branch.project_id))
    else {
        return;
    };
    let Some(base) = comparison_fork(branch, &branch.default_commit_id, deadline) else {
        return;
    };
    if base == branch.commit_id {
        return;
    }
    let overlay_fork = if graph.commit() == branch.default_commit_id {
        base.clone()
    } else {
        let Some(fork) = comparison_fork(branch, graph.commit(), deadline) else {
            return;
        };
        fork
    };
    let Ok(store) = ObjectStore::new(&branch.object_repository_path, None) else {
        return;
    };
    let limits = ObjectReadLimits {
        deadline,
        ..ObjectReadLimits::default()
    };
    let Ok(tree) = store.commit_root_tree(&branch.commit_id, &limits) else {
        return;
    };
    let mut row = Prediction::default();
    let change = BranchChange {
        store: &store,
        fork: &base,
        tip: &branch.commit_id,
    };
    let visible = crate::projects::impact::readable(orch, &branch.object_repository_path);
    let measured = shadow_context(&graph, change, &overlay_fork, &visible, deadline)
        .map_err(|_| MeasureFailure::Invalid("could not assemble sealed context"))
        .and_then(|context| {
            measure(
                context,
                change,
                (&offer.model, &offer.provider),
                deadline,
                &mut row,
                |request| {
                    orch.decide_shadow_blocking(&branch.project_id, &offer, request, deadline)
                },
            )
        });
    if row.cache != cairn_models::decide::segments::SegmentStats::default() {
        orch.persist_shadow_segment_ids();
    }
    if Instant::now() >= deadline {
        row.status = "timeout";
        row.note = Some("scoring deadline exceeded");
    } else {
        match measured {
            Ok(()) => {}
            Err(MeasureFailure::Unavailable) => return,
            Err(MeasureFailure::Invalid(note)) => {
                row.status = "error";
                row.note = Some(note);
            }
        }
    }
    let revision = PredictionRevision {
        branch,
        base: &base,
        tree: &tree,
    };
    let _ = run_db_blocking(|| row.save(&db, run, revision, model, started));
}

fn comparison_fork(branch: &BranchResolution, from: &str, deadline: Instant) -> Option<String> {
    let remaining = deadline.checked_duration_since(Instant::now())?;
    run_db_blocking(|| async {
        cairn_vcs::history::ancestry(
            &branch.repository_path,
            from,
            &branch.commit_id,
            0,
            remaining,
        )
        .await
        .map(|history| history.merge_base)
        .map_err(|error| error.to_string())
    })
    .ok()
    .flatten()
}

#[derive(Default)]
struct Prediction {
    preflight: Option<i64>,
    preflight_state: Option<&'static str>,
    preflight_unjudged: Option<i64>,
    preflight_truncated: Option<bool>,
    edited: usize,
    eligible: usize,
    candidates: usize,
    segments: usize,
    cache: cairn_models::decide::segments::SegmentStats,
    raw: Option<f64>,
    uncertainty: Option<f64>,
    calibrated: Option<f64>,
    band: Option<&'static str>,
    units: Vec<serde_json::Value>,
    status: &'static str,
    note: Option<&'static str>,
}

enum MeasureFailure {
    Unavailable,
    Invalid(&'static str),
}

fn measure(
    context: cairn_impact::ShadowContext,
    change: BranchChange<'_>,
    (model, provider): (&str, &str),
    deadline: Instant,
    row: &mut Prediction,
    mut decide: impl FnMut(
        &DecideRequest,
    ) -> Result<
        (
            cairn_domain::decision::Decision,
            cairn_models::decide::segments::SegmentStats,
        ),
        DecisionFailure,
    >,
) -> Result<(), MeasureFailure> {
    use MeasureFailure::Invalid;

    row.edited = context.edited_file_count;
    row.eligible = context.eligible_file_count;
    row.preflight_state = Some(match context.preflight {
        cairn_impact::Preflight::Checked {
            findings,
            unjudged,
            truncated,
        } => {
            row.preflight = Some(findings.len() as i64);
            row.preflight_unjudged = Some(unjudged as i64);
            row.preflight_truncated = Some(truncated);
            "checked"
        }
        cairn_impact::Preflight::NotApplicable => "not_applicable",
        cairn_impact::Preflight::NotRun { .. } => "not_run",
    });
    row.candidates = context.candidate_file_count;
    row.segments = context.segments.len();
    if context.segments.is_empty() {
        row.status = "empty_candidates";
        row.band = Some("refer");
        return Ok(());
    }
    let Some(Calibration::Instinct1(preset)) = Calibration::preset(model) else {
        return Err(Invalid("frozen model preset unavailable"));
    };
    let segments: Vec<_> = context
        .segments
        .into_iter()
        .map(|segment| SegmentSource {
            content: segment.content,
            path: segment.path,
        })
        .collect();
    let mut scores = Vec::new();
    let mut refused_unit = false;
    let mounted: std::collections::BTreeSet<_> = segments
        .iter()
        .map(|segment| segment.path.as_str())
        .collect();
    let mut units: Vec<_> = context.edited.iter().collect();
    units.sort_by_key(|path| (!mounted.contains(path.as_str()), *path));
    for path in units.into_iter().take(MAX_UNITS) {
        if Instant::now() >= deadline {
            return Err(Invalid("scoring deadline exceeded"));
        }
        let Some(prompt) = shadow_unit(change, path, deadline) else {
            continue;
        };
        let question = "Based strictly on the mounted context, does this change fail compilation?";
        let request = DecideRequest {
            model: Some(model.into()),
            provider: Some(provider.into()),
            input: frame_body(&prompt),
            questions: vec![DecisionQuestion {
                name: "verdict".into(),
                instructions: question.into(),
                kind: QuestionKind::Choice {
                    options: ["YES", "NO", "UNKNOWN"]
                        .into_iter()
                        .map(|value| DecisionOption {
                            value: value.into(),
                            description: None,
                            address: None,
                            revision: None,
                        })
                        .collect(),
                    source: None,
                    top_k: None,
                },
                adapter: None,
            }],
            requirements: Default::default(),
            segments: segments.clone(),
            segment_codec: Some(CODEC.into()),
            segment_frame: Some(FRAME.into()),
            images: Vec::new(),
            adapter: None,
        };
        let (decision, stats) = match decide(&request) {
            Ok(result) => result,
            Err(DecisionFailure::Unanswerable(_)) if scores.is_empty() => {
                return Err(MeasureFailure::Unavailable);
            }
            Err(_) if scores.is_empty() => {
                return Err(Invalid("resident model did not return a score"));
            }
            Err(_) => break,
        };
        row.cache.add(stats);
        let [DecisionAnswer::Choice { probabilities, .. }] = decision.answers.as_slice() else {
            refused_unit = true;
            continue;
        };
        let probability = |value: &str| {
            probabilities
                .iter()
                .find(|item| item.value.eq_ignore_ascii_case(value))
                .map(|item| item.probability)
        };
        let (Some(yes), Some(no), Some(unknown)) = (
            probability("YES"),
            probability("NO"),
            probability("UNKNOWN"),
        ) else {
            refused_unit = true;
            continue;
        };
        let score = ModelScores {
            yes,
            no,
            unknown,
            eligible: true,
        };
        if score.validate().is_err() {
            refused_unit = true;
            continue;
        }
        let calibrated = preset
            .unit_probability(&score)
            .map_err(|_| Invalid("unit calibration failed"))?;
        row.units.push(serde_json::json!({
            "path": path,
            "language": std::path::Path::new(path).extension().and_then(|ext| ext.to_str()),
            "is_edited_file": true,
            "p_yes": score.yes, "p_no": score.no, "p_unk": score.unknown,
            "calibrated_p_unit": calibrated,
        }));
        scores.push(score);
    }
    if scores.is_empty() {
        if refused_unit {
            return Err(Invalid("model did not return a complete unit distribution"));
        }
        row.status = "empty_candidates";
        row.band = Some("refer");
        return Ok(());
    }
    calibrate(row, &preset, &scores)?;
    if scores.len() < row.eligible {
        row.status = "partial";
        row.band = Some("refer");
    }
    Ok(())
}

fn calibrate(
    row: &mut Prediction,
    preset: &instinct_ir_core::Instinct1Calibrator,
    scores: &[ModelScores],
) -> Result<(), MeasureFailure> {
    let calibrated = preset
        .pr(scores, Some(POINT))
        .map_err(|_| MeasureFailure::Invalid("PR calibration failed"))?;
    row.raw = scores.iter().map(|score| score.yes).reduce(f64::max);
    row.uncertainty =
        Some(scores.iter().map(|score| score.unknown).sum::<f64>() / scores.len() as f64);
    row.calibrated = calibrated.p_fail;
    row.band = Some(match calibrated.decision {
        Decision::Alert => "alert",
        Decision::Clear => "clear",
        Decision::Refer => "refer",
    });
    row.status = "scored";
    Ok(())
}

struct PredictionRevision<'a> {
    branch: &'a BranchResolution,
    base: &'a str,
    tree: &'a str,
}

impl Prediction {
    async fn save(
        &self,
        db: &LocalDb,
        run: &RunContext,
        revision: PredictionRevision<'_>,
        model: &str,
        started: Instant,
    ) -> Result<(), String> {
        let PredictionRevision { branch, base, tree } = revision;
        let units = serde_json::to_string(&self.units).map_err(|error| error.to_string())?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|error| error.to_string())?
            .as_millis() as i64;
        let scored = matches!(self.status, "scored" | "partial");
        db.execute(
            "INSERT INTO instinct_shadow_predictions
             (project_id, commit_sha, base_sha, tree_hash, branch, job_id, run_id, model_id,
              segment_codec, segment_frame, calibrator_preset, operating_point, scoring_version,
              static_preflight_count, candidate_file_count, segment_count, segment_cache_hits, segment_cache_misses, raw_p_max, mean_p_unk,
              calibrated_p_pr, decision_band, latency_ms, units_json, status, error_note, created_at,
              edited_file_count, omitted_unit_count, static_preflight_state,
              static_preflight_unjudged, static_preflight_truncated)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?8,?11,1,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26,?27,?28,?29,?30)
             ON CONFLICT(project_id, commit_sha, model_id) DO NOTHING",
            params![
                branch.project_id.as_str(), branch.commit_id.as_str(), base,
                tree, branch.rev.as_str(), run.job_id.as_str(), run.run_id.as_str(), model,
                CODEC, FRAME, POINT, self.preflight, self.candidates as i64, self.segments as i64,
                if scored { Some((self.cache.checked_hits + self.cache.server_hits) as i64) } else { None },
                if scored { Some(self.cache.built as i64) } else { None },
                if scored { self.raw } else { None },
                if scored { self.uncertainty } else { None },
                if scored { self.calibrated } else { None },
                if scored || self.status == "empty_candidates" { self.band } else { None },
                started.elapsed().as_millis() as i64, units, self.status, self.note, now,
                self.edited as i64, self.eligible.saturating_sub(self.units.len()) as i64,
                self.preflight_state, self.preflight_unjudged, self.preflight_truncated,
            ],
        )
        .await
        .map_err(|error| error.to_string())?;
        Ok(())
    }
}

fn frame_body(prompt: &str) -> String {
    use std::fmt::Write as _;

    let mut body = String::new();
    for id in BRIDGE_TOKEN_IDS {
        write!(body, "<|unused_{id}|>").expect("writing to a string cannot fail");
    }
    body.push_str(prompt);
    body
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::jj::tests::{git, git_stdout};

    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn disabled_or_unavailable_shadow_never_writes_a_prediction_or_loads_a_model() {
        use cairn_core_base::storage::RowExt;

        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path();
        git(repo, &["init", "-q", "-b", "main"]);
        git(repo, &["config", "user.name", "Fixture"]);
        git(repo, &["config", "user.email", "fixture@example.invalid"]);
        use super::super::super::write_check_stack_headroom::commit;
        let disabled = commit(repo, &[(".cairn/config.yaml", "{}\n")], "disabled");
        let enabled = commit(
            repo,
            &[(".cairn/config.yaml", "instinctShadow: {}\n")],
            "enabled",
        );
        let tip = commit(repo, &[("agent.rs", "fn agent() {}\n")], "agent edit");
        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        for sql in [
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws','w',1,1)",
            "INSERT INTO jobs(id, project_id, branch, status, created_at, updated_at)
                 VALUES ('job','proj','agent/feature','running',1,1)",
            "INSERT INTO runs(id, project_id, job_id, created_at, updated_at)
                 VALUES ('run','proj','job',1,1)",
        ] {
            if sql.starts_with("INSERT INTO jobs") {
                orch.db.local.execute(
                    "INSERT INTO projects(id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES ('proj','ws','P','p',?1,'main',1,1)",
                    (repo.to_string_lossy().into_owned(),),
                ).await.unwrap();
            }
            orch.db.local.execute(sql, ()).await.unwrap();
        }
        crate::projects::library_trust::trust_for_test(&orch.db.local, "proj").await;
        let repo = repo.to_path_buf();
        let worker = orch.clone();
        tokio::task::spawn_blocking(move || {
            let run = RunContext {
                run_id: "run".into(),
                job_id: "job".into(),
                exec_seq: None,
                issue_id: None,
                issue_number: None,
                thread_id: None,
                project_id: "proj".into(),
                project_key: "p".into(),
                job_name: None,
                agent_config_id: None,
            };
            let mut branch = BranchResolution {
                project_id: "proj".into(),
                repository_path: repo.clone(),
                object_repository_path: repo,
                rev: "agent/feature".into(),
                commit_id: tip,
                default_commit_id: disabled,
                default_branch: "main".into(),
            };
            let started = Instant::now();
            score_sealed(
                &worker,
                &run,
                &branch,
                started,
                started + TIMEOUT,
                |_, _| panic!("disabled project must not look for a model"),
            );
            branch.default_commit_id = enabled;
            let mut looked = false;
            score_sealed(
                &worker,
                &run,
                &branch,
                started,
                started + TIMEOUT,
                |project, model| {
                    looked = true;
                    worker.resident_shadow_offer(project, model, CODEC, FRAME)
                },
            );
            assert!(looked, "the trusted base opt-in reaches offer selection");
        })
        .await
        .unwrap();
        for query in [
            "SELECT COUNT(*) FROM instinct_shadow_predictions",
            "SELECT COUNT(*) FROM inference_requests",
        ] {
            assert_eq!(
                orch.db
                    .local
                    .query_one(query, (), |row| row.i64(0))
                    .await
                    .unwrap(),
                0
            );
        }
    }

    const EXPECTED_BRIDGE: &str =
        "<|unused_200053|><|unused_200054|><|unused_200055|><|unused_200056|>";

    struct ScoringComplete {
        expected_prompt: String,
        requests: std::sync::atomic::AtomicUsize,
    }

    impl cairn_models::interface::complete::Complete for ScoringComplete {
        fn complete(
            &self,
            call: cairn_models::interface::complete::CompletionCall<'_>,
        ) -> Result<
            cairn_models::interface::complete::CompletionReply,
            cairn_models::interface::complete::CompletionError,
        > {
            use cairn_models::interface::complete::{CompletionReply, CompletionWire};
            use serde_json::json;
            let seq = self
                .requests
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            match call.wire {
                CompletionWire::Segments(_) => {
                    assert_eq!(call.body["codec"], CODEC);
                    assert_eq!(call.body["frame"], FRAME);
                    assert_eq!(call.body["path"], "large.ts");
                    assert!(!call.body["content"]
                        .as_str()
                        .unwrap()
                        .starts_with("\n// === FILE:"));
                    Ok(CompletionReply::Segment(
                        serde_json::from_value(json!({
                            "segment": format!("seg-{seq}"), "built": true
                        }))
                        .unwrap(),
                    ))
                }
                CompletionWire::SystemOne(_) => {
                    let prompt = call.body["state"]["text"].as_str().unwrap();
                    assert_eq!(prompt, self.expected_prompt);
                    assert!(!prompt.contains("does this change fail compilation?"));
                    assert!(!prompt.strip_prefix(EXPECTED_BRIDGE).unwrap().contains("<|"));
                    assert_eq!(call.body["state"]["frame"], FRAME);
                    Ok(CompletionReply::SystemOne(
                        serde_json::from_value(json!({
                            "answers": {
                                "verdict": {"type": "choice", "choice": "YES",
                                    "probabilities": {"YES": 0.8, "NO": 0.1, "UNKNOWN": 0.1}}
                            }
                        }))
                        .unwrap(),
                    ))
                }
                _ => panic!("unexpected shadow wire"),
            }
        }
    }

    #[test]
    #[serial_test::serial(jj)]
    fn fork_context_excludes_main_only_edits_and_keeps_small_hunks_in_large_files() {
        let Some(jj_bin) = cairn_core_base::jj::tests::jj_bin() else {
            return;
        };
        let home = tempfile::tempdir().unwrap();
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path();
        git(repo, &["init", "-q", "-b", "main"]);
        git(repo, &["config", "user.name", "Fixture"]);
        git(repo, &["config", "user.email", "fixture@example.invalid"]);
        let large: String = (0..750)
            .map(|line| format!("export const value_{line} = {line};\n"))
            .collect();
        assert!(large.len() > 16 * 1024);
        let base = super::super::super::write_check_stack_headroom::commit(
            repo,
            &[("large.ts", &large)],
            "base",
        );
        git(repo, &["checkout", "-q", "-b", "agent"]);
        let edited = large.replace("value_400 = 400", "value_400 = 401");
        let tip = super::super::super::write_check_stack_headroom::commit(
            repo,
            &[("large.ts", &edited)],
            "agent edit",
        );
        git(repo, &["checkout", "-q", "main"]);
        let main = super::super::super::write_check_stack_headroom::commit(
            repo,
            &[("main_only.ts", "export const main = 1;\n")],
            "main advance",
        );
        assert_eq!(git_stdout(repo, &["rev-parse", "HEAD"]), main);
        let graph = cairn_impact::ImpactGraph::build(repo, &main).unwrap();
        let jj = cairn_core_base::jj::environment(&jj_bin, home.path());
        let coordinates =
            cairn_core_base::jj::coordinate_repository(&jj, home.path(), repo).unwrap();
        let branch = BranchResolution {
            project_id: "p".into(),
            repository_path: coordinates,
            object_repository_path: repo.to_path_buf(),
            rev: "agent".into(),
            commit_id: tip,
            default_commit_id: main,
            default_branch: "main".into(),
        };
        let deadline = Instant::now() + Duration::from_secs(15);
        let fork = comparison_fork(&branch, &branch.default_commit_id, deadline).unwrap();
        assert_eq!(fork, base);
        let store = ObjectStore::new(repo, None).unwrap();
        let change = BranchChange {
            store: &store,
            fork: &fork,
            tip: &branch.commit_id,
        };
        let context = shadow_context(&graph, change, &fork, &|_| true, deadline).unwrap();
        assert_eq!(context.edited_file_count, 1);
        assert_eq!(
            context
                .edited
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["large.ts"]
        );
        assert!(context
            .segments
            .iter()
            .all(|segment| segment.path != "main_only.ts"));
        let prompt = shadow_unit(change, "large.ts", deadline).unwrap();
        assert!(prompt.starts_with("SUBJECT: value_400 (compile-fails/1)\nDIFF (large.ts:"));
        assert!(prompt.contains("-export const value_400 = 400;\n+export const value_400 = 401;"));
        assert!(shadow_unit(change, "main_only.ts", deadline).is_none());
        let mut row = Prediction::default();
        let complete = ScoringComplete {
            expected_prompt: format!("{EXPECTED_BRIDGE}{prompt}"),
            requests: Default::default(),
        };
        let (model, provider) = ("bglab/instinct-c1-oQ4e", "inference");
        assert!(measure(
            context,
            change,
            (model, provider),
            deadline,
            &mut row,
            |request| {
                use cairn_models::interface::decide::{DecisionCall, DecisionRoute};
                use cairn_models::types::decision::{DecideCapabilities, MeasuredBy};
                let route = DecisionRoute::SystemOne {
                    endpoint: cairn_models::wire::decisions::http::DecisionsEndpoint {
                        provider_name: "Cairn inference".into(),
                        backend_key: provider.into(),
                        url: "http://localhost/v1/systemone".into(),
                        headers: vec![],
                        context_limits: None,
                        extras: Default::default(),
                        withdrawal: None,
                    },
                    capabilities: DecideCapabilities {
                        supports_segments: true,
                        segment_codecs: vec![CODEC.into()],
                        segment_frames: vec![FRAME.into()],
                        ..DecideCapabilities::measured(MeasuredBy::Logprobs)
                    },
                };
                let stats = std::cell::Cell::default();
                cairn_models::decide::decide(
                    &complete,
                    DecisionCall {
                        segments: &request.segments,
                        segment_codec: request.segment_codec.as_deref(),
                        segment_frame: request.segment_frame.as_deref(),
                        segment_stats: Some(&stats),
                        ..DecisionCall::new(
                            &route,
                            model,
                            &request.input,
                            &request.questions,
                            TIMEOUT,
                        )
                    },
                )
                .map(|decision| (decision, stats.get()))
                .map_err(|error| DecisionFailure::Failed(error.to_string()))
            }
        )
        .is_ok());
        assert_eq!(row.status, "scored");
        assert_eq!(row.raw, Some(0.8));
        assert_eq!(row.units[0]["path"], "large.ts");
        assert_eq!(row.cache.built, row.segments);
        assert_eq!(
            complete.requests.load(std::sync::atomic::Ordering::Relaxed),
            row.segments + 1
        );
    }

    #[tokio::test]
    async fn shadow_timeout_does_not_queue_behind_a_still_running_worker() {
        static TEST_SLOTS: Semaphore = Semaphore::const_new(1);
        let (entered, running) = tokio::sync::oneshot::channel();
        let (release, blocked) = tokio::sync::oneshot::channel::<()>();
        let deadline = Instant::now() + Duration::from_secs(2);
        assert!(try_spawn(&TEST_SLOTS, deadline, || move || {
            let _ = entered.send(());
            let _ = blocked.blocking_recv();
        }));
        tokio::time::timeout(Duration::from_secs(1), running)
            .await
            .unwrap()
            .unwrap();
        assert!(!try_spawn::<fn()>(&TEST_SLOTS, deadline, || {
            panic!("a saturated worker must not prepare another task")
        }));
        tokio::time::sleep_until(deadline.into()).await;
        assert_eq!(TEST_SLOTS.available_permits(), 0);
        release.send(()).unwrap();
        let permit = tokio::time::timeout(Duration::from_secs(2), TEST_SLOTS.acquire())
            .await
            .unwrap()
            .unwrap();
        drop(permit);
    }

    #[test]
    fn shadow_calibration_preserves_pr_probability_and_band() {
        for model in ["bglab/instinct-c1-oQ4e", "bglab/instinct-c1-oQ2.5e"] {
            let Some(Calibration::Instinct1(preset)) = Calibration::preset(model) else {
                panic!("missing preset for {model}");
            };
            let scores = [
                ModelScores {
                    yes: 0.79,
                    no: 0.01,
                    unknown: 0.20,
                    eligible: true,
                },
                ModelScores {
                    yes: 0.10,
                    no: 0.80,
                    unknown: 0.10,
                    eligible: true,
                },
            ];
            let expected = preset.pr(&scores, Some("recall_95")).unwrap();
            let mut row = Prediction::default();
            assert!(calibrate(&mut row, &preset, &scores).is_ok());
            assert_eq!(row.status, "scored");
            assert_eq!(row.raw, Some(0.79));
            assert!((row.uncertainty.unwrap() - 0.15).abs() < 1e-12);
            assert_eq!(row.calibrated, expected.p_fail);
            assert_eq!(
                row.band,
                Some(match expected.decision {
                    Decision::Clear => "clear",
                    Decision::Refer => "refer",
                    Decision::Alert => "alert",
                })
            );
        }
    }
}
