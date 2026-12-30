use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use cairn_codec::objects::{ObjectReadLimits, ObjectStore};
use cairn_core_base::storage::{run_db_blocking, LocalDb};
use cairn_db::turso::params;
use cairn_domain::decision::{
    DecisionAnswer, DecisionOption, DecisionQuestion, QuestionKind, SegmentSource,
};
use cairn_impact::{shadow_context, shadow_unit, BranchChange};
use cairn_impact::{Calibration, Decision, ModelScores, BRIDGE_TOKEN_IDS};
use cairn_models::interface::decide::DecideRequest;
use tokio::sync::Semaphore;

use crate::config::project_settings::{parse_project_settings, untrusted_checkout};
use crate::config::project_source::{resolve, Revision};
use crate::models::decision::DecisionFailure;
use crate::orchestrator::Orchestrator;
use crate::runs::branch::BranchResolution;
use cairn_core_base::project_source_context::ProjectSourceContext;
use cairn_core_base::tree_readers::ObjectRepoTree;

use super::RunContext;

const CODEC: &str = "midloop_k322_v2";
const FRAME: &str = "frame/2.4";
const POINT: &str = "recall_95";
const TIMEOUT: Duration = Duration::from_secs(15);
const UNIT_CONCURRENCY: usize = 4;
const DEADLINE_NOTE: &str = "scoring deadline exceeded";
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
                Instant::now,
                |request| {
                    orch.decide_shadow_blocking(&branch.project_id, &offer, request, deadline)
                },
            )
        });
    if Instant::now() >= deadline && row.units.is_empty() {
        row.status = "timeout";
        row.add_note(DEADLINE_NOTE);
    } else {
        match measured {
            Ok(()) => {}
            Err(MeasureFailure::Unavailable) => return,
            Err(MeasureFailure::Invalid(note)) => {
                row.status = "error";
                row.add_note(note);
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
    note: Option<String>,
    min_legal_mass: Option<f64>,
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
    now: impl Fn() -> Instant + Sync,
    decide: impl Fn(&DecideRequest) -> UnitDecision + Sync,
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
    let mut requests = Vec::new();
    for path in ordered_units(&context.edited, &context.commit_edited, &segments) {
        if requests.len() == MAX_UNITS || now() >= deadline {
            break;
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
        requests.push((path, request));
    }
    let completed = score_concurrently(&requests, deadline, &now, |(_, request)| decide(request));
    let mut scores = Vec::new();
    let mut unavailable = false;
    let mut deadline_interrupted = completed.len() < requests.len();
    for (index, result) in completed {
        let path = requests[index].0;
        let (decision, stats) = match result {
            Ok(result) => result,
            Err(DecisionFailure::Unanswerable(_)) => {
                unavailable = true;
                continue;
            }
            Err(_) => {
                row.add_note("resident model did not return a score");
                continue;
            }
        };
        row.cache.add(stats);
        let ScoredUnit { score, legal_mass } = match unit_distribution(&decision.answers) {
            Ok(unit) => unit,
            Err(note) => {
                row.add_note(note);
                continue;
            }
        };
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
        if let Some(mass) = legal_mass {
            row.min_legal_mass = Some(row.min_legal_mass.map_or(mass, |prior| prior.min(mass)));
        }
        scores.push(score);
    }
    deadline_interrupted |= now() >= deadline && scores.len() < row.eligible;
    if deadline_interrupted {
        row.add_note(DEADLINE_NOTE);
    }
    if scores.is_empty() {
        if deadline_interrupted {
            row.status = "timeout";
            return Ok(());
        }
        if row.note.is_some() {
            row.status = "error";
            return Ok(());
        }
        if unavailable {
            return Err(MeasureFailure::Unavailable);
        }
        row.status = "empty_candidates";
        row.band = Some("refer");
        return Ok(());
    }
    if unavailable {
        row.add_note("resident model unavailable for a unit");
    }
    calibrate(row, &preset, &scores)?;
    if scores.len() < row.eligible {
        row.status = "partial";
        row.band = Some("refer");
    }
    Ok(())
}

type UnitDecision = Result<
    (
        cairn_domain::decision::Decision,
        cairn_models::decide::segments::SegmentStats,
    ),
    DecisionFailure,
>;

fn ordered_units<'a>(
    edited: &'a BTreeSet<String>,
    commit_edited: &BTreeSet<String>,
    segments: &[SegmentSource],
) -> Vec<&'a String> {
    let mounted: BTreeSet<_> = segments
        .iter()
        .map(|segment| segment.path.as_str())
        .collect();
    let mut units: Vec<_> = edited.iter().collect();
    units.sort_by_key(|path| {
        (
            !commit_edited.contains(*path),
            !mounted.contains(path.as_str()),
            *path,
        )
    });
    units
}

fn score_concurrently<T: Sync, R: Send>(
    requests: &[T],
    deadline: Instant,
    now: impl Fn() -> Instant + Sync,
    decide: impl Fn(&T) -> R + Sync,
) -> Vec<(usize, R)> {
    let next = AtomicUsize::new(0);
    let runtime = tokio::runtime::Handle::try_current().ok();
    let mut completed = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..requests.len().min(UNIT_CONCURRENCY))
            .map(|_| {
                scope.spawn(|| {
                    let _runtime = runtime.as_ref().map(tokio::runtime::Handle::enter);
                    let mut results = Vec::new();
                    while now() < deadline {
                        let index = next.fetch_add(1, Ordering::Relaxed);
                        let Some(request) = requests.get(index) else {
                            break;
                        };
                        let result = decide(request);
                        if now() < deadline {
                            results.push((index, result));
                        }
                    }
                    results
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>()
    });
    completed.sort_by_key(|(index, _)| *index);
    completed
}

struct ScoredUnit {
    score: ModelScores,
    legal_mass: Option<f64>,
}

fn unit_distribution(answers: &[DecisionAnswer]) -> Result<ScoredUnit, &'static str> {
    let (probabilities, legal_mass) = match answers {
        [answer @ DecisionAnswer::Choice { probabilities, .. }] => {
            (probabilities, answer.legal_mass())
        }
        [DecisionAnswer::Refusal { .. }] => return Err("model refused a unit verdict"),
        _ => return Err("model returned an unexpected unit answer"),
    };
    let probability = |value: &str| {
        probabilities
            .iter()
            .find(|item| item.value.eq_ignore_ascii_case(value))
            .map(|item| item.probability)
    };
    let mut yes = probability("YES").ok_or("unit distribution missing YES")?;
    let mut no = probability("NO").ok_or("unit distribution missing NO")?;
    let mut unknown = probability("UNKNOWN").ok_or("unit distribution missing UNKNOWN")?;
    let total = yes + no + unknown;
    if [yes, no, unknown]
        .into_iter()
        .all(|p| (0.0..=1.0).contains(&p))
        && (total - 1.0).abs() < 1e-3
    {
        yes /= total;
        no /= total;
        unknown /= total;
    }
    let score = ModelScores {
        yes,
        no,
        unknown,
        eligible: true,
    };
    score
        .validate()
        .map_err(|_| "unit distribution failed probability validation")?;
    Ok(ScoredUnit { score, legal_mass })
}

fn calibrate(
    row: &mut Prediction,
    preset: &cairn_impact::Instinct1Calibrator,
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
    fn add_note(&mut self, note: &str) {
        let notes = self.note.get_or_insert_with(String::new);
        if !notes.split("; ").any(|existing| existing == note) {
            if !notes.is_empty() {
                notes.push_str("; ");
            }
            notes.push_str(note);
        }
    }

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
              static_preflight_unjudged, static_preflight_truncated, min_legal_mass)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?8,?11,3,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26,?27,?28,?29,?30,?31)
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
                started.elapsed().as_millis() as i64, units, self.status, self.note.as_deref(), now,
                self.edited as i64, self.eligible.saturating_sub(self.units.len()) as i64,
                self.preflight_state, self.preflight_unjudged, self.preflight_truncated, self.min_legal_mass,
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
            Instant::now,
            |request| {
                use cairn_models::interface::decide::{DecisionCall, DecisionRoute};
                use cairn_models::types::decision::{DecideCapabilities, MeasuredBy};
                let route = DecisionRoute::SystemOne {
                    packers: Vec::new(),
                    endpoint: cairn_models::wire::decisions::http::DecisionsEndpoint {
                        provider_name: "Cairn inference".into(),
                        backend_key: provider.into(),
                        url: "http://localhost/v1/systemone".into(),
                        headers: vec![],
                        context_limits: None,
                        connect_timeout: None,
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
    fn commit_delta_precedes_mounted_branch_fallbacks() {
        let edited = BTreeSet::from(["a.ts".into(), "b.ts".into(), "z.ts".into()]);
        let mounted = [SegmentSource {
            path: "a.ts".into(),
            content: String::new(),
        }];
        assert_eq!(
            ordered_units(&edited, &BTreeSet::from(["z.ts".into()]), &mounted)
                .into_iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["z.ts", "a.ts", "b.ts"],
        );
        assert_eq!(
            ordered_units(&edited, &BTreeSet::new(), &mounted)
                .into_iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["a.ts", "b.ts", "z.ts"]
        );
    }

    #[test]
    fn scoring_issues_four_simultaneous_calls_and_keeps_priority_order() {
        let max = AtomicUsize::new(0);
        let active = AtomicUsize::new(0);
        let barrier = std::sync::Barrier::new(4);
        let started = Instant::now();
        let requests: Vec<_> = (0..12).collect();
        let results = score_concurrently(
            &requests,
            started + TIMEOUT,
            || started,
            |index| {
                max.fetch_max(active.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                if *index < 4 {
                    barrier.wait();
                }
                active.fetch_sub(1, Ordering::SeqCst);
                *index
            },
        );
        assert_eq!(max.load(Ordering::SeqCst), 4);
        assert_eq!(
            results,
            requests.into_iter().enumerate().collect::<Vec<_>>()
        );
    }

    #[test]
    fn scoring_keeps_only_results_completed_before_the_shared_deadline() {
        use std::cell::Cell;
        thread_local! { static LATE: Cell<bool> = const { Cell::new(false) }; }

        let started = Instant::now();
        let deadline = started + Duration::from_secs(15);
        assert_eq!(TIMEOUT, deadline - started);
        let results = score_concurrently(
            &[true, false],
            deadline,
            || if LATE.get() { deadline } else { started },
            |late| {
                LATE.set(*late);
                *late
            },
        );
        assert_eq!(results, [(1, false)]);
        let expired = score_concurrently(
            &[()],
            deadline,
            || deadline,
            |_| panic!("expired request dispatched"),
        );
        assert!(expired.is_empty());
    }

    fn choice(probabilities: &[(&str, f64)]) -> DecisionAnswer {
        choice_with_mass(probabilities, None)
    }

    fn choice_with_mass(probabilities: &[(&str, f64)], legal_mass: Option<f64>) -> DecisionAnswer {
        use cairn_domain::decision::{MeasuredBy, OptionProbability};
        DecisionAnswer::Choice {
            name: "verdict".into(),
            measured_by: MeasuredBy::Logprobs,
            pick: "YES".into(),
            confidence: None,
            legal_mass,
            probabilities: probabilities
                .iter()
                .map(|&(value, probability)| OptionProbability {
                    value: value.into(),
                    probability,
                })
                .collect(),
        }
    }

    #[test]
    fn rounded_scores_normalize_but_invalid_units_keep_distinct_notes() {
        use cairn_domain::decision::MeasuredBy;
        for yes in [0.4999, 0.5001] {
            let unit = unit_distribution(&[choice(&[("YES", yes), ("NO", 0.2), ("UNKNOWN", 0.3)])])
                .unwrap();
            unit.score.validate().unwrap();
            assert!((unit.score.yes + unit.score.no + unit.score.unknown - 1.0).abs() < 1e-12);
        }
        let invalid = unit_distribution(&[choice(&[("YES", 0.30), ("NO", 0.2), ("UNKNOWN", 0.3)])])
            .err()
            .unwrap();
        let missing = unit_distribution(&[choice(&[("YES", 0.5), ("NO", 0.5)])])
            .err()
            .unwrap();
        let refusal = unit_distribution(&[DecisionAnswer::Refusal {
            name: "verdict".into(),
            measured_by: MeasuredBy::Logprobs,
            reason: None,
        }])
        .err()
        .unwrap();
        assert!(invalid.contains("validation"));
        assert!(missing.contains("missing UNKNOWN"));
        assert!(refusal.contains("refused"));
        assert!(
            unit_distribution(&[choice(&[("YES", 1.0001), ("NO", 0.0), ("UNKNOWN", 0.0)])])
                .is_err()
        );
        let mut row = Prediction::default();
        for note in [invalid, missing, refusal, invalid] {
            row.add_note(note);
        }
        assert_eq!(
            row.note.unwrap().split("; ").collect::<Vec<_>>(),
            [invalid, missing, refusal]
        );
    }

    #[test]
    fn measure_records_partial_timeout_and_invalid_rows() {
        use cairn_domain::decision::{Decision, MeasuredBy};
        use std::cell::Cell;
        thread_local! { static LATE: Cell<bool> = const { Cell::new(false) }; }

        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        git(repo, &["init", "-q", "-b", "main"]);
        git(repo, &["config", "user.name", "Fixture"]);
        git(repo, &["config", "user.email", "fixture@example.invalid"]);
        use super::super::super::write_check_stack_headroom::commit;
        let base = commit(
            repo,
            &[
                ("a.ts", "export const a = 0;\n"),
                ("b.ts", "export const b = 0;\n"),
                ("c.ts", "export const c = 0;\n"),
            ],
            "base",
        );
        let tip = commit(
            repo,
            &[
                ("a.ts", "export const a = 1;\n"),
                ("b.ts", "export const b = 1;\n"),
                ("c.ts", "export const c = 1;\n"),
            ],
            "edit",
        );
        let store = ObjectStore::new(repo, None).unwrap();
        let change = BranchChange {
            store: &store,
            fork: &base,
            tip: &tip,
        };
        let started = Instant::now();
        let deadline = started + TIMEOUT;
        let (model, provider) = ("bglab/instinct-c1-oQ4e", "inference");

        let score = |a: &str, b: &str, c: Option<&str>| {
            let edited: BTreeSet<_> = ["a.ts", "b.ts"]
                .into_iter()
                .chain(c.map(|_| "c.ts"))
                .map(String::from)
                .collect();
            let count = edited.len();
            let mut row = Prediction::default();
            let context = cairn_impact::ShadowContext {
                edited,
                commit_edited: ["b.ts".into()].into(),
                candidate_file_count: 1,
                edited_file_count: count,
                eligible_file_count: count,
                preflight: cairn_impact::Preflight::NotApplicable,
                segments: vec![cairn_impact::ShadowSegment {
                    path: "a.ts".into(),
                    content: "export const a = 1;".into(),
                }],
            };
            assert!(measure(
                context,
                change,
                (model, provider),
                deadline,
                &mut row,
                || if LATE.get() { deadline } else { started },
                |request| {
                    let kind = if request.input.contains("DIFF (a.ts:") {
                        a
                    } else if request.input.contains("DIFF (b.ts:") {
                        b
                    } else {
                        assert!(request.input.contains("DIFF (c.ts:"));
                        c.unwrap()
                    };
                    let answer = match kind {
                        "refusal" => DecisionAnswer::Refusal {
                            name: "verdict".into(),
                            measured_by: MeasuredBy::Logprobs,
                            reason: None,
                        },
                        "missing" => choice(&[("YES", 1.0)]),
                        "valid" | "late" | "higher mass" | "lower mass" => {
                            LATE.set(kind == "late");
                            choice_with_mass(
                                &[("YES", 0.01), ("NO", 0.98), ("UNKNOWN", 0.01)],
                                match kind {
                                    "higher mass" => Some(0.94),
                                    "lower mass" => Some(0.63),
                                    "late" => Some(0.12),
                                    _ => None,
                                },
                            )
                        }
                        _ => unreachable!(),
                    };
                    Ok((
                        Decision {
                            provider: provider.into(),
                            model: model.into(),
                            answers: vec![answer],
                            prompt_tokens: None,
                            usage: Default::default(),
                        },
                        Default::default(),
                    ))
                }
            )
            .is_ok());
            row
        };
        for (outcome, note) in [
            ("late", DEADLINE_NOTE),
            ("refusal", "model refused a unit verdict"),
        ] {
            let row = score("valid", outcome, None);
            assert_eq!(
                (row.status, row.band, row.units.len()),
                ("partial", Some("refer"), 1)
            );
            assert_eq!(row.units[0]["path"], "a.ts");
            assert_eq!(row.note.as_deref(), Some(note));
            assert_eq!(row.min_legal_mass, None);
        }
        let row = score("late", "late", None);
        assert_eq!(
            (row.status, row.band, row.units.len()),
            ("timeout", None, 0)
        );
        assert_eq!(row.note.as_deref(), Some(DEADLINE_NOTE));
        let row = score("refusal", "missing", None);
        assert_eq!((row.status, row.band, row.units.len()), ("error", None, 0));
        let note = row.note.unwrap();
        assert!(note.contains("refused") && note.contains("missing NO"));

        let row = score("lower mass", "higher mass", Some("valid"));
        assert_eq!(row.status, "scored");
        assert_eq!(row.units.len(), 3);
        assert_eq!(row.min_legal_mass, Some(0.63));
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
