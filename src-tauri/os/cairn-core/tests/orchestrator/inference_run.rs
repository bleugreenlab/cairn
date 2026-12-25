use cairn_common::executor_protocol::StartStep;
use cairn_core::internal::fleet::models;
use cairn_core::internal::fleet::models::requests::RequestState;
use cairn_core::internal::orchestrator::inference_generate::GenerationRow;
use cairn_core::internal::orchestrator::inference_generate::RUNNING;
use cairn_core::internal::orchestrator::inference_generate::VERIFIED;
use cairn_core::internal::orchestrator::inference_overview::DownloadProgress;
use cairn_core::internal::orchestrator::inference_run::testing::request;
pub use cairn_core::internal::orchestrator::inference_run::testing::*;
use cairn_core::internal::orchestrator::inference_run::*;
use cairn_core::internal::orchestrator::inference_verify::VerificationRow;
use cairn_fleet::pools::PoolKey;
use cairn_inference::control::Phase;
use cairn_inference::DeploymentId;
use std::collections::BTreeMap;
fn generation(state: &str) -> GenerationRow {
    GenerationRow {
        id: "g".into(),
        project_id: "p".into(),
        issue_id: Some("i".into()),
        job_id: "job".into(),
        mode: "agent".into(),
        execution_id: Some("e".into()),
        attempts: 1,
        draft_revision: 1,
        draft_digest: None,
        profile_artifact_id: None,
        profile_revision: None,
        profile_surface_digest: None,
        profile_verification_id: None,
        profile_confirmed_at: None,
        verification_id: None,
        cleanup_pending: false,
        node_uri: "cairn://p/x/1/1/profiler".into(),
        model: "org/Model".into(),
        pool: "box".into(),
        state: state.into(),
        draft_profile: Some("d".into()),
        draft_written_at: None,
        hardware: BTreeMap::new(),
        outcome: None,
        started_at: 0,
        finished_at: None,
    }
}
fn verification(outcome: &str, stage: &str) -> VerificationRow {
    VerificationRow {
        id: "v".into(),
        profile: "d".into(),
        profile_digest: String::new(),
        pool: "box".into(),
        deployment: "d-box".into(),
        machines: vec!["box".into()],
        requested_by: "agent".into(),
        started_at: 0,
        finished_at: None,
        outcome: outcome.into(),
        stage: stage.into(),
        reason: None,
        load_ms: None,
        footprint: None,
        footprint_source: None,
        timing: None,
        context_tokens: None,
        endpoint_max_tokens: None,
        kv_tokens: None,
        ttft_ms: None,
        decode_tps: None,
        prefill_tps: None,
        embed_tps: None,
        decide_ms: None,
        engine_version: None,
        generation_id: Some("g".into()),
        run_id: Some(1),
        created_deployment: true,
        cause: None,
    }
}
fn pending(id: &str) -> Pending {
    Pending {
        id: id.into(),
        segment: "q-1".into(),
    }
}
#[test]
fn every_stage_is_read_from_the_rows_a_run_links() {
    let open = || Some(generation(RUNNING));
    let healthy = Some(Phase::Healthy {
        since_ms: 1,
        load_ms: Some(1),
    });
    let starting = Some(Phase::Starting {
        since_ms: 1,
        requested_ms: 1,
        leftover: Default::default(),
    });
    let mut bare = run();
    bare.generation_id = None;
    assert_eq!(stage(&bare, Facts::default()), RunStage::Choosing);
    assert_eq!(
        stage(
            &run(),
            Facts {
                generation: open(),
                ..Facts::default()
            }
        ),
        RunStage::Choosing
    );
    assert_eq!(
        stage(
            &run(),
            Facts {
                generation: open(),
                pending: vec![pending("other")],
                ..Facts::default()
            }
        ),
        RunStage::Question
    );
    assert_eq!(
        stage(
            &run(),
            Facts {
                generation: open(),
                verification: Some(verification("passed", "done")),
                ..Facts::default()
            }
        ),
        RunStage::Checking
    );
    let mut shown = generation(RUNNING);
    shown.profile_artifact_id = Some("artifact".into());
    shown.profile_revision = Some(1);
    shown.profile_verification_id = Some("v".into());
    assert_eq!(
        stage(
            &run(),
            Facts {
                generation: Some(shown.clone()),
                verification: Some(verification("passed", "done")),
                ..Facts::default()
            }
        ),
        RunStage::Confirm {
            job_id: "job".into()
        }
    );
    shown.draft_revision = 2;
    assert_eq!(
        stage(
            &run(),
            Facts {
                generation: Some(shown),
                verification: Some(verification("passed", "done")),
                ..Facts::default()
            }
        ),
        RunStage::Checking,
        "a profile of an earlier revision is not the one to confirm"
    );
    assert_eq!(
        stage(
            &run(),
            Facts {
                generation: open(),
                verification: Some(verification("running", "start")),
                phase: starting.clone(),
                ..Facts::default()
            }
        ),
        RunStage::Loading,
        "a start its head has said nothing about is loading: no download is made up"
    );
    for checking in ["health", "benchmark"] {
        assert_eq!(
            stage(
                &run(),
                Facts {
                    generation: open(),
                    verification: Some(verification("running", checking)),
                    phase: healthy.clone(),
                    ..Facts::default()
                }
            ),
            RunStage::Checking
        );
    }
    assert_eq!(
        stage(
            &run(),
            Facts {
                generation: Some(generation(VERIFIED)),
                verification: Some(verification("passed", "done")),
                phase: healthy.clone(),
                ..Facts::default()
            }
        ),
        RunStage::Loading
    );
    assert_eq!(
        stage(
            &run(),
            Facts {
                generation: Some(generation(VERIFIED)),
                request: Some((request(RequestState::Waiting), None)),
                phase: starting.clone(),
                ..Facts::default()
            }
        ),
        RunStage::Loading
    );
    assert_eq!(
        stage(
            &run(),
            Facts {
                request: Some((request(RequestState::Ready { at: 1 }), None)),
                phase: starting,
                ..Facts::default()
            }
        ),
        RunStage::Loading,
        "ready needs the deployment healthy too"
    );
    assert_eq!(
        stage(
            &run(),
            Facts {
                request: Some((request(RequestState::Ready { at: 1 }), None)),
                phase: healthy,
                ..Facts::default()
            }
        ),
        RunStage::Ready
    );
    assert_eq!(
        stage(
            &run(),
            Facts {
                request: Some((
                    request(RequestState::Failed {
                        at: 1,
                        reason: "no room".into()
                    }),
                    None
                )),
                ..Facts::default()
            }
        ),
        RunStage::failed("no room")
    );
    assert_eq!(
            stage(
                &run(),
                Facts {
                    request: Some((
                        request(RequestState::Failed {
                            at: 1,
                            reason: "the load failed\nTraceback\n  ...\nValueError: Unsupported model type: inkling2\n".into()
                        }),
                        None
                    )),
                    ..Facts::default()
                }
            ),
            RunStage::Failed {
                reason: "the load failed".into(),
                engine_error: Some("ValueError: Unsupported model type: inkling2".into()),
                retrying: None,
            },
            "a failed load says what broke and the engine's last error line"
        );
    assert_eq!(
        stage(
            &run(),
            Facts {
                request: Some((request(RequestState::Cancelled { at: 1 }), None)),
                ..Facts::default()
            }
        ),
        RunStage::Cancelled,
        "a cancelled request is not a failure"
    );
    let mut gave_up = generation("gaveUp");
    gave_up.outcome = Some(serde_json::json!({"why": "no build fits its memory"}));
    assert_eq!(
        stage(
            &run(),
            Facts {
                generation: Some(gave_up),
                ..Facts::default()
            }
        ),
        RunStage::failed("generation g ended gaveUp: no build fits its memory")
    );
    assert_eq!(
        stage(
            &run(),
            Facts {
                generation: Some(generation(
                    cairn_core::internal::orchestrator::inference_generate::CANCELLED
                )),
                ..Facts::default()
            }
        ),
        RunStage::Cancelled
    );
    let mut ended = run();
    ended.outcome = Some("ready".into());
    assert_eq!(stage(&ended, Facts::default()), RunStage::Ready);
    ended.outcome = Some("cancelled".into());
    assert_eq!(
        stage(&ended, Facts::default()),
        RunStage::Cancelled,
        "a cancelled run is dropped by the page, never shown as failed"
    );
}
#[test]
fn a_failed_attempt_shows_while_its_generation_tries_again_unless_the_operator_is_asked() {
    let mut failed = verification("failed", "start");
    failed.started_at = 10;
    failed.reason = Some(
            "oMLX exited while loading\nTraceback (most recent call last):\nValueError: Unsupported model type: inkling2\n"
                .into(),
        );
    let mut open = generation(RUNNING);
    open.attempts = 1;
    open.draft_written_at = Some(5);
    let facts = |open: &GenerationRow| Facts {
        generation: Some(open.clone()),
        verification: Some(failed.clone()),
        draft_engine: Some("oMLX".into()),
        ..Facts::default()
    };
    assert_eq!(
        stage(&run(), facts(&open)),
        RunStage::Failed {
            reason: "It failed while loading".into(),
            engine_error: Some("ValueError: Unsupported model type: inkling2".into()),
            retrying: Some(Retrying { engine: None }),
        },
        "the failed draft is no engine Cairn is trying instead"
    );
    open.draft_written_at = Some(20);
    let mut newer = facts(&open);
    newer.draft_engine = Some("llama.cpp".into());
    assert!(
        matches!(
            stage(&run(), newer),
            RunStage::Failed { retrying: Some(Retrying { engine: Some(engine), .. }), .. }
                if engine == "llama.cpp"
        ),
        "a newer draft names what Cairn is trying instead"
    );
    let mut asked = facts(&open);
    asked.pending = vec![pending("question")];
    assert_eq!(
        stage(&run(), asked),
        RunStage::Question,
        "a question the operator can act on wins over the failure"
    );
    open.attempts = 5;
    assert!(
        matches!(
            stage(&run(), facts(&open)),
            RunStage::Failed {
                retrying: Some(_),
                ..
            }
        ),
        "no number of submissions stops an open generation trying again"
    );
    let mut infra = facts(&open);
    if let Some(verification) = infra.verification.as_mut() {
        verification.cause = Some(cairn_inference::control::FailureCause::Infrastructure);
    }
    assert!(
        matches!(
            stage(&run(), infra),
            RunStage::Failed { reason, .. }
                if reason == "It failed while loading for a reason outside the profile, so the same draft is verified again"
        ),
        "a failure the infrastructure caused says so"
    );
}
#[test]
fn a_starting_deployment_downloads_while_its_head_fetches_weights_then_loads() {
    let starting = Some(Phase::Starting {
        since_ms: 1,
        requested_ms: 1,
        leftover: Default::default(),
    });
    let arms = || {
        [
            (
                "a ready request whose deployment is not healthy",
                Facts {
                    request: Some((request(RequestState::Ready { at: 1 }), None)),
                    phase: starting.clone(),
                    ..Facts::default()
                },
            ),
            (
                "a waiting request whose deployment is starting",
                Facts {
                    generation: Some(generation(VERIFIED)),
                    request: Some((request(RequestState::Waiting), None)),
                    phase: starting.clone(),
                    ..Facts::default()
                },
            ),
            (
                "a verification starting its deployment",
                Facts {
                    generation: Some(generation(RUNNING)),
                    verification: Some(verification("running", "start")),
                    phase: starting.clone(),
                    ..Facts::default()
                },
            ),
        ]
    };
    let gib = 1 << 30;
    for (arm, facts) in arms() {
        let counted = Facts {
            step: Some(StartStep::Weights),
            download: Some(DownloadProgress {
                bytes: 9 * gib,
                total: Some(17 * gib),
            }),
            ..facts.clone()
        };
        let (said, detail) = project(&run(), &counted);
        assert_eq!(
            said,
            RunStage::Downloading {
                bytes: Some(9 * gib),
                total: Some(17 * gib),
            },
            "{arm}: the head's counts"
        );
        assert!(
            detail.is_some_and(|detail| detail.starts_with(FETCHING)),
            "{arm}: it says what it waits on"
        );

        let unsized_file = Facts {
            step: Some(StartStep::Weights),
            download: Some(DownloadProgress {
                bytes: 9 * gib,
                total: None,
            }),
            ..facts.clone()
        };
        assert_eq!(
            stage(&run(), unsized_file),
            RunStage::Downloading {
                bytes: Some(9 * gib),
                total: None,
            },
            "{arm}: a file that pins no size leaves the total unknown"
        );

        let uncounted = Facts {
            step: Some(StartStep::Weights),
            ..facts.clone()
        };
        assert_eq!(
            stage(&run(), uncounted),
            RunStage::Downloading {
                bytes: None,
                total: None,
            },
            "{arm}: counts the head has not reported stay unknown"
        );

        let loading = Facts {
            step: Some(StartStep::EngineLoad),
            download: Some(DownloadProgress {
                bytes: 17 * gib,
                total: Some(17 * gib),
            }),
            ..facts.clone()
        };
        assert_eq!(
            stage(&run(), loading),
            RunStage::Loading,
            "{arm}: the engine loading is loading"
        );
        assert_eq!(
            stage(&run(), facts),
            RunStage::Loading,
            "{arm}: a head that said nothing is not guessed to be downloading"
        );
    }
}
#[test]
fn downloading_says_its_counts_are_unknown_rather_than_guessing_them() {
    let json = serde_json::to_value(RunStage::Downloading {
        bytes: None,
        total: None,
    })
    .unwrap();
    assert_eq!(
        json,
        serde_json::json!({"kind": "downloading", "bytes": null, "total": null})
    );
    assert_eq!(
        serde_json::to_value(RunStage::failed("x")).unwrap(),
        serde_json::json!({"kind": "failed", "reason": "x"})
    );
    assert_eq!(
        serde_json::to_value(RunStage::Failed {
            reason: "x".into(),
            engine_error: Some("y".into()),
            retrying: Some(Retrying {
                engine: Some("llama.cpp".into()),
            }),
        })
        .unwrap(),
        serde_json::json!({"kind": "failed", "reason": "x", "engineError": "y",
                "retrying": {"engine": "llama.cpp"}})
    );
    assert_eq!(
        serde_json::to_value(RunStage::Cancelled).unwrap(),
        serde_json::json!({"kind": "cancelled"})
    );
}
#[tokio::test]
async fn a_repeated_or_concurrent_start_returns_the_one_unfinished_run() {
    let db = cairn_core_base::storage::migrated_test_db("inference-run-claim").await;
    let (a, b) = tokio::join!(
        claim(&db, "org/Model", "box", Some("p"), "operator", 1, None),
        claim(&db, "org/Model", "box", Some("p"), "operator", 1, None),
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a.0.id, b.0.id);
    assert_eq!(
        [a.1, b.1].iter().filter(|created| **created).count(),
        1,
        "exactly one start records the run"
    );
    let (again, created) = claim(&db, "org/Model", "box", None, "agent", 2, None)
        .await
        .unwrap();
    assert_eq!((again.id, created), (a.0.id, false));
    let (other, created) = claim(&db, "org/Model", "halo", None, "agent", 2, None)
        .await
        .unwrap();
    assert!(created && other.id != a.0.id);
    assert!(finish(&db, a.0.id, "ready", None).await.unwrap());
    assert!(!finish(&db, a.0.id, "failed", Some("late")).await.unwrap());
    let (next, created) = claim(&db, "org/Model", "box", None, "operator", 3, None)
        .await
        .unwrap();
    assert!(created && next.id != a.0.id);
    let ended = get_run(&db, a.0.id).await.unwrap().unwrap();
    assert_eq!(ended.outcome.as_deref(), Some("ready"));
    let (built, _) = claim(
        &db,
        "org/Model",
        "halo2",
        None,
        "operator",
        4,
        Some("someone/Model-GGUF"),
    )
    .await
    .unwrap();
    assert_eq!(
        get_run(&db, built.id)
            .await
            .unwrap()
            .unwrap()
            .source
            .as_deref(),
        Some("someone/Model-GGUF")
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn reconcilers_racing_for_a_runs_request_make_exactly_one() {
    let db = cairn_core_base::storage::migrated_test_db("inference-run-one-request").await;
    let (run, _) = claim(&db, "org/Model", "box", None, "operator", 1, None)
        .await
        .unwrap();
    let made = std::sync::atomic::AtomicUsize::new(0);
    let make = || async {
        made.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let id = models::store::insert_request(
            &db,
            &PoolKey::from("box"),
            &DeploymentId::from("d-box"),
            "org/Model",
            &requester(run.id),
            1,
        )
        .await?;
        Ok((id, "d-box".to_string()))
    };
    let results =
        futures_util::future::join_all((0..4).map(|_| ensure_request(&db, &run, "d", make))).await;
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    assert_eq!(made.load(std::sync::atomic::Ordering::SeqCst), 1);
    let requests = models::store::load_every_request(&db).await.unwrap();
    assert_eq!(requests.len(), 1, "{requests:?}");
    let bound = get_run(&db, run.id).await.unwrap().unwrap();
    assert_eq!(bound.request_id, Some(requests[0].id));
}
