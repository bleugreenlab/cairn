use cairn_core::internal::orchestrator::inference_generate::GenerationRow;
use cairn_core::internal::orchestrator::inference_verify::VerificationRow;
use std::collections::BTreeMap;

use cairn_inference::control::FailureCause;

use cairn_core::internal::orchestrator::inference_generate::settlement::*;

fn generation(state: &str, attempts: i64) -> GenerationRow {
    GenerationRow {
        id: "g".into(),
        project_id: "p".into(),
        issue_id: None,
        job_id: "job".into(),
        mode: "agent".into(),
        execution_id: None,
        attempts,
        draft_revision: attempts,
        draft_digest: None,
        verification_id: Some("v".into()),
        cleanup_pending: false,
        node_uri: "cairn://p/x/1/1/profiler".into(),
        model: "org/Model".into(),
        pool: "box".into(),
        state: state.into(),
        draft_profile: Some("d".into()),
        draft_written_at: None,
        profile_artifact_id: None,
        profile_revision: None,
        profile_surface_digest: None,
        profile_verification_id: None,
        profile_confirmed_at: None,
        hardware: BTreeMap::new(),
        outcome: None,
        started_at: 0,
        finished_at: None,
    }
}

fn verification(outcome: &str, reason: Option<&str>) -> VerificationRow {
    VerificationRow {
        id: "v".into(),
        profile: "d".into(),
        profile_digest: String::new(),
        pool: "box".into(),
        deployment: "d-box".into(),
        machines: vec!["box".into()],
        requested_by: "agent".into(),
        started_at: 0,
        finished_at: Some(1),
        outcome: outcome.into(),
        stage: "done".into(),
        reason: reason.map(str::to_string),
        load_ms: Some(524_000),
        footprint: Some(BTreeMap::from([("box".to_string(), 16u64 << 30)])),
        footprint_source: None,
        timing: None,
        context_tokens: Some(131_072),
        endpoint_max_tokens: None,
        kv_tokens: None,
        ttft_ms: Some(210),
        decode_tps: Some(41.5),
        prefill_tps: None,
        embed_tps: None,
        decide_ms: None,
        engine_version: None,
        generation_id: Some("g".into()),
        run_id: Some(3),
        created_deployment: true,
        cause: None,
    }
}

#[test]
fn a_pass_tells_its_agent_what_it_recorded_where_the_generation_stands_and_to_write_its_profile() {
    let said = notice(
        &verification("passed", None),
        &generation("running", 1),
        Some(3),
    );
    assert!(
        said.starts_with("Cairn: verification v of draft profile d on pool box passed."),
        "{said}"
    );
    assert!(said.contains("cairn://inference/verifications/v"), "{said}");
    assert!(
            said.contains("8m 44s from start to healthy, not split into weight download and engine load, so not a load time"),
            "an unsplit start is never passed off as a load time: {said}"
        );
    assert!(
        said.contains("memory as the executor reported it: box 16.0 GiB"),
        "{said}"
    );
    assert!(
        said.contains("context the engine reported: 131072 tokens"),
        "{said}"
    );
    assert!(
        said.contains("cairn://inference/generations/g is open\n"),
        "a pass ends nothing: {said}"
    );
    assert!(!said.contains(" of 3"), "no submission budget: {said}");
    assert!(said.contains("- run: cairn://inference/runs/3"), "{said}");
    assert!(said.ends_with(WRITE_PROFILE), "{said}");
    assert!(
        !notice(
            &verification("failed", Some("oom")),
            &generation("running", 1),
            None
        )
        .contains("cairn:~/profile"),
        "only a pass asks for the profile"
    );
}

#[test]
fn a_split_start_reports_engine_load_as_the_load_time_and_the_download_apart() {
    let mut row = verification("passed", None);
    row.load_ms = Some(162_000);
    row.timing = Some(cairn_common::executor_protocol::StartTiming {
        total_ms: 162_000,
        download_ms: 140_000,
        prepare_ms: 9_000,
        engine_load_ms: Some(13_000),
        weights: cairn_common::executor_protocol::WeightTotals {
            transferred: 5_136_696_107,
            ..Default::default()
        },
        ..Default::default()
    });
    let said = notice(&row, &generation("verified", 1), None);
    assert!(
            said.contains("engine load 13s (the load time: start to healthy with the weights already on the machines)"),
            "{said}"
        );
    assert!(
            said.contains("weight download 5.1 GB in 2m 20s, one-time: a first download onto the machines, not part of a load"),
            "{said}"
        );
    assert!(
        said.contains("2m 42s from start to healthy in all"),
        "{said}"
    );
    assert!(!said.contains("load 162s"), "{said}");
}

#[test]
fn a_profile_failure_asks_for_a_revised_draft_whatever_the_count() {
    let mut row = verification("failed", Some("out of memory"));
    row.cause = Some(FailureCause::Profile);
    let said = notice(&row, &generation("running", 5), None);
    assert!(
        said.contains("on pool box failed: out of memory."),
        "{said}"
    );
    assert!(said.contains("is open\n"), "{said}");
    assert!(said.ends_with(REDRAFT), "{said}");
    assert!(!said.contains("- run:"), "{said}");
    let mut unclassified = verification("failed", Some("engine exited"));
    unclassified.cause = None;
    assert!(
        notice(&unclassified, &generation("running", 1), None).ends_with(REDRAFT),
        "a failure recorded before causes were reads as the profile's"
    );
}

#[test]
fn an_infrastructure_failure_asks_to_verify_the_same_draft_again() {
    for outcome in ["failed", "cancelled"] {
        let mut row = verification(outcome, Some("orch restarted"));
        row.cause = Some(FailureCause::Infrastructure);
        let said = notice(&row, &generation("running", 1), None);
        assert!(said.ends_with(&reverify("d", "box")), "{said}");
        assert!(said.contains("Do not edit it"), "{said}");
        assert!(!said.contains(REDRAFT), "{said}");
    }
}
