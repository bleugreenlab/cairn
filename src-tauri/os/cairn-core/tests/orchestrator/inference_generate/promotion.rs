use cairn_core::internal::orchestrator::inference_generate::promotion::*;
use cairn_core::internal::orchestrator::inference_generate::GenerationRow;
use cairn_core::internal::orchestrator::inference_verify::digest;
use cairn_core::internal::orchestrator::inference_verify::VerificationRow;
use cairn_inference::Deployment;
use cairn_inference::InferenceProfile;
use cairn_inference::Inventory;
use cairn_inference::ProfileOrigin;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

const SHA: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

fn profile(id: &str, image_tag: &str, run: Option<&str>) -> InferenceProfile {
    let yaml = format!(
        r#"
id: {id}
model:
  name: chat/Model
  weights: [{{repo: chat/Model, revision: abc, path: m.gguf, sha256: {SHA}}}]
servedName: chat/Model
engine:
  kind: container
  image: "ghcr.io/ggml-org/llama.cpp@sha256:{SHA}"
  server: llamaCpp
  args: [-m, "{{weights}}", --alias, "{image_tag}"]
requirements: {{machines: 1}}
"#
    );
    let mut profile: InferenceProfile = serde_yaml::from_str(&yaml).unwrap();
    if let Some(run) = run {
        profile.origin = ProfileOrigin::Generated {
            run: Some(run.to_string()),
            model_revision: "abc".into(),
            starting_template: None,
            sources: Vec::new(),
            answers: Vec::new(),
        };
    }
    profile
}

fn deployment(id: &str, profile: &str) -> Deployment {
    serde_yaml::from_str(&format!(
            "{{id: {id}, profile: {profile}, machines: [box], head: box, apiPort: 8090, apiPath: /v1, healthPath: /v1/models}}"
        ))
        .unwrap()
}

fn inventory(profiles: &[&InferenceProfile], deployments: &[Deployment]) -> Inventory {
    let mut inventory = Inventory::default();
    for profile in profiles {
        inventory.insert_profile((*profile).clone());
    }
    for deployment in deployments {
        inventory.insert_deployment(deployment.clone());
    }
    inventory
}

fn verification(id: &str, profile: &InferenceProfile, outcome: &str) -> VerificationRow {
    VerificationRow {
        id: id.into(),
        profile: profile.id.to_string(),
        profile_digest: digest(profile),
        pool: "box".into(),
        deployment: format!("verify-{}-box", profile.id),
        machines: vec!["box".into()],
        requested_by: "operator".into(),
        started_at: 2,
        finished_at: None,
        outcome: outcome.into(),
        stage: "start".into(),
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
        generation_id: None,
        run_id: None,
        created_deployment: false,
        cause: None,
    }
}

fn gate(
    owned: &[Owned],
    generations: Vec<GenerationRow>,
    verifications: Vec<VerificationRow>,
) -> Gate {
    Gate::of(
        owned
            .iter()
            .map(|owned| (owned.profile.clone(), owned.clone()))
            .collect(),
        generations,
        verifications,
    )
}

#[test]
fn only_an_owned_unpromoted_profile_nothing_works_on_is_regenerable() {
    const AGENT: &str = "cairn://p/x/1/1/agent";
    let verified = profile("d", "one", Some(AGENT));
    let mut row = owned(&verified, 1);
    row.promoted = Some("v".into());
    row.active = false;
    let mut ended = generation(&row, Some("v"));
    ended.state = VERIFIED.into();
    let edited = profile("d", "two", Some(AGENT));
    let claims_origin = profile("x", "one", Some(AGENT));
    let authored = profile("a", "one", None);

    let settled = gate(
        std::slice::from_ref(&row),
        vec![ended.clone()],
        vec![verification("v", &verified, "passed")],
    );
    assert_eq!(settled.replacement_refusal(&edited), None);
    assert!(settled.replacement_refusal(&verified).is_some());
    assert!(settled.replacement_refusal(&claims_origin).is_some());
    assert!(settled.replacement_refusal(&authored).is_some());
    assert_eq!(
        settled.regenerable_profiles(&inventory(&[&edited, &claims_origin, &authored], &[])),
        BTreeSet::from(["d".to_string()])
    );

    let mut open = generation(&row, None);
    open.id = "g2".into();
    let regenerating = gate(
        std::slice::from_ref(&row),
        vec![ended.clone(), open],
        Vec::new(),
    );
    assert!(regenerating.replacement_refusal(&edited).is_some());

    let mut cleaning = ended.clone();
    cleaning.cleanup_pending = true;
    let held = gate(std::slice::from_ref(&row), vec![cleaning], Vec::new());
    assert!(held.replacement_refusal(&edited).is_some());

    let verifying = gate(
        std::slice::from_ref(&row),
        vec![ended],
        vec![verification("v2", &edited, "running")],
    );
    assert!(verifying.replacement_refusal(&edited).is_some());
}

#[test]
fn a_regeneration_target_is_its_recorded_ended_owners_own_generated_draft() {
    const AGENT: &str = "cairn://p/x/1/1/agent";
    let generated = profile("d", "one", Some(AGENT));
    let row = owned(&generated, 1);
    let mut ended = generation(&row, None);
    ended.state = "failed".into();
    let edited = profile("d", "two", Some(AGENT));
    let settled = gate(std::slice::from_ref(&row), vec![ended.clone()], Vec::new());
    assert_eq!(settled.replacement_refusal(&edited), None);

    let orphaned = gate(std::slice::from_ref(&row), Vec::new(), Vec::new());
    let why = orphaned.replacement_refusal(&edited).unwrap();
    assert!(why.contains("not recorded"), "{why}");

    let authored = profile("d", "two", None);
    let why = settled.replacement_refusal(&authored).unwrap();
    assert!(why.contains("operator's own"), "{why}");
    let mut imported = edited.clone();
    imported.origin = ProfileOrigin::Imported {
        url: "https://github.com/o/r".into(),
        commit: "c".into(),
        compose: "compose.yaml".into(),
        service: "llm".into(),
    };
    assert!(settled.replacement_refusal(&imported).is_some());
    let mut matched = edited.clone();
    matched.origin = ProfileOrigin::Generated {
        run: None,
        model_revision: "abc".into(),
        starting_template: None,
        sources: Vec::new(),
        answers: Vec::new(),
    };
    assert!(settled.replacement_refusal(&matched).is_some());

    let elsewhere = profile("d", "two", Some("cairn://p/x/2/1/agent"));
    let why = settled.replacement_refusal(&elsewhere).unwrap();
    assert!(why.contains("not generation g's agent"), "{why}");
    let mut remodelled = edited.clone();
    remodelled.model.name = "chat/Other".into();
    let why = settled.replacement_refusal(&remodelled).unwrap();
    assert!(why.contains("generated for chat/Model"), "{why}");

    let mut starting = ended;
    starting.state =
        cairn_core::internal::orchestrator::inference_generate::launch::STARTING.into();
    let launching = gate(std::slice::from_ref(&row), vec![starting], Vec::new());
    assert!(launching.replacement_refusal(&edited).is_some());
}

#[test]
fn an_unpromoted_draft_never_starts_and_only_its_running_claim_does() {
    let draft = profile("d", "one", Some("run"));
    let row = owned(&draft, 1);
    let claim = deployment("verify-d-box", "d");
    let stale = deployment("d-box", "d");
    let records = inventory(&[&draft], &[claim.clone(), stale.clone()]);

    let unclaimed = gate(
        std::slice::from_ref(&row),
        vec![generation(&row, None)],
        Vec::new(),
    );
    assert!(unclaimed.start_refusal(&records, &claim).is_some());
    assert!(unclaimed.start_refusal(&records, &stale).is_some());

    let claimed = gate(
        std::slice::from_ref(&row),
        vec![generation(&row, Some("v"))],
        vec![verification("v", &draft, "running")],
    );
    assert_eq!(claimed.start_refusal(&records, &claim), None);
    assert!(claimed.start_refusal(&records, &stale).is_some());

    let mut unconfirmed = generation(&row, Some("v"));
    unconfirmed.profile_confirmed_at = None;
    unconfirmed.profile_verification_id = None;
    let trial = gate(
        std::slice::from_ref(&row),
        vec![unconfirmed],
        vec![verification("v", &draft, "running")],
    );
    assert_eq!(trial.start_refusal(&records, &claim), None);

    let mut moved = generation(&row, Some("v"));
    moved.draft_revision = 0;
    let refused = gate(
        std::slice::from_ref(&row),
        vec![moved],
        vec![verification("v", &draft, "running")],
    );
    assert!(refused.start_refusal(&records, &claim).is_some());

    let mut ended = generation(&row, Some("v"));
    ended.state = "cancelled".into();
    assert!(gate(
        std::slice::from_ref(&row),
        vec![ended],
        vec![verification("v", &draft, "running")]
    )
    .start_refusal(&records, &claim)
    .is_some());
    assert!(gate(
        std::slice::from_ref(&row),
        vec![generation(&row, Some("v"))],
        vec![verification("v", &draft, "failed")]
    )
    .start_refusal(&records, &claim)
    .is_some());
}

#[test]
fn a_passed_trial_stays_startable_only_while_its_generation_awaits_confirmation_of_it() {
    let draft = profile("d", "one", Some("run"));
    let row = owned(&draft, 1);
    let trial = deployment("verify-d-box", "d");
    let other = deployment("d-box", "d");
    let records = inventory(&[&draft], &[trial.clone(), other.clone()]);
    let mut awaiting = generation(&row, Some("v"));
    awaiting.profile_confirmed_at = None;
    awaiting.profile_verification_id = None;
    awaiting.profile_artifact_id = None;
    let passed = gate(
        std::slice::from_ref(&row),
        vec![awaiting.clone()],
        vec![verification("v", &draft, "passed")],
    );
    assert_eq!(
        passed.trial_of(&draft, &trial).map(|pass| pass.id.as_str()),
        Some("v")
    );
    assert_eq!(passed.start_refusal(&records, &trial), None);
    assert_eq!(passed.trial_generation(&records, &trial), Some("g"));
    assert!(passed.trial_of(&draft, &other).is_none());
    assert!(passed.start_refusal(&records, &other).is_some());

    let failed = gate(
        std::slice::from_ref(&row),
        vec![awaiting.clone()],
        vec![verification("v", &draft, "failed")],
    );
    assert!(failed.trial_of(&draft, &trial).is_none());
    assert!(failed.start_refusal(&records, &trial).is_some());

    let mut revised = awaiting.clone();
    revised.draft_revision = 2;
    assert!(gate(
        std::slice::from_ref(&row),
        vec![revised],
        vec![verification("v", &draft, "passed")]
    )
    .trial_of(&draft, &trial)
    .is_none());

    let edited = profile("d", "two", Some("run"));
    assert!(passed.trial_of(&edited, &trial).is_none());
    assert!(passed
        .start_refusal(&inventory(&[&edited], std::slice::from_ref(&trial)), &trial)
        .is_some());

    let mut ended = awaiting;
    ended.state = "cancelled".into();
    assert!(gate(
        std::slice::from_ref(&row),
        vec![ended],
        vec![verification("v", &draft, "passed")]
    )
    .trial_of(&draft, &trial)
    .is_none());
}

#[test]
fn a_promoted_draft_starts_until_it_is_rewritten_or_its_origin_is_erased() {
    let draft = profile("d", "one", Some("run"));
    let mut row = owned(&draft, 1);
    row.promoted = Some("v".into());
    let stale = deployment("d-box", "d");
    let promoted = gate(
        std::slice::from_ref(&row),
        vec![generation(&row, Some("v"))],
        Vec::new(),
    );
    assert_eq!(
        promoted.start_refusal(&inventory(&[&draft], std::slice::from_ref(&stale)), &stale),
        None
    );

    let rewritten = profile("d", "two", Some("run"));
    let why = promoted
        .start_refusal(
            &inventory(&[&rewritten], std::slice::from_ref(&stale)),
            &stale,
        )
        .unwrap();
    assert!(
        why.contains("has changed since verification v passed"),
        "{why}"
    );

    let mut erased = rewritten.clone();
    erased.origin = ProfileOrigin::Authored;
    assert!(promoted
        .start_refusal(&inventory(&[&erased], std::slice::from_ref(&stale)), &stale)
        .is_some());
    let named = gate(&[], vec![generation(&owned(&erased, 1), None)], Vec::new());
    assert!(named
        .start_refusal(&inventory(&[&erased], std::slice::from_ref(&stale)), &stale)
        .is_some());
}

#[test]
fn a_profile_generated_before_ownership_was_recorded_starts_only_on_a_pass_of_it_as_it_stands() {
    let legacy = profile("l", "one", Some("run"));
    let run = deployment("l-box", "l");
    let records = inventory(&[&legacy], std::slice::from_ref(&run));
    assert!(gate(&[], Vec::new(), Vec::new())
        .start_refusal(&records, &run)
        .is_some());
    let passed = gate(&[], Vec::new(), vec![verification("v", &legacy, "passed")]);
    assert_eq!(passed.start_refusal(&records, &run), None);
    let edited = profile("l", "two", Some("run"));
    assert!(passed
        .start_refusal(&inventory(&[&edited], std::slice::from_ref(&run)), &run)
        .is_some());
    let mut template = profile("t", "one", None);
    template.origin = ProfileOrigin::Generated {
        run: None,
        model_revision: "abc".into(),
        starting_template: Some("llama".into()),
        sources: Vec::new(),
        answers: Vec::new(),
    };
    let t = deployment("t-box", "t");
    assert_eq!(
        gate(&[], Vec::new(), Vec::new())
            .start_refusal(&inventory(&[&template], std::slice::from_ref(&t)), &t),
        None
    );

    let rows = backfill_rows(&passed, &records);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].promoted.as_deref(), Some("v"));
    assert!(!rows[0].active);
    assert!(
        backfill_rows(&gate(&[], Vec::new(), Vec::new()), &records)[0]
            .promoted
            .is_none()
    );
}

#[test]
fn a_draft_is_verified_once_per_revision_on_its_pool_with_no_approval_first() {
    let draft = profile("d", "one", Some("run"));
    let row = owned(&draft, 2);
    let admitted = gate(
        std::slice::from_ref(&row),
        vec![generation(&row, None)],
        Vec::new(),
    );
    assert_eq!(
        admitted.verification_admission(&draft, "box"),
        Ok(Admission::Draft(Binding {
            generation: "g".into(),
            profile: "d".into(),
            revision: 2,
            profile_digest: digest(&draft),
            surface_digest: surface_of(&draft),
        }))
    );
    let why = admitted
        .verification_admission(&draft, "other")
        .unwrap_err();
    assert!(why.contains("on pool box, not other"), "{why}");

    let changed = profile("d", "two", Some("run"));
    let why = admitted
        .verification_admission(&changed, "box")
        .unwrap_err();
    assert!(
        why.contains("changed since generation g wrote revision 2"),
        "{why}"
    );

    let running = gate(
        std::slice::from_ref(&row),
        vec![generation(&row, Some("v"))],
        vec![verification("v", &draft, "running")],
    );
    assert!(matches!(
        running.verification_admission(&draft, "box"),
        Ok(Admission::Replay(claim)) if claim.id == "v"
    ));
    let spent = gate(
        std::slice::from_ref(&row),
        vec![generation(&row, Some("v"))],
        vec![verification("v", &draft, "failed")],
    );
    let why = spent.verification_admission(&draft, "box").unwrap_err();
    assert!(why.contains("already had its one verification, v"), "{why}");

    let mut ended = generation(&row, None);
    ended.state = "gaveUp".into();
    assert!(gate(std::slice::from_ref(&row), vec![ended], Vec::new())
        .verification_admission(&draft, "box")
        .is_err());
    let forged = profile("f", "one", Some("run"));
    assert!(admitted.verification_admission(&forged, "box").is_err());
    let ordinary = profile("o", "one", None);
    assert_eq!(
        admitted.verification_admission(&ordinary, "box"),
        Ok(Admission::Ordinary)
    );
}

#[test]
fn only_the_bound_claims_pass_of_the_draft_as_it_stands_promotes_it() {
    let draft = profile("d", "one", Some("run"));
    let row = owned(&draft, 1);
    let records = inventory(&[&draft], &[]);
    let bound_pass = gate(
        std::slice::from_ref(&row),
        vec![generation(&row, Some("v"))],
        vec![verification("v", &draft, "passed")],
    );
    assert_eq!(bound_pass.promotion(&records, "v"), Some(&row));
    let mut shown = generation(&row, Some("v"));
    shown.profile_confirmed_at = None;
    let unconfirmed = gate(
        std::slice::from_ref(&row),
        vec![shown],
        vec![verification("v", &draft, "passed")],
    );
    assert_eq!(unconfirmed.promotion(&records, "v"), None);
    let mut elsewhere = generation(&row, Some("v"));
    elsewhere.profile_surface_digest = Some("another-surface".into());
    let other_surface = gate(
        std::slice::from_ref(&row),
        vec![elsewhere],
        vec![verification("v", &draft, "passed")],
    );
    assert_eq!(other_surface.promotion(&records, "v"), None);
    let other = gate(
        std::slice::from_ref(&row),
        vec![generation(&row, Some("w"))],
        vec![verification("v", &draft, "passed")],
    );
    assert_eq!(other.promotion(&records, "v"), None);
    let rewritten = profile("d", "two", Some("run"));
    assert_eq!(
        bound_pass.promotion(&inventory(&[&rewritten], &[]), "v"),
        None
    );
    let mut cancelled = generation(&row, Some("v"));
    cancelled.state = "cancelled".into();
    assert_eq!(
        gate(
            std::slice::from_ref(&row),
            vec![cancelled],
            vec![verification("v", &draft, "passed")]
        )
        .promotion(&records, "v"),
        None
    );
    assert_eq!(
        gate(
            std::slice::from_ref(&row),
            vec![generation(&row, Some("v"))],
            vec![verification("v", &draft, "failed")]
        )
        .promotion(&records, "v"),
        None
    );
}

#[test]
fn a_draft_under_verification_is_not_rewritten_removed_or_forged() {
    let draft = profile("d", "one", Some("run"));
    let row = owned(&draft, 1);
    let owned: BTreeMap<String, Owned> = [("d".to_string(), row)].into();
    let claim = deployment("verify-d-box", "d");
    let running = vec![verification("v", &draft, "running")];
    let current = inventory(&[&draft], std::slice::from_ref(&claim));

    let rewritten = inventory(
        &[&profile("d", "two", Some("run"))],
        std::slice::from_ref(&claim),
    );
    let why = refusals(&owned, &running, &current, &rewritten, Some("g"));
    assert_eq!(why.len(), 1, "{why:?}");
    assert!(why[0].contains("verification v is running"), "{why:?}");
    let removed = inventory(&[], &[]);
    assert_eq!(
        refusals(&owned, &running, &current, &removed, None).len(),
        2
    );
    assert!(refusals(&owned, &[], &current, &rewritten, Some("g")).is_empty());

    let plain = profile("p", "one", None);
    let base = inventory(&[&plain, &draft], &[]);
    let forged = inventory(&[&profile("p", "one", Some("run")), &draft], &[]);
    assert_eq!(refusals(&owned, &[], &base, &forged, None).len(), 1);
    let copied = inventory(&[&plain, &draft, &profile("c", "one", Some("run"))], &[]);
    assert_eq!(refusals(&owned, &[], &base, &copied, None).len(), 1);
    let edited = inventory(&[&plain, &profile("d", "two", Some("run"))], &[]);
    assert!(refusals(&owned, &[], &base, &edited, None).is_empty());
}
