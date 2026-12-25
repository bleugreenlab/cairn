use cairn_core::internal::fleet::models::settings::Ms;
use cairn_core::internal::orchestrator::inference_generate::lifecycle::VERIFIED;
use cairn_core::internal::orchestrator::inference_generate::promotion::Gate;
use cairn_core::internal::orchestrator::inference_generate::promotion::Owned;
use cairn_core::internal::orchestrator::inference_generate::promotion::{generation, owned};
use cairn_core::internal::orchestrator::inference_generate::trial::verification;
use cairn_core::internal::orchestrator::inference_generate::trial::*;
use cairn_core::internal::orchestrator::inference_generate::GenerationRow;
use cairn_core::internal::orchestrator::inference_verify::VerificationRow;
use cairn_inference::Deployment;
use cairn_inference::InferenceProfile;
use cairn_inference::Inventory;

const SHA: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

fn profile(extra: &str) -> InferenceProfile {
    serde_yaml::from_str(&format!(
        r#"
id: d
model:
  name: chat/Model
  weights: [{{repo: chat/Model, revision: abc, path: m.gguf, sha256: {SHA}}}]
servedName: chat/Model
engine:
  kind: container
  image: "ghcr.io/ggml-org/llama.cpp@sha256:{SHA}"
  server: llamaCpp
  args: [-m, "{{weights}}"]
requirements: {{machines: 1}}
{extra}
"#
    ))
    .unwrap()
}

fn deployment(id: &str) -> Deployment {
    serde_yaml::from_str(&format!(
            "{{id: {id}, profile: d, machines: [box], head: box, apiPort: 8090, apiPath: /v1, healthPath: /v1/models}}"
        ))
        .unwrap()
}

fn pass(id: &str, deployment: &str, profile: &InferenceProfile) -> VerificationRow {
    let mut row = verification(id, deployment, profile);
    row.finished_at = Some(1_000);
    row.generation_id = Some("g".into());
    row
}

fn awaiting(draft: &InferenceProfile) -> (Owned, GenerationRow, VerificationRow) {
    let row = owned(draft, 1);
    let mut generation = generation(&row, Some("v"));
    generation.profile_confirmed_at = None;
    (row, generation, pass("v", "verify-d-box", draft))
}

fn gate_of(row: &Owned, generation: &GenerationRow, pass: &VerificationRow) -> Gate {
    Gate::of(
        [(row.profile.clone(), row.clone())].into(),
        vec![generation.clone()],
        vec![pass.clone()],
    )
}

fn inventory(profile: &InferenceProfile, deployment: &Deployment) -> Inventory {
    let mut inventory = Inventory::default();
    inventory.insert_profile(profile.clone());
    inventory.insert_deployment(deployment.clone());
    inventory
}

const WINDOW: Ms = 30 * 60_000;

fn at(now: Ms) -> Clock {
    Clock {
        now,
        window: WINDOW,
        idle_since: 1_000,
        streaming: false,
    }
}

#[test]
fn a_card_runs_one_playground_call_at_a_time_until_it_has_ended() {
    began("one-at-a-time").unwrap();
    assert!(began("one-at-a-time").is_err());
    assert!(activity_of("one-at-a-time").streaming == 1);
    ended("one-at-a-time", 5);
    began("one-at-a-time").unwrap();
    ended("one-at-a-time", 6);
    assert_eq!(activity_of("one-at-a-time").last_end, Some(6));
}

#[test]
fn an_idle_trial_is_due_past_its_window_and_never_while_streaming() {
    assert!(!due(1_000 + WINDOW - 1, 1_000, WINDOW, false));
    assert!(due(1_000 + WINDOW, 1_000, WINDOW, false));
    assert!(!due(1_000 + WINDOW * 4, 1_000, WINDOW, true));
}

#[test]
fn the_idle_clock_runs_from_the_latest_pass_request_or_stream() {
    let draft = profile("");
    let pass = pass("v", "verify-d-box", &draft);
    assert_eq!(idle_since(&pass, None, None), 1_000);
    assert_eq!(idle_since(&pass, Some(5_000), None), 5_000);
    assert_eq!(idle_since(&pass, Some(5_000), Some(7_000)), 7_000);
}

#[test]
fn an_awaiting_trial_is_kept_until_idle_and_stopped_once_revised_edited_or_ended() {
    let draft = profile("");
    let trial = deployment("verify-d-box");
    let (row, awaiting, pass) = awaiting(&draft);
    let records = inventory(&draft, &trial);
    let gate = gate_of(&row, &awaiting, &pass);
    assert_eq!(
        verdict(&gate, &records, &awaiting, &pass, &trial, at(2_000), false),
        Verdict::Keep
    );
    assert!(matches!(
        verdict(&gate, &records, &awaiting, &pass, &trial, at(1_000 + WINDOW), false),
        Verdict::Stop(why) if why.contains("idle window")
    ));
    let mut streaming = at(1_000 + WINDOW);
    streaming.streaming = true;
    assert_eq!(
        verdict(&gate, &records, &awaiting, &pass, &trial, streaming, false),
        Verdict::Keep
    );

    let mut revised = awaiting.clone();
    revised.draft_revision = 2;
    revised.verification_id = None;
    let gate = gate_of(&row, &revised, &pass);
    assert!(matches!(
        verdict(&gate, &records, &revised, &pass, &trial, at(2_000), false),
        Verdict::Stop(why) if why.contains("no longer what that trial passed")
    ));

    let mut edited = profile("");
    edited.served_name = "chat/Other".into();
    let gate = gate_of(&row, &awaiting, &pass);
    assert!(matches!(
        verdict(
            &gate,
            &inventory(&edited, &trial),
            &awaiting,
            &pass,
            &trial,
            at(2_000),
            false
        ),
        Verdict::Stop(_)
    ));

    for state in ["cancelled", "gaveUp", "cannotRun", "failed"] {
        let mut ended = awaiting.clone();
        ended.state = state.into();
        let mut row = row.clone();
        row.active = false;
        let gate = gate_of(&row, &ended, &pass);
        assert!(
            matches!(
                verdict(&gate, &records, &ended, &pass, &trial, at(2_000), false),
                Verdict::Stop(why) if why.contains(state)
            ),
            "{state}"
        );
    }
}

#[test]
fn a_confirmation_stops_the_trial_unless_a_run_waits_to_adopt_it() {
    let draft = profile("");
    let (mut row, awaiting, mut pass) = awaiting(&draft);
    row.promoted = Some("v".into());
    let mut confirmed = awaiting;
    confirmed.state = VERIFIED.into();
    confirmed.profile_confirmed_at = Some(1_500);
    confirmed.finished_at = Some(1_500);
    let trial = deployment("verify-d-box");
    let records = inventory(&draft, &trial);
    let gate = gate_of(&row, &confirmed, &pass);
    assert!(matches!(
        verdict(&gate, &records, &confirmed, &pass, &trial, at(2_000), false),
        Verdict::Stop(why) if why.contains("confirmed")
    ));
    assert_eq!(
        verdict(&gate, &records, &confirmed, &pass, &trial, at(2_000), true),
        Verdict::Leave
    );
    assert_eq!(
        verdict(
            &gate,
            &records,
            &confirmed,
            &pass,
            &trial,
            at(1_500 + CONFIRMED_GRACE_MS + 1),
            false
        ),
        Verdict::Leave
    );

    pass.run_id = Some(7);
    pass.deployment = "d-box".into();
    let ordinary = deployment("d-box");
    let records = inventory(&draft, &ordinary);
    let gate = gate_of(&row, &confirmed, &pass);
    assert_eq!(
        verdict(
            &gate,
            &records,
            &confirmed,
            &pass,
            &ordinary,
            at(2_000),
            false
        ),
        Verdict::Leave
    );
}

#[test]
fn a_later_verification_of_the_same_deployment_is_left_alone() {
    let draft = profile("");
    let (row, awaiting, pass) = awaiting(&draft);
    let mut later = verification("w", "verify-d-box", &draft);
    later.outcome = "running".into();
    let mut claiming = awaiting;
    claiming.verification_id = Some("w".into());
    let trial = deployment("verify-d-box");
    let gate = Gate::of(
        [(row.profile.clone(), row.clone())].into(),
        vec![claiming.clone()],
        vec![pass.clone(), later],
    );
    assert_eq!(
        verdict(
            &gate,
            &inventory(&draft, &trial),
            &claiming,
            &pass,
            &trial,
            at(2_000),
            false
        ),
        Verdict::Leave
    );
}

#[test]
fn the_playground_follows_what_the_profile_serves() {
    assert_eq!(kind(&profile("")), Some(PlaygroundKind::Chat));
    assert_eq!(
        kind(&profile("verbs: [embed]")),
        Some(PlaygroundKind::Embed)
    );
    assert_eq!(
        kind(&profile("verbs: [decide]\ndecideWire: systemone")),
        Some(PlaygroundKind::Decide)
    );
    assert_eq!(
        kind(&profile("verbs: [decide]")),
        Some(PlaygroundKind::Chat),
        "a profile deciding over chat logprobs is tried as a chat"
    );
    assert_eq!(kind(&profile("verbs: [speak]")), None);
}

#[test]
fn an_input_of_another_kind_or_an_image_it_does_not_take_is_refused() {
    let chat = PlaygroundInput::Chat {
        prompt: "hi".into(),
        image: None,
    };
    assert_eq!(chat.refusal(Some(PlaygroundKind::Chat), false), None);
    assert!(chat.refusal(Some(PlaygroundKind::Embed), false).is_some());
    assert!(chat.refusal(None, false).is_some());
    let pictured = PlaygroundInput::Chat {
        prompt: "what is this".into(),
        image: Some("data:image/png;base64,AAAA".into()),
    };
    assert!(pictured
        .refusal(Some(PlaygroundKind::Chat), false)
        .is_some_and(|why| why.contains("does not take images")));
    assert_eq!(pictured.refusal(Some(PlaygroundKind::Chat), true), None);
    let one_option = PlaygroundInput::Decide {
        text: "t".into(),
        question: "q".into(),
        options: vec!["a".into()],
    };
    assert!(one_option
        .refusal(Some(PlaygroundKind::Decide), false)
        .is_some());
    let predicate = PlaygroundInput::Decide {
        text: "t".into(),
        question: "q".into(),
        options: Vec::new(),
    };
    assert_eq!(predicate.refusal(Some(PlaygroundKind::Decide), false), None);
}
