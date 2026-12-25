use cairn_core::internal::orchestrator::inference::{load_inventory, Authoring, Removals};
use cairn_core::internal::orchestrator::inference_generate::launch::{
    AGENT_MODE, LAUNCH_FAILED, STARTING,
};
use cairn_core::internal::orchestrator::inference_generate::promotion::load_owned;
use cairn_core::internal::orchestrator::inference_generate::{
    get_generation, promotion, GenerationRow, RUNNING,
};
use cairn_core::internal::orchestrator::inference_verify::digest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_inference::InferenceProfileId;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Arc;

use cairn_inference::Inventory;

use cairn_core::internal::orchestrator::inference::write_inventory;
use cairn_core::internal::orchestrator::inference_generate::lifecycle::*;
use cairn_core::internal::orchestrator::inference_generate::{
    insert_generation, replacement, write_generated,
};
use cairn_core::internal::orchestrator::inference_models::testing::FakeHub;
use cairn_core::internal::orchestrator::inference_models::{register, HUGGING_FACE};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{migrated_test_db, MigrationRunner, SearchIndex, TURSO_MIGRATIONS};

const HOME: &str = "cairn://p/prj/7/1/generator";
const SHA: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const ARGS: &str = r#"-m, "{weights}""#;
const ARGS_2: &str = r#"-m, "{weights}", -c, "4096""#;

fn orchestrator(db: LocalDb) -> Orchestrator {
    let root = tempfile::tempdir().unwrap().keep();
    let state = Arc::new(DbState::new(
        Arc::new(db),
        Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
    ));
    Orchestrator::builder(
        state,
        Arc::new(TestServicesBuilder::new().build()),
        root,
        cairn_core::surface_testing::surface_ports(),
    )
    .build()
}

async fn registered(db: &LocalDb) {
    let mut hub = FakeHub::fixtures();
    hub.bodies.insert(
        format!("{HUGGING_FACE}/api/models?filter=base_model:quantized:Qwen/Qwen3-Embedding-4B&limit=100"),
        "[]".into(),
    );
    register(db, &hub, "Qwen/Qwen3-Embedding-4B", None)
        .await
        .unwrap();
}

fn profile_yaml(id: &str, args: &str) -> String {
    format!(
        r#"
id: {id}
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

fn draft(id: &str, args: &str) -> Value {
    json!({ "profile": profile_yaml(id, args) })
}

fn generation(id: &str, job: &str, issue: &str) -> GenerationRow {
    GenerationRow {
        id: id.into(),
        project_id: "p".into(),
        issue_id: Some(issue.into()),
        job_id: job.into(),
        mode: AGENT_MODE.into(),
        execution_id: Some(format!("e-{id}")),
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
    }
}

async fn row(db: &LocalDb, id: &str) -> GenerationRow {
    get_generation(db, id).await.unwrap().unwrap()
}

async fn in_inventory(db: &LocalDb, profile: &str) -> bool {
    load_inventory(db)
        .await
        .unwrap()
        .profiles
        .contains_key(&InferenceProfileId::from(profile))
}

async fn receipt(db: &LocalDb, profile: &str) -> (bool, Option<String>) {
    let owned = load_owned(db).await.unwrap().remove(profile).unwrap();
    (owned.active, owned.promoted)
}

async fn claim(db: &LocalDb, id: &str, verification: &str) {
    let generation = row(db, id).await;
    let draft = generation.draft_profile.clone().unwrap();
    let owned = load_owned(db).await.unwrap().remove(&draft).unwrap();
    db.execute(
        "UPDATE inference_generations SET verification_id = ?2 WHERE id = ?1",
        params![id, verification],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO inference_verifications
               (id, profile_id, profile_digest, pool_id, deployment_id, machines_json,
                requested_by, started_at, outcome, stage)
             VALUES (?1, ?2, ?3, 'bbs', ?4, '[]', 'agent', 1, 'running', 'render')",
        params![
            verification,
            draft.as_str(),
            owned.profile_digest.as_str(),
            format!("verify-{verification}")
        ],
    )
    .await
    .unwrap();
}

async fn confirm(db: &LocalDb, id: &str) {
    db.execute(
        "UPDATE inference_generations SET profile_artifact_id = 'artifact',
                    profile_revision = draft_revision,
                    profile_surface_digest = (SELECT surface_digest FROM inference_generated_profiles
                                               WHERE profile_id = draft_profile),
                    profile_verification_id = verification_id, profile_confirmed_at = 1
              WHERE id = ?1",
        params![id],
    )
    .await
    .unwrap();
}

async fn conclude(db: &LocalDb, verification: &str, outcome: &str) {
    db.execute(
        "UPDATE inference_verifications SET outcome = ?2, finished_at = 2 WHERE id = ?1",
        params![verification, outcome],
    )
    .await
    .unwrap();
}

const FIRST_START: &str = r#"{"totalMs":162000,"downloadMs":140000,"prepareMs":9000,"engineLoadMs":13000,"weights":{"transferred":5136696107,"cached":0,"filesFetched":2,"filesCached":0}}"#;

#[tokio::test]
async fn verified_needs_the_confirmed_pass_of_the_draft_as_it_stands_and_no_agent_claims_it() {
    let db = migrated_test_db("generation-finalize-verified").await;
    registered(&db).await;
    insert_generation(&db, &generation("g1", "j1", "i"))
        .await
        .unwrap();
    write_generated(&db, HOME, "j1", &draft("a", ARGS))
        .await
        .unwrap();
    let verified = json!({ "outcome": "verified", "verification": "forged" });

    let refusal = record_outcome(&db, "j-other", "g1", &verified)
        .await
        .unwrap_err();
    assert!(refusal.contains("own agent"), "{refusal}");
    let refusal = record_outcome(&db, "j1", "g1", &verified)
        .await
        .unwrap_err();
    assert!(
        refusal.contains("confirming your profile saves it"),
        "{refusal}"
    );
    assert!(
        row(&db, "g1").await.is_open(),
        "a refused outcome ends nothing"
    );

    claim(&db, "g1", "v1").await;
    conclude(&db, "v1", "passed").await;
    promotion::settle(&db, "v1").await.unwrap();
    assert_eq!(receipt(&db, "a").await.1, None);
    let refusal = finalize_generation(&db, "g1", VERIFIED, None)
        .await
        .unwrap_err();
    assert!(refusal.contains("verification decides"), "{refusal}");

    confirm(&db, "g1").await;
    promotion::settle(&db, "v1").await.unwrap();
    assert_eq!(receipt(&db, "a").await.1.as_deref(), Some("v1"));
    write_generated(&db, HOME, "j1", &draft("a", ARGS_2))
        .await
        .unwrap();
    assert_eq!(
        row(&db, "g1").await.profile_confirmed_at,
        None,
        "a new draft clears the profile binding"
    );
    let refusal = finalize_generation(&db, "g1", VERIFIED, None)
        .await
        .unwrap_err();
    assert!(refusal.contains("verification decides"), "{refusal}");

    claim(&db, "g1", "v2").await;
    conclude(&db, "v2", "passed").await;
    db.execute(
        "UPDATE inference_verifications SET load_ms = 162000, timing_json = ?2 WHERE id = ?1",
        params!["v2", FIRST_START],
    )
    .await
    .unwrap();
    confirm(&db, "g1").await;
    let ended = finalize_generation(&db, "g1", VERIFIED, None)
        .await
        .unwrap();
    assert_eq!(ended.state, VERIFIED);
    let outcome = ended.outcome.clone().unwrap();
    assert_eq!(outcome["verification"], "v2");
    assert_eq!(
        (
            &outcome["startup"]["engineLoadMs"],
            &outcome["startup"]["downloadMs"],
            &outcome["startup"]["totalMs"],
        ),
        (&json!(13_000), &json!(140_000), &json!(162_000)),
        "the outcome records the pass's engine load and weight download apart"
    );
    assert!(in_inventory(&db, "a").await);
    assert_eq!(receipt(&db, "a").await, (true, Some("v2".into())));

    let again = finalize_generation(&db, "g1", FAILED, None).await.unwrap();
    assert_eq!(again, ended);
    assert!(in_inventory(&db, "a").await);
    let gave_up = json!({ "outcome": "gaveUp" });
    let refusal = record_outcome(&db, "j1", "g1", &gave_up).await.unwrap_err();
    assert!(refusal.contains("already ended verified"), "{refusal}");
}

#[tokio::test]
async fn any_other_ending_revokes_the_generations_authority_and_removes_its_draft() {
    let db = migrated_test_db("generation-finalize-other").await;
    registered(&db).await;
    insert_generation(&db, &generation("g1", "j1", "i"))
        .await
        .unwrap();
    write_generated(&db, HOME, "j1", &draft("a", ARGS))
        .await
        .unwrap();
    claim(&db, "g1", "v1").await;
    conclude(&db, "v1", "failed").await;

    let gave_up = json!({ "outcome": "gaveUp", "why": "the model does not fit" });
    let (said, ended) = record_outcome(&db, "j1", "g1", &gave_up).await.unwrap();
    assert_eq!(ended.state, "gaveUp");
    assert_eq!(ended.outcome, Some(gave_up));
    assert!(said.contains("Removed its draft profile a"), "{said}");
    assert_eq!(ended.draft_profile, None);
    assert!(!ended.cleanup_pending);
    assert_eq!(
        (ended.profile_artifact_id, ended.profile_verification_id),
        (None, None),
        "its profile binding is discarded"
    );
    assert!(!in_inventory(&db, "a").await);
    assert_eq!(
        receipt(&db, "a").await,
        (false, None),
        "the receipt stays, no longer a current draft"
    );
    assert!(
        write_generated(&db, HOME, "j1", &draft("a", ARGS))
            .await
            .is_err(),
        "an ended generation writes no draft"
    );
}

#[tokio::test]
async fn a_held_draft_is_removed_once_its_verification_settles_and_is_never_promoted() {
    let db = migrated_test_db("generation-finalize-held").await;
    registered(&db).await;
    insert_generation(&db, &generation("g1", "j1", "i"))
        .await
        .unwrap();
    write_generated(&db, HOME, "j1", &draft("a", ARGS))
        .await
        .unwrap();
    claim(&db, "g1", "v1").await;

    let ended = finalize_generation(&db, "g1", CANCELLED, None)
        .await
        .unwrap();
    assert_eq!(ended.state, CANCELLED);
    assert_eq!(ended.draft_profile.as_deref(), Some("a"));
    assert!(
        ended.cleanup_pending,
        "the held removal is pending, not claimed"
    );
    assert!(in_inventory(&db, "a").await);
    assert_eq!(receipt(&db, "a").await, (false, None));
    assert_eq!(retry_cleanup(&db).await.unwrap(), 1, "still held");

    conclude(&db, "v1", "passed").await;
    verification_settled(&db, "v1").await;
    let settled = row(&db, "g1").await;
    assert_eq!(settled.state, CANCELLED);
    assert_eq!(
        (settled.draft_profile, settled.cleanup_pending),
        (None, false)
    );
    assert!(!in_inventory(&db, "a").await);
    assert_eq!(receipt(&db, "a").await, (false, None));
}

#[tokio::test]
async fn a_confirmed_pass_no_one_settled_before_a_crash_keeps_its_profile_and_an_unconfirmed_one_does_not(
) {
    let db = migrated_test_db("generation-finalize-crash").await;
    registered(&db).await;
    for (id, job) in [("g1", "j1"), ("g2", "j2")] {
        insert_generation(&db, &generation(id, job, "i"))
            .await
            .unwrap();
    }
    write_generated(&db, HOME, "j1", &draft("a", ARGS))
        .await
        .unwrap();
    write_generated(&db, HOME, "j2", &draft("b", ARGS))
        .await
        .unwrap();
    for (id, verification) in [("g1", "v1"), ("g2", "v2")] {
        claim(&db, id, verification).await;
        conclude(&db, verification, "passed").await;
    }
    confirm(&db, "g1").await;

    let unconfirmed = finalize_generation(&db, "g2", FAILED, None).await.unwrap();
    assert_eq!(unconfirmed.state, FAILED);
    assert!(!in_inventory(&db, "b").await);

    let why = json!({ "outcome": FAILED, "why": "its agent's job ended failed" });
    let ended = finalize_generation(&db, "g1", FAILED, Some(&why))
        .await
        .unwrap();
    assert_eq!(ended.state, VERIFIED);
    let outcome = ended.outcome.unwrap();
    assert_eq!(
        (
            outcome["endedAs"].as_str(),
            outcome["verification"].as_str()
        ),
        (Some(FAILED), Some("v1"))
    );
    assert_eq!(outcome["why"], why["why"]);
    assert!(in_inventory(&db, "a").await);
    assert_eq!(receipt(&db, "a").await.1.as_deref(), Some("v1"));
}

#[tokio::test]
async fn settlement_leaves_a_pass_open_for_its_profile_and_a_failure_open_whatever_its_count() {
    let db = migrated_test_db("generation-finalize-settled").await;
    registered(&db).await;
    for (id, job) in [("g1", "j1"), ("g2", "j2"), ("g3", "j3")] {
        insert_generation(&db, &generation(id, job, "i"))
            .await
            .unwrap();
    }
    write_generated(&db, HOME, "j1", &draft("a", ARGS))
        .await
        .unwrap();
    for args in [ARGS, ARGS_2, ARGS, ARGS_2] {
        write_generated(&db, HOME, "j2", &draft("b", args))
            .await
            .unwrap();
    }
    write_generated(&db, HOME, "j3", &draft("c", ARGS))
        .await
        .unwrap();
    for (id, verification, outcome) in [
        ("g1", "v1", "passed"),
        ("g2", "v2", "failed"),
        ("g3", "v3", "failed"),
    ] {
        claim(&db, id, verification).await;
        conclude(&db, verification, outcome).await;
        verification_settled(&db, verification).await;
    }

    let passed = row(&db, "g1").await;
    assert!(
        passed.is_open(),
        "a pass waits for the operator to confirm its profile"
    );
    assert!(in_inventory(&db, "a").await);
    assert_eq!(
        receipt(&db, "a").await,
        (true, None),
        "nothing is saved yet"
    );
    let fourth = row(&db, "g2").await;
    assert!(
        fourth.is_open(),
        "a failed fourth candidate is not an ending either"
    );
    assert_eq!(fourth.draft_profile.as_deref(), Some("b"));
    assert!(in_inventory(&db, "b").await);
    let open = row(&db, "g3").await;
    assert!(open.is_open(), "a failed candidate is not an ending");
    assert!(in_inventory(&db, "c").await);
}

#[tokio::test]
async fn an_old_generations_cleanup_never_removes_a_draft_its_id_now_names_for_another() {
    let db = migrated_test_db("generation-cleanup-owner").await;
    registered(&db).await;
    insert_generation(&db, &generation("old", "j-old", "i"))
        .await
        .unwrap();
    write_generated(&db, HOME, "j-old", &draft("a", ARGS))
        .await
        .unwrap();
    claim(&db, "old", "v1").await;
    let ended = finalize_generation(&db, "old", CANCELLED, None)
        .await
        .unwrap();
    assert!(
        ended.cleanup_pending,
        "its running verification holds the draft"
    );

    conclude(&db, "v1", "failed").await;
    cairn_core::internal::orchestrator::inference::delete_profile(&db, "a")
        .await
        .unwrap();
    insert_generation(&db, &generation("new", "j-new", "i2"))
        .await
        .unwrap();
    write_generated(&db, HOME, "j-new", &draft("a", ARGS))
        .await
        .unwrap();
    assert_eq!(row(&db, "old").await.draft_profile.as_deref(), Some("a"));

    assert_eq!(retry_cleanup(&db).await.unwrap(), 0);
    verification_settled(&db, "v1").await;
    let finalized = finalize_generation(&db, "old", CANCELLED, None)
        .await
        .unwrap();
    assert_eq!(
        (finalized.draft_profile, finalized.cleanup_pending),
        (None, false),
        "only the old pointer is forgotten"
    );
    assert!(in_inventory(&db, "a").await, "the new owner's draft stays");
    assert!(row(&db, "new").await.is_open());
    assert_eq!(receipt(&db, "a").await, (true, None));
    let owner = load_owned(&db).await.unwrap().remove("a").unwrap();
    assert_eq!(owner.generation, "new");
}

#[tokio::test]
async fn a_draft_without_an_ownership_record_is_not_removed() {
    let db = migrated_test_db("generation-cleanup-unowned").await;
    registered(&db).await;
    put_profile(&db, "z").await;
    let mut ended = generation("g1", "j1", "i");
    ended.state = FAILED.into();
    ended.draft_profile = Some("z".into());
    insert_generation(&db, &ended).await.unwrap();

    assert_eq!(retry_cleanup(&db).await.unwrap(), 1, "pending, not removed");
    let left = row(&db, "g1").await;
    assert_eq!(
        (left.draft_profile.as_deref(), left.cleanup_pending),
        (Some("z"), true)
    );
    assert!(in_inventory(&db, "z").await);

    promotion::reconcile(&db).await.unwrap();
    assert_eq!(retry_cleanup(&db).await.unwrap(), 0);
    assert!(!in_inventory(&db, "z").await);
    assert_eq!(row(&db, "g1").await.draft_profile, None);
}

async fn regenerating(name: &str) -> LocalDb {
    let db = migrated_test_db(name).await;
    registered(&db).await;
    insert_generation(&db, &generation("old", "j-old", "i"))
        .await
        .unwrap();
    write_generated(&db, HOME, "j-old", &draft("a", ARGS))
        .await
        .unwrap();
    claim(&db, "old", "v1").await;
    conclude(&db, "v1", "passed").await;
    verification_settled(&db, "v1").await;
    confirm(&db, "old").await;
    finalize_generation(&db, "old", VERIFIED, None)
        .await
        .unwrap();
    assert_eq!(row(&db, "old").await.state, VERIFIED);
    let mut edited =
        load_inventory(&db).await.unwrap().profiles[&InferenceProfileId::from("a")].clone();
    edited.notes = Some("edited by the operator".into());
    let mut edit = Inventory::default();
    edit.insert_profile(edited);
    write_inventory(
        &db,
        &Authoring::Patch {
            upsert: Some(edit.to_yaml()),
            remove: Removals::default(),
        },
    )
    .await
    .unwrap();
    assert_eq!(receipt(&db, "a").await.1, None, "the edit cleared the pass");

    let target = replacement::capture(&db, "Qwen/Qwen3-Embedding-4B", "a")
        .await
        .unwrap();
    insert_generation(&db, &generation("new", "j-new", "i2"))
        .await
        .unwrap();
    db.write(move |conn| {
        let target = target.clone();
        Box::pin(async move { replacement::record_in(conn, "new", &target).await })
    })
    .await
    .unwrap();
    db
}

async fn saved_body(db: &LocalDb, id: &str) -> String {
    db.query_one(
        "SELECT body_json FROM inference_profiles WHERE id = ?1",
        params![id],
        |row| row.text(0),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn a_regeneration_ending_before_its_first_accepted_draft_leaves_its_target_untouched() {
    let db = regenerating("generation-replacement-preaccept").await;
    let body = saved_body(&db, "a").await;
    let owner = load_owned(&db).await.unwrap().remove("a").unwrap();

    let ended = finalize_generation(&db, "new", FAILED, None).await.unwrap();
    assert_eq!(
        (
            ended.state.as_str(),
            ended.draft_profile,
            ended.cleanup_pending
        ),
        (FAILED, None, false)
    );
    assert_eq!(retry_cleanup(&db).await.unwrap(), 0);
    assert_eq!(
        saved_body(&db, "a").await,
        body,
        "the target is as captured"
    );
    assert_eq!(load_owned(&db).await.unwrap().remove("a").unwrap(), owner);
    assert_eq!(row(&db, "old").await.state, VERIFIED);
    assert!(replacement::load(&db, "new").await.unwrap().is_some());

    replacement::capture(&db, "Qwen/Qwen3-Embedding-4B", "a")
        .await
        .unwrap();
}

#[tokio::test]
async fn a_regeneration_failing_after_its_draft_was_accepted_removes_that_draft() {
    let db = regenerating("generation-replacement-postaccept").await;
    write_generated(&db, HOME, "j-new", &draft("a", ARGS))
        .await
        .unwrap();
    let owner = load_owned(&db).await.unwrap().remove("a").unwrap();
    assert_eq!((owner.generation.as_str(), owner.active), ("new", true));

    let ended = finalize_generation(&db, "new", FAILED, None).await.unwrap();
    assert_eq!(
        (
            ended.state.as_str(),
            ended.draft_profile,
            ended.cleanup_pending
        ),
        (FAILED, None, false)
    );
    assert!(
        !in_inventory(&db, "a").await,
        "the accepted draft is removed"
    );
    let receipt = load_owned(&db).await.unwrap().remove("a").unwrap();
    assert_eq!(
        (receipt.generation.as_str(), receipt.active),
        ("new", false),
        "the receipt stays with the generation that took it"
    );
    let captured = replacement::load(&db, "new").await.unwrap().unwrap();
    assert!(
        captured.body.contains("edited by the operator"),
        "the capture still holds the profile as it was saved"
    );
    assert_eq!(
        row(&db, "old").await.state,
        VERIFIED,
        "the old owner's record is unchanged"
    );
}

async fn seeded(name: &str) -> Orchestrator {
    let orch = orchestrator(migrated_test_db(name).await);
    let db = &orch.db.local;
    db.execute_script(
        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','w','P','prj','/tmp/p',1,1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('i','p',7,'Generate profile','active',1,1), ('i2','p',8,'Generate profile','active',1,1);
             INSERT INTO jobs (id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment)
               VALUES ('j1','i','p','Generator','running',1,1,'generator'),
                      ('j3','i2','p','Generator','running',1,1,'generator'),
                      ('j4','i','p','Generator','running',1,1,'generator-2');
             INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at)
               VALUES ('r1','i','p','j1','live',1,1), ('r3','i2','p','j3','live',1,1), ('r4','i','p','j4','live',1,1);
             INSERT INTO prompts (id, run_id, job_id, questions, uri_segment, created_at)
               VALUES ('q1','r1','j1','[{\"question\":\"Quantization?\",\"options\":[]}]','q-1',1);",
    )
    .await
    .unwrap();
    registered(db).await;
    for (id, job, issue, profile) in [
        ("g1", "j1", "i", "a"),
        ("g3", "j3", "i2", "c"),
        ("g4", "j4", "i", "d"),
    ] {
        insert_generation(db, &generation(id, job, issue))
            .await
            .unwrap();
        write_generated(db, HOME, job, &draft(profile, ARGS))
            .await
            .unwrap();
    }
    orch
}

async fn withdrawn(db: &LocalDb, prompt: &str) -> bool {
    db.query_one(
        "SELECT withdrawn_at IS NOT NULL FROM prompts WHERE id = ?1",
        params![prompt],
        |row| row.i64(0),
    )
    .await
    .unwrap()
        != 0
}

#[tokio::test]
async fn waiting_ends_nothing_and_a_stop_a_resolution_or_an_ended_job_does() {
    let orch = seeded("generation-lifecycle-hooks").await;
    let db = orch.db.local.clone();

    job_ended(&orch, "j1").await.unwrap();
    reconcile_on_startup(&orch).await.unwrap();
    for id in ["g1", "g3", "g4"] {
        assert!(row(&db, id).await.is_open(), "{id} is open while it waits");
    }
    assert!(!withdrawn(&db, "q1").await);
    assert!(in_inventory(&db, "a").await);

    operator_stopped(&orch, "j1").await.unwrap();
    let stopped = row(&db, "g1").await;
    assert_eq!(stopped.state, CANCELLED);
    assert!(!in_inventory(&db, "a").await);
    assert!(withdrawn(&db, "q1").await);
    assert!(
        write_generated(&db, HOME, "j1", &draft("a", ARGS))
            .await
            .is_err(),
        "a resumed conversation does not resurrect the draft"
    );

    issue_resolved(&orch, "i2").await.unwrap();
    assert_eq!(row(&db, "g3").await.state, CANCELLED);
    assert!(!in_inventory(&db, "c").await);
    assert!(row(&db, "g4").await.is_open());

    db.execute("UPDATE jobs SET status = 'complete' WHERE id = 'j4'", ())
        .await
        .unwrap();
    job_ended(&orch, "j4").await.unwrap();
    let failed = row(&db, "g4").await;
    assert_eq!(failed.state, FAILED);
    assert!(failed.outcome.unwrap()["why"]
        .as_str()
        .unwrap()
        .contains("ended complete"),);
    assert!(!in_inventory(&db, "d").await);

    let status = db
        .query_one("SELECT status FROM issues WHERE id = 'i'", (), |row| {
            row.text(0)
        })
        .await
        .unwrap();
    assert_eq!(
        status, "active",
        "a generation's issue is never closed for it"
    );
}

async fn queued(name: &str) -> Orchestrator {
    let orch = seeded(name).await;
    orch.db
        .local
        .execute_script(
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                   VALUES ('exec-q', 'inference-generate', 'i', 'p', 'running', 1, 2);
                 INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status,
                                   created_at, updated_at, uri_segment)
                   VALUES ('jq', 'exec-q', 'i', 'p', 'Generator', 'queued', 1, 1, 'generator-q');",
        )
        .await
        .unwrap();
    let mut unbound = generation("gq", "", "i");
    unbound.state = STARTING.into();
    unbound.execution_id = Some("exec-q".into());
    insert_generation(&orch.db.local, &unbound).await.unwrap();
    orch
}

async fn launch_failures(db: &LocalDb) -> usize {
    cairn_core_base::issues::comments::list(db, "i")
        .await
        .unwrap()
        .into_iter()
        .filter(|comment| comment.content.starts_with("**Launch failed.**"))
        .count()
}

#[tokio::test]
async fn a_queued_agent_cancelled_before_it_binds_fails_the_launch_without_a_restart() {
    let orch = queued("generation-unbound-cancelled").await;
    let db = orch.db.local.clone();

    job_ended(&orch, "jq").await.unwrap();
    assert_eq!(row(&db, "gq").await.state, STARTING);
    assert_eq!(launch_failures(&db).await, 0);

    db.execute("UPDATE jobs SET status = 'cancelled' WHERE id = 'jq'", ())
        .await
        .unwrap();
    job_ended(&orch, "jq").await.unwrap();
    let failed = row(&db, "gq").await;
    assert_eq!(failed.state, LAUNCH_FAILED);
    assert_eq!(failed.job_id, "", "it never bound");
    assert_eq!(launch_failures(&db).await, 1);
    for id in ["g1", "g3", "g4"] {
        assert!(row(&db, id).await.is_open(), "{id} is not this execution's");
    }

    job_ended(&orch, "jq").await.unwrap();
    assert_eq!(row(&db, "gq").await, failed);
    assert_eq!(launch_failures(&db).await, 1);
}

#[tokio::test]
async fn an_operator_stop_of_an_agent_that_never_bound_fails_its_launch() {
    let orch = queued("generation-unbound-stopped").await;
    let db = orch.db.local.clone();
    db.execute("UPDATE jobs SET status = 'cancelled' WHERE id = 'jq'", ())
        .await
        .unwrap();

    operator_stopped(&orch, "jq").await.unwrap();
    assert_eq!(row(&db, "gq").await.state, LAUNCH_FAILED);
    assert_eq!(launch_failures(&db).await, 1);
    job_ended(&orch, "jq").await.unwrap();
    assert_eq!(launch_failures(&db).await, 1);
}

async fn put_profile(db: &LocalDb, id: &str) {
    let profile = serde_yaml::from_str(&profile_yaml(id, ARGS)).unwrap();
    let mut records = Inventory::default();
    records.insert_profile(profile);
    write_inventory(
        db,
        &Authoring::Patch {
            upsert: Some(records.to_yaml()),
            remove: Removals::default(),
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn the_upgrade_retires_running_workflow_generations_once_keeping_only_proven_drafts() {
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open(dir.path().join("upgrade.db")).await.unwrap();
    let before: Vec<_> = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != "inference_generated_profiles")
        .copied()
        .collect();
    assert!(
        before.len() < TURSO_MIGRATIONS.len(),
        "the ownership migration is in the lineage"
    );
    MigrationRunner::new(before).run(&db).await.unwrap();
    db.execute_script(
        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','w','P','prj','/tmp/p',1,1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('i','p',7,'Generate profile','active',1,1), ('i2','p',8,'Generate profile','active',1,1);
             INSERT INTO jobs (id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment)
               VALUES ('j-wf','i','p','inference-generate','running',1,1,'inference-generate'),
                      ('j-wf2','i2','p','inference-generate','running',1,1,'inference-generate');
             INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at)
               VALUES ('r-wf','i','p','j-wf','live',1,1), ('r-wf2','i2','p','j-wf2','crashed',1,1);
             INSERT INTO workflow_run (run_id, job_id, workflow_id, project_id, anchor_branch, branch_mode,
                                       package_path, script_path, args_json, output_name, created_at)
               VALUES ('r-wf','j-wf','inference-generate','p','main','inherit','/wf','/wf/main.ts','{}','result',1),
                      ('r-wf2','j-wf2','inference-generate','p','main','inherit','/wf','/wf/main.ts','{}','result',1);
             INSERT INTO prompts (id, run_id, job_id, questions, uri_segment, created_at)
               VALUES ('q-wf','r-wf','j-wf','[{\"question\":\"Approve?\",\"options\":[]}]','q-1',1);
             INSERT INTO inference_generations
               (id, project_id, issue_id, job_id, node_uri, model, pool, state, draft_profile,
                draft_written_at, approved_surface, started_at)
               VALUES ('legacy','p','i','j-wf','cairn://p/prj/7/1/inference-generate',
                       'Qwen/Qwen3-Embedding-4B','bbs','running','a',1,'stale-approval',1),
                      ('proven','p','i2','j-wf2','cairn://p/prj/8/1/inference-generate',
                       'Qwen/Qwen3-Embedding-4B','bbs','running','b',1,'stale-approval',1);",
    )
    .await
    .unwrap();
    MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
        .run(&db)
        .await
        .unwrap();
    let orch = orchestrator(db);
    let db = orch.db.local.clone();
    registered(&db).await;
    put_profile(&db, "a").await;
    put_profile(&db, "b").await;
    let b = digest(&load_inventory(&db).await.unwrap().profiles[&InferenceProfileId::from("b")]);
    db.execute(
        "INSERT INTO inference_verifications
               (id, profile_id, profile_digest, pool_id, deployment_id, machines_json,
                requested_by, started_at, finished_at, outcome, stage)
             VALUES ('v-b', 'b', ?1, 'bbs', 'verify-b', '[]', 'operator', 1, 2, 'passed', 'done')",
        params![b.as_str()],
    )
    .await
    .unwrap();
    let legacy = row(&db, "legacy").await;
    assert_eq!((legacy.mode.as_str(), legacy.attempts), ("workflow", 0));

    reconcile_on_startup(&orch).await.unwrap();

    let retired = row(&db, "legacy").await;
    assert_eq!(retired.state, FAILED);
    let outcome = retired.outcome.clone().unwrap();
    assert_eq!(outcome["annotated"], true);
    assert_eq!(retired.draft_profile, None);
    assert!(!in_inventory(&db, "a").await);
    let kept = row(&db, "proven").await;
    assert_eq!(kept.state, VERIFIED);
    assert!(
        in_inventory(&db, "b").await,
        "a proven draft survives the upgrade"
    );

    let count = |sql: &'static str| {
        let db = db.clone();
        async move { db.query_one(sql, (), |row| row.i64(0)).await.unwrap() }
    };
    assert_eq!(
        count("SELECT COUNT(*) FROM workflow_run").await,
        0,
        "nothing to redispatch"
    );
    assert_eq!(
        count("SELECT COUNT(*) FROM runs WHERE status = 'exited' AND exit_reason = 'inference_generation_retired'").await,
        2
    );
    assert_eq!(
        count("SELECT COUNT(*) FROM jobs WHERE status = 'failed'").await,
        2
    );
    assert!(withdrawn(&db, "q-wf").await);
    assert_eq!(
        count("SELECT COUNT(*) FROM issues WHERE status = 'active'").await,
        2,
        "the issues stay open"
    );
    let notes = |issue: &'static str| {
        let db = db.clone();
        async move {
            cairn_core_base::issues::comments::list(&db, issue)
                .await
                .unwrap()
                .into_iter()
                .map(|comment| comment.content)
                .collect::<Vec<_>>()
        }
    };
    let on_i = notes("i").await;
    assert_eq!(on_i.len(), 1);

    MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
        .run(&db)
        .await
        .unwrap();
    reconcile_on_startup(&orch).await.unwrap();
    assert_eq!(row(&db, "legacy").await, retired);
    assert_eq!(row(&db, "proven").await, kept);
    assert_eq!((notes("i").await.len(), notes("i2").await.len()), (1, 1));
}

async fn retired_beside_held(name: &str, retired: &[(&str, &str, i64)]) -> Orchestrator {
    let orch = orchestrator(migrated_test_db(name).await);
    let db = orch.db.local.clone();
    registered(&db).await;
    insert_generation(&db, &generation("g1", "j1", "i"))
        .await
        .unwrap();
    write_generated(&db, HOME, "j1", &draft("a", ARGS))
        .await
        .unwrap();
    claim(&db, "g1", "v1").await;
    let held = finalize_generation(&db, "g1", CANCELLED, None)
        .await
        .unwrap();
    assert!(held.cleanup_pending);
    conclude(&db, "v1", "failed").await;
    for (id, issue, started_at) in retired {
        let mut row = generation(id, &format!("j-{id}"), issue);
        row.mode = "workflow".into();
        row.execution_id = None;
        row.state = FAILED.into();
        row.started_at = *started_at;
        row.finished_at = Some(*started_at);
        row.outcome = Some(json!({ "outcome": FAILED, "why": UPGRADE_REASON, "upgrade": true }));
        insert_generation(&db, &row).await.unwrap();
    }
    orch
}

async fn comment_count(db: &LocalDb) -> i64 {
    db.query_one("SELECT COUNT(*) FROM comments", (), |row| row.i64(0))
        .await
        .unwrap()
}

async fn assert_draft_removed(db: &LocalDb) {
    let g1 = row(db, "g1").await;
    assert_eq!((g1.draft_profile, g1.cleanup_pending), (None, false));
    assert!(!in_inventory(db, "a").await);
}

#[tokio::test]
async fn a_retired_generation_whose_issue_is_gone_owes_no_note_and_blocks_no_cleanup() {
    let orch = retired_beside_held("generation-upgrade-gone-issue", &[("legacy", "gone", 2)]).await;
    let db = orch.db.local.clone();

    reconcile_on_startup(&orch).await.unwrap();

    assert_draft_removed(&db).await;
    let settled = row(&db, "legacy").await;
    let outcome = settled.outcome.clone().unwrap();
    assert_eq!(
        (&outcome["annotated"], &outcome["issueMissing"]),
        (&json!(true), &json!(true))
    );
    assert_eq!(comment_count(&db).await, 0);

    reconcile_on_startup(&orch).await.unwrap();
    assert_eq!(row(&db, "legacy").await, settled);
    assert_eq!(comment_count(&db).await, 0);
}
