use cairn_core::internal::orchestrator::inference_generate::GenerationRow;
use cairn_core::internal::orchestrator::inference_generate::PoolFacts;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_inference::InferenceProfile;
use std::collections::BTreeMap;
use std::sync::Arc;

use cairn_inference::fit::Arch;
use cairn_inference::{AcceleratorFamily, Inventory};

use cairn_core::internal::orchestrator::inference::{load_inventory, write_inventory, Authoring};
use cairn_core::internal::orchestrator::inference_generate::summary::*;
use cairn_core::internal::orchestrator::inference_generate::{
    insert_generation, MachineFacts, RUNNING,
};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::SearchIndex;

const SHA: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

fn profile(sizes: &str, origin: &str) -> InferenceProfile {
    serde_yaml::from_str(&format!(
            r#"
id: d
model:
  name: org/Model
  weights:
    - {{repo: org/Model-GGUF, revision: abc, path: a.gguf, sha256: {SHA}{sizes}}}
    - {{repo: org/Model-GGUF, revision: abc, path: b.gguf, sha256: {SHA}{sizes}}}
servedName: org/Model
quantization: q8_0
engine: {{kind: container, image: "ghcr.io/ggml-org/llama.cpp@sha256:{SHA}", server: llamaCpp, args: [-m, "{{weights}}", -c, "131072"]}}
requirements:
  machines: 1
  memory: {{kind: discrete, vram: 8589934592, host: 0}}
{origin}
"#
        ))
        .unwrap()
}

fn machine(name: &str, gib: u64) -> MachineFacts {
    MachineFacts {
        name: name.into(),
        family: AcceleratorFamily::Nvidia,
        gpu: "GPU".into(),
        memory: "discrete",
        memory_bytes: gib << 30,
        usable_bytes: Some((gib << 30) * 9 / 10),
        usable_unknown: None,
        wired_limit_bytes: None,
        arch: Arch::X86_64,
        blackwell: false,
        stated: false,
        address: None,
        link_address: None,
    }
}

#[test]
fn a_summary_says_what_each_fact_is_and_names_what_is_unknown() {
    let origin = "origin: {kind: generated, run: cairn://p/x/1/1/profiler, modelRevision: abc, sources: [{url: https://example.com/guide, title: Guide}]}";
    let pool = PoolFacts {
        pool: "sp1+sp2".into(),
        linked: true,
        link_gbps: None,
        machines: vec![machine("sp1", 24), machine("sp2", 24)],
    };
    let summary = derive(
        &profile(", size: 1073741824", origin),
        Some("llama.cpp serves this GGUF on CUDA with room for 128k".into()),
        Ok(&pool),
    );
    assert_eq!(summary.engine.kind, "container");
    assert_eq!(summary.engine.server, "llamaCpp");
    assert!(summary.engine.pinned.contains("@sha256:"));
    assert_eq!(
        summary.weights,
        vec![WeightRepo {
            repo: "org/Model-GGUF".into(),
            revision: "abc".into()
        }]
    );
    assert_eq!(summary.download_bytes, Some(2 << 30));
    assert_eq!(summary.memory.per_machine_bytes, Some(8 << 30));
    assert_eq!(summary.memory.pool_total_bytes, Some(48 << 30));
    assert_eq!(summary.memory.machines.len(), 2);
    assert_eq!(summary.declared_context, Some(131_072));
    assert_eq!(summary.sources.len(), 1);
    assert!(summary.unknown.is_empty(), "{:?}", summary.unknown);
    let text = render(&summary);
    assert!(!text.contains("sha256"));
    assert!(!text.contains(&summary.engine.pinned));
    assert!(!text.contains("@abc"));
    let mut pinned = summary.clone();
    pinned.weights[0].revision = "a".repeat(40);
    assert!(!render(&pinned).contains(&pinned.weights[0].revision));
    for said in [
        "2.0 GiB planned, the pinned weight files' recorded sizes",
        "8.0 GiB discrete on each of 1 machine(s), the profile's estimate",
        "sp1 24.0 GiB (21.6 GiB usable), sp2 24.0 GiB (21.6 GiB usable); 48.0 GiB in all",
        "131072 tokens as the profile's arguments declare it",
        "the agent's reason, in its words: llama.cpp serves this GGUF",
        "Guide (https://example.com/guide)",
    ] {
        assert!(text.contains(said), "{said} in {text}");
    }

    let unknown = derive(&profile("", ""), None, Err("sp9 is not attached"));
    assert_eq!(unknown.download_bytes, None);
    assert_eq!(unknown.memory.pool_total_bytes, None);
    assert!(unknown
        .unknown
        .iter()
        .any(|u| u.starts_with("download size")));
    assert!(unknown
        .unknown
        .iter()
        .any(|u| u.contains("sp9 is not attached")));
    let text = render(&unknown);
    assert!(text.contains("- download: unknown"), "{text}");
    assert!(text.contains("the pool's memory is unknown"), "{text}");
    assert!(!text.contains("reason"), "no reason is invented: {text}");
}

#[test]
fn a_draft_model_is_named_and_counted_in_the_download() {
    let mut profile = profile(", size: 1073741824", "");
    let mut file = profile.model.weights[0].clone();
    file.repo = "org/Draft".into();
    profile.model.draft = Some(cairn_inference::DraftModel {
        weights: vec![file],
        ..Default::default()
    });
    let summary = derive(&profile, None, Err("unread"));
    assert_eq!(summary.download_bytes, Some(3 << 30));
    assert!(render(&summary).contains("- weights: org/Model-GGUF, org/Draft"));
}

#[test]
fn a_rationale_is_one_short_line_or_none() {
    assert_eq!(rationale(None).unwrap(), None);
    assert_eq!(rationale(Some("  ")).unwrap(), None);
    assert_eq!(rationale(Some(" why ")).unwrap().as_deref(), Some("why"));
    assert!(rationale(Some("two\nlines")).is_err());
    assert!(rationale(Some(&"x".repeat(RATIONALE_MAX + 1))).is_err());
}

#[tokio::test]
async fn a_revisions_summary_is_snapshotted_once_and_later_changes_do_not_rewrite_it() {
    let root = tempfile::tempdir().unwrap().keep();
    let state = Arc::new(DbState::new(
        Arc::new(cairn_core_base::storage::migrated_test_db("inference-summary-snapshot").await),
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
    let mut inventory = Inventory::from_yaml("models:\n  - {name: org/Model}\n").unwrap();
    inventory.insert_profile(profile(", size: 1073741824", ""));
    write_inventory(db, &Authoring::Replace(inventory.to_yaml()))
        .await
        .unwrap();
    let generation = GenerationRow {
        id: "g".into(),
        project_id: "p".into(),
        issue_id: None,
        job_id: "job".into(),
        mode: "agent".into(),
        execution_id: None,
        attempts: 1,
        draft_revision: 1,
        draft_digest: None,
        verification_id: None,
        cleanup_pending: false,
        node_uri: String::new(),
        model: "org/Model".into(),
        pool: "nowhere".into(),
        state: RUNNING.into(),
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
    };
    insert_generation(db, &generation).await.unwrap();
    db.write(|conn| {
        Box::pin(
            async move { record_rationale_in(conn, "g", 1, Some("the agent's line"), 1).await },
        )
    })
    .await
    .unwrap();
    assert_eq!(stored(db, &generation).await, None);
    let first = snapshot(&orch, &generation, &load_inventory(db).await.unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.rationale.as_deref(), Some("the agent's line"));
    assert_eq!(first.download_bytes, Some(2 << 30));
    let mut inventory = Inventory::from_yaml("models:\n  - {name: org/Model}\n").unwrap();
    inventory.insert_profile(profile(", size: 5", ""));
    write_inventory(db, &Authoring::Replace(inventory.to_yaml()))
        .await
        .unwrap();
    let again = snapshot(&orch, &generation, &load_inventory(db).await.unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(again, first);
    assert_eq!(stored(db, &generation).await, Some(first));
}
