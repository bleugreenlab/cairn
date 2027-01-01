use cairn_core::internal::orchestrator::inference::*;
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::RowExt;
use cairn_db::turso::params;
use cairn_fleet::models::inventory::*;
use cairn_inference::control::Phase;
use cairn_inference::DeploymentId;
use cairn_inference::InferenceProfileId;
use cairn_inference::Inventory;
use cairn_inference::RecordSource;
use cairn_inference::ValidationError;
use std::collections::BTreeMap;

const MIRRORED: &str = r#"
models:
  - {name: deepseek-ai/DeepSeek-V4-Flash-Vision-Exp}
  - {name: Qwen/Qwen3-Embedding-4B-GGUF (Q8_0)}
profiles:
  - id: dsv4f-tp2
    source: bginf
    model: {name: deepseek-ai/DeepSeek-V4-Flash-Vision-Exp}
    servedName: deepseek-v4-flash-vision-exp
    engine: {kind: command, start: ./start-deepseek.sh, stop: ./stop-deepseek.sh}
    requirements: {machines: 2}
  - id: qwen3-embed-4b
    source: bginf
    model: {name: Qwen/Qwen3-Embedding-4B-GGUF (Q8_0)}
    servedName: qwen3-embedding-4b
    engine: {kind: command, start: podman run bginf-embed, stop: podman rm -f bginf-embed}
    requirements: {machines: 1}
deployments:
  - {id: dsv4f-tp2, source: bginf, profile: dsv4f-tp2, machines: [bginf-sp1, bginf-sp2], head: bginf-sp1, apiPort: 8888, apiPath: /v1, healthPath: /v1/models}
  - {id: qwen3-embed-4b, source: bginf, profile: qwen3-embed-4b, machines: [fedora], head: fedora, apiPort: 8090, apiPath: /v1, healthPath: /health}
machines:
  - {name: bginf-sp1, source: bginf, address: 10.20.20.40}
  - {name: fedora, source: bginf, address: 10.20.20.43}
"#;

fn mirrored() -> Inventory {
    Inventory::from_yaml(MIRRORED).unwrap()
}

fn adopted() -> Inventory {
    let mut inventory = mirrored();
    inventory.adopt(RecordSource::Bginf);
    inventory
}

async fn seeded(name: &str) -> LocalDb {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    save_rows(&db, diff_rows(&Inventory::default(), &mirrored()), 1)
        .await
        .unwrap();
    db
}

async fn sources(db: &LocalDb) -> Vec<String> {
    let mut sources = Vec::new();
    for table in [PROFILES, DEPLOYMENTS, MACHINES] {
        sources.extend(
            db.query_all(
                format!("SELECT id || ' ' || source FROM {table} ORDER BY id"),
                (),
                |row| row.text(0),
            )
            .await
            .unwrap(),
        );
    }
    sources
}

#[tokio::test]
async fn inventory_rows_roll_back_with_their_domain_transaction() {
    let db = cairn_core_base::storage::migrated_test_db("inventory-domain-rollback").await;
    let held = INVENTORY.lock().await;
    let current = load_inventory(&db).await.unwrap();
    let (changes, _) = prepare_inventory_write(
        &db,
        &current,
        &Authoring::Replace(adopted().to_yaml()),
        &held,
    )
    .await
    .unwrap();
    assert!(!changes.is_empty());
    let result: cairn_core_base::storage::DbResult<()> = db
        .write(move |conn| {
            let changes = changes.clone();
            Box::pin(async move {
                save_rows_in(conn, changes, 1, None).await?;
                Err(cairn_core_base::storage::DbError::Row(
                    "domain binding refused".into(),
                ))
            })
        })
        .await;
    assert!(result.is_err());
    assert_eq!(load_inventory(&db).await.unwrap(), current);
}

#[tokio::test]
async fn stored_deployments_sharing_a_port_are_separated_the_later_written_moving() {
    let db = seeded("inference-shared-ports").await;
    adopt(&db, RecordSource::Bginf).await.unwrap();
    for (id, written) in [("zz-first", 10), ("aa-second", 20), ("mm-third", 30)] {
        let body = format!(
            r#"{{"id":"{id}","source":"cairn","profile":"qwen3-embed-4b","machines":["fedora"],"head":"fedora","apiPort":8090,"apiPath":"/v1","healthPath":"/health"}}"#
        );
        db.execute(
            "INSERT INTO inference_deployments (id, source, body_json, created_at, updated_at)
                 VALUES (?1, 'cairn', ?2, ?3, ?3)",
            params![id, body, written],
        )
        .await
        .unwrap();
    }
    let port =
        |inventory: &Inventory, id: &str| inventory.deployments[&DeploymentId::from(id)].api_port;
    let read = load_inventory(&db).await.unwrap();
    assert_eq!(
        ["qwen3-embed-4b", "zz-first", "aa-second", "mm-third"].map(|id| port(&read, id)),
        [8090, 8000, 8001, 8002],
        "the later written moves, never by id, to its engine's default first"
    );
    assert_eq!(read.problems(), vec![]);
    assert_eq!(
        load_inventory(&db).await.unwrap(),
        read,
        "read the same every time"
    );

    let moved = store_separated_ports(&db).await.unwrap();
    assert_eq!(moved.len(), 3, "{moved:?}");
    assert_eq!(load_stored(&db).await.unwrap(), read, "stored as read");
    assert!(store_separated_ports(&db).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_deployment_upserted_without_a_port_is_given_one_and_keeps_it() {
    let db = seeded("inference-upsert-port").await;
    adopt(&db, RecordSource::Bginf).await.unwrap();
    let upsert = |id: &str| {
        Authoring::Patch {
            upsert: Some(format!(
                "deployments:\n  - {{id: {id}, profile: qwen3-embed-4b, machines: [fedora], head: fedora, apiPath: /v1, healthPath: /health}}\n"
            )),
            remove: Removals::default(),
        }
    };
    write_inventory(&db, &upsert("second")).await.unwrap();
    let port =
        |inventory: &Inventory| inventory.deployments[&DeploymentId::from("second")].api_port;
    assert_eq!(port(&load_inventory(&db).await.unwrap()), 8000);
    write_inventory(&db, &upsert("second")).await.unwrap();
    assert_eq!(port(&load_inventory(&db).await.unwrap()), 8000);
    let refused = write_inventory(
            &db,
            &Authoring::Patch {
                upsert: Some("deployments:\n  - {id: third, profile: qwen3-embed-4b, machines: [fedora], head: fedora, apiPort: 8090, apiPath: /v1, healthPath: /health}\n".into()),
                remove: Removals::default(),
            },
        )
        .await
        .unwrap_err();
    assert!(
            refused.contains("deployment third listens on port 8090, as deployment qwen3-embed-4b does, and both run on fedora"),
            "{refused}"
        );
}

#[tokio::test]
async fn a_stored_profile_that_still_names_aliases_loads_without_them() {
    let db = cairn_core_base::storage::migrated_test_db("inference-aliases").await;
    db.execute(
            "INSERT INTO inference_profiles (id, source, body_json, created_at, updated_at)
             VALUES ('r', 'cairn', ?1, 0, 0)",
            params![r#"{"id":"r","source":"cairn","model":{"name":"org/Model"},"servedName":"m","engine":{"kind":"command","start":"./s"},"requirements":{"machines":1},"aliases":["big"]}"#],
        )
        .await
        .unwrap();
    let inventory = load_inventory(&db).await.unwrap();
    assert_eq!(
        inventory.profiles[&InferenceProfileId::from("r")]
            .model
            .name,
        "org/Model"
    );
}

#[tokio::test]
async fn adopting_re_sources_every_mirrored_record_once_keeping_ids() {
    let db = seeded("inference-adopt").await;
    assert_eq!(
        load_inventory(&db).await.unwrap().foreign_records().len(),
        6
    );

    let said = adopt(&db, RecordSource::Bginf).await.unwrap();
    assert!(
        said.starts_with("Adopted 6 bginf records as Cairn's own, keeping their ids:"),
        "{said}"
    );
    assert!(said.contains("- deployment qwen3-embed-4b"), "{said}");
    let stored = load_inventory(&db).await.unwrap();
    assert!(stored.foreign_records().is_empty());
    assert_eq!(stored, adopted(), "every record kept, but Cairn's");
    assert!(
        sources(&db).await.iter().all(|row| row.ends_with(" cairn")),
        "{:?}",
        sources(&db).await
    );

    assert_eq!(
        adopt(&db, RecordSource::Bginf).await.unwrap(),
        "Nothing to adopt: no record is a bginf record."
    );
    assert_eq!(load_inventory(&db).await.unwrap(), adopted());
}

#[tokio::test]
async fn authoring_waits_for_the_adoption() {
    let db = seeded("inference-author-before-adopt").await;
    let refusal = write_inventory(&db, &Authoring::Replace(adopted().to_yaml()))
        .await
        .unwrap_err();
    assert!(
        refusal.contains("6 records are still mirrored from bginf and read-only"),
        "{refusal}"
    );
    assert!(refusal.contains("adopt them first"), "{refusal}");
    assert_eq!(load_inventory(&db).await.unwrap(), mirrored());
}

#[tokio::test]
async fn the_yaml_read_replaces_back_unchanged_and_an_edit_lands() {
    let db = seeded("inference-replace").await;
    adopt(&db, RecordSource::Bginf).await.unwrap();
    let read = load_inventory(&db).await.unwrap().to_yaml();
    assert_eq!(
        write_inventory(&db, &Authoring::Replace(read.clone()))
            .await
            .unwrap(),
        "The inventory is unchanged."
    );

    let edited = read.replace("podman run bginf-embed", "podman run cairn-embed");
    let said = write_inventory(&db, &Authoring::Replace(edited.clone()))
        .await
        .unwrap();
    assert!(
        said.starts_with("Wrote the inventory:\n- updated profile qwen3-embed-4b: engine"),
        "{said}"
    );
    assert_eq!(load_inventory(&db).await.unwrap().to_yaml(), edited);
}

#[tokio::test]
async fn a_refused_replace_names_every_problem_and_writes_nothing() {
    let db = seeded("inference-replace-refused").await;
    adopt(&db, RecordSource::Bginf).await.unwrap();
    let before = load_inventory(&db).await.unwrap();
    let broken = before
        .to_yaml()
        .replace("head: fedora", "head: bginf-sp1")
        .replace("address: 10.20.20.43", "address: ' '")
        .replacen("source: cairn", "source: bginf", 1);
    let refusal = write_inventory(&db, &Authoring::Replace(broken))
        .await
        .unwrap_err();
    assert!(
        refusal.starts_with("Refused; nothing was written:"),
        "{refusal}"
    );
    for problem in [
        "deployment qwen3-embed-4b has head bginf-sp1, which is not one of its machines",
        "machine fedora has an empty address",
        "model Qwen/Qwen3-Embedding-4B-GGUF (Q8_0) (bginf) is not Cairn's",
    ] {
        assert!(refusal.contains(problem), "{problem}: {refusal}");
    }
    let parse = write_inventory(&db, &Authoring::Replace("profiles: {".into()))
        .await
        .unwrap_err();
    assert!(parse.contains("the document does not parse"), "{parse}");
    assert_eq!(load_inventory(&db).await.unwrap(), before);
}

#[tokio::test]
async fn a_patch_adds_replaces_and_removes_records() {
    let db = seeded("inference-patch").await;
    adopt(&db, RecordSource::Bginf).await.unwrap();
    let upsert = r#"
models:
  - {name: nvidia/Qwen3.6-35B-A3B-NVFP4}
profiles:
  - {id: qwen36-fast, model: {name: nvidia/Qwen3.6-35B-A3B-NVFP4}, servedName: qwen3.6-35b, decideWire: systemone, decideMeasuredBy: logprobs, engine: {kind: command, start: ./serve-qwen36.sh}, requirements: {machines: 1}}
deployments:
  - {id: qwen36-fast, profile: qwen36-fast, machines: [bginf-sp1], head: bginf-sp1, apiPort: 8001, apiPath: /v1, healthPath: /v1/models}
machines:
  - {name: bginf-sp2, address: 10.20.20.41}
"#;
    let said = write_inventory(
        &db,
        &Authoring::Patch {
            upsert: Some(upsert.into()),
            remove: Removals::default(),
        },
    )
    .await
    .unwrap();
    for line in [
        "added model nvidia/Qwen3.6-35B-A3B-NVFP4",
        "added profile qwen36-fast",
        "added deployment qwen36-fast",
        "added machine bginf-sp2",
    ] {
        assert!(said.contains(line), "{line}: {said}");
    }
    let stored = load_inventory(&db).await.unwrap();
    assert_eq!(stored.machines[&"bginf-sp2".into()].address, "10.20.20.41");
    let profile = &stored.profiles[&"qwen36-fast".into()];
    assert_eq!(
        profile.decide_wire,
        Some(cairn_inference::profile::DecideWire::SystemOne)
    );
    assert!(stored.to_yaml().contains("decideWire: systemone"));
    assert!(stored.to_yaml().contains("decideMeasuredBy: logprobs"));
    assert_eq!(
        profile.decision_measurement(),
        cairn_core::models::decision::MeasuredBy::Logprobs
    );

    let removal = Removals {
        profiles: vec!["qwen36-fast".into()],
        ..Removals::default()
    };
    let refusal = write_inventory(
        &db,
        &Authoring::Patch {
            upsert: None,
            remove: removal,
        },
    )
    .await
    .unwrap_err();
    assert!(
        refusal.contains("deployment qwen36-fast names unknown profile qwen36-fast"),
        "{refusal}"
    );

    let said = write_inventory(
        &db,
        &Authoring::Patch {
            upsert: Some("machines:\n  - {name: bginf-sp2, address: 10.20.20.42}\n".into()),
            remove: Removals {
                profiles: vec!["qwen36-fast".into()],
                deployments: vec!["qwen36-fast".into(), "nope".into()],
                ..Removals::default()
            },
        },
    )
    .await
    .unwrap_err();
    assert!(
        said.contains("there is no deployment nope to remove"),
        "{said}"
    );
}

#[test]
fn a_running_deployment_is_not_taken_away() {
    let current = adopted();
    let healthy = Phase::Healthy {
        since_ms: 0,
        load_ms: None,
    };
    let phases = BTreeMap::from([
        (DeploymentId::from("qwen3-embed-4b"), healthy),
        (
            DeploymentId::from("dsv4f-tp2"),
            Phase::Stopped { since_ms: 0 },
        ),
    ]);

    let mut without = current.clone();
    without
        .deployments
        .remove(&DeploymentId::from("qwen3-embed-4b"));
    without.deployments.remove(&DeploymentId::from("dsv4f-tp2"));
    assert_eq!(
            running_refusals(&current, &without, &phases),
            vec![
                "deployment qwen3-embed-4b is healthy on fedora; stop it first (cairn://inference/deployments/qwen3-embed-4b), or its machines would be released with the model still on them",
            ],
            "a stopped deployment goes freely"
        );

    let mut moved = current.clone();
    let embed = moved
        .deployments
        .get_mut(&DeploymentId::from("qwen3-embed-4b"))
        .unwrap();
    embed.machines = vec!["bginf-sp2".into()];
    embed.head = "bginf-sp2".into();
    assert_eq!(
            running_refusals(&current, &moved, &phases),
            vec!["deployment qwen3-embed-4b is healthy; stop it (cairn://inference/deployments/qwen3-embed-4b) before moving it to other machines"]
        );

    let mut restarted = current.clone();
    restarted
        .profiles
        .get_mut(&InferenceProfileId::from("qwen3-embed-4b"))
        .unwrap()
        .notes = Some("a new start command takes effect at the next start".into());
    assert!(running_refusals(&current, &restarted, &phases).is_empty());
}

fn refusals(result: Result<String, WriteError>) -> Vec<Refusal> {
    match result {
        Err(WriteError::Refused(refusals)) => refusals,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[tokio::test]
async fn a_profile_saves_from_its_yaml_and_a_new_id_duplicates_or_renames_it() {
    let db = seeded("inference-save-profile").await;
    adopt(&db, RecordSource::Bginf).await.unwrap();
    let yaml = profile_yaml(&db, "qwen3-embed-4b").await.unwrap();

    let edited = yaml.replace("podman run bginf-embed", "podman run cairn-embed");
    let said = save_profile(&db, Some("qwen3-embed-4b"), &edited)
        .await
        .unwrap();
    assert!(
        said.contains("updated profile qwen3-embed-4b: engine"),
        "{said}"
    );
    assert_eq!(profile_yaml(&db, "qwen3-embed-4b").await.unwrap(), edited);

    assert_eq!(
        refusals(save_profile(&db, None, &edited).await),
        vec![Refusal::Taken("qwen3-embed-4b".into())]
    );
    let copy = edited.replace("id: qwen3-embed-4b", "id: embed-copy");
    let said = save_profile(&db, None, &copy).await.unwrap();
    assert!(said.contains("added profile embed-copy"), "{said}");

    let renamed = copy.replace("id: embed-copy", "id: embed-renamed");
    let said = save_profile(&db, Some("embed-copy"), &renamed)
        .await
        .unwrap();
    assert!(said.contains("added profile embed-renamed"), "{said}");
    assert!(said.contains("removed profile embed-copy"), "{said}");
    let profiles: Vec<String> = load_inventory(&db)
        .await
        .unwrap()
        .profiles
        .into_keys()
        .map(|id| id.to_string())
        .collect();
    assert_eq!(profiles, ["dsv4f-tp2", "embed-renamed", "qwen3-embed-4b"]);

    let refused = refusals(
        save_profile(
            &db,
            Some("qwen3-embed-4b"),
            &edited.replace("id: qwen3-embed-4b", "id: embed-elsewhere"),
        )
        .await,
    );
    assert_eq!(
        refused,
        vec![Refusal::Invalid(ValidationError::UnknownProfile {
            deployment: "qwen3-embed-4b".into(),
            profile: "qwen3-embed-4b".into(),
        })]
    );
}

#[tokio::test]
async fn a_refused_profile_names_each_problem_and_writes_nothing() {
    let db = seeded("inference-save-profile-refused").await;
    adopt(&db, RecordSource::Bginf).await.unwrap();
    let before = load_inventory(&db).await.unwrap();
    assert!(matches!(
        refusals(save_profile(&db, Some("dsv4f-tp2"), "id: [").await).as_slice(),
        [Refusal::Unparsed(_)]
    ));
    let container = r#"
id: dsv4-container
model:
  name: deepseek-ai/DeepSeek-V4-Flash-Vision-Exp
  weights:
  - {repo: deepseek-ai/DeepSeek-V4-Flash-Vision-Exp, revision: main, path: model.safetensors, sha256: ''}
servedName: dsv4
engine: {kind: container, image: 'vllm/vllm-openai:latest', server: vllm}
requirements: {machines: 1}
"#;
    assert_eq!(
        refusals(save_profile(&db, None, container).await),
        vec![
            Refusal::Invalid(ValidationError::BadWeightFile {
                profile: "dsv4-container".into(),
                index: 0,
                problem: "sha256 is not 64 lowercase hex digits",
            }),
            Refusal::Invalid(ValidationError::BadImageDigest {
                profile: "dsv4-container".into(),
                image: "vllm/vllm-openai:latest".into(),
            }),
        ]
    );
    assert_eq!(load_inventory(&db).await.unwrap(), before);
}

async fn set_phase(db: &LocalDb, deployment: &str, phase: &Phase) {
    db.execute(
        "INSERT INTO inference_deployment_state (deployment_id, phase_json, updated_at)
             VALUES (?1, ?2, 0)
             ON CONFLICT(deployment_id) DO UPDATE SET phase_json = excluded.phase_json",
        params![deployment, serde_json::to_string(phase).unwrap()],
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_profile_is_deleted_with_its_deployments_but_not_while_one_runs() {
    let db = seeded("inference-delete-profile").await;
    adopt(&db, RecordSource::Bginf).await.unwrap();
    set_phase(
        &db,
        "qwen3-embed-4b",
        &Phase::Healthy {
            since_ms: 0,
            load_ms: None,
        },
    )
    .await;
    let refused = refusals(delete_profile(&db, "qwen3-embed-4b").await);
    assert_eq!(refused.len(), 1);
    assert!(
        refused[0]
            .to_string()
            .starts_with("deployment qwen3-embed-4b is healthy on fedora; stop it first"),
        "{refused:?}"
    );
    assert_eq!(load_inventory(&db).await.unwrap(), adopted());

    set_phase(&db, "qwen3-embed-4b", &Phase::Stopped { since_ms: 1 }).await;
    let said = delete_profile(&db, "qwen3-embed-4b").await.unwrap();
    assert!(said.contains("removed profile qwen3-embed-4b"), "{said}");
    assert!(said.contains("removed deployment qwen3-embed-4b"), "{said}");
    let stored = load_inventory(&db).await.unwrap();
    assert!(!stored
        .profiles
        .contains_key(&InferenceProfileId::from("qwen3-embed-4b")));
    assert!(!stored
        .deployments
        .contains_key(&DeploymentId::from("qwen3-embed-4b")));

    assert_eq!(
        refusals(delete_profile(&db, "qwen3-embed-4b").await),
        vec![Refusal::Said(
            "there is no profile qwen3-embed-4b to remove".into()
        )]
    );
}
