use super::*;
use cairn_common::authorization::SlotConsumer;
use cairn_common::secret_slot::{
    HttpOrigin, SecretSlotBinding, SlotConsumerSpec, SlotScope, SlotSource, VALUE_SHAPED_REFUSAL,
};
use cairn_core::operator_requests::{secret_slot, settings_change};
use std::collections::BTreeMap;
use zeroize::Zeroizing;

const ACCESS: &str = "AKIAQX7EXAMPLEKEY93";
const SECRET: &str = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYzq81Sv";
const AUDIENCE: &str = "http://s3.bglab.lan:9000";

async fn installed() -> Orchestrator {
    cairn_core::config::secrets::mock_keychain::install();
    cairn_core::security::secret_store::open_for_test();
    let orch = fixture().await;
    orch.operator_requests
        .register(Arc::new(secret_slot::SecretSlotConsumer))
        .unwrap();
    orch
}

fn payload(name: &str, rotate: bool) -> serde_json::Value {
    json!({
        "kind": "secret_slot",
        "rationale": "Storage backend needs the bglab S3 keys",
        "wait": false,
        "slot": {
            "name": name, "label": "bglab S3",
            "fields": [
                {"name": "accessKeyId", "label": "Access key ID"},
                {"name": "secretAccessKey", "label": "Secret access key"}
            ],
            "consumer": {"kind": "storage_backend"},
            "audience": AUDIENCE
        },
        "rotate": rotate
    })
}

async fn file_slot(orch: &Orchestrator, name: &str, rotate: bool) -> FiledOperatorRequest {
    let parsed = wait::split_filing(&payload(name, rotate)).unwrap();
    file(orch, &callback("run"), parsed.input).await.unwrap()
}

#[tokio::test]
async fn a_slot_filing_reply_names_the_slot_and_carries_no_value_field() {
    let orch = installed().await;
    let filed = file_slot(&orch, "bglab-reply", false).await;
    let (text, data) = wait::filed_reply(&filed, &[]);
    assert!(
        text.contains("(secret_slot, open): waiting for the operator to fill slot `bglab-reply`; only the slot's presence comes back, never a value."),
        "{text}"
    );
    let keys: Vec<&str> = data
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(keys.len(), 5, "{data}");
    for key in ["uri", "kind", "state", "created", "joined"] {
        assert!(keys.contains(&key), "{data}");
    }
    let serialized = json!({"summary": text, "data": data}).to_string();
    for absent in [
        "accessKeyId",
        "secretAccessKey",
        "value\"",
        "values",
        "fields",
    ] {
        assert!(!serialized.contains(absent), "{absent}: {serialized}");
    }
}

fn binding() -> SecretSlotBinding {
    SecretSlotBinding {
        scope: SlotScope::Workspace,
        consumer: SlotConsumerSpec::StorageBackend,
        audience: Some(AUDIENCE.into()),
    }
}

async fn supply(
    orch: &Orchestrator,
    request: &OperatorRequest,
    secret: &str,
) -> Result<OperatorRequest, String> {
    supply_bound(orch, request, secret, binding()).await
}

async fn supply_bound(
    orch: &Orchestrator,
    request: &OperatorRequest,
    secret: &str,
    binding: SecretSlotBinding,
) -> Result<OperatorRequest, String> {
    let request = get(orch, &request.id).await.unwrap().unwrap();
    let (principal, appearance) = device_owner(chrono::Utc::now().timestamp_millis());
    accepted(
        secret_slot::supply(
            orch,
            secret_slot::Supply {
                id: request.id.clone(),
                revision: request.revision,
                facts_version: request.facts.as_ref().unwrap().version,
                binding,
                source: SlotSource::Typed,
                source_path: None,
                security_key: None,
                values: BTreeMap::from([
                    (
                        "accessKeyId".to_string(),
                        Zeroizing::new(ACCESS.to_string()),
                    ),
                    (
                        "secretAccessKey".to_string(),
                        Zeroizing::new(secret.to_string()),
                    ),
                ]),
            },
            &principal,
            &appearance,
        )
        .await,
    )
}

#[tokio::test]
async fn eligible_backend_slots_name_only_label_reference_and_project() {
    use cairn_core::object_storage::{eligible_backend_slots, EligibleSlots};
    let orch = installed().await;
    let name = "s3.eligible";
    let filed = file_slot(&orch, name, false).await;
    supply(&orch, &filed.request, SECRET).await.unwrap();
    let listed = |origin: Option<&'static str>| {
        let db = orch.db.local.clone();
        async move {
            match eligible_backend_slots(&db, origin).await.unwrap() {
                EligibleSlots::Ready(slots) => slots,
                EligibleSlots::Unavailable(reason) => panic!("{reason}"),
            }
        }
    };
    let all = listed(None).await;
    let slot = all
        .iter()
        .find(|slot| slot.credential_ref == name)
        .expect("the supplied slot is listed");
    assert_eq!(slot.label, "bglab S3");
    assert_eq!(slot.project, None);
    let json = serde_json::to_value(slot).unwrap();
    let mut keys: Vec<_> = json.as_object().unwrap().keys().cloned().collect();
    keys.sort();
    assert_eq!(keys, ["credentialRef", "label", "project"]);
    assert!(!json.to_string().contains(SECRET) && !json.to_string().contains(ACCESS));
    assert!(listed(Some(AUDIENCE))
        .await
        .iter()
        .any(|slot| slot.credential_ref == name));
    assert!(!listed(Some("http://other.lan:9000"))
        .await
        .iter()
        .any(|slot| slot.credential_ref == name));
    assert!(
        eligible_backend_slots(&orch.db.local, Some("not an origin"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_candidate_check_never_sends_a_slot_to_an_origin_it_is_not_granted_for() {
    let orch = installed().await;
    let name = "s3.candidate";
    let filed = file_slot(&orch, name, false).await;
    supply(&orch, &filed.request, SECRET).await.unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let settings: cairn_core::config::storage::StorageSettings =
        serde_json::from_value(serde_json::json!({"backend": {
            "kind": "s3", "endpoint": format!("http://127.0.0.1:{port}"), "region": "r",
            "bucket": "cairn", "pathStyle": true, "credentials": {"slot": name},
        }}))
        .unwrap();
    let checked = cairn_core::object_storage::check(
        orch.db.local.clone(),
        &settings,
        cairn_core::object_storage::StorageCause::orchestrator("candidate-test"),
    )
    .await;
    let error = checked.expect_err("a slot granted for another origin is refused");
    assert!(
        !error.contains(SECRET) && !error.contains(ACCESS),
        "{error}"
    );
    assert!(
        matches!(listener.accept(), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
        "nothing connected to the unbound origin"
    );
}

#[test]
fn a_value_shaped_filing_is_refused_in_one_sentence() {
    let mut filing = payload("s3.refused", false);
    filing["slot"]["fields"][0]["value"] = json!(ACCESS);
    assert_eq!(
        wait::split_filing(&filing).unwrap_err(),
        VALUE_SHAPED_REFUSAL
    );
}

#[tokio::test]
async fn no_generic_path_answers_for_a_slot_even_with_its_live_grant() {
    use cairn_common::authorization::{
        AuthorityAction, AuthorityAudience, AuthorityContext, AuthorityDecision,
        AuthorityLifetimeKind, AuthorityMutation, AuthorityPlace, AuthorityPrincipal,
        AuthorityReason, AuthorityRequest, AuthorityScope, SlotUse,
    };
    let orch = installed().await;
    let name = "s3.generic";
    let filed = file_slot(&orch, name, false).await;
    supply(&orch, &filed.request, SECRET).await.unwrap();
    let row = cairn_db::storage::secret_slots::get_slot(
        &orch.db.local,
        cairn_core::authorization::WORKSPACE_ID,
        &SlotScope::Workspace,
        name,
    )
    .await
    .unwrap()
    .unwrap();
    let scope = AuthorityScope::new(
        AuthorityPlace::SecretSlot {
            workspace_id: cairn_core::authorization::WORKSPACE_ID.into(),
            slot_ref: row.slot_ref.clone(),
            scope: "ws".into(),
            name: name.into(),
        },
        AuthorityAction::Run,
    );
    let bare = AuthorityRequest::new(scope.clone(), AuthorityMutation::Update, "use".into());
    let witnessed = bare.clone().with_slot_use(SlotUse {
        consumer: SlotConsumer::StorageBackend,
        audience: Some(HttpOrigin::parse(AUDIENCE).unwrap()),
        generation: 1,
    });
    let workspace = AuthorityAudience::workspace(cairn_core::authorization::WORKSPACE_ID);
    let actors = [
        cairn_core::authorization::AuthorityActor {
            principal: AuthorityPrincipal {
                run_id: Some("run".into()),
                ..Default::default()
            },
            audience: workspace.clone(),
            context: AuthorityContext {
                audience: Some(workspace.clone()),
                run_id: Some("run".into()),
                ..Default::default()
            },
            db: orch.db.local.clone(),
        },
        cairn_core::authorization::AuthorityActor {
            principal: AuthorityPrincipal {
                actor: Some(device_owner(0).0),
                ..Default::default()
            },
            audience: workspace.clone(),
            context: AuthorityContext {
                audience: Some(workspace.clone()),
                actor: Some(device_owner(0).0),
                ..Default::default()
            },
            db: orch.db.local.clone(),
        },
    ];
    let forbidden = AuthorityDecision::Forbidden(AuthorityReason::SecretSlotUse);
    for actor in &actors {
        for request in [&bare, &witnessed] {
            assert_eq!(
                cairn_core::authorization::gate(actor, request)
                    .await
                    .unwrap(),
                forbidden
            );
            assert_eq!(
                cairn_core::authorization::authorize(actor, request)
                    .await
                    .unwrap(),
                forbidden
            );
        }
        assert_eq!(
            cairn_core::authorization::client_grant(
                actor,
                &scope,
                AuthorityReason::ServedApiRemoteUse
            )
            .await
            .unwrap(),
            forbidden
        );
    }
    assert!(cairn_core::authorization::issue_grant(
        &orch.db.local,
        cairn_core::authorization::GrantIssue {
            request: witnessed.clone(),
            principal: AuthorityPrincipal::default(),
            audience: workspace.clone(),
            lifetime: AuthorityLifetimeKind::Standing,
            request_id: None,
            turn_id: None,
            session_id: None,
            expires_at: None,
            provenance: Default::default(),
            constraints: Default::default(),
        },
    )
    .await
    .is_err());
    assert!(cairn_core::authorization::slot_use(
        &orch.db.local,
        &witnessed,
        Default::default(),
        None
    )
    .await
    .unwrap()
    .is_allowed());
}

#[tokio::test]
async fn a_slot_grant_cannot_be_minted_through_the_generic_path() {
    let orch = installed().await;
    let grant = cairn_common::authorization::AuthorityGrant {
        id: "forged".into(),
        scope: cairn_common::authorization::AuthorityScope::new(
            cairn_common::authorization::AuthorityPlace::SecretSlot {
                workspace_id: "default".into(),
                slot_ref: format!("secret-store/sl_{}", "0a".repeat(16)),
                scope: "ws".into(),
                name: "s3.forged".into(),
            },
            cairn_common::authorization::AuthorityAction::Run,
        ),
        principal: Default::default(),
        audience: cairn_common::authorization::AuthorityAudience::workspace("default"),
        lifetime: cairn_common::authorization::AuthorityLifetime::Standing,
        constraints: Default::default(),
        provenance: Default::default(),
        created_at: 1,
        expires_at: None,
        consumed_at: None,
        revoked_at: None,
        lapsed_at: None,
    };
    assert!(
        cairn_db::storage::authority::insert_grant(&orch.db.local, &grant)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_destination_draft_refuses_a_slot_bound_to_another_origin() {
    let orch = installed().await;
    let name = "s3.bound";
    let slot = file_slot(&orch, name, false).await;
    supply(&orch, &slot.request, SECRET).await.unwrap();
    let saved = cairn_config::storage::load_saved_storage(&orch.config_dir);
    let mut destination =
        cairn_config::storage::backup_wire_value(&cairn_config::storage::BackupSettings::default());
    destination["id"] = json!("offsite");
    destination["label"] = json!("Offsite");
    destination["target"] = json!({
        "kind": "s3", "endpoint": "http://other.lan:9000", "bucket": "cairn",
        "region": "us-east-1", "pathStyle": true, "credentials": { "slot": name }
    });
    let refused = settings_change::propose(
        &orch,
        &callback("run"),
        cairn_uri::SettingsSection::Storage,
        &json!({
            "value": { "destination": destination },
            "fromDigest": saved.digest(),
            "wait": false
        }),
        false,
    )
    .await
    .unwrap_err();
    assert!(
        refused.contains("cannot use secret slot s3.bound"),
        "{refused}"
    );
    assert_eq!(
        cairn_config::storage::load_saved_storage(&orch.config_dir).digest(),
        saved.digest()
    );
}
