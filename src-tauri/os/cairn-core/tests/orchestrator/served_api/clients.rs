use std::fs;
use std::sync::Arc;

use cairn_common::authorization::AuthorityProvenance;
use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
    PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
};
use cairn_core::authorization::{self, WORKSPACE_ID};
use cairn_core::internal::orchestrator::served_api::clients::testing::grant_standing;
use cairn_core::internal::orchestrator::served_api::clients::*;
use cairn_db::storage::served_api::ServedApiClient;

#[test]
fn the_hash_is_bgllms_and_ignores_surrounding_space() {
    assert_eq!(
        key_hash("abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(key_hash(" abc \n"), key_hash("abc"));
}

#[test]
fn an_imported_hash_is_64_hex_and_lowercased() {
    assert_eq!(imported_hash(&"AB".repeat(32)).unwrap(), "ab".repeat(32));
    assert!(imported_hash("abc").is_err());
    assert!(imported_hash(&"zz".repeat(32)).is_err());
}

#[tokio::test]
async fn a_minted_or_imported_key_authenticates_until_revoked() {
    let db = cairn_core_base::storage::migrated_test_db("served-api-auth.db").await;
    let (dig, key) = mint(&db, "dig").await.unwrap();
    assert_eq!(dig.key_hint.as_deref(), Some(&key[key.len() - 4..]));
    let imported = import(
        &db,
        "bgllm",
        vec![ImportedKey {
            name: "sitrep".into(),
            key_hash: key_hash("sk-sitrep-old").to_uppercase(),
        }],
    )
    .await
    .unwrap();
    assert_eq!(imported[0].key_hint, None);

    let found = authenticate(&db, &format!("  {key}\n"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.id, dig.id);
    let found = authenticate(&db, "sk-sitrep-old").await.unwrap().unwrap();
    assert_eq!(found.name, "sitrep");
    assert!(authenticate(&db, "nope").await.unwrap().is_none());
    assert!(authenticate(&db, "").await.unwrap().is_none());

    assert!(import(
        &db,
        "bgllm",
        vec![ImportedKey {
            name: "other".into(),
            key_hash: key_hash("sk-sitrep-old"),
        }],
    )
    .await
    .is_err());

    assert!(revoke(&db, &dig, "operator").await.unwrap());
    assert!(authenticate(&db, &key).await.unwrap().is_none());
}

#[tokio::test]
async fn remote_use_is_a_standing_grant_bound_to_the_client() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("served-api-grant.db").await);
    let (dig, _) = mint(&db, "dig").await.unwrap();
    let (sitrep, _) = mint(&db, "sitrep").await.unwrap();
    let scope = remote_scope("openrouter", "acc_or");
    let decision = authorization::served_api_use(&actor(db.clone(), &dig), &scope)
        .await
        .unwrap();
    assert!(!decision.is_allowed());

    let grant = grant_remote(
        &db,
        &dig,
        "openrouter",
        "acc_or",
        AuthorityProvenance {
            issuer: "served_api_client".into(),
            decision_actor: None,
            appearance_snapshot: None,
            approver: None,
            request_uri: None,
            node_uri: None,
            rationale: None,
            delegated_from: Vec::new(),
        },
    )
    .await
    .unwrap();
    let decision = authorization::served_api_use(&actor(db.clone(), &dig), &scope)
        .await
        .unwrap();
    assert_eq!(
        decision,
        cairn_common::authorization::AuthorityDecision::AllowedByGrant {
            grant_id: grant.id.clone(),
            reason: cairn_common::authorization::AuthorityReason::ServedApiRemoteUse,
        }
    );
    assert!(
        !authorization::served_api_use(&actor(db.clone(), &sitrep), &scope)
            .await
            .unwrap()
            .is_allowed()
    );
    revoke(&db, &dig, "operator").await.unwrap();
    assert!(remote_grants(&db, &dig).await.unwrap().is_empty());
}

fn provenance() -> AuthorityProvenance {
    AuthorityProvenance {
        issuer: "served_api_client".into(),
        decision_actor: None,
        appearance_snapshot: None,
        approver: None,
        request_uri: None,
        node_uri: None,
        rationale: None,
        delegated_from: Vec::new(),
    }
}

#[tokio::test]
async fn oldest_standing_grant_survives_spent_workspace_history() {
    use cairn_core::internal::callback::api_client;
    use cairn_core::internal::orchestrator::attention_delivery::testing::test_orchestrator;

    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("served-api-oldest-grant.db").await);
    let (client, _) = mint(&db, "dig").await.unwrap();
    let scope = messages_scope();
    let old = grant_standing(&db, &client, scope.clone(), "original".into(), provenance())
        .await
        .unwrap();

    db.execute_script(
        "UPDATE authority_grants SET created_at=1;
             WITH RECURSIVE n(x) AS (SELECT 2 UNION ALL SELECT x+1 FROM n WHERE x<501)
             INSERT INTO authority_grants
                (id, scope_key, place_kind, action, scope_json, constraints_json,
                 principal_json, audience_json, workspace_id, lifetime_kind,
                 provenance_json, created_at, revoked_at)
             SELECT 'spent-'||x, scope_key, place_kind, action, scope_json, constraints_json,
                    principal_json, audience_json, workspace_id, lifetime_kind,
                    provenance_json, x, x
             FROM authority_grants CROSS JOIN n WHERE created_at=1;",
    )
    .await
    .unwrap();

    let listed = standing_grants(&db, &client).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, old.id);

    let orch = test_orchestrator(db.clone());
    let origin = api_client::origin(&client).unwrap();
    assert!(api_client::holds(&orch, &origin, &scope).await);

    let existing = grant_standing(&db, &client, scope.clone(), "repeat".into(), provenance())
        .await
        .unwrap();
    assert_eq!(existing.id, old.id);
    let stored =
        cairn_db::storage::authority::candidate_grants(&db, WORKSPACE_ID, &scope.shorthand())
            .await
            .unwrap();
    assert_eq!(stored.len(), 501);
}

#[tokio::test]
async fn the_operator_revokes_a_client_and_its_grants_once() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("served-api-op-revoke.db").await);
    let (dig, key) = mint(&db, "dig").await.unwrap();
    let grant = grant_remote(&db, &dig, "openrouter", "acc_or", provenance())
        .await
        .unwrap();

    let listed = summaries(&db).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].remote, vec![grant.scope.shorthand()]);
    assert_eq!(listed[0].revoked_at, None);

    let after = revoke_as_operator(&db, &dig.id, "the desktop operator")
        .await
        .unwrap();
    assert!(after.revoked_at.is_some());
    assert_eq!(after.revoked_by.as_deref(), Some("the desktop operator"));
    assert!(after.remote.is_empty(), "its grants went with it");
    assert!(authenticate(&db, &key).await.unwrap().is_none());
    let grant = authorization::get_grant(&db, &grant.id)
        .await
        .unwrap()
        .unwrap();
    assert!(grant.revoked_at.is_some());

    assert_eq!(
        revoke_as_operator(&db, &dig.id, "the desktop operator").await,
        Err(ClientRevokeRefusal::AlreadyRevoked)
    );
    assert_eq!(
        revoke_as_operator(&db, "cli_nobody", "the desktop operator").await,
        Err(ClientRevokeRefusal::NotFound)
    );
}

#[tokio::test]
async fn correspondence_is_two_standing_grants_revoked_with_the_client() {
    use cairn_common::authorization::AuthorityReason;
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("served-api-correspond.db").await);
    let (dig, _) = mint(&db, "dig").await.unwrap();
    let (sitrep, _) = mint(&db, "sitrep").await.unwrap();
    let reason = AuthorityReason::ApiClientCorrespondence;
    assert!(
        !authorization::client_grant(&actor(db.clone(), &dig), &messages_scope(), reason)
            .await
            .unwrap()
            .is_allowed()
    );
    grant_correspondence(&db, &dig, provenance()).await.unwrap();
    let grants = grant_correspondence(&db, &dig, provenance()).await.unwrap();
    assert_eq!(correspondence_grants(&db, &dig).await.unwrap().len(), 2);
    let shorthands: Vec<String> = grants.iter().map(|g| g.scope.shorthand()).collect();
    assert_eq!(
        shorthands,
        ["workspace/default:read", "workspace/default/messages:write"]
    );
    for scope in [read_scope(), messages_scope()] {
        assert!(
            authorization::client_grant(&actor(db.clone(), &dig), &scope, reason)
                .await
                .unwrap()
                .is_allowed()
        );
        assert!(
            !authorization::client_grant(&actor(db.clone(), &sitrep), &scope, reason)
                .await
                .unwrap()
                .is_allowed()
        );
    }
    let listed = summaries(&db).await.unwrap();
    let summary = listed.iter().find(|s| s.id == dig.id).unwrap();
    assert!(summary.correspond);
    assert!(
        summary.remote.is_empty(),
        "correspondence is not remote use"
    );

    revoke(&db, &dig, "operator").await.unwrap();
    assert!(correspondence_grants(&db, &dig).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_revoked_client_takes_no_new_grant_and_is_revoked_once() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("served-api-lost-race.db").await);
    let (dig, _) = mint(&db, "dig").await.unwrap();
    let stale = dig.clone();
    assert!(revoke(&db, &dig, "winner").await.unwrap());
    assert!(
        grant_remote(&db, &stale, "openrouter", "acc_or", provenance())
            .await
            .is_err()
    );
    assert!(grant_correspondence(&db, &stale, provenance())
        .await
        .is_err());
    assert!(standing_grants(&db, &dig).await.unwrap().is_empty());
    assert!(!revoke(&db, &stale, "loser").await.unwrap());
    let dig = find(&db, &dig.id).await.unwrap().unwrap();
    assert_eq!(dig.revoked_by.as_deref(), Some("winner"));
}

#[test]
fn a_grant_racing_a_revoke_never_outlives_the_client() {
    let runtime = cairn_core_base::storage::race_runtime();
    let db = runtime.block_on(cairn_core_base::storage::migrated_test_db(
        "served-api-grant-race.db",
    ));
    for round in 0..20 {
        let (client, _) = runtime
            .block_on(mint(&db, &format!("dig-{round}")))
            .unwrap();
        let (rt, db, client) = (&runtime, &db, &client);
        let revoked = cairn_core_base::storage::race_on_threads([true, false].map(|revokes| {
            move || {
                if revokes {
                    rt.block_on(revoke(db, client, "operator")).unwrap()
                } else {
                    let _ = rt.block_on(grant_remote(
                        db,
                        client,
                        "openrouter",
                        "acc_or",
                        provenance(),
                    ));
                    false
                }
            }
        }));
        assert_eq!(revoked, [true, false], "round {round}");
        assert!(
            rt.block_on(standing_grants(db, client)).unwrap().is_empty(),
            "round {round}"
        );
    }
}

#[tokio::test]
async fn a_minted_key_reaches_the_operator_through_an_owner_only_file() {
    let db = cairn_core_base::storage::migrated_test_db("served-api-keyfile.db").await;
    let config = tempfile::tempdir().unwrap();
    let (client, key) = mint(&db, "open-webui").await.unwrap();
    let path = write_key_file(config.path(), &client, &key).unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap().trim(), key);
    assert!(path.ends_with(format!("served-api/keys/{}.key", client.id)));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    assert!(write_key_file(config.path(), &client, "other").is_err());
}

fn enrollment_provenance() -> AuthorityProvenance {
    let machine = PrincipalRef::Machine {
        device_id: "fixture-machine".into(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::SourceCredential,
        VerificationStatus::Verified,
        Some("cairn".into()),
        Some("fixture-machine".into()),
        None,
        Some(CredentialRef::new("installation-operator").unwrap()),
        VerificationStrength::new("installation-secret").unwrap(),
        1,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::LocalInvoke,
        Address::Invoke {
            origin: Some("cairn-cli".into()),
        },
        verification,
        1,
        None,
    )
    .unwrap();
    AuthorityProvenance {
        decision_actor: Some(machine.clone()),
        appearance_snapshot: Some(
            AppearanceSnapshot::new(machine, evidence, Vec::new(), None).unwrap(),
        ),
        ..provenance()
    }
}

#[tokio::test]
async fn local_enrollment_reuses_renames_and_rotates_one_correspondent() {
    let db = cairn_core_base::storage::migrated_test_db("local-enrollment.db").await;
    let home = tempfile::tempdir().unwrap();
    let proof = enrollment_provenance();
    assert!(
        enroll_local(&db, home.path(), "claude", "bad", None, provenance())
            .await
            .is_err()
    );
    let first = enroll_local(
        &db,
        home.path(),
        "claude",
        "claude-code@fixture",
        None,
        proof.clone(),
    )
    .await
    .unwrap();
    let first_key = fs::read_to_string(&first.key_file).unwrap();
    assert_eq!(first.client.enroller, proof.decision_actor);
    assert_eq!(
        first.client.enrollment_appearance,
        proof.appearance_snapshot
    );
    assert!(first.key_file.starts_with(home.path().join("clients")));
    assert!(first.client.correspond);
    assert_eq!(first.client.grants.len(), 2);
    assert!(first.client.remote.is_empty());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        assert_eq!(
            fs::metadata(&first.key_file).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let original = authenticate(&db, &first_key).await.unwrap().unwrap();
    let mut grants = standing_grants(&db, &original).await.unwrap();
    grants.sort_by(|a, b| a.id.cmp(&b.id));
    assert!(grants.iter().any(|grant| grant.scope == read_scope()));
    assert!(grants.iter().any(|grant| grant.scope == messages_scope()));

    let repeat = enroll_local(
        &db,
        home.path(),
        "claude",
        "claude-code@fixture",
        Some("renamed"),
        proof.clone(),
    )
    .await
    .unwrap();
    assert_eq!(repeat.client.id, first.client.id);
    assert_eq!(repeat.client.name, "renamed");
    assert_eq!(repeat.key_file, first.key_file);
    assert_eq!(fs::read_to_string(&repeat.key_file).unwrap(), first_key);
    assert_eq!(repeat.client.created_at, first.client.created_at);
    assert_eq!(list(&db).await.unwrap().len(), 1);
    let plain_retry = enroll_local(
        &db,
        home.path(),
        "claude",
        "claude-code@fixture",
        None,
        proof.clone(),
    )
    .await
    .unwrap();
    assert_eq!(plain_retry.client.name, "renamed");
    assert_eq!(plain_retry.key_file, first.key_file);
    assert!(
        cairn_db::storage::authority::list_events(&db, WORKSPACE_ID, 100)
            .await
            .unwrap()
            .iter()
            .all(|event| !event.summary.starts_with("Rotated key"))
    );

    fs::remove_file(&first.key_file).unwrap();
    let recovered = enroll_local(
        &db,
        home.path(),
        "claude",
        "claude-code@fixture",
        Some("renamed"),
        proof.clone(),
    )
    .await
    .unwrap();
    assert_eq!(recovered.client.id, first.client.id);
    assert_eq!(recovered.key_file, first.key_file);
    assert!(authenticate(&db, &first_key).await.unwrap().is_none());
    let recovered_key = fs::read_to_string(&recovered.key_file).unwrap();
    let recovered_client = authenticate(&db, &recovered_key).await.unwrap().unwrap();
    assert_eq!(recovered_client.id, original.id);
    let mut recovered_grants = standing_grants(&db, &recovered_client).await.unwrap();
    recovered_grants.sort_by(|a, b| a.id.cmp(&b.id));
    assert_eq!(recovered_grants, grants);
    let events = cairn_db::storage::authority::list_events(&db, WORKSPACE_ID, 100)
        .await
        .unwrap();
    let rotations: Vec<_> = events
        .iter()
        .filter(|event| event.summary.starts_with("Rotated key"))
        .collect();
    assert_eq!(rotations.len(), 1);
    assert!(rotations[0].summary.contains(&original.id));
    assert_eq!(rotations[0].decision_actor, proof.decision_actor);
    assert_eq!(rotations[0].appearance_snapshot, proof.appearance_snapshot);

    let revoked = revoke_as_operator(&db, &original.id, "Settings")
        .await
        .unwrap();
    assert_eq!(revoked.enroller, proof.decision_actor);
    assert!(authenticate(&db, &recovered_key).await.unwrap().is_none());
    let again = enroll_local(
        &db,
        home.path(),
        "claude",
        "claude-code@fixture",
        Some("renamed"),
        proof.clone(),
    )
    .await
    .unwrap();
    assert_ne!(again.client.id, original.id);
    unenroll_local(&db, home.path(), "claude", proof)
        .await
        .unwrap();
    assert!(!recovered.key_file.exists());
    assert!(!again.key_file.exists());
}

#[tokio::test]
async fn local_uninstall_revokes_before_cleanup_and_retries_only_owned_files() {
    let db = cairn_core_base::storage::migrated_test_db("local-uninstall.db").await;
    let home = tempfile::tempdir().unwrap();
    let proof = enrollment_provenance();
    let (manual, manual_key) = mint(&db, "manual").await.unwrap();
    let manual_file = write_key_file(home.path(), &manual, &manual_key).unwrap();
    assert!(enroll_local(
        &db,
        home.path(),
        "codex",
        "codex",
        Some("manual"),
        proof.clone()
    )
    .await
    .is_err());
    let codex = enroll_local(&db, home.path(), "codex", "codex", None, proof.clone())
        .await
        .unwrap();
    let claude = enroll_local(&db, home.path(), "claude", "claude", None, proof.clone())
        .await
        .unwrap();
    let codex_key = fs::read_to_string(&codex.key_file).unwrap();
    let claude_key = fs::read_to_string(&claude.key_file).unwrap();
    fs::remove_file(&codex.key_file).unwrap();
    fs::create_dir(&codex.key_file).unwrap();
    assert!(unenroll_local(&db, home.path(), "codex", proof.clone())
        .await
        .is_err());
    assert!(authenticate(&db, &codex_key).await.unwrap().is_none());
    let revoked = find(&db, &codex.client.id).await.unwrap().unwrap();
    assert!(revoked.revoked_at.is_some());
    assert_eq!(
        revoked.revoked_by.as_deref(),
        Some("this Cairn installation")
    );

    fs::remove_dir(&codex.key_file).unwrap();
    fs::write(&codex.key_file, &codex_key).unwrap();
    unenroll_local(&db, home.path(), "codex", proof.clone())
        .await
        .unwrap();
    unenroll_local(&db, home.path(), "codex", proof)
        .await
        .unwrap();
    assert!(!codex.key_file.exists());
    assert_eq!(fs::read_to_string(&manual_file).unwrap().trim(), manual_key);
    assert!(authenticate(&db, &manual_key).await.unwrap().is_some());
    assert_eq!(fs::read_to_string(&claude.key_file).unwrap(), claude_key);
    assert!(authenticate(&db, &claude_key).await.unwrap().is_some());
}

#[test]
fn a_clients_appearance_names_its_record_not_its_key() {
    let client = ServedApiClient {
        id: "cli_0011223344556677".into(),
        workspace_id: "default".into(),
        name: "dig".into(),
        key_hash: key_hash("k"),
        key_hint: None,
        source: "minted".into(),
        created_at: 1,
        revoked_at: None,
        revoked_by: None,
    };
    let snapshot = appearance(&client, MCP_SERVICE, 5).unwrap();
    let json = serde_json::to_string(&snapshot).unwrap();
    assert!(json.contains("served-api-client:cli_0011223344556677"));
    assert!(json.contains("\"mcp\""), "{json}");
    assert!(!json.contains(&client.key_hash));
    assert!(!json.contains("dig"));
}
