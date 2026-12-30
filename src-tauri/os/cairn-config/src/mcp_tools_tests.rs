use super::*;
use cairn_packs::server_config::{
    CatalogCredentialContext, CatalogOAuthContext, CatalogOAuthState, CredentialGeneration,
};
use serde_json::json;

const SERVER: &str = "catalog-test";
const NOW: u64 = 1_000_000;

fn generation(incarnation: &str, counter: u64) -> CredentialGeneration {
    CredentialGeneration {
        incarnation: incarnation.into(),
        counter,
    }
}

fn lock() -> CatalogGuard {
    crate::catalog_lock::acquire().unwrap()
}

fn context_of(binding: &CatalogBinding) -> CatalogContext {
    CatalogContext {
        ownership_scope: binding.ownership_scope.clone(),
        project_id: binding.project_id.clone(),
        owner: binding.owner.clone(),
        config_identity: binding.config_identity.clone(),
        credential_key: binding.credential_key.clone(),
        credential_context: binding.credential_context.clone(),
    }
}

fn verify_value(
    value: &Value,
    scope: ToolScope<'_>,
    server: &str,
    expected: &CatalogBinding,
    now_ms: u64,
) -> Result<CatalogRecord, CatalogRejection> {
    verify_value_with(value, scope, server, |_| Some(expected.clone()), now_ms)
}

fn verify(
    config_dir: &Path,
    scope: ToolScope<'_>,
    server: &str,
    expected: &CatalogBinding,
    now_ms: u64,
) -> CatalogVerdict {
    verify_catalog(
        config_dir,
        scope,
        server,
        &context_of(expected),
        std::slice::from_ref(&expected.protocol_version),
        now_ms,
    )
}

fn binding(scope: ToolScope<'_>) -> CatalogBinding {
    CatalogBinding {
        binding_version: CATALOG_BINDING_VERSION,
        ownership_scope: scope.identity(),
        project_id: Some("project-a".into()),
        owner: "user".into(),
        config_identity: cairn_common::authorization::McpConfigFingerprint {
            algorithm: MCP_CONFIG_FINGERPRINT_ALGORITHM.into(),
            encoding_version: MCP_CONFIG_FINGERPRINT_ENCODING_VERSION,
            digest: "a".repeat(64),
        },
        credential_key: crate::mcp_servers::credential_key(
            SERVER,
            match scope {
                ToolScope::Workspace => None,
                ToolScope::Project(path) => Some(path),
            },
        ),
        credential_context: CatalogCredentialContext {
            static_generation: Some(generation("static", 7)),
            oauth: CatalogOAuthState::SignedIn(CatalogOAuthContext {
                issuer: Some("https://issuer.example".into()),
                resource: "https://resource.example".into(),
                client_id: "client".into(),
                scopes: vec!["read".into(), "write".into()],
                generation: generation("oauth", 9),
            }),
        },
        protocol_version: "2025-11-25".into(),
        method: "tools/list".into(),
        authorization_revision: cairn_common::authorization::AUTHORITY_MODEL_VERSION,
    }
}

fn origin(binding: &CatalogBinding) -> CatalogOrigin {
    CatalogOrigin {
        server: SERVER.into(),
        ownership_scope: binding.ownership_scope.clone(),
        owner: binding.owner.clone(),
        transport: "http".into(),
        endpoint: "https://resource.example/mcp".into(),
        protocol_version: binding.protocol_version.clone(),
    }
}

fn catalog() -> McpToolCatalog {
    McpToolCatalog {
        protocol_version: Some("2025-11-25".into()),
        tools: vec![McpToolDef {
            name: "lookup".into(),
            description: Some("Untrusted description".into()),
            input_schema: json!({"type": "object", "properties": {"q": {"type": "string"}}}),
        }],
        ttl_ms: None,
        cache_scope: Some("public".into()),
    }
}

fn capture(binding: &CatalogBinding) -> CatalogCapture<'_> {
    CatalogCapture {
        before: binding,
        after: binding,
        origin: origin(binding),
        fetched_at_ms: NOW,
        withdrawal_epoch: 0,
    }
}

fn fixture(scope: ToolScope<'_>) -> (tempfile::TempDir, CatalogBinding, Value) {
    let dir = tempfile::tempdir().unwrap();
    let binding = binding(scope);
    record_catalog(
        &lock(),
        dir.path(),
        scope,
        SERVER,
        &catalog(),
        capture(&binding),
    )
    .unwrap();
    let value = load(dir.path())
        .unwrap()
        .entry(scope, SERVER)
        .unwrap()
        .clone();
    assert!(verify_value(&value, scope, SERVER, &binding, NOW).is_ok());
    (dir, binding, value)
}

fn reject(value: &Value, binding: &CatalogBinding, reason: CatalogRejection) {
    assert_eq!(
        verify_value(value, ToolScope::Workspace, SERVER, binding, NOW).unwrap_err(),
        reason
    );
}

#[test]
fn ttl_write_and_verify_boundaries() {
    for (hint, expected) in [
        (None, Some(DEFAULT_TTL_MS)),
        (Some(MIN_TTL_MS - 1), None),
        (Some(MIN_TTL_MS), Some(MIN_TTL_MS)),
        (Some(MAX_TTL_MS), Some(MAX_TTL_MS)),
        (Some(MAX_TTL_MS + 1), Some(MAX_TTL_MS)),
        (Some(i64::MAX as u64 + 1), None),
    ] {
        let (dir, binding, mut value) = fixture(ToolScope::Workspace);
        let mut response = catalog();
        response.ttl_ms = hint;
        let before = std::fs::read(store_path(dir.path())).unwrap();
        let result = record_catalog(
            &lock(),
            dir.path(),
            ToolScope::Workspace,
            SERVER,
            &response,
            capture(&binding),
        );
        assert_eq!(result.is_ok(), expected.is_some(), "{hint:?}");
        let ttl = hint.unwrap_or(DEFAULT_TTL_MS).min(MAX_TTL_MS);
        value["serverTtlMs"] = json!(hint);
        value["ttlMs"] = json!(ttl);
        value["expiresAtMs"] = json!(NOW + ttl);
        assert_eq!(
            verify_value(&value, ToolScope::Workspace, SERVER, &binding, NOW).is_ok(),
            expected.is_some(),
            "{hint:?}"
        );
        if let Some(ttl) = expected {
            match verify(dir.path(), ToolScope::Workspace, SERVER, &binding, NOW) {
                CatalogVerdict::Verified(record) => assert_eq!(record.ttl_ms, ttl),
                other => panic!("{other:?}"),
            }
        } else {
            assert_eq!(std::fs::read(store_path(dir.path())).unwrap(), before);
        }
    }
}

#[test]
fn time_boundaries_and_saturation_never_wrap() {
    let (_dir, binding, mut value) = fixture(ToolScope::Workspace);
    for (now, fresh) in [
        (NOW - 1, false),
        (NOW, true),
        (NOW + DEFAULT_TTL_MS - 1, true),
        (NOW + DEFAULT_TTL_MS, false),
    ] {
        assert_eq!(
            verify_value(&value, ToolScope::Workspace, SERVER, &binding, now).is_ok(),
            fresh
        );
    }
    value["expiresAtMs"] = json!(NOW + DEFAULT_TTL_MS + 1);
    reject(&value, &binding, CatalogRejection::Unreadable);
    value["fetchedAtMs"] = json!(u64::MAX - 1);
    value["expiresAtMs"] = json!(u64::MAX);
    assert!(verify_value(&value, ToolScope::Workspace, SERVER, &binding, u64::MAX - 1).is_ok());
    assert_eq!(
        verify_value(&value, ToolScope::Workspace, SERVER, &binding, u64::MAX).unwrap_err(),
        CatalogRejection::Expired
    );
}

#[test]
fn every_binding_dimension_rejects_changed_context() {
    let (_dir, binding, value) = fixture(ToolScope::Workspace);
    let mutations: &[fn(&mut CatalogBinding)] = &[
        |b| b.binding_version += 1,
        |b| b.ownership_scope = "project:/other".into(),
        |b| b.project_id = Some("project-b".into()),
        |b| b.owner = "pack:other".into(),
        |b| b.config_identity.algorithm = "unknown".into(),
        |b| b.config_identity.encoding_version += 1,
        |b| b.config_identity.digest = "b".repeat(64),
        |b| b.credential_key = "another-server".into(),
        |b| b.credential_context.static_generation = Some(generation("static", 8)),
        |b| b.credential_context.static_generation = Some(generation("recreated", 7)),
        |b| b.credential_context.oauth = CatalogOAuthState::Never,
        |b| b.credential_context.oauth = CatalogOAuthState::SignedOut(generation("oauth", 9)),
        |b| {
            b.credential_context
                .oauth
                .signed_in_mut()
                .unwrap()
                .generation
                .counter += 1
        },
        |b| {
            b.credential_context
                .oauth
                .signed_in_mut()
                .unwrap()
                .generation
                .incarnation = "recreated".into()
        },
        |b| {
            b.credential_context.oauth.signed_in_mut().unwrap().issuer =
                Some("https://other.example".into())
        },
        |b| {
            b.credential_context.oauth.signed_in_mut().unwrap().resource =
                "https://other.example".into()
        },
        |b| {
            b.credential_context
                .oauth
                .signed_in_mut()
                .unwrap()
                .client_id = "other".into()
        },
        |b| {
            b.credential_context
                .oauth
                .signed_in_mut()
                .unwrap()
                .scopes
                .push("admin".into())
        },
        |b| b.protocol_version = "2024-11-05".into(),
        |b| b.method = "tools/call".into(),
        |b| b.authorization_revision += 1,
    ];
    for (index, mutate) in mutations.iter().enumerate() {
        let mut changed = binding.clone();
        mutate(&mut changed);
        assert!(
            verify_value(&value, ToolScope::Workspace, SERVER, &changed, NOW).is_err(),
            "expected dimension {index}"
        );
        let mut forged = value.clone();
        forged["binding"] = serde_json::to_value(&changed).unwrap();
        forged["bindingDigest"] = json!(fingerprint_catalog_binding(&changed));
        assert!(
            verify_value(&forged, ToolScope::Workspace, SERVER, &binding, NOW).is_err(),
            "stored dimension {index}"
        );
    }
}

#[test]
fn digest_is_recomputed_and_content_hash_covers_all_tool_fields() {
    let (_dir, binding, value) = fixture(ToolScope::Workspace);
    let mut changed = value.clone();
    changed["bindingDigest"] = json!("0".repeat(64));
    reject(&changed, &binding, CatalogRejection::Unreadable);
    changed = value.clone();
    changed["binding"]["credential_context"]["static_generation"] =
        json!({"incarnation": "static", "counter": 8});
    reject(&changed, &binding, CatalogRejection::Unreadable);
    for field in ["name", "description", "input_schema"] {
        let mut changed = value.clone();
        changed["tools"][0][field] = if field == "input_schema" {
            json!({"type": "null"})
        } else {
            json!("changed")
        };
        reject(&changed, &binding, CatalogRejection::ContentHashMismatch);
    }
    changed = value;
    changed["contentHash"] = json!("0".repeat(64));
    reject(&changed, &binding, CatalogRejection::ContentHashMismatch);
}

#[test]
fn unknown_legacy_malformed_and_missing_provenance_are_unreadable() {
    let (_dir, binding, value) = fixture(ToolScope::Workspace);
    for legacy in [json!([{"name": "legacy"}]), json!("corrupt")] {
        reject(&legacy, &binding, CatalogRejection::Unreadable);
    }
    for field in [
        "binding",
        "bindingDigest",
        "origin",
        "contentHash",
        "ttlMs",
        "fetchedAtMs",
        "expiresAtMs",
    ] {
        let mut missing = value.clone();
        missing.as_object_mut().unwrap().remove(field);
        reject(&missing, &binding, CatalogRejection::Unreadable);
    }
    for (field, replacement) in [("bindingVersion", json!(999)), ("unexpected", json!(true))] {
        let mut changed = value.clone();
        changed[field] = replacement;
        reject(&changed, &binding, CatalogRejection::Unreadable);
    }
    for (field, replacement) in [
        ("server", "another"),
        ("ownershipScope", "project:/other"),
        ("owner", "pack:other"),
        ("transport", "unknown"),
        ("endpoint", ""),
        ("protocolVersion", "unknown"),
    ] {
        let mut changed = value.clone();
        changed["origin"][field] = json!(replacement);
        reject(&changed, &binding, CatalogRejection::Unreadable);
    }
}

#[test]
fn bounds_apply_to_complete_record_on_write_and_verify() {
    let (dir, binding, mut value) = fixture(ToolScope::Workspace);
    let mut response = catalog();
    response.tools = vec![response.tools[0].clone(); MAX_CATALOG_TOOLS];
    record_catalog(
        &lock(),
        dir.path(),
        ToolScope::Workspace,
        SERVER,
        &response,
        capture(&binding),
    )
    .unwrap();
    assert!(matches!(
        verify(dir.path(), ToolScope::Workspace, SERVER, &binding, NOW),
        CatalogVerdict::Verified(_)
    ));
    response.tools.push(response.tools[0].clone());
    assert!(record_catalog(
        &lock(),
        dir.path(),
        ToolScope::Workspace,
        SERVER,
        &response,
        capture(&binding)
    )
    .is_err());
    value["tools"] = serde_json::to_value(&response.tools).unwrap();
    reject(&value, &binding, CatalogRejection::BoundsExceeded);

    let (_, _, mut value) = fixture(ToolScope::Workspace);
    value["cacheScope"] = json!("");
    let size = serde_json::to_vec(&value).unwrap().len();
    value["cacheScope"] = json!("x".repeat(MAX_CATALOG_BYTES - size));
    assert_eq!(serde_json::to_vec(&value).unwrap().len(), MAX_CATALOG_BYTES);
    assert!(verify_value(&value, ToolScope::Workspace, SERVER, &binding, NOW).is_ok());
    response = catalog();
    response.cache_scope = value["cacheScope"].as_str().map(str::to_owned);
    record_catalog(
        &lock(),
        dir.path(),
        ToolScope::Workspace,
        SERVER,
        &response,
        capture(&binding),
    )
    .unwrap();
    response.cache_scope.as_mut().unwrap().push('x');
    value["cacheScope"] = json!(response.cache_scope);
    reject(&value, &binding, CatalogRejection::BoundsExceeded);
    assert!(record_catalog(
        &lock(),
        dir.path(),
        ToolScope::Workspace,
        SERVER,
        &response,
        capture(&binding)
    )
    .is_err());
}

#[test]
fn cache_scope_is_inert_and_oauth_scopes_are_a_set() {
    let (_dir, binding, value) = fixture(ToolScope::Workspace);
    for hint in [json!("public"), json!("project-b")] {
        let mut changed = value.clone();
        changed["cacheScope"] = hint;
        assert!(verify_value(&changed, ToolScope::Workspace, SERVER, &binding, NOW).is_ok());
        type Mutation = (&'static str, fn(&mut CatalogBinding));
        let mutations: &[Mutation] = &[
            ("project_id", |b| b.project_id = Some("project-b".into())),
            ("credential", |b| {
                b.credential_context.static_generation = Some(generation("static", 8))
            }),
            ("credential", |b| {
                b.credential_context
                    .oauth
                    .signed_in_mut()
                    .unwrap()
                    .generation
                    .counter += 1
            }),
            ("config", |b| b.config_identity.digest = "b".repeat(64)),
            ("owner", |b| b.owner = "pack:other".into()),
            ("protocol", |b| b.protocol_version = "2024-11-05".into()),
        ];
        for (field, mutate) in mutations {
            let mut other = binding.clone();
            mutate(&mut other);
            assert_eq!(
                verify_value(&changed, ToolScope::Workspace, SERVER, &other, NOW).unwrap_err(),
                CatalogRejection::BindingMismatch { field },
            );
        }
    }
    let mut equivalent = binding.clone();
    equivalent
        .credential_context
        .oauth
        .signed_in_mut()
        .unwrap()
        .scopes = vec!["write".into(), "read".into(), "read".into()];
    assert!(verify_value(&value, ToolScope::Workspace, SERVER, &equivalent, NOW).is_ok());
}

#[test]
fn replacing_account_a_with_b_rejects_a_in_both_directions() {
    let (dir, a, _) = fixture(ToolScope::Workspace);
    let mut b = a.clone();
    b.credential_context.static_generation = Some(generation("static", 8));
    b.credential_context
        .oauth
        .signed_in_mut()
        .unwrap()
        .generation
        .counter += 1;
    let check = |expected: &CatalogBinding| match verify(
        dir.path(),
        ToolScope::Workspace,
        SERVER,
        expected,
        NOW,
    ) {
        CatalogVerdict::Rejected(reason) => assert_eq!(
            reason,
            CatalogRejection::BindingMismatch {
                field: "credential"
            }
        ),
        other => panic!("cross-account record accepted: {other:?}"),
    };
    check(&b);
    record_catalog(
        &lock(),
        dir.path(),
        ToolScope::Workspace,
        SERVER,
        &catalog(),
        capture(&b),
    )
    .unwrap();
    assert!(matches!(
        verify(dir.path(), ToolScope::Workspace, SERVER, &b, NOW),
        CatalogVerdict::Verified(_)
    ));
    check(&a);
}

#[test]
fn project_identity_server_identity_and_no_workspace_fallback() {
    let path = Path::new("/canonical/project");
    let scope = ToolScope::Project(path);
    let (dir, project, value) = fixture(scope);
    assert!(verify_value(&value, ToolScope::Workspace, SERVER, &project, NOW).is_err());
    assert!(verify_value(&value, scope, "another-server", &project, NOW).is_err());
    for id in [None, Some(String::new()), Some("project-b".into())] {
        let mut other = project.clone();
        other.project_id = id;
        assert!(verify_value(&value, scope, SERVER, &other, NOW).is_err());
    }
    let workspace = binding(ToolScope::Workspace);
    record_catalog(
        &lock(),
        dir.path(),
        ToolScope::Workspace,
        SERVER,
        &catalog(),
        capture(&workspace),
    )
    .unwrap();
    remove_server(dir.path(), scope, SERVER).unwrap();
    assert!(matches!(
        verify(dir.path(), scope, SERVER, &project, NOW),
        CatalogVerdict::Rejected(CatalogRejection::Missing)
    ));
    assert!(matches!(
        verify(dir.path(), ToolScope::Workspace, SERVER, &workspace, NOW),
        CatalogVerdict::Verified(_)
    ));
}

#[test]
fn disagreeing_capture_or_missing_negotiation_never_overwrites() {
    let (dir, binding, _) = fixture(ToolScope::Workspace);
    let original = std::fs::read(store_path(dir.path())).unwrap();
    let mut after = binding.clone();
    after.credential_context.static_generation = Some(generation("static", 8));
    let mut witness = capture(&binding);
    witness.after = &after;
    assert!(record_catalog(
        &lock(),
        dir.path(),
        ToolScope::Workspace,
        SERVER,
        &catalog(),
        witness
    )
    .is_err());
    let mut response = catalog();
    response.protocol_version = None;
    assert!(record_catalog(
        &lock(),
        dir.path(),
        ToolScope::Workspace,
        SERVER,
        &response,
        capture(&binding)
    )
    .is_err());
    let mut witness = capture(&binding);
    witness.origin.endpoint.clear();
    assert!(record_catalog(
        &lock(),
        dir.path(),
        ToolScope::Workspace,
        SERVER,
        &catalog(),
        witness
    )
    .is_err());
    assert_eq!(std::fs::read(store_path(dir.path())).unwrap(), original);
}

#[test]
fn malformed_entries_survive_unrelated_writes_and_corrupt_files_are_not_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let binding = binding(ToolScope::Workspace);
    let raw = json!({"workspace": {"legacy": [{"name": "old"}], "broken": {"tools": "invalid"}}, "projects": {}});
    std::fs::write(store_path(dir.path()), serde_json::to_vec(&raw).unwrap()).unwrap();
    record_catalog(
        &lock(),
        dir.path(),
        ToolScope::Workspace,
        SERVER,
        &catalog(),
        capture(&binding),
    )
    .unwrap();
    let stored: Value =
        serde_json::from_slice(&std::fs::read(store_path(dir.path())).unwrap()).unwrap();
    assert_eq!(stored["workspace"]["legacy"], raw["workspace"]["legacy"]);
    assert_eq!(stored["workspace"]["broken"], raw["workspace"]["broken"]);
    for name in ["legacy", "broken"] {
        assert!(matches!(
            verify(dir.path(), ToolScope::Workspace, name, &binding, NOW),
            CatalogVerdict::Rejected(CatalogRejection::Unreadable)
        ));
    }
    std::fs::write(store_path(dir.path()), b"{corrupt").unwrap();
    assert!(matches!(
        verify(dir.path(), ToolScope::Workspace, SERVER, &binding, NOW),
        CatalogVerdict::Rejected(CatalogRejection::Unreadable)
    ));
    assert!(record_catalog(
        &lock(),
        dir.path(),
        ToolScope::Workspace,
        SERVER,
        &catalog(),
        capture(&binding)
    )
    .is_err());
    assert!(remove_server(dir.path(), ToolScope::Workspace, SERVER).is_err());
    assert_eq!(std::fs::read(store_path(dir.path())).unwrap(), b"{corrupt");
}

#[test]
fn a_cache_hit_needs_a_protocol_the_host_can_still_negotiate() {
    let (dir, binding, _) = fixture(ToolScope::Workspace);
    let context = context_of(&binding);
    let verdict = |supported: &[&str]| {
        let supported: Vec<String> = supported.iter().map(|p| p.to_string()).collect();
        verify_catalog(
            dir.path(),
            ToolScope::Workspace,
            SERVER,
            &context,
            &supported,
            NOW,
        )
    };
    assert!(matches!(
        verdict(&["2024-11-05", "2025-11-25"]),
        CatalogVerdict::Verified(_)
    ));
    for supported in [&["2024-11-05"][..], &[][..]] {
        assert!(matches!(
            verdict(supported),
            CatalogVerdict::Rejected(CatalogRejection::BindingMismatch { field: "protocol" })
        ));
    }
}

#[test]
fn inspection_reports_provenance_without_tools() {
    let (dir, _, _) = fixture(ToolScope::Workspace);
    let inspection = inspect_catalog(dir.path(), ToolScope::Workspace, SERVER);
    let CatalogInspection::Recorded {
        tool_count, origin, ..
    } = &inspection
    else {
        panic!("expected a recorded catalog, got {inspection:?}");
    };
    assert_eq!((*tool_count, origin.transport.as_str()), (1, "http"));
    let rendered = serde_json::to_string(&inspection).unwrap();
    assert!(!rendered.contains("lookup") && !rendered.contains("Untrusted description"));
    assert_eq!(
        inspect_catalog(dir.path(), ToolScope::Workspace, "absent"),
        CatalogInspection::Missing
    );
    let raw = json!({"workspace": {"legacy": [{"name": "old"}]}, "projects": {}});
    std::fs::write(store_path(dir.path()), serde_json::to_vec(&raw).unwrap()).unwrap();
    assert_eq!(
        inspect_catalog(dir.path(), ToolScope::Workspace, "legacy"),
        CatalogInspection::Unreadable
    );
}

#[test]
fn a_capture_that_began_before_a_withdrawal_cannot_publish_after_it() {
    let (dir, binding, _) = fixture(ToolScope::Workspace);
    let before = withdrawal_epoch(dir.path(), ToolScope::Workspace, SERVER).unwrap();
    assert_eq!(before, 0);
    remove_server(dir.path(), ToolScope::Workspace, SERVER).unwrap();
    remove_server(dir.path(), ToolScope::Workspace, SERVER).unwrap();
    assert_eq!(
        withdrawal_epoch(dir.path(), ToolScope::Workspace, SERVER).unwrap(),
        2
    );
    let mut stale = capture(&binding);
    stale.withdrawal_epoch = before;
    assert!(record_catalog(
        &lock(),
        dir.path(),
        ToolScope::Workspace,
        SERVER,
        &catalog(),
        stale
    )
    .is_err());
    assert_eq!(
        inspect_catalog(dir.path(), ToolScope::Workspace, SERVER),
        CatalogInspection::Missing
    );
    assert_eq!(
        withdrawal_epoch(dir.path(), ToolScope::Workspace, "other").unwrap(),
        0
    );
    let mut current = capture(&binding);
    current.withdrawal_epoch = 2;
    record_catalog(
        &lock(),
        dir.path(),
        ToolScope::Workspace,
        SERVER,
        &catalog(),
        current,
    )
    .unwrap();
}

#[test]
fn withdrawal_is_local_not_a_claim_of_remote_liveness() {
    let (dir, binding, mut value) = fixture(ToolScope::Workspace);
    assert!(matches!(
        verify(dir.path(), ToolScope::Workspace, SERVER, &binding, NOW),
        CatalogVerdict::Verified(_)
    ));
    value["withdrawn"] = json!("locally removed");
    reject(&value, &binding, CatalogRejection::Withdrawn);
}
