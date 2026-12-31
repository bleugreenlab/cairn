use super::*;
use crate::security::secret_store::open_for_test;
use crate::security::{registry, Sanitizer};

fn authored(secrets: &[&str]) -> McpServerConfig {
    serde_json::from_value(serde_json::json!({ "secrets": secrets })).unwrap()
}

fn is_registered(id: &str) -> bool {
    registry()
        .metadata()
        .iter()
        .any(|entry| entry.id.as_str() == id)
}

#[test]
fn an_unavailable_store_refuses_even_with_an_environment_value() {
    open_for_test();
    let server = "broker-unavailable-env";
    let var = "CAIRN_TEST_UNAVAILABLE_STORE_TOKEN";
    // SAFETY: this test alone owns this unique name, which is never removed.
    unsafe { std::env::set_var(var, "must-not-reach-the-server") };
    let mut config = authored(&[var]);
    config.env.insert(var.to_string(), format!("${{{var}}}"));
    let _broken = crate::security::secret_store::break_for_test();
    let refused =
        futures_util::FutureExt::now_or_never(mcp_server(server, &config, &HashMap::new(), "test"))
            .expect("expansion without a slot completes at once")
            .err()
            .expect("an unavailable store must not connect using the environment");
    let unavailable = "Secret store unavailable";
    assert!(refused.contains(unavailable), "{refused}");
    for error in [
        crate::config::secrets::has_stored_value(server, var).unwrap_err(),
        mcp_secret_is_set(server, var).unwrap_err(),
        web_provider_key(server, var, "test").err().unwrap(),
    ] {
        assert!(error.contains(unavailable), "{error}");
    }
    assert!(!is_registered(&format!("mcp-server:{server}:{var}")));
}

#[test]
fn a_declared_environment_value_is_registered() {
    open_for_test();
    let (server, var) = ("broker-declared-server", "CAIRN_TEST_DECLARED_TOKEN");
    let value = "env-Rt48Km19Zc03Qb";
    // SAFETY: a process-unique variable name, set once and never removed, so
    // no concurrent test observes a different value for it.
    unsafe { std::env::set_var(var, value) };

    let resolved = resolve_mcp_var(server, &authored(&[var]), &HashMap::new(), var, "test");
    assert_eq!(resolved.unwrap().as_deref(), Some(value));
    assert!(is_registered(&format!("mcp-server:{server}:{var}")));

    let mut sanitizer = Sanitizer::exact();
    assert!(!sanitizer
        .text(&format!("the server echoed {value}"))
        .contains(value));
}

#[test]
fn an_undeclared_environment_value_resolves_without_being_registered() {
    open_for_test();
    let (server, var) = ("broker-plain-server", "CAIRN_TEST_UNDECLARED_PATH");
    let value = "/Users/somebody/Documents";
    // SAFETY: a process-unique variable name, set once and never removed.
    unsafe { std::env::set_var(var, value) };

    let resolved = resolve_mcp_var(server, &authored(&[]), &HashMap::new(), var, "test");
    assert_eq!(
        resolved.unwrap().as_deref(),
        Some(value),
        "expansion must still work"
    );
    assert!(
        !is_registered(&format!("mcp-server:{server}:{var}")),
        "an undeclared environment value must not become a process-global scrub target"
    );
}

#[test]
fn a_declared_configuration_value_is_never_registered_whatever_the_disk_says() {
    open_for_test();
    let dir = tempfile::tempdir().unwrap();
    let executable = dir.path().join("matlab-mcp-server");
    let (server, var) = ("broker-path-server", "MATLAB_MCP_SERVER");
    let value = executable.to_string_lossy().to_string();
    let id = format!("mcp-server:{server}:{var}");
    crate::config::secrets::set_config_value(server, var, &value).unwrap();

    let resolve = || resolve_mcp_var(server, &authored(&[]), &HashMap::new(), var, "test");

    assert_eq!(resolve().unwrap().as_deref(), Some(value.as_str()));
    assert!(!is_registered(&id), "absent target: still not a credential");

    std::fs::write(&executable, b"#!/bin/sh\n").unwrap();
    assert_eq!(resolve().unwrap().as_deref(), Some(value.as_str()));
    assert!(
        !is_registered(&id),
        "present target: still not a credential"
    );

    std::fs::remove_file(&executable).unwrap();
    assert_eq!(resolve().unwrap().as_deref(), Some(value.as_str()));
    assert!(
        !is_registered(&id),
        "vanished target: still not a credential"
    );
    std::fs::write(&executable, b"#!/bin/sh\n").unwrap();
    assert_eq!(resolve().unwrap().as_deref(), Some(value.as_str()));
    assert!(
        !is_registered(&id),
        "restored target: still not a credential"
    );
}

#[test]
fn a_stored_secret_is_protected_even_when_it_looks_like_a_path() {
    open_for_test();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("looks-like-config");
    std::fs::write(&file, b"x").unwrap();
    let (server, var) = ("broker-pathy-secret-server", "PATHY_TOKEN");
    let value = file.to_string_lossy().to_string();
    crate::config::secrets::set_secret(server, var, &value).unwrap();

    resolve_mcp_var(server, &authored(&[]), &HashMap::new(), var, "test").unwrap();
    assert!(
        is_registered(&format!("mcp-server:{server}:{var}")),
        "the secret store's declaration must never be second-guessed"
    );
}

#[test]
fn a_secret_wins_over_a_configuration_value_of_the_same_name() {
    open_for_test();
    let (server, var) = ("broker-both-server", "CONTESTED");
    crate::config::secrets::set_secret(server, var, "secret-Zx91Qw82Lm").unwrap();
    crate::config::secrets::set_config_value(server, var, "/opt/thing").unwrap();

    let resolved = resolve_mcp_var(server, &authored(&[]), &HashMap::new(), var, "test");
    assert_eq!(resolved.unwrap().as_deref(), Some("secret-Zx91Qw82Lm"));
    assert!(is_registered(&format!("mcp-server:{server}:{var}")));
}

#[test]
fn an_override_keeps_every_resolved_value_scrubbed() {
    open_for_test();
    let (server, var) = ("broker-rotation-server", "ROTATION_TOKEN");
    let stored = "stored-Rq83Lx27Vb";
    let typed = "typed-Mw46Tz19Kc";
    crate::config::secrets::set_secret(server, var, stored).unwrap();
    let overrides = HashMap::from([(var.to_string(), typed.to_string())]);
    let resolve = |overrides: &HashMap<String, String>| {
        resolve_mcp_var(server, &authored(&[]), overrides, var, "test")
            .unwrap()
            .unwrap()
    };

    assert_eq!(resolve(&HashMap::new()), stored);
    assert_eq!(resolve(&overrides), typed);
    assert_eq!(resolve(&HashMap::new()), stored);

    let mut sanitizer = Sanitizer::exact();
    let late_echo = format!("late echo: {stored} and {typed}");
    let echoed = sanitizer.text(&late_echo);
    assert!(!echoed.contains(stored), "stored value leaked: {echoed}");
    assert!(!echoed.contains(typed), "override value leaked: {echoed}");
}

#[tokio::test]
async fn a_substituted_secret_is_named_by_its_field_even_when_too_short_to_register() {
    open_for_test();
    let server = "broker-listed-field";
    let short = HashMap::from([("PIN".to_string(), "4821".to_string())]);
    for (config, field) in [
        (
            serde_json::json!({"command": "/srv/${PIN}"}),
            Some("command"),
        ),
        (
            serde_json::json!({"command": "srv", "args": ["--pin=${PIN}"]}),
            Some("args"),
        ),
        (
            serde_json::json!({"command": "srv", "cwd": "/srv/${PIN}"}),
            Some("cwd"),
        ),
        (
            serde_json::json!({"command": "srv", "env": {"PIN": "${PIN}"}}),
            None,
        ),
    ] {
        let config = serde_json::from_value(config).unwrap();
        let brokered = mcp_server(server, &config, &short, "test").await.unwrap();
        assert_eq!(brokered.secret_in_listed_field(), field, "{config:?}");
    }
    assert!(!is_registered(&format!("mcp-server:{server}:PIN")));

    crate::config::secrets::set_secret(server, "STORED_PIN", "7315").unwrap();
    crate::config::secrets::set_config_value(server, "ROOT", "/opt/srv").unwrap();
    for (command, field) in [
        ("/srv/${STORED_PIN}", Some("command")),
        ("${ROOT}/run", None),
    ] {
        let config = serde_json::from_value(serde_json::json!({ "command": command })).unwrap();
        let brokered = mcp_server(server, &config, &HashMap::new(), "test")
            .await
            .unwrap();
        assert_eq!(brokered.secret_in_listed_field(), field, "{command}");
    }
}

#[test]
fn a_pack_credential_is_scrubbed_before_use_and_blank_is_unset() {
    open_for_test();
    let (pack, credential, var) = ("broker-pack", "api-key", "BROKER_PACK_KEY");
    let key = crate::config::secrets::pack_credential_key(pack, credential);
    assert_eq!(key, "pack:broker-pack/api-key");
    assert!(pack_credential(pack, credential, var, "test")
        .unwrap()
        .is_none());

    crate::config::secrets::set_secret(&key, var, "   ").unwrap();
    assert!(pack_credential(pack, credential, var, "test")
        .unwrap()
        .is_none());

    let value = "pk-Qe71Ws38Ux";
    crate::config::secrets::set_secret(&key, var, value).unwrap();
    let resolved = pack_credential(pack, credential, var, "test")
        .unwrap()
        .unwrap();
    assert_eq!(resolved.expose(), value);
    let echo = format!("provider said: bad key {value}");
    let mut sanitizer = Sanitizer::exact();
    let scrubbed = sanitizer.text(&echo);
    assert!(!scrubbed.contains(value), "{scrubbed}");
}

#[tokio::test]
async fn a_pack_oauth_token_is_scrubbed_before_use() {
    open_for_test();
    let (pack, credential) = ("broker-oauth-pack", "login");
    assert!(pack_oauth_token(pack, credential, "test")
        .await
        .unwrap()
        .is_none());
    let token = "oa-Ty62Nb17Kc";
    crate::security::mcp_oauth::store::save(
        &crate::web_providers::oauth::account(pack, credential),
        &crate::security::mcp_oauth::store::StoredAuth {
            issuer: None,
            resource: String::new(),
            authorization_endpoint: "https://login.test/a".into(),
            token_endpoint: "https://login.test/t".into(),
            registration_endpoint: None,
            revocation_endpoint: None,
            client_id: "c".into(),
            client_secret: None,
            access_token: token.into(),
            refresh_token: None,
            expires_at: None,
            scopes: Vec::new(),
            needs_scopes: Vec::new(),
            rejected_at: None,
        },
    )
    .unwrap();
    let resolved = pack_oauth_token(pack, credential, "test")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resolved.expose(), token);
    assert!(is_registered("pack-oauth:broker-oauth-pack/login"));
    let mut sanitizer = Sanitizer::exact();
    let echo = format!("Authorization: Bearer {token}");
    let scrubbed = sanitizer.text(&echo);
    assert!(!scrubbed.contains(token), "{scrubbed}");
}

#[test]
fn a_legacy_provider_key_moves_once_and_never_overwrites() {
    open_for_test();
    let (owner, var) = ("broker-legacy", "BROKER_LEGACY_KEY");
    let target = crate::config::secrets::pack_credential_key(owner, "api-key");
    assert_eq!(
        adopt_legacy_key(owner, owner, "api-key", var).unwrap(),
        LegacyKeyAdoption::Absent
    );
    crate::config::secrets::set_secret(owner, var, "old-Ka82").unwrap();
    assert_eq!(
        adopt_legacy_key(owner, owner, "api-key", var).unwrap(),
        LegacyKeyAdoption::Moved
    );
    assert!(!crate::config::secrets::has_secret(owner, var).unwrap());
    assert!(crate::config::secrets::has_secret(&target, var).unwrap());

    crate::config::secrets::set_secret(owner, var, "stale-Zp19").unwrap();
    assert_eq!(
        adopt_legacy_key(owner, owner, "api-key", var).unwrap(),
        LegacyKeyAdoption::Superseded
    );
    assert!(!crate::config::secrets::has_secret(owner, var).unwrap());
    let kept = pack_credential(owner, "api-key", var, "test")
        .unwrap()
        .unwrap();
    assert_eq!(kept.expose(), "old-Ka82");
}

#[test]
fn the_scope_names_the_resolved_target() {
    let source = CredentialSource::McpVar {
        credential_key: "linear".into(),
        var: "API_KEY".into(),
    };
    assert!(
        source.scope().shorthand().contains("linear"),
        "{}",
        source.scope().shorthand()
    );
}

#[test]
fn every_credential_source_has_its_own_identity() {
    let sources = [
        CredentialSource::WebProvider {
            provider: "tavily".into(),
            var: "TAVILY_API_KEY".into(),
        },
        CredentialSource::PackCredential {
            pack: "tavily".into(),
            credential: "api-key".into(),
            var: "TAVILY_API_KEY".into(),
        },
        CredentialSource::GitHubApp { app_id: 42 },
        CredentialSource::GitHubInstallation {
            installation_id: 42,
        },
        CredentialSource::ModelBackend {
            provider: "anthropic".into(),
            account_id: "someone@example.com".into(),
        },
        CredentialSource::AccountDevice,
    ];
    let ids: std::collections::HashSet<_> = sources
        .iter()
        .map(|source| source.secret_id().as_str().to_string())
        .collect();
    assert_eq!(
        ids.len(),
        sources.len(),
        "credential sources must not share a registry identity: {ids:?}"
    );
}

mod github_operations {
    use super::*;
    use cairn_common::security::LeaseAudience;
    use cairn_core_base::services::testing::MockHttpClient;
    use cairn_core_base::services::HttpResponse;

    const TEST_KEY: &str = include_str!("../../../tests/fixtures/test_rsa_key.pem");

    fn assert_no_credential_left_github(http: &MockHttpClient) {
        for request in http.requests() {
            if request.url.starts_with("https://api.github.com") {
                continue;
            }
            assert!(
                !request.is_authenticated(),
                "a credential was sent to {} — {:?}",
                request.url,
                request.authorization(),
            );
        }
    }

    #[test]
    fn a_signed_app_jwt_is_leased_and_scrubbed() {
        let app = github::app_authority_from_key(918_273, TEST_KEY).unwrap();
        assert_eq!(app.app_id(), 918_273);

        let lease = crate::security::lease::leases()
            .live(
                &CredentialSource::GitHubApp { app_id: 918_273 },
                &LeaseAudience::https("api.github.com"),
                chrono::Utc::now().timestamp(),
            )
            .expect("the signature is leased");
        let jwt = {
            let presented = lease
                .present(&LeaseAudience::https("api.github.com"))
                .expect("a fresh signature is presentable");
            presented.expose().to_string()
        };

        let mut sanitizer = crate::security::Sanitizer::exact();
        assert!(!sanitizer.text(&format!("echoed {jwt}")).contains(&jwt));
    }

    #[tokio::test]
    async fn a_redirect_off_github_is_followed_without_the_credential() {
        let http = MockHttpClient::new()
            .respond_to(
                "api.github.com/repos/o/r/actions/runs/7/logs",
                HttpResponse::redirect(
                    302,
                    "https://productionresultssa.blob.core.windows.net/actions/7?sig=signed",
                ),
            )
            .respond_to(
                "blob.core.windows.net",
                HttpResponse::new(200, b"log bytes".to_vec()),
            );

        let app = github::app_authority_from_key(515_151, TEST_KEY).unwrap();
        let response = app
            .get(
                &http,
                "https://api.github.com/repos/o/r/actions/runs/7/logs",
            )
            .await
            .expect("the redirect is followed to storage");

        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"log bytes");

        let requests = http.requests();
        assert_eq!(requests.len(), 2, "one hop to GitHub, one to storage");
        assert!(
            requests[0].is_authenticated(),
            "the request to GitHub authenticates"
        );
        assert!(
            !requests[1].is_authenticated(),
            "the request to storage must carry no credential"
        );
        assert_no_credential_left_github(&http);
    }

    #[tokio::test]
    async fn a_redirect_targets_signature_never_reaches_an_error() {
        const SENTINEL: &str = "s1gnatur3-that-must-not-appear";

        let signed = format!("https://storage.example.com/actions/7?sig={SENTINEL}");
        let http = MockHttpClient::new()
            .respond_to(
                "api.github.com/repos/o/r/actions/runs/7/logs",
                HttpResponse::redirect(302, &signed),
            )
            .respond_to("storage.example.com", HttpResponse::redirect(302, &signed));

        let app = github::app_authority_from_key(515_155, TEST_KEY).unwrap();
        let Err(error) = app
            .get(
                &http,
                "https://api.github.com/repos/o/r/actions/runs/7/logs",
            )
            .await
        else {
            panic!("an endless redirect chain must not resolve");
        };

        assert!(
            !error.contains(SENTINEL),
            "a signed redirect target reached an error: {error}"
        );
        assert!(
            error.contains("storage.example.com"),
            "the host is still named, so the error says where: {error}"
        );

        let carrier = format!("{:?}", HttpResponse::redirect(302, &signed));
        assert!(
            !carrier.contains(SENTINEL),
            "a signed redirect target reached a Debug rendering: {carrier}"
        );

        assert_no_credential_left_github(&http);
    }

    #[tokio::test]
    async fn a_redirect_downgrading_to_plain_http_is_refused() {
        let http = MockHttpClient::new().respond_to(
            "https://api.github.com/app/installations",
            HttpResponse::redirect(302, "http://api.github.com/app/installations"),
        );

        let app = github::app_authority_from_key(515_152, TEST_KEY).unwrap();
        let Err(_) = app
            .get(&http, "https://api.github.com/app/installations")
            .await
        else {
            panic!("a downgrade to cleartext must not be followed");
        };

        let requests = http.requests();
        assert_eq!(requests.len(), 1, "the downgraded hop is never sent");
        assert!(
            requests
                .iter()
                .all(|request| !request.url.starts_with("http:")),
            "nothing was sent over cleartext"
        );
        assert_no_credential_left_github(&http);
    }

    #[tokio::test]
    async fn a_redirect_within_github_is_revalidated_and_followed() {
        let http = MockHttpClient::new()
            .respond_to(
                "/repos/old/name",
                HttpResponse::redirect(301, "https://api.github.com/repos/new/name"),
            )
            .respond_to(
                "/repos/new/name",
                HttpResponse::new(200, br#"{"full_name":"new/name"}"#.to_vec()),
            );

        let app = github::app_authority_from_key(515_153, TEST_KEY).unwrap();
        let response = app
            .get(&http, "https://api.github.com/repos/old/name")
            .await
            .expect("a rename still resolves");
        assert_eq!(response.status, 200);

        let requests = http.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].url, "https://api.github.com/repos/new/name");
        assert!(
            requests[1].is_authenticated(),
            "a hop that passed the audience check again may authenticate"
        );
    }

    #[tokio::test]
    async fn a_redirect_on_a_write_is_refused() {
        let http = MockHttpClient::new().respond_to(
            "/app/hook/config",
            HttpResponse::redirect(307, "https://api.github.com/elsewhere"),
        );

        let app = github::app_authority_from_key(515_154, TEST_KEY).unwrap();
        let Err(_) = app
            .patch(
                &http,
                "https://api.github.com/app/hook/config",
                serde_json::json!({"url": "https://example.com"}),
            )
            .await
        else {
            panic!("a mutation must not be replayed at a redirect target");
        };
        assert_eq!(http.requests().len(), 1, "the redirect is not followed");
    }

    #[tokio::test]
    async fn an_authority_refuses_a_request_addressed_elsewhere() {
        let app = github::app_authority_from_key(424_242, TEST_KEY).unwrap();
        let http = MockHttpClient::new();

        let Err(error) = app
            .get(&http, "https://attacker.example.com/app/installations")
            .await
        else {
            panic!("a GitHub credential must not be sent to another host");
        };
        assert!(error.contains("unusable"), "{error}");
        assert!(
            !error.contains("Bearer"),
            "the refusal must not carry the credential: {error}"
        );
    }

    #[tokio::test]
    async fn an_authority_refuses_to_authenticate_over_plain_http() {
        use cairn_core_base::services::testing::MockHttpClient;

        let app = github::app_authority_from_key(424_243, TEST_KEY).unwrap();
        let http = MockHttpClient::new();

        let Err(error) = app
            .get(&http, "http://api.github.com/app/installations")
            .await
        else {
            panic!("a GitHub credential must not be sent in cleartext");
        };
        assert!(error.contains("refusing to send"), "{error}");
    }

    #[test]
    fn an_unusable_signing_key_fails_in_the_broker() {
        let Err(_) = github::app_authority_from_key(1, "not a pem") else {
            panic!("an unusable signing key must not yield an authority");
        };
    }

    #[test]
    fn revoking_an_installation_stops_a_token_already_minted() {
        let installation_id = 5_150;
        let source = CredentialSource::GitHubInstallation { installation_id };
        let audience = LeaseAudience::https("api.github.com");
        let token = crate::security::lease::leases().issue(
            crate::security::lease::LeaseTerms {
                source: &source,
                audience: audience.clone(),
                expires_at: chrono::Utc::now().timestamp() + 3600,
                purpose: "revocation test",
            },
            "ghs-Rv71Dm35Kp09Ez".to_string(),
        );
        assert!(token.present(&audience).is_ok());

        assert_eq!(github::revoke_installation(installation_id), 1);
        assert!(
            token.present(&audience).is_err(),
            "a token already handed out must stop working when its installation is removed"
        );
    }
}

mod no_leaking_impls {
    macro_rules! absence_probe {
        ($module:ident, $target:ty, $bound:path, $test:ident, $message:literal) => {
            mod $module {
                use std::marker::PhantomData;

                pub struct Probe<T>(PhantomData<T>);

                pub trait Absent {
                    fn implements() -> bool {
                        false
                    }
                }
                impl<T> Absent for Probe<T> {}

                impl<T: $bound> Probe<T> {
                    fn implements() -> bool {
                        true
                    }
                }

                #[test]
                fn $test() {
                    assert!(!Probe::<$target>::implements(), $message);
                    assert!(Probe::<String>::implements(), "probe is inert");
                }
            }
        };
    }

    absence_probe!(
        secret_debug,
        crate::security::BrokeredSecret,
        std::fmt::Debug,
        brokered_secret_has_no_debug,
        "BrokeredSecret must not be formattable"
    );
    absence_probe!(
        secret_serialize,
        crate::security::BrokeredSecret,
        serde::Serialize,
        brokered_secret_has_no_serde,
        "BrokeredSecret must not be serializable"
    );
    absence_probe!(
        secret_clone,
        crate::security::BrokeredSecret,
        Clone,
        brokered_secret_cannot_be_cloned,
        "BrokeredSecret must not be cloneable into an un-zeroized copy"
    );
    absence_probe!(
        config_debug,
        crate::security::broker::BrokeredMcpConfig,
        std::fmt::Debug,
        brokered_config_has_no_debug,
        "an expanded MCP config must not be formattable"
    );
    absence_probe!(
        config_serialize,
        crate::security::broker::BrokeredMcpConfig,
        serde::Serialize,
        brokered_config_has_no_serde,
        "an expanded MCP config must not be serializable into a durable row"
    );
    absence_probe!(
        config_clone,
        crate::security::broker::BrokeredMcpConfig,
        Clone,
        brokered_config_cannot_be_cloned,
        "an expanded MCP config must not be cloneable into a persisted struct"
    );
}
