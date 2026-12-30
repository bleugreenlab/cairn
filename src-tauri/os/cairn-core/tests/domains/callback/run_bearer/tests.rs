use cairn_common::security::LeaseAudience;
use cairn_core::internal::callback::run_bearer::*;
use cairn_core::security::lease::{leases, LeaseId};
use cairn_core::security::Sanitizer;
use cairn_core_base::callback_binding::bind_request_to_run;
use cairn_core_base::callback_binding::{
    hold_to_machine_credential, hold_to_run_less_process, RUN_LESS_TOOLS,
};
use cairn_models::session::mcp::{McpServer, McpTransport};

const NODE: &str = "cairn://p/CAIRN/4804/2/builder";

fn token_of(bearer: &RunBearer) -> String {
    let Ok(presented) = bearer.present(bearer.audience()) else {
        panic!("a fresh bearer is presentable to its own audience");
    };
    presented.expose().to_string()
}

fn local() -> LeaseAudience {
    audience_for_host("127.0.0.1:3849")
}

#[test]
fn a_service_credential_verifies_at_its_callback_and_is_refused_elsewhere() {
    let book = RunBearerBook::default();
    let callback = "http://127.0.0.1:3849/api/mcp";
    let bearer = book
        .mint("run-s", NODE, audience_for_url(callback).unwrap())
        .unwrap();
    let token = service_credential(&bearer, &local()).unwrap();
    assert_eq!(
        book.verify(&token, &local()).unwrap().run_id(),
        Some("run-s")
    );
    assert!(service_credential(&bearer, &audience_for_host("elsewhere.example")).is_err());

    book.revoke_run("run-s", "call ended");
    assert!(
        service_credential(&bearer, &local()).is_err(),
        "a revoked bearer must not be handed to a service"
    );
}

#[test]
fn a_relay_bearer_and_a_loopback_bearer_are_each_refused_at_the_other() {
    let book = RunBearerBook::default();
    let relayed = book
        .mint("run-r", NODE, relay_audience("machine-b"))
        .unwrap();
    let token = service_credential(&relayed, &relay_audience("machine-b")).unwrap();
    assert_eq!(
        book.verify(&token, &relay_audience("machine-b"))
            .unwrap()
            .run_id(),
        Some("run-r")
    );
    assert!(matches!(
        book.verify(&token, &local()),
        Err(BearerRefusal::Audience { .. })
    ));
    assert!(matches!(
        book.verify(&token, &relay_audience("machine-c")),
        Err(BearerRefusal::Audience { .. })
    ));
    assert!(service_credential(&relayed, &local()).is_err());

    let looped = book.mint("run-l", NODE, local()).unwrap();
    let token = service_credential(&looped, &local()).unwrap();
    assert!(matches!(
        book.verify(&token, &relay_audience("machine-b")),
        Err(BearerRefusal::Audience { .. })
    ));
}

#[test]
fn a_bound_request_names_its_run_alone() {
    let mut request = cairn_core::internal::callback::types::McpCallbackRequest::default();
    bind_request_to_run(&mut request, "run-a").unwrap();
    assert_eq!(request.run_id.as_deref(), Some("run-a"));
    let mut claimed = cairn_core::internal::callback::types::McpCallbackRequest {
        run_id: Some("run-b".into()),
        ..Default::default()
    };
    assert!(bind_request_to_run(&mut claimed, "run-a").is_err());
    let mut threaded = cairn_core::internal::callback::types::McpCallbackRequest {
        thread_id: Some("t".into()),
        ..Default::default()
    };
    bind_request_to_run(&mut threaded, "run-a").unwrap();
    assert_eq!(threaded.run_id.as_deref(), Some("run-a"));
    assert_eq!(threaded.thread_id, None);
}

#[test]
fn each_bearer_names_only_its_own_run() {
    let book = RunBearerBook::default();
    let a = book.mint("run-a", NODE, local()).unwrap();
    let b = book.mint("run-b", NODE, local()).unwrap();
    assert_eq!(
        book.verify(&token_of(&a), &local()).unwrap().run_id(),
        Some("run-a")
    );
    assert_eq!(
        book.verify(&token_of(&b), &local()).unwrap().run_id(),
        Some("run-b")
    );
}

#[test]
fn a_revoked_bearer_is_refused_naming_its_run_and_why() {
    let book = RunBearerBook::default();
    let bearer = book.mint("run-a", NODE, local()).unwrap();
    let token = token_of(&bearer);
    let second = book.mint("run-a", NODE, local()).unwrap();
    let other = book.mint("run-b", NODE, local()).unwrap();

    assert_eq!(book.revoke_run("run-a", "finalized (exited)"), 2);
    assert_eq!(book.revoke_run("run-a", "finalized (exited)"), 0);

    let refusal = book.verify(&token, &local()).unwrap_err();
    let BearerRefusal::Revoked { holder, at, reason } = &refusal else {
        panic!("expected a revoked refusal, got {refusal:?}");
    };
    assert_eq!(holder, "run run-a");
    assert!(at.is_some());
    assert_eq!(reason, "finalized (exited)");
    let message = refusal.to_string();
    assert!(
        message.contains("run run-a finalized (exited) at "),
        "{message}"
    );
    assert!(!message.contains(&token));
    assert!(second.present(second.audience()).is_err());
    assert!(book.verify(&token_of(&other), &local()).is_ok());
}

#[test]
fn finished_runs_leave_no_bearer_in_the_scrub_registry() {
    let book = RunBearerBook::default();
    let registered = || {
        cairn_common::security::registry()
            .metadata()
            .into_iter()
            .filter(|secret| secret.id.as_str().starts_with("run-mcp-bearer:run-churn-"))
            .count()
    };
    let runs: Vec<String> = (0..20).map(|index| format!("run-churn-{index}")).collect();
    for run in &runs {
        book.mint(run, NODE, local()).unwrap();
    }
    assert_eq!(registered(), 20, "a live run's bearer is scrubbed");
    for run in &runs[1..] {
        book.revoke_run(run, "finalized (exited)");
    }
    assert_eq!(registered(), 1);
    book.revoke_run(&runs[0], "finalized (exited)");
    assert_eq!(registered(), 0);
}

#[test]
fn a_run_revoked_before_a_mint_refuses_it() {
    let book = RunBearerBook::default();
    assert_eq!(book.revoke_run("run-empty", "finalized (exited)"), 0);
    assert!(book.run_is_revoked("run-empty"));
    let refusal = book.mint("run-empty", NODE, local()).unwrap_err();
    assert!(
        matches!(&refusal, BearerRefusal::Revoked { holder, reason, .. }
                if holder == "run run-empty" && reason == "finalized (exited)"),
        "{refusal:?}"
    );

    let first = book.mint("run-busy", NODE, local()).unwrap();
    let token = token_of(&first);
    book.revoke_run("run-busy", "finalized (crashed)");
    assert!(book.mint("run-busy", NODE, local()).is_err());
    assert!(matches!(
        book.verify(&token, &local()),
        Err(BearerRefusal::Revoked { .. })
    ));
    assert!(!book.run_is_revoked("run-other"));
    assert!(book.mint("run-other", NODE, local()).is_ok());
}

#[test]
fn a_bearer_this_book_never_minted_is_unknown() {
    let predecessor = RunBearerBook::default();
    let successor = RunBearerBook::default();
    let bearer = predecessor.mint("run-a", NODE, local()).unwrap();
    let refusal = successor.verify(&token_of(&bearer), &local()).unwrap_err();
    assert_eq!(refusal, BearerRefusal::Unknown);
    assert_eq!(
        successor.verify("not-a-token", &local()).unwrap_err(),
        BearerRefusal::Unknown
    );
}

#[test]
fn a_bearer_is_refused_at_a_host_it_was_not_minted_for() {
    let book = RunBearerBook::default();
    let public = audience_for_url("https://orch.tail1234.ts.net/mcp").unwrap();
    let bearer = book.mint("run-a", NODE, public.clone()).unwrap();
    let token = token_of(&bearer);

    assert!(book
        .verify(&token, &audience_for_host("orch.tail1234.ts.net"))
        .is_ok());
    for elsewhere in ["127.0.0.1:3849", "evil.example.com"] {
        let refusal = book
            .verify(&token, &audience_for_host(elsewhere))
            .unwrap_err();
        assert!(
            matches!(refusal, BearerRefusal::Audience { .. }),
            "{elsewhere}: {refusal:?}"
        );
    }
}

#[test]
fn an_expired_bearer_is_refused() {
    let book = RunBearerBook::default();
    let token = "expired-bearer-Wq84Zm19Kd62Lp37".to_string();
    book.mint_token_for_test(
        "run-a",
        NODE,
        local(),
        chrono::Utc::now().timestamp() - 1,
        token.clone(),
    )
    .unwrap();
    let refusal = book.verify(&token, &local()).unwrap_err();
    assert!(
        matches!(&refusal, BearerRefusal::Expired { holder, .. } if holder == "run run-a"),
        "{refusal:?}"
    );
}

#[test]
fn a_pool_bearer_speaks_for_its_server_and_dies_with_it() {
    let book = RunBearerBook::default();
    let pool = book.mint_pool("codex-pool-7", local());
    let run = book.mint("run-a", NODE, local()).unwrap();
    let token = token_of(&pool);

    let verified = book.verify(&token, &local()).unwrap();
    assert_eq!(
        verified.scope,
        BearerScope::CodexPool("codex-pool-7".into())
    );
    assert_eq!(verified.run_id(), None);

    book.revoke_run("codex-pool-7", "finalized (exited)");
    assert!(book.verify(&token, &local()).is_ok());

    assert_eq!(book.revoke_pool("codex-pool-7", "server closed"), 1);
    book.verify(&token, &local()).unwrap_err();
    assert!(book.verify(&token_of(&run), &local()).is_ok());
}

#[test]
fn only_the_windows_stdio_shim_carries_a_bearer_in_its_environment() {
    let book = RunBearerBook::default();
    let stdio = cairn_core::config::mcp_setup::stdio_attachment(
        "/usr/bin/cairn-cmd",
        3849,
        None,
        "dev",
        None,
        "info",
    );
    let bearer = book
        .mint("run-a", NODE, attachment_audience(&stdio).unwrap())
        .unwrap();
    let stdio_credential = mcp_credential_env(&stdio, &bearer).unwrap();
    #[cfg(unix)]
    assert!(
        stdio_credential.is_none(),
        "the stdio shim reaches the lineage socket and carries no credential"
    );
    #[cfg(windows)]
    {
        let (var, value) = stdio_credential.unwrap();
        assert_eq!(var, STDIO_CREDENTIAL_ENV);
        assert_eq!(
            book.verify(&value, &local()).unwrap().run_id(),
            Some("run-a")
        );
    }

    let http = McpServer {
        name: "cairn".to_string(),
        transport: McpTransport::Http {
            url: "http://127.0.0.1:3849/mcp".to_string(),
            bearer_env: Some("FIXTURE_MCP_TOKEN".to_string()),
        },
        required_tools: Vec::new(),
    };
    mcp_credential_env(&http, &bearer).unwrap_err();
}

fn machine_request(tool: &str) -> cairn_core::internal::callback::types::McpCallbackRequest {
    cairn_core::internal::callback::types::McpCallbackRequest {
        tool: tool.into(),
        ..Default::default()
    }
}

#[test]
fn the_machine_credential_claims_no_run_and_reaches_only_its_tools() {
    for tool in RUN_LESS_TOOLS {
        let mut request = machine_request(tool);
        hold_to_machine_credential(&mut request).unwrap();
        assert!(
            request.is_unverified_local(),
            "an admitted request carries the mark that labels and limits it"
        );
    }
    for tool in ["write", "run", "check_run", "read", "read_web", "anything"] {
        hold_to_machine_credential(&mut machine_request(tool)).unwrap_err();
    }

    let mut claiming = machine_request("read_batch");
    claiming.run_id = Some("run-a".into());
    hold_to_machine_credential(&mut claiming).unwrap_err();

    let mut threaded = machine_request("read_batch");
    threaded.thread_id = Some("thread-a".into());
    hold_to_machine_credential(&mut threaded).unwrap();
    assert_eq!(
        threaded.thread_id, None,
        "a run-less caller borrows no thread"
    );

    let mut empty = machine_request("read_batch");
    empty.run_id = Some(String::new());
    hold_to_machine_credential(&mut empty).unwrap();
    assert_eq!(empty.run_id, None);
}

fn write_request(
    target: &str,
    payload: serde_json::Value,
) -> cairn_core::internal::callback::types::McpCallbackRequest {
    let mut request = machine_request("write");
    request.payload = serde_json::json!({
        "changes": [{"target": target, "mode": "append", "payload": payload}]
    });
    request
}

#[test]
fn the_machine_credential_writes_only_a_message() {
    let content = || serde_json::json!({"content": "hello"});
    for target in [
        "cairn://p/cairn/5949/messages",
        "cairn://p/cairn/5949/1/builder/messages",
        "cairn://p/cairn/5949/1/builder/task/review/messages",
        "cairn://p/cairn/t/security/messages",
        "cairn://p/cairn/t/security/task/review/messages",
    ] {
        hold_to_machine_credential(&mut write_request(target, content()))
            .unwrap_or_else(|refusal| panic!("{target}: {refusal}"));
    }
    for target in [
        "cairn://self-rebuild",
        "cairn://p/cairn/messages",
        "cairn://p/cairn/t/security",
        "cairn://p/cairn/t/security/db/messages",
        "file:src/lib.rs",
    ] {
        assert!(
            hold_to_machine_credential(&mut write_request(target, content())).is_err(),
            "{target}"
        );
    }
    let messages = "cairn://p/cairn/5949/1/builder/messages";
    for payload in [
        serde_json::json!({"content": "hello", "escalate": true}),
        serde_json::json!({"content": 1}),
        serde_json::json!({}),
    ] {
        assert!(
            hold_to_machine_credential(&mut write_request(messages, payload.clone())).is_err(),
            "{payload}"
        );
    }
    let mut committing = write_request(messages, content());
    committing.payload["commit_msg"] = "nope".into();
    assert!(hold_to_machine_credential(&mut committing).is_err());

    for payload in [
        serde_json::json!({"machineServices": {"kit/probe": null}}),
        serde_json::json!({"draining": true}),
    ] {
        let mut patching = write_request("cairn://executors/local", payload);
        patching.payload["changes"][0]["mode"] = "patch".into();
        assert!(hold_to_machine_credential(&mut patching).is_err());
        assert!(hold_to_run_less_process(&mut patching).is_err());
    }
}

#[test]
fn a_run_less_process_may_also_ask_for_a_launch_ticket() {
    let ticket = || write_request("cairn://dev/launch-ticket", serde_json::json!({}));
    hold_to_run_less_process(&mut ticket()).unwrap();
    assert!(hold_to_machine_credential(&mut ticket()).is_err());
    assert!(hold_to_run_less_process(&mut write_request(
        "cairn://p/cairn/5949",
        serde_json::json!({"content": "x"})
    ))
    .is_err());
    assert!(hold_to_run_less_process(&mut machine_request("run")).is_err());
}

#[test]
fn a_pool_request_must_name_one_of_its_own_threads() {
    let pools = cairn_core::internal::backends::codex::pool::CodexAppServerPool::default();
    let book = RunBearerBook::default();
    let mut threadless = cairn_core::internal::callback::types::McpCallbackRequest {
        run_id: Some(POOLED_CODEX_RUN_SENTINEL.into()),
        ..Default::default()
    };
    bind_request_to_pool_thread(&pools, &book, &mut threadless, "codex-pool-x").unwrap_err();
    let mut foreign = cairn_core::internal::callback::types::McpCallbackRequest {
        thread_id: Some("thread-elsewhere".into()),
        ..Default::default()
    };
    bind_request_to_pool_thread(&pools, &book, &mut foreign, "codex-pool-x").unwrap_err();
}

fn live_pooled_server() -> (
    std::sync::Arc<cairn_core::internal::backends::codex::pool::CodexAppServerPool>,
    std::sync::Arc<cairn_core::internal::backends::codex::pool::PooledAppServer>,
    crossbeam_channel::Sender<serde_json::Value>,
) {
    let pools = std::sync::Arc::new(
        cairn_core::internal::backends::codex::pool::CodexAppServerPool::default(),
    );
    let (server, stream) =
        cairn_core::internal::backends::codex::pool::testing::live_server(&pools);
    (pools, server, stream)
}

fn pool_thread_request(thread: &str) -> cairn_core::internal::callback::types::McpCallbackRequest {
    cairn_core::internal::callback::types::McpCallbackRequest {
        run_id: Some(POOLED_CODEX_RUN_SENTINEL.into()),
        thread_id: Some(thread.into()),
        ..Default::default()
    }
}

#[test]
fn a_pool_request_is_attributed_to_its_thread_s_run() {
    let (pools, server, _stream) = live_pooled_server();
    let book = RunBearerBook::default();
    let _call = cairn_core::internal::backends::codex::pool::testing::attach_call(
        &server, "thread-a", "run-a", None,
    );

    let mut own = pool_thread_request("thread-a");
    bind_request_to_pool_thread(&pools, &book, &mut own, server.id()).unwrap();
    assert_eq!(own.run_id.as_deref(), Some("run-a"));

    let mut forged = pool_thread_request("thread-a");
    forged.run_id = Some("run-b".into());
    bind_request_to_pool_thread(&pools, &book, &mut forged, server.id()).unwrap_err();

    let mut elsewhere = pool_thread_request("thread-a");
    assert!(
        bind_request_to_pool_thread(&pools, &book, &mut elsewhere, "codex-pool-other").is_err(),
        "a bearer for another server speaks for none of this one's threads"
    );
}

#[test]
fn a_pool_request_for_a_finalized_run_is_refused() {
    let (pools, server, _stream) = live_pooled_server();
    let book = RunBearerBook::default();
    use cairn_core::internal::backends::codex::pool::testing::attach_call;
    let _ended = attach_call(&server, "thread-ended", "run-ended", None);
    let _other = attach_call(&server, "thread-other", "run-other", None);

    book.revoke_run("run-ended", "finalized (exited)");

    let mut late = pool_thread_request("thread-ended");
    bind_request_to_pool_thread(&pools, &book, &mut late, server.id()).unwrap_err();
    assert_eq!(
        late.run_id.as_deref(),
        Some(POOLED_CODEX_RUN_SENTINEL),
        "a refused request attributes nothing"
    );

    let mut neighbour = pool_thread_request("thread-other");
    bind_request_to_pool_thread(&pools, &book, &mut neighbour, server.id()).unwrap();
    assert_eq!(neighbour.run_id.as_deref(), Some("run-other"));
}

#[test]
fn a_pool_request_for_a_released_thread_is_refused() {
    let (pools, server, _stream) = live_pooled_server();
    let book = RunBearerBook::default();
    use cairn_core::internal::backends::codex::pool::testing::attach_call;
    let (released, _notifications) = attach_call(&server, "thread-released", "run-released", None);
    let _other = attach_call(&server, "thread-other", "run-other", None);

    released.release();

    let mut late = pool_thread_request("thread-released");
    bind_request_to_pool_thread(&pools, &book, &mut late, server.id()).unwrap_err();
    let mut neighbour = pool_thread_request("thread-other");
    bind_request_to_pool_thread(&pools, &book, &mut neighbour, server.id()).unwrap();
    assert_eq!(neighbour.run_id.as_deref(), Some("run-other"));
}

#[test]
fn bearers_appear_in_the_lease_inventory_until_revoked() {
    let book = RunBearerBook::default();
    let bearer = book.mint("run-inventory", NODE, local()).unwrap();
    let row = |id: &LeaseId| {
        leases()
            .inventory()
            .into_iter()
            .find(|record| &record.id == id)
            .expect("the bearer's lease is in the inventory")
    };
    let active = row(bearer.lease_id());
    assert_eq!(active.status, "active");
    assert!(active.scope.contains("4804"), "{}", active.scope);

    book.revoke_run("run-inventory", "finalized (exited)");
    let after = leases()
        .inventory()
        .into_iter()
        .find(|record| &record.id == bearer.lease_id());
    assert!(
        after
            .as_ref()
            .is_none_or(|record| record.status == "revoked"),
        "{:?}",
        after.map(|record| record.status)
    );
}

#[test]
fn a_minted_token_is_scrubbed_and_never_debug_printed() {
    let book = RunBearerBook::default();
    let bearer = book.mint("run-a", NODE, local()).unwrap();
    let token = token_of(&bearer);
    let mut sanitizer = Sanitizer::exact();
    let header = format!("Authorization: Bearer {token}");
    let scrubbed = sanitizer.text(&header);
    assert!(!scrubbed.contains(&token), "{scrubbed}");

    let verified = book.verify(&token, &local()).unwrap();
    assert!(!format!("{verified:?}").contains(&token));
}

#[test]
fn audiences_derive_from_hosts_with_or_without_ports() {
    let loopback = LeaseAudience::process(AGENT_MCP_ROLE);
    for host in [
        "127.0.0.1",
        "127.0.0.1:3849",
        "localhost:3849",
        "[::1]:3849",
        "::1",
    ] {
        assert_eq!(audience_for_host(host), loopback, "{host}");
    }
    assert_eq!(
        audience_for_host("Orch.Tail1234.ts.net:443"),
        LeaseAudience::https("orch.tail1234.ts.net")
    );
    assert_eq!(
        audience_for_url("http://127.0.0.1:3849/mcp").unwrap(),
        loopback
    );
    assert!(audience_for_url("not a url").is_err());
}
