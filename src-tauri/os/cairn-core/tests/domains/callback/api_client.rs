mod tests {
    use cairn_common::protocol::ApiClientOrigin;
    use cairn_core::internal::callback::api_client::*;
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_core::internal::orchestrator::served_api::clients;
    use cairn_db::storage::served_api::ServedApiClient;

    fn origin_named(label: &str) -> ApiClientOrigin {
        let client = ServedApiClient {
            id: "cli_00aa".into(),
            workspace_id: "default".into(),
            name: label.into(),
            key_hash: clients::key_hash("k"),
            key_hint: None,
            source: "minted".into(),
            created_at: 1,
            revoked_at: None,
            revoked_by: None,
        };
        origin(&client).unwrap()
    }

    #[test]
    fn the_client_profile_is_pinned() {
        assert_eq!(
            CLIENT_TOOLS,
            [
                "read_batch",
                "search",
                "read_resource",
                "read_issue_resource",
                "watch",
                "write"
            ]
        );
        assert_eq!(FORBIDDEN_MESSAGE_KEYS, ["cc", "escalate", "urgency"]);
        for storage in [
            "cairn://db",
            "cairn://db?sql=SELECT 1",
            "cairn://db/messages",
            "cairn://dev/db",
            "cairn://p/cairn/t/general/db",
            "cairn://p/cairn/t/general/db/journal?sql=SELECT 1",
        ] {
            assert!(is_database_read(storage), "{storage}");
        }
        for rendered in ["cairn://p/cairn/8011", "cairn://p/cairn/t/general/messages"] {
            assert!(!is_database_read(rendered), "{rendered}");
        }
    }

    #[test]
    fn the_run_less_allowlist_is_pinned() {
        assert_eq!(
            cairn_core_base::callback_binding::RUN_LESS_TOOLS,
            [
                "read_batch",
                "search",
                "read_resource",
                "read_issue_resource",
                "watch",
                "process_info"
            ]
        );
    }

    #[test]
    fn a_clients_refusals_say_what_it_is_and_what_to_do() {
        let origin = origin_named("dig");
        assert_eq!(
            outside_profile(&origin, "none", "`run` call", NOTHING_RAN),
            "Refused: client dig (cairn://models/clients/cli_00aa) is an enrolled outside agent. \
             Its grants (none) let it read rendered cairn:// resources, watch, and append \
             {content} to a /messages collection; this `run` call is none of those, and no grant \
             can widen a client past them. Nothing ran. To get work done, message the thread \
             that owns it; that thread decides what becomes work."
        );
        assert_eq!(
            forbidden_key("cc"),
            "Refused: `cc` is not part of a client's message grant; send one message per \
             recipient. This item did not apply."
        );
        assert!(forbidden_key("urgency").contains("arrive at the default urgency"));
        assert_eq!(
            deictic(&origin, "cairn:@/issues", true),
            "Refused: client dig has no home node; use the canonical cairn://p/... address \
             instead of cairn:@/…. This item did not apply."
        );
        assert!(
            grant_missing(&origin, &clients::messages_scope(), ITEM_NOT_APPLIED)
                .contains("holds no grant for workspace/default/messages:write, so it cannot post")
        );
        assert!(grant_missing(&origin, &clients::read_scope(), NOTHING_RAN)
            .contains("workspace/default:read, so it cannot read or watch"));
        let mut request = McpCallbackRequest::default();
        bind(&mut request, origin);
        assert_eq!(
            read_target_refusal(&request, "cairn://db?sql=SELECT 1").as_deref(),
            Some(DB_READ_REFUSAL)
        );
        assert!(read_target_refusal(&request, "cairn:~/todos")
            .unwrap()
            .ends_with("instead of cairn:~/…."));
        assert!(read_target_refusal(&request, "cairn://p/cairn/8011").is_none());
    }
}
