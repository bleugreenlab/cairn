mod tests {
    use cairn_common::authorization::{
        AuthorityAction, AuthorityAudience, AuthorityLifetimeKind, AuthorityMutation,
        AuthorityPlace, AuthorityPrincipal, AuthorityReason, AuthorityRequest, AuthorityScope,
        ToolKind,
    };
    use cairn_core::internal::authorization::authority_prompt::testing::{
        grant_error, response_is_allow,
    };
    use cairn_core::internal::authorization::authority_prompt::*;
    use cairn_core::internal::authorization::permission::parse_crossing_detail;
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use std::collections::BTreeMap;
    fn detail() -> AuthorityPromptDetail {
        AuthorityPromptDetail {
            queue_move_ask: false,
            queue_move_owner: None,
            kind: AUTHORITY_KIND.to_string(),
            verb: "write".to_string(),
            act: None,
            authority: AuthorityRequest::new(
                AuthorityScope::new(
                    AuthorityPlace::Tool {
                        workspace_id: "default".to_string(),
                        kind: ToolKind::McpServer,
                        canonical_name: "linear".to_string(),
                    },
                    AuthorityAction::Write,
                ),
                AuthorityMutation::Create,
                "install workspace MCP server 'linear'".to_string(),
            ),
            reason: AuthorityReason::WorkspaceToolCapability,
            principal: AuthorityPrincipal::default(),
            audience: AuthorityAudience::workspace("default"),
            request: McpCallbackRequest::default(),
            minted: BTreeMap::new(),
        }
    }

    fn bucket_card(
        issue_resolved: bool,
    ) -> (
        AuthorityPromptDetail,
        cairn_common::standing_grant::HolderFacts,
    ) {
        use cairn_common::bucket_place::{BucketAct, BucketPlace};
        use cairn_common::standing_grant::{HolderFacts, HolderIssue, ParentThread};
        let facts = HolderFacts {
            project_id: "p".into(),
            run_id: "r-node".into(),
            thread_id: None,
            issue: Some(HolderIssue {
                issue_id: "i-9612".into(),
                resolved: issue_resolved,
                parent_thread: Some(ParentThread {
                    thread_id: "t-ui".into(),
                    active: true,
                }),
            }),
        };
        let place = BucketPlace::new("p", "t-storage", "b", vec!["runs".into()]).unwrap();
        let request =
            AuthorityRequest::bucket(&place, BucketAct::Read, facts.clone(), "read".into())
                .unwrap();
        let detail = AuthorityPromptDetail::new(
            "read",
            &request,
            AuthorityReason::BucketAccess,
            AuthorityPrincipal::default(),
            AuthorityAudience::workspace("default"),
            McpCallbackRequest::default(),
        );
        (detail, facts)
    }

    #[test]
    fn a_bucket_answer_mints_the_frozen_set_or_nothing_once_the_holder_drifted() {
        let (card, facts) = bucket_card(false);
        let standing = AuthorityLifetimeKind::Standing;
        let frozen = card.minted.get(&standing).cloned().unwrap();
        assert!(matches!(
            frozen.holder(),
            Some(cairn_common::standing_grant::GrantHolder::Issue { issue_id, under_thread: None, .. })
                if issue_id == "i-9612"
        ));
        assert_eq!(
            card.minted_for_answer(Some(facts.clone()), standing)
                .unwrap(),
            Some(frozen)
        );
        let (_, resolved) = bucket_card(true);
        assert_eq!(
            card.minted_for_answer(Some(resolved), standing)
                .unwrap_err(),
            HOLDER_DRIFT_REFUSAL
        );
        let parsed = parse_authority_detail(&serde_json::to_string(&card).unwrap()).unwrap();
        assert_eq!(parsed.minted, card.minted);
        assert_eq!(detail().minted_for_answer(None, standing).unwrap(), None);
    }

    #[test]
    fn authority_detail_round_trips_and_carries_its_scope() {
        let json = serde_json::to_string(&detail()).unwrap();
        let parsed = parse_authority_detail(&json).expect("parses as authority");
        assert_eq!(
            parsed.scope_shorthand(),
            "workspace/default/tool/mcp/linear:write"
        );
        assert_eq!(parsed.reason, AuthorityReason::WorkspaceToolCapability);
    }
    #[test]
    fn an_authority_request_never_parses_as_a_fence_crossing() {
        let json = serde_json::to_string(&detail()).unwrap();
        assert!(parse_crossing_detail(&json).is_none());
    }
    #[test]
    fn a_fence_crossing_never_parses_as_an_authority_request() {
        let crossing = serde_json::json!({
            "kind": "external_host_write",
            "verb": "write",
            "descriptor": "/etc/hosts",
            "summary": "write an external host path: /etc/hosts",
            "request": McpCallbackRequest::default(),
        })
        .to_string();
        assert!(parse_authority_detail(&crossing).is_none());
    }
    #[test]
    fn an_allow_whose_grant_failed_to_persist_is_not_read_as_an_allow() {
        let ordinary = serde_json::json!({"behavior": "allow"}).to_string();
        assert!(response_is_allow(&ordinary));
        assert!(grant_error(&ordinary).is_none());

        let failed = serde_json::json!({
            "behavior": "allow",
            "grantError": "could not record authority grant: disk full",
        })
        .to_string();
        assert!(response_is_allow(&failed));
        assert_eq!(
            grant_error(&failed).as_deref(),
            Some("could not record authority grant: disk full")
        );
    }
}
