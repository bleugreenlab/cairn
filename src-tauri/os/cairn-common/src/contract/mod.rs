mod buckets;
mod events;
mod globals;
mod impact;
mod inference;
mod issues;
mod jobs;
mod metrics;
mod models;
mod nodes;
mod operator;
mod pages;
mod posts;
mod preferences;
mod previews;
mod project_channels;
mod projects;
mod publish;
mod registry;
mod relevant;
mod requests;
mod responses;
mod roadmaps;
mod routes;
mod scratch;
mod search;
mod services;
mod specs;
mod tasks;
mod tenets;
mod tools;
mod types;
mod vcs;
mod workspace;

pub use models::SIGN_IN_PROVIDERS;
pub use nodes::ARTIFACT_PATCH_LABEL;
pub use previews::{PREVIEW_LIVE_RETIRED, PREVIEW_RETIRED_KEYS};
pub use search::{AuthoredSearch, SEARCH_KIND_VALUES};
pub use specs::{BROWSER_ACTIONS, BUG_CATEGORY_VALUES};
pub use types::*;

use cairn_uri::ResourceKind;

pub fn contract_for(kind: ResourceKind) -> Option<&'static ResourceContract> {
    RESOURCE_CONTRACTS
        .iter()
        .find(|contract| contract.kind == kind)
}

pub fn mutation_spec(kind: ResourceKind, mode: ChangeMode) -> Option<&'static MutationSpec> {
    contract_for(kind).and_then(|contract| contract.mutation(mode))
}

pub const RUN_TARGETS: &[RunTargetSpec] = &[
    models::MODELS_DECIDE_RUN_TARGET,
    models::MODELS_EMBED_RUN_TARGET,
    models::MODELS_COMPLETE_RUN_TARGET,
    models::MODELS_IMAGE_RUN_TARGET,
    models::MODELS_SPEAK_RUN_TARGET,
];

pub fn run_target_for(kind: ResourceKind) -> Option<&'static RunTargetSpec> {
    RUN_TARGETS.iter().find(|target| target.kind == kind)
}

pub fn is_operator_gated(kind: ResourceKind, mode: ChangeMode) -> bool {
    contract_for(kind).is_some_and(|contract| {
        contract.mutations.iter().any(|spec| {
            spec.mode == mode && matches!(spec.authority, Authority::OperatorApproval { .. })
        })
    })
}

pub const RESOURCE_CONTRACTS: &[ResourceContract] = &[
    globals::DB_CONTRACT,
    globals::DB_TABLE_CONTRACT,
    globals::DB_ROW_CONTRACT,
    globals::DEV_CONTRACT,
    globals::DEV_DB_CONTRACT,
    globals::DEV_PID_CONTRACT,
    globals::DEV_LAUNCH_TICKET_CONTRACT,
    globals::LOGS_CONTRACT,
    globals::CHANNELS_CONTRACT,
    globals::CHANNELS_PROVIDER_CONTRACT,
    globals::CHANNELS_CONVERSATION_CONTRACT,
    events::PROJECT_EVENT_FEEDBACK_CONTRACT,
    operator::OPERATOR_CONTRACT,
    operator::OPERATOR_TRANSPORT_CONTRACT,
    globals::EXECUTORS_CONTRACT,
    globals::EXECUTOR_CONTRACT,
    globals::EXECUTOR_LEASE_CONTRACT,
    requests::REQUESTS_CONTRACT,
    requests::REQUEST_CONTRACT,
    globals::GRANTS_CONTRACT,
    globals::GRANT_CONTRACT,
    models::MODELS_CONTRACT,
    models::MODELS_CATALOG_CONTRACT,
    models::MODELS_DECIDE_CONTRACT,
    models::MODELS_EMBED_CONTRACT,
    models::MODELS_COMPLETE_CONTRACT,
    models::MODELS_IMAGE_CONTRACT,
    models::MODELS_SPEAK_CONTRACT,
    models::MODELS_ACCOUNTS_CONTRACT,
    models::MODELS_ACCOUNT_CONTRACT,
    models::MODELS_USAGE_CONTRACT,
    models::MODELS_SPEND_CONTRACT,
    models::MODELS_LADDER_CONTRACT,
    models::MODELS_SELECTION_CONTRACT,
    models::MODELS_EMBEDDINGS_CONTRACT,
    models::MODELS_SESSIONS_CONTRACT,
    models::MODELS_SESSION_CONTRACT,
    models::MODELS_CLIENTS_CONTRACT,
    models::MODELS_CLIENT_CONTRACT,
    models::MODELS_CLIENT_MESSAGES_CONTRACT,
    inference::INFERENCE_CONTRACT,
    inference::INFERENCE_PROFILES_CONTRACT,
    inference::INFERENCE_DEPLOYMENTS_CONTRACT,
    inference::INFERENCE_DEPLOYMENT_CONTRACT,
    inference::INFERENCE_POOLS_CONTRACT,
    inference::INFERENCE_REQUESTS_CONTRACT,
    inference::INFERENCE_MODELS_CONTRACT,
    inference::INFERENCE_MODEL_CONTRACT,
    inference::INFERENCE_PROFILE_CONTRACT,
    inference::INFERENCE_VERIFICATIONS_CONTRACT,
    inference::INFERENCE_VERIFICATION_CONTRACT,
    inference::INFERENCE_MODEL_FILES_CONTRACT,
    inference::INFERENCE_POOL_HARDWARE_CONTRACT,
    inference::INFERENCE_FIT_CONTRACT,
    inference::INFERENCE_TEMPLATES_CONTRACT,
    inference::INFERENCE_TEMPLATE_CONTRACT,
    inference::INFERENCE_GENERATIONS_CONTRACT,
    inference::INFERENCE_GENERATION_CONTRACT,
    inference::INFERENCE_RUNS_CONTRACT,
    inference::INFERENCE_RUN_CONTRACT,
    globals::MCP_CONTRACT,
    globals::HELP_CONTRACT,
    search::WEB_SEARCH_CONTRACT,
    search::PROJECT_SEARCH_CONTRACT,
    search::WORKSPACE_SEARCH_CONTRACT,
    search::JOB_SEARCH_CONTRACT,
    search::STORED_SEARCH_CONTRACT,
    search::SEARCHES_CONTRACT,
    search::NODE_SEARCHES_CONTRACT,
    projects::PROJECT_CONTRACT,
    projects::PROJECT_IMAGE_CONTRACT,
    projects::PROJECT_IMAGES_CONTRACT,
    projects::PROJECT_ATTACHMENT_CONTRACT,
    projects::PROJECT_ATTACHMENTS_CONTRACT,
    projects::SETTINGS_CONTRACT,
    projects::SETTINGS_SECTION_CONTRACT,
    projects::PROJECTS_CONTRACT,
    projects::PROJECT_SETTINGS_CONTRACT,
    projects::PROJECT_SETTINGS_SECTION_CONTRACT,
    preferences::PROJECT_PREFERENCES_CONTRACT,
    projects::PROJECT_ISSUES_CONTRACT,
    posts::POSTS_CONTRACT,
    posts::POST_CONTRACT,
    posts::POST_COMMENT_CONTRACT,
    posts::PROJECT_POSTS_CONTRACT,
    tenets::PROJECT_TENETS_CONTRACT,
    tenets::PROJECT_TENET_CONTRACT,
    projects::PROJECT_ALL_CONTRACT,
    pages::PROJECT_PAGES_CONTRACT,
    pages::NODE_PAGES_CONTRACT,
    pages::NODE_PAGE_CONTRACT,
    pages::NODE_PAGE_LOG_CONTRACT,
    posts::HOME_FEED_CONTRACT,
    projects::PROJECT_CODEMAP_CONTRACT,
    impact::PROJECT_IMPACT_CONTRACT,
    projects::PROJECT_QUEUE_CONTRACT,
    projects::PROJECT_MAP_CONTRACT,
    projects::PROJECT_HOME_CONTRACT,
    projects::PROJECT_HEADLINES_CONTRACT,
    projects::PROJECT_NOTICES_CONTRACT,
    projects::PROJECT_CHECK_RESULTS_CONTRACT,
    projects::PROJECT_CHECK_OBSERVATION_CONTRACT,
    projects::PROJECT_CHECK_REQUEST_CONTRACT,
    projects::PROJECT_REQUEST_CONTRACT,
    vcs::PROJECT_VCS_DIFF_CONTRACT,
    vcs::PROJECT_VCS_ANCESTRY_CONTRACT,
    vcs::PROJECT_VCS_LOG_CONTRACT,
    vcs::PROJECT_VCS_BLAME_CONTRACT,
    projects::PROJECT_MESSAGES_CONTRACT,
    projects::PROJECT_MESSAGE_CONTRACT,
    projects::PROJECT_TERMINAL_CONTRACT,
    projects::EXECUTION_OUTPUT_CONTRACT,
    projects::PROJECT_BROWSER_CONTRACT,
    projects::PROJECT_BROWSER_NETWORK_REQUEST_CONTRACT,
    previews::PROJECT_PREVIEWS_CONTRACT,
    previews::ISSUE_PREVIEW_CONTRACT,
    previews::NODE_PREVIEW_CONTRACT,
    projects::PROJECT_PULL_REQUESTS_CONTRACT,
    metrics::PROJECT_METRICS_CONTRACT,
    metrics::PROJECT_METRIC_CONTRACT,
    metrics::THREAD_METRICS_CONTRACT,
    metrics::NODE_METRICS_CONTRACT,
    roadmaps::PROJECT_ROADMAPS_CONTRACT,
    roadmaps::PROJECT_ROADMAP_CONTRACT,
    project_channels::PROJECT_CHANNELS_CONTRACT,
    project_channels::PROJECT_LINEAR_CHANNEL_CONTRACT,
    project_channels::PROJECT_LINEAR_SESSION_CONTRACT,
    issues::ISSUE_CONTRACT,
    issues::PROJECT_THREADS_CONTRACT,
    issues::THREAD_CONTRACT,
    issues::THREAD_CHILDREN_CONTRACT,
    issues::THREAD_QUEUE_CONTRACT,
    issues::THREAD_DB_CONTRACT,
    issues::THREAD_DB_SCHEMA_CONTRACT,
    issues::THREAD_DB_TABLE_CONTRACT,
    issues::THREAD_DB_ROW_CONTRACT,
    issues::CHANGED_CONTRACT,
    issues::ISSUE_EXECUTIONS_CONTRACT,
    issues::ISSUE_EXECUTION_CONTRACT,
    issues::ISSUE_MESSAGES_CONTRACT,
    issues::ISSUE_COMMENTS_CONTRACT,
    issues::ISSUE_COMMENT_CONTRACT,
    nodes::NODE_CONTRACT,
    nodes::NODE_MESSAGES_CONTRACT,
    nodes::NODE_PROGRESS_CONTRACT,
    nodes::NODE_CHAT_CONTRACT,
    nodes::NODE_CHAT_RAW_CONTRACT,
    nodes::NODE_CHAT_TURN_CONTRACT,
    nodes::NODE_CHAT_EVENT_CONTRACT,
    nodes::NODE_ARTIFACT_CONTRACT,
    nodes::NODE_DIFF_CONTRACT,
    impact::NODE_IMPACT_CONTRACT,
    relevant::NODE_RELEVANT_CONTRACT,
    nodes::NODE_REBASE_CONTRACT,
    nodes::NODE_UPSTREAM_SYNC_CONTRACT,
    nodes::NODE_TERMINAL_CONTRACT,
    nodes::NODE_REPL_CONTRACT,
    nodes::NODE_BROWSER_CONTRACT,
    nodes::NODE_BROWSER_NETWORK_REQUEST_CONTRACT,
    tasks::TASK_TERMINAL_CONTRACT,
    tasks::TASK_BROWSER_CONTRACT,
    tasks::TASK_BROWSER_NETWORK_REQUEST_CONTRACT,
    tasks::TASK_CONTRACT,
    tasks::TASK_MESSAGES_CONTRACT,
    tasks::TASK_CHAT_CONTRACT,
    tasks::TASK_CHAT_RAW_CONTRACT,
    tasks::TASK_CHAT_TURN_CONTRACT,
    tasks::TASK_CHAT_EVENT_CONTRACT,
    tasks::TASK_ARTIFACT_CONTRACT,
    jobs::JOB_TODOS_CONTRACT,
    jobs::NODE_CHECKS_CONTRACT,
    jobs::NODE_CHECK_REQUESTS_CONTRACT,
    jobs::NODE_BATCHES_CONTRACT,
    jobs::NODE_BATCH_CONTRACT,
    jobs::TASK_BATCHES_CONTRACT,
    jobs::TASK_BATCH_CONTRACT,
    jobs::NODE_CALLS_CONTRACT,
    jobs::NODE_CALL_CONTRACT,
    jobs::TASK_CALLS_CONTRACT,
    jobs::TASK_CALL_CONTRACT,
    jobs::NODE_WRITE_CONTRACT,
    jobs::TASK_WRITE_CONTRACT,
    jobs::TASK_CHECKS_CONTRACT,
    jobs::TASK_CHECK_REQUESTS_CONTRACT,
    jobs::NODE_WAKES_CONTRACT,
    jobs::NODE_TASKS_CONTRACT,
    jobs::NODE_AGENT_CALLS_CONTRACT,
    jobs::NODE_QUESTIONS_CONTRACT,
    jobs::NODE_QUESTION_CONTRACT,
    jobs::THREAD_QUESTIONS_CONTRACT,
    jobs::THREAD_QUESTION_CONTRACT,
    jobs::NODE_PERMISSIONS_CONTRACT,
    jobs::NODE_PERMISSION_CONTRACT,
    jobs::TASK_PERMISSIONS_CONTRACT,
    jobs::TASK_PERMISSION_CONTRACT,
    jobs::TASK_QUESTIONS_CONTRACT,
    jobs::TASK_QUESTION_CONTRACT,
    workspace::BUG_CONTRACT,
    workspace::REBUILDS_CONTRACT,
    workspace::REBUILD_CONTRACT,
    workspace::REPORTERS_CONTRACT,
    workspace::REPORTER_CONTRACT,
    workspace::PACKS_CONTRACT,
    workspace::PACK_CONTRACT,
    workspace::PACK_ITEM_CONTRACT,
    workspace::SKILLS_CONTRACT,
    workspace::SKILL_CONTRACT,
    workspace::PROJECT_SKILLS_CONTRACT,
    workspace::PROJECT_SKILL_CONTRACT,
    workspace::PROJECT_REFERENCES_CONTRACT,
    workspace::PROJECT_REFERENCE_CONTRACT,
    workspace::LABELS_CONTRACT,
    workspace::LABEL_CONTRACT,
    workspace::NODE_SYMBOLS_CONTRACT,
    workspace::PROJECT_SYMBOLS_CONTRACT,
    workspace::NODE_ERAS_CONTRACT,
    workspace::NODE_ERA_CONTRACT,
    registry::WORKFLOWS_CONTRACT,
    registry::WORKFLOW_CONTRACT,
    registry::PROJECT_WORKFLOWS_CONTRACT,
    registry::PROJECT_WORKFLOW_CONTRACT,
    services::PROJECT_SERVICES_CONTRACT,
    services::PROJECT_SERVICE_CONTRACT,
    services::PROJECT_SERVICE_STATUS_CONTRACT,
    services::PROJECT_SERVICE_LOG_CONTRACT,
    publish::PROJECT_PUBLISH_CONTRACT,
    publish::PROJECT_PUBLICATION_CONTRACT,
    publish::PROJECT_PUBLICATION_LEG_LOG_CONTRACT,
    services::THREAD_SERVICES_CONTRACT,
    tools::THREAD_TOOLS_CONTRACT,
    tools::THREAD_TOOL_CONTRACT,
    tools::NODE_TOOLS_CONTRACT,
    tools::NODE_TOOL_CONTRACT,
    services::THREAD_SERVICE_CONTRACT,
    services::THREAD_SERVICE_STATUS_CONTRACT,
    services::THREAD_SERVICE_LOG_CONTRACT,
    buckets::THREAD_BUCKETS_CONTRACT,
    buckets::THREAD_BUCKET_CONTRACT,
    scratch::NODE_SCRATCH_CONTRACT,
    scratch::THREAD_SCRATCH_CONTRACT,
    routes::ROUTES_CONTRACT,
    routes::ROUTE_CONTRACT,
    routes::ROUTE_HISTORY_CONTRACT,
    routes::ROUTE_HISTORY_ENTRY_CONTRACT,
    routes::PROJECT_ROUTES_CONTRACT,
    routes::PROJECT_ROUTE_CONTRACT,
    routes::PROJECT_ROUTE_HISTORY_CONTRACT,
    routes::PROJECT_ROUTE_HISTORY_ENTRY_CONTRACT,
    events::PROJECT_EVENTS_CONTRACT,
    events::PROJECT_EVENT_CONTRACT,
    events::PROJECT_EVENT_ENDPOINTS_CONTRACT,
    events::PROJECT_EVENT_ENDPOINT_CONTRACT,
    events::PROJECT_EVENT_DELIVERY_CONTRACT,
    events::WORKSPACE_EVENTS_CONTRACT,
    events::WORKSPACE_EVENT_CONTRACT,
    responses::RESPONSES_CONTRACT,
    responses::RESPONSE_CONTRACT,
    responses::RESPONSE_HISTORY_CONTRACT,
    responses::RESPONSE_HISTORY_ENTRY_CONTRACT,
    responses::PROJECT_RESPONSES_CONTRACT,
    responses::PROJECT_RESPONSE_CONTRACT,
    responses::PROJECT_RESPONSE_HISTORY_CONTRACT,
    responses::PROJECT_RESPONSE_HISTORY_ENTRY_CONTRACT,
    registry::AGENTS_CONTRACT,
    registry::AGENT_CONTRACT,
    registry::PROJECT_AGENTS_CONTRACT,
    registry::PROJECT_AGENT_CONTRACT,
    registry::ADDONS_CONTRACT,
    registry::ADDON_CONTRACT,
    registry::PROJECT_ADDONS_CONTRACT,
    registry::PROJECT_ADDON_CONTRACT,
    registry::ACTIONS_CONTRACT,
    registry::ACTION_CONTRACT,
    registry::PROJECT_ACTIONS_CONTRACT,
    registry::PROJECT_ACTION_CONTRACT,
];

#[cfg(test)]
mod tests {
    use super::specs::SUBAGENT_TYPE;
    use super::*;

    #[test]
    fn every_run_target_example_is_a_run_of_its_own_uri_naming_its_required_keys() {
        for target in RUN_TARGETS {
            let contract = contract_for(target.kind).expect("a run target is a contract kind");
            assert!(
                target.example.starts_with("run(")
                    && target
                        .example
                        .contains(&format!("target:\"{}\"", contract.uri_template)),
                "{:?}: {}",
                target.kind,
                target.example
            );
            for key in target.required {
                assert!(
                    target.example.contains(&format!("{}:", key.key)),
                    "{:?} example must name `{}`: {}",
                    target.kind,
                    key.key,
                    target.example
                );
            }
            assert_eq!(
                RUN_TARGETS.iter().filter(|t| t.kind == target.kind).count(),
                1
            );
        }
    }

    #[test]
    fn message_append_affordances_share_the_direct_option_keys() {
        let append_keys = |kind| {
            let spec = contract_for(kind)
                .unwrap()
                .mutations
                .iter()
                .find(|spec| spec.mode == ChangeMode::Append)
                .unwrap();
            (
                spec.required.iter().map(|key| key.key).collect::<Vec<_>>(),
                spec.optional.iter().map(|key| key.key).collect::<Vec<_>>(),
            )
        };
        let node = append_keys(ResourceKind::NodeMessages);
        assert_eq!(node.1, vec!["urgency", "escalate", "cc"]);
        for kind in [
            ResourceKind::IssueMessages,
            ResourceKind::ProjectMessages,
            ResourceKind::TaskMessages,
            ResourceKind::Node,
            ResourceKind::Task,
            ResourceKind::Thread,
        ] {
            assert_eq!(append_keys(kind), node, "{kind:?}");
        }
    }

    #[test]
    fn authority_clauses_live_in_the_field() {
        for contract in RESOURCE_CONTRACTS {
            for spec in contract.mutations {
                assert!(
                    !spec.label.contains(OPERATOR_WAIT_CLAUSE)
                        && !spec.label.ends_with("(proposing thread only)"),
                    "{:?} {:?} carries its authority in its label: {}",
                    contract.kind,
                    spec.mode,
                    spec.label
                );
                if let Authority::OperatorApproval { when, .. } = spec.authority {
                    assert!(
                        when.starts_with([',', ';', '.']),
                        "{:?} {:?}: `when` must continue the label: {when}",
                        contract.kind,
                        spec.mode
                    );
                }
            }
        }
    }

    #[test]
    fn every_kind_has_exactly_one_contract() {
        for kind in ResourceKind::ALL {
            let matches = RESOURCE_CONTRACTS
                .iter()
                .filter(|c| c.kind == *kind)
                .count();
            assert_eq!(matches, 1, "kind {:?} must have exactly one contract", kind);
        }
        assert_eq!(RESOURCE_CONTRACTS.len(), ResourceKind::ALL.len());
    }

    #[test]
    fn every_library_mutation_declares_the_layer_it_writes() {
        use ResourceKind as K;
        for kind in [
            K::Agents,
            K::Agent,
            K::ProjectAgents,
            K::ProjectAgent,
            K::Addons,
            K::Addon,
            K::ProjectAddons,
            K::ProjectAddon,
            K::Skills,
            K::Skill,
            K::ProjectSkills,
            K::ProjectSkill,
            K::Responses,
            K::Response,
            K::ProjectResponses,
            K::ProjectResponse,
            K::Routes,
            K::Route,
            K::ProjectRoutes,
            K::ProjectRoute,
        ] {
            let contract = RESOURCE_CONTRACTS
                .iter()
                .find(|contract| contract.kind == kind)
                .unwrap();
            assert!(!contract.mutations.is_empty(), "{kind:?}");
            for spec in contract.mutations {
                assert!(spec.accepts_key("layer"), "{kind:?} {:?}", spec.mode);
            }
        }
    }

    #[test]
    fn every_mutation_example_names_its_required_keys() {
        for contract in RESOURCE_CONTRACTS {
            for spec in contract.mutations {
                for req in spec.required {
                    let present = spec.example.contains(req.key)
                        || req.aliases.iter().any(|a| spec.example.contains(a));
                    assert!(
                        present,
                        "{:?} {:?} example must name required key `{}`: {}",
                        contract.kind, spec.mode, req.key, spec.example
                    );
                }
            }
        }
    }

    fn first_payload_keys(example: &str) -> Vec<String> {
        let Some((_, payload)) = example.split_once("payload:{") else {
            return Vec::new();
        };
        let mut keys = Vec::new();
        let mut depth = 1usize;
        let mut in_string = false;
        let mut escaped = false;
        let mut token = String::new();
        let mut expecting_key = true;
        for c in payload.chars() {
            if in_string {
                if escaped {
                    escaped = false;
                } else if c == '\\' {
                    escaped = true;
                } else if c == '"' {
                    in_string = false;
                } else if expecting_key && depth == 1 {
                    token.push(c);
                }
                continue;
            }
            match c {
                '"' => in_string = true,
                '{' | '[' => depth += 1,
                '}' | ']' => {
                    depth -= 1;
                    if depth == 0 {
                        break;
                    }
                }
                ':' if depth == 1 && expecting_key => {
                    let key = token.trim().to_string();
                    if !key.is_empty() {
                        keys.push(key);
                    }
                    token.clear();
                    expecting_key = false;
                }
                ',' if depth == 1 => {
                    token.clear();
                    expecting_key = true;
                }
                _ if expecting_key && depth == 1 => token.push(c),
                _ => {}
            }
        }
        keys
    }

    #[test]
    fn example_keys_belong_to_the_primary_mutation() {
        assert_eq!(
            first_payload_keys(
                r#"write({changes:[{payload:{title:"雪 \" }",pr:{body:"..."},unknown:true}},{payload:{old_string:"old",new_string:"new"}}]})"#
            ),
            ["title", "pr", "unknown"]
        );
    }

    #[test]
    fn every_example_key_is_a_declared_key() {
        for contract in RESOURCE_CONTRACTS {
            if payload_keys_are_schema_resolved(contract.kind)
                && !matches!(
                    contract.kind,
                    ResourceKind::NodeArtifact | ResourceKind::TaskArtifact
                )
            {
                continue;
            }
            for spec in contract.mutations {
                for example in spec.example.split(" | ") {
                    for key in first_payload_keys(example) {
                        assert!(
                            spec.accepts_key(&key),
                            "{:?} {} example advertises `{key}`, which the mutation does not accept: {}",
                            contract.kind,
                            spec.label,
                            spec.example
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn every_presented_cross_action_uses_keys_its_target_accepts() {
        for contract in RESOURCE_CONTRACTS {
            for cross in contract.cross_actions {
                let Some(presentation) = cross.presentation else {
                    continue;
                };
                let spec = mutation_spec(cross.kind, cross.mode).expect("a declared mutation");
                for key in presentation.keys {
                    assert!(spec.accepts_key(key), "{}: `{key}`", cross.label);
                }
                for example in presentation.example.split(" | ") {
                    for key in first_payload_keys(example) {
                        assert!(
                            presentation.keys.contains(&key.as_str()),
                            "{}: example uses unlisted `{key}`",
                            cross.label
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn key_spec_satisfied_by_alias() {
        assert!(SUBAGENT_TYPE.satisfied_by(["subagent_type"].into_iter()));
        assert!(SUBAGENT_TYPE.satisfied_by(["subagentType"].into_iter()));
        assert!(!SUBAGENT_TYPE.satisfied_by(["prompt"].into_iter()));
    }
}
