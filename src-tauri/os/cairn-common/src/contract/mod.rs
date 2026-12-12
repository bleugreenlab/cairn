//! Single-source resource contract table.
//!
//! Every Cairn resource is described once here: its URI template, read-side
//! description and query projections, and its supported `write` mutations
//! (mode + required/optional payload keys + a copy-paste example). Every other
//! surface — the MCP `write` dispatcher's gate, the affordance blocks rendered
//! on read, and the advertised resource templates — is a projection of this
//! table.
//!
//! Adding a mutable resource is two edits: a table entry here and a dispatch
//! arm in `cairn-resources`. The `contract_mutations_all_have_dispatch_arms` parity
//! test in `cairn-resources` (`mutations/dispatch.rs`) pins the two
//! together so neither can drift without failing CI — it must live there, not
//! here, because `cairn-common` cannot see `CairnResource` or the dispatcher.

/// A mutation label ending in [`OPERATOR_WAIT_CLAUSE`]: the label names what
/// waits ("..., which" or "...; catch-up-mode"), the clause says how. One
/// spelling for every gated action, so an agent learns it once.
///
/// A label built here belongs in [`OPERATOR_GATED_MUTATIONS`], and the table's
/// tests refuse either without the other.
macro_rules! operator_gated {
    ($subject:literal) => {
        concat!(
            $subject,
            " waits for the operator's approval (unless a grant already covers it), suspending your turn until they answer"
        )
    };
    ($subject:literal, $after:literal) => {
        concat!(operator_gated!($subject), $after)
    };
}

mod camps;
mod events;
mod globals;
mod inference;
mod issues;
mod jobs;
mod metrics;
mod models;
mod nodes;
mod operator;
mod pages;
mod posts;
mod previews;
mod projects;
mod publish;
mod registry;
mod requests;
mod responses;
mod routes;
mod search;
mod services;
mod specs;
mod tasks;
mod tenets;
mod types;
mod vcs;
mod workspace;

pub use nodes::ARTIFACT_PATCH_LABEL;
pub use search::SEARCH_KIND_VALUES;
pub use specs::BROWSER_ACTIONS;
pub use types::*;

use cairn_uri::ResourceKind;

/// Look up the contract for a kind.
pub fn contract_for(kind: ResourceKind) -> Option<&'static ResourceContract> {
    RESOURCE_CONTRACTS
        .iter()
        .find(|contract| contract.kind == kind)
}

/// Look up the mutation spec for a `(kind, mode)` pair. `None` means the
/// dispatcher must reject the mutation.
pub fn mutation_spec(kind: ResourceKind, mode: ChangeMode) -> Option<&'static MutationSpec> {
    contract_for(kind).and_then(|contract| contract.mutation(mode))
}

/// Every resource that is also a `run` target, with the named arguments it
/// takes. Rendered into the kind's affordance actions and into `cairn://help`.
/// `cairn-core`'s `every_run_target_resolves_to_its_own_spec` pins each entry
/// to a run-dispatch arm, as `contract_mutations_all_have_dispatch_arms` pins
/// mutations.
pub const RUN_TARGETS: &[RunTargetSpec] = &[
    models::MODELS_DECIDE_RUN_TARGET,
    models::MODELS_EMBED_RUN_TARGET,
    models::MODELS_COMPLETE_RUN_TARGET,
    models::MODELS_IMAGE_RUN_TARGET,
    models::MODELS_SPEAK_RUN_TARGET,
];

/// The run target `kind` is, if it is one.
pub fn run_target_for(kind: ResourceKind) -> Option<&'static RunTargetSpec> {
    RUN_TARGETS.iter().find(|target| target.kind == kind)
}

/// What a gated action's label says about the wait, word for word.
pub const OPERATOR_WAIT_CLAUSE: &str = operator_gated!("");

/// Every `(kind, mode)` whose `write` can cross a named authority boundary
/// (`cairn-resources`' `item_authorities`). Without a covering grant the write
/// raises an operator card and the calling turn is suspended until it is
/// answered, so the action's label says so through `operator_gated!`.
///
/// A mode is listed when any payload of it can ask; the label names which.
/// `item_authorities` asserts (in debug builds) that every request it raises
/// targets an entry here, and the tests below that each entry's label carries
/// the clause.
pub const OPERATOR_GATED_MUTATIONS: &[(ResourceKind, ChangeMode)] = &[
    (ResourceKind::Settings, ChangeMode::Patch),
    (ResourceKind::Mcp, ChangeMode::Create),
    (ResourceKind::Mcp, ChangeMode::Patch),
    (ResourceKind::Mcp, ChangeMode::Delete),
    (ResourceKind::ProjectQueue, ChangeMode::Patch),
    (ResourceKind::NodeRebase, ChangeMode::Patch),
    (ResourceKind::Executor, ChangeMode::Patch),
    (ResourceKind::ModelsAccounts, ChangeMode::Append),
    (ResourceKind::ModelsAccounts, ChangeMode::Patch),
    (ResourceKind::ModelsAccount, ChangeMode::Patch),
    (ResourceKind::ModelsClients, ChangeMode::Append),
    (ResourceKind::ModelsClient, ChangeMode::Patch),
    (ResourceKind::ProjectAttachment, ChangeMode::Delete),
    (ResourceKind::ProjectImage, ChangeMode::Delete),
    (ResourceKind::Inference, ChangeMode::Replace),
    (ResourceKind::Inference, ChangeMode::Patch),
    (ResourceKind::InferenceModels, ChangeMode::Append),
    (ResourceKind::InferenceModel, ChangeMode::Patch),
    (ResourceKind::InferenceModel, ChangeMode::Delete),
    (ResourceKind::InferenceProfiles, ChangeMode::Append),
];

/// Whether a write of `mode` to `kind` can wait for the operator.
pub fn is_operator_gated(kind: ResourceKind, mode: ChangeMode) -> bool {
    OPERATOR_GATED_MUTATIONS
        .iter()
        .any(|&(gated_kind, gated_mode)| gated_kind == kind && gated_mode == mode)
}

// ============================================================================
// The table
// ============================================================================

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
    operator::OPERATOR_MESSAGE_CONTRACT,
    globals::EXECUTORS_CONTRACT,
    globals::EXECUTOR_CONTRACT,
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
    globals::WEB_SEARCH_CONTRACT,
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
    projects::PROJECTS_CONTRACT,
    projects::PROJECT_SETTINGS_CONTRACT,
    projects::PROJECT_ISSUES_CONTRACT,
    posts::POSTS_CONTRACT,
    posts::POST_CONTRACT,
    posts::POST_COMMENT_CONTRACT,
    posts::PROJECT_POSTS_CONTRACT,
    tenets::PROJECT_TENETS_CONTRACT,
    tenets::PROJECT_TENET_CONTRACT,
    camps::PROJECT_CAMPS_CONTRACT,
    camps::PROJECT_CAMP_CONTRACT,
    camps::PROJECT_CAMP_MEMBERS_CONTRACT,
    camps::PROJECT_CAMP_POSTS_CONTRACT,
    pages::PROJECT_PAGES_CONTRACT,
    pages::NODE_PAGES_CONTRACT,
    pages::NODE_PAGE_CONTRACT,
    pages::NODE_PAGE_LOG_CONTRACT,
    posts::HOME_FEED_CONTRACT,
    projects::PROJECT_CODEMAP_CONTRACT,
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
    projects::PROJECT_BROWSER_CONTRACT,
    projects::PROJECT_BROWSER_NETWORK_REQUEST_CONTRACT,
    previews::PROJECT_PREVIEWS_CONTRACT,
    previews::ISSUE_PREVIEW_CONTRACT,
    previews::NODE_PREVIEW_CONTRACT,
    metrics::PROJECT_METRICS_CONTRACT,
    metrics::PROJECT_METRIC_CONTRACT,
    metrics::THREAD_METRICS_CONTRACT,
    metrics::NODE_METRICS_CONTRACT,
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
    nodes::NODE_REBASE_CONTRACT,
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
    jobs::NODE_WRITE_CONTRACT,
    jobs::TASK_WRITE_CONTRACT,
    jobs::TASK_CHECKS_CONTRACT,
    jobs::TASK_CHECK_REQUESTS_CONTRACT,
    jobs::NODE_WAKES_CONTRACT,
    jobs::NODE_TASKS_CONTRACT,
    jobs::NODE_CALLS_CONTRACT,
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
    registry::RECIPES_CONTRACT,
    registry::RECIPE_CONTRACT,
    registry::PROJECT_RECIPES_CONTRACT,
    registry::PROJECT_RECIPE_CONTRACT,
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
    services::THREAD_SERVICE_CONTRACT,
    services::THREAD_SERVICE_STATUS_CONTRACT,
    services::THREAD_SERVICE_LOG_CONTRACT,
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
    registry::ACTIONS_CONTRACT,
    registry::ACTION_CONTRACT,
    registry::PROJECT_ACTIONS_CONTRACT,
    registry::PROJECT_ACTION_CONTRACT,
];

#[cfg(test)]
mod tests {
    use super::specs::SUBAGENT_TYPE;
    use super::*;

    /// A run target's example is what an agent copies: it must address the
    /// target's own URI, as a `run` call, naming every required argument.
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

    /// A gated mode says it waits on the action an agent reads before writing,
    /// and no ungated action claims to.
    #[test]
    fn operator_gated_mutations_and_their_labels_agree() {
        for &(kind, mode) in OPERATOR_GATED_MUTATIONS {
            let contract = contract_for(kind).expect("a gated kind has a contract");
            assert!(
                contract
                    .mutations
                    .iter()
                    .any(|spec| spec.mode == mode && spec.label.contains(OPERATOR_WAIT_CLAUSE)),
                "{kind:?} {mode:?} can wait for the operator, but no {} action label says so",
                mode.as_str()
            );
        }
        for contract in RESOURCE_CONTRACTS {
            for spec in contract.mutations {
                if spec.label.contains(OPERATOR_WAIT_CLAUSE) {
                    assert!(
                        is_operator_gated(contract.kind, spec.mode),
                        "{:?} {:?} claims to wait for the operator but is not in OPERATOR_GATED_MUTATIONS: {}",
                        contract.kind,
                        spec.mode,
                        spec.label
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

    /// Every required key a mutation advertises must appear (by canonical name or
    /// an alias) in its copy-paste `example`, so copying the example verbatim
    /// produces a write that clears the required-key gate. Guards against the
    /// affordance example drifting from the schema it documents (CAIRN #170).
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

    /// The first change demonstrates this mutation; later changes can target
    /// other resources (the branch example also patches a file). Validate that
    /// primary payload against this contract, not unrelated changes' schemas.
    fn example_payload_keys(example: &str) -> Vec<String> {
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
        // Unknown keys on the primary payload still reach the contract guard;
        // nested values, escaped quotes and a sibling file change do not.
        assert_eq!(
            example_payload_keys(
                r#"write({changes:[{payload:{title:"雪 \" }",pr:{body:"..."},unknown:true}},{payload:{old_string:"old",new_string:"new"}}]})"#
            ),
            ["title", "pr", "unknown"]
        );
    }

    /// Every key a mutation ADVERTISES in its copy-paste example must be a key
    /// that mutation ACCEPTS. The example is what an agent copies and the
    /// declared keys are what the write gate enforces, so a key in one and not
    /// the other is an affordance that teaches a payload the gate then rejects.
    ///
    /// Artifact examples describe the generic fallback; other schema-resolved
    /// resources have no static payload shape to validate here.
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
                    for key in example_payload_keys(example) {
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
    fn key_spec_satisfied_by_alias() {
        assert!(SUBAGENT_TYPE.satisfied_by(["subagent_type"].into_iter()));
        assert!(SUBAGENT_TYPE.satisfied_by(["subagentType"].into_iter()));
        assert!(!SUBAGENT_TYPE.satisfied_by(["prompt"].into_iter()));
    }
}
