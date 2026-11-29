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
//! arm in `cairn-core`. The `contract_mutations_all_have_dispatch_arms` parity
//! test in `cairn-core` (`resources/mutations/dispatch.rs`) pins the two
//! together so neither can drift without failing CI — it must live there, not
//! here, because `cairn-common` cannot see `CairnResource` or the dispatcher.

mod camps;
mod events;
mod globals;
mod inference;
mod issues;
mod jobs;
mod models;
mod nodes;
mod operator;
mod pages;
mod posts;
mod projects;
mod publish;
mod registry;
mod requests;
mod responses;
mod routes;
mod services;
mod specs;
mod tasks;
mod tenets;
mod types;
mod vcs;
mod workspace;

pub use nodes::ARTIFACT_PATCH_LABEL;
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
    globals::MCP_CONTRACT,
    globals::HELP_CONTRACT,
    globals::WEB_SEARCH_CONTRACT,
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
    issues::ISSUE_CONTRACT,
    issues::PROJECT_THREADS_CONTRACT,
    issues::THREAD_CONTRACT,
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
    jobs::TASK_CHECKS_CONTRACT,
    jobs::TASK_CHECK_REQUESTS_CONTRACT,
    jobs::NODE_WAKES_CONTRACT,
    jobs::NODE_TASKS_CONTRACT,
    jobs::NODE_CALLS_CONTRACT,
    jobs::NODE_QUESTIONS_CONTRACT,
    jobs::NODE_QUESTION_CONTRACT,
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
    workspace::NODE_MEMORIES_CONTRACT,
    workspace::NODE_MEMORY_CONTRACT,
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

    #[test]
    fn rebase_advertises_rebuild_with_explicit_clean_source_and_expected_tip() {
        let mutation = mutation_spec(ResourceKind::NodeRebase, ChangeMode::Patch).unwrap();
        let action = mutation
            .required
            .iter()
            .find(|key| key.key == "action")
            .unwrap();
        assert!(action.note().contains("rebuild"));
        for name in [
            "source_commit",
            "source_base",
            "source_base_reason",
            "expected_tip",
        ] {
            assert!(mutation.optional.iter().any(|key| key.key == name));
        }
    }

    /// The fleet's management surface IS the resource graph: enrollment and
    /// listener-certificate rotation on the collection, configuration and
    /// removal on the machine. Exactly these four, because what is absent is
    /// absent for a reason — no safe reconnect lifecycle exists behind an edit
    /// to a machine's host, identity, paths, or project membership, and a
    /// forced removal would cross work that is still resident. Rotation lives on
    /// the collection because the listener certificate is one pin every
    /// enrolled machine shares.
    #[test]
    fn the_executor_family_advertises_exactly_enroll_rotate_configure_and_remove() {
        let collection =
            contract_for(ResourceKind::Executors).expect("the fleet collection is registered");
        assert_eq!(collection.mutations.len(), 2);
        let rotate = mutation_spec(ResourceKind::Executors, ChangeMode::Patch)
            .expect("listener rotation is a collection patch");
        assert!(rotate.required.is_empty());
        assert_eq!(
            rotate
                .optional
                .iter()
                .map(|key| key.key)
                .collect::<Vec<_>>(),
            [
                "regenerateExecutorListenerCertificate",
                "forceListenerRotationCutover",
                "confirm"
            ],
            "stranding machines on a forced cutover needs an explicit confirm"
        );
        let enroll = mutation_spec(ResourceKind::Executors, ChangeMode::Create)
            .expect("enrollment is a collection create");
        assert_eq!(
            enroll
                .required
                .iter()
                .map(|key| key.key)
                .collect::<Vec<_>>(),
            ["host", "sshUser"],
            "only the two facts a person actually has are required; the rest is derived"
        );
        assert!(
            enroll.optional.iter().any(|key| key.key == "projectKeys"),
            "project restriction is optional, so an omitted list means every project"
        );
        assert!(
            enroll.optional.iter().any(|key| key.key == "role"),
            "a role is optional at enrollment, so an omitted one means general"
        );

        let machine = contract_for(ResourceKind::Executor).expect("the machine is registered");
        assert_eq!(machine.mutations.len(), 2);
        let configure = mutation_spec(ResourceKind::Executor, ChangeMode::Patch)
            .expect("configuration is a patch");
        assert!(
            configure.required.is_empty(),
            "a patch carries whichever control it is changing"
        );
        let configurable: Vec<_> = configure.optional.iter().map(|key| key.key).collect();
        assert_eq!(
            configurable,
            [
                "newName",
                "runtimePolicy",
                "draining",
                "reason",
                "refs",
                "notice",
                "role",
                "machineServices",
                "repaired",
                "buildRoot",
                "memoryDiagnostic",
                "expectedGeneration"
            ],
            "host, identity, home, tunnel, and project membership stay unwritable; the one path a patch moves is the runner's own executor's build root, which is validated and marked and never moves the home or the machine authority"
        );
        assert!(mutation_spec(ResourceKind::Executor, ChangeMode::Delete).is_some());

        for mode in ChangeMode::ALL {
            if !matches!(mode, ChangeMode::Create | ChangeMode::Patch) {
                assert!(
                    mutation_spec(ResourceKind::Executors, *mode).is_none(),
                    "the fleet collection must reject {mode:?}"
                );
            }
            if !matches!(mode, ChangeMode::Patch | ChangeMode::Delete) {
                assert!(
                    mutation_spec(ResourceKind::Executor, *mode).is_none(),
                    "a machine must reject {mode:?}"
                );
            }
        }
    }

    /// Removal teaches the careful path first — drain, watch the counts fall,
    /// remove — and then names the way past a machine whose counts will never
    /// fall, because a machine that has stopped answering never empties and an
    /// affordance with no way out of that is a permanently unremovable
    /// enrollment (CAIRN-4360).
    #[test]
    fn removal_teaches_drain_first_and_still_names_the_acknowledged_override() {
        let machine = contract_for(ResourceKind::Executor).expect("registered");
        assert!(machine.description.contains("drain first"));
        let remove = mutation_spec(ResourceKind::Executor, ChangeMode::Delete).expect("registered");
        assert_eq!(
            remove.required.iter().map(|key| key.key).collect::<Vec<_>>(),
            ["operationId"],
            "a removal carries a caller-retained operation ID so an ambiguous failure reconciles its receipt instead of repeating removal"
        );
        assert!(
            remove.example.contains("operationId:"),
            "the copyable example must name the required key: {}",
            remove.example
        );
        assert_eq!(
            remove.optional.iter().map(|key| key.key).collect::<Vec<_>>(),
            ["confirm"],
            "the override is the only optional thing a removal takes, and it is deliberate rather than a force flag"
        );
        // The override acknowledges stranded occupancy only. It must never be
        // advertised as a way past another owner's drain: removal clears only
        // the credential-proven acting operator's own record and imported
        // legacy state, and every other owner blocks it.
        assert!(
            machine
                .description
                .contains("Confirmation never bypasses drain ownership"),
            "{}",
            machine.description
        );
        assert!(
            machine.description.contains(
                "removal can clear only a credential-proven acting operator's own record and imported legacy state"
            ),
            "{}",
            machine.description
        );
        assert!(
            machine.description.contains(
                "refuses another principal's operator record, thread/runtime drains and pre-existing fences"
            ),
            "{}",
            machine.description
        );
        let confirm = remove
            .optional
            .iter()
            .find(|key| key.key == "confirm")
            .expect("confirm is advertised");
        assert!(
            !confirm.note().contains("drain"),
            "confirm must not claim any drain authority: {confirm:?}"
        );
    }

    /// Draining is the one machine control that is not generation-fenced, and
    /// the affordance has to say so: an agent told to send an expectedGeneration
    /// with a drain will send one, read the refusal it gets on an unreachable
    /// machine, and conclude the machine cannot be drained at all.
    #[test]
    fn draining_is_advertised_as_durable_and_unfenced() {
        let configure =
            mutation_spec(ResourceKind::Executor, ChangeMode::Patch).expect("registered");
        let draining = configure
            .optional
            .iter()
            .find(|key| key.key == "draining")
            .expect("draining is configurable");
        assert!(
            draining
                .note()
                .contains("No live connection generation required"),
            "{draining:?}"
        );
        // A false write clears only what the caller owns; ordinary operator
        // lifting stays acceptance-only, with no boolean bypass.
        assert!(
            draining
                .note()
                .contains("false clears only that thread's record and imported legacy state"),
            "{draining:?}"
        );
        assert!(
            draining.note().contains("Other owners and fences remain"),
            "{draining:?}"
        );
        assert!(
            draining
                .note()
                .contains("operator lifting requires accepted lift_drain"),
            "{draining:?}"
        );
        let machine = contract_for(ResourceKind::Executor).expect("registered");
        assert!(
            machine
                .description
                .contains("persists across reconnects and restarts"),
            "the machine contract must say a drain is durable: {}",
            machine.description
        );
        let reason = configure
            .optional
            .iter()
            .find(|key| key.key == "reason")
            .expect("a drain reason is configurable");
        assert!(
            reason.note().contains("no reason supplied"),
            "an omitted reason is stored as exactly no reason supplied: {reason:?}"
        );
        let generation = configure
            .optional
            .iter()
            .find(|key| key.key == "expectedGeneration")
            .expect("the fence is still advertised for what it fences");
        assert!(
            !generation.note().contains("draining"),
            "the fence must not claim draining: {generation:?}"
        );
    }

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
    fn project_notices_advertise_writer_scoped_patch_and_clear() {
        let contract = contract_for(ResourceKind::ProjectNotices).unwrap();
        assert_eq!(contract.uri_template, "cairn://p/{project}/notices");
        assert_eq!(contract.mutations.len(), 1);
        let patch = mutation_spec(ResourceKind::ProjectNotices, ChangeMode::Patch).unwrap();
        assert_eq!(
            patch
                .optional
                .iter()
                .find(|key| key.key == "until")
                .unwrap()
                .ty,
            KeyType::Array
        );
        assert_eq!(
            patch.required.iter().map(|key| key.key).collect::<Vec<_>>(),
            ["resource", "text"]
        );
        assert_eq!(
            patch.optional.iter().map(|key| key.key).collect::<Vec<_>>(),
            ["refs", "until"]
        );
        assert!(matches!(patch.required[1].ty, KeyType::Any));
        assert!(contract.description.contains("text:null"));
        assert!(contract.description.contains("only that writer"));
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

    /// Spot-check the inverse for a static-schema resource: every payload key the
    /// label-create example uses is a declared key. This is the property the
    /// schema-aware artifact affordance enforces dynamically (CAIRN #170); here
    /// it is pinned for a representative contract whose keys are fully static.
    #[test]
    fn label_create_example_keys_are_all_declared() {
        let spec = mutation_spec(ResourceKind::Labels, ChangeMode::Create)
            .expect("labels must support create");
        let declared: Vec<&str> = spec
            .required
            .iter()
            .chain(spec.optional)
            .flat_map(|k| std::iter::once(k.key).chain(k.aliases.iter().copied()))
            .collect();
        // Pull the keys out of the single `payload:{...}` object in the example.
        let payload = spec
            .example
            .split_once("payload:{")
            .and_then(|(_, rest)| rest.split_once('}'))
            .map(|(inner, _)| inner)
            .expect("label create example must contain a payload object");
        for field in payload.split(',') {
            let key = field.split(':').next().unwrap_or("").trim();
            assert!(
                declared.contains(&key),
                "label create example key `{key}` is not a declared key: {}",
                spec.example
            );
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
    fn mutation_spec_lookup_matches_table() {
        assert!(mutation_spec(ResourceKind::ProjectIssues, ChangeMode::Append).is_some());
        assert!(mutation_spec(ResourceKind::ProjectIssues, ChangeMode::Create).is_none());
        assert!(mutation_spec(ResourceKind::Issue, ChangeMode::Patch).is_some());
        assert!(mutation_spec(ResourceKind::Issue, ChangeMode::Delete).is_some());
        assert!(mutation_spec(ResourceKind::Node, ChangeMode::Append).is_none());
        assert!(mutation_spec(ResourceKind::NodeMessages, ChangeMode::Append).is_some());
        assert!(mutation_spec(ResourceKind::NodeChat, ChangeMode::Append).is_none());
        assert!(mutation_spec(ResourceKind::Task, ChangeMode::Append).is_none());
        assert!(mutation_spec(ResourceKind::TaskMessages, ChangeMode::Append).is_some());
        assert!(mutation_spec(ResourceKind::JobTodos, ChangeMode::Replace).is_some());
        assert!(mutation_spec(ResourceKind::IssueExecutions, ChangeMode::Append).is_some());
        assert!(mutation_spec(ResourceKind::IssueExecutions, ChangeMode::Delete).is_none());
        assert!(mutation_spec(ResourceKind::IssueExecution, ChangeMode::Patch).is_some());
        assert!(mutation_spec(ResourceKind::IssueExecution, ChangeMode::Delete).is_none());
        assert!(mutation_spec(ResourceKind::IssueExecution, ChangeMode::Append).is_none());
    }

    #[test]
    fn settings_family_mutation_matrix() {
        // Settings is patch-only (read-only sections live inside it).
        assert!(mutation_spec(ResourceKind::Settings, ChangeMode::Patch).is_some());
        assert!(mutation_spec(ResourceKind::Settings, ChangeMode::Create).is_none());
        assert!(mutation_spec(ResourceKind::Settings, ChangeMode::Delete).is_none());
        // Projects collection creates; the single Project gains patch (no delete).
        assert!(mutation_spec(ResourceKind::Projects, ChangeMode::Create).is_some());
        assert!(mutation_spec(ResourceKind::Project, ChangeMode::Patch).is_some());
        assert!(mutation_spec(ResourceKind::Project, ChangeMode::Delete).is_none());
        // Project settings is patch-only.
        assert!(mutation_spec(ResourceKind::ProjectSettings, ChangeMode::Patch).is_some());
        assert!(mutation_spec(ResourceKind::ProjectSettings, ChangeMode::Create).is_none());
    }

    /// Thread names are chosen, not numbered, so the project overview is where
    /// a caller with no prior knowledge finds the collection that lists them.
    #[test]
    fn the_project_overview_links_its_threads_collection() {
        let project = contract_for(ResourceKind::Project).expect("registered");
        assert!(project
            .related
            .iter()
            .any(|related| related.label == "threads"
                && related.kind == ResourceKind::ProjectThreads));
    }

    #[test]
    fn key_spec_satisfied_by_alias() {
        assert!(SUBAGENT_TYPE.satisfied_by(["subagent_type"].into_iter()));
        assert!(SUBAGENT_TYPE.satisfied_by(["subagentType"].into_iter()));
        assert!(!SUBAGENT_TYPE.satisfied_by(["prompt"].into_iter()));
    }
}
