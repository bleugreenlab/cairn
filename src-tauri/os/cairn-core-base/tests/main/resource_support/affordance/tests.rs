use cairn_common::read::{AffordanceSpec, ReadCaller};
use cairn_core_base::resource_support::affordance::*;
use cairn_uri::ResourceKind;

fn rendered(uri: &str) -> (String, AffordanceSpec) {
    let resource = cairn_uri::delegate_thread_descendant(
        cairn_uri::parse_uri(uri).unwrap_or_else(|| panic!("{uri} parses")),
    )
    .unwrap_or_else(|error| panic!("{uri} resolves: {error}"));
    let spec = affordance_spec_for_kind(resource.kind(), Some(&resource))
        .unwrap_or_else(|| panic!("{uri} has a contract"));
    (render_affordance(&spec), spec)
}

#[test]
fn a_threads_questions_advertise_the_threads_address() {
    for thread in [
        "cairn://p/cairn/t/harness",
        "cairn://p/cairn/t/harness/refusals",
    ] {
        let collection = format!("{thread}/questions");
        let (block, spec) = rendered(&collection);
        assert!(block.starts_with("## Thread questions\n"), "{block}");
        assert!(
            block.contains("- [ask question](cairn://p/{project}/t/{name}/questions): "),
            "{block}"
        );
        assert!(!block.contains("{number}"), "{block}");
        assert_eq!(spec.actions[0].uri.as_deref(), Some(collection.as_str()));

        let question = format!("{collection}/q-1");
        let (block, spec) = rendered(&question);
        assert!(block.starts_with("## Thread question\n"), "{block}");
        assert!(
            block.contains(
                "- [answer question](cairn://p/{project}/t/{name}/questions/{segment}): "
            ),
            "{block}"
        );
        assert!(!block.contains("{number}"), "{block}");
        for action in &spec.actions {
            assert_eq!(action.uri.as_deref(), Some(question.as_str()));
            assert!(
                action.example.contains(&format!("target:{question:?}")),
                "{}",
                action.example
            );
        }
    }
}

#[test]
fn a_nodes_questions_still_advertise_the_node_address() {
    let collection = "cairn://p/cairn/42/1/builder/questions";
    let (block, spec) = rendered(collection);
    assert!(block.starts_with("## Node questions\n"), "{block}");
    assert!(
        block.contains("- [ask question](cairn://p/{project}/{number}/{exec}/{node}/questions): "),
        "{block}"
    );
    assert_eq!(spec.actions[0].uri.as_deref(), Some(collection));

    let (block, spec) = rendered("cairn://p/cairn/42/1/builder/questions/q-1");
    assert!(block.starts_with("## Node question\n"), "{block}");
    assert!(
        block.contains("(cairn://p/{project}/{number}/{exec}/{node}/questions/{segment})"),
        "{block}"
    );
    assert_eq!(
        spec.actions[0].uri.as_deref(),
        Some("cairn://p/cairn/42/1/builder/questions/q-1")
    );
}

fn agent(thread: Option<&str>) -> ReadCaller {
    ReadCaller {
        is_agent: true,
        acting_thread: thread.map(str::to_string),
    }
}

fn short_and_full(
    kind: ResourceKind,
    caller: &ReadCaller,
    proposer: Option<&str>,
) -> (String, String) {
    let mut spec = affordance_spec_for_kind(kind, None).expect("a contract");
    spec.facts.proposing_thread = proposer.map(str::to_string);
    let full = render_affordance(&spec);
    let full_ref = full_ref_for(&spec, &full, "cairn://unused");
    let short = render_affordance_short(&spec, caller, &full_ref);
    eprintln!(
        "short form {}: {} bytes (full {} bytes)\n{short}",
        kind.slug(),
        short.len(),
        full.len()
    );
    (short, full)
}

#[test]
fn the_short_form_keeps_typed_keys_and_names_the_full_contract() {
    let (short, full) = short_and_full(ResourceKind::Issue, &agent(None), None);
    assert!(
        short.starts_with(
            "## Issue details \u{b7} every key and example: cairn://help?kind=issue\n"
        ),
        "{short}"
    );
    assert!(
        short.contains("- append comment \u{b7} append cairn://p/{project}/{number} \u{b7} required content(str)\n"),
        "{short}"
    );
    assert!(
        short.contains("- delete issue \u{b7} delete cairn://p/{project}/{number}\n"),
        "{short}"
    );
    assert!(short.contains("links: ["), "{short}");
    assert!(!short.contains("e.g. write("), "{short}");
    assert!(
        short.len() * 3 < full.len(),
        "{} vs {}",
        short.len(),
        full.len()
    );

    let (short, full) = short_and_full(ResourceKind::Executor, &agent(None), None);
    assert!(
        short.contains("- configure an enrolled machine (operator approval) \u{b7} patch cairn://executors/{name} \u{b7} optional "),
        "{short}"
    );
    assert!(!short.contains(cairn_common::contract::OPERATOR_WAIT_CLAUSE));
    assert!(full.contains(&format!(
        "[configure an enrolled machine; selecting a machine service on it, or nodeProfile,{}]",
        cairn_common::contract::OPERATOR_WAIT_CLAUSE
    )));

    for kind in [
        ResourceKind::NodeRebase,
        ResourceKind::ThreadDbRow,
        ResourceKind::ProjectTenet,
    ] {
        short_and_full(kind, &agent(None), None);
    }
}

#[test]
fn only_the_help_page_carries_the_contract_description() {
    for kind in ResourceKind::ALL {
        let Some(contract) = cairn_common::contract::contract_for(*kind) else {
            continue;
        };
        let description = contract.description.trim();
        assert!(!description.is_empty(), "{kind:?}");
        let heading = format!("## {}\n\n", contract.name);
        let full = affordance_for_kind(*kind);
        let sections = full.strip_prefix(&heading).expect("a titled block");
        assert_eq!(
            help_page_for_kind(*kind),
            format!("{heading}{description}\n\n{sections}")
        );
        let spec = affordance_spec_for_kind(*kind, None).expect("a contract");
        let short = render_affordance_short(&spec, &ReadCaller::default(), "cairn://help");
        for block in [&full, &short] {
            assert!(!block.contains(description), "{kind:?}: {block}");
        }
    }
}

#[test]
fn no_short_form_carries_the_universal_grep_or_modifier_lines() {
    for kind in ResourceKind::ALL {
        let Some(spec) = affordance_spec_for_kind(*kind, None) else {
            continue;
        };
        let short = render_affordance_short(&spec, &ReadCaller::default(), "cairn://help");
        assert!(!short.contains("grep=REGEX"), "{kind:?}: {short}");
        assert!(!short.contains("head_offset=N"), "{kind:?}: {short}");
        assert!(!short.contains("### "), "{kind:?}: {short}");
    }
}

#[test]
fn refused_actions_collapse_to_one_line_that_the_full_contract_still_holds() {
    let kind = ResourceKind::ProjectTenet;
    let (stranger, full) = short_and_full(kind, &agent(Some("thread-b")), Some("thread-a"));
    assert!(
        stranger.contains(
            "not open to you (in the full contract): withdraw an unanswered proposal or rewording, dismiss an evidence row that misreads the work, amend the tenet in place (proposing thread) \u{b7} answer a proposal (operator)\n"
        ),
        "{stranger}"
    );
    assert!(!stranger.contains("- withdraw"), "{stranger}");
    for refused in [
        "[withdraw an unanswered proposal or rewording (proposing thread only)]",
        "[answer a proposal (operator only, in the desktop app)]",
    ] {
        assert!(full.contains(refused), "{full}");
    }

    let (proposer, _) = short_and_full(kind, &agent(Some("thread-a")), Some("thread-a"));
    assert!(
        proposer.contains(
            "- withdraw an unanswered proposal or rewording (proposing thread) \u{b7} patch "
        ),
        "{proposer}"
    );
    assert!(
        proposer.contains("not open to you (in the full contract): answer a proposal (operator)\n"),
        "{proposer}"
    );

    for (caller, proposer) in [
        (agent(Some("thread-b")), None),
        (ReadCaller::default(), Some("thread-a")),
    ] {
        let (short, _) = short_and_full(kind, &caller, proposer);
        assert!(!short.contains("(proposing thread)\n"), "{short}");
        assert!(
            short.contains("- withdraw an unanswered proposal"),
            "{short}"
        );
    }
}

#[test]
fn a_self_reference_names_the_same_resource() {
    let kind_of = |uri: &str| {
        let split = cairn_common::query::split_target_query(uri).expect("splits");
        cairn_uri::delegate_thread_descendant(
            cairn_uri::parse_uri(&split.identity).unwrap_or_else(|| panic!("{uri} parses")),
        )
        .unwrap_or_else(|error| panic!("{uri}: {error}"))
        .kind()
    };
    for (address, expected) in [
        (
            "cairn://p/cairn/42/1/builder/board?limit=4&grep=x",
            "cairn://p/cairn/42/1/builder/board?affordance=full",
        ),
        (
            "cairn://p/cairn/t/harness/db/journal/7?offset=2&affordance=short",
            "cairn://p/cairn/t/harness/db/journal/7?affordance=full",
        ),
        (
            "cairn://help?kind=issue",
            "cairn://help?kind=issue&affordance=full",
        ),
    ] {
        let reference = self_full_ref(address);
        assert_eq!(reference, expected);
        assert_eq!(kind_of(&reference), kind_of(address), "{reference}");
    }
    let reference = self_full_ref("cairn://db?sql=SELECT 1&limit=3");
    assert!(reference.contains("sql="), "{reference}");
    assert!(reference.ends_with("&affordance=full"), "{reference}");
    assert!(!reference.contains("limit="), "{reference}");
    assert_eq!(kind_of(&reference), ResourceKind::Db);
}

#[test]
fn desktop_only_channel_settings_are_not_offered_to_an_agent() {
    let (short, full) = short_and_full(ResourceKind::Channels, &agent(None), None);
    let action = "set the default project whose oldest open thread takes unaddressed phone text";
    assert!(
        short.contains(&format!(
            "not open to you (in the full contract): {action} (operator)"
        )),
        "{short}"
    );
    assert!(!short.contains(&format!("- {action}")), "{short}");
    assert!(
        full.contains(&format!("[{action} (operator only, in the desktop app)]")),
        "{full}"
    );
}

#[test]
fn delegated_resources_advertise_addresses_under_their_own_thread() {
    use cairn_uri::samples::{every_resource_variant, execution_output_variants};
    use cairn_uri::{delegate_thread_descendant, owning_thread_home, parse_uri, thread_home_path};
    use std::collections::BTreeSet;

    let mut paths = BTreeSet::from([
        "".to_string(),
        "artifact".into(),
        "arc".into(),
        "tenets".into(),
        "symbols/Widget".into(),
        "task/probe/artifact".into(),
        "task/probe/task/child/todos".into(),
    ]);
    for segment in cairn_uri::thread_name::RESERVED_THREAD_SEGMENTS {
        paths.insert(segment.to_string());
        paths.insert(format!("task/probe/{segment}"));
    }
    for sample in every_resource_variant()
        .into_iter()
        .chain(execution_output_variants())
    {
        let uri = sample.resource.to_uri();
        if let Some((_, _, suffix)) = parse_uri(&uri).as_ref().and_then(thread_home_path) {
            let path = suffix.join("/");
            paths.insert(format!("task/probe/{path}"));
            paths.insert(path);
        } else {
            let Some(tail) = uri.strip_prefix("cairn://p/cairn/") else {
                continue;
            };
            let mut segments = tail.splitn(4, '/');
            if !segments
                .by_ref()
                .take(2)
                .all(|segment| segment.parse::<u32>().is_ok())
            {
                continue;
            }
            let Some(path) = segments.nth(1) else {
                continue;
            };
            paths.insert(path.to_string());
            if let Some(session_path) = path
                .strip_prefix("task/")
                .and_then(|path| path.split_once('/'))
            {
                paths.insert(session_path.1.to_string());
            } else {
                paths.insert(format!("task/probe/{path}"));
            }
        }
    }

    for root in [
        "cairn://p/cairn/t/design-review",
        "cairn://p/cairn/t/design-review/latency",
    ] {
        let expected_home = owning_thread_home(&parse_uri(root).unwrap()).unwrap();
        for path in &paths {
            let address = if path.is_empty() {
                root.to_string()
            } else {
                format!("{root}/{path}")
            };
            let Some(resource) =
                parse_uri(&address).and_then(|resource| delegate_thread_descendant(resource).ok())
            else {
                continue;
            };
            if owning_thread_home(&resource).as_ref() != Some(&expected_home)
                || (matches!(&resource, cairn_uri::CairnResource::Thread { .. })
                    && !path.is_empty())
            {
                continue;
            }
            let Some(spec) = affordance_spec_for_kind(resource.kind(), Some(&resource)) else {
                continue;
            };
            let full = render_affordance(&spec);
            let reread = full_ref_for(&spec, &full, &address);
            assert_eq!(reread, format!("{address}?affordance=full"));
            let short = render_affordance_short(&spec, &agent(None), &reread);
            assert!(
                short.contains("this address with `affordance=full`"),
                "{address}: {short}"
            );
            for block in [&short, &full] {
                assert!(
                    !block.contains("/{number}/{exec}/{node}"),
                    "{address}: {block}"
                );
            }
            for action in &spec.actions {
                let Some(bound) = &action.uri else { continue };
                if !bound.starts_with(root) {
                    continue;
                }
                for target in action
                    .example
                    .match_indices(r#"{target:""#)
                    .map(|(i, prefix)| {
                        action.example[i + prefix.len()..]
                            .split('"')
                            .next()
                            .unwrap()
                    })
                {
                    assert_eq!(target, bound, "{address}: {}", action.example);
                }
            }
            for (template, bound) in spec
                .links
                .iter()
                .map(|link| (&link.uri_template, &link.uri))
                .chain(
                    spec.actions
                        .iter()
                        .map(|action| (&action.uri_template, &action.uri)),
                )
            {
                let mut keys = BTreeSet::new();
                for (key, _) in template
                    .split('{')
                    .skip(1)
                    .filter_map(|part| part.split_once('}'))
                {
                    assert!(
                        keys.insert(key),
                        "{address}: repeated {{{key}}} in {template}"
                    );
                }
                if !template.starts_with("cairn://p/{project}/t/{name}")
                    && !template.starts_with("cairn://p/{project}/t/{thread}")
                {
                    continue;
                }
                if let Some(bound) = bound {
                    let target = delegate_thread_descendant(
                        parse_uri(bound)
                            .unwrap_or_else(|| panic!("{address}: {bound} does not parse")),
                    )
                    .unwrap_or_else(|error| panic!("{address}: {bound}: {error}"));
                    assert_eq!(
                        owning_thread_home(&target).as_ref(),
                        Some(&expected_home),
                        "{bound}"
                    );
                }
            }
        }

        for path in [
            "todos",
            "wakes",
            "checks",
            "messages",
            "pages/release",
            "task/probe/todos",
            "task/probe/task/child/todos",
            "task/probe/messages",
            "task/probe/questions/q-1",
        ] {
            let address = format!("{root}/{path}");
            let (_, spec) = rendered(&address);
            assert!(
                spec.actions
                    .iter()
                    .any(|action| action.uri.as_deref() == Some(&address)),
                "{address}"
            );
        }

        let (_, child_tasks) = rendered(&format!("{root}/task/probe/tasks"));
        assert!(child_tasks.actions.iter().any(|action| {
            action.uri_template == "cairn://p/{project}/t/{name}/task/{task}/task/{child_task}"
                && action.uri.is_none()
        }));

        let (_, chat) = rendered(&format!("{root}/task/probe/chat"));
        assert!(
            chat.links
                .iter()
                .any(|link| link.uri.as_deref()
                    == Some(format!("{root}/task/probe/chat/raw").as_str())),
            "{chat:#?}"
        );
        let (_, messages) = rendered(&format!("{root}/messages"));
        assert!(!messages
            .links
            .iter()
            .any(|link| link.uri_template.ends_with("/{node}")));
    }
}

#[test]
fn issue_links_and_issue_task_templates_keep_their_coordinates() {
    let (_, spec) = rendered("cairn://p/cairn/42/messages");
    assert!(spec.links.iter().any(|link| {
        link.uri_template == "cairn://p/{project}/{number}"
            && link.uri.as_deref() == Some("cairn://p/cairn/42")
    }));
    let (_, spec) = rendered("cairn://p/cairn/42/2/builder/task/probe/messages");
    assert!(spec.actions.iter().any(|action| {
        action.uri_template == "cairn://p/{project}/{number}/{exec}/{node}/task/{name}/messages"
            && action.uri.as_deref() == Some("cairn://p/cairn/42/2/builder/task/probe/messages")
    }));
}

#[test]
fn an_issue_shows_how_to_start_work_on_it() {
    let (short, full) = short_and_full(ResourceKind::Issue, &agent(None), None);
    for block in [&short, &full] {
        assert!(
            block.contains("[executions](cairn://p/{project}/{number}/executions)"),
            "{block}"
        );
        assert!(!block.to_lowercase().contains("recipe"), "{block}");
    }
    assert!(
        short.contains("- start execution \u{b7} append cairn://p/{project}/{number}/executions \u{b7} optional deliver(any JSON value), addons(any JSON value), review(any JSON value); replaces the issue's current or queued execution\n"),
        "{short}"
    );
    let action = full
        .lines()
        .find(|line| {
            line.starts_with("- [start execution](cairn://p/{project}/{number}/executions): ")
        })
        .unwrap_or_else(|| panic!("{full}"));
    for expected in [
        "; replaces the issue's current or queued execution. e.g. ",
        "payload:{}",
        "payload:{deliver:\"report\"}",
        "payload:{addons:[],review:false}",
        "lifecycle:\"parallel\" to run beside work underway: cairn://help?kind=issue-executions",
    ] {
        assert!(action.contains(expected), "{action}");
    }

    let (block, spec) = rendered("cairn://p/cairn/42");
    assert_eq!(
        full_ref_for(&spec, &block, "cairn://p/cairn/42"),
        "cairn://help?kind=issue"
    );
    let collection = Some("cairn://p/cairn/42/executions");
    let link = spec.links.iter().find(|link| link.label == "executions");
    assert_eq!(link.unwrap().uri.as_deref(), collection);
    let start = spec
        .actions
        .iter()
        .find(|action| action.label == "start execution");
    assert_eq!(start.unwrap().uri.as_deref(), collection);
}

#[test]
fn the_short_form_carries_an_actions_warning_but_not_its_guidance() {
    let mut spec = affordance_spec_for_kind(ResourceKind::Issue, None).unwrap();
    let action = &mut spec.actions[0];
    action.warning = Some("; stops live work".to_string());
    action.guidance = Some("; a detail for the full contract".to_string());
    let short = render_affordance_short(&spec, &agent(None), "cairn://help?kind=issue");
    assert!(short.contains("; stops live work\n"), "{short}");
    assert!(!short.contains("a detail for the full contract"), "{short}");
    let full = render_affordance(&spec);
    assert!(
        full.contains("; stops live work; a detail for the full contract. e.g. "),
        "{full}"
    );
}

#[test]
fn a_posts_watch_action_is_addressed_to_the_callers_own_wakes() {
    let (_, spec) = rendered("cairn://posts/7");
    let watch = spec
        .actions
        .iter()
        .find(|action| action.uri_template == "cairn:~/wakes")
        .unwrap();
    assert_eq!(watch.uri, None);
    assert!(watch.example.contains("cairn://posts/7"));
}

#[test]
fn thread_contract_links_skip_refusals_but_keep_issue_targets() {
    use cairn_common::contract::{contract_for, RelatedSpec};
    let contract = cairn_common::contract::ResourceContract {
        related: &[
            RelatedSpec {
                label: "branch diff",
                kind: ResourceKind::NodeDiff,
                actions: false,
            },
            RelatedSpec {
                label: "an issue",
                kind: ResourceKind::Issue,
                actions: false,
            },
        ],
        ..*contract_for(ResourceKind::NodeMessages).unwrap()
    };
    let thread = cairn_uri::delegate_thread_descendant(
        cairn_uri::parse_uri("cairn://p/cairn/t/design-review/latency/messages").unwrap(),
    )
    .unwrap();
    let links = link_specs(&contract, Some(&thread));
    assert!(!links.iter().any(|link| link.label == "branch diff"));
    let issue = links.iter().find(|link| link.label == "an issue").unwrap();
    assert_eq!(issue.uri_template, "cairn://p/{project}/{number}");
    assert_eq!(issue.uri, None);
}

#[test]
fn a_thread_example_binds_each_change_but_not_payload_targets() {
    use cairn_core_base::resource_support::affordance::mutation_example;
    use cairn_uri::{delegate_thread_descendant, parse_uri, ResourceKind};

    let uri = "cairn://p/cairn/t/design-review/latency/task/probe/result";
    let resource = delegate_thread_descendant(parse_uri(uri).unwrap()).unwrap();
    let contract = cairn_common::contract::contract_for(ResourceKind::TaskArtifact).unwrap();
    let patch = contract
        .mutations
        .iter()
        .find(|spec| spec.mode.as_str() == "patch")
        .unwrap();
    let bound = mutation_example(&resource, patch);
    assert_eq!(
        bound.matches(&format!("target:{uri:?}")).count(),
        2,
        "{bound}"
    );

    let patch = cairn_common::contract::MutationSpec {
        example: r#"write({changes:[{target:"cairn:~/result",payload:{target:"cairn:~/other",text:"escaped \"quote"}},{mode:"patch",target:"cairn:~/result",payload:{target:"cairn:~/third"}}]})"#,
        ..*patch
    };
    let bound = mutation_example(&resource, &patch);
    assert_eq!(
        bound.matches(&format!("target:{uri:?}")).count(),
        2,
        "{bound}"
    );
    assert!(
        bound.contains(r#"payload:{target:"cairn:~/other""#),
        "{bound}"
    );
    assert!(
        bound.contains(r#"payload:{target:"cairn:~/third""#),
        "{bound}"
    );
}
