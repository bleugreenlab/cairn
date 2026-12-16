use super::*;
use crate::ResourceKind;

#[test]
fn uri_identity_canonicalization_preserves_non_project_segments() {
    assert_eq!(
        canonicalize_uri_identity("review:cairn://p/CAIRN/42/1/Builder?View=Raw"),
        "review:cairn://p/cairn/42/1/Builder?View=Raw"
    );
    assert_eq!(canonicalize_uri_identity("direct:ABC"), "direct:ABC");
}

/// `cairn://packs/<pack>/<kind>/<name>` names one pack's own version of a
/// library item. The `<kind>` segment is a library kind's plural directory and
/// nothing else, so an MCP server or a singular kind word names nothing.
#[test]
fn pack_item_addresses_parse_for_every_library_kind() {
    for kind in crate::LibraryKind::ALL {
        let uri = format!("cairn://packs/core/{}/build", kind.dir());
        let resource = CairnResource::PackItem {
            pack_id: "core".to_string(),
            item_kind: kind,
            name: "build".to_string(),
        };
        assert_eq!(parse_uri(&uri), Some(resource.clone()), "{uri}");
        assert_eq!(resource.to_uri(), uri);
        assert_eq!(resource.kind(), ResourceKind::PackItem);
    }
    assert_eq!(parse_uri("cairn://packs/core/mcp/axon"), None);
    assert_eq!(parse_uri("cairn://packs/core/agent/build"), None);
    assert_eq!(parse_uri("cairn://packs/core/agents/build/extra"), None);
    assert_eq!(parse_uri("cairn://packs/core/agents"), None);
    assert!(matches!(
        parse_uri("cairn://packs/core"),
        Some(CairnResource::Pack { .. })
    ));
}

#[test]
fn parses_and_roundtrips_the_channels_tree() {
    let channels = CairnResource::Channels;
    assert_eq!(parse_uri("cairn://channels"), Some(channels.clone()));
    assert_eq!(channels.to_uri(), "cairn://channels");
    assert_eq!(channels.kind(), ResourceKind::Channels);

    let discord = CairnResource::ChannelsProvider {
        provider: "discord".into(),
    };
    assert_eq!(
        parse_uri("cairn://channels/discord?limit=5"),
        Some(discord.clone())
    );
    assert_eq!(discord.to_uri(), "cairn://channels/discord");
    assert_eq!(discord.label(&LabelContext::default()), "Discord channels");

    for (uri, path, label) in [
        (
            "cairn://channels/discord/cairn",
            vec!["cairn"],
            "#ambient · cairn · Discord",
        ),
        (
            "cairn://channels/discord/cairn/channels",
            vec!["cairn", "channels"],
            "#channels · cairn · Discord",
        ),
        (
            "cairn://channels/discord/cairn/6772",
            vec!["cairn", "6772"],
            "#6772 · cairn · Discord",
        ),
    ] {
        let resource = CairnResource::ChannelsConversation {
            provider: "discord".into(),
            path: path.into_iter().map(str::to_string).collect(),
        };
        assert_eq!(parse_uri(uri), Some(resource.clone()), "{uri}");
        assert_eq!(resource.to_uri(), uri);
        assert_eq!(resource.kind(), ResourceKind::ChannelsConversation);
        assert_eq!(resource.label(&LabelContext::default()), label);
        assert_eq!(resource.project(), None);
        assert_eq!(resource.issue_number(), None);
    }

    let imessage = CairnResource::ChannelsConversation {
        provider: "imessage".into(),
        path: vec!["+15551234567".into()],
    };
    assert_eq!(
        imessage.to_uri(),
        "cairn://channels/imessage/%2B15551234567"
    );
    assert_eq!(parse_uri(&imessage.to_uri()), Some(imessage.clone()));
    assert_eq!(
        imessage.label(&LabelContext::default()),
        "iMessage +15551234567"
    );
    let telegram = CairnResource::ChannelsConversation {
        provider: "telegram".into(),
        path: vec!["-100123".into()],
    };
    assert_eq!(
        parse_uri("cairn://channels/telegram/-100123"),
        Some(telegram)
    );

    // Only a provider word opens the tree; the old enumeration is gone.
    assert_eq!(parse_uri("cairn://channels/conversations"), None);
    assert_eq!(parse_uri("cairn://channels/slack/x"), None);
}

#[test]
fn parses_and_roundtrips_the_operator() {
    let operator = CairnResource::Operator;
    assert_eq!(
        parse_uri("cairn://operator?limit=5"),
        Some(operator.clone())
    );
    assert_eq!(operator.to_uri(), "cairn://operator");
    assert_eq!(operator.kind(), ResourceKind::Operator);
    assert_eq!(operator.project(), None);

    let message = CairnResource::OperatorMessage { id: "12".into() };
    let uri = build_operator_message_uri(12);
    assert_eq!(uri, "cairn://operator/messages/12");
    assert_eq!(parse_uri(&uri), Some(message.clone()));
    assert_eq!(message.to_uri(), uri);
    assert_eq!(message.kind(), ResourceKind::OperatorMessage);
    assert_eq!(
        message.label(&LabelContext::default()),
        "Message to operator 12"
    );
    // A legacy link still parses, to reach the read that maps it, and its
    // label shortens the storage id.
    let legacy = "cairn://operator/messages/0193a5e2-7c1d-7b1e-9f3a-5d2c8e4b6a10";
    let parsed = parse_uri(legacy).unwrap();
    assert_eq!(parsed.to_uri(), legacy);
    assert_eq!(
        parsed.label(&LabelContext::default()),
        "Message to operator 0193a5e2"
    );
    assert_eq!(parse_uri("cairn://operator/messages"), None);

    // The in-app channel is a provider word with no conversations of its own.
    assert_eq!(
        parse_uri("cairn://channels/app"),
        Some(CairnResource::ChannelsProvider {
            provider: "app".into()
        })
    );
}

#[test]
fn parses_and_roundtrips_project_event_feedback() {
    let resource = CairnResource::ProjectEventFeedback {
        project: "cairn".into(),
    };
    let uri = build_project_event_feedback_uri("cairn");
    assert_eq!(
        parse_uri(&format!(
            "{uri}?route=ambient-channel&source=channel_message"
        )),
        Some(resource.clone())
    );
    assert_eq!(resource.to_uri(), uri);
    assert_eq!(resource.kind(), ResourceKind::ProjectEventFeedback);
    assert_eq!(resource.project(), Some("cairn"));
    assert_eq!(resource.issue_number(), None);
    assert!(resource
        .label(&LabelContext::default())
        .contains("event feedback"));
    assert_eq!(parse_uri("cairn://channels/ambient"), None);
    assert_eq!(
        parse_uri(&["cairn://channels/ambient", "/feedback"].concat()),
        None
    );
}

#[test]
fn the_thread_coordinate_renders_as_a_thread_address() {
    assert_eq!(
        build_node_uri("cairn", 0, 0, "thread-ux"),
        "cairn://p/cairn/thread-ux"
    );
    assert_eq!(
        build_node_artifact_uri_named("cairn", 0, 0, "thread-ux", Some("plan")),
        "cairn://p/cairn/thread-ux/plan"
    );
    assert_eq!(
        build_node_terminal_uri("cairn", 0, 0, "thread-ux", "smoke"),
        "cairn://p/cairn/thread-ux/terminal/smoke"
    );
    assert_eq!(
        build_task_chat_uri("cairn", 0, 0, "thread-ux", "probe"),
        "cairn://p/cairn/thread-ux/task/probe/chat"
    );
    // The task home a delegated child reports is the same address its own
    // sub-resources hang off.
    assert_eq!(
        build_job_base_uri("cairn", 0, 0, "probe", Some("thread-ux")),
        build_thread_task_uri("cairn", &ThreadHome::top("thread-ux"), "probe")
    );
    // An ordinary node coordinate is untouched.
    assert_eq!(
        build_node_uri("cairn", 12, 1, "builder"),
        "cairn://p/cairn/12/1/builder"
    );
}

/// The `(0, 0)` sentinel is only safe because no URI can spell it: every numeric
/// segment of a node URI parses through `parse_positive_i32`. If that ever
/// loosened, a real URI could collide with a thread's internal coordinate.
#[test]
fn thread_coordinate_is_unspellable() {
    for uri in [
        "cairn://p/cairn/0/0/builder",
        "cairn://p/cairn/0/0/builder/todos",
        "cairn://p/cairn/0/1/builder",
        "cairn://p/cairn/1/0/builder",
    ] {
        assert!(
            !matches!(parse_uri(uri), Some(CairnResource::Node { .. })),
            "{uri} must not parse as a node coordinate"
        );
    }
    assert_eq!(
        NodeAddress::new(0, 0, "thread-ux"),
        NodeAddress::Thread {
            home: ThreadHome::top("thread-ux")
        }
    );
}

#[test]
fn parses_symbol_resources_all_forms() {
    assert_eq!(
        parse_uri("cairn://p/cairn/12/1/builder/symbols"),
        Some(CairnResource::NodeSymbols {
            project: "cairn".to_string(),
            number: 12,
            exec_seq: 1,
            node_id: "builder".to_string(),
            symbol: None,
        })
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/12/1/builder/symbols/build_widget"),
        Some(CairnResource::NodeSymbols {
            project: "cairn".to_string(),
            number: 12,
            exec_seq: 1,
            node_id: "builder".to_string(),
            symbol: Some("build_widget".to_string()),
        })
    );
    // A `::`-qualified symbol survives as one segment.
    assert_eq!(
        parse_uri("cairn://p/cairn/12/1/builder/symbols/Foo::bar"),
        Some(CairnResource::NodeSymbols {
            project: "cairn".to_string(),
            number: 12,
            exec_seq: 1,
            node_id: "builder".to_string(),
            symbol: Some("Foo::bar".to_string()),
        })
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/symbols"),
        Some(CairnResource::ProjectSymbols {
            project: "cairn".to_string(),
            symbol: None,
        })
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/symbols/build_widget"),
        Some(CairnResource::ProjectSymbols {
            project: "cairn".to_string(),
            symbol: Some("build_widget".to_string()),
        })
    );
}

/// The executor verbs are gone, not aliased: their address is refused with the
/// MCP server and selector that replace it, while the executor page still reads.
#[test]
fn an_executor_verb_address_is_refused_naming_its_replacement() {
    for uri in [
        "cairn://executors/local/look",
        "cairn://executors/Local/look?x=1",
    ] {
        assert_eq!(parse_uri(uri), None, "{uri}");
        let refusal = removed_executor_verb_refusal(uri).unwrap();
        assert!(refusal.contains("cairn://mcp/axon/look"), "{refusal}");
        assert!(refusal.contains("executor:{name:\"local\"}"), "{refusal}");
        assert!(
            refusal.starts_with("`cairn://executors/local/look` was removed"),
            "{refusal}"
        );
    }
    assert!(
        removed_executor_verb_refusal("cairn://executors/local/look/extra")
            .unwrap()
            .contains("cairn://mcp/axon/look\"")
    );
    assert_eq!(
        removed_executor_verb_refusal("cairn://executors/local"),
        None
    );
    assert_eq!(
        removed_executor_verb_refusal("cairn://executors/local/"),
        None
    );
    assert_eq!(
        parse_uri("cairn://executors/local"),
        Some(CairnResource::Executor {
            name: "local".to_string()
        })
    );
}

#[test]
fn symbols_segment_is_reserved_not_an_artifact() {
    assert!(is_reserved_node_segment("symbols"));
    // `.../node/symbols` must parse as NodeSymbols, never a NodeArtifact named "symbols".
    assert!(matches!(
        parse_uri("cairn://p/cairn/12/1/builder/symbols"),
        Some(CairnResource::NodeSymbols { .. })
    ));
}

#[test]
fn symbol_uris_round_trip() {
    for uri in [
        "cairn://p/cairn/12/1/builder/symbols",
        "cairn://p/cairn/12/1/builder/symbols/build_widget",
        "cairn://p/cairn/symbols",
        "cairn://p/cairn/symbols/build_widget",
    ] {
        assert_eq!(parse_uri(uri).unwrap().to_uri(), uri, "round-trip {uri}");
    }
}

#[test]
fn parses_and_builds_posts_resources() {
    let cases = [
        ("cairn://posts", CairnResource::Posts),
        ("cairn://posts/42", CairnResource::Post { id: 42 }),
        (
            "cairn://posts/1/comments/2",
            CairnResource::PostComment {
                post_id: 1,
                comment_id: 2,
            },
        ),
        (
            "cairn://p/cairn/posts",
            CairnResource::ProjectPosts {
                project: "cairn".to_string(),
            },
        ),
    ];
    for (uri, resource) in cases {
        assert_eq!(parse_uri(uri), Some(resource.clone()));
        assert_eq!(resource.to_uri(), uri);
    }
    assert_eq!(parse_uri("cairn://posts/0"), None);
    assert_eq!(parse_uri("cairn://posts/not-an-integer"), None);
    assert_eq!(parse_uri("cairn://posts/1/comments/0"), None);
    assert_eq!(parse_uri("cairn://posts/1/comments"), None);
    assert_eq!(
        parse_uri("cairn://p/cairn/posts"),
        Some(CairnResource::ProjectPosts {
            project: "cairn".to_string()
        })
    );
}

/// A feed is addressed exactly where the home it belongs to is: under a node,
/// under a sub-agent task, and — as an opaque thread path the core resolves —
/// under a thread.
#[test]
fn parses_and_builds_the_home_feed() {
    let node = CairnResource::HomeFeed {
        project: "cairn".to_string(),
        number: 42,
        exec_seq: 2,
        node_id: "builder".to_string(),
        task_name: None,
    };
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/feed"),
        Some(node.clone())
    );
    assert_eq!(node.to_uri(), "cairn://p/cairn/42/2/builder/feed");
    assert_eq!(node.kind(), ResourceKind::HomeFeed);

    let task = CairnResource::HomeFeed {
        project: "cairn".to_string(),
        number: 42,
        exec_seq: 2,
        node_id: "builder".to_string(),
        task_name: Some("probe".to_string()),
    };
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/task/probe/feed"),
        Some(task.clone())
    );
    assert_eq!(
        task.to_uri(),
        "cairn://p/cairn/42/2/builder/task/probe/feed"
    );

    // Reserved, so a node artifact can never be named `feed`, and a thread's
    // own feed renders at the thread address rather than a `0/0` coordinate.
    assert!(is_reserved_node_segment("feed"));
    assert_eq!(
        parse_uri("cairn://p/cairn/design-review/feed"),
        Some(CairnResource::Thread {
            project: "cairn".into(),
            home: ThreadHome::top("design-review"),
            path: vec!["feed".to_string()],
        })
    );
    assert_eq!(
        CairnResource::HomeFeed {
            project: "cairn".to_string(),
            number: 0,
            exec_seq: 0,
            node_id: "design-review".to_string(),
            task_name: None,
        }
        .to_uri(),
        "cairn://p/cairn/design-review/feed"
    );
}

#[test]
fn parses_canonical_project_resources() {
    assert_eq!(
        parse_uri("cairn://p/cairn/123/changed"),
        Some(CairnResource::Changed {
            project: "cairn".to_string(),
            number: 123,
        })
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/issues"),
        Some(CairnResource::ProjectIssues {
            project: "cairn".to_string(),
        })
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/messages"),
        Some(CairnResource::ProjectMessages {
            project: "cairn".to_string(),
        })
    );
}

#[test]
fn parses_and_roundtrips_node_and_task_messages() {
    // Node `/messages` is the canonical node messaging target.
    let node = parse_uri("cairn://p/cairn/42/2/builder/messages");
    assert_eq!(
        node,
        Some(CairnResource::NodeMessages {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
        })
    );
    assert_eq!(
        node.unwrap().to_uri(),
        "cairn://p/cairn/42/2/builder/messages"
    );

    // Task `/messages` is the sub-agent analogue.
    let task = parse_uri("cairn://p/cairn/42/2/builder/task/review/messages");
    assert_eq!(
        task,
        Some(CairnResource::TaskMessages {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
            task_name: "review".to_string(),
        })
    );
    assert_eq!(
        task.unwrap().to_uri(),
        "cairn://p/cairn/42/2/builder/task/review/messages"
    );

    // `/messages` is not mistaken for a type-named artifact.
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/messages").map(|r| r.kind()),
        Some(ResourceKind::NodeMessages)
    );
}

#[test]
fn parses_and_roundtrips_settings_family() {
    assert_eq!(parse_uri("cairn://settings"), Some(CairnResource::Settings));
    assert_eq!(CairnResource::Settings.to_uri(), "cairn://settings");
    assert_eq!(CairnResource::Settings.kind(), ResourceKind::Settings);
    assert_eq!(CairnResource::Settings.project(), None);

    assert_eq!(parse_uri("cairn://projects"), Some(CairnResource::Projects));
    assert_eq!(CairnResource::Projects.to_uri(), "cairn://projects");
    assert_eq!(CairnResource::Projects.kind(), ResourceKind::Projects);

    let ps = parse_uri("cairn://p/cairn/settings");
    assert_eq!(
        ps,
        Some(CairnResource::ProjectSettings {
            project: "cairn".to_string(),
        })
    );
    let ps = ps.unwrap();
    assert_eq!(ps.to_uri(), "cairn://p/cairn/settings");
    assert_eq!(ps.kind(), ResourceKind::ProjectSettings);
    assert_eq!(ps.project(), Some("cairn"));
    assert_eq!(ps.issue_number(), None);

    // `settings` is not parsed as an issue number.
    assert_eq!(
        parse_uri("cairn://p/cairn/settings").map(|r| r.kind()),
        Some(ResourceKind::ProjectSettings)
    );
}

#[test]
fn parses_and_roundtrips_websearch() {
    assert_eq!(
        parse_uri("cairn://search/web"),
        Some(CairnResource::SearchWeb)
    );
    assert_eq!(CairnResource::SearchWeb.to_uri(), "cairn://search/web");
    assert_eq!(CairnResource::SearchWeb.kind(), ResourceKind::SearchWeb);
    assert_eq!(CairnResource::SearchWeb.project(), None);
    assert_eq!(CairnResource::SearchWeb.issue_number(), None);
    // The query rides in ?q=; parse_uri ignores the query like every resource.
    assert_eq!(
        parse_uri("cairn://search/web?q=rust async"),
        Some(CairnResource::SearchWeb)
    );
}

#[test]
fn parses_and_roundtrips_help() {
    assert_eq!(parse_uri("cairn://help"), Some(CairnResource::Help));
    assert_eq!(CairnResource::Help.to_uri(), "cairn://help");
    assert_eq!(CairnResource::Help.kind(), ResourceKind::Help);
    assert_eq!(CairnResource::Help.project(), None);
}

#[test]
fn parses_and_roundtrips_logs() {
    assert_eq!(parse_uri("cairn://logs"), Some(CairnResource::Logs));
    assert_eq!(CairnResource::Logs.to_uri(), "cairn://logs");
    assert_eq!(CairnResource::Logs.kind(), ResourceKind::Logs);
    assert_eq!(CairnResource::Logs.project(), None);
    // Read-only logical resource: not a UI deep-link.
    // Query strings do not affect resource identity.
    assert_eq!(
        parse_uri("cairn://logs?process=mcp&grep=ERROR"),
        Some(CairnResource::Logs)
    );
}

/// The fleet collection is workspace-scoped: machines are not owned by
/// projects, so it sits at the root beside `cairn://skills`.
#[test]
fn parses_and_roundtrips_the_executor_collection() {
    assert_eq!(
        parse_uri("cairn://executors"),
        Some(CairnResource::Executors)
    );
    assert_eq!(CairnResource::Executors.to_uri(), "cairn://executors");
    assert_eq!(CairnResource::Executors.kind(), ResourceKind::Executors);
    assert_eq!(CairnResource::Executors.project(), None);
    assert_eq!(CairnResource::Executors.issue_number(), None);
}

/// A name in the URI is normalized by the same helper placement uses, so the
/// address an agent reads out of the collection and a label an operator typed
/// reach the same machine. Without that, a resource could be readable at one
/// spelling and targetable only at another.
#[test]
fn an_executor_uri_normalizes_to_the_name_placement_accepts() {
    let expected = CairnResource::Executor {
        name: "bglab-ub".to_string(),
    };
    for uri in [
        "cairn://executors/bglab-ub",
        "cairn://executors/BGLab-UB",
        "cairn://executors/bglab_ub",
    ] {
        assert_eq!(parse_uri(uri), Some(expected.clone()), "{uri}");
    }
    assert_eq!(expected.to_uri(), "cairn://executors/bglab-ub");
    assert_eq!(expected.kind(), ResourceKind::Executor);
    assert_eq!(expected.project(), None);
    // A segment carrying nothing that can be part of an address is not an
    // executor URI at all, rather than an executor named "".
    assert_eq!(parse_uri("cairn://executors/---"), None);
}

#[test]
fn parses_type_named_node_artifact() {
    // A trailing non-reserved segment is a type-named artifact.
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/plan"),
        Some(CairnResource::NodeArtifact {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
            name: Some("plan".to_string()),
        })
    );
    // Round-trips back to the same type-named URI.
    assert_eq!(
        CairnResource::NodeArtifact {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
            name: Some("plan".to_string()),
        }
        .to_uri(),
        "cairn://p/cairn/42/2/builder/plan"
    );
    // The literal `artifact` keyword is the generic (name: None) alias.
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/artifact"),
        Some(CairnResource::NodeArtifact {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
            name: None,
        })
    );
}

#[test]
fn reserved_segments_are_not_artifacts() {
    // `chat` is reserved and must parse as NodeChat, never an artifact named "chat".
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/chat"),
        Some(CairnResource::NodeChat {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
        })
    );
    assert!(is_reserved_node_segment("chat"));
    assert!(is_reserved_node_segment("todos"));
    assert!(!is_reserved_node_segment("plan"));
    assert!(!is_reserved_node_segment("pr"));
}

#[test]
fn parses_type_named_task_artifact() {
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/task/Explore/result"),
        Some(CairnResource::TaskArtifact {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
            task_name: "Explore".to_string(),
            name: Some("result".to_string()),
        })
    );
}

#[test]
fn parses_and_roundtrips_task_base() {
    // The task job base — the analogue of a node base. Regression: this used
    // to fall through to `None`, so a sub-agent's home URI was rejected and
    // `cairn:~/...` shorthand could not resolve.
    let uri = "cairn://p/cairn/1174/1/planner/task/cairn-1171";
    let parsed = parse_uri(uri);
    assert_eq!(
        parsed,
        Some(CairnResource::Task {
            project: "cairn".to_string(),
            number: 1174,
            exec_seq: 1,
            node_id: "planner".to_string(),
            task_name: "cairn-1171".to_string(),
        })
    );
    // Round-trips back to the same string (distinct from the artifact form).
    assert_eq!(parsed.unwrap().to_uri(), uri);
}

#[test]
fn task_base_built_by_build_job_base_uri_parses() {
    // The exact path the orchestrator uses to stamp CAIRN_HOME_URI for a task.
    let built = build_job_base_uri("cairn", 1174, 1, "cairn-1171", Some("planner"));
    assert!(
        parse_uri(&built).is_some(),
        "task home URI must parse: {built}"
    );
}

#[test]
fn chat_full_uri_no_longer_parses() {
    // The `full` segment was renamed to `raw`; the old spelling must 404 so
    // the removal is deliberate rather than a silent dual-name.
    assert!(parse_uri("cairn://p/cairn/42/2/builder/chat/full").is_none());
    assert!(parse_uri("cairn://p/cairn/42/2/builder/task/Explore/chat/full").is_none());
}

#[test]
fn parses_and_roundtrips_browsers() {
    let node = CairnResource::NodeBrowser {
        project: "cairn".to_string(),
        number: 42,
        exec_seq: 2,
        node_id: "builder".to_string(),
        slug: "main".to_string(),
    };
    assert_eq!(node.to_uri(), "cairn://p/cairn/42/2/builder/browser/main");
    assert_eq!(parse_uri(&node.to_uri()), Some(node.clone()));
    assert_eq!(node.kind(), ResourceKind::NodeBrowser);

    let task = CairnResource::TaskBrowser {
        project: "cairn".to_string(),
        number: 42,
        exec_seq: 2,
        node_id: "builder".to_string(),
        task_name: "Explore".to_string(),
        slug: "main".to_string(),
    };
    assert_eq!(
        task.to_uri(),
        "cairn://p/cairn/42/2/builder/task/Explore/browser/main"
    );
    assert_eq!(parse_uri(&task.to_uri()), Some(task.clone()));
    assert_eq!(task.kind(), ResourceKind::TaskBrowser);

    let project = CairnResource::ProjectBrowser {
        project: "cairn".to_string(),
        slug: "main".to_string(),
    };
    assert_eq!(project.to_uri(), "cairn://p/cairn/browser/main");
    assert_eq!(parse_uri(&project.to_uri()), Some(project.clone()));
    assert_eq!(project.kind(), ResourceKind::ProjectBrowser);
}

#[test]
fn bare_browser_defaults_slug() {
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/browser"),
        Some(CairnResource::NodeBrowser {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
            slug: "default".to_string(),
        })
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/task/Explore/browser"),
        Some(CairnResource::TaskBrowser {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
            task_name: "Explore".to_string(),
            slug: "default".to_string(),
        })
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/browser"),
        Some(CairnResource::ProjectBrowser {
            project: "cairn".to_string(),
            slug: "default".to_string(),
        })
    );
}

#[test]
fn project_browser_arm_precedes_issue_arm() {
    // A numeric project-browser slug must resolve as ProjectBrowser, not as
    // an issue: the `[p, project, "browser", slug]` arm must precede the
    // `[p, project, number]` issue arm.
    assert_eq!(
        parse_uri("cairn://p/cairn/browser/123"),
        Some(CairnResource::ProjectBrowser {
            project: "cairn".to_string(),
            slug: "123".to_string(),
        })
    );
    // And a bare numeric segment is still an issue.
    assert_eq!(
        parse_uri("cairn://p/cairn/123"),
        Some(CairnResource::Issue {
            project: "cairn".to_string(),
            number: 123,
        })
    );
}

#[test]
fn parses_node_and_task_resources() {
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/chat/raw"),
        Some(CairnResource::NodeChatRaw {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
        })
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/task/Explore/chat/turn/3"),
        Some(CairnResource::TaskChatTurn {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
            task_name: "Explore".to_string(),
            turn_seq: 3,
        })
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/chat/1/0"),
        Some(CairnResource::NodeChatEvent {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
            run_seq: 1,
            event_seq: 0,
        })
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/task/Explore/chat/1/0"),
        Some(CairnResource::TaskChatEvent {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
            task_name: "Explore".to_string(),
            run_seq: 1,
            event_seq: 0,
        })
    );
}

/// A sub-agent task's question nests under its parent node exactly as its
/// permission does, and both shapes project to one [`QuestionAddress`].
#[test]
fn a_task_question_nests_under_its_parent_node() {
    let uri = "cairn://p/cairn/42/2/builder/task/probe/questions/q-1";
    let resource = parse_uri(uri).expect("the nested task question parses");
    assert_eq!(resource.kind(), ResourceKind::TaskQuestion);
    assert_eq!(resource.to_uri(), uri);
    assert_eq!(
        build_task_question_uri("cairn", 42, 2, "builder", "probe", "q-1"),
        uri
    );
    assert_eq!(
        resource.as_question(),
        Some(QuestionAddress {
            project: "cairn",
            number: 42,
            exec_seq: 2,
            node_id: "builder".into(),
            task_name: Some("probe"),
            segment: "q-1",
        })
    );
    let collection = parse_uri("cairn://p/cairn/42/2/builder/task/probe/questions")
        .expect("the nested task questions collection parses");
    assert_eq!(collection.kind(), ResourceKind::TaskQuestions);
    assert_eq!(collection.as_question(), None);
    let node = parse_uri("cairn://p/cairn/42/2/builder/questions/q-1").unwrap();
    assert_eq!(node.as_question().and_then(|q| q.task_name), None);
}

/// A task delegates as a node does: its own `tasks` collection is addressed
/// beneath it, and the task it spawns nests beneath it by task path, so every
/// task-level resource of a grandchild parses and builds back to itself. The
/// collection is the address the delegation bug report saw refused as
/// malformed.
#[test]
fn a_task_delegates_and_its_task_nests_beneath_it() {
    let task_tasks = "cairn://p/cairn/8050/1/builder/task/bound-final/tasks";
    let collection = CairnResource::NodeTasks {
        project: "cairn".to_string(),
        number: 8050,
        exec_seq: 1,
        node_id: "builder".to_string(),
        task_name: Some("bound-final".to_string()),
    };
    assert_eq!(classify_uri(task_tasks), Ok(collection.clone()));
    assert_eq!(collection.to_uri(), task_tasks);

    let task = |path: &str| CairnResource::Task {
        project: "cairn".to_string(),
        number: 42,
        exec_seq: 2,
        node_id: "builder".to_string(),
        task_name: path.to_string(),
    };
    let grandchild = "cairn://p/cairn/42/2/builder/task/review/task/probe";
    assert_eq!(parse_uri(grandchild), Some(task("review/task/probe")));
    assert_eq!(task("review/task/probe").to_uri(), grandchild);
    // Three generations fold the same way, and a task literally named `task`
    // is still one generation.
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/task/a/task/task/task/c"),
        Some(task("a/task/task/task/c"))
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/task/task"),
        Some(task("task"))
    );
    // A trailing lone `task` is no generation, and stays refused.
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/task/review/task"),
        None
    );

    for (suffix, kind) in [
        ("chat", ResourceKind::TaskChat),
        ("messages", ResourceKind::TaskMessages),
        ("todos", ResourceKind::JobTodos),
        ("tasks", ResourceKind::NodeTasks),
        ("questions/q-1", ResourceKind::TaskQuestion),
        ("permissions/perm-1", ResourceKind::TaskPermission),
        ("terminal/build", ResourceKind::TaskTerminal),
        ("return", ResourceKind::TaskArtifact),
    ] {
        let uri = format!("{grandchild}/{suffix}");
        let parsed = parse_uri(&uri).unwrap_or_else(|| panic!("{uri} should parse"));
        assert_eq!(parsed.kind(), kind, "{uri}");
        assert_eq!(parsed.to_uri(), uri);
    }

    // Under a thread, the resolver folds the chain the same way.
    let thread = parse_uri("cairn://p/cairn/design-review/task/review/task/probe/tasks")
        .map(|resource| delegate_thread_descendant(resource).unwrap());
    assert_eq!(
        thread,
        Some(CairnResource::NodeTasks {
            project: "cairn".to_string(),
            number: 0,
            exec_seq: 0,
            node_id: "design-review".to_string(),
            task_name: Some("review/task/probe".to_string()),
        })
    );
    assert_eq!(
        thread.unwrap().to_uri(),
        "cairn://p/cairn/design-review/task/review/task/probe/tasks"
    );
}

#[test]
fn parses_and_roundtrips_node_tasks_and_questions() {
    let cases = [
        (
            "cairn://p/cairn/42/2/builder/tasks",
            CairnResource::NodeTasks {
                project: "cairn".to_string(),
                number: 42,
                exec_seq: 2,
                node_id: "builder".to_string(),
                task_name: None,
            },
        ),
        (
            "cairn://p/cairn/42/2/builder/questions",
            CairnResource::NodeQuestions {
                project: "cairn".to_string(),
                number: 42,
                exec_seq: 2,
                node_id: "builder".to_string(),
            },
        ),
        (
            "cairn://p/cairn/42/2/builder/questions/q-1",
            CairnResource::NodeQuestion {
                project: "cairn".to_string(),
                number: 42,
                exec_seq: 2,
                node_id: "builder".to_string(),
                segment: "q-1".to_string(),
            },
        ),
        (
            "cairn://p/cairn/42/2/builder/permissions",
            CairnResource::NodePermissions {
                project: "cairn".to_string(),
                number: 42,
                exec_seq: 2,
                node_id: "builder".to_string(),
            },
        ),
        (
            "cairn://p/cairn/42/2/builder/permissions/perm-1",
            CairnResource::NodePermission {
                project: "cairn".to_string(),
                number: 42,
                exec_seq: 2,
                node_id: "builder".to_string(),
                segment: "perm-1".to_string(),
            },
        ),
    ];
    for (uri, expected) in cases {
        assert_eq!(parse_uri(uri), Some(expected.clone()));
        assert_eq!(expected.to_uri(), uri);
    }
}

#[test]
fn parse_uri_keeps_path_only_compatibility_with_queries() {
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/terminal/dev?full=true"),
        Some(CairnResource::NodeTerminal {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
            slug: "dev".to_string(),
        })
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/task/Explore/terminal/ci?new=true"),
        Some(CairnResource::TaskTerminal {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
            task_name: "Explore".to_string(),
            slug: "ci".to_string(),
        })
    );
}

#[test]
fn parses_and_roundtrips_task_terminal() {
    let uri = "cairn://p/cairn/42/2/builder/task/Explore/terminal/ci";
    let parsed = parse_uri(uri);
    assert_eq!(
        parsed,
        Some(CairnResource::TaskTerminal {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
            task_name: "Explore".to_string(),
            slug: "ci".to_string(),
        })
    );
    let resource = parsed.unwrap();
    assert_eq!(resource.to_uri(), uri);
    assert_eq!(resource.kind(), ResourceKind::TaskTerminal);
    assert_eq!(resource.project(), Some("cairn"));
}

#[test]
fn rejects_legacy_roots_and_invalid_paths() {
    assert!(parse_uri("cairn://CAIRN/42").is_none());
    assert!(parse_uri("cairn://ws/skills").is_none());
    assert!(parse_uri("cairn://p").is_none());
    assert!(parse_uri("cairn://p/cairn/comments").is_none());
    assert!(parse_uri("cairn://p/cairn/42/pr").is_none());
    // Note: a trailing non-reserved segment like `.../builder/diff` is now a
    // valid type-named artifact (see parses_type_named_node_artifact), not an error.
    assert!(parse_uri("cairn://p/cairn/42/0/builder").is_none());
    assert!(parse_uri("cairn://").is_none());
}

#[test]
fn serializes_canonical_uris() {
    assert_eq!(build_project_uri("cairn"), "cairn://p/cairn");
    assert_eq!(build_project_issues_uri("cairn"), "cairn://p/cairn/issues");
    assert_eq!(build_issue_uri("cairn", 42), "cairn://p/cairn/42");
    assert_eq!(
        build_node_terminal_uri("cairn", 42, 2, "builder", "dev"),
        "cairn://p/cairn/42/2/builder/terminal/dev"
    );
    assert_eq!(
        build_task_terminal_uri("cairn", 42, 2, "builder", "Explore", "ci"),
        "cairn://p/cairn/42/2/builder/task/Explore/terminal/ci"
    );
    assert_eq!(
        build_task_artifact_uri("cairn", 42, 2, "builder", "Explore"),
        "cairn://p/cairn/42/2/builder/task/Explore/artifact"
    );
}

#[test]
fn parses_issue_executions_collection() {
    assert_eq!(
        parse_uri("cairn://p/cairn/42/executions"),
        Some(CairnResource::IssueExecutions {
            project: "cairn".to_string(),
            number: 42,
        })
    );
    assert_eq!(
        build_issue_executions_uri("cairn", 42),
        "cairn://p/cairn/42/executions"
    );
}

#[test]
fn parses_first_class_thread_resources() {
    let collection = parse_uri("cairn://p/cairn/threads").unwrap();
    assert_eq!(
        collection,
        CairnResource::ProjectThreads {
            project: "cairn".into()
        }
    );
    assert_eq!(collection.kind(), ResourceKind::ProjectThreads);
    assert_eq!(collection.to_uri(), "cairn://p/cairn/threads");

    for (uri, path) in [
        ("cairn://p/cairn/design-review", vec![]),
        ("cairn://p/cairn/design-review/chat", vec!["chat"]),
        (
            "cairn://p/cairn/design-review/chat/raw",
            vec!["chat", "raw"],
        ),
        (
            "cairn://p/cairn/design-review/chat/turn/2",
            vec!["chat", "turn", "2"],
        ),
        ("cairn://p/cairn/design-review/messages", vec!["messages"]),
        (
            "cairn://p/cairn/design-review/terminal/dev",
            vec!["terminal", "dev"],
        ),
        (
            "cairn://p/cairn/design-review/repl/analysis",
            vec!["repl", "analysis"],
        ),
        ("cairn://p/cairn/design-review/wakes", vec!["wakes"]),
        ("cairn://p/cairn/design-review/eras", vec!["eras"]),
        ("cairn://p/cairn/design-review/plan", vec!["plan"]),
    ] {
        let resource = parse_uri(uri).unwrap();
        assert_eq!(
            resource,
            CairnResource::Thread {
                project: "cairn".into(),
                home: ThreadHome::top("design-review"),
                path: path.into_iter().map(str::to_string).collect(),
            }
        );
        assert_eq!(parse_uri(&resource.to_uri()), Some(resource));
    }
}

/// Retired surfaces stay reserved, so the thread resolver can refuse them with
/// the service shape rather than read them as artifact type-names.
#[test]
fn retired_procedure_and_automation_segments_stay_reserved() {
    assert!(is_reserved_node_segment("procedures"));
    assert!(is_reserved_node_segment("automations"));
}

#[test]
fn numeric_and_reserved_segments_do_not_parse_as_thread_names() {
    assert!(matches!(
        parse_uri("cairn://p/cairn/3404"),
        Some(CairnResource::Issue { number: 3404, .. })
    ));
    for reserved in crate::thread_name::RESERVED_PROJECT_SEGMENTS {
        let uri = format!("cairn://p/cairn/{reserved}");
        assert!(
            !matches!(parse_uri(&uri), Some(CairnResource::Thread { .. })),
            "{reserved}"
        );
    }
}

#[test]
fn retired_thread_alias_does_not_parse() {
    assert_eq!(parse_uri("cairn://p/cairn/t/design-review"), None);
}

#[test]
fn parses_issue_comments_collection_and_member() {
    assert_eq!(
        parse_uri("cairn://p/cairn/12/comments"),
        Some(CairnResource::IssueComments {
            project: "cairn".to_string(),
            number: 12,
        })
    );
    assert_eq!(
        build_issue_comments_uri("cairn", 12),
        "cairn://p/cairn/12/comments"
    );

    let member = parse_uri("cairn://p/cairn/12/comments/3").unwrap();
    assert_eq!(
        member,
        CairnResource::IssueComment {
            project: "cairn".to_string(),
            number: 12,
            comment_seq: 3,
        }
    );
    assert_eq!(member.kind(), ResourceKind::IssueComment);
    assert_eq!(member.project(), Some("cairn"));
    assert_eq!(member.issue_number(), Some(12));
    assert_eq!(member.to_uri(), "cairn://p/cairn/12/comments/3");
    // A non-numeric comment tail is not a valid member URI.
    assert_eq!(parse_uri("cairn://p/cairn/12/comments/not-a-number"), None);

    let collection = parse_uri("cairn://p/cairn/12/comments").unwrap();
    assert_eq!(collection.kind(), ResourceKind::IssueComments);
    assert_eq!(collection.issue_number(), Some(12));
}

#[test]
fn parses_single_execution_snapshot() {
    let resource = parse_uri("cairn://p/cairn/42/executions/2").unwrap();
    assert_eq!(
        resource,
        CairnResource::IssueExecution {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
        }
    );
    assert_eq!(resource.kind(), ResourceKind::IssueExecution);
    assert_eq!(resource.project(), Some("cairn"));
    assert_eq!(resource.issue_number(), Some(42));
    assert_eq!(
        build_issue_execution_uri("cairn", 42, 2),
        "cairn://p/cairn/42/executions/2"
    );
    assert_eq!(resource.to_uri(), "cairn://p/cairn/42/executions/2");
}

/// `.../42/executions/2` and the node shape `.../42/2/builder` are both
/// 5-segment URIs; the literal `executions` in the 4th slot must resolve to
/// a single execution, never a node whose exec_seq parsed there.
#[test]
fn single_execution_does_not_shadow_node() {
    assert_eq!(
        parse_uri("cairn://p/cairn/42/executions/2"),
        Some(CairnResource::IssueExecution {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
        })
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder"),
        Some(CairnResource::Node {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
        })
    );
    // A non-numeric exec_seq under `executions` is malformed, not a node.
    assert_eq!(parse_uri("cairn://p/cairn/42/executions/abc"), None);
}

/// `<node>/checks/requests` is the address agents are taught to wait on for
/// every open request, so it must parse at the node and task level; `checks`
/// alone keeps naming the lanes collection it always did.
#[test]
fn check_requests_uri_parses_beside_checks() {
    let node = "cairn://p/cairn/7322/1/builder/checks/requests";
    let resource = CairnResource::NodeCheckRequests {
        project: "cairn".to_string(),
        number: 7322,
        exec_seq: 1,
        node_id: "builder".to_string(),
    };
    assert_eq!(parse_uri(node), Some(resource.clone()));
    assert_eq!(resource.to_uri(), node);

    let task = "cairn://p/cairn/7322/1/builder/task/probe/checks/requests";
    let resource = CairnResource::TaskCheckRequests {
        project: "cairn".to_string(),
        number: 7322,
        exec_seq: 1,
        node_id: "builder".to_string(),
        task_name: "probe".to_string(),
    };
    assert_eq!(parse_uri(task), Some(resource.clone()));
    assert_eq!(resource.to_uri(), task);

    assert!(matches!(
        parse_uri("cairn://p/cairn/7322/1/builder/checks"),
        Some(CairnResource::NodeChecks { .. })
    ));
    assert!(matches!(
        parse_uri("cairn://p/cairn/7322/1/builder/task/probe/checks"),
        Some(CairnResource::TaskChecks { .. })
    ));
    assert_eq!(
        parse_uri("cairn://p/cairn/7322/1/builder/checks/requests/extra"),
        None
    );
}

#[test]
fn task_checks_uri_parses_and_round_trips() {
    let uri = "cairn://p/cairn/42/2/builder/task/review-rust/checks";
    let resource = CairnResource::TaskChecks {
        project: "cairn".to_string(),
        number: 42,
        exec_seq: 2,
        node_id: "builder".to_string(),
        task_name: "review-rust".to_string(),
    };
    assert_eq!(parse_uri(uri), Some(resource.clone()));
    assert_eq!(resource.to_uri(), uri);
    assert!(matches!(
        parse_uri("cairn://p/cairn/42/2/review-rust/checks"),
        Some(CairnResource::NodeChecks { .. })
    ));
}

#[test]
fn project_vcs_family_parses_each_operation_and_rejects_others() {
    for (op, resource) in [
        (
            "diff",
            CairnResource::ProjectVcsDiff {
                project: "cairn".to_string(),
            },
        ),
        (
            "ancestry",
            CairnResource::ProjectVcsAncestry {
                project: "cairn".to_string(),
            },
        ),
        (
            "log",
            CairnResource::ProjectVcsLog {
                project: "cairn".to_string(),
            },
        ),
        (
            "blame",
            CairnResource::ProjectVcsBlame {
                project: "cairn".to_string(),
            },
        ),
    ] {
        let uri = format!("cairn://p/cairn/vcs/{op}");
        assert_eq!(parse_uri(&uri), Some(resource.clone()));
        assert_eq!(resource.to_uri(), uri);
        assert_eq!(resource.project(), Some("cairn"));
        assert_eq!(resource.issue_number(), None);
    }
    assert_eq!(parse_uri("cairn://p/cairn/vcs/tree"), None);
    assert!(crate::thread_name::validate_thread_name("vcs").is_err());
}

#[test]
fn project_check_results_uri_parses_and_round_trips() {
    let uri = "cairn://p/cairn/check-results/main";
    let resource = CairnResource::ProjectCheckResults {
        project: "cairn".to_string(),
        revision: "main".to_string(),
    };
    assert_eq!(parse_uri(uri), Some(resource.clone()));
    assert_eq!(resource.to_uri(), uri);
    assert_eq!(parse_uri("cairn://p/cairn/check-results/"), None);
}

/// Kinds whose canonical address still renders a storage id, each a known
/// debt rather than a choice: model sessions and clients and inference
/// verifications and generations are keyed by their UUID or hex id, and an
/// image's content-hash permalink is its content-store key. cairn/7650 moved
/// check requests, observations, messages, operator requests and run batches
/// to numbers; cairn/7693 owns these. This list only shrinks: a new kind
/// declares a short handle (docs/agent-facing-identifiers.md). A client's
/// inbox is its client's address plus `/messages`, so it carries the same
/// debt and leaves with it.
const STORAGE_ID_SEGMENT_DEBT: &[ResourceKind] = &[
    ResourceKind::ModelsSession,
    ResourceKind::ModelsClient,
    ResourceKind::ModelsClientMessages,
    ResourceKind::InferenceVerification,
    ResourceKind::InferenceGeneration,
    ResourceKind::ProjectImage,
];

/// No canonical address renders a storage id (cairn/3143): every sampled
/// address is free of a UUID-shaped segment and of a run of sixteen or more hex
/// characters, outside the named debt above. The typed builders taking a
/// number are what hold the line at mint sites; this catches a sample, and so
/// a kind, that regressed.
#[test]
fn no_canonical_address_renders_a_storage_id() {
    // Positive control: the predicate flags both storage-id shapes and passes
    // the short handles canonical addresses use.
    assert!(is_storage_id_segment(
        "2ceba732-1436-45ad-aca2-7ecac587b852"
    ));
    assert!(is_storage_id_segment("06cf896c5e1c4eccb855f24e"));
    assert!(is_storage_id_segment("cli_0011223344556677"));
    for handle in [
        "12",
        "rust-tests@main",
        "builder",
        "perm-3",
        "e884003b",
        "req-1",
    ] {
        assert!(!is_storage_id_segment(handle), "{handle}");
    }
    let offenders: Vec<String> = samples::every_resource_variant()
        .into_iter()
        .filter(|sample| !STORAGE_ID_SEGMENT_DEBT.contains(&sample.resource.kind()))
        .map(|sample| sample.resource.to_uri())
        .filter(|uri| {
            let path = uri.split(['?', '#']).next().unwrap_or(uri);
            path.split('/').any(is_storage_id_segment)
        })
        .collect();
    assert!(
        offenders.is_empty(),
        "these canonical addresses render a storage id; give the kind a short handle \
         (a number allocated in filing order) and a typed builder: {offenders:#?}"
    );
    // And the check itself bites: a UUID-shaped sample would have been caught.
    let uuid = CairnResource::ProjectCheckRequest {
        project: "cairn".into(),
        id: "2ceba732-1436-45ad-aca2-7ecac587b852".into(),
    }
    .to_uri();
    assert!(uuid.split('/').any(is_storage_id_segment));
}

#[test]
fn execution_output_samples_match_their_canonical_paths() {
    let expected = [
        "cairn://p/cairn/42/1/builder/terminal/smoke/output",
        "cairn://p/cairn/42/1/builder/task/review/terminal/build/output",
        "cairn://p/cairn/42/1/builder/batches/run-123/items/0/output",
        "cairn://p/cairn/42/1/builder/task/review/batches/run-123/items/0/output",
        "cairn://p/cairn/uri-parity/terminal/build/output",
        "cairn://p/cairn/uri-parity/task/review/terminal/build/output",
        "cairn://p/cairn/uri-parity/batches/run-123/items/0/output",
        "cairn://p/cairn/uri-parity/task/review/batches/run-123/items/0/output",
    ];
    let samples = samples::execution_output_variants();
    assert_eq!(samples.len(), expected.len());
    for (sample, uri) in samples.into_iter().zip(expected) {
        assert_eq!(sample.resource.to_uri(), uri);
        assert_eq!(
            delegate_thread_descendant(parse_uri(uri).unwrap()).unwrap(),
            sample.resource
        );
    }
}

#[test]
fn execution_output_item_index_is_canonical_and_not_a_query() {
    for home in [
        "42/1/builder",
        "42/1/builder/task/review/task/probe",
        "uri-parity",
        "uri-parity/task/review/task/probe",
    ] {
        let home_uri = format!("cairn://p/cairn/{home}");
        let home = parse_uri(&home_uri).unwrap();
        let terminal = format!("{home_uri}/terminal/build");
        let terminal_resource = delegate_thread_descendant(parse_uri(&terminal).unwrap()).unwrap();
        let terminal_owner = OutputOwner::for_terminal(&terminal_resource).unwrap();
        let output = format!("{terminal}/output");
        assert_eq!(terminal_owner.uri(), output);
        assert_eq!(
            delegate_thread_descendant(parse_uri(&output).unwrap()).unwrap(),
            CairnResource::ExecutionOutput {
                owner: terminal_owner
            },
        );
        let bad_tail = format!("{terminal}/log");
        assert!(parse_uri(&bad_tail)
            .and_then(|r| delegate_thread_descendant(r).ok())
            .is_none());

        let batch = format!("{home_uri}/batches/run-123");
        let resolve = |path: &str| {
            parse_uri(&format!("{batch}/{path}")).and_then(|r| delegate_thread_descendant(r).ok())
        };
        for item in [0, 12, u32::MAX] {
            let path = format!("items/{item}/output");
            let owner = OutputOwner::for_batch_item(&home, "run-123".into(), item).unwrap();
            assert_eq!(owner.uri(), format!("{batch}/{path}"));
            assert_eq!(
                resolve(&path),
                Some(CairnResource::ExecutionOutput { owner })
            );
        }
        for invalid in ["", "00", "01", "+1", "-1", "4294967296", "%31"] {
            assert_eq!(resolve(&format!("items/{invalid}/output")), None);
        }
        assert_eq!(resolve("items/0/output/extra"), None);
        assert_eq!(resolve("items/0/x"), None);
        assert_eq!(resolve("items/0"), None);
        assert_eq!(resolve("items/output?item=0"), None);
    }
}

/// Every `CairnResource` variant survives its own canonical URI.
///
/// Driven by [`samples::every_resource_variant`], which is exhaustive over the
/// enum by construction, so a variant added without a round-trip case fails to
/// compile rather than going untested. The list this replaced was hand-written
/// and could not fail when a case was MISSING — which is how `to_uri` came to
/// render thread `procedures`, `automations`, and `db` addresses that
/// `parse_uri` read back as anonymous thread paths (CAIRN-4725).
#[test]
fn round_trips_every_resource_family() {
    for sample in samples::every_resource_variant() {
        let uri = sample.resource.to_uri();
        let parsed =
            parse_uri(&uri).unwrap_or_else(|| panic!("{uri} must parse back into a resource"));
        match sample.round_trip {
            samples::RoundTrip::Parser => assert_eq!(
                parsed, sample.resource,
                "{uri} must parse back into the variant that built it"
            ),
            // A thread sub-resource. The parser owns none of the thread
            // sub-path vocabulary: it stops at `Thread { path }` and hands the
            // segments on untouched, and `thread::delegate_thread_descendant`
            // is the single reader that names the
            // variant. Asserting the re-render here is what makes the handoff
            // LOSSLESS — the resolver receives exactly the address the builder
            // wrote. `thread::tests` closes the other half of the trip.
            samples::RoundTrip::ThreadResolver => {
                assert!(
                    matches!(parsed, CairnResource::Thread { .. }),
                    "{uri} is a thread sub-resource, so the parser must stop at \
                     Thread {{ path }} and leave the meaning to the thread resolver; got {parsed:?}"
                );
                assert_eq!(
                    parsed.to_uri(),
                    uri,
                    "the generic thread form must carry the whole address forward"
                );
            }
        }
    }
}

#[test]
fn parses_job_todos_node_and_task_forms() {
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/todos"),
        Some(CairnResource::JobTodos {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
            task_name: None,
        })
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/task/Explore/todos"),
        Some(CairnResource::JobTodos {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
            task_name: Some("Explore".to_string()),
        })
    );
    assert_eq!(
        build_job_todos_uri("cairn", 42, 2, "builder", None),
        "cairn://p/cairn/42/2/builder/todos"
    );
    assert_eq!(
        build_job_todos_uri("cairn", 42, 2, "builder", Some("Explore")),
        "cairn://p/cairn/42/2/builder/task/Explore/todos"
    );
}

#[test]
fn job_todos_uri_keeps_path_only_compatibility_with_queries() {
    // parse_uri strips the query; query rejection is enforced at the handler.
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/todos?limit=3"),
        Some(CairnResource::JobTodos {
            project: "cairn".to_string(),
            number: 42,
            exec_seq: 2,
            node_id: "builder".to_string(),
            task_name: None,
        })
    );
}

#[test]
fn parses_bug_resource() {
    assert_eq!(parse_uri("cairn://bug"), Some(CairnResource::Bug));
    assert_eq!(build_bug_uri(), "cairn://bug");
    assert_eq!(CairnResource::Bug.project(), None);
}

#[test]
fn parses_and_round_trips_dev_resources() {
    // The collection entrypoint and its two sub-tools parse and round-trip.
    assert_eq!(parse_uri("cairn://dev"), Some(CairnResource::Dev));
    assert_eq!(parse_uri("cairn://dev/db"), Some(CairnResource::DevDb));
    assert_eq!(parse_uri("cairn://dev/pid"), Some(CairnResource::DevPid));
    assert_eq!(CairnResource::Dev.to_uri(), "cairn://dev");
    assert_eq!(CairnResource::DevDb.to_uri(), "cairn://dev/db");
    assert_eq!(CairnResource::DevPid.to_uri(), "cairn://dev/pid");
    // The flat legacy name is replaced outright, not aliased.
    assert_eq!(parse_uri("cairn://dev-db"), None);
    // An unknown sub-tool does not parse.
    assert_eq!(parse_uri("cairn://dev/bogus"), None);
    // None of them carry project or navigation scope.
    for resource in [
        CairnResource::Dev,
        CairnResource::DevDb,
        CairnResource::DevPid,
    ] {
        assert_eq!(resource.project(), None);
    }
}

#[test]
fn parses_and_round_trips_mcp_resources() {
    // Top-level: list servers.
    assert_eq!(
        parse_uri("cairn://mcp"),
        Some(CairnResource::Mcp {
            server: None,
            resource: None,
        })
    );
    // Server scope: list tools/resources.
    assert_eq!(
        parse_uri("cairn://mcp/playwright"),
        Some(CairnResource::Mcp {
            server: Some("playwright".to_string()),
            resource: None,
        })
    );
    // Tool target (for run).
    assert_eq!(
        parse_uri("cairn://mcp/playwright/browser_navigate"),
        Some(CairnResource::Mcp {
            server: Some("playwright".to_string()),
            resource: Some("browser_navigate".to_string()),
        })
    );
    // External resource URI tail kept intact, including '/' and '://'.
    let r = parse_uri("cairn://mcp/linear/issue://ABC-1/sub").unwrap();
    assert_eq!(
        r,
        CairnResource::Mcp {
            server: Some("linear".to_string()),
            resource: Some("issue://ABC-1/sub".to_string()),
        }
    );
    assert_eq!(r.to_uri(), "cairn://mcp/linear/issue://ABC-1/sub");
    // The external resource tail may carry its own '?query', which must NOT
    // be consumed as Cairn-side query params.
    let q = parse_uri("cairn://mcp/linear/https://api.example.com/items?limit=10").unwrap();
    assert_eq!(
        q,
        CairnResource::Mcp {
            server: Some("linear".to_string()),
            resource: Some("https://api.example.com/items?limit=10".to_string()),
        }
    );
    assert_eq!(
        q.to_uri(),
        "cairn://mcp/linear/https://api.example.com/items?limit=10"
    );
    // Round-trip the simpler forms.
    for uri in [
        "cairn://mcp",
        "cairn://mcp/playwright",
        "cairn://mcp/playwright/browser_navigate",
    ] {
        assert_eq!(parse_uri(uri).unwrap().to_uri(), uri);
    }
    assert_eq!(parse_uri("cairn://mcp").unwrap().project(), None);
    assert_eq!(parse_uri("cairn://mcp").unwrap().kind(), ResourceKind::Mcp);
}

#[test]
fn parses_skill_resources() {
    assert_eq!(parse_uri("cairn://skills"), Some(CairnResource::Skills));
    assert_eq!(
        parse_uri("cairn://skills/ui"),
        Some(CairnResource::Skill {
            skill_id: "ui".to_string(),
            path: vec![],
        })
    );
    assert_eq!(
        parse_uri("cairn://skills/ui/SKILL.md"),
        Some(CairnResource::Skill {
            skill_id: "ui".to_string(),
            path: vec!["SKILL.md".to_string()],
        })
    );
    assert_eq!(
        parse_uri("cairn://skills/ui/references/a/b.md"),
        Some(CairnResource::Skill {
            skill_id: "ui".to_string(),
            path: vec![
                "references".to_string(),
                "a".to_string(),
                "b.md".to_string()
            ],
        })
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/skills"),
        Some(CairnResource::ProjectSkills {
            project: "cairn".to_string(),
        })
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/skills/ui/scripts/run.sh"),
        Some(CairnResource::ProjectSkill {
            project: "cairn".to_string(),
            skill_id: "ui".to_string(),
            path: vec!["scripts".to_string(), "run.sh".to_string()],
        })
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/references"),
        Some(CairnResource::ProjectReferences {
            project: "cairn".to_string(),
        })
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/references/openpnp"),
        Some(CairnResource::ProjectReference {
            project: "cairn".to_string(),
            name: "openpnp".to_string(),
        })
    );
}

#[test]
fn round_trips_skill_resources() {
    let resources = vec![
        CairnResource::Skills,
        CairnResource::Skill {
            skill_id: "ui".to_string(),
            path: vec![],
        },
        CairnResource::Skill {
            skill_id: "ui".to_string(),
            path: vec!["SKILL.md".to_string()],
        },
        CairnResource::Skill {
            skill_id: "ui".to_string(),
            path: vec![
                "references".to_string(),
                "a".to_string(),
                "b.md".to_string(),
            ],
        },
        CairnResource::ProjectSkills {
            project: "cairn".to_string(),
        },
        CairnResource::ProjectSkill {
            project: "cairn".to_string(),
            skill_id: "ui".to_string(),
            path: vec!["scripts".to_string(), "run.sh".to_string()],
        },
        CairnResource::ProjectReferences {
            project: "cairn".to_string(),
        },
        CairnResource::ProjectReference {
            project: "cairn".to_string(),
            name: "openpnp".to_string(),
        },
    ];
    for resource in resources {
        assert_eq!(parse_uri(&resource.to_uri()), Some(resource.clone()));
    }
}

#[test]
fn round_trips_workflow_resources() {
    let resources = vec![
        CairnResource::Workflows,
        CairnResource::Workflow {
            workflow_id: "deep-research".to_string(),
        },
        CairnResource::ProjectWorkflows {
            project: "cairn".to_string(),
        },
        CairnResource::ProjectWorkflow {
            project: "cairn".to_string(),
            workflow_id: "deep-research".to_string(),
        },
    ];
    for resource in resources {
        assert_eq!(parse_uri(&resource.to_uri()), Some(resource.clone()));
    }
}

#[test]
fn workflow_resources_project_and_route() {
    assert_eq!(CairnResource::Workflows.project(), None);
    assert_eq!(
        CairnResource::ProjectWorkflows {
            project: "cairn".to_string(),
        }
        .project(),
        Some("cairn")
    );
    // Identity-only: workflows carry no issue number.
    assert_eq!(CairnResource::Workflows.issue_number(), None);
}

#[test]
fn round_trips_service_resources() {
    let service = || "echo".to_string();
    let cases = [
        (
            "cairn://p/cairn/services",
            CairnResource::ProjectServices {
                project: "cairn".to_string(),
            },
            ResourceKind::ProjectServices,
        ),
        (
            "cairn://p/cairn/services/echo",
            CairnResource::ProjectService {
                project: "cairn".to_string(),
                service: service(),
            },
            ResourceKind::ProjectService,
        ),
        (
            "cairn://p/cairn/services/echo/status",
            CairnResource::ProjectServiceStatus {
                project: "cairn".to_string(),
                service: service(),
            },
            ResourceKind::ProjectServiceStatus,
        ),
        (
            "cairn://p/cairn/services/echo/log",
            CairnResource::ProjectServiceLog {
                project: "cairn".to_string(),
                service: service(),
            },
            ResourceKind::ProjectServiceLog,
        ),
    ];
    for (uri, resource, kind) in cases {
        assert_eq!(parse_uri(uri), Some(resource.clone()), "{uri}");
        assert_eq!(resource.to_uri(), uri);
        assert_eq!(resource.kind(), kind);
        assert_eq!(resource.project(), Some("cairn"));
        assert_eq!(resource.project_key(), Some("cairn"));
        assert_eq!(resource.issue_number(), None);
        assert_eq!(resource.node_id(), None);
    }
    assert_eq!(
        build_project_services_uri("cairn"),
        "cairn://p/cairn/services"
    );
    assert_eq!(
        build_project_service_uri("cairn", "echo"),
        "cairn://p/cairn/services/echo"
    );
    assert_eq!(
        build_project_service_status_uri("cairn", "echo"),
        "cairn://p/cairn/services/echo/status"
    );
    assert_eq!(
        build_project_service_log_uri("cairn", "echo"),
        "cairn://p/cairn/services/echo/log"
    );
}

/// A literal `services` in the issue-number position must reach the service
/// arms, and the numeric node arm of the same length must keep working.
#[test]
fn service_arms_coexist_with_numeric_issue_and_node_arms() {
    assert!(matches!(
        parse_uri("cairn://p/cairn/services/echo/log"),
        Some(CairnResource::ProjectServiceLog { .. })
    ));
    assert!(matches!(
        parse_uri("cairn://p/cairn/12/1/builder"),
        Some(CairnResource::Node {
            number: 12,
            exec_seq: 1,
            ..
        })
    ));
    assert!(matches!(
        parse_uri("cairn://p/cairn/12"),
        Some(CairnResource::Issue { number: 12, .. })
    ));
    // The project key canonicalizes like every other project family.
    assert_eq!(
        parse_uri("cairn://p/CAIRN/services/echo"),
        Some(CairnResource::ProjectService {
            project: "cairn".to_string(),
            service: "echo".to_string(),
        })
    );
    // No other sub-resource exists beneath a service, and an empty service
    // segment is not a service.
    assert_eq!(parse_uri("cairn://p/cairn/services/echo/calls"), None);
    assert_eq!(parse_uri("cairn://p/cairn/services//log"), None);
    assert_eq!(parse_uri("cairn://p/cairn/services/"), None);
}

#[test]
fn round_trips_publish_resources_and_refuses_other_shapes() {
    let cases = [
        (
            "cairn://p/cairn/publish",
            CairnResource::ProjectPublish {
                project: "cairn".to_string(),
            },
            ResourceKind::ProjectPublish,
            "cairn / publications",
        ),
        (
            "cairn://p/cairn/publish/pub-1",
            CairnResource::ProjectPublication {
                project: "cairn".to_string(),
                id: "pub-1".to_string(),
            },
            ResourceKind::ProjectPublication,
            "cairn / publication pub-1",
        ),
        (
            "cairn://p/cairn/publish/pub-1/x86_64-unknown-linux-gnu/build/log",
            CairnResource::ProjectPublicationLegLog {
                project: "cairn".to_string(),
                id: "pub-1".to_string(),
                target: "x86_64-unknown-linux-gnu".to_string(),
                leg: "build".to_string(),
            },
            ResourceKind::ProjectPublicationLegLog,
            "cairn / publication pub-1 / x86_64-unknown-linux-gnu build log",
        ),
    ];
    for (uri, resource, kind, label) in cases {
        assert_eq!(parse_uri(uri), Some(resource.clone()), "{uri}");
        assert_eq!(resource.to_uri(), uri);
        assert_eq!(resource.kind(), kind);
        assert_eq!(resource.project(), Some("cairn"));
        assert_eq!(resource.issue_number(), None);
        assert_eq!(
            resource.surface(),
            crate::Surface::Read {
                uri: uri.to_string()
            }
        );
        assert_eq!(resource.label(&crate::LabelContext::default()), label);
    }
    assert_eq!(
        parse_uri("cairn://p/CAIRN/publish"),
        Some(CairnResource::ProjectPublish {
            project: "cairn".to_string()
        })
    );
    for refused in [
        "cairn://p/cairn/publish/pub-1/x86_64-unknown-linux-gnu/build",
        "cairn://p/cairn/publish/pub-1/x86_64-unknown-linux-gnu",
        "cairn://p/cairn/publish/pub-1/x86_64-unknown-linux-gnu/build/log/more",
        "cairn://p/cairn/publish/pub-1/t/build/logs",
        "cairn://p/cairn/publish/a%2Fb",
        "cairn://p/cairn/publish//t/build/log",
    ] {
        assert_eq!(parse_uri(refused), None, "{refused}");
    }
    assert!(crate::thread_name::validate_thread_name("publish").is_err());
}

#[test]
fn project_reference_resources_report_project_and_kind() {
    let collection = parse_uri("cairn://p/cairn/references").unwrap();
    assert_eq!(collection.project(), Some("cairn"));
    assert_eq!(collection.issue_number(), None);
    assert_eq!(collection.kind(), ResourceKind::ProjectReferences);

    let member = parse_uri("cairn://p/cairn/references/openpnp").unwrap();
    assert_eq!(member.project(), Some("cairn"));
    assert_eq!(member.issue_number(), None);
    assert_eq!(member.kind(), ResourceKind::ProjectReference);
}

#[test]
fn parses_and_round_trips_node_eras_resources() {
    let collection = CairnResource::NodeEras {
        project: "cairn".to_string(),
        number: 1498,
        exec_seq: 1,
        node_id: "builder".to_string(),
    };
    let collection_uri = "cairn://p/cairn/1498/1/builder/eras";
    assert_eq!(parse_uri(collection_uri), Some(collection.clone()));
    assert_eq!(collection.to_uri(), collection_uri);
    assert_eq!(collection.kind(), ResourceKind::NodeEras);

    let member = CairnResource::NodeEra {
        project: "cairn".to_string(),
        number: 1498,
        exec_seq: 1,
        node_id: "builder".to_string(),
        era_seq: 3,
    };
    let member_uri = "cairn://p/cairn/1498/1/builder/eras/3";
    assert_eq!(parse_uri(member_uri), Some(member.clone()));
    assert_eq!(member.to_uri(), member_uri);
    assert_eq!(member.project(), Some("cairn"));
    assert_eq!(member.kind(), ResourceKind::NodeEra);
}

#[test]
fn parses_and_round_trips_recipe_resources() {
    let cases = [
        ("cairn://recipes", CairnResource::Recipes),
        (
            "cairn://recipes/default-flow",
            CairnResource::Recipe {
                recipe_id: "default-flow".to_string(),
            },
        ),
        (
            "cairn://p/cairn/recipes",
            CairnResource::ProjectRecipes {
                project: "cairn".to_string(),
            },
        ),
        (
            "cairn://p/cairn/recipes/default-flow",
            CairnResource::ProjectRecipe {
                project: "cairn".to_string(),
                recipe_id: "default-flow".to_string(),
            },
        ),
    ];
    for (uri, expected) in cases {
        assert_eq!(parse_uri(uri), Some(expected.clone()));
        assert_eq!(expected.to_uri(), uri);
        assert_eq!(expected.kind(), expected.clone().kind());
    }
    // Project canonicalization on parse.
    assert_eq!(
        parse_uri("cairn://p/cairn/recipes"),
        Some(CairnResource::ProjectRecipes {
            project: "cairn".to_string(),
        })
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/recipes/default-flow"),
        Some(CairnResource::ProjectRecipe {
            project: "cairn".to_string(),
            recipe_id: "default-flow".to_string(),
        })
    );
    assert_eq!(CairnResource::Recipes.project(), None);
    assert_eq!(CairnResource::Recipes.issue_number(), None);
    assert_eq!(
        CairnResource::ProjectRecipe {
            project: "cairn".to_string(),
            recipe_id: "x".to_string(),
        }
        .project(),
        Some("cairn")
    );
    assert_eq!(CairnResource::Recipes.kind(), ResourceKind::Recipes);
}

#[test]
fn skill_resources_have_no_project_or_route() {
    assert_eq!(CairnResource::Skills.project(), None);
    assert_eq!(
        CairnResource::ProjectSkills {
            project: "cairn".to_string(),
        }
        .project(),
        Some("cairn")
    );
}

#[test]
fn every_resource_kind_round_trips_through_kind() {
    use crate::ResourceKind;
    assert_eq!(
        CairnResource::Issue {
            project: "cairn".to_string(),
            number: 1,
        }
        .kind(),
        ResourceKind::Issue
    );
}

#[test]
fn routes_only_navigate_supported_resources() {}

#[test]
fn browser_network_request_uris_round_trip_in_all_scopes() {
    let cases = [
        "cairn://p/cairn/browser/default/network/realm-1",
        "cairn://p/cairn/42/2/builder/browser/dev/network/realm_2.3~x",
        "cairn://p/cairn/42/2/builder/task/review/browser/default/network/realm-4",
    ];
    for uri in cases {
        let resource = parse_uri(uri).expect(uri);
        assert_eq!(resource.to_uri(), uri);
        assert!(matches!(
            resource.kind(),
            ResourceKind::ProjectBrowserNetworkRequest
                | ResourceKind::NodeBrowserNetworkRequest
                | ResourceKind::TaskBrowserNetworkRequest
        ));
    }
    assert_eq!(parse_uri("cairn://p/cairn/browser/default/network/"), None);
    assert_eq!(
        parse_uri("cairn://p/cairn/browser/default/network/not%2Fsafe"),
        None
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/browser/default/network/has space"),
        None
    );
}

#[test]
fn project_image_uri_round_trips_and_rejects_malformed_hashes() {
    let hash = "a".repeat(64);
    let uri = format!("cairn://p/cairn/images/{hash}");
    let parsed = parse_uri(&uri).unwrap();
    assert_eq!(parsed.to_uri(), format!("cairn://p/cairn/images/{hash}"));
    assert_eq!(parsed.kind(), ResourceKind::ProjectImage);
    assert_eq!(parsed.project_key(), Some("cairn"));
    assert!(parse_uri("cairn://p/cairn/images/abc").is_none());
    assert!(parse_uri(&format!("cairn://p/cairn/images/{}", "A".repeat(64))).is_none());
}

/// Images and attachments are two spellings of one address family, at all three
/// scopes. Each must round-trip, and neither may be swallowed by the arms that
/// share its segment shape: an issue-scoped collection is a five-segment URI
/// like a node, and a thread-scoped one is indistinguishable from a thread
/// sub-path until the thread-name predicate runs.
#[test]
fn attachment_addresses_round_trip_at_every_scope() {
    for (uri, kind) in [
        (
            "cairn://p/cairn/4647/attachments",
            ResourceKind::ProjectAttachments,
        ),
        (
            "cairn://p/cairn/4647/attachments/3",
            ResourceKind::ProjectAttachment,
        ),
        (
            "cairn://p/cairn/harness/attachments",
            ResourceKind::ProjectAttachments,
        ),
        (
            "cairn://p/cairn/harness/attachments/3",
            ResourceKind::ProjectAttachment,
        ),
        (
            "cairn://p/cairn/attachments",
            ResourceKind::ProjectAttachments,
        ),
        (
            "cairn://p/cairn/attachments/3",
            ResourceKind::ProjectAttachment,
        ),
        ("cairn://p/cairn/4647/images", ResourceKind::ProjectImages),
        ("cairn://p/cairn/4647/images/3", ResourceKind::ProjectImage),
        (
            "cairn://p/cairn/harness/images",
            ResourceKind::ProjectImages,
        ),
        (
            "cairn://p/cairn/harness/images/3",
            ResourceKind::ProjectImage,
        ),
        ("cairn://p/cairn/images", ResourceKind::ProjectImages),
        ("cairn://p/cairn/images/3", ResourceKind::ProjectImage),
    ] {
        let parsed = parse_uri(uri).unwrap_or_else(|| panic!("{uri} must parse"));
        assert_eq!(parsed.kind(), kind, "{uri}");
        assert_eq!(parsed.to_uri(), uri, "{uri} must round-trip");
        assert_eq!(parsed.project_key(), Some("cairn"), "{uri}");
    }

    // A thread whose name contains digits must not be read as an issue, and an
    // issue number must not be read as a thread: the two scopes share a segment
    // position, and confusing them would resolve the wrong ordinal namespace.
    assert_eq!(
        parse_uri("cairn://p/cairn/roadmap-2/attachments/1").unwrap(),
        CairnResource::ProjectAttachment {
            project: "cairn".into(),
            reference: AttachmentRef::Scoped {
                scope: AttachmentScopeRef::Thread(ThreadHome::top("roadmap-2")),
                ordinal: 1,
            },
        }
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/42/attachments/1").unwrap(),
        CairnResource::ProjectAttachment {
            project: "cairn".into(),
            reference: AttachmentRef::Scoped {
                scope: AttachmentScopeRef::Issue(42),
                ordinal: 1,
            },
        }
    );

    // The permalink form carries no scope, because the hash IS the store key.
    let hash = "b".repeat(64);
    let permalink = format!("cairn://p/cairn/attachments/{hash}");
    assert_eq!(
        parse_uri(&permalink).unwrap(),
        CairnResource::ProjectAttachment {
            project: "cairn".into(),
            reference: AttachmentRef::Hash(hash),
        }
    );
}

/// `attachments` is a reserved node segment, so an issue's attachment
/// collection can never be misread as a node whose exec_seq happens to parse.
#[test]
fn an_issue_attachment_collection_is_never_read_as_a_node() {
    assert_eq!(
        parse_uri("cairn://p/cairn/4647/attachments")
            .unwrap()
            .kind(),
        ResourceKind::ProjectAttachments
    );
    assert!(crate::is_reserved_node_segment("attachments"));
    // And no thread may take the name, or the thread arm would shadow the scope.
    assert!(crate::thread_name::validate_thread_name("attachments").is_err());
}

#[cfg(test)]
mod node_rebase_uri {
    use crate::{parse_uri, CairnResource};

    /// `rebase` has to be a RESERVED node segment, not a type-named artifact.
    /// Without that, `cairn:~/rebase` parses as an artifact lookup and the
    /// resource is unreachable by the very name the wake tells agents to use.
    #[test]
    fn a_node_rebase_uri_round_trips() {
        let uri = "cairn://p/cairn/3352/1/builder/rebase";
        let resource = parse_uri(uri).expect("parses");
        match &resource {
            CairnResource::NodeRebase {
                project,
                number,
                exec_seq,
                node_id,
            } => {
                assert_eq!(project, "cairn");
                assert_eq!(*number, 3352);
                assert_eq!(*exec_seq, 1);
                assert_eq!(node_id, "builder");
            }
            other => panic!("expected NodeRebase, got {other:?}"),
        }
        assert_eq!(
            resource.to_uri(),
            uri,
            "the canonical form survives a rebuild"
        );
    }

    /// A task's home-relative rebase must not silently resolve to something else:
    /// the segment is reserved everywhere a node sub-resource can appear.
    #[test]
    fn rebase_is_never_parsed_as_an_artifact() {
        let resource = parse_uri("cairn://p/cairn/3352/1/builder/rebase").unwrap();
        assert!(
            !matches!(resource, CairnResource::NodeArtifact { .. }),
            "got {resource:?}"
        );
    }
}

#[test]
fn response_uri_family_round_trips() {
    let cases = [
        "cairn://responses",
        "cairn://responses/conveyor",
        "cairn://responses/conveyor/history",
        "cairn://responses/conveyor/history/7",
        "cairn://p/cairn/responses",
        "cairn://p/cairn/responses/conveyor",
        "cairn://p/cairn/responses/conveyor/history",
        "cairn://p/cairn/responses/conveyor/history/7",
    ];
    for uri in cases {
        let parsed = parse_uri(uri).unwrap_or_else(|| panic!("failed to parse {uri}"));
        assert_eq!(parsed.to_uri(), uri);
    }
    assert!(parse_uri("cairn://responses/x/history/0").is_none());
    assert!(parse_uri("cairn://responses/x/history/nope").is_none());
}

#[test]
fn route_uri_family_round_trips() {
    let cases = [
        build_routes_uri(),
        build_route_uri("notify-away"),
        build_route_history_uri("notify-away"),
        build_route_history_entry_uri("notify-away", 7),
        build_project_routes_uri("cairn"),
        build_project_route_uri("cairn", "notify-away"),
        build_project_route_history_uri("cairn", "notify-away"),
        build_project_route_history_entry_uri("cairn", "notify-away", 7),
    ];
    for uri in cases {
        let parsed = parse_uri(&uri).unwrap_or_else(|| panic!("failed to parse {uri}"));
        assert_eq!(parsed.to_uri(), uri);
    }
    assert!(parse_uri("cairn://routes/x/history/0").is_none());
}

#[test]
fn project_parser_literals_are_reserved_thread_names() {
    for literal in [
        "actions",
        "agents",
        "browser",
        "codemap",
        "map",
        "queue",
        "images",
        "issues",
        "messages",
        "metrics",
        "publish",
        "pull-requests",
        "recipes",
        "references",
        "responses",
        "routes",
        "services",
        "settings",
        "skills",
        "symbols",
        "tenets",
        "threads",
        "workflows",
    ] {
        assert!(
            crate::thread_name::RESERVED_PROJECT_SEGMENTS.contains(&literal),
            "project parser literal must be reserved for thread names: {literal}"
        );
    }
}

#[test]
fn metrics_addresses_parse_at_project_thread_and_node_level() {
    let uri = "cairn://p/cairn/metrics/execution.queue-wait-p95";
    let metric = parse_uri(uri).unwrap();
    assert_eq!(
        metric,
        CairnResource::ProjectMetric {
            project: "cairn".into(),
            name: "execution.queue-wait-p95".into(),
        }
    );
    assert_eq!(metric.to_uri(), uri);
    assert_eq!(
        parse_uri("cairn://p/cairn/metrics").unwrap().kind(),
        ResourceKind::ProjectMetrics
    );

    for uri in [
        "cairn://p/cairn/harness/metrics",
        "cairn://p/cairn/harness/task/x/metrics",
    ] {
        let thread = crate::delegate_thread_descendant(parse_uri(uri).unwrap()).unwrap();
        assert_eq!(
            thread,
            CairnResource::ThreadMetrics {
                project: "cairn".into(),
                home: crate::types::ThreadHome::top("harness"),
            },
            "{uri}"
        );
    }

    let node = CairnResource::NodeMetrics {
        project: "cairn".into(),
        number: 1,
        exec_seq: 1,
        node_id: "builder".into(),
    };
    for uri in [
        "cairn://p/cairn/1/1/builder/metrics",
        "cairn://p/cairn/1/1/builder/task/t/metrics",
    ] {
        assert_eq!(parse_uri(uri).unwrap(), node, "{uri}");
    }
    assert_eq!(node.to_uri(), "cairn://p/cairn/1/1/builder/metrics");

    assert!(crate::thread_name::validate_thread_name("metrics").is_err());
}

#[test]
fn tenet_uris_parse_build_and_keep_a_slug_alias_as_written() {
    let collection = parse_uri("cairn://p/CAIRN/tenets").unwrap();
    assert_eq!(
        collection,
        CairnResource::ProjectTenets {
            project: "cairn".into()
        }
    );
    assert_eq!(collection.to_uri(), "cairn://p/cairn/tenets");
    assert_eq!(collection.kind(), ResourceKind::ProjectTenets);

    for key in ["7", "rulings-become-tenets"] {
        let uri = format!("cairn://p/cairn/tenets/{key}");
        let entity = parse_uri(&uri).unwrap();
        assert_eq!(
            entity,
            CairnResource::ProjectTenet {
                project: "cairn".into(),
                key: key.into(),
            }
        );
        assert_eq!(entity.to_uri(), uri);
        assert_eq!(entity.kind(), ResourceKind::ProjectTenet);
        assert_eq!(entity.project_key(), Some("cairn"));
    }
    assert!(
        crate::thread_name::validate_thread_name("tenets").is_err(),
        "a thread named `tenets` would shadow the collection"
    );
}

#[test]
fn camp_uris_parse_build_route_by_project_and_reserve_their_segment() {
    let collection = parse_uri("cairn://p/CAIRN/camps").unwrap();
    assert_eq!(
        collection,
        CairnResource::ProjectCamps {
            project: "cairn".into()
        }
    );
    assert_eq!(collection.to_uri(), "cairn://p/cairn/camps");
    let base = parse_uri("cairn://p/cairn/camps/base").unwrap();
    assert_eq!(base.kind(), ResourceKind::ProjectCamp);
    assert_eq!(
        base.project_key(),
        Some("cairn"),
        "a camp routes to the database that owns its project"
    );
    let members = parse_uri("cairn://p/cairn/camps/rebuild/members").unwrap();
    assert_eq!(
        members,
        CairnResource::ProjectCampMembers {
            project: "cairn".into(),
            slug: "rebuild".into()
        }
    );
    assert_eq!(members.to_uri(), "cairn://p/cairn/camps/rebuild/members");
    assert_eq!(members.issue_number(), None);
    assert_eq!(parse_uri("cairn://p/cairn/camps/Not_A_Slug"), None);
    assert!(
        crate::thread_name::validate_thread_name("camps").is_err(),
        "a thread named `camps` would shadow the project's camps"
    );
}

#[test]
fn the_headlines_uri_parses_builds_and_reserves_its_segment() {
    let headlines = parse_uri("cairn://p/CAIRN/headlines").unwrap();
    assert_eq!(
        headlines,
        CairnResource::ProjectHeadlines {
            project: "cairn".into()
        }
    );
    assert_eq!(headlines.to_uri(), "cairn://p/cairn/headlines");
    assert_eq!(headlines.kind(), ResourceKind::ProjectHeadlines);
    assert_eq!(headlines.project_key(), Some("cairn"));
    assert!(
        crate::thread_name::validate_thread_name("headlines").is_err(),
        "a thread named `headlines` would shadow the project's merged headlines"
    );
}

#[test]
fn page_uris_parse_build_and_reserve_their_segment() {
    let index = parse_uri("cairn://p/CAIRN/pages").unwrap();
    assert_eq!(
        index,
        CairnResource::ProjectPages {
            project: "cairn".into()
        }
    );
    assert_eq!(index.to_uri(), "cairn://p/cairn/pages");
    assert_eq!(index.kind(), ResourceKind::ProjectPages);
    assert!(
        crate::thread_name::validate_thread_name("pages").is_err(),
        "a thread named `pages` would shadow the project's page index"
    );

    let draft = parse_uri("cairn://p/cairn/12/1/builder/pages/smoke").unwrap();
    assert_eq!(
        draft,
        CairnResource::NodePage {
            project: "cairn".into(),
            number: 12,
            exec_seq: 1,
            node_id: "builder".into(),
            name: "smoke".into(),
        }
    );
    assert_eq!(draft.to_uri(), "cairn://p/cairn/12/1/builder/pages/smoke");

    let log = parse_uri("cairn://p/cairn/12/1/builder/pages/smoke/log").unwrap();
    assert_eq!(log.kind(), ResourceKind::NodePageLog);
    assert_eq!(
        parse_uri("cairn://p/cairn/12/1/builder/pages")
            .unwrap()
            .kind(),
        ResourceKind::NodePages
    );

    // A thread's page renders at the thread's address and routes to its facet.
    let thread_page = CairnResource::NodePage {
        project: "cairn".into(),
        number: 0,
        exec_seq: 0,
        node_id: "devops".into(),
        name: "release-board".into(),
    };
    assert_eq!(
        thread_page.to_uri(),
        "cairn://p/cairn/devops/pages/release-board"
    );

    // `pages` is a sub-resource, never an artifact type-name.
    assert!(crate::is_reserved_node_segment("pages"));
}

#[test]
fn project_map_uri_parses_builds_and_reports_its_kind() {
    let resource = parse_uri("cairn://p/CAIRN/map").unwrap();
    assert_eq!(
        resource,
        CairnResource::ProjectMap {
            project: "cairn".into(),
        }
    );
    assert_eq!(resource.to_uri(), "cairn://p/cairn/map");
    assert_eq!(resource.kind(), ResourceKind::ProjectMap);
}

#[test]
fn task_batch_uris_roundtrip_with_owner_coordinates() {
    let list = build_task_batches_uri("CAIRN", 42, 2, "builder", "atomic-incident");
    let item = build_task_batch_uri("CAIRN", 42, 2, "builder", "atomic-incident", 3);
    for (uri, kind) in [
        (&list, ResourceKind::TaskBatches),
        (&item, ResourceKind::TaskBatch),
    ] {
        let parsed = parse_uri(uri).unwrap();
        assert_eq!(parsed.kind(), kind);
        assert_eq!(parsed.to_uri(), *uri);
        assert_eq!(parsed.project(), Some("cairn"));
        assert_eq!(parsed.issue_number(), Some(42));
    }
    assert!(
        matches!(parse_uri(&item), Some(CairnResource::TaskBatch { task_name, request_id, .. })
        if task_name == "atomic-incident" && request_id == "3")
    );
    assert_eq!(
        item,
        "cairn://p/cairn/42/2/builder/task/atomic-incident/batches/3"
    );
}

#[test]
fn write_outcome_uris_take_one_opaque_id_and_never_an_artifact() {
    let node = build_node_write_uri("CAIRN", 42, 2, "builder", "toolu_01AbC");
    let task = build_task_write_uri("CAIRN", 42, 2, "builder", "probe", "call_abc");
    assert_eq!(node, "cairn://p/cairn/42/2/builder/writes/toolu_01AbC");
    assert_eq!(
        task,
        "cairn://p/cairn/42/2/builder/task/probe/writes/call_abc"
    );
    for (uri, kind, id) in [
        (&node, ResourceKind::NodeWrite, "toolu_01AbC"),
        (&task, ResourceKind::TaskWrite, "call_abc"),
    ] {
        let parsed = parse_uri(uri).unwrap();
        assert_eq!(parsed.kind(), kind);
        assert_eq!(parsed.to_uri(), *uri);
        assert_eq!(parsed.write_id(), Some(id));
    }
    let longest = "a".repeat(128);
    assert!(is_valid_write_id(&longest));
    for bad in ["", "a.b", "a~b", "a%2Fb", &"a".repeat(129)] {
        assert!(!is_valid_write_id(bad), "{bad:?}");
    }
    // A bare `writes`, a bad id, or a multi-segment tail names no write and is
    // never read as an artifact type-name.
    for uri in [
        "cairn://p/cairn/1/1/builder/writes",
        "cairn://p/cairn/1/1/builder/writes/",
        "cairn://p/cairn/1/1/builder/writes/a.b",
        "cairn://p/cairn/1/1/builder/writes/a/b",
        "cairn://p/cairn/1/1/builder/task/probe/writes",
        "cairn://p/cairn/1/1/builder/task/probe/writes/a/b",
    ] {
        assert!(
            !matches!(
                parse_uri(uri).map(|resource| resource.kind()),
                Some(
                    ResourceKind::NodeWrite
                        | ResourceKind::TaskWrite
                        | ResourceKind::NodeArtifact
                        | ResourceKind::TaskArtifact
                )
            ),
            "{uri}"
        );
    }
    // The thread form resolves to the same item variants.
    let thread = parse_uri("cairn://p/cairn/design-review/writes/toolu_01AbC").unwrap();
    assert_eq!(
        crate::delegate_thread_descendant(thread).unwrap().kind(),
        ResourceKind::NodeWrite
    );
    let thread = parse_uri("cairn://p/cairn/design-review/task/probe/writes/call_abc").unwrap();
    assert_eq!(
        crate::delegate_thread_descendant(thread).unwrap().kind(),
        ResourceKind::TaskWrite
    );
}

#[test]
fn request_uris_roundtrip_and_reject_unsafe_ids() {
    for (uri, kind) in [
        ("cairn://requests", ResourceKind::Requests),
        ("cairn://requests/request-1_A", ResourceKind::Request),
    ] {
        let resource = parse_uri(uri).expect("request URI");
        assert_eq!(resource.kind(), kind);
        assert_eq!(resource.to_uri(), uri);
        assert_eq!(resource.project(), None);
        assert_eq!(resource.issue_number(), None);
    }
    for uri in [
        "cairn://requests/a/b",
        "cairn://requests/a%2Fb",
        "cairn://requests/a%3Fb",
        "cairn://requests/a#fragment",
        "cairn://requests/..",
        "cairn://requests/é",
    ] {
        assert!(parse_uri(uri).is_none(), "{uri}");
    }
}

#[test]
fn rebuild_ledger_uris_are_portable_and_replace_legacy() {
    for (uri, expected, kind) in [
        (
            "cairn://rebuilds",
            CairnResource::Rebuilds,
            ResourceKind::Rebuilds,
        ),
        (
            "cairn://rebuilds/rebuild-1",
            CairnResource::Rebuild {
                id: "rebuild-1".into(),
            },
            ResourceKind::Rebuild,
        ),
    ] {
        let resource = parse_uri(uri).expect("registered ledger URI");
        assert_eq!(resource, expected);
        assert_eq!(resource.kind(), kind);
        assert_eq!(resource.to_uri(), uri);
        assert_eq!(resource.project(), None);
        let rebuild = match &resource {
            CairnResource::Rebuild { id } => Some(id.clone()),
            _ => None,
        };
        assert_eq!(resource.surface(), crate::Surface::Builds { rebuild });
        let label = match kind {
            ResourceKind::Rebuilds => "Rebuild ledger",
            ResourceKind::Rebuild => "Rebuild rebuild-1",
            _ => unreachable!(),
        };
        assert_eq!(resource.label(&crate::LabelContext::default()), label);
    }
    assert_eq!(build_rebuilds_uri(), "cairn://rebuilds");
    assert_eq!(build_rebuild_uri("rebuild-1"), "cairn://rebuilds/rebuild-1");
    for uri in [
        "cairn://self-rebuild",
        "cairn://self-rebuild/old",
        "cairn://rebuilds/a/b",
        "cairn://rebuilds/a b",
    ] {
        assert_eq!(parse_uri(uri), None, "{uri}");
    }
}

#[test]
fn project_notices_uri_has_project_collection_semantics() {
    let notices = parse_uri("cairn://p/CAIRN/notices").unwrap();
    assert_eq!(
        notices,
        CairnResource::ProjectNotices {
            project: "cairn".into()
        }
    );
    assert_eq!(notices.to_uri(), "cairn://p/cairn/notices");
    assert_eq!(build_project_notices_uri("CAIRN"), notices.to_uri());
    assert_eq!(notices.kind(), ResourceKind::ProjectNotices);
    assert_eq!(notices.project_key(), Some("cairn"));
    assert_eq!(notices.project(), Some("cairn"));
    assert_eq!(notices.issue_number(), None);
    assert_eq!(notices.node_id(), None);
    assert_eq!(notices.label(&LabelContext::default()), "cairn / notices");
    assert_eq!(
        notices.surface(),
        Surface::Read {
            uri: notices.to_uri()
        }
    );
    assert_eq!(
        resolve_relative("cairn://p/cairn", "notices").unwrap(),
        notices.to_uri()
    );
    assert_eq!(
        nearest_ancestor(&notices.to_uri()),
        Some("cairn://p/cairn".into())
    );
    assert!(crate::thread_name::validate_thread_name("notices").is_err());
    assert!(parse_uri("cairn://p/cairn/notices/extra").is_none());
}

#[test]
fn reporter_uris_name_the_machine_notice_senders() {
    let collection = parse_uri("cairn://reporters").expect("reporters collection");
    assert_eq!(collection, CairnResource::Reporters);
    assert_eq!(collection.kind(), ResourceKind::Reporters);
    assert_eq!(collection.to_uri(), build_reporters_uri());
    assert_eq!(
        collection.label(&crate::LabelContext::default()),
        "Reporters"
    );
    for name in ["main-cadence", "jj-branch-recovery", "default-branch-watch"] {
        let uri = format!("cairn://reporters/{name}");
        let resource = parse_uri(&uri).expect("reporter URI");
        assert_eq!(resource, CairnResource::Reporter { name: name.into() });
        assert_eq!(resource.kind(), ResourceKind::Reporter);
        assert_eq!(resource.to_uri(), uri);
        assert_eq!(build_reporter_uri(name), uri);
        assert_eq!(resource.project(), None);
        assert_eq!(resource.issue_number(), None);
        assert_eq!(
            resource.surface(),
            crate::Surface::Read { uri: uri.clone() }
        );
        assert_eq!(
            resource.label(&crate::LabelContext::default()),
            format!("Reporter {name}")
        );
    }
    for uri in [
        "cairn://reporters/Main-Cadence",
        "cairn://reporters/main_cadence",
        "cairn://reporters/-main",
        "cairn://reporters/main-",
        "cairn://reporters/main-cadence/log",
    ] {
        assert_eq!(parse_uri(uri), None, "{uri}");
    }
}

#[test]
fn transcript_event_addresses_round_trip_across_job_homes() {
    for home in [
        "cairn://p/cairn/42/1/builder",
        "cairn://p/cairn/42/1/builder/task/check",
        "cairn://p/cairn/research",
        "cairn://p/cairn/research/task/check",
        "cairn://p/cairn/research/task/check/task/nested",
    ] {
        assert!(build_transcript_event_uri(home, 0, 14).is_none());
        assert!(build_transcript_event_uri(home, 2, -1).is_none());
        let zero_event = build_transcript_event_uri(home, 1, 0).unwrap();
        assert!(parse_transcript_event_uri(&zero_event).is_some());
        let uri = build_transcript_event_uri(home, 2, 14).unwrap();
        let event = parse_transcript_event_uri(&uri).unwrap();
        assert_eq!(event.to_uri(), uri);
        assert!(matches!(
            event,
            CairnResource::NodeChatEvent {
                run_seq: 2,
                event_seq: 14,
                ..
            } | CairnResource::TaskChatEvent {
                run_seq: 2,
                event_seq: 14,
                ..
            }
        ));
        for foreign in [
            uri.replace("/cairn/", "/other/"),
            uri.replace("/chat/2/", "/chat/3/"),
            uri.replace("/chat/", "/task/foreign/chat/"),
        ] {
            assert_ne!(parse_transcript_event_uri(&foreign), Some(event.clone()));
        }
    }
    assert!(build_transcript_event_uri("cairn://p/cairn", 1, 14).is_none());
    assert!(parse_transcript_event_uri("cairn://p/cairn/research/chat").is_none());
    assert!(parse_transcript_event_uri("cairn://p/cairn/research/chat/turn/14").is_none());
}
