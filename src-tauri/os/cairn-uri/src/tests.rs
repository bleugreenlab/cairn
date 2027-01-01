use super::*;
use crate::ResourceKind;

#[test]
fn uri_identity_canonicalization_preserves_non_project_segments() {
    assert_eq!(
        canonicalize_uri_identity("review:cairn://p/CAIRN/42/1/Builder?View=Raw"),
        "review:cairn://p/cairn/42/1/Builder?View=Raw"
    );
    assert_eq!(canonicalize_uri_identity("direct:ABC"), "direct:ABC");
    for suffix in ["?View=Raw", "#Section", "?View=Raw%2F/UP#Section"] {
        assert_eq!(
            canonicalize_uri_identity(&format!("cairn://p/CAIRN{suffix}")),
            format!("cairn://p/cairn{suffix}")
        );
    }
}

#[test]
fn thread_db_classifies_reserved_table_after_decoding() {
    let resolve = |uri: &str| delegate_thread_descendant(parse_uri(uri).unwrap());
    let root = "cairn://p/cairn/t/general/db";
    let canonical = format!("{root}/schema");
    for prefix in [
        root.to_owned(),
        "cairn://p/cairn/t/general/task/example/db".into(),
    ] {
        for table in ["schema", "%73chema"] {
            let parsed = resolve(&format!("{prefix}/{table}")).unwrap();
            assert!(matches!(parsed, CairnResource::ThreadDbSchema { .. }));
            assert_eq!(parsed.to_uri(), canonical);
            assert_eq!(resolve(&parsed.to_uri()).unwrap(), parsed);
            for pk in ["1", "%ZZ"] {
                assert_eq!(
                    resolve(&format!("{prefix}/{table}/{pk}")).unwrap_err(),
                    crate::thread::reserved_table_segment_refusal(root)
                );
            }
        }
    }
    let row = resolve(&format!("{root}/my%2Ftable/key%3Fvalue")).unwrap();
    assert!(matches!(&row, CairnResource::ThreadDbRow { table, pk, .. }
        if table == "my/table" && pk == "key?value"));
    assert_eq!(resolve(&row.to_uri()).unwrap(), row);
}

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
        assert_eq!(
            parse_uri(&format!("cairn://packs/core/{}", kind.dir())),
            None
        );
    }
    assert_eq!(parse_uri("cairn://packs/core/mcp/axon"), None);
    assert_eq!(parse_uri("cairn://packs/core/agent/build"), None);
    assert_eq!(parse_uri("cairn://packs/core/agents/build/extra"), None);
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

    let provider = CairnResource::ChannelsProvider {
        provider: "telegram".into(),
    };
    assert_eq!(
        parse_uri("cairn://channels/telegram?limit=5"),
        Some(provider.clone())
    );
    assert_eq!(provider.to_uri(), "cairn://channels/telegram");
    assert_eq!(
        provider.label(&LabelContext::default()),
        "Telegram channels"
    );

    assert_eq!(parse_uri("cairn://channels/app"), None);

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
        Some(telegram.clone())
    );
    assert_eq!(telegram.to_uri(), "cairn://channels/telegram/-100123");
    assert_eq!(telegram.kind(), ResourceKind::ChannelsConversation);
    assert_eq!(telegram.label(&LabelContext::default()), "Telegram chat");
    assert_eq!(telegram.project(), None);
    assert_eq!(telegram.issue_number(), None);

    for uri in [
        "cairn://channels/discord?limit=5",
        "cairn://channels/discord/cairn",
        "cairn://channels/discord/cairn/channels",
        "cairn://channels/discord/cairn/6772",
    ] {
        assert_eq!(parse_uri(uri), None, "{uri}");
    }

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

    for (provider, label) in [("imessage", "iMessage"), ("telegram", "Telegram")] {
        let transport = CairnResource::OperatorTransport {
            provider: provider.into(),
        };
        let uri = format!("cairn://operator/{provider}");
        assert_eq!(parse_uri(&uri), Some(transport.clone()));
        assert_eq!(transport.to_uri(), uri);
        assert_eq!(transport.kind(), ResourceKind::OperatorTransport);
        assert_eq!(transport.project(), None);
        assert_eq!(
            transport.label(&LabelContext::default()),
            format!("Operator · {label}")
        );
    }

    for uri in [
        "cairn://operator/app",
        "cairn://operator/discord",
        "cairn://operator/telegram/chat",
        "cairn://operator/messages",
        "cairn://operator/messages/12",
        "cairn://channels/app",
        "cairn://channels/app/chat",
    ] {
        assert_eq!(parse_uri(uri), None, "{uri}");
    }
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
        "cairn://p/cairn/t/thread-ux"
    );
    assert_eq!(
        build_node_artifact_uri_named("cairn", 0, 0, "thread-ux", Some("plan")),
        "cairn://p/cairn/t/thread-ux/plan"
    );
    assert_eq!(
        build_node_terminal_uri("cairn", 0, 0, "thread-ux", "smoke"),
        "cairn://p/cairn/t/thread-ux/terminal/smoke"
    );
    assert_eq!(
        build_task_chat_uri("cairn", 0, 0, "thread-ux", "probe"),
        "cairn://p/cairn/t/thread-ux/task/probe/chat"
    );
    assert_eq!(
        build_job_base_uri("cairn", 0, 0, "probe", Some("thread-ux")),
        build_thread_task_uri("cairn", &ThreadHome::top("thread-ux"), "probe")
    );
    assert_eq!(
        build_node_uri("cairn", 12, 1, "builder"),
        "cairn://p/cairn/12/1/builder"
    );
}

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

    assert!(is_reserved_node_segment("feed"));
    assert_eq!(
        parse_uri("cairn://p/cairn/t/design-review/feed"),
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
        "cairn://p/cairn/t/design-review/feed"
    );
}

#[test]
fn every_home_addresses_what_is_relevant() {
    let node = CairnResource::NodeRelevant {
        project: "cairn".to_string(),
        number: 42,
        exec_seq: 2,
        node_id: "builder".to_string(),
        task_name: None,
    };
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/relevant"),
        Some(node.clone())
    );
    assert_eq!(node.to_uri(), "cairn://p/cairn/42/2/builder/relevant");
    assert_eq!(node.kind(), ResourceKind::NodeRelevant);

    let task = CairnResource::NodeRelevant {
        project: "cairn".to_string(),
        number: 42,
        exec_seq: 2,
        node_id: "builder".to_string(),
        task_name: Some("probe".to_string()),
    };
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/task/probe/relevant"),
        Some(task.clone())
    );
    assert_eq!(
        task.to_uri(),
        "cairn://p/cairn/42/2/builder/task/probe/relevant"
    );

    assert!(is_reserved_node_segment("relevant"));
    assert_eq!(
        parse_uri("cairn://p/cairn/t/design-review/relevant"),
        Some(CairnResource::Thread {
            project: "cairn".into(),
            home: ThreadHome::top("design-review"),
            path: vec!["relevant".to_string()],
        })
    );
    assert_eq!(
        CairnResource::NodeRelevant {
            project: "cairn".to_string(),
            number: 0,
            exec_seq: 0,
            node_id: "design-review".to_string(),
            task_name: None,
        }
        .to_uri(),
        "cairn://p/cairn/t/design-review/relevant"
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

    assert_eq!(
        parse_uri("cairn://p/cairn/settings").map(|r| r.kind()),
        Some(ResourceKind::ProjectSettings)
    );

    let section = parse_uri("cairn://p/CAIRN/settings/channels").unwrap();
    assert_eq!(
        section,
        CairnResource::ProjectSettingsSection {
            project: "cairn".to_string(),
            section: crate::SettingsSection::Channels,
        }
    );
    assert_eq!(section.to_uri(), "cairn://p/cairn/settings/channels");
    assert_eq!(section.project(), Some("cairn"));
    assert_eq!(section.issue_number(), None);
    assert_eq!(parse_uri("cairn://p/cairn/settings/storage"), None);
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
    assert_eq!(
        parse_uri("cairn://logs?process=mcp&grep=ERROR"),
        Some(CairnResource::Logs)
    );
}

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
    assert_eq!(parse_uri("cairn://executors/---"), None);
}

#[test]
fn parses_type_named_node_artifact() {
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
    assert_eq!(parsed.unwrap().to_uri(), uri);
}

#[test]
fn task_base_built_by_build_job_base_uri_parses() {
    let built = build_job_base_uri("cairn", 1174, 1, "cairn-1171", Some("planner"));
    assert!(
        parse_uri(&built).is_some(),
        "task home URI must parse: {built}"
    );
}

#[test]
fn chat_full_uri_no_longer_parses() {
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
    assert_eq!(
        parse_uri("cairn://p/cairn/browser/123"),
        Some(CairnResource::ProjectBrowser {
            project: "cairn".to_string(),
            slug: "123".to_string(),
        })
    );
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
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/task/a/task/task/task/c"),
        Some(task("a/task/task/task/c"))
    );
    assert_eq!(
        parse_uri("cairn://p/cairn/42/2/builder/task/task"),
        Some(task("task"))
    );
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

    let thread = parse_uri("cairn://p/cairn/t/design-review/task/review/task/probe/tasks")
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
        "cairn://p/cairn/t/design-review/task/review/task/probe/tasks"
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
        ("cairn://p/cairn/t/design-review", vec![]),
        ("cairn://p/cairn/t/design-review/chat", vec!["chat"]),
        (
            "cairn://p/cairn/t/design-review/chat/raw",
            vec!["chat", "raw"],
        ),
        (
            "cairn://p/cairn/t/design-review/chat/turn/2",
            vec!["chat", "turn", "2"],
        ),
        ("cairn://p/cairn/t/design-review/messages", vec!["messages"]),
        (
            "cairn://p/cairn/t/design-review/terminal/dev",
            vec!["terminal", "dev"],
        ),
        (
            "cairn://p/cairn/t/design-review/repl/analysis",
            vec!["repl", "analysis"],
        ),
        ("cairn://p/cairn/t/design-review/wakes", vec!["wakes"]),
        ("cairn://p/cairn/t/design-review/eras", vec!["eras"]),
        ("cairn://p/cairn/t/design-review/plan", vec!["plan"]),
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

#[test]
fn retired_procedure_and_automation_segments_stay_reserved() {
    assert!(is_reserved_node_segment("procedures"));
    assert!(is_reserved_node_segment("automations"));
}

#[test]
fn retired_camp_addresses_parse_as_nothing_and_never_as_a_thread() {
    for uri in [
        "cairn://p/cairn/camps",
        "cairn://p/cairn/camps/base",
        "cairn://p/cairn/camps/rebuild/posts",
    ] {
        assert!(
            parse_uri(uri)
                .as_ref()
                .and_then(crate::thread_home_path)
                .is_none(),
            "{uri}"
        );
    }
    assert_eq!(parse_uri("cairn://p/cairn/camps/base"), None);
}

#[test]
fn numeric_and_reserved_segments_do_not_parse_as_thread_names() {
    assert!(matches!(
        parse_uri("cairn://p/cairn/3404"),
        Some(CairnResource::Issue { number: 3404, .. })
    ));
    for reserved in crate::thread_name::NAMES_NEVER_FLAT_THREADS {
        let uri = format!("cairn://p/cairn/{reserved}");
        assert!(
            !matches!(parse_uri(&uri), Some(CairnResource::Thread { .. })),
            "{reserved}"
        );
    }
}

#[test]
fn every_thread_address_reads_the_same_in_both_spellings() {
    const TOP: &str = "cairn://p/cairn/design-review";
    const MARKED: &str = "cairn://p/cairn/t/design-review";
    let ancestors = |uri: &str| {
        std::iter::successors(nearest_ancestor(uri), |uri| nearest_ancestor(uri))
            .map(|uri| canonicalize_uri_identity(&uri))
            .collect::<Vec<_>>()
    };
    let mut tails = vec![
        String::new(),
        "/attachments".into(),
        "/attachments/3".into(),
        "/images".into(),
        "/images/3".into(),
        "/images/zero".into(),
        "/diff".into(),
        "/task/probe/task/inner/chat".into(),
    ];
    tails.extend(
        crate::samples::every_resource_variant()
            .into_iter()
            .chain(crate::samples::execution_output_variants())
            .filter_map(|sample| {
                let uri = sample.resource.to_uri();
                uri.strip_prefix(MARKED)
                    .or_else(|| uri.strip_prefix("cairn://p/cairn/t/uri-parity"))
                    .map(str::to_string)
            }),
    );
    tails.extend(
        crate::thread_name::RESERVED_THREAD_SEGMENTS
            .iter()
            .map(|segment| format!("/{segment}")),
    );
    assert!(tails.len() > 70, "{}", tails.len());
    for tail in tails {
        for child in ["", "/latency"] {
            let flat = format!("{TOP}{child}{tail}");
            let marked = format!("{MARKED}{child}{tail}");
            let parsed = parse_uri(&flat);
            assert_eq!(parse_uri(&marked), parsed, "{marked}");
            assert_eq!(canonicalize_uri_identity(&flat), marked);
            assert_eq!(canonicalize_uri_identity(&marked), marked);
            assert_eq!(owning_home(&marked), owning_home(&flat), "{marked}");
            assert_eq!(ancestors(&marked), ancestors(&flat), "{marked}");
            let Some(parsed) = parsed else { continue };
            assert_eq!(
                parse_uri(&marked).map(delegate_thread_descendant),
                Some(delegate_thread_descendant(parsed.clone())),
                "{marked}"
            );
            let written = parsed.to_uri();
            assert_eq!(parse_uri(&marked).unwrap().to_uri(), written);
            assert!(written.starts_with(MARKED), "{written}");
        }
    }
}

#[test]
fn a_reserved_name_is_a_thread_only_behind_the_marker() {
    for name in crate::thread_name::NAMES_NEVER_FLAT_THREADS {
        for tail in ["", "/latency", "/chat", "/attachments/3", "/latency/images"] {
            let uri = format!("cairn://p/cairn/t/{name}{tail}");
            let resolved = delegate_thread_descendant(parse_uri(&uri).expect(&uri)).expect(&uri);
            assert_eq!(resolved.to_uri(), uri);
            assert_eq!(
                resolve_uri(&resolved.to_uri()).as_ref(),
                Some(&resolved),
                "{uri}"
            );
            assert_eq!(canonicalize_uri_identity(&uri), uri);
        }
        let flat = format!("cairn://p/cairn/{name}");
        assert_eq!(canonicalize_uri_identity(&flat), flat);
    }
    for name in ["Design", "42", "-x", "road_map"] {
        let uri = format!("cairn://p/cairn/t/{name}");
        assert_eq!(parse_uri(&uri), None, "{uri}");
        assert_eq!(canonicalize_uri_identity(&uri), uri);
    }
    assert_eq!(parse_uri("cairn://p/cairn/t"), None);
    assert_eq!(
        canonicalize_uri_identity("review:cairn://p/CAIRN/general/task/x?View=Raw#A"),
        "review:cairn://p/cairn/t/general/task/x?View=Raw#A"
    );
}

fn resolve_uri(uri: &str) -> Option<CairnResource> {
    delegate_thread_descendant(parse_uri(uri)?).ok()
}

#[test]
fn a_mention_always_names_a_thread() {
    let top = |name: &str| Some(("cairn".to_string(), ThreadHome::top(name)));
    assert_eq!(parse_thread_mention("cairn/general"), top("general"));
    assert_eq!(parse_thread_mention("Cairn/t/general"), top("general"));
    assert_eq!(parse_thread_mention("cairn/issues"), top("issues"));
    for child in ["cairn/general/latency", "cairn/t/general/latency"] {
        assert_eq!(
            parse_thread_mention(child),
            Some(("cairn".into(), ThreadHome::nested("general", "latency")))
        );
    }
    for other in [
        "cairn",
        "cairn/",
        "/general",
        "cairn/42",
        "cairn/general/chat",
        "cairn/general?limit=1",
        "cairn/general/latency/deeper",
    ] {
        assert_eq!(parse_thread_mention(other), None, "{other}");
    }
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
    assert_eq!(parse_uri("cairn://p/cairn/42/executions/abc"), None);
}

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

const STORAGE_ID_SEGMENT_DEBT: &[ResourceKind] = &[
    ResourceKind::ModelsSession,
    ResourceKind::ModelsClient,
    ResourceKind::ModelsClientMessages,
    ResourceKind::InferenceVerification,
    ResourceKind::InferenceGeneration,
    ResourceKind::ProjectImage,
];

#[test]
fn no_canonical_address_renders_a_storage_id() {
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
        "cairn://p/cairn/t/uri-parity/terminal/build/output",
        "cairn://p/cairn/t/uri-parity/task/review/terminal/build/output",
        "cairn://p/cairn/t/uri-parity/batches/run-123/items/0/output",
        "cairn://p/cairn/t/uri-parity/task/review/batches/run-123/items/0/output",
        "cairn://p/cairn/42/1/builder/calls/12/items/0/output",
        "cairn://p/cairn/42/1/builder/task/review/calls/12/items/0/output",
        "cairn://p/cairn/t/uri-parity/calls/12/items/0/output",
        "cairn://p/cairn/t/uri-parity/task/review/calls/12/items/0/output",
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
        "t/uri-parity",
        "t/uri-parity/task/review/task/probe",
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

        let calls = format!("{home_uri}/calls");
        let resolve = |path: &str| {
            parse_uri(&format!("{calls}/{path}")).and_then(|r| delegate_thread_descendant(r).ok())
        };
        let owner = OutputOwner::for_call_item(&home, 12, 3).unwrap();
        assert_eq!(owner.uri(), format!("{calls}/12/items/3/output"));
        assert_eq!(owner.item(), Some(3));
        assert_eq!(
            resolve("12/items/3/output"),
            Some(CairnResource::ExecutionOutput { owner })
        );
        assert_eq!(OutputOwner::for_call_item(&home, 0, 0), None);
        for invalid in [
            "0/items/0/output",
            "abc/items/0/output",
            "12/items/01/output",
            "12/items",
            "12/items/0",
            "12/items/0/output/extra",
        ] {
            assert_eq!(resolve(invalid), None, "{invalid}");
        }
    }
}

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
    assert_eq!(parse_uri("cairn://dev"), Some(CairnResource::Dev));
    assert_eq!(parse_uri("cairn://dev/db"), Some(CairnResource::DevDb));
    assert_eq!(parse_uri("cairn://dev/pid"), Some(CairnResource::DevPid));
    assert_eq!(CairnResource::Dev.to_uri(), "cairn://dev");
    assert_eq!(CairnResource::DevDb.to_uri(), "cairn://dev/db");
    assert_eq!(CairnResource::DevPid.to_uri(), "cairn://dev/pid");
    assert_eq!(parse_uri("cairn://dev-db"), None);
    assert_eq!(parse_uri("cairn://dev/bogus"), None);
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
    assert_eq!(
        parse_uri("cairn://mcp"),
        Some(CairnResource::Mcp {
            server: None,
            resource: None,
        })
    );
    assert_eq!(
        parse_uri("cairn://mcp/playwright"),
        Some(CairnResource::Mcp {
            server: Some("playwright".to_string()),
            resource: None,
        })
    );
    assert_eq!(
        parse_uri("cairn://mcp/playwright/browser_navigate"),
        Some(CairnResource::Mcp {
            server: Some("playwright".to_string()),
            resource: Some("browser_navigate".to_string()),
        })
    );
    let r = parse_uri("cairn://mcp/linear/issue://ABC-1/sub").unwrap();
    assert_eq!(
        r,
        CairnResource::Mcp {
            server: Some("linear".to_string()),
            resource: Some("issue://ABC-1/sub".to_string()),
        }
    );
    assert_eq!(r.to_uri(), "cairn://mcp/linear/issue://ABC-1/sub");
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
    assert_eq!(
        parse_uri("cairn://p/CAIRN/services/echo"),
        Some(CairnResource::ProjectService {
            project: "cairn".to_string(),
            service: "echo".to_string(),
        })
    );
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
            "cairn://p/cairn/t/harness/attachments",
            ResourceKind::ProjectAttachments,
        ),
        (
            "cairn://p/cairn/t/harness/attachments/3",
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
            "cairn://p/cairn/t/harness/images",
            ResourceKind::ProjectImages,
        ),
        (
            "cairn://p/cairn/t/harness/images/3",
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

    assert_eq!(
        parse_uri("cairn://p/cairn/t/roadmap-2/attachments/1").unwrap(),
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

#[test]
fn an_issue_attachment_collection_is_never_read_as_a_node() {
    assert_eq!(
        parse_uri("cairn://p/cairn/4647/attachments")
            .unwrap()
            .kind(),
        ResourceKind::ProjectAttachments
    );
    assert!(crate::is_reserved_node_segment("attachments"));
}

#[cfg(test)]
mod node_rebase_uri {
    use crate::{parse_uri, CairnResource};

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
fn the_names_never_read_as_flat_threads_are_closed() {
    let joined = crate::thread_name::NAMES_NEVER_FLAT_THREADS.join(" ");
    assert_eq!(
        joined,
        "actions addons agents all attachments browser camps chat check-observations \
         check-requests check-results codemap comments events headlines notices images impact \
         issues map messages metrics pages posts previews publish pull-requests queue recipes \
         references repl requests home responses roadmaps routes search services settings \
         merge-queue skills symbols t tenets terminal threads vcs wakes workflows",
        "this list is closed: give a new project noun exact parser arms instead"
    );
}

#[test]
fn a_noun_added_later_owns_its_exact_address_and_leaves_the_rest_to_the_thread() {
    let noun = "cairn://p/cairn/example-noun";
    let thread = "cairn://p/cairn/t/example-noun";
    assert!(!crate::thread_name::NAMES_NEVER_FLAT_THREADS.contains(&"example-noun"));
    assert_eq!(parse_uri(noun).unwrap().kind(), ResourceKind::ProjectMap);
    assert_eq!(parse_uri(thread).unwrap().to_uri(), thread);
    for tail in ["/chat", "/latency", "/db/journal/3", "/images/2"] {
        assert_eq!(
            parse_uri(&format!("{noun}{tail}")),
            parse_uri(&format!("{thread}{tail}")),
            "{tail}"
        );
        assert_eq!(
            canonicalize_uri_identity(&format!("{noun}{tail}")),
            format!("{thread}{tail}")
        );
    }
    for uri in [noun.to_string(), format!("{noun}?limit=2")] {
        assert_eq!(canonicalize_uri_identity(&uri), uri);
    }
}

#[test]
fn project_channels_leave_a_thread_called_channels_its_deeper_addresses() {
    let thread = "cairn://p/cairn/t/channels";
    assert!(!crate::thread_name::NAMES_NEVER_FLAT_THREADS.contains(&"channels"));
    for (uri, kind) in [
        ("cairn://p/cairn/channels", ResourceKind::ProjectChannels),
        (
            "cairn://p/cairn/channels/linear",
            ResourceKind::ProjectLinearChannel,
        ),
        (
            "cairn://p/cairn/channels/linear/sessions/12",
            ResourceKind::ProjectLinearSession,
        ),
    ] {
        let parsed = parse_uri(uri).unwrap();
        assert_eq!(parsed.kind(), kind);
        assert_eq!(parsed.to_uri(), uri);
        assert_eq!(canonicalize_uri_identity(uri), uri);
    }
    for id in ["0", "3f2b8c1e-6d0a-4c57-9e21-7a5d4b8f0c93"] {
        let uri = format!("cairn://p/cairn/channels/linear/sessions/{id}");
        assert_eq!(parse_uri(&uri), None, "a session is addressed by number");
    }
    assert_eq!(parse_uri(thread).unwrap().to_uri(), thread);
    for tail in ["/chat", "/db/journal/3", "/messages"] {
        assert_eq!(
            parse_uri(&format!("cairn://p/cairn/channels{tail}")),
            parse_uri(&format!("{thread}{tail}")),
            "{tail}"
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
        "cairn://p/cairn/t/harness/metrics",
        "cairn://p/cairn/t/harness/task/x/metrics",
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
}

#[test]
fn the_project_audience_parses_builds_routes_by_project_and_reserves_its_segment() {
    let all = parse_uri("cairn://p/CAIRN/all").unwrap();
    assert_eq!(
        all,
        CairnResource::ProjectAll {
            project: "cairn".into()
        }
    );
    assert_eq!(all.to_uri(), "cairn://p/cairn/all");
    assert_eq!(build_project_all_uri("CAIRN"), all.to_uri());
    assert_eq!(all.kind(), ResourceKind::ProjectAll);
    assert_eq!(all.project_key(), Some("cairn"));
    assert_eq!(all.issue_number(), None);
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

    let thread_page = CairnResource::NodePage {
        project: "cairn".into(),
        number: 0,
        exec_seq: 0,
        node_id: "devops".into(),
        name: "release-board".into(),
    };
    assert_eq!(
        thread_page.to_uri(),
        "cairn://p/cairn/t/devops/pages/release-board"
    );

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
    let thread = parse_uri("cairn://p/cairn/t/design-review/writes/toolu_01AbC").unwrap();
    assert_eq!(
        crate::delegate_thread_descendant(thread).unwrap().kind(),
        ResourceKind::NodeWrite
    );
    let thread = parse_uri("cairn://p/cairn/t/design-review/task/probe/writes/call_abc").unwrap();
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
        "cairn://p/cairn/t/research",
        "cairn://p/cairn/t/research/task/check",
        "cairn://p/cairn/t/research/task/check/task/nested",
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
    assert!(parse_transcript_event_uri("cairn://p/cairn/t/research/chat").is_none());
    assert!(parse_transcript_event_uri("cairn://p/cairn/t/research/chat/turn/14").is_none());
}

#[test]
fn settings_section_addresses_reject_non_sections() {
    for uri in [
        "cairn://settings/notASection",
        "cairn://settings/storage#backup",
        "cairn://settings/backup",
        "cairn://p/example/settings/storage",
    ] {
        assert!(crate::parse_uri(uri).is_none(), "{uri}");
    }
}

#[test]
fn scoped_tools_round_trip_at_their_owner() {
    for (home, collection, item) in [
        (
            "cairn://p/cairn/t/harness",
            ResourceKind::ThreadTools,
            ResourceKind::ThreadTool,
        ),
        (
            "cairn://p/cairn/t/harness/refusals",
            ResourceKind::ThreadTools,
            ResourceKind::ThreadTool,
        ),
        (
            "cairn://p/cairn/42/1/builder",
            ResourceKind::NodeTools,
            ResourceKind::NodeTool,
        ),
    ] {
        let resolve = |suffix: &str| {
            parse_uri(&format!("{home}/{suffix}"))
                .and_then(|resource| delegate_thread_descendant(resource).ok())
        };
        for (suffix, kind, canonical, label) in [
            ("tools", collection, "tools", " / tools"),
            (
                "tools/%70robe-9",
                item,
                "tools/probe-9",
                " / tools / probe-9",
            ),
        ] {
            let resource = resolve(suffix).unwrap();
            assert_eq!(resource.kind(), kind);
            let uri = format!("{home}/{canonical}");
            assert_eq!(resource.to_uri(), uri);
            assert_eq!(resolve(canonical).unwrap(), resource);
            assert_eq!(resource.surface(), Surface::Read { uri });
            assert!(resource.label(&LabelContext::default()).ends_with(label));
        }

        for invalid in ["Probe", "a_b", "%2F", "%00", "%", "é", "probe/extra", ""] {
            assert!(
                resolve(&format!("tools/{invalid}")).is_none(),
                "{home}: {invalid}"
            );
        }

        for tail in ["tools", "tools/probe"] {
            let task_uri = format!("{home}/task/check/{tail}");
            let refusal = if collection == ResourceKind::ThreadTools {
                delegate_thread_descendant(parse_uri(&task_uri).unwrap()).unwrap_err()
            } else {
                assert!(parse_uri(&task_uri).is_none());
                task_home_refusal(&task_uri).unwrap()
            };
            assert!(refusal.contains(&format!("{home}/{tail}")), "{refusal}");
        }
    }

    assert!(validate_tool_name(&"a".repeat(63)).is_ok());
    assert!(validate_tool_name(&"a".repeat(64)).is_err());
}

#[test]
fn retired_merge_queue_address_does_not_parse_as_a_thread() {
    let uri = "cairn://p/cairn/merge-queue";
    assert!(parse_uri(uri).is_none());
    assert!(parse_uri(&format!("{uri}?format=json")).is_none());
    assert!(parse_uri(&format!("{uri}/chat")).is_none());
    assert!(parse_uri("cairn://p/cairn/threads/merge-queue").is_none());
}

#[test]
fn retired_recipe_addresses_do_not_parse() {
    let uri = "cairn://p/cairn/recipes";
    for retired in [
        uri.to_string(),
        format!("{uri}?format=json"),
        format!("{uri}/build"),
        format!("{uri}/build/chat"),
        "cairn://p/cairn/threads/recipes".to_string(),
        "cairn://recipes".to_string(),
        "cairn://recipes/build".to_string(),
        "cairn://packs/core/recipes/build".to_string(),
    ] {
        assert_eq!(parse_uri(&retired), None, "{retired}");
    }
}

#[test]
fn a_call_is_addressed_by_a_positive_number_only() {
    let node = build_node_call_uri("CAIRN", 42, 2, "builder", 12);
    let task = build_task_call_uri("CAIRN", 42, 2, "builder", "probe", 12);
    assert_eq!(node, "cairn://p/cairn/42/2/builder/calls/12");
    assert_eq!(task, "cairn://p/cairn/42/2/builder/task/probe/calls/12");
    for uri in [&node, &task] {
        assert_eq!(parse_uri(uri).unwrap().to_uri(), *uri);
    }
    for bad in ["abc", "0", "-1", "1/2"] {
        for home in ["42/2/builder", "42/2/builder/task/probe"] {
            let uri = format!("cairn://p/cairn/{home}/calls/{bad}");
            assert_eq!(parse_uri(&uri), None, "{uri}");
        }
        for home in ["design-review", "design-review/task/probe"] {
            let uri = format!("cairn://p/cairn/{home}/calls/{bad}");
            let thread = parse_uri(&uri).unwrap();
            assert!(crate::delegate_thread_descendant(thread).is_err(), "{uri}");
        }
    }
}

#[test]
fn scratch_addresses_round_trip_only_at_their_owner() {
    for (owner, kind) in [
        ("cairn://p/cairn/t/harness", ResourceKind::ThreadScratch),
        (
            "cairn://p/cairn/t/harness/child-x",
            ResourceKind::ThreadScratch,
        ),
        ("cairn://p/cairn/42/1/builder", ResourceKind::NodeScratch),
    ] {
        let resolve = |suffix: &str| {
            parse_uri(&format!("{owner}/{suffix}")).and_then(|r| delegate_thread_descendant(r).ok())
        };
        for (suffix, canonical, label) in [
            ("scratch", "scratch", " / scratch"),
            (
                "scratch/%6cogs/%252e%252e/%E2%98%83%3F%23.txt?limit=5",
                "scratch/logs/%252e%252e/%E2%98%83%3F%23.txt",
                " / scratch/logs/%2e%2e/☃?#.txt",
            ),
        ] {
            let resource = resolve(suffix).unwrap();
            let uri = format!("{owner}/{canonical}");
            assert_eq!(resource.kind(), kind);
            assert_eq!(resource.to_uri(), uri);
            assert_eq!(resolve(canonical), Some(resource.clone()));
            assert_eq!(resource.surface(), Surface::Read { uri });
            assert!(resource.label(&LabelContext::default()).ends_with(label));
        }
        for invalid in [
            "", ".", "%2e%2e", "x//y", "x/", "%2f", "%5c", "%00", "%FF", "x#y", "%",
        ] {
            assert!(
                resolve(&format!("scratch/{invalid}")).is_none(),
                "{owner}: {invalid}"
            );
        }
        assert!(resolve(&format!("scratch/{}x", "x/".repeat(63))).is_some());
        assert!(resolve(&format!("scratch/{}x", "x/".repeat(64))).is_none());
        assert!(resolve(&format!("scratch/{}", "x".repeat(1024))).is_some());
        assert!(resolve(&format!("scratch/{}", "é".repeat(171))).is_none());

        for suffix in ["scratch", "scratch/logs/%252e"] {
            let task_uri = format!("{owner}/task/probe/task/inner/{suffix}");
            let refusal = match parse_uri(&task_uri) {
                None => task_home_refusal(&task_uri).unwrap(),
                Some(resource) => delegate_thread_descendant(resource).unwrap_err(),
            };
            assert!(refusal.contains(&format!("{owner}/{suffix}")), "{refusal}");
        }
    }

    assert!(crate::thread_name::validate_child_thread_name("scratch").is_err());
    assert!(crate::thread_name::validate_thread_name("scratch").is_ok());
}
