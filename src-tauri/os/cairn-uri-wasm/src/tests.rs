use super::*;
use cairn_uri::samples::every_resource_variant;
use cairn_uri::{delegate_thread_descendant, parse_uri};

#[test]
fn every_sample_is_tagged_with_its_kind_slug() {
    for sample in every_resource_variant() {
        let json = serde_json::to_value(&sample.resource).unwrap();
        assert_eq!(
            json["kind"],
            sample.resource.kind().slug(),
            "{}",
            sample.resource.to_uri()
        );
    }
}

#[test]
fn every_sample_survives_parse_as_json() {
    for sample in every_resource_variant() {
        let uri = sample.resource.to_uri();
        let json = parse(&uri).unwrap_or_else(|| panic!("{uri} must resolve"));
        let back: CairnResource = serde_json::from_str(&json).unwrap();
        assert_eq!(back, sample.resource, "{uri}");
    }
}

#[test]
fn every_sample_has_a_label_and_a_tagged_surface() {
    for sample in every_resource_variant() {
        let uri = sample.resource.to_uri();
        assert!(label_with(&uri, None).unwrap().is_some(), "{uri}");
        let surface: serde_json::Value = serde_json::from_str(&surface(&uri).unwrap()).unwrap();
        assert!(surface["surface"].is_string(), "{uri}: {surface}");
    }
}

#[test]
fn two_spellings_of_one_address_have_one_canonical_form() {
    assert_eq!(
        canonical("cairn://p/CAIRN/42/1/builder/chat?limit=5").as_deref(),
        Some("cairn://p/cairn/42/1/builder/chat")
    );
    for sample in every_resource_variant() {
        let uri = sample.resource.to_uri();
        assert_eq!(canonical(&uri).as_deref(), Some(uri.as_str()));
    }
}

#[test]
fn a_label_context_takes_the_frontend_option_names() {
    let uri = "cairn://p/CAIRN/42/1/builder/task/review/chat";
    assert_eq!(
        label_with(uri, Some(r#"{"nodeLabel":"Builder","taskLabel":"Review"}"#)).unwrap(),
        Some("cairn/42 / Builder / Review".to_string())
    );
    assert_eq!(
        label_with(uri, Some("{}")).unwrap(),
        Some("cairn/42 / builder / review".to_string())
    );
    assert!(label_with(uri, Some(r#"{"node_label":"Builder"}"#)).is_err());
    assert!(label_with(uri, Some("not json")).is_err());
}

#[test]
fn a_refused_thread_path_resolves_to_nothing() {
    for uri in [
        "cairn://p/cairn/t/design-review/procedures",
        "cairn://p/cairn/t/design-review/diff",
        "https://example.com",
    ] {
        assert_eq!(parse(uri), None);
        assert_eq!(label_with(uri, None), Ok(None));
        assert_eq!(surface(uri), None);
        assert_eq!(canonical(uri), None);
    }
}

const THREAD_GOLDEN: &str = include_str!("thread_home_golden.json");

const NAMED: &str = r#"{"nodeLabel":"Builder","taskLabel":"Review"}"#;

fn thread_golden() -> serde_json::Value {
    serde_json::from_str(THREAD_GOLDEN).expect("the golden fixture is JSON")
}

fn as_pre_child_wire(json: Option<String>) -> serde_json::Value {
    fn fold(value: serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Object(map) => {
                if map.len() == 2 && map.get("child") == Some(&serde_json::Value::Null) {
                    if let Some(name @ serde_json::Value::String(_)) = map.get("name") {
                        return name.clone();
                    }
                }
                let queue = map.get("kind").and_then(|kind| kind.as_str()) == Some("thread-queue");
                map.into_iter()
                    .map(|(key, value)| {
                        let key = match key.as_str() {
                            "home"
                                if queue
                                    && value.get("child") == Some(&serde_json::Value::Null) =>
                            {
                                "thread".to_string()
                            }
                            "home" if value.get("child") == Some(&serde_json::Value::Null) => {
                                "name".to_string()
                            }
                            _ => key,
                        };
                        (key, fold(value))
                    })
                    .collect()
            }
            serde_json::Value::Array(items) => items.into_iter().map(fold).collect(),
            other => other,
        }
    }
    json.map_or(serde_json::Value::Null, |json| {
        fold(serde_json::from_str(&json).unwrap())
    })
}

const CHILD_GRAMMAR_CHANGED: &[&str] = &[
    "cairn://p/cairn/t/design-review/plan",
    "cairn://p/cairn/t/design-review/questions",
    "cairn://p/cairn/t/design-review/questions/q-1",
    "cairn://p/cairn/t/design-review/unknown/deeper/path",
    "cairn://p/cairn/t/design-review/plan/extra",
];

fn observe(uri: &str) -> serde_json::Value {
    let refusal = match parse_uri(uri).map(delegate_thread_descendant) {
        Some(Err(refusal)) => Some(refusal),
        _ => None,
    };
    serde_json::json!({
        "uri": uri,
        "parses": parse_uri(uri).is_some(),
        "refusal": refusal,
        "parse": as_pre_child_wire(parse(uri)),
        "label": label_with(uri, None).unwrap(),
        "namedLabel": label_with(uri, Some(NAMED)).unwrap(),
        "surface": as_pre_child_wire(surface(uri)),
        "canonical": canonical(uri),
    })
}

fn golden_uris() -> Vec<String> {
    thread_golden()["entries"]
        .as_array()
        .expect("entries")
        .iter()
        .map(|entry| entry["uri"].as_str().expect("uri").to_string())
        .collect()
}

#[test]
fn thread_addresses_read_exactly_as_they_did_before_the_typed_home() {
    let golden = thread_golden();
    let mut changed = Vec::new();
    for expected in golden["entries"]
        .as_array()
        .expect("entries")
        .iter()
        .chain(golden["childEntries"].as_array().expect("child entries"))
    {
        let uri = expected["uri"].as_str().expect("uri");
        let mut expected = expected.clone();
        for key in ["parse", "surface"] {
            expected[key] = expected[key]
                .as_str()
                .map_or(serde_json::Value::Null, |json| {
                    serde_json::from_str(json).unwrap()
                });
        }
        if observe(uri) != expected {
            changed.push(uri.to_string());
        }
    }
    assert_eq!(changed, CHILD_GRAMMAR_CHANGED);
    for expected in golden["relative"].as_array().expect("relative") {
        let base = expected["base"].as_str().expect("base");
        let input = expected["input"].as_str().expect("input");
        assert_eq!(
            format!("{:?}", cairn_uri::resolve_relative(base, input)),
            expected["result"].as_str().expect("result"),
            "{base} + {input}"
        );
    }

    let home = cairn_uri::ThreadHome::top("design-review");
    let scope = || cairn_uri::AttachmentScopeRef::Thread(home.clone());
    let built = serde_json::json!({
        "thread": cairn_uri::build_thread_uri("Cairn", &home),
        "task": cairn_uri::build_thread_task_uri("cairn", &home, "probe/task/inner"),
        "queue": cairn_uri::build_thread_queue_uri("cairn", &home),
        "services": cairn_uri::build_thread_services_uri("cairn", &home),
        "service": cairn_uri::build_thread_service_uri("cairn", &home, "tutor"),
        "serviceStatus": cairn_uri::build_thread_service_status_uri("cairn", &home, "tutor"),
        "serviceLog": cairn_uri::build_thread_service_log_uri("cairn", &home, "tutor"),
        "nodeCoordinate": cairn_uri::build_node_uri("cairn", 0, 0, "design-review"),
        "attachments": cairn_uri::build_project_attachments_uri("cairn", &scope()),
        "images": cairn_uri::build_project_images_uri("cairn", &scope()),
        "image": cairn_uri::build_project_image_uri(
            "cairn",
            &cairn_uri::AttachmentRef::Scoped { scope: scope(), ordinal: 4 },
        ),
    });
    assert_eq!(built, golden["builders"]);
}

fn homes_in(resource: &CairnResource) -> Vec<cairn_uri::ThreadHome> {
    use cairn_uri::{AttachmentRef, AttachmentScopeRef, NodeAddress, Surface};
    let mut homes = Vec::new();
    match resource {
        CairnResource::Thread { home, .. }
        | CairnResource::ThreadQueue { home, .. }
        | CairnResource::ThreadDb { home, .. }
        | CairnResource::ThreadDbSchema { home, .. }
        | CairnResource::ThreadDbTable { home, .. }
        | CairnResource::ThreadDbRow { home, .. }
        | CairnResource::ThreadScratch { home, .. }
        | CairnResource::ThreadTools { home, .. }
        | CairnResource::ThreadTool { home, .. }
        | CairnResource::ThreadServices { home, .. }
        | CairnResource::ThreadService { home, .. }
        | CairnResource::ThreadServiceStatus { home, .. }
        | CairnResource::ThreadServiceLog { home, .. }
        | CairnResource::ThreadQuestions { home, .. }
        | CairnResource::ThreadQuestion { home, .. }
        | CairnResource::ProjectAttachments {
            scope: AttachmentScopeRef::Thread(home),
            ..
        }
        | CairnResource::ProjectImages {
            scope: AttachmentScopeRef::Thread(home),
            ..
        }
        | CairnResource::ProjectAttachment {
            reference:
                AttachmentRef::Scoped {
                    scope: AttachmentScopeRef::Thread(home),
                    ..
                },
            ..
        }
        | CairnResource::ProjectImage {
            reference:
                AttachmentRef::Scoped {
                    scope: AttachmentScopeRef::Thread(home),
                    ..
                },
            ..
        } => homes.push(home.clone()),
        _ => {}
    }
    let json = serde_json::to_value(resource).unwrap();
    if let (Some(number), Some(exec_seq), Some(node_id)) = (
        json["number"].as_i64(),
        json["exec_seq"].as_i64(),
        json["node_id"].as_str(),
    ) {
        if let NodeAddress::Thread { home } =
            NodeAddress::new(number as i32, exec_seq as i32, node_id)
        {
            homes.push(home);
        }
    }
    match resource.surface() {
        Surface::ThreadChat { home, .. }
        | Surface::ThreadTenets { home, .. }
        | Surface::ThreadPage { home, .. } => homes.push(home),
        _ => {}
    }
    homes
}

#[test]
fn every_top_level_address_produces_a_top_level_home() {
    let mut resources: Vec<CairnResource> = every_resource_variant()
        .into_iter()
        .map(|sample| sample.resource)
        .collect();
    resources.extend(
        golden_uris()
            .iter()
            .filter(|uri| !CHILD_GRAMMAR_CHANGED.contains(&uri.as_str()))
            .filter_map(|uri| resolve(uri)),
    );
    let homes: Vec<_> = resources.iter().flat_map(homes_in).collect();
    assert!(
        homes.len() > 100,
        "the corpus reaches thread homes: {}",
        homes.len()
    );
    for home in homes {
        assert_eq!(home.child(), None, "{home:?}");
    }
}

#[test]
fn child_addresses_never_show_the_session_coordinate() {
    let child = cairn_uri::ThreadHome::nested("design-review", "child-x");
    let mut uris: Vec<String> = golden_uris()
        .iter()
        .filter_map(|uri| uri.strip_prefix("cairn://p/cairn/t/design-review/"))
        .filter(|rest| !rest.starts_with("threads"))
        .map(|rest| format!("cairn://p/cairn/t/design-review/child-x/{rest}"))
        .collect();
    uris.push("cairn://p/cairn/t/design-review/child-x".into());
    let mut resolved = 0;
    for uri in &uris {
        for output in [
            parse(uri),
            label_with(uri, None).unwrap(),
            label_with(uri, Some(NAMED)).unwrap(),
            surface(uri),
            canonical(uri),
        ]
        .into_iter()
        .flatten()
        {
            let without_node_id = output.replace("\"node_id\":\"design-review:child-x\"", "");
            assert!(
                !without_node_id.contains("design-review:child-x"),
                "{uri}: {output}"
            );
        }
        if let Some(resource) = resolve(uri) {
            resolved += 1;
            assert!(
                homes_in(&resource).iter().all(|home| *home == child),
                "{uri} resolves to a home other than the child's"
            );
        }
    }
    assert!(resolved > 60, "only {resolved} child addresses resolved");
    for (uri, kind) in [
        ("cairn://p/cairn/t/design-review/plan", "thread"),
        ("cairn://p/cairn/t/design-review/child-x/chat", "node-chat"),
        ("cairn://p/cairn/t/design-review/child-x/task/probe", "task"),
    ] {
        let json: serde_json::Value = serde_json::from_str(&parse(uri).unwrap()).unwrap();
        assert_eq!(json["kind"], kind, "{uri}");
    }
    for uri in [
        "cairn://p/cairn/t/design-review/unknown/deeper/path",
        "cairn://p/cairn/t/design-review/plan/extra",
    ] {
        assert_eq!(parse(uri), None, "{uri}");
    }
    let base = "cairn://p/cairn/t/design-review/child-x";
    for (suffix, kind) in [
        ("", "thread-chat"),
        ("/chat", "thread-chat"),
        ("/task/probe", "thread-chat"),
        ("/task/probe/chat", "thread-chat"),
        ("/tenets", "thread-tenets"),
        ("/pages/board", "thread-page"),
        ("/db", "read"),
        ("/questions", "read"),
        ("/services", "read"),
    ] {
        let uri = format!("{base}{suffix}");
        let actual: serde_json::Value = serde_json::from_str(&surface(&uri).unwrap()).unwrap();
        let expected = if kind == "read" {
            serde_json::json!({"surface": kind, "uri": uri})
        } else {
            let mut expected =
                serde_json::json!({"surface": kind, "project": "cairn", "home": child});
            if kind == "thread-page" {
                expected["page"] = "board".into();
            }
            expected
        };
        assert_eq!(actual, expected, "{uri}");
    }
    for uri in [
        "cairn://p/cairn/t/design-review/child-x",
        "cairn://p/cairn/t/design-review/child-x/chat/turn/3",
        "cairn://p/cairn/t/design-review/child-x/task/probe/terminal/dev",
        "cairn://p/cairn/t/design-review/child-x/db/journal",
    ] {
        assert_eq!(
            thread_home(uri).as_deref(),
            Some(r#"{"name":"design-review","child":"child-x"}"#),
            "{uri}"
        );
    }
    assert_eq!(
        thread_home("cairn://p/cairn/t/design-review/chat").as_deref(),
        Some(r#"{"name":"design-review","child":null}"#)
    );
    assert_eq!(thread_home("cairn://p/cairn/42/1/builder/chat"), None);
}

#[test]
fn thread_uri_is_the_inverse_of_thread_home() {
    for home in [
        r#"{"name":"design-review","child":null}"#,
        r#"{"name":"design-review","child":"child-x"}"#,
    ] {
        let uri = build_uri("thread", &format!(r#"["CAIRN",{home}]"#)).unwrap();
        assert_eq!(thread_home(&uri).as_deref(), Some(home), "{uri}");
        assert_eq!(canonical(&uri).as_deref(), Some(uri.as_str()));
    }
    assert_eq!(
        build_uri(
            "thread",
            r#"["CAIRN",{"name":"design-review","child":"child-x"}]"#
        )
        .unwrap(),
        "cairn://p/cairn/t/design-review/child-x"
    );
    for refused in [
        "not json",
        r#"{"name":"design-review","child":"chat"}"#,
        r#"{"name":"a/b","child":null}"#,
        r#"{"name":"design-review","child":null,"extra":1}"#,
    ] {
        assert!(
            build_uri("thread", &format!(r#"["CAIRN",{refused}]"#)).is_none(),
            "{refused}"
        );
    }
}

#[test]
fn built_queries_round_trip_through_the_resource_codec() {
    let uri = "cairn://p/cairn/vcs/log";
    assert_eq!(
        with_query(
            uri,
            r#"[{"key":"to","value":"branch&limit=9"},{"key":"limit","value":"1"}]"#,
            r#"["to","limit"]"#,
        )
        .as_deref(),
        Some("cairn://p/cairn/vcs/log?to=branch%26limit%3D9&limit=1")
    );
    assert_eq!(
        with_query(
            "cairn://db",
            r#"[{"key":"sql","value":"SELECT '%25&limit=9'"}]"#,
            r#"["sql","limit"]"#,
        )
        .as_deref(),
        Some("cairn://db?sql=SELECT '%25&limit=9'")
    );
    let db = "cairn://db?sql=SELECT '%25&limit=9'";
    assert_eq!(
        with_query(db, r#"[{"key":"limit","value":"1"}]"#, r#"["sql","limit"]"#).as_deref(),
        Some("cairn://db?sql=SELECT '%25&limit=9'&limit=1")
    );
    assert_eq!(
        canonical_target("cairn://p/CAIRN/vcs/log?grep=a%26limit=9").as_deref(),
        Some("cairn://p/cairn/vcs/log?grep=a%26limit=9")
    );
    let external = "cairn://mcp/remote/custom://catalog?filter=online";
    assert_eq!(canonical_target(external).as_deref(), Some(external));
}

#[test]
fn built_resources_match_the_grammar_after_normalization() {
    let cases = [
        ("project", r#"["CAIRN"]"#, Some("cairn://p/cairn")),
        (
            "project-metric",
            r#"["CAIRN","queue #1"]"#,
            Some("cairn://p/cairn/metrics/queue%20%231"),
        ),
        (
            "thread",
            r#"["CAIRN",{"name":"design-review","child":null}]"#,
            Some("cairn://p/cairn/t/design-review"),
        ),
        (
            "task",
            r#"["cairn://p/CAIRN/t/design-review/child-x","probe"]"#,
            Some("cairn://p/cairn/t/design-review/child-x/task/probe"),
        ),
        (
            "task",
            r#"["cairn://p/CAIRN/t/design-review/child-x","probe/task/check"]"#,
            Some("cairn://p/cairn/t/design-review/child-x/task/probe/task/check"),
        ),
        (
            "task",
            r#"["cairn://p/CAIRN/t/design-review/child-x","probe/chat"]"#,
            None,
        ),
        (
            "family-chat",
            r#"["cairn://p/CAIRN/t/design-review/child-x/task/probe"]"#,
            Some("cairn://p/cairn/t/design-review/child-x/task/probe/chat"),
        ),
        ("node", r#"["CAIRN",42,2,"builder/chat"]"#, None),
        (
            "family-artifact",
            r#"["cairn://p/CAIRN/42/2/builder","pages/pulse"]"#,
            Some("cairn://p/cairn/42/2/builder/pages/pulse"),
        ),
        (
            "thread",
            r#"["CAIRN",{"name":"design-review","child":"chat"}]"#,
            None,
        ),
    ];
    for (operation, args, expected) in cases {
        assert_eq!(build_uri(operation, args).as_deref(), expected, "{args}");
    }
}

#[test]
fn legacy_issue_drafts_name_a_project_but_not_a_resource() {
    let draft = "cairn://p/CAIRN/0";
    assert_eq!(legacy_issue_draft_project(draft).as_deref(), Some("cairn"));
    assert!(resolve(draft).is_none());
    assert!(build_uri("issue", r#"["CAIRN",0]"#).is_none());
    assert!(legacy_issue_draft_project("cairn://p/CAIRN/42/0").is_none());
}
