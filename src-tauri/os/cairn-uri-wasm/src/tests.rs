use super::*;
use cairn_uri::samples::every_resource_variant;
use cairn_uri::{delegate_thread_descendant, parse_uri};

/// The JSON tag is the kind's slug, so the frontend keys on the same
/// names `cairn://help?kind=` and the contract table use.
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
        "cairn://p/cairn/design-review/procedures",
        "cairn://p/cairn/design-review/diff",
        "https://example.com",
    ] {
        assert_eq!(parse(uri), None);
        assert_eq!(label_with(uri, None), Ok(None));
        assert_eq!(surface(uri), None);
        assert_eq!(canonical(uri), None);
    }
}

/// What every export, and the thread resolver's refusal, returned for a corpus
/// of thread addresses before thread-scoped addresses carried a typed
/// `ThreadHome`. Captured from the base the change was made on, so a refactor
/// of how a home is carried is held to the bytes it replaced: the bare
/// session-artifact fallback, the refused and retired suffixes, task nesting,
/// attachment scopes, the reserved node coordinate, relative resolution and
/// the thread builders.
const THREAD_GOLDEN: &str = include_str!("thread_home_golden.json");

const NAMED: &str = r#"{"nodeLabel":"Builder","taskLabel":"Review"}"#;

fn thread_golden() -> serde_json::Value {
    serde_json::from_str(THREAD_GOLDEN).expect("the golden fixture is JSON")
}

fn observe(uri: &str) -> serde_json::Value {
    let refusal = match parse_uri(uri).map(delegate_thread_descendant) {
        Some(Err(refusal)) => Some(refusal),
        _ => None,
    };
    serde_json::json!({
        "uri": uri,
        "parses": parse_uri(uri).is_some(),
        "refusal": refusal,
        "parse": parse(uri),
        "label": label_with(uri, None).unwrap(),
        "namedLabel": label_with(uri, Some(NAMED)).unwrap(),
        "surface": surface(uri),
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
    for expected in golden["entries"].as_array().expect("entries") {
        let uri = expected["uri"].as_str().expect("uri");
        assert_eq!(&observe(uri), expected, "{uri}");
    }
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

/// Every thread home a resource, its node coordinate, or its surface carries.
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
        | CairnResource::ThreadServices { home, .. }
        | CairnResource::ThreadService { home, .. }
        | CairnResource::ThreadServiceStatus { home, .. }
        | CairnResource::ThreadServiceLog { home, .. }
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
    // Every node-family variant serializes its coordinate under these keys.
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

/// No address produces a child home yet: child threads arrive with their own
/// grammar, and until then every home is a top-level thread's.
#[test]
fn every_produced_thread_home_is_top_level() {
    let mut resources: Vec<CairnResource> = every_resource_variant()
        .into_iter()
        .map(|sample| sample.resource)
        .collect();
    resources.extend(golden_uris().iter().filter_map(|uri| resolve(uri)));
    let homes: Vec<_> = resources.iter().flat_map(homes_in).collect();
    assert!(
        homes.len() > 100,
        "the corpus reaches thread homes: {}",
        homes.len()
    );
    for home in homes {
        assert_eq!(home.child(), None, "{home:?}");
        assert_eq!(home, cairn_uri::ThreadHome::top(home.name()));
    }
}
