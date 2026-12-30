use super::*;

#[test]
fn validates_thread_names() {
    for valid in ["roadmap", "roadmap-2", "2-roadmap"] {
        assert!(validate_thread_name(valid).is_ok(), "{valid}");
    }
    for invalid in [
        "", "Roadmap", "road_map", "123", "-", "-roadmap", "roadmap-",
    ] {
        assert!(validate_thread_name(invalid).is_err(), "{invalid}");
    }
    let refused = validate_thread_name("t").unwrap_err();
    assert!(refused.contains("marks a thread address"), "{refused}");
    for name in NAMES_NEVER_FLAT_THREADS.iter().filter(|name| **name != "t") {
        assert_eq!(validate_thread_name(name), Ok(()), "{name}");
        assert_eq!(
            validate_child_thread_name(name).is_err(),
            RESERVED_THREAD_SEGMENTS.contains(name),
            "{name}"
        );
    }
}

#[test]
fn a_thread_may_share_a_project_resources_name_without_sharing_its_address() {
    use crate::{is_agent_home, parse_uri, same_home, CairnResource, ThreadHome};
    for name in ["issues", "metrics", "services", "roadmaps", "pages"] {
        assert_eq!(validate_thread_name(name), Ok(()), "{name}");
        let flat = format!("cairn://p/cairn/{name}");
        let thread = format!("cairn://p/cairn/t/{name}");
        assert!(!same_home(&flat, &thread), "{name}");
        assert!(!is_agent_home(&flat) && is_agent_home(&thread), "{name}");
        assert_eq!(
            flat_address_notice("CAIRN", &ThreadHome::top(name)),
            Some(format!(
                "The thread's address is {thread}; the flat form {flat} resolves to the project resource instead"
            ))
        );
    }
    assert!(matches!(
        parse_uri("cairn://p/cairn/issues"),
        Some(CairnResource::ProjectIssues { .. })
    ));
}

#[test]
fn the_flat_address_notice_follows_the_parser() {
    use crate::ThreadHome;
    let notice = |home: ThreadHome| flat_address_notice("cairn", &home);
    assert_eq!(notice(ThreadHome::top("general")), None);
    assert_eq!(notice(ThreadHome::nested("general", "issues")), None);
    let later_noun = notice(ThreadHome::top("example-noun")).unwrap();
    assert!(later_noun.ends_with("resolves to the project resource instead"));
    let retired = notice(ThreadHome::top("camps")).unwrap();
    assert!(
        retired.ends_with("cairn://p/cairn/camps does not reach it"),
        "{retired}"
    );
}

#[test]
fn the_root_thread_and_its_sub_addresses_parse_as_a_top_level_thread() {
    use crate::{parse_uri, thread_root, ThreadHome};
    for project in ["cairn", "ws"] {
        let bare = parse_uri(&format!("cairn://p/{project}/root")).unwrap();
        let (key, home) = thread_root(&bare).unwrap();
        assert_eq!(key, project);
        assert!(home.is_root());
        for tail in ["", "/chat", "/db", "/pages/x", "/services", "/wakes"] {
            let parsed = |name: &str| {
                let uri = format!("cairn://p/{project}/{name}{tail}");
                parse_uri(&uri).unwrap_or_else(|| panic!("{uri} does not parse"))
            };
            assert_eq!(
                format!("{:?}", parsed("root")).replace("\"root\"", "\"general\""),
                format!("{:?}", parsed("general")),
                "/root{tail} reads as any thread's address does"
            );
        }
    }
    assert!(!ThreadHome::nested("general", ROOT_THREAD_NAME).is_root());
    assert!(!ThreadHome::top("general").is_root());
}
