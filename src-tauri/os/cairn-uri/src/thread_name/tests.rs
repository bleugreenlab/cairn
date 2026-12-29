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
    for reserved in RESERVED_PROJECT_SEGMENTS {
        assert!(validate_thread_name(reserved).is_err(), "{reserved}");
    }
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
