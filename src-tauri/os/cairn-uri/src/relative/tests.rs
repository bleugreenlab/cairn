use super::*;

#[test]
fn the_operators_sketch_resolves_step_by_step() {
    let project = resolve_relative(ROOT_URI, "p/cairn").unwrap();
    assert_eq!(project, "cairn://p/cairn");
    let issue = resolve_relative(&project, "4279").unwrap();
    assert_eq!(issue, "cairn://p/cairn/4279");
    let node = resolve_relative(&issue, "1/builder").unwrap();
    assert_eq!(node, "cairn://p/cairn/4279/1/builder");
}

#[test]
fn dot_dot_climbs_past_segment_prefixes_that_name_nothing() {
    assert_eq!(
        resolve_relative("cairn://p/cairn/4279/1/builder", "..").unwrap(),
        "cairn://p/cairn/4279"
    );
    assert_eq!(
        resolve_relative("cairn://p/cairn/4279", "..").unwrap(),
        "cairn://p/cairn"
    );
    assert_eq!(resolve_relative("cairn://p/cairn", "..").unwrap(), ROOT_URI);
}

#[test]
fn dot_dot_from_a_marked_thread_reaches_the_project() {
    for (from, to) in [
        (
            "cairn://p/cairn/t/general/chat",
            "cairn://p/cairn/t/general",
        ),
        (
            "cairn://p/cairn/t/general/latency",
            "cairn://p/cairn/t/general",
        ),
        ("cairn://p/cairn/t/general", "cairn://p/cairn"),
    ] {
        assert_eq!(resolve_relative(from, "..").unwrap(), to);
    }
    assert_eq!(
        resolve_relative("cairn://p/cairn", "t/general/chat").unwrap(),
        "cairn://p/cairn/t/general/chat"
    );
    assert_eq!(
        anchor_address("cairn:@/t/general/chat", None, Some("CAIRN")).as_deref(),
        Some("cairn://p/cairn/t/general/chat")
    );
}

#[test]
fn dot_dot_at_the_root_is_an_error_not_a_silent_no_op() {
    assert!(resolve_relative(ROOT_URI, "..").is_err());
}

#[test]
fn dot_dot_composes_with_a_following_segment_path() {
    assert_eq!(
        resolve_relative("cairn://p/cairn/4279", "../4036").unwrap(),
        "cairn://p/cairn/4036"
    );
}

#[test]
fn a_lone_dot_re_reads_the_current_location() {
    assert_eq!(
        resolve_relative("cairn://p/cairn/4279", ".").unwrap(),
        "cairn://p/cairn/4279"
    );
}

#[test]
fn absolute_and_root_absolute_forms_ignore_the_cursor() {
    assert_eq!(
        resolve_relative("cairn://p/cairn/4279", "cairn://p/cairn/issues").unwrap(),
        "cairn://p/cairn/issues"
    );
    assert_eq!(
        resolve_relative("cairn://p/cairn/4279", "/posts").unwrap(),
        "cairn://posts"
    );
}

#[test]
fn home_shorthand_is_forwarded_for_the_host_to_resolve() {
    for target in ["cairn:~", "cairn:~/", "cairn:~?grep=x", "cairn:~/todos"] {
        assert_eq!(resolve_relative(ROOT_URI, target).unwrap(), target);
    }
}

#[test]
fn project_shorthand_is_forwarded_for_the_host_to_resolve() {
    for target in [
        "cairn:@",
        "cairn:@/issues?status=active",
        "cairn:@4321",
        "cairn:@performance",
    ] {
        assert_eq!(resolve_relative(ROOT_URI, target).unwrap(), target);
    }
}

#[test]
fn a_query_string_rides_through_unchanged() {
    assert_eq!(
        resolve_relative("cairn://p/cairn", "4279?grep=Status").unwrap(),
        "cairn://p/cairn/4279?grep=Status"
    );
    assert_eq!(
        resolve_relative("cairn://p/cairn/4279", "..?limit=5").unwrap(),
        "cairn://p/cairn?limit=5"
    );
}

#[test]
fn an_input_that_names_no_resource_is_rejected() {
    let error = resolve_relative(ROOT_URI, "nope").unwrap_err();
    assert!(error.contains("does not name a resource"), "{error}");
    assert!(resolve_relative("cairn://p/cairn/4279", "zz/builder").is_err());
    assert!(resolve_relative("cairn://p/cairn/4279/1/builder", "a/b/c/d").is_err());
}

#[test]
fn a_non_cairn_scheme_is_not_treated_as_a_segment_path() {
    assert!(resolve_relative(ROOT_URI, "file:src/lib.rs").is_err());
    assert!(resolve_relative(ROOT_URI, "https://example.com").is_err());
}

#[test]
fn segments_round_trip_through_the_root() {
    assert_eq!(uri_segments(ROOT_URI).unwrap(), Vec::<String>::new());
    assert_eq!(
        uri_segments("cairn://p/cairn/4279?grep=x").unwrap(),
        ["p", "cairn", "4279"]
    );
    assert!(uri_segments("file:src/lib.rs").is_err());
    assert_eq!(nearest_ancestor(ROOT_URI), None);
}

#[test]
fn owning_home_is_the_node_task_or_thread_an_address_belongs_to() {
    for (uri, home) in [
        (
            "cairn://p/cairn/9681/1/planner/plan",
            Some("cairn://p/cairn/9681/1/planner"),
        ),
        (
            "cairn://p/cairn/9681/1/planner",
            Some("cairn://p/cairn/9681/1/planner"),
        ),
        (
            "cairn://p/cairn/9686/1/builder/task/review/verdict",
            Some("cairn://p/cairn/9686/1/builder/task/review"),
        ),
        (
            "cairn://p/cairn/9686/1/builder/task/review/chat",
            Some("cairn://p/cairn/9686/1/builder/task/review"),
        ),
        (
            "cairn://p/cairn/t/uri-parity/questions/3",
            Some("cairn://p/cairn/t/uri-parity"),
        ),
        (
            "cairn://p/cairn/t/uri-parity/db/journal/12",
            Some("cairn://p/cairn/t/uri-parity"),
        ),
        (
            "cairn://p/cairn/t/uri-parity",
            Some("cairn://p/cairn/t/uri-parity"),
        ),
        (
            "cairn://p/cairn/t/design-review/task/probe/terminal/dev",
            Some("cairn://p/cairn/t/design-review/task/probe"),
        ),
        (
            "cairn://p/cairn/t/design-review/child-x/chat",
            Some("cairn://p/cairn/t/design-review/child-x"),
        ),
        ("cairn://p/cairn/9681", None),
        ("cairn://p/cairn/messages/346573", None),
        ("cairn://posts/42", None),
        ("https://example.com", None),
    ] {
        assert_eq!(owning_home(uri).as_deref(), home, "{uri}");
    }
}
