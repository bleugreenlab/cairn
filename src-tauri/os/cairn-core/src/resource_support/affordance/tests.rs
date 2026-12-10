use super::*;

/// The affordance a read of `uri` renders: the resolved resource's kind and
/// contract, bound to it, as the read path builds it.
fn rendered(uri: &str) -> (String, AffordanceSpec) {
    let resource = cairn_uri::delegate_thread_descendant(
        cairn_uri::parse_uri(uri).unwrap_or_else(|| panic!("{uri} parses")),
    )
    .unwrap_or_else(|error| panic!("{uri} resolves: {error}"));
    let spec = affordance_spec_for_kind(resource.kind(), Some(&resource))
        .unwrap_or_else(|| panic!("{uri} has a contract"));
    (render_affordance(&spec), spec)
}

/// A thread's questions, top-level or child, advertise the thread's own
/// address shape and bind their actions to the thread's address, never an
/// issue node's `{number}/{exec}/{node}`.
#[test]
fn a_threads_questions_advertise_the_threads_address() {
    for thread in [
        "cairn://p/cairn/harness",
        "cairn://p/cairn/harness/refusals",
    ] {
        let collection = format!("{thread}/questions");
        let (block, spec) = rendered(&collection);
        assert!(block.starts_with("## Thread questions\n"), "{block}");
        assert!(
            block.contains("- [ask question](cairn://p/{project}/{name}/questions): "),
            "{block}"
        );
        assert!(!block.contains("{number}"), "{block}");
        assert_eq!(spec.actions[0].uri.as_deref(), Some(collection.as_str()));

        let question = format!("{collection}/q-1");
        let (block, spec) = rendered(&question);
        assert!(block.starts_with("## Thread question\n"), "{block}");
        assert!(
            block.contains("- [answer question](cairn://p/{project}/{name}/questions/{segment}): "),
            "{block}"
        );
        assert!(!block.contains("{number}"), "{block}");
        for action in &spec.actions {
            assert_eq!(action.uri.as_deref(), Some(question.as_str()));
            // The example an agent copies is a thread's address too.
            assert!(
                action
                    .example
                    .contains("cairn://p/PROJ/topic/latency/questions/q-1"),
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
