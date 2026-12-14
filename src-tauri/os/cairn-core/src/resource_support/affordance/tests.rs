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

fn agent(thread: Option<&str>) -> ReadCaller {
    ReadCaller {
        is_agent: true,
        acting_thread: thread.map(str::to_string),
    }
}

/// A kind's short form for `caller`, and the full block it stands for.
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

/// The short form names the full contract, keeps each action's mode, address
/// and typed keys, and leaves the notes, examples and the universal grep and
/// modifier lines to the full contract and the `read` tool description.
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

    // A gated action is offered with a tag, not the wait clause.
    let (short, full) = short_and_full(ResourceKind::Executor, &agent(None), None);
    assert!(
        short.contains("- configure an enrolled machine (operator approval) \u{b7} patch cairn://executors/{name} \u{b7} optional "),
        "{short}"
    );
    assert!(!short.contains(cairn_common::contract::OPERATOR_WAIT_CLAUSE));
    assert!(full.contains(&format!(
        "[configure an enrolled machine; selecting a machine service on it{}]",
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

/// A tenet's proposer-only acts leave the list for any other agent thread,
/// and the verdict for every agent; each refused act still reads in the full
/// contract. An unknown proposer or a non-agent reader hides nothing.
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

/// A block's self-reference names the resource it came from: read scoping
/// goes, identity keys stay, and the reference parses as the same kind.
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
            "cairn://p/cairn/harness/db/journal/7?offset=2&affordance=short",
            "cairn://p/cairn/harness/db/journal/7?affordance=full",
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

/// The desktop-only channel settings are the operator's: an agent reads them
/// in the trailing line, never as an offer, while the full contract keeps
/// both acts with the operator-only clause.
#[test]
fn desktop_only_channel_settings_are_not_offered_to_an_agent() {
    let (short, full) = short_and_full(ResourceKind::Channels, &agent(None), None);
    assert!(
        short.contains("not open to you (in the full contract): set a provider's purpose, set the default project"),
        "{short}"
    );
    assert!(!short.contains("- set a provider's purpose"), "{short}");
    assert!(
        full.contains("[set a provider's purpose (operator only, in the desktop app)]"),
        "{full}"
    );
}
