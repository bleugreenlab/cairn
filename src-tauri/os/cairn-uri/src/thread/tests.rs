use super::delegate_thread_descendant;
use crate::ResourceKind;
use crate::{parse_uri, CairnResource};

fn delegate(path: &str) -> Result<CairnResource, String> {
    let uri = format!("cairn://p/cairn/design-review/{path}");
    delegate_thread_descendant(parse_uri(&uri).expect("a thread path always parses"))
}

/// Every `CairnResource` variant survives being written as a URI and read
/// back — the whole trip, through both readers that share the grammar.
///
/// `to_uri` and `parse_uri` are the grammar; the meaning of a thread
/// sub-path lives here. That split is deliberate (one resolver for thread
/// sub-paths), but it is only safe while the composition is TOTAL, and
/// nothing on either side of the crate boundary can see the whole of it
/// alone. This is where the halves meet: `delegate_thread_descendant` is the
/// identity on everything that is not a thread sub-path, so one assertion
/// covers the parser's own families and the resolver's alike.
///
/// The sample table is exhaustive over the enum by construction, so a
/// variant added without a case fails to COMPILE in
/// `crate::samples`. That is the guard that was missing when
/// `build.rs` learned to render `procedures/<name>` and nothing learned to
/// read it, killing every procedure invocation and scheduled automation for
/// fifteen days (CAIRN-4725).
#[test]
fn every_resource_variant_survives_its_own_uri() {
    for sample in crate::samples::every_resource_variant() {
        let uri = sample.resource.to_uri();
        let parsed = parse_uri(&uri).unwrap_or_else(|| panic!("{uri} must parse"));
        let resolved = delegate_thread_descendant(parsed)
            .unwrap_or_else(|error| panic!("{uri} must resolve: {error}"));
        assert_eq!(
            resolved, sample.resource,
            "{uri} must read back as the variant that built it"
        );
    }
}

#[test]
fn a_thread_database_delegates_to_its_first_class_resource() {
    let resource = delegate("db").expect("a thread owns its database");
    assert_eq!(resource.kind(), ResourceKind::ThreadDb);
    assert_eq!(resource.to_uri(), "cairn://p/cairn/design-review/db");
    assert_eq!(resource.project(), Some("cairn"));
}

#[test]
fn a_thread_database_schema_delegates_to_its_read_only_resource() {
    let resource = delegate("db/schema").expect("a thread database exposes its schema");
    assert_eq!(resource.kind(), ResourceKind::ThreadDbSchema);
    assert_eq!(resource.to_uri(), "cairn://p/cairn/design-review/db/schema");
    assert_eq!(resource.project(), Some("cairn"));
}

#[test]
fn a_task_database_resolves_to_the_owning_thread_store() {
    let resource = delegate("task/probe/db").expect("a task uses its owning thread database");
    assert_eq!(resource.kind(), ResourceKind::ThreadDb);
    assert_eq!(resource.to_uri(), "cairn://p/cairn/design-review/db");
}

/// Every address under the retired surfaces, at session and task level,
/// is refused with the service shape that replaced it.
#[test]
fn procedures_and_automations_are_refused_with_the_service_shape() {
    for path in [
        "procedures",
        "procedures/collect",
        "task/probe/procedures",
        "task/probe/procedures/collect",
        "automations",
        "automations/auto-1",
        "task/probe/automations",
    ] {
        let refusal = delegate(path).expect_err(path);
        assert!(refusal.contains("tenet 1313"), "{path}: {refusal}");
        assert!(refusal.contains("serve({methods"), "{path}: {refusal}");
        assert!(refusal.contains("schedule"), "{path}: {refusal}");
        assert!(
            refusal.contains("cairn://p/cairn/design-review/services"),
            "{path}: {refusal}"
        );
    }
    assert!(delegate("automations")
        .unwrap_err()
        .starts_with("Thread automations are retired"));
    assert!(delegate("procedures/collect")
        .unwrap_err()
        .starts_with("Thread procedures are retired"));
}

/// The reserved coordinate carries the thread in the node slot and, for a
/// task, its own segment beside it — exactly as an issue task is named
/// beside its node.
#[test]
fn delegation_carries_the_reserved_thread_coordinate() {
    assert!(matches!(
        delegate("tenets").unwrap(),
        CairnResource::NodeArtifact { number: 0, exec_seq: 0, ref node_id, name: Some(ref name), .. }
            if node_id == "design-review" && name == "tenets"
    ));
    // A child's session coordinate is its own, never its parent's.
    assert!(matches!(
        delegate("latency/terminal/smoke").unwrap(),
        CairnResource::NodeTerminal { number: 0, exec_seq: 0, ref node_id, .. }
            if node_id == "design-review:latency"
    ));
    assert!(matches!(
        delegate("task/probe/return").unwrap(),
        CairnResource::TaskArtifact { number: 0, exec_seq: 0, ref node_id, ref task_name, name: Some(ref name), .. }
            if node_id == "design-review" && task_name == "probe" && name == "return"
    ));
    assert!(matches!(
        delegate("terminal/smoke").unwrap(),
        CairnResource::NodeTerminal { number: 0, exec_seq: 0, ref node_id, ref slug, .. }
            if node_id == "design-review" && slug == "smoke"
    ));
    // A bare thread stays a thread.
    assert_eq!(
        delegate_thread_descendant(parse_uri("cairn://p/cairn/design-review").unwrap())
            .unwrap()
            .kind(),
        ResourceKind::Thread
    );
}

/// Branch-shaped segments are refused with the reason. They are not
/// unimplemented: a thread session has no branch, so they name something
/// that does not exist. Before this they became artifacts of that name,
/// which read back as "no artifact 'diff' found".
#[test]
fn branch_shaped_segments_are_refused_with_a_reason() {
    for path in [
        "diff",
        "changed",
        "rebase",
        "preview",
        "task/probe/diff",
        "task/probe/changed",
        "task/probe/rebase",
        "task/probe/preview",
    ] {
        let error = delegate(path).expect_err("branch-shaped segments are refused");
        assert!(error.contains("no branch"), "{path}: {error}");
        assert!(error.contains("design-review"), "{path}: {error}");
        assert!(
            error.contains("cairn://p/cairn/design-review/checks"),
            "the refusal names the door that does judge a revision from a thread: {error}"
        );
    }
}

/// A thread's `checks` is its job's, at both levels, not a branch-shaped
/// resource.
///
/// `diff`, `changed`, and `rebase` describe a branch's CONTENTS and cannot
/// be answered without one. A check request names its own revision, so the
/// session files through the same `NodeChecks` a node does, at the reserved
/// thread coordinate, and a task through `TaskChecks` (CAIRN-3874). Refusing
/// the session's as branch-shaped left a thread no way to record a verdict
/// anyone else could cite.
#[test]
fn a_threads_checks_is_its_jobs_at_both_levels() {
    assert!(matches!(
        delegate("checks").expect("a session's checks delegates"),
        CairnResource::NodeChecks { number: 0, exec_seq: 0, ref node_id, .. }
            if node_id == "design-review"
    ));
    assert!(matches!(
        delegate("task/probe/checks").expect("a task's checks delegates"),
        CairnResource::TaskChecks { number: 0, exec_seq: 0, ref node_id, ref task_name, .. }
            if node_id == "design-review" && task_name == "probe"
    ));
}

/// A thread addresses every resource an execution node addresses.
///
/// Driven by the PARSER rather than by a list written here: for every segment
/// the parser resolves under a node, the same segment under a thread must
/// resolve to the same resource kind. A hand-written case list cannot fail
/// when a case is MISSING, which is how `permissions` — a sub-resource with
/// its own parser arm, omitted from the shared reserved-keyword list — was
/// once accepted as an artifact type-name. Adding a node sub-resource to the
/// parser now fails here until the thread mapping learns it too.
#[test]
fn a_thread_addresses_every_resource_a_node_does() {
    // Branch-shaped, and deliberately refused rather than mapped: a thread
    // has no branch. This is an assertion carrying its reason, not a silent
    // exemption — `branch_shaped_segments_are_refused_with_a_reason` pins it.
    // `checks` is mapped at both levels: a check request names its own
    // revision, so it is job-shaped, not branch-shaped.
    for (node_prefix, thread_prefix, level, refused) in [
        (
            "cairn://p/cairn/1/1/builder",
            "cairn://p/cairn/design-review",
            "node",
            &["diff", "changed", "rebase", "preview"][..],
        ),
        (
            "cairn://p/cairn/1/1/builder/task/probe",
            "cairn://p/cairn/design-review/task/probe",
            "task",
            &["diff", "changed", "rebase", "preview"][..],
        ),
        // Beneath a child thread, every sub-address means what it does
        // beneath a top-level one.
        (
            "cairn://p/cairn/1/1/builder",
            "cairn://p/cairn/design-review/latency",
            "node",
            &["diff", "changed", "rebase", "preview"][..],
        ),
        (
            "cairn://p/cairn/1/1/builder/task/probe",
            "cairn://p/cairn/design-review/latency/task/probe",
            "task",
            &["diff", "changed", "rebase", "preview"][..],
        ),
    ] {
        let mut checked = 0;
        // An artifact name is a task's only: at session level a bare segment
        // names a child thread (`child_thread_grammar`).
        let artifacts: &[&str] = if level == "task" {
            &["return", "notes"]
        } else {
            &[]
        };
        for segment in crate::RESERVED_NODE_SEGMENTS
            .iter()
            .copied()
            .chain(artifacts.iter().copied())
        {
            // What the parser does with this segment under a node is the
            // specification; a segment it resolves to nothing there is not
            // one a thread owes an answer for either.
            let Some(node) = parse_uri(&format!("{node_prefix}/{segment}")) else {
                continue;
            };
            let thread = parse_uri(&format!("{thread_prefix}/{segment}"))
                .expect("a thread path always parses");
            let delegated = delegate_thread_descendant(thread);

            if refused.contains(&segment) {
                assert!(
                    delegated.is_err(),
                    "{level} {segment} is branch-shaped and must be refused, not mapped"
                );
                continue;
            }
            // A thread owns metrics and an issue node does not, so the same
            // segment names the thread's own collection, not the node's
            // explanation of its absence. A session's questions are the
            // thread's own kind, so they advertise the thread's address
            // (`a_threads_questions_are_the_threads_own_kind`).
            let expected = match (segment, level) {
                ("metrics", _) => crate::ResourceKind::ThreadMetrics,
                ("questions", "node") => crate::ResourceKind::ThreadQuestions,
                _ => node.kind(),
            };
            assert_eq!(
                delegated.expect("a mapped segment delegates").kind(),
                expected,
                "a thread {level}'s {segment} must address what a node {level}'s {segment} does"
            );
            checked += 1;
        }
        assert!(
            checked >= 6,
            "the parser resolves several {level} sub-resources; only {checked} were compared, \
                 so this test is not exercising what it claims"
        );
    }
}

/// The multi-segment shapes the flat reserved-segment sweep above cannot
/// reach. Same rule, same specification: the parser decides.
#[test]
fn multi_segment_thread_paths_address_what_a_node_does() {
    for (node_path, thread_path) in [
        ("chat/raw", "chat/raw"),
        ("chat/turn/3", "chat/turn/3"),
        ("chat/2/7", "chat/2/7"),
        ("symbols/build_widget", "symbols/build_widget"),
        ("eras/7", "eras/7"),
        ("permissions/perm-1", "permissions/perm-1"),
        ("batches/req-1", "batches/req-1"),
        ("checks/requests", "checks/requests"),
        ("task/probe/checks/requests", "task/probe/checks/requests"),
        ("task/probe/batches/req-1", "task/probe/batches/req-1"),
        ("terminal/smoke", "terminal/smoke"),
        ("repl/analysis", "repl/analysis"),
        ("browser/default", "browser/default"),
        ("browser/main/network/req-1", "browser/main/network/req-1"),
        ("task/probe/chat/raw", "task/probe/chat/raw"),
        ("task/probe/chat/turn/2", "task/probe/chat/turn/2"),
        ("task/probe/chat/1/5", "task/probe/chat/1/5"),
        ("task/probe/terminal/build", "task/probe/terminal/build"),
        ("task/probe/browser/default", "task/probe/browser/default"),
        (
            "task/probe/permissions/perm-1",
            "task/probe/permissions/perm-1",
        ),
        ("task/probe/questions/q-1", "task/probe/questions/q-1"),
    ] {
        let node = parse_uri(&format!("cairn://p/cairn/1/1/builder/{node_path}"))
            .unwrap_or_else(|| panic!("node path {node_path} must parse"));
        let delegated = delegate(thread_path)
            .unwrap_or_else(|error| panic!("{thread_path} must delegate: {error}"));
        assert_eq!(delegated.kind(), node.kind(), "{thread_path}");
        // The same path beneath a child thread: same kind, the child's own
        // coordinate, and it builds back to the address it came from.
        let child_uri = format!("cairn://p/cairn/design-review/latency/{thread_path}");
        let child = delegate_thread_descendant(parse_uri(&child_uri).unwrap())
            .unwrap_or_else(|error| panic!("{child_uri} must delegate: {error}"));
        assert_eq!(child.kind(), node.kind(), "{child_uri}");
        if let Some(node_id) = child.node_id() {
            assert_eq!(node_id, "design-review:latency", "{child_uri}");
        }
        assert_eq!(child.to_uri(), child_uri);
    }
}

/// The union of what the two former interpreters knew, answered by the one
/// that replaced them.
///
/// These are the exact paths the split produced: `tasks` and the task write
/// families only the WRITE side knew (so `read cairn:~/tasks` reported "no
/// artifact 'tasks' found"), `chat/turn/N` only the READ side knew, and
/// `terminal/<slug>` neither knew (so a thread's terminal create was judged
/// against the thread resource itself and rejected). One function answers
/// for all of them now, and both dispatchers call it.
#[test]
fn the_one_normalizer_answers_what_each_side_used_to_know_alone() {
    for (path, kind) in [
        // Write knew these; read read them as artifact names.
        ("tasks", ResourceKind::NodeTasks),
        ("todos", ResourceKind::JobTodos),
        ("searches", ResourceKind::NodeSearches),
        ("questions", ResourceKind::ThreadQuestions),
        ("task/probe", ResourceKind::Task),
        ("task/probe/return", ResourceKind::TaskArtifact),
        // Read knew these; write had no arm at all.
        ("chat/turn/3", ResourceKind::NodeChatTurn),
        ("chat/2/7", ResourceKind::NodeChatEvent),
        ("repl/analysis", ResourceKind::NodeRepl),
        // Neither side knew these.
        ("terminal/smoke", ResourceKind::NodeTerminal),
        ("browser", ResourceKind::NodeBrowser),
        ("task/probe/terminal/build", ResourceKind::TaskTerminal),
        ("progress", ResourceKind::NodeProgress),
        ("calls", ResourceKind::NodeCalls),
        ("batches", ResourceKind::NodeBatches),
        ("task/probe/batches", ResourceKind::TaskBatches),
        ("symbols", ResourceKind::NodeSymbols),
        ("permissions", ResourceKind::NodePermissions),
        ("artifact", ResourceKind::NodeArtifact),
    ] {
        assert_eq!(
            delegate(path)
                .unwrap_or_else(|error| panic!("{path} must delegate: {error}"))
                .kind(),
            kind,
            "{path}"
        );
    }
}

/// A thread session's questions are the thread's own kind at both levels, so
/// their contract advertises the thread's address; they still project to the
/// session coordinate every question store and answer path reads.
#[test]
fn a_threads_questions_are_the_threads_own_kind() {
    for (home, coordinate) in [
        ("design-review", "design-review"),
        ("design-review/latency", "design-review:latency"),
    ] {
        let collection_uri = format!("cairn://p/cairn/{home}/questions");
        let collection = delegate_thread_descendant(parse_uri(&collection_uri).unwrap()).unwrap();
        assert_eq!(
            collection.kind(),
            ResourceKind::ThreadQuestions,
            "{collection_uri}"
        );
        assert_eq!(collection.to_uri(), collection_uri);
        assert_eq!(collection.as_question(), None);

        let question_uri = format!("{collection_uri}/q-1");
        let question = delegate_thread_descendant(parse_uri(&question_uri).unwrap()).unwrap();
        assert_eq!(
            question.kind(),
            ResourceKind::ThreadQuestion,
            "{question_uri}"
        );
        assert_eq!(question.to_uri(), question_uri);
        let address = question
            .as_question()
            .expect("a thread question is a question");
        assert_eq!(
            (address.number, address.exec_seq, address.node_id.as_ref()),
            (0, 0, coordinate)
        );
        assert_eq!(address.segment, "q-1");
        assert_eq!(address.task_name, None);
        // Minted where the question is stored, it reads back as the same
        // thread address.
        assert_eq!(
            crate::build_node_question_uri("cairn", 0, 0, coordinate, "q-1"),
            question_uri
        );
    }
    // A thread task's questions stay the task's.
    assert_eq!(
        delegate("task/probe/questions").unwrap().kind(),
        ResourceKind::TaskQuestions
    );
}

/// A second, unreserved segment under a thread is a child thread (tenet
/// 1510), and everything a thread has beneath its home a child has beneath
/// its own. This replaced the session-artifact fallback deliberately.
#[test]
fn child_thread_grammar() {
    let child = crate::ThreadHome::nested("design-review", "latency");
    assert_eq!(
        delegate("latency").unwrap(),
        CairnResource::Thread {
            project: "cairn".into(),
            home: child.clone(),
            path: Vec::new(),
        }
    );
    assert_eq!(
        delegate("latency/db").unwrap(),
        CairnResource::ThreadDb {
            project: "cairn".into(),
            home: child.clone(),
        }
    );
    assert!(matches!(
        delegate("latency/task/probe").unwrap(),
        CairnResource::Task { number: 0, exec_seq: 0, ref node_id, ref task_name, .. }
            if node_id == "design-review:latency" && task_name == "probe"
    ));
    assert_eq!(
        delegate("threads").unwrap(),
        CairnResource::ThreadChildren {
            project: "cairn".into(),
            home: crate::ThreadHome::top("design-review"),
        }
    );
    // One level deep: no grandchildren, no child collection under a child,
    // and nothing artifact-shaped beneath a child either.
    for path in [
        "latency/deeper",
        "latency/threads",
        "latency/plan",
        "latency/deeper/chat",
    ] {
        let error = delegate(path).expect_err(path);
        assert!(error.contains("one level deep"), "{path}: {error}");
    }
    // A segment that cannot be a child's name says why.
    for path in ["Latency", "7", "-x"] {
        assert!(delegate(path).is_err(), "{path}");
    }
    // The child's URI, label and surface never show the session coordinate.
    let uri = "cairn://p/cairn/design-review/latency/chat";
    let resolved = delegate_thread_descendant(parse_uri(uri).unwrap()).unwrap();
    assert_eq!(resolved.to_uri(), uri);
    let label = resolved.label(&crate::LabelContext::default());
    assert_eq!(label, "cairn/design-review/latency / chat");
    assert_eq!(
        resolved.surface(),
        crate::Surface::ThreadChat {
            project: "cairn".into(),
            home: child.clone(),
        }
    );
    assert_eq!(crate::owning_thread_home(&resolved), Some(child));
}

/// Every reserved word is refused as a child's name, and every segment the
/// thread grammar answers for is reserved: the list and the grammar cannot
/// drift apart in either direction.
#[test]
fn reserved_thread_segments_cover_every_sub_path() {
    for reserved in crate::thread_name::RESERVED_THREAD_SEGMENTS {
        let error = crate::thread_name::validate_child_thread_name(reserved).expect_err(reserved);
        assert!(error.contains("wakes") && error.contains("chat"), "{error}");
    }
    for segment in crate::RESERVED_NODE_SEGMENTS {
        assert!(
            crate::thread_name::RESERVED_THREAD_SEGMENTS.contains(segment),
            "node sub-address `{segment}` is not reserved for child names"
        );
    }
    // Every thread sample's first path segment is a sub-address, never a
    // child: the round-trip corpus would otherwise read it as one.
    for sample in crate::samples::every_resource_variant() {
        let uri = sample.resource.to_uri();
        let Some(rest) = uri.strip_prefix("cairn://p/cairn/design-review/") else {
            continue;
        };
        let first = rest.split(['/', '?']).next().unwrap();
        assert!(
            crate::thread_name::RESERVED_THREAD_SEGMENTS.contains(&first),
            "{uri}: `{first}` follows a thread home but is not reserved"
        );
    }
    // Every thread-scoped sample also round-trips beneath a child.
    for sample in crate::samples::every_resource_variant() {
        let uri = sample.resource.to_uri();
        let Some(rest) = uri.strip_prefix("cairn://p/cairn/design-review/") else {
            continue;
        };
        let child_uri = format!("cairn://p/cairn/design-review/latency/{rest}");
        let resolved = delegate_thread_descendant(parse_uri(&child_uri).unwrap());
        // The one sub-address a child lacks: it has no children of its own.
        if sample.resource.kind() == ResourceKind::ThreadChildren {
            assert!(resolved.unwrap_err().contains("one level deep"));
            continue;
        }
        let resolved = resolved.unwrap_or_else(|error| panic!("{child_uri}: {error}"));
        assert_eq!(resolved.kind(), sample.resource.kind(), "{child_uri}");
        assert_eq!(resolved.to_uri(), child_uri);
    }
    // And the other way: every reserved word still is a sub-address, so no
    // stale entry quietly forbids a child name. A word is a node keyword, the
    // first segment of some thread sample, or one the grammar refuses or keeps
    // by name.
    const REFUSED_OR_KEPT_BY_NAME: &[&str] = &[
        "procedures", // retired (tenet 1313), refused with the service shape
        "automations",
        "diff", // branch-shaped, refused under a thread
        "changed",
        "rebase",
        "preview",
        "tenets", // the thread's Tenets facet
        "arc",    // retired, refused with what replaced it
        "images", // the thread's attachment scope (parse.rs)
        "attachments",
        "question", // a node keyword's singular, never a child
        "buckets",  // a thread's buckets, kept before their resource parses
    ];
    let sample_firsts: Vec<String> = crate::samples::every_resource_variant()
        .into_iter()
        .filter_map(|sample| {
            sample
                .resource
                .to_uri()
                .strip_prefix("cairn://p/cairn/design-review/")
                .and_then(|rest| rest.split(['/', '?']).next())
                .map(str::to_string)
        })
        .collect();
    for reserved in crate::thread_name::RESERVED_THREAD_SEGMENTS {
        assert!(
            crate::RESERVED_NODE_SEGMENTS.contains(reserved)
                || sample_firsts.iter().any(|first| first == reserved)
                || REFUSED_OR_KEPT_BY_NAME.contains(reserved),
            "`{reserved}` is reserved for child names but names no thread sub-address"
        );
    }
    assert!(crate::thread_name::validate_child_thread_name("12")
        .unwrap_err()
        .contains("numeric"));
}

/// The session coordinate's codec reads back what it wrote, and nothing it
/// did not: a malformed coordinate is never quietly its parent.
#[test]
fn the_session_coordinate_round_trips_and_refuses_malformed_forms() {
    use crate::ThreadHome;
    for home in [
        ThreadHome::top("general"),
        ThreadHome::nested("execution", "latency"),
    ] {
        assert_eq!(
            ThreadHome::from_session_coordinate(&home.session_coordinate()),
            Some(home)
        );
    }
    for bad in ["a:b:c", "a:chat", "a:", ":b", "A:b", "a:7"] {
        assert_eq!(ThreadHome::from_session_coordinate(bad), None, "{bad}");
        assert!(matches!(
            crate::NodeAddress::new(0, 0, bad),
            crate::NodeAddress::Thread { ref home } if home.child().is_none() && home.parts().0 == bad
        ));
    }
}
