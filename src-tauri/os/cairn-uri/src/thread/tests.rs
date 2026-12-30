use super::delegate_thread_descendant;
use crate::ResourceKind;
use crate::{parse_uri, CairnResource};

fn delegate(path: &str) -> Result<CairnResource, String> {
    let uri = format!("cairn://p/cairn/t/design-review/{path}");
    delegate_thread_descendant(parse_uri(&uri).expect("a thread path always parses"))
}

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
    assert_eq!(resource.to_uri(), "cairn://p/cairn/t/design-review/db");
    assert_eq!(resource.project(), Some("cairn"));
}

#[test]
fn a_thread_database_schema_delegates_to_its_read_only_resource() {
    let resource = delegate("db/schema").expect("a thread database exposes its schema");
    assert_eq!(resource.kind(), ResourceKind::ThreadDbSchema);
    assert_eq!(
        resource.to_uri(),
        "cairn://p/cairn/t/design-review/db/schema"
    );
    assert_eq!(resource.project(), Some("cairn"));
}

#[test]
fn a_task_database_resolves_to_the_owning_thread_store() {
    let resource = delegate("task/probe/db").expect("a task uses its owning thread database");
    assert_eq!(resource.kind(), ResourceKind::ThreadDb);
    assert_eq!(resource.to_uri(), "cairn://p/cairn/t/design-review/db");
}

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
            refusal.contains("cairn://p/cairn/t/design-review/services"),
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

#[test]
fn delegation_carries_the_reserved_thread_coordinate() {
    assert!(matches!(
        delegate("tenets").unwrap(),
        CairnResource::NodeArtifact { number: 0, exec_seq: 0, ref node_id, name: Some(ref name), .. }
            if node_id == "design-review" && name == "tenets"
    ));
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
    assert_eq!(
        delegate_thread_descendant(parse_uri("cairn://p/cairn/t/design-review").unwrap())
            .unwrap()
            .kind(),
        ResourceKind::Thread
    );
}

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
            error.contains("cairn://p/cairn/t/design-review/checks"),
            "the refusal names the door that does judge a revision from a thread: {error}"
        );
    }
}

#[test]
fn a_threads_impact_is_refused_with_the_project_address_that_answers() {
    for path in ["impact", "task/probe/impact"] {
        let error = delegate(path).expect_err("a thread has no branch to rank");
        assert!(error.contains("no branch"), "{path}: {error}");
        assert!(
            error.contains("cairn://p/cairn/impact?files=")
                && error.contains("cairn://p/cairn/impact?to="),
            "{path}: {error}"
        );
        assert!(!error.contains("check request"), "{path}: {error}");
    }
}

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

#[test]
fn a_thread_addresses_every_resource_a_node_does() {
    for (node_prefix, thread_prefix, level, refused) in [
        (
            "cairn://p/cairn/1/1/builder",
            "cairn://p/cairn/t/design-review",
            "node",
            &[
                "diff",
                "changed",
                "impact",
                "rebase",
                "preview",
                "upstream-sync",
            ][..],
        ),
        (
            "cairn://p/cairn/1/1/builder/task/probe",
            "cairn://p/cairn/t/design-review/task/probe",
            "task",
            &[
                "diff",
                "changed",
                "impact",
                "rebase",
                "preview",
                "upstream-sync",
            ][..],
        ),
        (
            "cairn://p/cairn/1/1/builder",
            "cairn://p/cairn/t/design-review/latency",
            "node",
            &[
                "diff",
                "changed",
                "impact",
                "rebase",
                "preview",
                "upstream-sync",
            ][..],
        ),
        (
            "cairn://p/cairn/1/1/builder/task/probe",
            "cairn://p/cairn/t/design-review/latency/task/probe",
            "task",
            &[
                "diff",
                "changed",
                "impact",
                "rebase",
                "preview",
                "upstream-sync",
            ][..],
        ),
    ] {
        let mut checked = 0;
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
            let expected = match (segment, level) {
                ("metrics", _) => crate::ResourceKind::ThreadMetrics,
                ("questions", "node") => crate::ResourceKind::ThreadQuestions,
                ("tools", "node") => crate::ResourceKind::ThreadTools,
                ("scratch", "node") => crate::ResourceKind::ThreadScratch,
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

#[test]
fn multi_segment_thread_paths_address_what_a_node_does() {
    for (node_path, thread_path) in [
        ("chat/raw", "chat/raw"),
        ("chat/turn/3", "chat/turn/3"),
        ("chat/2/7", "chat/2/7"),
        ("symbols/build_widget", "symbols/build_widget"),
        ("eras/7", "eras/7"),
        ("permissions/perm-1", "permissions/perm-1"),
        ("calls/12", "calls/12"),
        ("task/probe/calls/12", "task/probe/calls/12"),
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
        let child_uri = format!("cairn://p/cairn/t/design-review/latency/{thread_path}");
        let child = delegate_thread_descendant(parse_uri(&child_uri).unwrap())
            .unwrap_or_else(|error| panic!("{child_uri} must delegate: {error}"));
        assert_eq!(child.kind(), node.kind(), "{child_uri}");
        if let Some(node_id) = child.node_id() {
            assert_eq!(node_id, "design-review:latency", "{child_uri}");
        }
        assert_eq!(child.to_uri(), child_uri);
    }
}

#[test]
fn the_one_normalizer_answers_what_each_side_used_to_know_alone() {
    for (path, kind) in [
        ("tasks", ResourceKind::NodeTasks),
        ("todos", ResourceKind::JobTodos),
        ("searches", ResourceKind::NodeSearches),
        ("questions", ResourceKind::ThreadQuestions),
        ("task/probe", ResourceKind::Task),
        ("task/probe/return", ResourceKind::TaskArtifact),
        ("chat/turn/3", ResourceKind::NodeChatTurn),
        ("chat/2/7", ResourceKind::NodeChatEvent),
        ("repl/analysis", ResourceKind::NodeRepl),
        ("terminal/smoke", ResourceKind::NodeTerminal),
        ("browser", ResourceKind::NodeBrowser),
        ("task/probe/terminal/build", ResourceKind::TaskTerminal),
        ("progress", ResourceKind::NodeProgress),
        ("agent-calls", ResourceKind::NodeAgentCalls),
        ("calls", ResourceKind::NodeCalls),
        ("calls/12", ResourceKind::NodeCall),
        ("task/probe/calls", ResourceKind::TaskCalls),
        ("task/probe/calls/12", ResourceKind::TaskCall),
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

#[test]
fn a_threads_questions_are_the_threads_own_kind() {
    for (home, coordinate) in [
        ("t/design-review", "design-review"),
        ("t/design-review/latency", "design-review:latency"),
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
        assert_eq!(
            crate::build_node_question_uri("cairn", 0, 0, coordinate, "q-1"),
            question_uri
        );
    }
    assert_eq!(
        delegate("task/probe/questions").unwrap().kind(),
        ResourceKind::TaskQuestions
    );
}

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
    for path in [
        "latency/deeper",
        "latency/threads",
        "latency/plan",
        "latency/deeper/chat",
    ] {
        let error = delegate(path).expect_err(path);
        assert!(error.contains("one level deep"), "{path}: {error}");
    }
    for path in ["Latency", "7", "-x"] {
        assert!(delegate(path).is_err(), "{path}");
    }
    let uri = "cairn://p/cairn/t/design-review/latency/chat";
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
    for sample in crate::samples::every_resource_variant() {
        let uri = sample.resource.to_uri();
        let Some(rest) = uri.strip_prefix("cairn://p/cairn/t/design-review/") else {
            continue;
        };
        let first = rest.split(['/', '?']).next().unwrap();
        assert!(
            crate::thread_name::RESERVED_THREAD_SEGMENTS.contains(&first),
            "{uri}: `{first}` follows a thread home but is not reserved"
        );
    }
    for sample in crate::samples::every_resource_variant() {
        let uri = sample.resource.to_uri();
        let Some(rest) = uri.strip_prefix("cairn://p/cairn/t/design-review/") else {
            continue;
        };
        let child_uri = format!("cairn://p/cairn/t/design-review/latency/{rest}");
        let resolved = delegate_thread_descendant(parse_uri(&child_uri).unwrap());
        if sample.resource.kind() == ResourceKind::ThreadChildren {
            assert!(resolved.unwrap_err().contains("one level deep"));
            continue;
        }
        let resolved = resolved.unwrap_or_else(|error| panic!("{child_uri}: {error}"));
        assert_eq!(resolved.kind(), sample.resource.kind(), "{child_uri}");
        assert_eq!(resolved.to_uri(), child_uri);
    }
    const REFUSED_OR_KEPT_BY_NAME: &[&str] = &[
        "procedures",
        "automations",
        "diff",
        "changed",
        "rebase",
        "preview",
        "tenets",
        "arc",
        "images",
        "attachments",
        "question",
    ];
    let sample_firsts: Vec<String> = crate::samples::every_resource_variant()
        .into_iter()
        .filter_map(|sample| {
            sample
                .resource
                .to_uri()
                .strip_prefix("cairn://p/cairn/t/design-review/")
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

#[test]
fn bucket_addresses_round_trip_and_refuse_ambiguous_paths() {
    use crate::{CairnResource, ThreadHome};
    let samples = [
        CairnResource::ThreadBuckets {
            project: "cairn".into(),
            home: ThreadHome::nested("experiments", "latency"),
        },
        CairnResource::ThreadBucket {
            project: "cairn".into(),
            home: ThreadHome::top("experiments"),
            bucket: "datasets".into(),
            path: Vec::new(),
        },
        CairnResource::ThreadBucket {
            project: "cairn".into(),
            home: ThreadHome::nested("experiments", "latency"),
            bucket: "exp 1".into(),
            path: vec!["results".into(), "a%b".into(), "run 7.json".into()],
        },
    ];
    for sample in samples {
        let uri = sample.to_uri();
        assert!(!uri.ends_with('/'), "{uri}");
        let parsed = delegate_thread_descendant(parse_uri(&uri).unwrap()).unwrap();
        assert_eq!(parsed, sample, "{uri}");
    }
    let encoded = CairnResource::ThreadBucket {
        project: "cairn".into(),
        home: ThreadHome::top("experiments"),
        bucket: "exp 1".into(),
        path: vec!["a%b".into()],
    };
    assert_eq!(
        encoded.to_uri(),
        "cairn://p/cairn/t/experiments/buckets/exp%201/a%25b"
    );
    assert_eq!(
        encoded.label(&crate::LabelContext::default()),
        "cairn/experiments / bucket exp 1/a%b"
    );
    for bad in [
        "cairn://p/cairn/t/experiments/buckets/runs/a%2Fb",
        "cairn://p/cairn/t/experiments/buckets/runs/%2e%2e",
        "cairn://p/cairn/t/experiments/buckets/%2e%2e",
    ] {
        assert!(
            delegate_thread_descendant(parse_uri(bad).unwrap()).is_err(),
            "{bad}"
        );
    }
}
