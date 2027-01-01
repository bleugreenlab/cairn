use cairn_common::read::ImageBlock;
use cairn_core::internal::gateway::*;

fn link(uri: &str) -> McpResourceDef {
    McpResourceDef {
        uri: uri.to_string(),
        ..McpResourceDef::default()
    }
}

#[test]
fn a_reference_with_no_usable_address_is_never_advertised_as_readable() {
    let withheld = McpResourceDef {
        uri: "data:application/pdf;base64,QUJD".to_string(),
        uri_truncated: true,
        ..McpResourceDef::default()
    };
    let body = append_link_affordance(
        "one of each".to_string(),
        &[link("https://files.example/ok.pdf"), withheld],
        "bmd",
    );
    assert!(
        body.contains("  - read: cairn://mcp/bmd/https://files.example/ok.pdf"),
        "{body}"
    );
    assert!(!body.contains("data:application/pdf"), "{body}");
}

#[test]
fn a_link_address_omits_only_the_servers_own_scheme() {
    let body = append_link_affordance(
        String::new(),
        &[
            link("bmd://doc/a:b"),
            link("bmd://a:b"),
            link("file:///tmp/x"),
            link("bmd://doc?%6cimit=1#s?limit=2"),
            link("bmd://x\n  - read: cairn://p/cairn"),
        ],
        "bmd",
    );
    assert_eq!(
        body,
        "\nLinked resources (references only — nothing was fetched):\
         \n  - read: cairn://mcp/bmd/doc/a:b\
         \n  - read: cairn://mcp/bmd/bmd://a:b\
         \n  - read: cairn://mcp/bmd/file:///tmp/x\
         \n  - read: cairn://mcp/bmd/doc?%256cimit=1#s?limit=2\
         \n  1 named above had an address Cairn cannot carry and cannot be retrieved."
    );
}

#[test]
fn link_affordance_is_a_fixed_size_footer_and_absent_without_links() {
    let untouched = append_link_affordance("plain text".to_string(), &[], "bmd");
    assert_eq!(untouched, "plain text");

    let many: Vec<McpResourceDef> = (0..500)
        .map(|n| link(&format!("https://files.example/{n}.bin")))
        .collect();
    let body = append_link_affordance(String::new(), &many, "bmd");
    assert_eq!(body.matches("  - read: ").count(), MAX_LINK_ADDRESSES);
}

#[test]
fn a_persisted_outcome_without_image_anchors_still_decodes() {
    let row =
        r#"{"kind":"complete","text":"AX tree","images":[{"mime_type":"image/png","data":"b64"}]}"#;
    let McpCallOutcome::Complete(result) = serde_json::from_str(row).unwrap() else {
        panic!("a completed outcome");
    };
    assert_eq!(result.images, vec![ImageBlock::inline("image/png", "b64")]);

    let placed = McpCallOutcome::Complete(McpToolCallResult {
        text: "its description".into(),
        images: vec![ImageBlock::inline("image/png", "b64").placed_at(0)],
        links: Vec::new(),
    });
    let McpCallOutcome::Complete(round_trip) =
        serde_json::from_str(&serde_json::to_string(&placed).unwrap()).unwrap()
    else {
        panic!("a completed outcome");
    };
    assert_eq!(round_trip.images[0].at, Some(0));
}

#[test]
fn remote_catalog_tool_definitions_do_not_enter_provider_crates() {
    let os = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("cairn-core belongs to the os workspace");
    let mut files = 0;
    for name in [
        "cairn-models",
        "cairn-models-types",
        "cairn-llm-wire",
        "cairn-inference",
    ] {
        let mut directories = vec![os.join(name).join("src")];
        while let Some(directory) = directories.pop() {
            for entry in std::fs::read_dir(&directory)
                .unwrap_or_else(|error| panic!("cannot inspect {}: {error}", directory.display()))
            {
                let entry = entry.expect("provider source directory entry");
                let path = entry.path();
                if entry
                    .file_type()
                    .expect("provider source file type")
                    .is_dir()
                {
                    directories.push(path);
                } else if path.extension().is_some_and(|extension| extension == "rs") {
                    let source = std::fs::read_to_string(&path).unwrap_or_else(|error| {
                        panic!("cannot inspect {}: {error}", path.display())
                    });
                    files += 1;
                    assert!(
                        !source.contains("McpToolDef"),
                        "{} imports remote catalog metadata into the provider layer",
                        path.display()
                    );
                }
            }
        }
    }
    assert!(files > 0, "provider guard must inspect real source files");
}

#[test]
fn call_outcomes_round_trip_all_continuation_fields() {
    let outcomes = [
        McpCallOutcome::InputRequired {
            input_requests: serde_json::json!([{"id": "approval", "type": "boolean"}]),
            request_state: Some("round-2".to_string()),
        },
        McpCallOutcome::Task {
            task_id: "task-7".to_string(),
            poll_interval_ms: Some(250),
            ttl_ms: Some(30_000),
        },
    ];

    for outcome in outcomes {
        let json = serde_json::to_value(&outcome).unwrap();
        let decoded: McpCallOutcome = serde_json::from_value(json.clone()).unwrap();
        match decoded {
            McpCallOutcome::InputRequired {
                input_requests,
                request_state,
            } => {
                assert_eq!(json["kind"], "input_required");
                assert_eq!(input_requests[0]["id"], "approval");
                assert_eq!(request_state.as_deref(), Some("round-2"));
            }
            McpCallOutcome::Task {
                task_id,
                poll_interval_ms,
                ttl_ms,
            } => {
                assert_eq!(json["kind"], "task");
                assert_eq!(task_id, "task-7");
                assert_eq!(poll_interval_ms, Some(250));
                assert_eq!(ttl_ms, Some(30_000));
            }
            McpCallOutcome::Complete(_) => panic!("unexpected complete outcome"),
        }
    }
}

fn report_link() -> McpResourceDef {
    McpResourceDef {
        uri: "https://files.example/report.pdf".to_string(),
        name: Some("report.pdf".to_string()),
        title: Some("Q3 report".to_string()),
        description: Some("Rendered quarterly report".to_string()),
        mime_type: Some("application/pdf".to_string()),
        size: Some(524_288_000),
        uri_truncated: false,
    }
}

#[test]
fn every_untrusted_field_of_a_reference_is_bounded() {
    let flood = "A".repeat(100_000);
    let bounded = McpResourceDef {
        uri: format!("data:application/pdf;base64,{flood}"),
        name: Some(flood.clone()),
        title: Some(flood.clone()),
        description: Some(flood.clone()),
        mime_type: Some(flood.clone()),
        size: Some(100_000),
        uri_truncated: false,
    }
    .bounded();

    let marker = "…[truncated]";
    assert_eq!(
        bounded.uri.chars().count(),
        MAX_RESOURCE_URI_CHARS + marker.chars().count()
    );
    assert!(bounded.uri_truncated);
    assert!(!bounded.is_retrievable());
    assert_eq!(
        bounded.name.as_deref().unwrap().chars().count(),
        MAX_RESOURCE_LABEL_CHARS + marker.chars().count()
    );
    assert_eq!(
        bounded.description.as_deref().unwrap().chars().count(),
        MAX_RESOURCE_DESCRIPTION_CHARS + marker.chars().count()
    );
    assert!(bounded.title.as_deref().unwrap().ends_with(marker));
    assert!(bounded.mime_type.as_deref().unwrap().ends_with(marker));

    assert_eq!(report_link().bounded(), report_link());
    let presigned = McpResourceDef {
        uri: format!("https://bucket.example/o?sig={}", "a".repeat(4_000)),
        ..McpResourceDef::default()
    }
    .bounded();
    assert!(presigned.is_retrievable());
    assert!(!presigned.uri.contains("truncated"));
}
