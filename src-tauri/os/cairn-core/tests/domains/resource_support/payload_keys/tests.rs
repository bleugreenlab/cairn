use cairn_common::adjustment::Adjustment;
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode};
use cairn_core::internal::resource_support::payload_keys::*;
use cairn_uri::ResourceKind;
use serde_json::json;

fn normalize(
    kind: ResourceKind,
    mode: ChangeMode,
    payload: serde_json::Value,
) -> (Result<Vec<Adjustment>, String>, serde_json::Value) {
    let mut item = ChangeItem {
        target: String::new(),
        mode,
        payload: Some(payload),
    };
    let resource = cairn_uri::samples::every_resource_variant()
        .into_iter()
        .map(|sample| sample.resource)
        .find(|resource| resource.kind() == kind)
        .unwrap_or_else(|| panic!("no sample for {kind:?}"));
    let outcome = normalize_payload_keys(0, &mut item, &resource);
    (outcome, item.payload.unwrap())
}

#[test]
fn declared_booleans_convert_only_exact_string_booleans() {
    for (kind, mode, key) in [
        (ResourceKind::Issue, ChangeMode::Patch, "endorse"),
        (ResourceKind::ProjectIssues, ChangeMode::Append, "endorse"),
        (ResourceKind::NodeArtifact, ChangeMode::Patch, "confirmed"),
    ] {
        for (text, expected) in [("true", true), ("FALSE", false), ("TrUe", true)] {
            let (outcome, payload) = normalize(kind, mode, json!({key: text}));
            assert_eq!(payload[key], json!(expected));
            assert_eq!(
                cairn_common::adjustment::render(&outcome.unwrap()),
                format!(
                    "Adjusted: `changes[0].payload.{key}` {text:?} → {expected} (string boolean)."
                )
            );
        }
        for value in [
            json!("yes"),
            json!(" true "),
            json!(null),
            json!(1),
            json!([]),
            json!({}),
        ] {
            let (outcome, _) = normalize(kind, mode, json!({key: value}));
            if value.is_null() {
                assert!(outcome.unwrap().is_empty());
                continue;
            }
            let error = outcome.unwrap_err();
            assert!(error.contains("takes a boolean"), "{error}");
        }
    }
}

#[test]
fn a_string_under_a_misspelled_array_of_objects_key_is_refused_naming_both() {
    let (outcome, _) = normalize(
        ResourceKind::JobTodos,
        ChangeMode::Append,
        json!({"todo": "buy milk"}),
    );
    let error = outcome.unwrap_err();
    assert!(
            error.contains(
                "`todo` is not a key here; the nearest is `todos`, which takes an array of objects, and you sent a string"
            ),
            "{error}"
        );
}

#[test]
fn a_scalar_under_the_singular_of_an_array_of_scalars_key_is_a_one_element_array() {
    let (outcome, payload) = normalize(
        ResourceKind::Issue,
        ChangeMode::Patch,
        json!({"label": "bug"}),
    );
    let adjustments = outcome.unwrap();
    assert_eq!(payload, json!({"labels": ["bug"]}));
    assert_eq!(
            cairn_common::adjustment::render(&adjustments),
            "Adjusted: `changes[0].payload.label` `label`, one value \u{2192} `labels`, a one-element array (unique nearest payload key; a lone value for a list of such values is a list of one)."
        );
}

#[test]
fn a_scalar_under_a_declared_array_of_scalars_key_is_a_one_element_array() {
    let (outcome, payload) = normalize(
        ResourceKind::Issue,
        ChangeMode::Patch,
        json!({"labels": "bug"}),
    );
    assert_eq!(payload, json!({"labels": ["bug"]}));
    assert_eq!(
            cairn_common::adjustment::render(&outcome.unwrap()),
            "Adjusted: `changes[0].payload.labels` `labels`, one value \u{2192} `labels`, a one-element array (a lone value for a list of such values is a list of one)."
        );

    let (outcome, payload) = normalize(
        ResourceKind::ProjectQueue,
        ChangeMode::Patch,
        json!({"unpin": 8214}),
    );
    assert_eq!(outcome.unwrap().len(), 1);
    assert_eq!(payload, json!({"unpin": [8214]}));

    let (outcome, payload) = normalize(
        ResourceKind::Executors,
        ChangeMode::Create,
        json!({"host": "h", "sshUser": "u", "project_keys": "CAIRN"}),
    );
    assert_eq!(outcome.unwrap().len(), 1, "an alias is wrapped in place");
    assert_eq!(payload["project_keys"], json!(["CAIRN"]));
}

#[test]
fn values_with_no_single_list_reading_are_left_alone() {
    for (kind, mode, payload) in [
        (
            ResourceKind::Issue,
            ChangeMode::Patch,
            json!({"labels": ["bug"]}),
        ),
        (
            ResourceKind::Issue,
            ChangeMode::Patch,
            json!({"labels": null}),
        ),
        (
            ResourceKind::JobTodos,
            ChangeMode::Append,
            json!({"todos": "buy milk"}),
        ),
    ] {
        let (outcome, after) = normalize(kind, mode, payload.clone());
        assert_eq!(outcome.unwrap(), vec![], "{payload}");
        assert_eq!(after, payload);
    }
}

#[test]
fn a_scalar_of_the_wrong_item_type_is_refused_naming_the_key_and_both_types() {
    let (outcome, payload) =
        normalize(ResourceKind::Issue, ChangeMode::Patch, json!({"labels": 5}));
    let error = outcome.unwrap_err();
    assert!(
        error.contains("`labels` takes an array of strings, and you sent a number"),
        "{error}"
    );
    assert!(!error.contains("Unknown payload key"), "{error}");
    assert_eq!(payload, json!({"labels": 5}));
}

#[test]
fn an_argv_string_is_one_argument_only_without_spaces() {
    let (outcome, payload) = normalize(
        ResourceKind::Mcp,
        ChangeMode::Patch,
        json!({"args": "--stdio"}),
    );
    assert_eq!(outcome.unwrap().len(), 1);
    assert_eq!(payload, json!({"args": ["--stdio"]}));

    let (outcome, payload) = normalize(
        ResourceKind::Mcp,
        ChangeMode::Patch,
        json!({"args": "-y @playwright/mcp"}),
    );
    let error = outcome.unwrap_err();
    assert!(
            error.contains("`args` takes an array of strings, and you sent a string with spaces, which may be several arguments"),
            "{error}"
        );
    assert_eq!(payload, json!({"args": "-y @playwright/mcp"}));
}

#[test]
fn a_string_holding_a_json_array_is_not_wrapped() {
    let (outcome, payload) = normalize(
        ResourceKind::Issue,
        ChangeMode::Patch,
        json!({"labels": "[\"bug\"]"}),
    );
    let error = outcome.unwrap_err();
    assert!(
        error.contains(
            "`labels` takes an array of strings, and you sent a string holding a JSON array"
        ),
        "{error}"
    );
    assert_eq!(payload, json!({"labels": "[\"bug\"]"}));

    let (outcome, payload) = normalize(
        ResourceKind::Issue,
        ChangeMode::Patch,
        json!({"labels": "[wip]"}),
    );
    assert_eq!(
        outcome.unwrap().len(),
        1,
        "bracketed text that is not JSON is one label"
    );
    assert_eq!(payload, json!({"labels": ["[wip]"]}));
}

#[test]
fn a_refusal_after_a_mapping_carries_the_mapping() {
    let (outcome, _) = normalize(
        ResourceKind::Issue,
        ChangeMode::Patch,
        json!({"statuss": "closed", "zzqx": 1}),
    );
    let error = outcome.unwrap_err();
    assert!(error.contains("`zzqx` has no known meaning"), "{error}");
    assert!(
        error.contains("Adjusted: `changes[0].payload.statuss` `statuss` \u{2192} `status`"),
        "{error}"
    );
}

#[test]
fn a_lone_key_holding_a_fitting_list_is_the_one_key_the_action_accepts() {
    let todos = json!([{"content": "a", "status": "pending"}]);
    for mode in [ChangeMode::Replace, ChangeMode::Append] {
        let (outcome, payload) = normalize(ResourceKind::JobTodos, mode, json!({"items": todos}));
        assert_eq!(payload, json!({"todos": todos}));
        assert_eq!(
                cairn_common::adjustment::render(&outcome.unwrap()),
                "Adjusted: `changes[0].payload` `items` \u{2192} `todos` (the one key this action accepts)."
            );
    }
    let (outcome, payload) = normalize(
        ResourceKind::InferenceProfile,
        ChangeMode::Patch,
        json!({"on": {"pool": "halo"}}),
    );
    assert_eq!(outcome.unwrap().len(), 1);
    assert_eq!(payload, json!({"verify": {"pool": "halo"}}));
}

#[test]
fn a_lone_key_that_does_not_fit_the_one_key_is_refused() {
    for items in [
        json!("buy milk"),
        json!(["buy milk"]),
        json!({"content": "a"}),
        json!(null),
    ] {
        let (outcome, payload) = normalize(
            ResourceKind::JobTodos,
            ChangeMode::Replace,
            json!({"items": items}),
        );
        let error = outcome.unwrap_err();
        assert!(error.contains("`items` has no known meaning"), "{error}");
        assert_eq!(payload, json!({"items": items}));
    }
}

#[test]
fn create_on_todos_is_carried_out_as_replace() {
    let mut item = ChangeItem {
        target: String::new(),
        mode: ChangeMode::Create,
        payload: Some(json!({"todos": [{"content": "a", "status": "pending"}]})),
    };
    let adjustments = normalize_payload_keys(
        0,
        &mut item,
        &cairn_uri::parse_uri("cairn://p/cairn/1/1/builder/todos").unwrap(),
    )
    .unwrap();
    assert_eq!(item.mode, ChangeMode::Replace);
    assert_eq!(
            cairn_common::adjustment::render(&adjustments),
            "Adjusted: `changes[0].mode` `create` \u{2192} `replace` (a todo list is written whole; creating it is replacing it)."
        );
}

#[test]
fn a_key_of_the_one_object_that_takes_it_moves_into_that_object() {
    let after = json!([{"fact": "issue_resolution", "issue": "cairn://p/cairn/8648", "resolution": "merged"}]);
    let (outcome, payload) = normalize(
        ResourceKind::ProjectIssues,
        ChangeMode::Append,
        json!({"title": "t", "execution": {"review": false}, "after": after}),
    );
    assert_eq!(
        payload,
        json!({"title": "t", "execution": {"review": false, "after": after}})
    );
    assert_eq!(
            cairn_common::adjustment::render(&outcome.unwrap()),
            "Adjusted: `changes[0].payload.after` `after` \u{2192} `execution.after` (the one object this action takes it in)."
        );

    let (outcome, payload) = normalize(
        ResourceKind::ProjectIssues,
        ChangeMode::Append,
        json!({"title": "t", "execution": true, "after": after}),
    );
    assert_eq!(outcome.unwrap().len(), 1);
    assert_eq!(
        payload,
        json!({"title": "t", "execution": {"after": after}})
    );

    let sent = json!({"title": "t", "after": after});
    let (outcome, payload) = normalize(
        ResourceKind::ProjectIssues,
        ChangeMode::Append,
        sent.clone(),
    );
    let error = outcome.unwrap_err();
    assert!(
        error.contains("`after` belongs to `execution`, and this payload sends no `execution`"),
        "{error}"
    );
    assert!(
        error.contains("`execution:{agent:\"…\", after:[…]}`"),
        "{error}"
    );
    assert_eq!(payload, sent);

    let sent = json!({"title": "t", "execution": false, "after": after});
    let (outcome, payload) = normalize(
        ResourceKind::ProjectIssues,
        ChangeMode::Append,
        sent.clone(),
    );
    assert!(outcome
        .unwrap_err()
        .contains("it belongs in `execution.after`, inside the `execution` object"));
    assert_eq!(payload, sent);

    let (outcome, _) = normalize(
        ResourceKind::ProjectIssues,
        ChangeMode::Append,
        json!({"title": "t", "execution": {"after": after}, "after": after}),
    );
    assert!(outcome.unwrap_err().contains(
        "`after` is sent both at the top level and as `execution.after`; keep \
             `execution.after` and drop the top-level `after`"
    ));

    let (outcome, _) = normalize(
        ResourceKind::ProjectIssues,
        ChangeMode::Append,
        json!({"title": "t", "execution": {}, "after": "when 8648 merges"}),
    );
    assert!(outcome.unwrap_err().contains(
        "it belongs in `execution.after`, which takes an array of objects, and you sent a string"
    ));
}

#[test]
fn a_nested_key_whose_object_may_be_absent_creates_it() {
    let (outcome, payload) = normalize(
        ResourceKind::Requests,
        ChangeMode::Append,
        json!({"kind": "rebuild", "rationale": "r", "commits": ["3a1fc654"]}),
    );
    assert_eq!(
        payload,
        json!({"kind": "rebuild", "rationale": "r", "requirements": {"commits": ["3a1fc654"]}})
    );
    assert_eq!(
            cairn_common::adjustment::render(&outcome.unwrap()),
            "Adjusted: `changes[0].payload.commits` `commits` \u{2192} `requirements.commits` (the one object this action takes it in)."
        );
}

#[test]
fn a_same_type_spelling_correction_is_unchanged() {
    let (outcome, payload) = normalize(
        ResourceKind::Issue,
        ChangeMode::Patch,
        json!({"statuss": "closed"}),
    );
    assert_eq!(
        outcome.unwrap(),
        vec![Adjustment::new(
            "changes[0].payload.statuss",
            "`statuss`",
            "`status`",
            "unique nearest payload key",
        )]
    );
    assert_eq!(payload, json!({"status": "closed"}));
}
