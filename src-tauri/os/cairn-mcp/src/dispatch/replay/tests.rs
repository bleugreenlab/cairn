use super::*;
use serde_json::json;

const FROM: &str = "cairn:~/calls/5";

fn source(verb: Verb, payload: Value, items: &[ItemOutcome]) -> Source {
    Source {
        verb,
        payload,
        status: tool_calls::status_of(items),
        items: items.to_vec(),
        changed_state: false,
        batch: None,
        canonical: String::new(),
    }
}

fn replay(source: Source, call: Value) -> Result<(Value, Vec<String>), String> {
    let mut options = call.as_object().unwrap().clone();
    let patches = parse_patches(options.remove("patch"))?;
    let drop = options.remove("drop");
    let only = options.remove("only");
    let mut adjustments = Vec::new();
    let (payload, _) = rebuild(
        source,
        &mut options,
        &patches,
        drop.as_ref(),
        only.as_ref(),
        FROM,
        &mut adjustments,
    )?;
    Ok((
        payload,
        adjustments.iter().map(ToString::to_string).collect(),
    ))
}

fn batch() -> Source {
    source(
        Verb::Run,
        json!({
            "commands": [
                {"code": "rows = load()\nprint(rows[0])", "interpreter": "python", "timeout": 1000},
                {"command": "echo rows[0] done"}
            ],
            "sequential": true,
            "executor": {"name": "bbs", "requiredToolchains": ["rust"]},
            "branch": "main",
            "grants": ["rig"],
            "commit_msg": "recorded"
        }),
        &[ItemOutcome::Succeeded, ItemOutcome::Failed],
    )
}

fn journal(items: &[ItemOutcome]) -> Source {
    let row = |text: &str| json!({"target": "cairn:~/db/journal", "mode": "append", "payload": {"kind": "lesson", "body": text}});
    source(
        Verb::Write,
        json!({"changes": [row("first"), row("second"), row("third")], "commit_msg": "m"}),
        items,
    )
}

#[test]
fn a_run_edit_matches_one_item_or_is_refused_naming_every_place() {
    let (run, _) = replay(
        batch(),
        json!({"patch": [{"old_string": "load()", "new_string": "load(1)"}]}),
    )
    .unwrap();
    assert_eq!(run["commands"][0]["code"], "rows = load(1)\nprint(rows[0])");
    assert_eq!(run["commands"][1]["command"], "echo rows[0] done");

    let edit = json!({"old_string": "rows[0]", "new_string": "rows[1]"});
    let refused = replay(batch(), json!({"patch": [edit]})).unwrap_err();
    assert!(
        refused.starts_with("patch[0] did not apply")
            && refused.contains("`commands[0].code`, `commands[1].command`")
            && refused.contains("Nothing ran"),
        "{refused}"
    );
    let mut named = edit.clone();
    named["item"] = json!(1);
    let (run, _) = replay(batch(), json!({"patch": [named]})).unwrap();
    assert_eq!(run["commands"][1]["command"], "echo rows[1] done");
    let mut every = edit;
    every["replace_all"] = json!(true);
    let (run, _) = replay(batch(), json!({"patch": [every]})).unwrap();
    assert!(!run.to_string().contains("rows[0]"), "{run}");

    let refused = replay(
        batch(),
        json!({"patch": [
            {"old_string": "load()", "new_string": "load(1)"},
            {"old_string": "absent text", "new_string": "x"}
        ]}),
    )
    .unwrap_err();
    assert!(refused.starts_with("patch[1] did not apply"), "{refused}");
    let refused = replay(
        batch(),
        json!({"patch": [{"old_string": "a", "new_string": "b", "item": 9}]}),
    )
    .unwrap_err();
    assert!(refused.contains("names no item"), "{refused}");
}

#[test]
fn a_repeated_wildcard_head_is_refused_naming_its_place() {
    let refused = replay(
        batch(),
        json!({"patch": [{"old_string": "rows~~*~~)", "new_string": "x"}]}),
    )
    .unwrap_err();
    assert!(
        refused.contains("in `commands[0].code`")
            && refused.contains("Head anchor matched 2 times"),
        "{refused}"
    );
}

#[test]
fn span_edits_chain_in_order_and_reach_a_javascript_body() {
    let (run, _) = replay(
        batch(),
        json!({"patch": [
            {"old_string": "rows = ~~*~~)\n", "new_string": "rows = fetch()\n"},
            {"old_string": "fetch()", "new_string": "fetch(2)", "item": 0}
        ]}),
    )
    .unwrap();
    assert_eq!(
        run["commands"][0]["code"],
        "rows = fetch(2)\nprint(rows[0])"
    );

    let cell = || {
        source(
            Verb::Read,
            json!({"js": "return cairn.db('SELECT creatd FROM jobs')"}),
            &[],
        )
    };
    let (read, _) = replay(
        cell(),
        json!({"patch": [{"old_string": "creatd", "new_string": "created_at"}]}),
    )
    .unwrap();
    assert_eq!(
        read,
        json!({"js": "return cairn.db('SELECT created_at FROM jobs')"})
    );
    assert!(replay(cell(), json!({"only": [0]}))
        .unwrap_err()
        .contains("no items"));
}

#[test]
fn inherited_bucket_references_resolve_against_the_source_home() {
    let mut payload = json!({"buckets": [
        {"uri": "cairn:~/buckets/fixtures/audio"},
        {"uri": "cairn:@/data/buckets/fixtures/images"}
    ]});
    resolve_inherited_buckets(&mut payload, Some("cairn://p/demo/t/original")).unwrap();
    assert_eq!(
        payload["buckets"],
        json!([
            {"uri": "cairn://p/demo/t/original/buckets/fixtures/audio"},
            {"uri": "cairn://p/demo/data/buckets/fixtures/images"}
        ])
    );
}

#[test]
fn run_replay_inherits_replaces_and_clears_bucket_requests() {
    let original = || {
        source(
            Verb::Run,
            json!({
                "commands": [{"command": "true"}],
                "buckets": [{"uri": "cairn://p/demo/t/data/buckets/fixtures/images"}]
            }),
            &[ItemOutcome::Succeeded],
        )
    };
    let (inherited, _) = replay(original(), json!({})).unwrap();
    assert_eq!(
        inherited["buckets"],
        json!([{"uri": "cairn://p/demo/t/data/buckets/fixtures/images"}])
    );
    let replacement = json!([{"uri": "cairn:~/buckets/fixtures/audio", "as": "audio"}]);
    let (overridden, _) = replay(original(), json!({"buckets": replacement})).unwrap();
    assert_eq!(overridden["buckets"], replacement);
    let (cleared, _) = replay(original(), json!({"buckets": []})).unwrap();
    assert_eq!(cleared["buckets"], json!([]));
}

#[test]
fn run_options_are_inherited_except_the_commit_and_a_shell_batchs_machine() {
    let (run, adjusted) = replay(batch(), json!({})).unwrap();
    assert_eq!(run["sequential"], true);
    assert_eq!(run["branch"], "main");
    assert_eq!(run["grants"], json!(["rig"]));
    assert_eq!(run.get("commit_msg"), None);
    assert_eq!(run["executor"], json!({"requiredToolchains": ["rust"]}));
    assert!(
        adjusted.len() == 1 && adjusted[0].contains("placed across the fleet"),
        "{adjusted:?}"
    );

    let (run, adjusted) = replay(
        batch(),
        json!({"executor": {"name": "bbs"}, "grants": [], "timeout": 9000, "commit_msg": "fix"}),
    )
    .unwrap();
    assert_eq!(run["executor"], json!({"name": "bbs"}));
    assert_eq!(run["grants"], json!([]));
    assert_eq!(run["commit_msg"], "fix");
    assert_eq!(
        run.get("branch"),
        None,
        "a committing re-run drops an inherited branch"
    );
    assert!(run["commands"]
        .as_array()
        .unwrap()
        .iter()
        .all(|item| item["timeout"] == 9000));
    assert!(
        adjusted.len() == 1 && adjusted[0].contains("`branch`"),
        "{adjusted:?}"
    );

    let desktop = source(
        Verb::Run,
        json!({"commands": [{"target": "cairn://mcp/axon/look"}], "executor": {"name": "bbs"}}),
        &[ItemOutcome::Succeeded],
    );
    let (run, adjusted) = replay(desktop, json!({})).unwrap();
    assert_eq!(run["executor"], json!({"name": "bbs"}));
    assert!(adjusted.is_empty(), "{adjusted:?}");
}

#[test]
fn an_edit_matches_only_what_will_be_sent() {
    let named = || {
        source(
            Verb::Run,
            json!({
                "commands": [{"command": "echo rows", "timeout": 5}],
                "commit_msg": "count rows",
                "branch": "rows",
                "executor": {"name": "bbs"}
            }),
            &[ItemOutcome::Failed],
        )
    };
    let edit = |old: &str| json!([{"old_string": old, "new_string": "cols"}]);
    let (run, _) = replay(
        named(),
        json!({"patch": edit("rows"), "branch": "main", "timeout": 9}),
    )
    .unwrap();
    assert_eq!(
        run,
        json!({"commands": [{"command": "echo cols", "timeout": 9}], "branch": "main"})
    );
    for dropped in ["count", "bbs"] {
        let refused = replay(named(), json!({"patch": edit(dropped)})).unwrap_err();
        assert!(refused.contains("did not apply"), "{dropped}: {refused}");
    }
}

#[test]
fn a_wrong_key_is_renamed_and_a_key_beats_no_text_silently() {
    use ItemOutcome::*;
    let (write, _) = replay(
        journal(&[Applied, Failed, Applied]),
        json!({"only": "failed", "patch": [{"old_string": "body", "new_string": "note"}]}),
    )
    .unwrap();
    assert_eq!(
        write,
        json!({
            "changes": [{"target": "cairn:~/db/journal", "mode": "append",
                         "payload": {"kind": "lesson", "note": "second"}}],
            "commit_msg": "m"
        })
    );
    let refused = replay(
        journal(&[Failed, Failed, Failed]),
        json!({"patch": [{"old_string": "body", "new_string": "note"}]}),
    )
    .unwrap_err();
    assert!(
        refused.contains("3 places") && refused.contains("the key `changes[0].payload.body`"),
        "{refused}"
    );

    let mentions = source(
        Verb::Write,
        json!({"changes": [{"target": "t", "mode": "append", "payload": {"body": "the body"}}]}),
        &[Failed],
    );
    let (write, _) = replay(
        mentions,
        json!({"patch": [{"old_string": "\"body\":", "new_string": "\"note\":"}]}),
    )
    .unwrap();
    assert_eq!(
        write["changes"][0]["payload"],
        json!({"note": "the body"}),
        "the quoted form names the key alone"
    );
    let refused = replay(
        journal(&[Failed, Failed, Failed]),
        json!({"patch": [{"old_string": "body", "new_string": "kind", "item": 0}]}),
    )
    .unwrap_err();
    assert!(refused.contains("collide"), "{refused}");
}

#[test]
fn a_write_is_never_repeated_without_being_told() {
    use ItemOutcome::*;
    let sent = |items: &[ItemOutcome], call: Value| {
        replay(journal(items), call).map(|(write, notes)| {
            let texts: Vec<_> = write["changes"]
                .as_array()
                .unwrap()
                .iter()
                .map(|item| item["payload"]["body"].as_str().unwrap().to_string())
                .collect();
            (texts.join(" "), notes)
        })
    };
    let mixed = [Applied, Failed, Unconfirmed];
    let refused = sent(&mixed, json!({})).unwrap_err();
    assert!(
        refused.contains("already applied item 0") && refused.contains("only:\"failed\""),
        "{refused}"
    );
    let refused = sent(&mixed, json!({"drop": [0]})).unwrap_err();
    assert!(refused.contains("cannot tell whether item 2"), "{refused}");
    let (texts, notes) = sent(&mixed, json!({"only": "failed"})).unwrap();
    assert_eq!(texts, "second");
    assert!(
        notes.len() == 1 && notes[0].contains("without item 2"),
        "{notes:?}"
    );
    for (call, texts) in [
        (json!({"only": "all"}), "first second third"),
        (json!({"only": [0, 2]}), "first third"),
        (json!({"drop": [0, 2]}), "second"),
    ] {
        assert_eq!(sent(&mixed, call).unwrap().0, texts);
    }
    assert_eq!(
        sent(&[Failed, NotStarted, NotStarted], json!({}))
            .unwrap()
            .0,
        "first second third",
        "nothing applied, so nothing can repeat"
    );
    for (call, said) in [
        (json!({"only": "failed", "drop": [0]}), "never both"),
        (json!({"only": [7]}), "names item 7"),
        (json!({"only": "some"}), "not \"some\""),
        (json!({"drop": [0, 1, 2]}), "no item"),
        (json!({"branch": "main"}), "`branch` is not an option"),
    ] {
        let refused = sent(&mixed, call).unwrap_err();
        assert!(refused.contains(said), "{said}: {refused}");
    }
    let refused = sent(&[Applied; 3], json!({"only": "failed"})).unwrap_err();
    assert!(refused.contains("no failed item"), "{refused}");

    let mut open = journal(&[]);
    open.status = CallStatus::Open;
    assert!(replay(open, json!({})).unwrap_err().contains("cannot tell"));
    let mut refused = journal(&[]);
    refused.status = CallStatus::Refused;
    assert!(replay(refused, json!({})).is_ok());
}

#[test]
fn javascript_that_may_have_changed_something_is_not_run_again_unasked() {
    let cell = |status, changed_state| {
        let mut cell = source(Verb::Run, json!({"js": "await cairn.write([]);"}), &[]);
        cell.status = status;
        cell.changed_state = changed_state;
        cell
    };
    assert!(replay(cell(CallStatus::Failed, false), json!({})).is_ok());
    for (status, changed) in [
        (CallStatus::Failed, true),
        (CallStatus::Succeeded, true),
        (CallStatus::Interrupted, false),
    ] {
        let refused = replay(cell(status, changed), json!({})).unwrap_err();
        assert!(refused.contains("only:\"all\""), "{refused}");
        assert!(replay(cell(status, changed), json!({"only": "all"})).is_ok());
    }
}

#[test]
fn a_patch_cannot_forge_a_tool_snapshot() {
    let run = source(
        Verb::Run,
        json!({"commands": [{"command": "true", "payload": {"uri": "cairn://p/x/t/tools/y"}}]}),
        &[ItemOutcome::Failed],
    );
    let mut options = Map::new();
    let patches = parse_patches(Some(
        json!([{"old_string": "payload", "new_string": "scoped_tool"}]),
    ))
    .unwrap();
    let (payload, snapshots) = rebuild(
        run,
        &mut options,
        &patches,
        None,
        None,
        FROM,
        &mut Vec::new(),
    )
    .unwrap();
    assert!(snapshots.iter().all(Option::is_none));
    assert!(
        cairn_common::run_grammar::normalize_run_input(&payload).is_err(),
        "the forged key is refused as any unknown key is"
    );
}
