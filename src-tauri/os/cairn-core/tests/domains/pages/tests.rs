use cairn_core::pages::data::{compose, page_badge, validate, MAX_PAGE_BYTES};
use cairn_core::pages::log::{list, record_retaining, truncate_detail, PageCall, DETAIL_MAX_BYTES};
use cairn_core::pages::read::{envelope_or_error, gate_targets};
pub use cairn_core::pages::testing::*;
use cairn_core::pages::*;
use serde_json::{json, Value};
#[test]
fn the_entry_must_be_a_js_module_among_the_files() {
    let html = json!({"title": "t", "entry": "index.html", "files": {"index.html": ""}});
    validate(&html).unwrap_err();

    let mjs = json!({"title": "t", "entry": "main.mjs", "files": {"main.mjs": ""}});
    validate(&mjs).unwrap();
}
#[test]
fn refusals_say_a_page_call_cannot_fetch_an_outside_source() {
    let network = json!({"title": "t", "entry": "index.js", "files": {"index.js": ""},
                         "manifest": {"network": {"hosts": ["api.github.com"]}}});
    let retired = validate(&network).unwrap_err();
    for text in [
        retired.as_str(),
        cairn_core::pages::read::ROWS_ONLY,
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/pages/page_imports.js"
        )),
    ] {
        assert!(
            text.contains("on the service's schedule, or when an agent calls it"),
            "{text}"
        );
        assert!(
            text.contains("it reads and writes only the page's owning thread's database"),
            "{text}"
        );
        assert!(!text.contains("on demand"), "{text}");
    }
}
#[test]
fn file_paths_follow_the_segment_grammar_and_never_climb() {
    for bad in [
        "../x.js",
        "a/../b.js",
        "./a.js",
        "a//b.js",
        "/a.js",
        "a b.js",
        "a/b?.js",
    ] {
        let data = json!({"title": "t", "entry": "index.js", "files": {"index.js": "", bad: ""}});
        validate(&data).unwrap_err();
    }
    let nested = json!({"title": "t", "entry": "index.js", "files": {"index.js": "", "lib/chart.v2_x-y.js": ""}});
    validate(&nested).unwrap();
}
#[test]
fn files_are_capped_at_one_mebibyte_in_total() {
    let half = "x".repeat(MAX_PAGE_BYTES / 2);
    let at_cap =
        json!({"title": "t", "entry": "index.js", "files": {"index.js": half, "b.js": half}});
    validate(&at_cap).unwrap();
    let over = json!({"title": "t", "entry": "index.js", "files": {"index.js": half, "b.js": format!("{half}x")}});
    validate(&over).unwrap_err();
}
#[test]
fn the_schema_shape_is_enforced() {
    let no_title = json!({"entry": "index.js", "files": {"index.js": ""}});
    validate(&no_title).unwrap_err();
    let stray = json!({"title": "t", "entry": "index.js", "files": {"index.js": ""}, "html": "x"});
    assert!(validate(&stray).is_err());
    let non_text = json!({"title": "t", "entry": "index.js", "files": {"index.js": 3}});
    assert!(validate(&non_text).is_err());
}
#[test]
fn manifest_writes_name_only_the_owning_threads_tables() {
    let page = |writes: Value| {
        json!({"title": "t", "entry": "index.js", "files": {"index.js": ""},
               "manifest": {"writes": writes}})
    };
    validate(&page(json!(["cairn:~/db/attempts", "cairn:~/db/notes"]))).unwrap();
    validate(&page(json!([]))).unwrap();
    for bad in [
        "cairn://p/cairn/t/db/attempts",
        "cairn:~/db/attempts/1",
        "cairn:~/db/attempts?where=a=1",
        "cairn:~/db/*",
        "cairn:~/db/schema",
        "cairn:~/db/",
    ] {
        validate(&page(json!([bad]))).unwrap_err();
    }
    validate(&page(json!(["cairn:~/db/a", "cairn:~/db/a"]))).unwrap_err();
    let many: Vec<String> = (0..33).map(|i| format!("cairn:~/db/t{i}")).collect();
    validate(&page(json!(many))).unwrap_err();
    assert!(validate(&page(json!("cairn:~/db/a"))).is_err());
}
#[test]
fn page_names_are_short_lowercase_segments() {
    for good in ["release-board", "9"] {
        validate_page_name(good).unwrap();
    }
    for bad in ["", "-a", "Board", "a_b", "a.b", &"a".repeat(64)] {
        assert!(validate_page_name(bad).is_err(), "{bad}");
    }
}
#[test]
fn patch_merges_files_per_path_null_deletes_and_other_keys_replace() {
    let base = json!({"title": "Old", "description": "d", "entry": "index.js",
                      "files": {"index.js": "a", "chart.js": "b", "old.js": "c"}});
    let patched = compose(
        Some(&base),
        &json!({"title": "New", "description": null,
                "files": {"chart.js": "b2", "old.js": null, "new.js": "d"}}),
        true,
        "index.js",
    )
    .unwrap();
    assert_eq!(patched["title"], "New");
    assert!(patched.get("description").is_none());
    assert_eq!(
        patched["files"],
        json!({"index.js": "a", "chart.js": "b2", "new.js": "d"})
    );
    assert_eq!(patched["entry"], "index.js");

    compose(None, &json!({"files": {}}), true, "index.js").unwrap_err();
}
#[test]
fn row_targets_expand_against_the_owner_and_carry_the_row_cap_and_json() {
    let targets: Vec<String> = gate_targets(
        &thread_page(),
        &[
            "cairn:~/db/attempts?where=problem=two-sum&order=-created_at".into(),
            "cairn:~/db/attempts/7".into(),
            "cairn://db/issues?limit=5000".into(),
            "cairn://p/prj/devops/db/notes?limit=12&format=json".into(),
            "cairn:~/db?sql=SELECT * FROM attempts WHERE code LIKE '%x%'".into(),
        ],
    )
    .unwrap()
    .into_iter()
    .map(|target| target.uri)
    .collect();
    assert_eq!(
        targets,
        vec![
            "cairn://p/prj/roadmap/db/attempts?where=problem%3Dtwo-sum&order=-created_at&format=json",
            "cairn://p/prj/roadmap/db/attempts/7?format=json",
            "cairn://db/issues?limit=5000&format=json",
            "cairn://p/prj/devops/db/notes?limit=12&format=json",
            "cairn://p/prj/roadmap/db?format=json&sql=SELECT * FROM attempts WHERE code LIKE '%x%'",
        ]
    );
    let draft = PageAddress::parse("cairn://p/prj/7/1/builder/pages/draft").unwrap();
    gate_targets(&draft, &["cairn:~/db/attempts".into()]).unwrap_err();
}
#[test]
fn the_gate_admits_only_rows_and_names_the_service_pattern() {
    for refused in [
        "file:src/lib.rs",
        "https://api.github.com/x",
        "cairn://posts",
        "cairn:~/pages",
    ] {
        let error = gate_targets(&thread_page(), &[refused.to_string()]).unwrap_err();
        assert_eq!(error.len(), 1, "{refused}");
    }
    for catalog in ["cairn:~/db", "cairn:~/db/schema", "cairn://db"] {
        gate_targets(&thread_page(), &[catalog.to_string()]).unwrap_err();
    }
    gate_targets(&thread_page(), &["cairn://db/page_calls".into()]).unwrap_err();
    gate_targets(&thread_page(), &["cairn://p/other/roadmap/db/x".into()]).unwrap_err();
    assert!(gate_targets(
        &thread_page(),
        &["cairn:~/db/attempts".into(), "cairn:~/pages".into()]
    )
    .is_err());
}
#[test]
fn a_read_that_would_suspend_on_a_fence_becomes_an_error() {
    envelope_or_error(
        "Read suspended pending logical namespace approval; resume will continue once it is answered.",
    )
    .unwrap_err();
}
#[tokio::test]
async fn the_log_keeps_the_newest_rows_per_page_and_truncates_detail() {
    let (orch, _) = seeded().await;
    let actor = json!({"kind": "anonymous"});
    for n in 0..5 {
        for uri in [
            "cairn://p/prj/roadmap/pages/a",
            "cairn://p/prj/roadmap/pages/b",
        ] {
            let detail = format!("call {n}");
            record_retaining(
                &orch.db.local,
                &PageCall {
                    project_id: "p",
                    page_artifact_id: "art",
                    page_uri: uri,
                    page_version: 1,
                    actor: &actor,
                    verb: PageCallVerb::Read,
                    targets: &[],
                    outcome: PageCallOutcome::Ok,
                    detail: &detail,
                },
                3,
            )
            .await
            .unwrap();
        }
    }
    for uri in [
        "cairn://p/prj/roadmap/pages/a",
        "cairn://p/prj/roadmap/pages/b",
    ] {
        let rows = list(&orch.db.local, uri, Some(50), None, None)
            .await
            .unwrap();
        let details: Vec<&str> = rows.iter().map(|row| row.detail.as_str()).collect();
        assert_eq!(details, vec!["call 4", "call 3", "call 2"], "{uri}");
    }

    let long = "é".repeat(DETAIL_MAX_BYTES);
    let cut = truncate_detail(&long);
    assert!(cut.len() <= DETAIL_MAX_BYTES && cut.ends_with("[truncated]"));
    assert_eq!(truncate_detail("short"), "short");
}
#[test]
fn manifest_services_are_ids_or_thread_service_uris_declared_once() {
    let with = |services: Value| json!({"title": "Board", "files": index_js(), "manifest": {"services": services}});
    assert!(validate(&with(json!(["echo", "judge-2"]))).is_ok());
    for bad in [json!(["Echo"]), json!(["../x"]), json!(["echo", "echo"])] {
        assert!(validate(&with(bad.clone())).is_err(), "{bad}");
    }
    let many: Vec<String> = (0..17).map(|n| format!("s{n}")).collect();
    assert!(validate(&with(json!(many))).is_err());

    assert!(validate(&with(json!([
        "echo",
        "cairn://p/prj/roadmap/services/tutor"
    ])))
    .is_ok());
    for bad in [
        json!(["cairn://p/prj/roadmap/pages/tutor"]),
        json!(["cairn://p/prj/services/echo"]),
        json!(["cairn://p/prj/roadmap/services/Tutor"]),
        json!([
            "cairn://p/prj/roadmap/services/tutor",
            "cairn://p/PRJ/roadmap/services/tutor"
        ]),
    ] {
        assert!(validate(&with(bad.clone())).is_err(), "{bad}");
    }
}
fn badged(badge: Value) -> Value {
    json!({"title": "Asks", "entry": "index.js", "files": {"index.js": ""}, "badge": badge})
}
#[test]
fn a_badge_counts_one_own_thread_table_under_the_sdk_row_filter() {
    for good in [
        json!({"table": "cairn:~/db/asks"}),
        json!({"table": "cairn:~/db/asks", "where": {}, "tone": "attention"}),
        json!({"table": "cairn:~/db/asks", "where": {"status": "open", "owner": null, "n": 2, "done": false, "closed_at": {"not": null}}, "tone": "neutral"}),
    ] {
        validate(&badged(good.clone())).unwrap_or_else(|why| panic!("{good}: {why}"));
    }
    for (bad, names) in [
        (
            json!({"table": "cairn://p/prj/roadmap/db/asks"}),
            "cairn:~/db/<table>",
        ),
        (json!({"table": "cairn://db/issues"}), "cairn:~/db/<table>"),
        (json!({"table": "cairn:~/db/asks/1"}), "not one row"),
        (json!({"table": "cairn:~/db/asks?where=a=1"}), "query"),
        (json!({"table": "cairn:~/db"}), "cairn:~/db/<table>"),
        (json!({"table": "cairn:~/db/schema"}), "schema listing"),
        (json!({"table": "cairn:~/db/*"}), "wildcard"),
        (json!({"table": "cairn:~/db/a%2Fb"}), "URI segment"),
        (json!({"table": "cairn:~/db/asks#x"}), "query"),
        (json!({"where": {"status": "open"}}), "names no table"),
        (
            json!({"table": "cairn:~/db/asks", "sql": "SELECT 1"}),
            "`sql` is not a badge key",
        ),
        (
            json!({"table": "cairn:~/db/asks", "tone": "red"}),
            "neither neutral nor attention",
        ),
        (
            json!({"table": "cairn:~/db/asks", "where": "status=open"}),
            "not an object",
        ),
        (
            json!({"table": "cairn:~/db/asks", "where": {"status": "null"}}),
            "reads as SQL NULL",
        ),
        (
            json!({"table": "cairn:~/db/asks", "where": {"status": ["a"]}}),
            "{not: value}",
        ),
        (
            json!({"table": "cairn:~/db/asks", "where": {"status": {"not": "a", "x": 1}}}),
            "{not: value}",
        ),
        (
            json!({"table": "cairn:~/db/asks", "where": {"status": {"not": {"not": 1}}}}),
            "{not: value}",
        ),
        (
            json!({"table": "cairn:~/db/asks", "where": {"a=b": 1}}),
            "cannot be named",
        ),
        (json!("cairn:~/db/asks"), "not an object"),
    ] {
        let why = validate(&badged(bad.clone())).unwrap_err();
        assert!(why.contains(names), "{bad}: {why}");
        assert!(
            why.contains("cairn:~/db/<table>"),
            "every refusal names the accepted shape: {why}"
        );
    }
}
#[test]
fn badge_terms_match_the_sdks_where_terms() {
    for (filter, terms) in [
        (json!({"status": "open"}), vec!["status=open"]),
        (json!({"done": true}), vec!["done=1"]),
        (json!({"done": false}), vec!["done=0"]),
        (json!({"n": 2}), vec!["n=2"]),
        (json!({"n": 2.0}), vec!["n=2"]),
        (json!({"n": -2.5}), vec!["n=-2.5"]),
        (json!({"owner": null}), vec!["owner=null"]),
        (json!({"owner": {"not": null}}), vec!["owner!=null"]),
        (json!({"status": {"not": "closed"}}), vec!["status!=closed"]),
        (json!({"note": "a b&c=d?%/#"}), vec!["note=a b&c=d?%/#"]),
        (json!({"note": "Null"}), vec!["note=Null"]),
        (json!({"a": 1, "b": "x"}), vec!["a=1", "b=x"]),
    ] {
        let badge = page_badge(&badged(
            json!({"table": "cairn:~/db/asks", "where": filter}),
        ))
        .unwrap()
        .unwrap();
        assert_eq!(badge.table, "asks");
        let mut got = badge.terms.clone();
        got.sort();
        assert_eq!(got, terms, "{filter}");
    }
}
#[test]
fn a_patch_keeps_an_omitted_badge_and_null_clears_it() {
    let badge = json!({"table": "cairn:~/db/asks"});
    let created = compose(None, &badged(badge.clone()), false, "index.js").unwrap();
    let retitled = compose(Some(&created), &json!({"title": "New"}), true, "index.js").unwrap();
    assert_eq!(retitled["badge"], badge);
    let cleared = compose(Some(&retitled), &json!({"badge": null}), true, "index.js").unwrap();
    assert!(cleared.get("badge").is_none());
    validate(&cleared).unwrap();
    let created_without = compose(None, &badged(Value::Null), false, "index.js").unwrap();
    assert!(created_without.get("badge").is_none());
    validate(&created_without).unwrap();
}
