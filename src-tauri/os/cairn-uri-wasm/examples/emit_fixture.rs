use cairn_uri::samples::{every_resource_variant, execution_output_variants};
use cairn_uri::{CairnResource, ThreadHome};
use cairn_uri_wasm::{
    canonical, home, label_with, parse, parse_query_with, resolve, surface, thread_uri_with,
};
use serde_json::json;

const UNRESOLVED: &[&str] = &[
    "cairn://p/cairn/design-review/procedures",
    "cairn://p/cairn/design-review/task/probe/automations",
    "cairn://p/cairn/design-review/diff",
    "cairn://p/cairn/design-review/task/probe/tools",
    "cairn://p/cairn/design-review/child-x/task/probe/tools/probe",
    "cairn://p/cairn/42/2/builder/task/probe/tools/probe",
    "cairn://p/cairn/42/2/builder/task/probe/scratch",
    "cairn://p/cairn/design-review/task/probe/scratch",
    "cairn://p/cairn/design-review/child-x/task/probe/task/inner/scratch/log.txt",
    "cairn://p/cairn/42/2/builder/scratch/%2f",
    "cairn://p/cairn/design-review/child-x/scratch/%FF",
    "cairn://p/cairn/t/design-review",
    "cairn://packs/core/addons",
    "cairn://nope",
    "https://example.com",
    "",
];

const NAMED: &str = r#"{"nodeLabel":"Builder","taskLabel":"Review"}"#;

fn main() {
    let samples: Vec<_> = every_resource_variant()
        .into_iter()
        .chain(execution_output_variants())
        .map(|sample| sample.resource)
        .chain([
            CairnResource::ThreadScratch {
                project: "cairn".into(),
                home: ThreadHome::nested("design-review", "child-x"),
                path: vec!["logs".into(), "%2e%2e".into(), "run #1.txt".into()],
            },
            CairnResource::ThreadTools {
                project: "cairn".into(),
                home: ThreadHome::nested("design-review", "child-x"),
            },
            CairnResource::ThreadTool {
                project: "cairn".into(),
                home: ThreadHome::nested("design-review", "child-x"),
                tool: "probe".into(),
            },
        ])
        .map(|resource| {
            let uri = resource.to_uri();
            assert_eq!(
                resolve(&uri).as_ref(),
                Some(&resource),
                "{uri} must resolve natively before the wasm build is held to it"
            );
            json!({
                "uri": uri,
                "kind": resource.kind().slug(),
                "parse": parse(&uri).expect("resolved above"),
                "label": label_with(&uri, None).unwrap().expect("resolved above"),
                "namedLabel": label_with(&uri, Some(NAMED)).unwrap().expect("resolved above"),
                "surface": surface(&uri).expect("resolved above"),
                "canonical": canonical(&uri).expect("resolved above"),
                "home": home(&uri),
            })
        })
        .collect();
    for uri in UNRESOLVED {
        assert!(resolve(uri).is_none(), "{uri}");
    }
    let queries: Vec<_> = [
        ("", "[]"),
        ("grep=a&custom=b&custom=c", r#"["custom"]"#),
        ("grep=a&custom=b", "[]"),
        ("grep=\\d+&-i&limit=5", r#"["-i","limit"]"#),
        ("grep=a%26limit=5", r#"["limit"]"#),
        ("sql=SELECT '%25'&limit=5", r#"["limit"]"#),
        ("q=100% uptime", "[]"),
        ("grep=bad%", "[]"),
        ("grep=%FF", "[]"),
        ("", "{}"),
    ]
    .into_iter()
    .map(|(query, keys)| {
        json!({
            "query": query,
            "keys": keys,
            "result": parse_query_with(query, keys),
        })
    })
    .collect();
    let thread_uris: Vec<_> = [
        r#"{"name":"design-review","child":null}"#,
        r#"{"name":"design-review","child":"child-x"}"#,
        r#"{"name":"design-review","child":"chat"}"#,
        "not json",
    ]
    .into_iter()
    .map(|home| {
        json!({
            "project": "CAIRN",
            "home": home,
            "result": thread_uri_with("CAIRN", home),
        })
    })
    .collect();
    let fixture = json!({
        "named": NAMED,
        "samples": samples,
        "unresolved": UNRESOLVED,
        "queries": queries,
        "threadUris": thread_uris,
    });
    println!("{}", serde_json::to_string_pretty(&fixture).unwrap());
}
