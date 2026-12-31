use cairn_uri::samples::{every_resource_variant, execution_output_variants};
use cairn_uri::{CairnResource, ResourceKind, ThreadHome};
use cairn_uri_wasm::{
    build_uri, canonical, home, label_with, parse, parse_query_with, resolve, surface, with_query,
};
use serde_json::json;

const UNRESOLVED: &[&str] = &[
    "cairn://p/cairn/t/design-review/procedures",
    "cairn://p/cairn/t/design-review/task/probe/automations",
    "cairn://p/cairn/t/design-review/diff",
    "cairn://p/cairn/t/design-review/task/probe/tools",
    "cairn://p/cairn/t/design-review/child-x/task/probe/tools/probe",
    "cairn://p/cairn/42/2/builder/task/probe/tools/probe",
    "cairn://p/cairn/42/2/builder/task/probe/scratch",
    "cairn://p/cairn/t/design-review/task/probe/scratch",
    "cairn://p/cairn/t/design-review/child-x/task/probe/task/inner/scratch/log.txt",
    "cairn://p/cairn/42/2/builder/scratch/%2f",
    "cairn://p/cairn/t/design-review/child-x/scratch/%FF",
    "cairn://p/cairn/t",
    "cairn://p/cairn/t/Bad_Name",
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
    let builds: Vec<_> = [
        ("project", r#"["CAIRN"]"#),
        ("issue", r#"["CAIRN",42]"#),
        ("project-metric", r#"["CAIRN","running #1"]"#),
        ("project-roadmaps", r#"["CAIRN"]"#),
        ("project-linear-channel", r#"["CAIRN"]"#),
        ("project-roadmap", r#"["CAIRN","device-pairing"]"#),
        ("thread", r#"["CAIRN",{"name":"design-review","child":null}]"#),
        ("thread", r#"["CAIRN",{"name":"design-review","child":"child-x"}]"#),
        ("thread", r#"["CAIRN",{"name":"design-review","child":"chat"}]"#),
        ("thread", "not json"),
        ("task", r#"["cairn://p/CAIRN/t/design-review/child-x","probe"]"#),
        (
            "task",
            r#"["cairn://p/CAIRN/t/design-review/child-x","probe/task/check"]"#,
        ),
        ("family-chat", r#"["cairn://p/CAIRN/t/design-review/child-x/task/probe"]"#),
        ("chat-event", r#"["cairn://p/CAIRN/t/design-review/child-x/task/probe/chat",1,2]"#),
        ("family-terminal", r#"["cairn://p/CAIRN/42/1/builder","dev"]"#),
        ("terminal-output", r#"["cairn://p/CAIRN/terminal/dev"]"#),
        ("node", r#"["CAIRN",42,2,"builder/chat"]"#),
        (
            "family-artifact",
            r#"["cairn://p/CAIRN/42/2/builder","pages/pulse"]"#,
        ),
        ("executor", r#"["Mac Mini"]"#),
        ("library", r#"["action","CAIRN","create-pr"]"#),
    ]
    .into_iter()
    .map(|(operation, args)| {
        json!({ "operation": operation, "args": args, "uri": build_uri(operation, args) })
    })
    .collect();
    let query_builds: Vec<_> = [
        (
            "cairn://p/cairn/vcs/log",
            r#"[{"key":"to","value":"topic&limit=9"},{"key":"limit","value":"1"}]"#,
            r#"["to","limit"]"#,
        ),
        (
            "cairn://db?sql=SELECT '%25&limit=9'",
            r#"[{"key":"limit","value":"1"}]"#,
            r#"["sql","limit"]"#,
        ),
    ]
    .into_iter()
    .map(|(base, params, keys)| {
        json!({ "base": base, "params": params, "keys": keys, "uri": with_query(base, params, keys) })
    })
    .collect();
    let kinds: Vec<_> = ResourceKind::ALL.iter().map(|kind| kind.slug()).collect();
    let fixture = json!({
        "kinds": kinds,
        "named": NAMED,
        "samples": samples,
        "unresolved": UNRESOLVED,
        "queries": queries,
        "builds": builds,
        "queryBuilds": query_builds,
    });
    println!("{}", serde_json::to_string_pretty(&fixture).unwrap());
}
