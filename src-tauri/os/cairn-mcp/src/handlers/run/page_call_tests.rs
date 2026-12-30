use super::page_call::{page_call_selector, page_call_spec};
use cairn_core::internal::runs::batches::types::RunSpec;

fn script(program: &str, args: &[&str], stdin: Option<&str>) -> RunSpec {
    RunSpec::Script {
        admission: None,
        program: program.into(),
        args: args.iter().map(|arg| arg.to_string()).collect(),
        timeout: Some(20_000),
        stdin: stdin.map(str::to_string),
    }
}

#[test]
fn a_page_call_runs_python_on_stdin_without_uv_and_nothing_but_its_programs() {
    for input in [
        script("uv", &["run", "-"], Some("print(1)")),
        script("python3", &["-c", "print(1)"], None),
    ] {
        match page_call_spec(input).unwrap() {
            RunSpec::Script {
                admission: _,
                program,
                args,
                stdin,
                timeout,
            } => {
                assert_eq!(program, "python3");
                assert_eq!(args, ["-"]);
                assert_eq!(stdin.as_deref(), Some("print(1)"));
                assert_eq!(timeout, Some(20_000));
            }
            _ => panic!("a python item stays a script"),
        }
    }
    assert!(page_call_spec(script("bun", &["-e", "1"], None)).is_ok());
    for refused in [
        script("uv", &["run", "script.py"], None),
        script("matlab", &["-batch", "1"], None),
        script("node", &["-e", "1"], None),
    ] {
        assert!(page_call_spec(refused).is_err());
    }
}

#[test]
fn a_page_call_asks_for_both_page_call_edges_and_its_programs() {
    let resolved = vec![
        ("a".to_string(), Ok(script("python3", &["-c", "1"], None))),
        (
            "b".to_string(),
            Ok(RunSpec::Shell {
                admission: None,
                command: "echo hi".into(),
                timeout: None,
                args: Vec::new(),
            }),
        ),
        ("c".to_string(), Ok(script("python3", &["-c", "2"], None))),
        ("d".to_string(), Err("unresolved".to_string())),
    ];
    let selector = page_call_selector(&resolved);
    assert_eq!(selector.page_call_programs, ["python3", "sh"]);
    assert_eq!(selector.name, None);
    let envelope = selector
        .containment
        .expect("a page call names its containment");
    assert!(envelope.is_page_call());
    let edges: Vec<_> = envelope.edges.iter().map(|edge| edge.edge).collect();
    assert_eq!(
        edges,
        [
            cairn_common::executor_protocol::EdgeId::PageCallFilesystemRead,
            cairn_common::executor_protocol::EdgeId::PageCallEgress
        ]
    );
    assert!(envelope.edges.iter().all(|edge| edge.maximum_disposition
        == cairn_common::executor_protocol::MaximumDisposition::Refused));
    envelope
        .matches_policy_mode(cairn_common::executor_protocol::PolicyMode::of(
            cairn_common::executor_protocol::ProcessSandboxMode::PageCall,
        ))
        .expect("the envelope describes the mode it runs under");
    assert!(envelope
        .matches_policy_mode(cairn_common::executor_protocol::PolicyMode::Confined)
        .is_err());
    assert_eq!(envelope.validate(), Ok(()));
}
