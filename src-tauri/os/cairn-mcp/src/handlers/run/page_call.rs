use cairn_common::executor_protocol::ExecutorSelector;
use cairn_core::internal::runs::batches::types::RunSpec;

// WHY: a page never runs python through uv, which would add its binary, cache and
// interpreters to what the page-call policy must admit.
pub(super) fn page_call_spec(spec: RunSpec) -> Result<RunSpec, String> {
    const REFUSAL: &str =
        "a page-call batch runs only shell commands and python, typescript, or javascript code";
    match spec {
        RunSpec::Shell { .. } => Ok(spec),
        RunSpec::Script {
            program,
            args,
            timeout,
            stdin,
            admission,
        } => {
            // WHY: the program goes on stdin as `python3 -`, because a judged program can exceed Linux's
            // `MAX_ARG_STRLEN` once encoded.
            let python_code = if program == "uv" && args == ["run", "-"] {
                stdin.clone()
            } else if program == "python3" && args.first().map(String::as_str) == Some("-c") {
                args.get(1).cloned()
            } else if program == "python3" && args == ["-"] {
                stdin.clone()
            } else {
                None
            };
            if let Some(code) = python_code {
                Ok(RunSpec::Script {
                    program: "python3".to_string(),
                    args: vec!["-".to_string()],
                    timeout,
                    stdin: Some(code),
                    admission,
                })
            } else if program == "bun" {
                Ok(RunSpec::Script {
                    program,
                    args,
                    timeout,
                    stdin,
                    admission,
                })
            } else {
                Err(REFUSAL.to_string())
            }
        }
        _ => Err(REFUSAL.to_string()),
    }
}

pub(super) fn page_call_selector(
    resolved: &[(String, Result<RunSpec, String>)],
) -> ExecutorSelector {
    let mut programs: Vec<String> = Vec::new();
    for (_, spec) in resolved {
        let program = match spec {
            Ok(RunSpec::Shell { .. }) => "sh",
            Ok(RunSpec::Script { program, .. }) => program.as_str(),
            _ => continue,
        };
        if !programs.iter().any(|known| known == program) {
            programs.push(program.to_string());
        }
    }
    ExecutorSelector {
        containment: Some(cairn_common::executor_protocol::WorkloadEnvelope::page_call()),
        page_call_programs: programs,
        ..ExecutorSelector::default()
    }
}
