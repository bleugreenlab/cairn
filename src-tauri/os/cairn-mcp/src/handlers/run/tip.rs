use super::types::RunItem;

const PYTHON_TIP: &str = "tip: inline code runs natively — pass {code, interpreter:\"python\"} instead of python3 -c; no shell quoting, and PEP 723 `# /// script` deps resolve through uv.";

const TS_TIP: &str = "tip: inline code runs natively — pass {code, interpreter:\"typescript\"} instead of bun -e; no shell quoting, and the worktree node_modules + Cairn-provided @cairn/sdk import with no setup.";

pub(super) fn interpreter_tip(commands: &[RunItem]) -> Option<&'static str> {
    for item in commands {
        if item.code.is_some() || item.target.is_some() {
            continue;
        }
        let Some(command) = item.command.as_deref() else {
            continue;
        };
        if let Some(tip) = tip_for_command(command) {
            return Some(tip);
        }
    }
    None
}

fn tip_for_command(command: &str) -> Option<&'static str> {
    let toks: Vec<&str> = command.split_whitespace().collect();
    for pair in toks.windows(2) {
        let prog = pair[0].rsplit('/').next().unwrap_or(pair[0]);
        let next = pair[1];
        match prog {
            "python" | "python3" => {
                if next == "-c" || next.starts_with("<<") {
                    return Some(PYTHON_TIP);
                }
            }
            "bun" | "node" if next == "-e" => {
                return Some(TS_TIP);
            }
            _ => {}
        }
    }
    None
}
