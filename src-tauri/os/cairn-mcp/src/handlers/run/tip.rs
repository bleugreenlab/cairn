//! Advisory tip: nudge shell-wrapped interpreter one-liners toward inline
//! `{code, interpreter}`. Detection is a cheap token scan, never a shell parser —
//! it is fine to miss exotic forms, and it fails open (a miss just omits the
//! tip). The tip is purely advisory: it never alters an item's success/failure or
//! the batch's exit semantics; it rides on the composed output like the cd /
//! write-check advisories.

use super::types::RunItem;

/// One-line nudge for a wrapped python one-liner. Kept to a single line so it
/// stays a low-noise footnote on the item's output.
const PYTHON_TIP: &str = "tip: inline code runs natively — pass {code, interpreter:\"python\"} instead of python3 -c; no shell quoting, and PEP 723 `# /// script` deps resolve through uv.";

/// One-line nudge for a wrapped bun/node one-liner.
const TS_TIP: &str = "tip: inline code runs natively — pass {code, interpreter:\"typescript\"} instead of bun -e; no shell quoting, and the worktree node_modules + Cairn-provided @cairn/sdk import with no setup.";

/// The one-line tip for the first shell `command` item in the batch that looks
/// like a wrapped interpreter one-liner, or `None`. `code` and `target` items
/// never match — they are already the recommended form — so the tip only ever
/// fires against a raw shell command. At most one tip per batch (first match
/// wins).
pub(super) fn interpreter_tip(commands: &[RunItem]) -> Option<&'static str> {
    for item in commands {
        // Only shell `command` items. Inline code and skill/MCP targets are
        // already the ideal shape, so they are skipped outright.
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

/// Match a single command string against the wrap-an-interpreter shapes:
/// `python[3] -c` / `bun -e` / `node -e`, or a `python[3] <<EOF` heredoc. Tokens
/// are split on whitespace and compared by basename exactly, so an interpreter
/// name that only appears inside a quoted argument — `echo "python3 -c ..."`
/// splits to `"python3` / `-c ...`, neither an exact `python3` — does not
/// false-positive. Running an actual script file (`python3 script.py`) has no
/// `-c`/`-e`/heredoc token, so it is correctly left alone.
fn tip_for_command(command: &str) -> Option<&'static str> {
    let toks: Vec<&str> = command.split_whitespace().collect();
    for pair in toks.windows(2) {
        // Basename: `/usr/bin/python3` and `env python3` both resolve to the bare
        // interpreter name (the `env` case matches on the `python3` token).
        let prog = pair[0].rsplit('/').next().unwrap_or(pair[0]);
        let next = pair[1];
        match prog {
            "python" | "python3" => {
                // `-c CODE` eval, or a `<<EOF` heredoc feeding the interpreter.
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
