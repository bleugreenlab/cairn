use cairn_common::shell_words::{
    is_assignment, is_reserved_prefix, strict_simple_commands, Piece, Word,
};
use cairn_common::wire_vocabulary::{ProfileRefusal, ProfileRefusalSignature};

use crate::{Confinement, MacosProfile};

const SETUID_TOOLS: [(&str, &str); 14] = [
    ("ps", "/bin/ps"),
    ("top", "/usr/bin/top"),
    ("sudo", "/usr/bin/sudo"),
    ("su", "/usr/bin/su"),
    ("login", "/usr/bin/login"),
    ("at", "/usr/bin/at"),
    ("atq", "/usr/bin/atq"),
    ("atrm", "/usr/bin/atrm"),
    ("batch", "/usr/bin/batch"),
    ("crontab", "/usr/bin/crontab"),
    ("quota", "/usr/bin/quota"),
    ("newgrp", "/usr/bin/newgrp"),
    ("traceroute", "/usr/sbin/traceroute"),
    ("traceroute6", "/usr/sbin/traceroute6"),
];

const LAUNCHERS: [&str; 10] = [
    "sh",
    "bash",
    "dash",
    "zsh",
    "env",
    "xargs",
    "nohup",
    "nice",
    "timeout",
    // WHY: the $0 a run item's shell carries when it passes procedure arguments.
    "cairn-procedure",
];

const EPERM_MESSAGE: &str = "Operation not permitted";

const LINE_CAP_BYTES: usize = 300;

const TEXT_READERS: [&str; 22] = [
    "awk", "bat", "cat", "cut", "egrep", "fgrep", "grep", "head", "jq", "less", "ls", "more", "nl",
    "rg", "sed", "sort", "strings", "tail", "tee", "tr", "uniq", "wc",
];

const GIT_READERS: [&str; 6] = ["blame", "cat-file", "diff", "grep", "log", "show"];

const SHELL_NEUTRAL: [&str; 14] = [
    ":", "[", "cd", "done", "echo", "exit", "export", "false", "fi", "for", "printf", "set",
    "test", "true",
];

pub fn profile_refusal(
    confinement: &Confinement,
    command: &str,
    exit_code: Option<i32>,
    output: &str,
) -> Option<ProfileRefusal> {
    confinement.macos_profile()?;
    recognize_refusal(command, exit_code, output)
}

pub fn explained_profile_refusal(
    confinement: &Confinement,
    command: &str,
    exit_code: Option<i32>,
    output: &str,
) -> Option<(ProfileRefusal, String)> {
    let profile = confinement.macos_profile()?;
    let refusal = recognize_refusal(command, exit_code, output)?;
    let note = profile_refusal_note(&refusal, profile);
    Some((refusal, note))
}

pub fn profile_refusal_note(refusal: &ProfileRefusal, profile: MacosProfile) -> String {
    let cause = match refusal.signature {
        ProfileRefusalSignature::SetuidExec => {
            let tool = refusal.tool.as_deref().unwrap_or("the tool");
            let name = tool.rsplit('/').next().unwrap_or(tool);
            format!(
                "Cairn: macOS refused to execute `{tool}` because this command runs inside a \
                 macOS Seatbelt sandbox profile, and macOS never lets a sandboxed process execute \
                 a setuid binary (`{name}` is setuid)."
            )
        }
        ProfileRefusalSignature::CannotRunWhileSandboxed => format!(
            "Cairn: `{line}` means the tool refuses to run inside any macOS sandbox profile (Apple's \
             `log` does), and this command runs inside a macOS Seatbelt sandbox profile.",
            line = refusal.line
        ),
        ProfileRefusalSignature::InvokedFromSandboxedProcess => format!(
            "Cairn: `{tool}` refuses to be invoked from any sandboxed process, and this command \
             runs inside a macOS Seatbelt sandbox profile.",
            tool = refusal.tool.as_deref().unwrap_or("the tool")
        ),
        ProfileRefusalSignature::NotPermittedFromSandbox => format!(
            "Cairn: `{line}` means the tool refuses to run inside any macOS sandbox profile \
             (`tccutil` does), and this command runs inside a macOS Seatbelt sandbox profile.",
            line = refusal.line
        ),
        ProfileRefusalSignature::NestedSandboxApply => "Cairn: this command, or a tool it ran, \
            tried to start its own macOS sandbox, and macOS cannot apply a sandbox profile inside \
            another one; this command already runs inside a macOS Seatbelt sandbox profile."
            .to_string(),
    };
    let why_the_profile = if profile.carries_credential_floor {
        "That profile carries the operator credential floor, which keeps every Cairn home's \
         `operator_auth_secret` unreadable to agent and branch-code processes, so no fence answer \
         changes this."
    } else {
        "The profile here is this command's worktree fence or the rule that keeps agents from \
         capturing the screen; this machine's profile carries no operator credential rules."
    };
    let way_around = "The operator can run it with no profile through a run request (`kind: \
         \"fenced_command\"`) filed with `sandbox: \"none\"`; when this machine can take one, the \
         ready request follows.";
    let instead = if refusal.signature == ProfileRefusalSignature::SetuidExec {
        " To find a process by name use `pgrep` (for example `pgrep -fl NAME`), which is not \
         setuid and works here."
    } else {
        ""
    };
    format!("{cause} {why_the_profile} {way_around}{instead}")
}

pub fn recognize_refusal(
    command: &str,
    exit_code: Option<i32>,
    output: &str,
) -> Option<ProfileRefusal> {
    let mut text_only = None;
    output
        .lines()
        .map(str::trim)
        .filter_map(|line| {
            printed_refusal(line)
                .map(|(signature, tool)| refusal(signature, line, tool))
                .or_else(|| setuid_refusal_line(exit_code, line))
        })
        .find(|refusal| {
            refusal.signature == ProfileRefusalSignature::SetuidExec
                || !*text_only.get_or_insert_with(|| only_reads_text(command))
        })
}

pub(crate) fn setuid_refusal(exit_code: Option<i32>, output: &str) -> Option<ProfileRefusal> {
    output
        .lines()
        .find_map(|line| setuid_refusal_line(exit_code, line.trim()))
}

fn setuid_refusal_line(exit_code: Option<i32>, line: &str) -> Option<ProfileRefusal> {
    let ended_on_exec_failure = matches!(exit_code, Some(126 | 127));
    let (tool, unambiguous) = exec_refused_tool(line)?;
    (unambiguous || ended_on_exec_failure).then(|| {
        refusal(
            ProfileRefusalSignature::SetuidExec,
            line,
            Some(tool.to_string()),
        )
    })
}

fn only_reads_text(command: &str) -> bool {
    let Some(pieces) = strict_simple_commands(command) else {
        return false;
    };
    let mut reads = false;
    for piece in &pieces {
        let Piece::Command(words) = piece else {
            continue;
        };
        if words.iter().any(|word| word.substituted) {
            return false;
        }
        let mut words = words
            .iter()
            .skip_while(|word| is_reserved_prefix(word) || is_assignment(word));
        let Some(program) = words.next() else {
            continue;
        };
        let name = program.text.rsplit('/').next().unwrap_or(&program.text);
        let git_reader = name == "git"
            && git_subcommand(words).is_some_and(|subcommand| GIT_READERS.contains(&subcommand));
        if TEXT_READERS.contains(&name) || git_reader {
            reads = true;
        } else if !SHELL_NEUTRAL.contains(&name) {
            return false;
        }
    }
    reads
}

fn git_subcommand<'a>(mut args: impl Iterator<Item = &'a Word>) -> Option<&'a str> {
    while let Some(word) = args.next() {
        match word.text.as_str() {
            // WHY: `-c` can define an alias or a pager, so the subcommand may run any program.
            "-c" => return None,
            "-C" | "--git-dir" | "--work-tree" | "--namespace" => {
                args.next()?;
            }
            option if option.starts_with('-') => {}
            subcommand => return Some(subcommand),
        }
    }
    None
}

fn refusal(signature: ProfileRefusalSignature, line: &str, tool: Option<String>) -> ProfileRefusal {
    let mut end = line.len().min(LINE_CAP_BYTES);
    while !line.is_char_boundary(end) {
        end -= 1;
    }
    ProfileRefusal {
        signature,
        line: line[..end].to_string(),
        tool,
    }
}

fn printed_refusal(line: &str) -> Option<(ProfileRefusalSignature, Option<String>)> {
    printed_message(line).or_else(|| {
        let (label, message) = line.split_once(": ")?;
        is_program_name(label).then(|| printed_message(message))?
    })
}

fn printed_message(message: &str) -> Option<(ProfileRefusalSignature, Option<String>)> {
    match message {
        "Cannot run while sandboxed" => {
            Some((ProfileRefusalSignature::CannotRunWhileSandboxed, None))
        }
        "Operation not permitted from sandbox" => {
            Some((ProfileRefusalSignature::NotPermittedFromSandbox, None))
        }
        "sandbox_apply: Operation not permitted" => {
            Some((ProfileRefusalSignature::NestedSandboxApply, None))
        }
        _ => {
            let tool = message
                .strip_prefix("Trying to invoke ")?
                .strip_suffix(" from a sandboxed process")?;
            is_program_name(tool).then(|| {
                (
                    ProfileRefusalSignature::InvokedFromSandboxedProcess,
                    Some(tool.to_string()),
                )
            })
        }
    }
}

fn is_program_name(label: &str) -> bool {
    // WHY: a leading `+` or `-` is a unified diff's marker, not part of a program's name.
    !label.is_empty()
        && !label.starts_with(['+', '-'])
        && label
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '.' | '_' | '-' | '+' | '/'))
}

fn exec_refused_tool(line: &str) -> Option<(&'static str, bool)> {
    if let Some(operand) = line.strip_prefix("PermissionError: [Errno 1] Operation not permitted: ")
    {
        let named = operand.strip_prefix('\'')?.strip_suffix('\'')?;
        return SETUID_TOOLS
            .iter()
            .find_map(|(name, path)| (named == *name || named == *path).then_some((*path, true)));
    }
    let segments: Vec<&str> = line.split(": ").collect();
    let (label, rest) = segments.split_first()?;
    if !is_launcher(label) {
        return None;
    }
    let named = match rest {
        [message, tool] if message.eq_ignore_ascii_case(EPERM_MESSAGE) => *tool,
        [tool, message] if message.eq_ignore_ascii_case(EPERM_MESSAGE) => *tool,
        [marker, tool, message]
            if is_line_marker(marker) && message.eq_ignore_ascii_case(EPERM_MESSAGE) =>
        {
            *tool
        }
        _ => return None,
    };
    SETUID_TOOLS.iter().find_map(|(name, path)| match named {
        named if named == *path => Some((*path, true)),
        named if named == *name => Some((*path, false)),
        _ => None,
    })
}

fn is_launcher(label: &str) -> bool {
    let label = match label.rsplit_once(':') {
        Some((name, line)) if !line.is_empty() && line.bytes().all(|b| b.is_ascii_digit()) => name,
        _ => label,
    };
    let name = label.rsplit('/').next().unwrap_or(label);
    LAUNCHERS.contains(&name)
}

fn is_line_marker(segment: &str) -> bool {
    let number = segment.strip_prefix("line ").unwrap_or(segment);
    !number.is_empty() && number.bytes().all(|b| b.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SCRIPT: &str = "./script.sh";

    fn recognize(exit_code: Option<i32>, output: &str) -> Option<ProfileRefusal> {
        recognize_refusal(SCRIPT, exit_code, output)
    }

    fn refused_setuid_tool(exit_code: Option<i32>, output: &str) -> Option<String> {
        setuid_refusal(exit_code, output)?.tool
    }

    #[test]
    fn quoted_refusal_text_is_no_refusal() {
        for line in [
            r#"src-tauri/os/cairn-core/src/operator_requests/wait.rs:1137:            "refusal": {"signature": "cannotRunWhileSandboxed", "line": "log: Cannot run while sandboxed"},"#,
            r#"            "refusal": {"signature": "cannotRunWhileSandboxed", "line": "log: Cannot run while sandboxed"},"#,
            "notes.txt:12:log: Cannot run while sandboxed",
            "notes.txt:log: Cannot run while sandboxed",
            r#"{"output":"log: Cannot run while sandboxed"}"#,
            "Apple's `log` exits 64 with `Cannot run while sandboxed`.",
            "2026-12-05T10:00:00Z WARN log: Cannot run while sandboxed",
            "if line.contains(\"Operation not permitted from sandbox\") {",
            "brctl: Trying to invoke brctl from a sandboxed process, it said",
            "+log: Cannot run while sandboxed",
            "-log: Cannot run while sandboxed",
            "- log: Cannot run while sandboxed",
            "+Cannot run while sandboxed",
            "-brctl: Trying to invoke brctl from a sandboxed process",
            "+tccutil: Operation not permitted from sandbox",
            "+sandbox-exec: sandbox_apply: Operation not permitted",
            r#"JavaScript cell failed: uncaught Error: nested run lost its exit status: {"settled":true,"text":"sandbox-exec: sandbox_apply: Operation not permitted"}"#,
        ] {
            for code in [Some(0), Some(1), Some(64), Some(100), None] {
                assert_eq!(recognize(code, line), None, "{line}");
            }
        }
    }

    #[test]
    fn a_command_that_only_prints_text_reports_no_printed_refusal() {
        let line = "log: Cannot run while sandboxed";
        for command in [
            "cat captured.log",
            "cd logs && LC_ALL=C grep -h sandboxed *.log | head -30",
            "git -C repo show HEAD:captured.log; echo done",
            "git --no-pager --git-dir=x/.git --work-tree x grep -h sandboxed",
            "for f in *.log; do tail -5 $f; done",
        ] {
            assert_eq!(recognize_refusal(command, Some(0), line), None, "{command}");
        }
        for command in [
            "log show --last 1h 2>&1 | head -5",
            "swift build 2>&1 | tail -5",
            "cat captured.log; ./script.sh",
            "echo $(log show)",
            "git commit -m log",
            "git checkout diff",
            "git -C show push origin log",
            "git -c alias.log='!./script.sh' log",
            "git",
            "cat <<EOF\n$(log show)\nEOF",
            "'A=b' captured.log; cat captured.log",
            "echo 'unterminated",
        ] {
            assert!(
                recognize_refusal(command, Some(0), line).is_some(),
                "{command}"
            );
        }
        let setuid = "/bin/sh: /bin/ps: Operation not permitted";
        assert!(recognize_refusal("cat captured.log", Some(0), setuid).is_some());
    }

    fn fenced(worktree: &std::path::Path) -> Confinement {
        Confinement::Fenced(crate::SandboxPolicy::for_run(worktree, &[], Vec::new()))
    }

    const REFUSALS: [(&str, i32, &str); 8] = [
        ("/bin/sh: /bin/ps: Operation not permitted", 126, "/bin/ps"),
        (
            "/bin/bash: /usr/bin/top: Operation not permitted",
            126,
            "/usr/bin/top",
        ),
        (
            "bash: line 3: /bin/ps: Operation not permitted",
            126,
            "/bin/ps",
        ),
        ("/bin/dash: 1: ps: Operation not permitted", 126, "/bin/ps"),
        ("zsh:1: operation not permitted: top", 127, "/usr/bin/top"),
        ("env: ps: Operation not permitted", 126, "/bin/ps"),
        ("xargs: ps: Operation not permitted", 126, "/bin/ps"),
        (
            "cairn-procedure: /bin/ps: Operation not permitted",
            126,
            "/bin/ps",
        ),
    ];

    #[test]
    fn every_launcher_shape_of_a_refused_inspection_tool_is_recognized() {
        for (line, code, tool) in REFUSALS {
            assert_eq!(
                refused_setuid_tool(Some(code), line).as_deref(),
                Some(tool),
                "{line}"
            );
        }
    }

    #[test]
    fn every_measured_setuid_binary_is_recognized_as_a_launcher_line() {
        for (name, path) in SETUID_TOOLS {
            for (line, code) in [
                (format!("/bin/bash: {path}: Operation not permitted"), 126),
                (format!("zsh:1: operation not permitted: {name}"), 127),
            ] {
                let refusal = recognize(Some(code), &line).expect(&line);
                assert_eq!(refusal.signature, ProfileRefusalSignature::SetuidExec);
                assert_eq!(refusal.tool.as_deref(), Some(path), "{line}");
                assert_eq!(refusal.line, line);
            }
        }
    }

    #[test]
    fn every_measured_printed_refusal_is_recognized() {
        let printed: [(&str, i32, ProfileRefusalSignature, Option<&str>); 7] = [
            (
                "brctl: Trying to invoke brctl from a sandboxed process",
                1,
                ProfileRefusalSignature::InvokedFromSandboxedProcess,
                Some("brctl"),
            ),
            (
                "tccutil: Operation not permitted from sandbox",
                77,
                ProfileRefusalSignature::NotPermittedFromSandbox,
                None,
            ),
            (
                "log: Cannot run while sandboxed",
                64,
                ProfileRefusalSignature::CannotRunWhileSandboxed,
                None,
            ),
            (
                "Cannot run while sandboxed",
                64,
                ProfileRefusalSignature::CannotRunWhileSandboxed,
                None,
            ),
            (
                "Trying to invoke brctl from a sandboxed process",
                1,
                ProfileRefusalSignature::InvokedFromSandboxedProcess,
                Some("brctl"),
            ),
            (
                "Operation not permitted from sandbox",
                77,
                ProfileRefusalSignature::NotPermittedFromSandbox,
                None,
            ),
            (
                "sandbox-exec: sandbox_apply: Operation not permitted",
                71,
                ProfileRefusalSignature::NestedSandboxApply,
                None,
            ),
        ];
        for (line, code, signature, tool) in printed {
            let output = format!("starting\n{line}\n");
            for exit in [Some(code), Some(0), None] {
                let refusal = recognize(exit, &output).expect(line);
                assert_eq!(refusal.signature, signature, "{line}");
                assert_eq!(refusal.tool.as_deref(), tool, "{line}");
                assert_eq!(refusal.line, line);
            }
        }
    }

    #[test]
    fn the_matched_line_is_capped_on_a_character_boundary() {
        let line = format!(
            "{}é: Cannot run while sandboxed",
            "x".repeat(LINE_CAP_BYTES - 1)
        );
        let refusal = recognize(Some(64), &line).unwrap();
        assert_eq!(refusal.line.len(), LINE_CAP_BYTES - 1);
    }

    #[test]
    fn recovered_diagnostic_script_still_reports_the_refused_exec_once() {
        let stderr = "/bin/sh: /bin/ps: Operation not permitted\n\
                      /bin/sh: /bin/ps: Operation not permitted\n\
                      /bin/sh: /bin/ps: Operation not permitted\n\
                      /bin/sh: /bin/ps: Operation not permitted\n\
                      /bin/sh: /usr/bin/top: Operation not permitted";
        let worktree = tempfile::tempdir().unwrap();
        let fenced = fenced(worktree.path());
        for output in [stderr.to_string(), format!("{stderr}\nprobe done")] {
            for code in [Some(0), None] {
                assert_eq!(
                    refused_setuid_tool(code, &output).as_deref(),
                    Some("/bin/ps")
                );
                let refusal = profile_refusal(&fenced, SCRIPT, code, &output);
                assert_eq!(refusal.is_some(), cfg!(target_os = "macos"));
                assert!(profile_refusal(&Confinement::Unconfined, SCRIPT, code, &output).is_none());
            }
        }
    }

    #[test]
    fn no_profile_means_no_refusal() {
        let worktree = tempfile::tempdir().unwrap();
        for output in [
            "log: Cannot run while sandboxed",
            "/bin/bash: /bin/ps: Operation not permitted",
        ] {
            assert!(recognize(Some(64), output).is_some());
            assert!(profile_refusal(&Confinement::Unconfined, SCRIPT, Some(64), output).is_none());
            assert!(
                explained_profile_refusal(&Confinement::Unconfined, SCRIPT, Some(126), output)
                    .is_none()
            );
            assert_eq!(
                profile_refusal(&fenced(worktree.path()), SCRIPT, Some(126), output).is_some(),
                cfg!(target_os = "macos"),
            );
        }
    }

    #[test]
    fn python_eperm_inspection_refusals_are_explained_once() {
        let worktree = tempfile::tempdir().unwrap();
        let fenced = fenced(worktree.path());
        for (operand, tool) in [("ps", "/bin/ps"), ("/bin/ps", "/bin/ps")] {
            let traceback = format!(
                "Traceback (most recent call last):\n  File \"/Users/dev/.local/share/uv/python/cpython-3.12.13-macos-aarch64-none/lib/python3.12/subprocess.py\", line 1955, in _execute_child\n    raise child_exception_type(errno_num, err_msg, err_filename)\nPermissionError: [Errno 1] Operation not permitted: '{operand}'"
            );
            for code in [Some(1), None] {
                assert_eq!(refused_setuid_tool(code, &traceback).as_deref(), Some(tool));
                let refusal = profile_refusal(&fenced, SCRIPT, code, &traceback);
                assert_eq!(refusal.is_some(), cfg!(target_os = "macos"));
            }
        }
        for ordinary in [
            "PermissionError: [Errno 1] Operation not permitted: '/Users/x/file'",
            "PermissionError: [Errno 13] Permission denied: 'ps'",
        ] {
            assert_eq!(refused_setuid_tool(Some(1), ordinary), None);
        }
    }

    #[test]
    fn ordinary_permission_failures_keep_their_own_meaning() {
        let unrelated: [(&str, Option<i32>); 11] = [
            ("touch: /System/x: Operation not permitted", Some(1)),
            ("cat: /bin/ps: Operation not permitted", Some(1)),
            (
                "cat: /Users/u/.cairn/operator_auth_secret: Operation not permitted",
                Some(1),
            ),
            ("ps: sysctl: Operation not permitted", Some(1)),
            ("bash: line 1: ps: Operation not permitted", Some(1)),
            ("zsh:1: operation not permitted: ps", Some(1)),
            ("/bin/bash: /bin/ps: Permission denied", Some(126)),
            (
                "/bin/sh: /bin/launchctl: Operation not permitted",
                Some(126),
            ),
            (
                "sandbox-exec: sandbox_apply: Operation not permitted",
                Some(71),
            ),
            ("env: ps: Operation not permitted", Some(0)),
            ("zsh:1: operation not permitted: top", None),
        ];
        for (line, code) in unrelated {
            assert_eq!(refused_setuid_tool(code, line), None, "{line} ({code:?})");
        }
    }

    #[test]
    fn ordinary_failures_are_no_profile_refusal() {
        for (line, code) in [
            ("cat: /x: Operation not permitted", Some(1)),
            ("touch: /System/x: Operation not permitted", Some(1)),
            ("cat: /bin/ps: Operation not permitted", Some(1)),
            ("bash: line 1: ps: Operation not permitted", Some(1)),
            (
                "/bin/sh: /bin/launchctl: Operation not permitted",
                Some(126),
            ),
            ("/bin/bash: /bin/ps: Permission denied", Some(126)),
            ("ps: sysctl: Operation not permitted", Some(1)),
            ("Permission denied", Some(1)),
        ] {
            assert_eq!(recognize(code, line), None, "{line} ({code:?})");
        }
    }

    #[test]
    fn each_note_names_its_cause_and_the_unsandboxed_request() {
        let floor = MacosProfile {
            carries_credential_floor: true,
        };
        let fence_only = MacosProfile {
            carries_credential_floor: false,
        };
        for (line, code, cause) in [
            (
                "/bin/sh: /bin/ps: Operation not permitted",
                126,
                "(`ps` is setuid)",
            ),
            ("log: Cannot run while sandboxed", 64, "Apple's `log` does"),
            (
                "Trying to invoke brctl from a sandboxed process",
                1,
                "`brctl` refuses",
            ),
            ("Operation not permitted from sandbox", 77, "`tccutil` does"),
            (
                "sandbox-exec: sandbox_apply: Operation not permitted",
                71,
                "cannot apply a sandbox profile inside another",
            ),
        ] {
            let refusal = recognize(Some(code), line).unwrap();
            let note = profile_refusal_note(&refusal, floor);
            assert!(note.contains(cause), "{note}");
            assert!(note.contains("`sandbox: \"none\"`"), "{note}");
            assert!(note.contains("operator credential floor"), "{note}");
            assert!(!note.contains("Cairn cannot run this command"), "{note}");
            assert_eq!(
                note.contains("pgrep -fl NAME"),
                refusal.signature == ProfileRefusalSignature::SetuidExec,
                "{note}"
            );
            let note = profile_refusal_note(&refusal, fence_only);
            assert!(
                note.contains("carries no operator credential rules"),
                "{note}"
            );
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_profiled_shell_is_refused_ps_but_not_pgrep_live() {
        // WHY: match the planted process by pid, not name: until sleep execs its name is still the
        // shell's; pgrep never lists its own ancestors.
        let script = "/bin/sleep 30 & planted=$!; pgrep -U \"$(id -u)\" | grep -qx \"$planted\"; echo pgrep=$?; kill $planted; wait $planted 2>/dev/null; /bin/ps -p $$ -o pid=";
        let args = vec!["-c".to_string(), script.to_string()];
        let (program, args) = if crate::current_process_is_confined() {
            ("/bin/sh".to_string(), args)
        } else {
            crate::macos::wrap_argv_with_profile(
                "/bin/sh",
                &args,
                "(version 1)\n(allow default)\n".to_string(),
            )
        };
        let output = std::process::Command::new(program)
            .args(args)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(126), "{stdout}{stderr}");
        assert!(stdout.contains("pgrep=0"), "{stdout}{stderr}");
        assert_eq!(
            refused_setuid_tool(output.status.code(), &stderr).as_deref(),
            Some("/bin/ps"),
            "{stderr}"
        );
    }
}
