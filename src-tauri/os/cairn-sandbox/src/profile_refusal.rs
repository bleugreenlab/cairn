//! Why a confined macOS process could not run a tool that refuses every
//! sandbox, said where it fails, and recognised as a typed value.
//!
//! Some tools will not run inside any Seatbelt profile, whatever it allows.
//! macOS never lets a sandboxed process execute a setuid binary: the exec
//! fails with `EPERM`, and the launching shell reports `Operation not
//! permitted` with exit status 126 (127 from zsh). Apple's `log` asks
//! `sandbox_check` and exits 64 with `Cannot run while sandboxed`; `brctl`,
//! `fileproviderctl` and `tccutil` print their own refusals; and a tool that
//! starts its own profile is refused `sandbox_apply`. Every macOS agent spawn,
//! and every branch-code check on a machine holding an operator credential,
//! runs inside a profile (see [`crate::operator_credential`]), so no fence
//! answer reaches these. What does is an operator act the operator accepted to
//! run with no profile (`ProcessSandboxMode::OperatorUnsandboxed`), and the
//! typed [`ProfileRefusal`] is what offers one or decides Cairn's one rerun.
//!
//! Recognition is deliberately narrow, because `Operation not permitted` is also
//! what every ordinary refused write or read says. The four tool-printed
//! refusals are matched by their own exact wording. For a setuid binary only a
//! launcher's own exec-failure line naming one counts, and a bare tool name
//! (which is also how a shell reports a refused redirect into a file called
//! `ps`) counts only when the command ended with an exec-failure status. An
//! absolute tool path counts regardless of the final status: a later command
//! can succeed after the refused exec. Python's exact EPERM `PermissionError`
//! naming a quoted setuid tool also counts independently of the final status.

use cairn_common::wire_vocabulary::{ProfileRefusal, ProfileRefusalSignature};

use crate::{Confinement, MacosProfile};

/// Every setuid binary on a stock macOS install (`find / -perm -4000`): the
/// bare name a launcher may report, and the absolute path `sh` and `bash`
/// report after resolving `PATH`. This is how the refusal is recognised, not a
/// list of tools that get no sandbox.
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

/// Programs whose exec-failure line takes the shape `LABEL: [LINE: ]TOOL: Operation
/// not permitted`, or zsh's `zsh:LINE: operation not permitted: TOOL`.
/// `cairn-procedure` is the `$0` a run item's shell carries when the item passes
/// procedure arguments.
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
    "cairn-procedure",
];

const EPERM_MESSAGE: &str = "Operation not permitted";

/// How much of the matched line a [`ProfileRefusal`] carries.
const LINE_CAP_BYTES: usize = 300;

/// The refusal a command's output shows the macOS Seatbelt profile this spawn
/// ran under made, or `None` when the spawn attached no profile or the output
/// shows none.
///
/// It does not look at whether the command succeeded: a refused part of a
/// compound command can be followed by one that exits zero, and each caller
/// decides what a refusal under a zero exit means for it.
pub fn profile_refusal(
    confinement: &Confinement,
    exit_code: Option<i32>,
    output: &str,
) -> Option<ProfileRefusal> {
    confinement.macos_profile()?;
    recognize(exit_code, output)
}

/// [`profile_refusal`] together with the note that explains it, for a caller
/// that appends the note to the command's untouched output.
pub fn explained_profile_refusal(
    confinement: &Confinement,
    exit_code: Option<i32>,
    output: &str,
) -> Option<(ProfileRefusal, String)> {
    let profile = confinement.macos_profile()?;
    let refusal = recognize(exit_code, output)?;
    let note = profile_refusal_note(&refusal, profile);
    Some((refusal, note))
}

/// The diagnostic to append to a command's output for `refusal`: the cause
/// first, as the platform states it, then why that profile is there (claiming
/// the credential floor only when the profile actually carries it), then the
/// one way around it, an operator request run with no sandbox.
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
        "The profile here is this command's worktree fence; this machine's profile carries no \
         operator credential rules."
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

/// The first refusal any line of `output` shows, whatever the spawn's
/// confinement.
fn recognize(exit_code: Option<i32>, output: &str) -> Option<ProfileRefusal> {
    let ended_on_exec_failure = matches!(exit_code, Some(126 | 127));
    output.lines().find_map(|line| {
        let line = line.trim();
        if let Some((signature, tool)) = printed_refusal(line) {
            return Some(refusal(signature, line, tool));
        }
        let (tool, unambiguous) = exec_refused_tool(line)?;
        (unambiguous || ended_on_exec_failure).then(|| {
            refusal(
                ProfileRefusalSignature::SetuidExec,
                line,
                Some(tool.to_string()),
            )
        })
    })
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

/// A refusal the tool itself printed, by its exact wording, and the tool when
/// the wording names it.
fn printed_refusal(line: &str) -> Option<(ProfileRefusalSignature, Option<String>)> {
    if line.contains("Cannot run while sandboxed") {
        return Some((ProfileRefusalSignature::CannotRunWhileSandboxed, None));
    }
    if let Some((_, rest)) = line.split_once("Trying to invoke ") {
        if let Some((tool, _)) = rest.split_once(" from a sandboxed process") {
            let tool = tool.trim();
            let tool = (!tool.is_empty()).then(|| tool.to_string());
            return Some((ProfileRefusalSignature::InvokedFromSandboxedProcess, tool));
        }
    }
    if line.contains("Operation not permitted from sandbox") {
        return Some((ProfileRefusalSignature::NotPermittedFromSandbox, None));
    }
    if line.contains("sandbox_apply: Operation not permitted") {
        return Some((ProfileRefusalSignature::NestedSandboxApply, None));
    }
    None
}

/// The canonical path of the setuid tool a command's output shows a launcher
/// was refused, if it shows one.
#[cfg(test)]
fn refused_setuid_tool(exit_code: Option<i32>, output: &str) -> Option<&'static str> {
    let ended_on_exec_failure = matches!(exit_code, Some(126 | 127));
    output.lines().find_map(|line| {
        let (tool, unambiguous) = exec_refused_tool(line.trim())?;
        (unambiguous || ended_on_exec_failure).then_some(tool)
    })
}

/// The tool one exec-failure line names, and whether its evidence is independent
/// of the final status (an absolute launcher path or Python's EPERM exception).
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

/// `sh`, `/bin/bash`, `zsh:1`: a launcher's name, by path or with zsh's line.
fn is_launcher(label: &str) -> bool {
    let label = match label.rsplit_once(':') {
        Some((name, line)) if !line.is_empty() && line.bytes().all(|b| b.is_ascii_digit()) => name,
        _ => label,
    };
    let name = label.rsplit('/').next().unwrap_or(label);
    LAUNCHERS.contains(&name)
}

/// dash's `1` and bash's `line 1` between the launcher and the tool.
fn is_line_marker(segment: &str) -> bool {
    let number = segment.strip_prefix("line ").unwrap_or(segment);
    !number.is_empty() && number.bytes().all(|b| b.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fenced(worktree: &std::path::Path) -> Confinement {
        Confinement::Fenced(crate::SandboxPolicy::for_run(worktree, &[], Vec::new()))
    }

    /// Every shape measured on macOS 26 under the floor, each with the exit
    /// status its launcher produced.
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
            assert_eq!(refused_setuid_tool(Some(code), line), Some(tool), "{line}");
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

    /// The lines each tool printed when it refused inside an agent's profile
    /// (macOS 27.2), with the exit status it chose.
    #[test]
    fn every_measured_printed_refusal_is_recognized() {
        let printed: [(&str, i32, ProfileRefusalSignature, Option<&str>); 5] = [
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
            "{}é Cannot run while sandboxed",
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
                assert_eq!(refused_setuid_tool(code, &output), Some("/bin/ps"));
                let refusal = profile_refusal(&fenced, code, &output);
                assert_eq!(refusal.is_some(), cfg!(target_os = "macos"));
                assert!(profile_refusal(&Confinement::Unconfined, code, &output).is_none());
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
            assert!(profile_refusal(&Confinement::Unconfined, Some(64), output).is_none());
            assert!(
                explained_profile_refusal(&Confinement::Unconfined, Some(126), output).is_none()
            );
            assert_eq!(
                profile_refusal(&fenced(worktree.path()), Some(126), output).is_some(),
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
                assert_eq!(refused_setuid_tool(code, &traceback), Some(tool));
                let refusal = profile_refusal(&fenced, code, &traceback);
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
            // A refused write or read named by the tool that attempted it.
            ("touch: /System/x: Operation not permitted", Some(1)),
            ("cat: /bin/ps: Operation not permitted", Some(1)),
            (
                "cat: /Users/u/.cairn/operator_auth_secret: Operation not permitted",
                Some(1),
            ),
            // `ps` itself ran and reports something it could not do.
            ("ps: sysctl: Operation not permitted", Some(1)),
            // A refused redirect into a file named `ps` (bash's shape, exit 1).
            ("bash: line 1: ps: Operation not permitted", Some(1)),
            ("zsh:1: operation not permitted: ps", Some(1)),
            // A non-executable file is EACCES, not the setuid refusal.
            ("/bin/bash: /bin/ps: Permission denied", Some(126)),
            // Another program refused for another reason.
            (
                "/bin/sh: /bin/launchctl: Operation not permitted",
                Some(126),
            ),
            (
                "sandbox-exec: sandbox_apply: Operation not permitted",
                Some(71),
            ),
            // Bare names still need an exec-failure status, even after recovery.
            ("env: ps: Operation not permitted", Some(0)),
            ("zsh:1: operation not permitted: top", None),
        ];
        for (line, code) in unrelated {
            assert_eq!(refused_setuid_tool(code, line), None, "{line} ({code:?})");
        }
    }

    /// The setuid table above is about one signature; these are refusals no
    /// signature claims at all, so they get no note and no offer.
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

    /// The shapes above are pinned against the real kernel: under the agent
    /// floor or a check lane's inherited profile the shell is already refused
    /// `ps`; in an unconfined developer shell the smallest profile is applied.
    /// Either way `pgrep` runs where `ps` cannot. `pgrep` leaves out its own
    /// ancestors, so the shell is never a match for itself; the script plants
    /// a background process, finds it by pid (its name may still be the
    /// shell's until it execs), then kills and reaps it. Nothing else running
    /// on the machine can change the answer.
    #[cfg(target_os = "macos")]
    #[test]
    fn a_profiled_shell_is_refused_ps_but_not_pgrep_live() {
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
            refused_setuid_tool(output.status.code(), &stderr),
            Some("/bin/ps"),
            "{stderr}"
        );
    }
}
