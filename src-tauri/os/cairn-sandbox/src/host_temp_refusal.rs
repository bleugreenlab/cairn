//! A fenced run's write to the machine's shared `/tmp`, answered in the run's
//! own result instead of a permission prompt.
//!
//! The fence grants no host temp root ([`crate::host_temp_roots`]): a fenced
//! spawn's one temp directory is its `$TMPDIR`
//! ([`crate::SandboxPolicy::grant_tmpdir`]). A tool that hard-codes `/tmp` is
//! refused, and that refusal has a route that needs nobody, which is to write
//! under `$TMPDIR` instead. A prompt would ask a person a question whose right
//! answer never changes, so the machine that ran the item answers it in the
//! item's result, naming that item's actual `$TMPDIR`. The runner refuses one by
//! name when it is relayed anyway: by an executor that predates this, or as the
//! `write` verb's absolute target.
//!
//! The write cannot be redirected instead. A Seatbelt profile can allow or deny
//! a path but not remap it, and a private `/tmp` per spawn on Linux needs an
//! unprivileged mount namespace, which AppArmor refuses on the fleet's Ubuntu
//! hosts (`docs/executor.md`).
//!
//! `/tmp` and `/var/tmp` are matched, with their macOS `/private` spellings.
//! `/var/folders` is not: it holds the account's own `T` directory, which is
//! granted, and a refusal elsewhere beneath it is a tool's cache, where "use
//! `$TMPDIR`" would be the wrong advice.

use std::path::{Path, PathBuf};
use std::time::SystemTime;

use crate::scratch_refusal::lexically_normal;
use crate::write_refusal::{
    absolute_paths_in, inside_a_writable_scope, is_stack_frame, refused_by_the_fence,
    resolve_through_existing_ancestor,
};
use crate::{SandboxDenial, SandboxPolicy};

/// Stable language for identifying the refusal in recorded replies.
pub const HOST_TEMP_MARK: &str =
    "which a fenced run does not write, and no permission answer opens them.";

const HOST_TEMP_ROOTS: [&str; 4] = ["/tmp", "/private/tmp", "/var/tmp", "/private/var/tmp"];

/// Whether `path` is the machine's shared `/tmp` or `/var/tmp`, or anything
/// beneath either.
///
/// Matched by structure rather than against this host's own temp roots,
/// because the runner adjudicates denials made on remote machines too. The path
/// is compared lexically normalised and again through its deepest existing
/// ancestor canonicalised, so `/tmp/../tmp/x`, `/private/tmp/x` and a link into
/// `/tmp` all match, and `/tmpfoo/x` does not.
pub fn is_host_temp_path(path: &Path) -> bool {
    if !path.is_absolute() {
        return false;
    }
    let normal = lexically_normal(path);
    let resolved = resolve_through_existing_ancestor(&normal);
    HOST_TEMP_ROOTS
        .iter()
        .map(Path::new)
        .any(|root| normal.starts_with(root) || resolved.starts_with(root))
}

/// The first absolute path under a shared temp root that a denial `line`
/// names. Only that line is read, never the lines around it.
///
/// `line` is the command's own output, so a caller may use the answer only to
/// choose this refusal over a prompt, never as a scope.
pub fn reported_host_temp_write(line: &str) -> Option<PathBuf> {
    absolute_paths_in(line).find(|path| is_host_temp_path(path))
}

/// The writes under `/tmp` the fence refused one attempt, from what it was
/// `recovered` (the kernel's record) or, when that holds no path, from its
/// output.
///
/// A recovered denial counts when it is a write. Without one (Linux always,
/// macOS when the log lookup misses), a path counts only when a denial line
/// names it itself and the fence would refuse a write there. A path printed on
/// an earlier line is not borrowed for a bare `Permission denied`: that the
/// fence would refuse a write somewhere does not show the tool tried one, and
/// this answer suppresses the crossing an unrelated denial would get. Either
/// way a path
/// inside the policy's writable scopes is skipped, so a `$TMPDIR` that itself
/// lives under `/tmp` is never answered with this.
///
/// The output is the agent's own text. A caller may use what it yields only to
/// choose this answer over a prompt, never as a scope: the answer gives the
/// agent less than the prompt it replaces, so a forged line costs its author a
/// sentence and widens nothing.
pub fn host_temp_writes(
    policy: &SandboxPolicy,
    recovered: &[SandboxDenial],
    output: &str,
) -> Vec<PathBuf> {
    let recorded: Vec<(&Path, Option<&str>)> = recovered
        .iter()
        .filter_map(|denial| match denial {
            SandboxDenial::Path { path, operation } => Some((path.as_path(), operation.as_deref())),
            SandboxDenial::Command => None,
        })
        .collect();
    let candidates: Vec<PathBuf> = if recorded.is_empty() {
        refused_on_denial_lines(policy, output)
            .into_iter()
            .filter(|path| is_host_temp_path(path))
            .collect()
    } else {
        recorded
            .into_iter()
            .filter(|(path, operation)| {
                operation.is_none_or(|operation| operation.starts_with("file-write"))
                    && is_host_temp_path(path)
                    && !inside_a_writable_scope(policy, path)
            })
            .map(|(path, _)| path.to_path_buf())
            .collect()
    };
    let mut writes = Vec::new();
    for path in candidates {
        if !writes.contains(&path) {
            writes.push(path);
        }
    }
    writes
}

/// The distinct absolute paths the output's denial lines name themselves, each
/// one the fence would refuse a write to. Stack frames are not denials.
fn refused_on_denial_lines(policy: &SandboxPolicy, output: &str) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    for line in output
        .lines()
        .filter(|line| crate::line_has_denial_signature(line) && !is_stack_frame(line))
    {
        for path in absolute_paths_in(line) {
            if !paths.contains(&path) && refused_by_the_fence(policy, &path) {
                paths.push(path);
            }
        }
    }
    paths
}

/// A fenced attempt refused at least one write under `/tmp`, which is answered
/// in its result rather than routed as a crossing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostTempDenial {
    /// The refused writes under `/tmp`.
    pub writes: Vec<PathBuf>,
    /// Every denial to record as the attempt's evidence: all the kernel
    /// recorded, or the writes themselves when it recorded none.
    pub denials: Vec<SandboxDenial>,
}

impl HostTempDenial {
    /// The answer, naming the attempt's `$TMPDIR` when the caller knows it.
    pub fn refusal(&self, tmpdir: Option<&Path>) -> String {
        let others: Vec<PathBuf> = self
            .denials
            .iter()
            .filter_map(|denial| match denial {
                SandboxDenial::Path { path, .. } if !self.writes.contains(path) => {
                    Some(path.clone())
                }
                _ => None,
            })
            .collect();
        host_temp_refusal(&self.writes, &others, tmpdir)
    }
}

/// Whether one fenced attempt was refused a write under `/tmp`.
///
/// `first` is what [`crate::detect_denial`] returned for the attempt. When it
/// is a recovered path, every other violation the kernel recorded for the
/// policy's tag since `since` is read as well, because the attempt is answered
/// without a prompt if any of them is a `/tmp` write: an approval of another
/// path would only rerun into the same refusal.
pub fn host_temp_denial(
    policy: &SandboxPolicy,
    first: Option<&SandboxDenial>,
    output: &str,
    since: SystemTime,
) -> Option<HostTempDenial> {
    let recovered = match first {
        Some(first @ SandboxDenial::Path { .. }) => {
            let mut all = crate::recovered_denials(&policy.violation_tag, since);
            if !all.contains(first) {
                all.insert(0, first.clone());
            }
            all
        }
        _ => Vec::new(),
    };
    classify(policy, recovered, output)
}

fn classify(
    policy: &SandboxPolicy,
    recovered: Vec<SandboxDenial>,
    output: &str,
) -> Option<HostTempDenial> {
    let writes = host_temp_writes(policy, &recovered, output);
    if writes.is_empty() {
        return None;
    }
    // Without a kernel record, every path a denial line names and the fence
    // would refuse is evidence, so a non-temp refusal beside the `/tmp` one is
    // named too.
    let denials = if recovered.is_empty() {
        refused_on_denial_lines(policy, output)
            .into_iter()
            .map(|path| SandboxDenial::Path {
                path,
                operation: None,
            })
            .collect()
    } else {
        recovered
    };
    Some(HostTempDenial { writes, denials })
}

/// What an agent is told when a fenced run wrote under a shared temp root: that
/// no answer opens it, where the same write lands without asking anyone, and,
/// for a tool that cannot be pointed elsewhere, the run request that runs the
/// command outside the fence.
///
/// `tmpdir` is the run's actual `$TMPDIR`, which only the machine that ran it
/// knows; `None` (the runner's backstop) names the variable alone. `others` are
/// further paths the same attempt was refused, which a rerun without the temp
/// write raises on their own.
pub fn host_temp_refusal(writes: &[PathBuf], others: &[PathBuf], tmpdir: Option<&Path>) -> String {
    let subject = match writes {
        [one] => format!("the write to `{}`", one.display()),
        many => format!("the writes to {}", named(many)),
    };
    let place = match tmpdir {
        Some(dir) => format!(
            "This run's temp directory is `$TMPDIR` (`{}`), which it may always write: the same \
             command writing there runs without asking anyone.",
            dir.display()
        ),
        None => "This run's temp directory is `$TMPDIR`, which it may always write: the same \
                 command writing there runs without asking anyone. A `write` verb target \
                 belongs in your working directory, or is written from a `run` item under \
                 `$TMPDIR`."
            .to_string(),
    };
    let mut refusal = format!(
        "Cairn: the fence refused {subject}: `/tmp` and `/var/tmp` are the machine's shared \
         temp directories, {HOST_TEMP_MARK} {place} A tool that insists on `/tmp` usually \
         honours `TMPDIR`, or takes a flag for its temp directory; one that does neither runs \
         outside the fence through a `fenced_command` run request."
    );
    if !others.is_empty() {
        refusal.push_str(&format!(
            " The same attempt was also refused {}; once nothing writes a shared temp directory, \
             running it again asks about that separately.",
            named(others)
        ));
    }
    refusal
}

fn named(paths: &[PathBuf]) -> String {
    paths
        .iter()
        .map(|path| format!("`{}`", path.display()))
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fenced policy writing only `worktree` and `extra`.
    fn policy(worktree: &Path, extra: &[&str]) -> SandboxPolicy {
        SandboxPolicy {
            worktree: worktree.to_path_buf(),
            writable_extra: extra.iter().map(PathBuf::from).collect(),
            deny_read: Vec::new(),
            writable_regex: Vec::new(),
            worktree_writable: true,
            socket_resolvable: Vec::new(),
            control_sockets: Vec::new(),
            readable_extra: Vec::new(),
            violation_tag: crate::ViolationTag::fresh(),
            reach: Default::default(),
            withheld_logins: crate::withheld_from_fenced_runs(),
        }
    }

    fn write_to(path: &str) -> SandboxDenial {
        SandboxDenial::Path {
            path: PathBuf::from(path),
            operation: Some("file-write-create".into()),
        }
    }

    #[test]
    fn tmp_and_its_spellings_match_and_nothing_beside_it_does() {
        for path in [
            "/tmp",
            "/tmp/x",
            "/private/tmp/mine.rs",
            "/tmp/../tmp/x",
            "/var/tmp/x",
            "/private/var/tmp/x",
        ] {
            assert!(is_host_temp_path(Path::new(path)), "{path}");
        }
        for path in [
            "/tmpfoo/x",
            "/var/folders/xx/yy/C/clang/x",
            "/var/tmpx/y",
            "/tmp/../etc/x",
            "tmp/x",
        ] {
            assert!(!is_host_temp_path(Path::new(path)), "{path}");
        }
    }

    #[test]
    fn a_recorded_write_under_tmp_is_answered_unless_the_policy_writes_it() {
        let worktree = Path::new("/work/wt");
        let fenced = policy(worktree, &[]);
        assert_eq!(
            host_temp_writes(&fenced, &[write_to("/private/tmp/mine.rs")], ""),
            vec![PathBuf::from("/private/tmp/mine.rs")]
        );
        // A read is not a write, and a path elsewhere is not this answer's.
        let read = SandboxDenial::Path {
            path: PathBuf::from("/tmp/x"),
            operation: Some("file-read-data".into()),
        };
        assert!(host_temp_writes(&fenced, &[read, write_to("/outside/x")], "").is_empty());
        // A Linux executor without a home keeps its `$TMPDIR` under `/tmp`.
        let tmpdir_under_tmp = policy(worktree, &["/tmp/cairn-node-scratch"]);
        assert!(host_temp_writes(
            &tmpdir_under_tmp,
            &[write_to("/tmp/cairn-node-scratch/x")],
            ""
        )
        .is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn a_linux_denial_line_names_its_tmp_path_and_other_lines_name_none() {
        let fenced = policy(Path::new("/work/wt"), &[]);
        assert_eq!(
            host_temp_writes(
                &fenced,
                &[],
                "cp: cannot create regular file '/tmp/mine.rs': Permission denied"
            ),
            vec![PathBuf::from("/tmp/mine.rs")]
        );
        assert!(host_temp_writes(
            &fenced,
            &[],
            "cp: cannot create regular file '/outside/mine.rs': Permission denied"
        )
        .is_empty());
        // Text that names `/tmp` without reading as a denial chooses nothing.
        assert!(host_temp_writes(&fenced, &[], "wrote /tmp/mine.rs").is_empty());
        // A recorded path is authoritative: the output is not read beside it.
        assert!(host_temp_writes(
            &fenced,
            &[write_to("/outside/x")],
            "cp: cannot create regular file '/tmp/mine.rs': Permission denied"
        )
        .is_empty());
    }

    /// A bare denial is not tied to a `/tmp` path an earlier line printed: the
    /// fence would refuse a write there, but nothing shows the tool tried one,
    /// and answering it would take the unrelated denial's own route away.
    #[cfg(unix)]
    #[test]
    fn a_tmp_path_on_an_earlier_line_does_not_answer_a_bare_denial() {
        let fenced = policy(Path::new("/work/wt"), &[]);
        for output in [
            "Reading /tmp/input\nPermission denied",
            "error: failed to open: /tmp/input\n\nCaused by:\n  Permission denied (os error 13)",
        ] {
            assert_eq!(classify(&fenced, Vec::new(), output), None, "{output}");
        }
    }

    /// Without a kernel record, a non-temp path a denial line names beside the
    /// `/tmp` one is evidence and is named in the answer.
    #[cfg(unix)]
    #[test]
    fn output_naming_a_tmp_and_another_refused_write_names_both() {
        let fenced = policy(Path::new("/work/wt"), &[]);
        let elsewhere = std::env::current_dir().unwrap().join("host-temp-probe-out");
        let output = format!(
            "cp: cannot create regular file '/tmp/mine.rs': Permission denied\n\
             cp: cannot create regular file '{}': Permission denied",
            elsewhere.display()
        );
        let answered = classify(&fenced, Vec::new(), &output).expect("a /tmp write is answered");
        assert_eq!(answered.writes, vec![PathBuf::from("/tmp/mine.rs")]);
        assert_eq!(answered.denials.len(), 2, "{:?}", answered.denials);
        let refusal = answered.refusal(None);
        assert!(
            refusal.contains(&format!("also refused `{}`", elsewhere.display())),
            "{refusal}"
        );
    }

    #[test]
    fn the_answer_names_every_refused_path_and_the_runs_tmpdir() {
        let fenced = policy(Path::new("/work/wt"), &[]);
        let answered = classify(
            &fenced,
            vec![
                write_to("/tmp/a"),
                write_to("/outside/b"),
                write_to("/tmp/c"),
            ],
            "",
        )
        .expect("a /tmp write is answered");
        assert_eq!(
            answered.writes,
            vec![PathBuf::from("/tmp/a"), PathBuf::from("/tmp/c")]
        );
        assert_eq!(
            answered.denials.len(),
            3,
            "every recorded denial is evidence"
        );

        let refusal = answered.refusal(Some(Path::new("/home/dev/.cairn/tmp/n1/tree")));
        assert!(refusal.contains(HOST_TEMP_MARK), "{refusal}");
        for named in [
            "`/tmp/a`",
            "`/tmp/c`",
            "`/outside/b`",
            "(`/home/dev/.cairn/tmp/n1/tree`)",
        ] {
            assert!(refusal.contains(named), "{named}: {refusal}");
        }

        let backstop = host_temp_refusal(&[PathBuf::from("/tmp/x")], &[], None);
        assert!(backstop.contains("the write to `/tmp/x`"), "{backstop}");
        assert!(backstop.contains("`write` verb"), "{backstop}");
        assert!(
            backstop.contains("`fenced_command` run request"),
            "{backstop}"
        );
        assert!(!backstop.contains("also refused"), "{backstop}");
    }

    #[test]
    fn an_attempt_with_no_tmp_write_is_not_answered() {
        let fenced = policy(Path::new("/work/wt"), &[]);
        assert_eq!(classify(&fenced, vec![write_to("/outside/x")], ""), None);
        assert_eq!(
            classify(&fenced, Vec::new(), "probe: Permission denied"),
            None
        );
    }
}
