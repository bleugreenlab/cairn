use std::path::{Path, PathBuf};
use std::time::SystemTime;

use crate::operator_credential::lexically_normalize;
use crate::write_refusal::{
    absolute_paths_in, inside_a_writable_scope, is_stack_frame, refused_by_the_fence,
    resolve_through_existing_ancestor,
};
use crate::{SandboxDenial, SandboxPolicy};

// WHY: recorded replies are matched by this text, so rewording it orphans every earlier refusal.
pub const HOST_TEMP_MARK: &str =
    "which a fenced run does not write, and no permission answer opens them.";

const HOST_TEMP_ROOTS: [&str; 4] = ["/tmp", "/private/tmp", "/var/tmp", "/private/var/tmp"];

// WHY: matched by structure, not this host's temp directory, because the runner also judges denials
// from remote executors.
pub fn is_host_temp_path(path: &Path) -> bool {
    if !path.is_absolute() {
        return false;
    }
    let normal = lexically_normalize(path);
    let resolved = resolve_through_existing_ancestor(&normal);
    HOST_TEMP_ROOTS
        .iter()
        .map(Path::new)
        .any(|root| normal.starts_with(root) || resolved.starts_with(root))
}

pub fn reported_host_temp_write(line: &str) -> Option<PathBuf> {
    absolute_paths_in(line).find(|path| is_host_temp_path(path))
}

// WHY: the output is the agent's own text: it may choose this refusal over a prompt, but never
// scopes a grant.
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostTempDenial {
    pub writes: Vec<PathBuf>,
    pub denials: Vec<SandboxDenial>,
}

impl HostTempDenial {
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
            readonly_projections: Vec::new(),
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
        let read = SandboxDenial::Path {
            path: PathBuf::from("/tmp/x"),
            operation: Some("file-read-data".into()),
        };
        assert!(host_temp_writes(&fenced, &[read, write_to("/outside/x")], "").is_empty());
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
        assert!(host_temp_writes(&fenced, &[], "wrote /tmp/mine.rs").is_empty());
        assert!(host_temp_writes(
            &fenced,
            &[write_to("/outside/x")],
            "cp: cannot create regular file '/tmp/mine.rs': Permission denied"
        )
        .is_empty());
    }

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
