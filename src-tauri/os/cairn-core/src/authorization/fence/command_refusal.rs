use cairn_common::shell_words::{
    command_for_classification, is_reserved_prefix, strict_simple_commands, Piece, Word,
};

pub(crate) fn denied_command_refusal(command: &str) -> Option<String> {
    let mut subshell_left_worktree: Vec<bool> = Vec::new();
    for piece in strict_simple_commands(&command_for_classification(command))? {
        match piece {
            Piece::Open => subshell_left_worktree.push(false),
            Piece::Close => {
                subshell_left_worktree.pop();
            }
            Piece::Command(words) => match classify(&words) {
                Step::GitWrite(write) if !subshell_left_worktree.contains(&true) => {
                    return Some(write.refusal());
                }
                Step::MayLeaveWorktree => match subshell_left_worktree.last_mut() {
                    Some(left) => *left = true,
                    None => return None,
                },
                Step::Unreadable => return None,
                Step::GitWrite(_) | Step::Other => {}
            },
        }
    }
    None
}

pub(crate) fn reported_git_write_refusal(reported: &str) -> Option<String> {
    reported_paths(reported)
        .any(is_git_internal_write)
        .then(|| git_internal_write_text(REPORTED_OPENING))
}

pub(crate) fn recovered_git_write_refusal(path: &std::path::Path) -> Option<String> {
    path.to_str()
        .is_some_and(is_git_internal_write)
        .then(|| git_internal_write_text(RECORDED_OPENING))
}

pub(crate) fn is_git_internal_write(path: &str) -> bool {
    let drive = path.as_bytes();
    let absolute = path.starts_with('/')
        || (drive.len() > 2
            && drive[0].is_ascii_alphabetic()
            && drive[1] == b':'
            && matches!(drive[2], b'/' | b'\\'));
    if !absolute {
        return false;
    }
    let parts: Vec<&str> = path.split(['/', '\\']).collect();
    parts.iter().enumerate().any(|(at, part)| {
        part.ends_with(".git")
            && match &parts[at + 1..] {
                ["worktrees", name, record @ ..] if is_name(name) => {
                    matches!(
                        record,
                        ["index.lock" | "HEAD.lock" | "ORIG_HEAD.lock" | "FETCH_HEAD"]
                    ) || is_ref_record(record)
                }
                ["packed-refs.lock" | "FETCH_HEAD"] => true,
                shared => is_ref_record(shared),
            }
    })
}

fn is_ref_record(record: &[&str]) -> bool {
    matches!(record, ["refs" | "logs", rest @ ..] if !rest.is_empty() && rest.iter().all(|part| is_name(part)))
}

fn is_name(part: &str) -> bool {
    !part.is_empty() && part != "." && part != ".."
}

fn reported_paths(line: &str) -> impl Iterator<Item = &str> {
    let quoted = ['\'', '"']
        .into_iter()
        .flat_map(move |quote| line.split(quote).skip(1).step_by(2));
    let bare = line
        .split_whitespace()
        .map(|word| word.trim_matches(['\'', '"', '`', ':', ',', ';']));
    quoted.chain(bare)
}

const REPORTED_OPENING: &str = "This item's own output reports that the sandbox denied a write to git's staging records or refs. That report is unverified, since the item wrote it; the usual cause is a git call made from an inline interpreter or a script, where the command text does not show it.";

const RECORDED_OPENING: &str = "The sandbox recorded that it denied this item a write to git's staging records or refs. The command text does not show a git call, so the usual cause is one made from an inline interpreter or a script.";

fn git_internal_write_text(opening: &str) -> String {
    format!(
        "{opening} Those records live outside your working directory, so the sandbox blocks every write to them, and {COMMIT_IS_DERIVED} {CAIRN_OWNS_THE_BRANCH} The route is `commit_msg` on the `run` or `write` that makes the change: it stages and commits your working tree for you. {MV_ROUTE} {RM_ROUTE} Then run the item again without its git writes; anything before them may already have run."
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Writes {
    Index,
    Refs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct GitWrite {
    subcommand: &'static str,
    writes: Writes,
    route: &'static str,
}

const COMMIT_IS_DERIVED: &str = "approving it would not help: when a batch carries a `commit_msg`, Cairn commits your working tree exactly as it stands and ignores anything staged or committed by hand.";

const CAIRN_OWNS_THE_BRANCH: &str = "Cairn owns your branch: it brings an advanced base into your work itself and tells you when it does, so there is nothing to fetch, merge, or rebase by hand.";

const MV_ROUTE: &str = "Move files with plain `mv` instead; git recognizes a rename from the file's content when the change is committed.";

const RM_ROUTE: &str = "Delete files with plain `rm` instead (`rm -r` for a directory); a deletion is committed like any other change.";

const RESTORE_ROUTE: &str = "To put a file back the way a revision has it, write it from that revision: `git show <rev>:<path> > <path>`. To look at another branch without changing anything, `read` `file:<path>?branch=<name>`.";

const BRANCH_ROUTE: &str = "To look at another branch without changing anything, `read` `file:<path>?branch=<name>`. If an advance of your base left conflicts, open `cairn:~/rebase`, commit the merged files, and then request the replay there, because only the replay moves your branch onto the base. The git-workflow skill (cairn://skills/git-workflow) covers both.";

const GIT_WRITES: &[GitWrite] = &[
    GitWrite {
        subcommand: "add",
        writes: Writes::Index,
        route: "There is nothing to add: every change in your working tree is committed for you.",
    },
    GitWrite {
        subcommand: "mv",
        writes: Writes::Index,
        route: MV_ROUTE,
    },
    GitWrite {
        subcommand: "rm",
        writes: Writes::Index,
        route: RM_ROUTE,
    },
    GitWrite {
        subcommand: "commit",
        writes: Writes::Index,
        route: "The batch's `commit_msg` is the commit, so put the message there instead.",
    },
    GitWrite {
        subcommand: "restore",
        writes: Writes::Index,
        route: RESTORE_ROUTE,
    },
    GitWrite {
        subcommand: "checkout",
        writes: Writes::Index,
        route: RESTORE_ROUTE,
    },
    GitWrite {
        subcommand: "reset",
        writes: Writes::Index,
        route: "Nothing staged needs undoing. To put a file back the way a revision has it: `git show <rev>:<path> > <path>`.",
    },
    GitWrite {
        subcommand: "stash",
        writes: Writes::Index,
        route: "To set changes aside, save them as a patch with `git diff > \"$TMPDIR/changes.patch\"` and bring them back with `git apply \"$TMPDIR/changes.patch\"`.",
    },
    GitWrite {
        subcommand: "cherry-pick",
        writes: Writes::Index,
        route: "To bring in a commit's change, apply it to the working tree: `git show <commit> | git apply`.",
    },
    GitWrite {
        subcommand: "revert",
        writes: Writes::Index,
        route: "To undo a commit's change, reverse it in the working tree: `git show <commit> | git apply -R`.",
    },
    GitWrite {
        subcommand: "apply",
        writes: Writes::Index,
        route: "Leave out the index option: plain `git apply` changes the working tree, which is everything the commit needs.",
    },
    GitWrite {
        subcommand: "fetch",
        writes: Writes::Refs,
        route: BRANCH_ROUTE,
    },
    GitWrite {
        subcommand: "pull",
        writes: Writes::Refs,
        route: BRANCH_ROUTE,
    },
    GitWrite {
        subcommand: "merge",
        writes: Writes::Refs,
        route: BRANCH_ROUTE,
    },
    GitWrite {
        subcommand: "rebase",
        writes: Writes::Refs,
        route: BRANCH_ROUTE,
    },
    GitWrite {
        subcommand: "switch",
        writes: Writes::Refs,
        route: BRANCH_ROUTE,
    },
];

impl GitWrite {
    fn recognize(subcommand: &str, args: &[Word]) -> Option<GitWrite> {
        let entry = GIT_WRITES
            .iter()
            .find(|entry| entry.subcommand == subcommand)?;
        let has = |flag: &str| args.iter().any(|arg| arg.text == flag);
        let writes = match subcommand {
            "apply" => has("--index") || has("--cached") || has("-3") || has("--3way"),
            // WHY: untracking a file while keeping it has no working-tree route.
            "rm" => !has("--cached"),
            "checkout" => !args.is_empty(),
            "stash" => !matches!(
                args.first().map(|arg| arg.text.as_str()),
                Some("list" | "show")
            ),
            _ => true,
        };
        writes.then_some(*entry)
    }

    fn refusal(&self) -> String {
        let sub = self.subcommand;
        let why = match self.writes {
            Writes::Index => format!(
                "This command runs `git {sub}`, which writes git's own staging records. Those live outside your working directory, so the sandbox blocked that step, and {COMMIT_IS_DERIVED}"
            ),
            Writes::Refs => format!(
                "This command runs `git {sub}`, which moves branches or fetches history into the repository outside your working directory, so the sandbox blocked that step. {CAIRN_OWNS_THE_BRANCH}"
            ),
        };
        format!(
            "{why} {} Then run the command again without the `git {sub}` step; anything before it in the command may already have run.",
            self.route
        )
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Step {
    GitWrite(GitWrite),
    MayLeaveWorktree,
    Unreadable,
    Other,
}

fn skip_options(words: &[Word]) -> &[Word] {
    let options = words
        .iter()
        .take_while(|word| word.text.starts_with('-'))
        .count();
    &words[options..]
}

fn classify(words: &[Word]) -> Step {
    let mut rest = words;
    loop {
        while let Some((first, tail)) = rest.split_first() {
            if !is_reserved_prefix(first) {
                break;
            }
            rest = if first.text == "time" {
                skip_options(tail)
            } else {
                tail
            };
        }
        while let Some(name) = rest.first().and_then(|word| assignment_name(&word.text)) {
            if name.starts_with("GIT_") {
                return Step::MayLeaveWorktree;
            }
            rest = &rest[1..];
        }
        let Some((program, args)) = rest.split_first() else {
            return Step::Other;
        };
        if program.substituted {
            return Step::Unreadable;
        }
        return match program.text.as_str() {
            "builtin" | "command" => {
                rest = skip_options(args);
                continue;
            }
            // WHY: the shared splitter reads a `case` pattern's `)` as closing a subshell.
            "case" if program.plain => Step::Unreadable,
            "cd" | "pushd" => match args {
                [dir] if !dir.substituted && stays_inside(&dir.text) => Step::Other,
                _ => Step::MayLeaveWorktree,
            },
            "popd" | "eval" | "source" | "." => Step::MayLeaveWorktree,
            "export" if args.iter().any(|arg| arg.text.starts_with("GIT_")) => {
                Step::MayLeaveWorktree
            }
            "git" => match args.split_first() {
                Some((subcommand, args)) => {
                    GitWrite::recognize(&subcommand.text, args).map_or(Step::Other, Step::GitWrite)
                }
                None => Step::Other,
            },
            _ => Step::Other,
        };
    }
}

fn assignment_name(word: &str) -> Option<&str> {
    let (name, _) = word.split_once('=')?;
    let mut chars = name.chars();
    let first = chars.next()?;
    ((first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_'))
    .then_some(name)
}

fn stays_inside(dir: &str) -> bool {
    !dir.is_empty()
        && !dir.starts_with(['/', '~', '-'])
        && !dir.contains(['$', '{'])
        && !dir.split('/').any(|part| part == "..")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused_for(command: &str) -> Option<&'static str> {
        denied_command_refusal(command).map(|refusal| {
            GIT_WRITES
                .iter()
                .find(|entry| refusal.contains(&format!("runs `git {}`", entry.subcommand)))
                .expect("a refusal names its subcommand")
                .subcommand
        })
    }

    #[test]
    fn recorded_specimens_are_recognized() {
        for (command, subcommand) in [
            ("git mv src-tauri/cairn-executor src-tauri/cairn-exec", "mv"),
            ("git rm -rq preview && git status --short", "rm"),
            (
                "git cherry-pick --no-commit 0bef5e4fbf 2421bf9c38 && git status --short | wc -l",
                "cherry-pick",
            ),
            (
                "set -e\nFILES=$X\ngit checkout 950d5622d94e -- $FILES\ngit status --short",
                "checkout",
            ),
            (
                "git fetch -q origin main 2>&1 | tail -2; git log --oneline -1 origin/main",
                "fetch",
            ),
            (
                "set -e; P=$TMPDIR/resolve3.patch; git apply --binary $P; git add -A; git write-tree; git reset -q",
                "add",
            ),
            (" git rm -q crates/tm-oracle/tests/face_down.rs && git status --short | head", "rm"),
            ("git commit -qm wip", "commit"),
            ("git stash", "stash"),
            ("sh -c 'git mv a b'", "mv"),
            ("bash -c \"git add .\"", "add"),
            (" bash -lc 'cd docs && git rm -q old.md'", "rm"),
            (
                "git diff --binary 0fe4e354 12deb8e7 | git apply --index && git diff --cached --stat | tail -1 && test -z \"$(git diff HEAD 12deb8e7 --stat)\" && echo tree-equals-main",
                "apply",
            ),
            (
                "set -e; D=$(ls -d $TMPDIR/plexmono-dl.* 2>/dev/null | head -1); if [ -z \"$D\" ] || [ ! -d \"$D/x/ibm-plex-mono\" ]; then D=$(mktemp -d \"$TMPDIR/plexmono-dl.XXXXXX\"); (cd $D && curl -sfL -o ibm-plex-mono.zip 'https://github.com/IBM/plex/releases/download/%40ibm%2Fplex-mono%402.5.0/ibm-plex-mono.zip' && mkdir x && cd x && unzip -q ../ibm-plex-mono.zip); fi; echo \"$(sha256sum $D/ibm-plex-mono.zip)\"; [ \"$(sha256sum $D/ibm-plex-mono.zip | cut -d' ' -f1)\" = 6d23f01257663d8cc49a0d64c22ced630b79e0e2a0ac08a0da86e9a38bbc481c ]; B=$D/x/ibm-plex-mono; for s in Regular Bold Italic BoldItalic; do cp $B/fonts/complete/woff2/IBMPlexMono-$s.woff2 packages/tokens/fonts/; done; cp $B/LICENSE.txt packages/tokens/fonts/IBMPlexMono-OFL.txt; git rm -q src/assets/fonts/BerkeleyMono-*.woff2; ls src/assets/fonts 2>/dev/null || echo 'src/assets/fonts gone'; cd packages/tokens/fonts; for f in IBMPlexMono-*; do printf '%s %s magic=%s ' $f $(stat -c%s $f) \"$(head -c4 $f)\"; sha256sum $f | cut -d' ' -f1; done",
                "rm",
            ),
        ] {
            assert_eq!(refused_for(command), Some(subcommand), "{command}");
        }
    }

    #[test]
    fn read_only_git_and_route_less_forms_fall_through() {
        for command in [
            "git status --short",
            "git show abc123 | git apply",
            "git rm --cached secrets.env",
            "git stash list",
            "git checkout",
            "git merge-base --is-ancestor origin/main HEAD",
            "git",
        ] {
            assert_eq!(refused_for(command), None, "{command}");
        }
    }

    #[test]
    fn unreadable_shapes_fall_through() {
        for command in [
            "sh -c 'git mv \"$1\" b' _ a",
            "bash -c 'git add .' && true",
            "bash -c \"git add $X\"",
            "g mv a b",
            "echo $(git add .)",
            "echo `git add .`",
            "python3 - <<'EOF'\ngit add .\nEOF",
            "diff <(git show HEAD:a) a",
            "git -C $TMPDIR/scratch add .",
            "GIT_INDEX_FILE=$TMPDIR/index git add .",
            "export GIT_DIR=$TMPDIR/repo.git; git add .",
            // host-default-branch: a command string the fence classifies, never run.
            "cd $TMPDIR/scratch && git init -q && git add . && git commit -qm x",
            "cd /tmp/repo && git mv a b",
            "cd ../.. && git add .",
            "cd ~ && git add .",
            "cd && git add .",
            "sed -i 's/git mv a b/x/' notes.md",
            "git add 'unterminated",
            "ls # git add .",
            "$(echo git) add .",
            "`which git` add .",
            "cd $(mktemp -d) && git add .",
            "cd `mktemp -d` && git add .",
            "git add $(foo",
            "(cd /tmp/repo && git add .)",
            "(cd /tmp/repo; (git add .))",
            "{ cd /tmp/repo; }; git add .",
            "if true; then cd /tmp/repo; fi; git add .",
            "time -p cd /tmp/repo; git add .",
            "builtin cd /tmp/repo; git add .",
            "source env.sh; git add .",
            "case $x in a) git add .;; esac",
            "A=(git add .)",
            "f () { git add .; }",
            "git add .)",
            "(git add .",
            "echo $(cat <<EOF\nx\nEOF\n); git add .",
            "echo $(diff <(ls) a); git add .",
        ] {
            assert_eq!(refused_for(command), None, "{command}");
        }
    }

    #[test]
    fn substitutions_and_subshells_do_not_hide_a_writer() {
        for (command, subcommand) in [
            ("(cd /tmp/repo && make); git add x", "add"),
            ("X=$(date); git mv a b", "mv"),
            ("git rm -q \"$(ls old)\"", "rm"),
            (
                "if [ -n \"$(git status --short)\" ]; then git stash; fi",
                "stash",
            ),
            ("N=$((1 + (2 * 3))); git add x", "add"),
            ("echo \"$(echo ')' \"(\")\"; git add x", "add"),
            ("X=`date`; git add x", "add"),
            ("echo $(cd /tmp/repo; pwd); git add x", "add"),
            ("{ cd docs; }; git rm old.md", "rm"),
            ("command git add x", "add"),
            ("while false; do :; done; git add x", "add"),
        ] {
            assert_eq!(refused_for(command), Some(subcommand), "{command}");
        }
    }

    #[test]
    fn a_writer_after_a_harmless_relative_cd_is_recognized() {
        assert_eq!(
            refused_for("cd ui/src && git mv table.ts games.ts && sed -i 's#a#b#' store.ts"),
            Some("mv")
        );
        assert_eq!(refused_for("git add x 2>&1 | tail -3"), Some("add"));
        assert_eq!(refused_for("(cd docs && git rm -q old.md)"), Some("rm"));
    }

    const SPECIMEN: &str = "fatal: Unable to create '/home/dev/.cairn-exec/managed-objects/e2e056b6025ecec5f1bbfb1d6fc1026e8a3b75fa93873322d535a125c6742df7/repository.git/worktrees/slot-6/index.lock': Permission denied";

    #[test]
    fn git_internal_writes_are_recognized_by_structure() {
        for path in [
            "/home/dev/.cairn-exec/managed-objects/k/repository.git/worktrees/slot-6/index.lock",
            "/home/dev/.cairn-exec/managed-objects/k/repository.git/worktrees/slot-6/logs/HEAD",
            "/home/dev/.cairn-exec/managed-objects/k/repository.git/refs/heads/agent/x.lock",
            "/home/dev/.cairn-exec/managed-objects/k/repository.git/packed-refs.lock",
            "/Users/dev/projects/app/.git/logs/refs/heads/main",
            "C:\\cairn\\repository.git\\worktrees\\slot-2\\index.lock",
            "/Users/mitch/projects/cairn/.git/worktrees/slot-669/FETCH_HEAD",
            "/home/dev/repository.git/FETCH_HEAD",
        ] {
            assert!(is_git_internal_write(path), "{path}");
        }
        for path in [
            "/home/dev/project/build/index.lock",
            "/home/dev/project.git.bak/worktrees/x/index.lock",
            "/home/dev/repository.git/objects/ab/cdef",
            "/home/dev/project/.git/index.lock",
            "/home/dev/repository.git/worktrees/index.lock",
            "/home/dev/repository.git/refs",
            "/home/dev/repository.git/refs/../../etc/passwd",
            "repository.git/worktrees/slot-6/index.lock",
            "/x/FETCH_HEAD",
        ] {
            assert!(!is_git_internal_write(path), "{path}");
        }
    }

    #[test]
    fn a_reported_git_internal_write_is_refused_with_the_shared_route() {
        for line in [
            SPECIMEN,
            "error: cannot lock ref 'refs/heads/main': Unable to create '/r/repository.git/refs/heads/main.lock': Permission denied",
            "open /r/repository.git/worktrees/slot-1/index.lock: permission denied",
            "PermissionError: [Errno 13] Permission denied: \"/r/.git/worktrees/w/HEAD.lock\"",
        ] {
            reported_git_write_refusal(line).unwrap_or_else(|| panic!("{line}"));
        }
    }
}
