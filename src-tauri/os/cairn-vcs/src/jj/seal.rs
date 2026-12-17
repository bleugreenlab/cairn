use super::*;
use std::path::Path;

use crate::{PublicationIdentity, SealResult};

// WHY: never `git status`, which is non-empty mid-work because the change lives in `@`,
// not in git's HEAD.
pub fn is_working_copy_dirty(jj: &JjEnv, ws: &Path) -> Result<bool, String> {
    Ok(!jj
        .run(ws, &["diff", "--summary"], "jj diff --summary")?
        .is_empty())
}

pub(crate) fn amend_description(read: Result<String, String>) -> (String, Option<String>) {
    match read {
        Ok(description) => {
            let description = description.trim().to_string();
            if description.is_empty() {
                ("amend".to_string(), None)
            } else {
                (description, None)
            }
        }
        Err(error) => (
            "amend".to_string(),
            Some(format!(
                "the previous description could not be read, so `amend` was used: {error}"
            )),
        ),
    }
}

pub fn snapshot_change_id(jj: &JjEnv, ws: &Path) -> Result<String, String> {
    jj.run(
        ws,
        &["log", "-r", "@", "--no-graph", "-T", "change_id.short()"],
        "jj log -r @",
    )
}

pub fn scoped_dirty(jj: &JjEnv, ws: &Path, paths: &[&str]) -> Result<bool, String> {
    if paths.is_empty() {
        return is_working_copy_dirty(jj, ws);
    }
    let mut args: Vec<String> = vec!["diff".into(), "-r".into(), "@".into(), "--summary".into()];
    for path in paths {
        args.push(quote_fileset(path));
    }
    let argref: Vec<&str> = args.iter().map(|s| s.as_str()).collect();
    Ok(!jj
        .run(ws, &argref, "jj diff -r @ --summary (scoped)")?
        .is_empty())
}

fn sealed_commit_probe(jj: &JjEnv, ws: &Path, pre_dirty: bool) -> Result<(String, bool), String> {
    let probe = jj.run(
        ws,
        &[
            "log",
            "-r",
            "@-",
            "--no-graph",
            "-T",
            "commit_id.short() ++ \"|\" ++ if(empty, \"true\", \"false\") ++ \"|\" ++ change_id.short()",
        ],
        "jj sealed commit probe",
    )?;
    let (sha, empty, cid) = parse_sealed_commit_probe(&probe)?;
    if pre_dirty && empty {
        return Ok((sha, true));
    }
    let twins = jj.run(
        ws,
        &[
            "log",
            "-r",
            &format!("change_id({cid})"),
            "--no-graph",
            "-T",
            "commit_id ++ \"\\n\"",
        ],
        "jj seal divergence check",
    )?;
    Ok((
        sha,
        twins.lines().filter(|l| !l.trim().is_empty()).count() > 1,
    ))
}

fn parse_sealed_commit_probe(probe: &str) -> Result<(String, bool, String), String> {
    let mut fields = probe.trim().split('|');
    let sha = fields.next().unwrap_or_default().trim();
    let empty = match fields.next().map(str::trim) {
        Some("true") => true,
        Some("false") => false,
        other => {
            return Err(format!(
                "malformed jj sealed commit probe: invalid empty field {other:?}"
            ))
        }
    };
    let cid = fields.next().unwrap_or_default().trim();
    if sha.is_empty() || cid.is_empty() || fields.next().is_some() {
        return Err(format!("malformed jj sealed commit probe: {probe:?}"));
    }
    Ok((sha.to_string(), empty, cid.to_string()))
}

pub fn seal(
    jj: &JjEnv,
    ws: &Path,
    msg: &str,
    author: Option<&PublicationIdentity>,
) -> Result<SealResult, String> {
    let branch = read_branch_marker(ws);
    seal_paths(jj, ws, msg, author, &[], branch.as_deref())
}

pub fn seal_paths(
    jj: &JjEnv,
    ws: &Path,
    msg: &str,
    author: Option<&PublicationIdentity>,
    paths: &[&str],
    branch: Option<&str>,
) -> Result<SealResult, String> {
    let mut args: Vec<String> = JjEnv::author_args(author);
    let mut amend_note: Option<String> = None;
    if msg == "^" {
        let bookmarks = local_bookmarks_at(jj, ws, "@-");
        let foreign = bookmarks.as_ref().ok().map(|bookmarks| {
            bookmarks
                .iter()
                .filter(|b| branch != Some(b.as_str()))
                .cloned()
                .collect::<Vec<_>>()
        });
        // WHY: squash-rewriting an `@-` another bookmark shares breaks that branch, and a
        // managed workspace's bookmark view may be stale, so only an unmanaged checkout
        // proven unshared amends in place; everything else becomes a child commit.
        let may_rewrite = branch.is_none() && foreign.as_ref().is_some_and(Vec::is_empty);
        if may_rewrite {
            args.extend(["squash".into(), "--use-destination-message".into()]);
            let target = jj
                .run(
                    ws,
                    &[
                        "log",
                        "-r",
                        "@-",
                        "--no-graph",
                        "-T",
                        "commit_id",
                        "--ignore-working-copy",
                    ],
                    "jj amend target",
                )
                .map(|id| id.trim().to_string())
                .unwrap_or_default();
            amend_note = Some(if target.is_empty() {
                "amend rewrote the previous commit in place".to_string()
            } else {
                format!("amend rewrote commit {target} in place")
            });
        } else {
            let (desc, description_note) = amend_description(jj.run(
                ws,
                &[
                    "log",
                    "-r",
                    "@-",
                    "--no-graph",
                    "-T",
                    "description",
                    "--ignore-working-copy",
                ],
                "jj amend-convert description",
            ));
            args.extend(["commit".into(), "-m".into(), desc]);
            let conversion_note = match (bookmarks.as_ref(), foreign.as_ref()) {
                (Err(error), _) => format!(
                    "amend converted to a new commit because sharing could not be checked: {error}"
                ),
                (_, Some(foreign)) if !foreign.is_empty() => format!(
                    "amend converted to a new commit: the previous commit is shared with {}",
                    foreign.join(", ")
                ),
                _ => "amend converted to a new commit because the previous commit was not proven to be owned by this branch".to_string(),
            };
            amend_note = Some(match description_note {
                Some(note) => format!("{conversion_note}; {note}"),
                None => conversion_note,
            });
        }
    } else {
        args.extend(["commit".into(), "-m".into(), msg.into()]);
    }
    for path in paths {
        args.push(quote_fileset(path));
    }
    let argref: Vec<&str> = args.iter().map(|s| s.as_str()).collect();

    // WHY: refuse before `jj commit`: a commit on a stale `@-` lands off the branch, and
    // `jj restore` only resets `@`, so it cannot recover that orphan.
    if let Some(branch) = branch {
        if !seal_is_fast_forward(jj, ws, branch)? {
            // WHY: a conflicted tip is a resolve-at-base flatten whose `@` holds the resolved
            // work and must be preserved, not discarded as stale.
            if branch_has_conflict(jj, ws, branch)? {
                return Err(CONFLICTED_BRANCH_SEAL_MSG.to_string());
            }
            return Err(format!(
                "seal refused: workspace `{branch}` is behind its branch tip — the branch \
                 advanced past this workspace's head, so sealing would create a commit off \
                 `{branch}`. The workspace must be advanced onto the branch tip before sealing."
            ));
        }
    }

    // WHY: measured before committing, so an empty seal (`@` reset under the commit) can be
    // told apart from a legitimately no-op scoped write.
    let pre_dirty = if msg == "^" {
        false
    } else {
        scoped_dirty(jj, ws, paths)?
    };

    // WHY: the probe after the commit can fail, and restoring this operation undoes the
    // seal exactly, amend and squash included.
    let pre_seal_operation = operation_id(jj, ws)?;
    if let Err(error) = jj.run(ws, &argref, "jj commit") {
        if is_jj_timeout_error(&error) {
            let cleanup = jj.cleanup_env();
            operation_id(&cleanup, ws)
                .and_then(|now| {
                    if now == pre_seal_operation {
                        Ok(())
                    } else {
                        restore_operation(&cleanup, ws, &pre_seal_operation)
                    }
                })
                .map_err(|restore| {
                    format!(
                        "{error}\n{}",
                        rollback_incomplete(&format!(
                            "the killed seal could not be proven undone: {restore}"
                        ))
                    )
                })?;
        }
        return Err(error);
    }
    let (sha, lost) = match sealed_commit_probe(jj, ws, pre_dirty) {
        Ok(probe) => probe,
        Err(error) => {
            restore_operation(&jj.cleanup_env(), ws, &pre_seal_operation).map_err(|restore_error| {
                format!(
                    "sealed commit integrity probe failed ({error}); restoring the pre-seal operation also failed ({restore_error})"
                )
            })?;
            return Err(format!(
                "sealed commit integrity probe failed; the pre-seal operation was restored: {error}"
            ));
        }
    };

    // WHY: a concurrent store advance can reset `@` so `jj commit` seals an empty or
    // divergent commit. The bookmark has not moved yet, so abandoning `@-` backs it out.
    if msg != "^" && lost {
        if let Err(e) = jj
            .cleanup_env()
            .run(ws, &["abandon", "@-"], "jj abandon lost seal")
        {
            log::warn!("failed to back out lost-seal commit (still reporting the loss): {e}");
        }
        return Err(LOST_SEAL_MSG.to_string());
    }
    // WHY: landing on `branch` is what the caller asked for, so a failed publish rolls the
    // seal back rather than leave a commit the branch does not carry.
    if let Some(branch) = branch {
        if let Err(error) = publish_sealed_commit(jj, ws, branch) {
            restore_operation(&jj.cleanup_env(), ws, &pre_seal_operation).map_err(|restore_error| format!(
                "commit {sha} was sealed locally but remains unpublished on `{branch}` ({error}); \
                 restoring the pre-seal operation also failed ({restore_error}) — this workspace now \
                 carries a commit its branch does not"
            ))?;
            return Err(format!(
                "commit {sha} was sealed locally but remains unpublished on `{branch}`, so the seal \
                 was rolled back: {error}"
            ));
        }
    }
    Ok(SealResult { sha, amend_note })
}

fn seal_is_fast_forward(jj: &JjEnv, ws: &Path, branch: &str) -> Result<bool, String> {
    let Some(bookmark) = bookmark_commit(jj, ws, branch) else {
        return Ok(true);
    };
    let hit = jj.run(
        ws,
        &[
            "log",
            "-r",
            &format!("({bookmark}) & ::@"),
            "--no-graph",
            "-T",
            "commit_id",
        ],
        "jj seal fast-forward precheck",
    )?;
    Ok(!hit.is_empty())
}

fn publish_sealed_commit(jj: &JjEnv, ws: &Path, branch: &str) -> Result<(), String> {
    jj.run(
        ws,
        &["bookmark", "set", branch, "-r", "@-"],
        "jj bookmark set",
    )?;
    export_bookmark_advance(jj, ws, false, branch, "jj git export")
}

pub fn discard(jj: &JjEnv, ws: &Path) -> Result<(), String> {
    match jj.run(ws, &["restore"], "jj restore") {
        Ok(_) => Ok(()),
        Err(stale) if is_stale_error(&stale) => {
            update_stale(jj, ws)?;
            // WHY: `is_stale_error` also matches the seal's "behind its branch tip", where
            // update-stale changes nothing, so this restore's result is the verdict.
            jj.run(ws, &["restore"], "jj restore (post update-stale)")
                .map(|_| ())
                .map_err(|retry| {
                    format!(
                        "the working copy was stale ({stale}) and remained unreconciled after \
                         `jj workspace update-stale`: {retry}"
                    )
                })
        }
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod probe_tests {
    use super::parse_sealed_commit_probe;

    #[test]
    fn malformed_sealed_commit_probe_is_rejected() {
        for malformed in [
            "sha|maybe|change",
            "sha|true|",
            "|false|change",
            "sha|false|change|extra",
        ] {
            assert!(
                parse_sealed_commit_probe(malformed).is_err(),
                "accepted {malformed:?}"
            );
        }
        assert_eq!(
            parse_sealed_commit_probe("abc|false|def").unwrap(),
            ("abc".into(), false, "def".into())
        );
    }
}
