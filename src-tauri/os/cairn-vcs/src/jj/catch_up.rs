use super::*;
use std::collections::BTreeSet;
use std::path::Path;

pub const MERGE_CATCH_UP_REFUSAL: &str = "catch-up refused:";

pub const MERGE_CATCH_UP_REFUSED: &str = "merge_catch_up_refused";

pub fn catch_up_merge_message(target_name: &str, dest_commit: &str, branch: &str) -> String {
    let short: String = dest_commit.chars().take(12).collect();
    format!("Merge {target_name}@{short} into {branch} (catch-up by merge)")
}

fn revset_commit_ids(jj: &JjEnv, store: &Path, revset: &str) -> Result<Vec<String>, String> {
    Ok(jj
        .run(
            store,
            &[
                "log",
                "-r",
                revset,
                "--no-graph",
                "--ignore-working-copy",
                "-T",
                "commit_id ++ \"\\n\"",
            ],
            "jj log (catch-up merge revset)",
        )?
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(ToOwned::to_owned)
        .collect())
}

pub fn merge_bases(jj: &JjEnv, store: &Path, a: &str, b: &str) -> Result<Vec<String>, String> {
    revset_commit_ids(jj, store, &format!("heads(::({a}) & ::({b}))"))
}

pub fn ambiguous_merge_base_refusal(branch: &str, dest: &str, bases: &[String]) -> String {
    if bases.is_empty() {
        return format!(
            "{MERGE_CATCH_UP_REFUSAL} `{branch}` and {dest} share no merge base, so they cannot \
             be merged. The branch was left untouched."
        );
    }
    format!(
        "{MERGE_CATCH_UP_REFUSAL} `{branch}` and {dest} share {} merge bases ({}); one merge \
         would be ambiguous. The branch was left untouched. Resolve the merge by hand against the \
         base you intend and import it with `fast-forward-from-origin`, or clear the branch's \
         catch-up mode.",
        bases.len(),
        bases.join(", ")
    )
}

fn changed_paths(jj: &JjEnv, store: &Path, from: &str, to: &str) -> BTreeSet<String> {
    diff_name_status(jj, store, from, to)
        .into_iter()
        .map(|(_, path)| path)
        .collect()
}

pub fn base_side_paths(jj: &JjEnv, store: &Path, old_base: &str, new_base: &str) -> Vec<String> {
    changed_paths(jj, store, old_base, new_base)
        .into_iter()
        .collect()
}

pub const INTEGRATES_TRAILER: &str = "Integrates:";

const MIN_RECORDED_ID: usize = 7;

pub fn recorded_integrations(description: &str) -> Vec<&str> {
    description
        .lines()
        .filter_map(|line| line.trim().strip_prefix(INTEGRATES_TRAILER))
        .filter_map(|value| value.split_whitespace().next())
        .filter(|value| {
            (MIN_RECORDED_ID..=64).contains(&value.len())
                && value.bytes().all(|byte| byte.is_ascii_hexdigit())
        })
        .collect()
}

pub fn with_integration_trailers(description: &str, commits: &[String]) -> String {
    let recorded = recorded_integrations(description);
    let missing: Vec<_> = commits
        .iter()
        .filter(|commit| {
            !recorded.iter().any(|written| {
                commit
                    .to_ascii_lowercase()
                    .starts_with(&written.to_ascii_lowercase())
            })
        })
        .map(|commit| format!("{INTEGRATES_TRAILER} {commit}"))
        .collect();
    if missing.is_empty() {
        return description.to_string();
    }
    format!("{}\n\n{}", description.trim_end(), missing.join("\n"))
}

#[cfg(test)]
mod tests {
    use super::super::testing::*;
    use super::*;
    use tempfile::TempDir;

    struct Fixture {
        _home: TempDir,
        _proj: TempDir,
        jj: JjEnv,
        store: std::path::PathBuf,
    }

    fn fixture(bin: &str) -> Fixture {
        let home = TempDir::new().unwrap();
        let proj = TempDir::new().unwrap();
        let jj = JjEnv::resolve(bin, home.path());
        let store = home.path().join("jj-stores").join("proj");
        provisioned_project(bin, proj.path(), &store, &[]);
        Fixture {
            _home: home,
            _proj: proj,
            jj,
            store,
        }
    }

    const BRANCH: &str = "agent/cairn-4113-builder-0";

    #[test]
    fn integration_trailers_are_read_and_written_once() {
        let full = "d72474f7a1b2c3d4e5f60718293a4b5c6d7e8f90";
        let description = "Merge main into the cull\n\nIntegrates: d72474f7\n\
                           Integrates: not-a-commit\nIntegrates: abc\n"
            .to_string();
        assert_eq!(recorded_integrations(&description), vec!["d72474f7"]);
        assert_eq!(
            with_integration_trailers(&description, &[full.to_string()]),
            description,
            "an abbreviated record already names the commit"
        );
        let other = "508d95bbb233da0f438e84d643d41491d2e77ff9".to_string();
        assert_eq!(
            with_integration_trailers("Merge main\n", std::slice::from_ref(&other)),
            format!("Merge main\n\n{INTEGRATES_TRAILER} {other}")
        );
    }

    impl Fixture {
        fn commit(&self, parents: &[&str], bookmark: &str, file: &str, content: &str) -> String {
            self.commit_described(
                parents,
                bookmark,
                file,
                content,
                &format!("{bookmark}: {file}"),
            )
        }

        fn commit_described(
            &self,
            parents: &[&str],
            bookmark: &str,
            file: &str,
            content: &str,
            description: &str,
        ) -> String {
            let mut args = vec!["new"];
            args.extend_from_slice(parents);
            self.jj.run(&self.store, &args, "fixture new").unwrap();
            if !file.is_empty() {
                std::fs::write(self.store.join(file), content).unwrap();
            }
            self.jj
                .run(
                    &self.store,
                    &["describe", "-m", description],
                    "fixture describe",
                )
                .unwrap();
            self.jj
                .run(
                    &self.store,
                    &["bookmark", "set", bookmark, "-r", "@", "--allow-backwards"],
                    "fixture bookmark",
                )
                .unwrap();
            self.tip(bookmark)
        }

        fn tip(&self, bookmark: &str) -> String {
            bookmark_commit(&self.jj, &self.store, bookmark).unwrap()
        }

        fn parents(&self, commit: &str) -> Vec<String> {
            self.jj
                .run(
                    &self.store,
                    &[
                        "log",
                        "-r",
                        commit,
                        "--no-graph",
                        "--ignore-working-copy",
                        "-T",
                        "parents.map(|c| c.commit_id()).join(\",\")",
                    ],
                    "fixture parents",
                )
                .unwrap()
                .split(',')
                .map(ToOwned::to_owned)
                .collect()
        }

        fn refused_merge(&self) -> AdvanceComputeError {
            let snapshot = capture_branch_advance(&self.store, BRANCH, "main").unwrap();
            match compute_branch_merge_advance(
                &self.jj,
                snapshot,
                None,
                std::time::Duration::from_secs(30),
            ) {
                Ok(candidate) => panic!("the merge computed {}", candidate.head()),
                Err(error) => error,
            }
        }
    }

    #[test]
    #[serial_test::serial(jj)]
    fn detached_merge_is_hidden_until_cas_install_and_keeps_exact_source_graph() {
        use jj_lib::object_id::ObjectId as _;
        use jj_lib::repo::Repo as _;
        let Some(bin) = jj_bin() else { return };
        let fx = fixture(&bin);
        let source = fx.commit(&["main"], BRANCH, "own.txt", "own\n");
        let dest = fx.commit(&["main"], "main", "base.txt", "base\n");
        export_bookmark_advance_guarded(&fx.jj, &fx.store, true, BRANCH, "fixture export").unwrap();
        let git_dir = git_backend_root(&fx.jj, &fx.store).unwrap();
        let git_tip = || {
            git_stdout(
                &fx.store,
                &[
                    "--git-dir",
                    &git_dir,
                    "rev-parse",
                    &format!("refs/heads/{BRANCH}"),
                ],
            )
        };
        let before = operation_id(&fx.jj, &fx.store).unwrap();
        let snapshot = capture_branch_advance(&fx.store, BRANCH, "main").unwrap();
        let candidate = compute_branch_merge_advance(
            &fx.jj,
            snapshot,
            None,
            std::time::Duration::from_secs(30),
        )
        .unwrap();
        let head = candidate.head();
        let tree = candidate.tree().unwrap();
        assert!(candidate.dropped_commit_ids().is_empty());
        assert_eq!(fx.tip(BRANCH), source);
        assert_eq!(git_tip(), source);
        assert_eq!(operation_id(&fx.jj, &fx.store).unwrap(), before);
        let repo = futures::executor::block_on(crate::load_repo_at_head(&fx.store)).unwrap();
        let object = repo
            .store()
            .get_commit(&jj_lib::backend::CommitId::try_from_hex(&head).unwrap())
            .unwrap();
        assert_eq!(
            object
                .parent_ids()
                .iter()
                .map(|id| id.hex())
                .collect::<Vec<_>>(),
            vec![source.clone(), dest.clone()]
        );
        assert!(
            !repo.index().has_id(object.id()).unwrap(),
            "hidden objects are not published in the live index"
        );
        let local = install_branch_advance_local(&fx.jj, candidate).unwrap();
        assert_eq!(local.tree, tree);
        assert_eq!(fx.tip(BRANCH), head);
        assert_eq!(git_tip(), source, "local acceptance does not export");
        let installed = export_installed_branch_advance(&fx.jj, local);
        assert!(installed.export.is_ok(), "{:?}", installed.export);
        assert_eq!(git_tip(), head);
        assert_eq!(fx.parents(&head), vec![source, dest]);
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_conflicting_merge_names_its_merge_coordinates_and_leaves_the_branch() {
        let Some(bin) = jj_bin() else { return };
        let fx = fixture(&bin);
        let base = fx.tip("main");
        let tip = fx.commit(&["main"], BRANCH, "shared.rs", "BRANCH\n");
        let dest = fx.commit(&["main"], "main", "shared.rs", "MAIN\n");

        let AdvanceComputeError::Conflict(diagnostic) = fx.refused_merge() else {
            panic!("the same-hunk edit conflicts");
        };
        assert_eq!(diagnostic.base.as_deref(), Some(base.as_str()));
        assert_eq!(diagnostic.ours.as_deref(), Some(tip.as_str()));
        assert_eq!(diagnostic.theirs.as_deref(), Some(dest.as_str()));
        assert_eq!(
            diagnostic.conflicting_paths(),
            vec!["shared.rs".to_string()]
        );
        assert_eq!(fx.tip(BRANCH), tip, "the bookmark did not move");
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_branch_that_content_merged_main_catches_up_without_repeating_it() {
        let Some(bin) = jj_bin() else { return };
        let case = content_merge(&bin, false);
        let snapshot = capture_branch_advance(&case.fx.store, BRANCH, "main").unwrap();
        let candidate = compute_branch_merge_advance(
            &case.fx.jj,
            snapshot,
            None,
            std::time::Duration::from_secs(30),
        )
        .unwrap_or_else(|error| panic!("the catch-up merges: {error}"));
        install_branch_advance_local(&case.fx.jj, candidate).unwrap();
        assert_eq!(
            case.branch_file(),
            case.expected,
            "the block once, main's later change, the branch's trim"
        );
        let description = case.branch_description();
        assert!(
            description.contains(&format!("{INTEGRATED_BASE_TRAILER} lib.rs (")),
            "the re-merge is named on the commit: {description}"
        );
    }

    struct ContentMerge {
        fx: Fixture,
        recorded: bool,
        integrated: String,
        block: &'static str,
        expected: String,
    }

    const STRUCT_BLOCK: &str =
        "pub struct Platform {\n    pub name: String,\n    pub os: String,\n    pub arch: String,\n}\n";

    fn content_merge(bin: &str, record: bool) -> ContentMerge {
        let fx = fixture(bin);
        let block = STRUCT_BLOCK;
        fx.commit(&["main"], "main", "revert.txt", "original\n");
        let pad = "fn pad1() {}\nfn pad2() {}\nfn pad3() {}\n";
        let trimmed = "fn trimmed() {\n    assert!(one);\n}\n";
        let full = "fn trimmed() {\n    assert!(one);\n    assert!(two);\n}\n";
        fx.commit(
            &["main"],
            "main",
            "lib.rs",
            &format!("fn a() {{}}\n\n{pad}\n{full}"),
        );
        fx.commit(
            &["main"],
            BRANCH,
            "lib.rs",
            &format!("fn a() {{}}\n\n{pad}\n{trimmed}"),
        );
        fx.commit(&["main"], "main", "revert.txt", "base change\n");
        fx.commit(&[BRANCH], BRANCH, "revert.txt", "base change\n");
        let mut integrated = fx.commit(
            &["main"],
            "main",
            "lib.rs",
            &format!("fn a() {{}}\n\n{pad}\n{block}\n{full}"),
        );
        let description = if record {
            format!("Merge main into the branch\n\n{INTEGRATES_TRAILER} {integrated}")
        } else {
            "Merge main into the branch".to_string()
        };
        fx.commit_described(
            &[BRANCH],
            BRANCH,
            "lib.rs",
            &format!("fn a() {{}}\n\n{pad}\n{trimmed}\n{block}"),
            &description,
        );
        fx.commit(&[BRANCH], BRANCH, "revert.txt", "original\n");
        if record {
            integrated = fx.commit(&["main"], "main", "second.txt", "base addition\n");
            fx.commit_described(
                &[BRANCH],
                BRANCH,
                "second.txt",
                "base addition\n",
                &format!("Integrate the next base\n\n{INTEGRATES_TRAILER} {integrated}"),
            );
        }
        fx.commit(
            &["main"],
            "main",
            "lib.rs",
            &format!("fn a() {{ later(); }}\n\n{pad}\n{block}\n{full}"),
        );
        ContentMerge {
            fx,
            recorded: record,
            integrated,
            block,
            expected: format!("fn a() {{ later(); }}\n\n{pad}\n{trimmed}\n{block}"),
        }
    }

    impl ContentMerge {
        fn branch_file(&self) -> String {
            if self.recorded {
                let reverted = text_at_revision(&self.fx.jj, &self.fx.store, BRANCH, "revert.txt")
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    reverted, "original\n",
                    "an edit made after integration is retained"
                );
            }
            text_at_revision(&self.fx.jj, &self.fx.store, BRANCH, "lib.rs")
                .unwrap()
                .unwrap()
        }

        fn branch_description(&self) -> String {
            self.fx
                .jj
                .run(
                    &self.fx.store,
                    &[
                        "log",
                        "-r",
                        BRANCH,
                        "--no-graph",
                        "--ignore-working-copy",
                        "-T",
                        "description",
                    ],
                    "fixture description",
                )
                .unwrap()
        }
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_recorded_content_merge_is_the_catch_up_merge_base() {
        let Some(bin) = jj_bin() else { return };
        let case = content_merge(&bin, true);
        let snapshot = capture_branch_advance(&case.fx.store, BRANCH, "main").unwrap();
        let candidate = compute_branch_merge_advance(
            &case.fx.jj,
            snapshot,
            None,
            std::time::Duration::from_secs(30),
        )
        .unwrap_or_else(|error| panic!("the catch-up merges: {error}"));
        install_branch_advance_local(&case.fx.jj, candidate).unwrap();

        assert_eq!(
            case.branch_file(),
            case.expected,
            "the struct once, main's later change, the branch's trim"
        );
        let description = case.branch_description();
        assert!(
            description.contains(&format!(
                "{RECORDED_MERGE_BASE_TRAILER} {}",
                case.integrated
            )),
            "the merge names the recorded base it used: {description}"
        );
        assert!(
            !description.contains(INTEGRATED_BASE_TRAILER),
            "the base came from the record, not the content guard: {description}"
        );
    }

    #[test]
    #[serial_test::serial(jj)]
    fn replay_does_not_repeat_what_a_recorded_content_merge_took() {
        let Some(bin) = jj_bin() else { return };
        let replay = |case: &ContentMerge| {
            let snapshot = capture_branch_advance(&case.fx.store, BRANCH, "main").unwrap();
            let candidate = compute_branch_advance(
                &case.fx.jj,
                snapshot,
                None,
                std::time::Duration::from_secs(30),
            )
            .unwrap_or_else(|error| panic!("the replay computes: {error}"));
            install_branch_advance_local(&case.fx.jj, candidate).unwrap();
            case.branch_file()
        };

        let unrecorded = content_merge(&bin, false);
        let repeated = replay(&unrecorded);
        assert_eq!(
            repeated.matches(unrecorded.block).count(),
            2,
            "unrecorded, the replay repeats main's struct, so this fixture exercises it: \
             {repeated}"
        );

        let recorded = content_merge(&bin, true);
        assert_eq!(
            replay(&recorded),
            recorded.expected,
            "the struct once where the branch placed it, main's later change, the trim"
        );
    }

    fn assert_partial_integration_is_refused(merge: bool) {
        let Some(bin) = jj_bin() else { return };
        let fx = fixture(&bin);
        fx.commit(&["main"], "main", "removed.txt", "remove me\n");
        fx.commit(&["main"], "main", "updated.txt", "old\n");
        fx.commit(&["main"], "main", "shared.txt", "fork\n");
        fx.commit(&["main"], BRANCH, "shared.txt", "branch\n");
        fx.commit(&[BRANCH], BRANCH, "own.txt", "branch only\n");
        fx.commit(&["main"], "main", "shared.txt", "main\n");
        fx.commit(&["main"], "main", "updated.txt", "new\n");
        fx.commit(&["main"], "main", "added.txt", "base addition\n");
        fx.jj
            .run(&fx.store, &["new", "main"], "fixture new")
            .unwrap();
        std::fs::remove_file(fx.store.join("removed.txt")).unwrap();
        fx.jj
            .run(
                &fx.store,
                &["bookmark", "set", "main", "-r", "@"],
                "fixture deletion",
            )
            .unwrap();
        let integrated = fx.tip("main");
        let claim = fx.commit_described(
            &[BRANCH],
            BRANCH,
            "shared.txt",
            "branch and main\n",
            &format!("Resolve shared file\n\n{INTEGRATES_TRAILER} {integrated}"),
        );
        let second_base = fx.commit(&["main"], "main", "second.txt", "second base addition\n");
        let second_claim = fx.commit_described(
            &[BRANCH],
            BRANCH,
            "second-own.txt",
            "another branch edit\n",
            &format!("Claim a second partial integration\n\n{INTEGRATES_TRAILER} {second_base}"),
        );
        let before = operation_id(&fx.jj, &fx.store).unwrap();
        let snapshot = capture_branch_advance(&fx.store, BRANCH, "main").unwrap();
        let budget = std::time::Duration::from_secs(30);
        let result = if merge {
            compute_branch_merge_advance(&fx.jj, snapshot, None, budget)
        } else {
            compute_branch_advance(&fx.jj, snapshot, None, budget)
        };
        let error = match result {
            Ok(candidate) => panic!("accepted partial integration as {}", candidate.head()),
            Err(error) => error.to_string(),
        };
        for expected in [
            claim.as_str(),
            &integrated,
            &second_claim,
            &second_base,
            "updated.txt",
            "added.txt",
            "removed.txt",
        ] {
            assert!(error.contains(expected), "missing {expected} in {error}");
        }
        assert_eq!(fx.tip(BRANCH), second_claim);
        assert_eq!(operation_id(&fx.jj, &fx.store).unwrap(), before);
        fx.commit(&["main"], "main", "latest.txt", "later main\n");
        let snapshot = capture_branch_advance(&fx.store, BRANCH, "main")
            .unwrap()
            .with_integration_withdrawal(IntegrationWithdrawal {
                claims: vec![
                    IntegrationClaim {
                        claim,
                        base: integrated,
                    },
                    IntegrationClaim {
                        claim: second_claim.clone(),
                        base: second_base,
                    },
                ],
                expected_head: second_claim.clone(),
            });
        let carry = ResolutionCarry::from_tip(&second_claim, &["shared.txt".to_string()]);
        let recovered = if merge {
            compute_branch_merge_advance(&fx.jj, snapshot, Some(&carry), budget)
        } else {
            compute_branch_advance(&fx.jj, snapshot, Some(&carry), budget)
        }
        .unwrap_or_else(|error| panic!("repair did not compute: {error}"));
        let changed = futures::executor::block_on(recovered.withdrawal_changed_paths()).unwrap();
        assert_eq!(
            changed,
            ["added.txt", "removed.txt", "second.txt", "updated.txt"]
        );
        install_branch_advance_local(&fx.jj, recovered).unwrap();
        for (path, content) in [
            ("shared.txt", Some("branch and main\n")),
            ("own.txt", Some("branch only\n")),
            ("added.txt", Some("base addition\n")),
            ("removed.txt", None),
            ("updated.txt", Some("new\n")),
            ("latest.txt", Some("later main\n")),
            ("second.txt", Some("second base addition\n")),
            ("second-own.txt", Some("another branch edit\n")),
        ] {
            let actual = text_at_revision(&fx.jj, &fx.store, BRANCH, path).unwrap();
            assert_eq!(actual.as_deref(), content, "{path}");
        }
        if merge {
            fx.commit(&["main"], "main", "next.txt", "next\n");
            let snapshot = capture_branch_advance(&fx.store, BRANCH, "main").unwrap();
            compute_branch_merge_advance(&fx.jj, snapshot, None, budget)
                .unwrap_or_else(|error| panic!("withdrawn records became active again: {error}"));
        }
    }

    #[test]
    #[serial_test::serial(jj)]
    fn partial_integration_refuses_replay() {
        assert_partial_integration_is_refused(false);
    }

    #[test]
    #[serial_test::serial(jj)]
    fn partial_integration_refuses_catch_up_merge() {
        assert_partial_integration_is_refused(true);
    }

    #[test]
    #[serial_test::serial(jj)]
    fn flattened_same_commit_revert_is_disclosed_and_can_be_reapplied() {
        let Some(bin) = jj_bin() else { return };
        let fx = fixture(&bin);
        fx.commit(&["main"], "main", "reverted.txt", "original\n");
        let parent = fx.commit(&["main"], BRANCH, "own.txt", "own\n");
        fx.commit(&["main"], "main", "reverted.txt", "base edit\n");
        let integrated = fx.commit(&["main"], "main", "added.txt", "base addition\n");
        let merged = fx.commit(
            &[&parent, &integrated],
            "unflattened",
            "reverted.txt",
            "original\n",
        );
        let git_dir = git_backend_root(&fx.jj, &fx.store).unwrap();
        let extra =
            flattened_merge_parents(std::path::Path::new(&git_dir), &parent, &merged).unwrap();
        assert_eq!(extra.as_slice(), std::slice::from_ref(&integrated));
        let message =
            with_integration_trailers("Integrate main with an intentional revert", &extra);
        let claim =
            fx.commit_described(&[&parent], BRANCH, "added.txt", "base addition\n", &message);
        let tree = |revision: &str| {
            git_stdout(
                &fx.store,
                &[
                    "--git-dir",
                    &git_dir,
                    "rev-parse",
                    &format!("{revision}^{{tree}}"),
                ],
            )
        };
        assert_eq!(
            tree(&merged),
            tree(&claim),
            "flattening preserves the real merge's tree"
        );

        let error = fx.refused_merge();
        let AdvanceComputeError::UnverifiedIntegration(refusal) = error else {
            panic!("the flattening is ambiguous: {error}");
        };
        assert_eq!(refusal.paths, ["reverted.txt"]);
        assert_eq!(fx.tip(BRANCH), claim);
        let snapshot = capture_branch_advance(&fx.store, BRANCH, "main")
            .unwrap()
            .with_integration_withdrawal(IntegrationWithdrawal {
                claims: vec![IntegrationClaim {
                    claim: claim.clone(),
                    base: integrated,
                }],
                expected_head: claim,
            });
        let repaired = compute_branch_merge_advance(
            &fx.jj,
            snapshot,
            None,
            std::time::Duration::from_secs(30),
        )
        .unwrap();
        assert_eq!(
            futures::executor::block_on(repaired.withdrawal_changed_paths()).unwrap(),
            ["reverted.txt"]
        );
        install_branch_advance_local(&fx.jj, repaired).unwrap();
        let read = |name| {
            text_at_revision(&fx.jj, &fx.store, BRANCH, name)
                .unwrap()
                .unwrap()
        };
        assert_eq!(read("reverted.txt"), "base edit\n");
        fx.commit(&[BRANCH], BRANCH, "reverted.txt", "original\n");
        assert_eq!(read("reverted.txt"), "original\n");
        assert_eq!(read("added.txt"), "base addition\n");
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_verified_sibling_record_cannot_move_the_merge_base_behind_the_fork() {
        let Some(bin) = jj_bin() else { return };
        let fx = fixture(&bin);
        fx.commit(&["main"], "main", "f.txt", "one\n");
        let side = fx.commit(&["main"], "side", "side.txt", "side addition\n");
        fx.commit(&["main"], "main", "f.txt", "two\n");
        fx.commit(&["main"], BRANCH, "own.txt", "branch addition\n");
        fx.commit_described(
            &[BRANCH],
            BRANCH,
            "side.txt",
            "side addition\n",
            &format!("Integrate sibling\n\n{INTEGRATES_TRAILER} {side}"),
        );
        fx.commit(&["main", "side"], "main", "", "");
        fx.commit(&["main"], "main", "f.txt", "three\n");
        let snapshot = capture_branch_advance(&fx.store, BRANCH, "main").unwrap();
        let candidate = compute_branch_merge_advance(
            &fx.jj,
            snapshot,
            None,
            std::time::Duration::from_secs(30),
        )
        .unwrap_or_else(|error| panic!("catch-up must retain the graph fork: {error}"));
        install_branch_advance_local(&fx.jj, candidate).unwrap();
        for (path, content) in [
            ("f.txt", "three\n"),
            ("side.txt", "side addition\n"),
            ("own.txt", "branch addition\n"),
        ] {
            let actual = text_at_revision(&fx.jj, &fx.store, BRANCH, path).unwrap();
            assert_eq!(actual.as_deref(), Some(content), "{path}");
        }
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_criss_cross_is_refused_untouched_naming_both_bases() {
        let Some(bin) = jj_bin() else { return };
        let fx = fixture(&bin);
        let a1 = fx.commit(&["main"], "side-a", "a.rs", "a\n");
        let b1 = fx.commit(&["main"], BRANCH, "b.rs", "b\n");
        fx.commit(&[&a1, &b1], "main", "", "");
        let tip = fx.commit(&[&b1, &a1], BRANCH, "", "");

        let AdvanceComputeError::Repository(reason) = fx.refused_merge() else {
            panic!("two merge bases are refused");
        };
        assert_eq!(fx.tip(BRANCH), tip, "nothing moved");
        assert_eq!(
            reconcile_failure_kind(&reason),
            MERGE_CATCH_UP_REFUSED,
            "the refusal is its own failure kind, not a divergence"
        );
        assert!(reconcile_failure_is_permanent(MERGE_CATCH_UP_REFUSED));
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_base_tip_not_yet_imported_is_never_the_destination() {
        let Some(bin) = jj_bin() else { return };
        let fx = fixture(&bin);
        let source = fx.commit(&["main"], BRANCH, "own.txt", "own\n");
        let imported = fx.commit(&["main"], "main", "base.txt", "base\n");
        let git_dir = git_backend_root(&fx.jj, &fx.store).unwrap();
        let git = |args: &[&str]| {
            let mut full = vec![
                "-c",
                "user.name=Upstream",
                "-c",
                "user.email=upstream@example.com",
                "--git-dir",
                &git_dir,
            ];
            full.extend_from_slice(args);
            git_stdout(&fx.store, &full)
        };
        let tree = git(&["rev-parse", &format!("{imported}^{{tree}}")]);
        let pending = git(&[
            "commit-tree",
            &tree,
            "-p",
            &imported,
            "-m",
            "upstream advance",
        ]);
        git(&["update-ref", "refs/heads/main", &pending]);

        let snapshot = capture_branch_advance(&fx.store, BRANCH, "main").unwrap();
        assert_eq!(snapshot.coordinate().head, source);
        assert_eq!(
            snapshot.coordinate().base,
            imported,
            "the destination is the base the store has imported"
        );
        let candidate = compute_branch_merge_advance(
            &fx.jj,
            snapshot,
            None,
            std::time::Duration::from_secs(30),
        )
        .unwrap_or_else(|error| panic!("the in-flight import fails nothing: {error}"));
        assert_eq!(candidate.coordinate().base, imported);
        drop(candidate);

        fx.jj
            .run(&fx.store, &["git", "import"], "fixture import")
            .unwrap();
        let snapshot = capture_branch_advance(&fx.store, BRANCH, "main").unwrap();
        assert_eq!(
            snapshot.coordinate().base,
            pending,
            "once imported, the new tip is the destination"
        );
        compute_branch_merge_advance(&fx.jj, snapshot, None, std::time::Duration::from_secs(30))
            .unwrap_or_else(|error| panic!("the imported tip merges: {error}"));
    }

    #[test]
    #[serial_test::serial(jj)]
    fn detached_merge_refuses_either_moved_coordinate_and_expired_budget() {
        let Some(bin) = jj_bin() else { return };
        for moved in [BRANCH, "main"] {
            let fx = fixture(&bin);
            fx.commit(&["main"], BRANCH, "own.txt", "own\n");
            fx.commit(&["main"], "main", "base.txt", "base\n");
            let snapshot = capture_branch_advance(&fx.store, BRANCH, "main").unwrap();
            assert!(matches!(
                compute_branch_merge_advance(&fx.jj, snapshot, None, std::time::Duration::ZERO),
                Err(AdvanceComputeError::TimedOut)
            ));
            let snapshot = capture_branch_advance(&fx.store, BRANCH, "main").unwrap();
            let candidate = compute_branch_merge_advance(
                &fx.jj,
                snapshot,
                None,
                std::time::Duration::from_secs(30),
            )
            .unwrap();
            fx.commit(&[moved], moved, "later.txt", "later\n");
            let before = operation_id(&fx.jj, &fx.store).unwrap();
            assert!(matches!(
                install_branch_advance_local(&fx.jj, candidate),
                Err(AdvanceInstallError::CoordinatesChanged)
            ));
            assert_eq!(operation_id(&fx.jj, &fx.store).unwrap(), before);
        }
    }
}
