use std::path::Path;

use jj_lib::backend::CommitId;
use jj_lib::commit::Commit;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo::Repo;

use super::{JjEnv, JJ_DEFAULT_TIMEOUT};

const PREFIX: &str = "refs/cairn/landed/";
const LINK_LIMIT: usize = 2048;

fn link_ref(merged: &str) -> String {
    format!("{PREFIX}{merged}")
}

fn git(jj: &JjEnv, repo: &Path, args: &[&str], what: &str) -> Result<String, String> {
    let output = jj.command_output(
        cairn_platform::env::git().args(args).current_dir(repo),
        JJ_DEFAULT_TIMEOUT,
        what,
    )?;
    if !output.status.success() {
        return Err(format!(
            "{what}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn backing(store: &Path) -> Result<std::path::PathBuf, String> {
    super::export::resolve_backing_checkout(store)
        .ok_or_else(|| format!("no backing checkout resolved for {}", store.display()))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitCommitShape {
    pub tree: String,
    pub parents: Vec<String>,
}

// WHY: a fetched commit is absent from the store's index until a bookmark takes it, so a jj
// revision naming it does not resolve yet.
pub fn git_commit_shape(jj: &JjEnv, store: &Path, commit: &str) -> Result<GitCommitShape, String> {
    let shape = git(
        jj,
        &backing(store)?,
        &["show", "-s", "--format=%T %P", commit],
        "git show (commit shape)",
    )?;
    let mut fields = shape.split_whitespace().map(str::to_string);
    Ok(GitCommitShape {
        tree: fields
            .next()
            .ok_or_else(|| format!("git names no tree for {commit}"))?,
        parents: fields.collect(),
    })
}

// WHY: a squash GitHub writes carries no predecessor receipts, so work cut from the landed branch
// could not tell its landed commits from its own. The link lends it the receipts of the local
// squash that was validated for the same parent and tree.
pub fn link_landed_receipts(
    jj: &JjEnv,
    store: &Path,
    merged: &str,
    validated: &str,
) -> Result<bool, String> {
    if merged == validated {
        return Ok(false);
    }
    let repo = backing(store)?;
    if git_commit_shape(jj, store, merged)? != git_commit_shape(jj, store, validated)? {
        return Ok(false);
    }
    git(
        jj,
        &repo,
        &["update-ref", &link_ref(merged), validated],
        "git update-ref (landed receipt)",
    )?;
    Ok(true)
}

pub fn has_landed_receipts(jj: &JjEnv, store: &Path, merged: &str) -> Result<bool, String> {
    git(
        jj,
        &backing(store)?,
        &["for-each-ref", "--format=%(refname)", &link_ref(merged)],
        "git for-each-ref (landed receipt)",
    )
    .map(|found| !found.is_empty())
}

pub fn first_commit_above(
    jj: &JjEnv,
    store: &Path,
    base: &str,
    tip: &str,
) -> Result<Option<String>, String> {
    let above = git(
        jj,
        &backing(store)?,
        &[
            "rev-list",
            "--first-parent",
            "--ancestry-path",
            "--reverse",
            &format!("{base}..{tip}"),
        ],
        "git rev-list (first commit above a base)",
    )?;
    Ok(above.lines().next().map(str::to_string))
}

pub fn prune_landed_receipts(jj: &JjEnv, store: &Path) -> Result<usize, String> {
    let repo = backing(store)?;
    let links = git(
        jj,
        &repo,
        &[
            "for-each-ref",
            "--sort=-committerdate",
            "--format=%(refname)",
            PREFIX,
        ],
        "git for-each-ref (landed receipts)",
    )?;
    let links: Vec<&str> = links.lines().collect();
    if links.is_empty() {
        return Ok(0);
    }
    let heads = git(
        jj,
        &repo,
        &["for-each-ref", "--format=%(objectname)", "refs/heads/"],
        "git for-each-ref (branches)",
    )?;
    let mut shared = vec!["merge-base", "--octopus"];
    shared.extend(heads.lines());
    // WHY: branches with no common history leave nothing provably unneeded; only the cap applies.
    let shared = git(jj, &repo, &shared, "git merge-base (landed receipts)").ok();
    let mut pruned = 0;
    for (index, link) in links.iter().enumerate() {
        let merged = link.trim_start_matches(PREFIX);
        let every_branch_holds_it = shared.as_deref().is_some_and(|shared| {
            git(
                jj,
                &repo,
                &["merge-base", "--is-ancestor", merged, shared],
                "git merge-base --is-ancestor (landed receipts)",
            )
            .is_ok()
        });
        if index >= LINK_LIMIT || every_branch_holds_it {
            git(
                jj,
                &repo,
                &["update-ref", "-d", link],
                "git update-ref -d (landed receipt)",
            )?;
            pruned += 1;
        }
    }
    Ok(pruned)
}

pub(super) fn receipts_of(
    repo: &dyn Repo,
    commit: &Commit,
) -> Result<Vec<CommitId>, jj_lib::backend::BackendError> {
    let own = &commit.store_commit().predecessors;
    if !own.is_empty() {
        return Ok(own.clone());
    }
    let Ok(git) = jj_lib::git::get_git_repo(repo.store()) else {
        return Ok(Vec::new());
    };
    let link = link_ref(&commit.id().hex());
    let validated = match git.try_find_reference(link.as_str()) {
        Ok(Some(reference)) => reference
            .try_id()
            .and_then(|id| CommitId::try_from_hex(id.detach().to_string())),
        Ok(None) => None,
        Err(error) => {
            log::warn!("landed receipt {link} is unreadable: {error}");
            None
        }
    };
    let Some(validated) = validated else {
        return Ok(Vec::new());
    };
    let validated = match repo.store().get_commit(&validated) {
        Ok(validated) => validated,
        Err(jj_lib::backend::BackendError::ObjectNotFound { .. }) => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let same_landing = commit.parent_ids().len() == 1
        && commit.parent_ids() == validated.parent_ids()
        && commit.tree_ids() == validated.tree_ids();
    Ok(if same_landing {
        validated.store_commit().predecessors.clone()
    } else {
        Vec::new()
    })
}
