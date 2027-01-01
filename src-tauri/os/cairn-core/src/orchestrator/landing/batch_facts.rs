use std::collections::BTreeSet;

use cairn_common::path_kind::is_lockfile;
use cairn_core_base::jj::{self, StoreGit};
use cairn_core_base::project_source_context::ProjectSourceContext;

use super::batch_seal::{base_tip, SealRules};
use super::request_branch::project_store;
use crate::orchestrator::Orchestrator;

const ATTRIBUTE_PATHS_PER_CALL: usize = 500;
const MANIFESTS: [&str; 2] = ["Cargo.toml", "package.json"];

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PullFacts {
    pub lines: u64,
    pub areas: BTreeSet<String>,
}

pub async fn target_tip(
    orch: &Orchestrator,
    project_id: &str,
    target: &str,
) -> Result<String, String> {
    let (_, store) = project_store(orch, project_id).await?;
    let jj = jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let target = target.to_owned();
    tokio::task::spawn_blocking(move || base_tip(&jj, &store, &target))
        .await
        .map_err(|error| format!("reading the base failed: {error}"))?
}

pub async fn fork_point(
    orch: &Orchestrator,
    project_id: &str,
    head: &str,
    target: &str,
) -> Result<Option<String>, String> {
    let (_, store) = project_store(orch, project_id).await?;
    let (head, target) = (head.to_owned(), target.to_owned());
    tokio::task::spawn_blocking(move || {
        let _lease = jj::StoreObjectLease::for_store(&store)?;
        let fork = StoreGit::of(&store)?.merge_base(&head, &target)?;
        Ok(fork.filter(|fork| *fork != head))
    })
    .await
    .map_err(|error| format!("reading where a batch starts failed: {error}"))?
}

pub async fn pull_facts(
    orch: &Orchestrator,
    project_id: &str,
    base: &str,
    head: &str,
) -> Result<PullFacts, String> {
    let (db, store) = project_store(orch, project_id).await?;
    let config = ProjectSourceContext::load_in(&db, &orch.config_dir, project_id).await?;
    let jj = jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let (base, head) = (base.to_owned(), head.to_owned());
    tokio::task::spawn_blocking(move || {
        let changes = jj::logical_changed_files(&jj, &store, &base, &head)?;
        let git = StoreGit::of(&store)?;
        let rules = SealRules::at(&config, &jj, &store, &base);
        let paths: Vec<&str> = changes.iter().map(|change| change.path.as_str()).collect();
        let generated = generated_paths(&git, &head, &paths)?;
        let lines = changes
            .iter()
            .filter(|change| {
                !is_lockfile(&change.path)
                    && !generated.contains(&change.path)
                    && !rules.regenerates(&change.path)
            })
            .map(|change| {
                u64::try_from(change.additions).unwrap_or(0)
                    + u64::try_from(change.deletions).unwrap_or(0)
            })
            .sum();
        let listing = git.output(&["ls-tree", "-r", "-z", "--name-only", &head])?;
        let packages = package_roots(listing.split('\0'));
        Ok(PullFacts {
            lines,
            areas: paths.iter().map(|path| area(&packages, path)).collect(),
        })
    })
    .await
    .map_err(|error| format!("measuring a pull request failed: {error}"))?
}

fn generated_paths(git: &StoreGit, head: &str, paths: &[&str]) -> Result<BTreeSet<String>, String> {
    let source = format!("--source={head}");
    let mut generated = BTreeSet::new();
    for chunk in paths.chunks(ATTRIBUTE_PATHS_PER_CALL) {
        let mut args = vec![
            "check-attr",
            "-z",
            source.as_str(),
            "linguist-generated",
            "--",
        ];
        args.extend(chunk);
        let answer = git.output(&args)?;
        let fields: Vec<&str> = answer.split('\0').collect();
        for [path, _, value] in fields.as_chunks::<3>().0 {
            if matches!(*value, "set" | "true") {
                generated.insert((*path).to_owned());
            }
        }
    }
    Ok(generated)
}

fn package_roots<'a>(paths: impl Iterator<Item = &'a str>) -> BTreeSet<String> {
    paths
        .filter_map(|path| path.rsplit_once('/'))
        .filter(|(_, name)| MANIFESTS.contains(name))
        .map(|(directory, _)| directory.to_owned())
        .collect()
}

fn area(packages: &BTreeSet<String>, path: &str) -> String {
    let mut directory = path;
    while let Some((parent, _)) = directory.rsplit_once('/') {
        if packages.contains(parent) {
            return parent.to_owned();
        }
        directory = parent;
    }
    match path.rsplit_once('/') {
        Some((directory, _)) => directory
            .splitn(3, '/')
            .take(2)
            .collect::<Vec<_>>()
            .join("/"),
        None => ".".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_path_belongs_to_its_nearest_package_or_its_top_directories() {
        let packages = package_roots(
            [
                "Cargo.toml",
                "os/a/Cargo.toml",
                "os/a/ui/package.json",
                "os/a/src/lib.rs",
            ]
            .into_iter(),
        );
        for (path, expected) in [
            ("os/a/src/deep/lib.rs", "os/a"),
            ("os/a/ui/src/x.ts", "os/a/ui"),
            ("docs/guide/a/b.md", "docs/guide"),
            ("docs/x.md", "docs"),
            ("README.md", "."),
        ] {
            assert_eq!(area(&packages, path), expected, "{path}");
        }
    }
}
