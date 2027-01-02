use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};

use cairn_common::auth::ENROLLED_CLIENT_DIR;
use cairn_common::conflict_scaffolding::{JJ_CONFLICT_BASE_PREFIX, JJ_CONFLICT_SIDE_PREFIX};
use cairn_common::home_entries::{holds_logins, PROVIDER_HOMES};

use super::checkout::{git, git_over};

#[derive(Debug, Default)]
pub(super) struct HeldLogins {
    pub committed: BTreeMap<String, String>,
    pub copied: BTreeSet<String>,
}

struct TreeEntry {
    name: String,
    id: String,
    is_tree: bool,
}

fn tree_entries(mut bytes: &[u8], id_bytes: usize) -> Option<Vec<TreeEntry>> {
    let mut entries = Vec::new();
    while !bytes.is_empty() {
        let name_at = bytes.iter().position(|byte| *byte == b' ')? + 1;
        let name_end = name_at + bytes[name_at..].iter().position(|byte| *byte == 0)?;
        let id = bytes.get(name_end + 1..name_end + 1 + id_bytes)?;
        entries.push(TreeEntry {
            name: String::from_utf8_lossy(&bytes[name_at..name_end]).into_owned(),
            id: hex::encode(id),
            is_tree: &bytes[..name_at - 1] == b"40000",
        });
        bytes = &bytes[name_end + 1 + id_bytes..];
    }
    Some(entries)
}

fn trees(repo: &Path, wanted: &[String]) -> Result<Vec<Vec<TreeEntry>>, String> {
    if wanted.is_empty() {
        return Ok(Vec::new());
    }
    let answered = git_over(repo, &["cat-file", "--batch"], wanted)?;
    let mut rest = answered.as_slice();
    wanted
        .iter()
        .map(|object| {
            let unreadable = || format!("{object} cannot be read");
            let end = rest
                .iter()
                .position(|byte| *byte == b'\n')
                .ok_or_else(unreadable)?;
            let header = String::from_utf8_lossy(&rest[..end]).into_owned();
            let [id, "tree", size] = header.split(' ').collect::<Vec<_>>()[..] else {
                return Err(unreadable());
            };
            let size: usize = size.parse().map_err(|_| unreadable())?;
            let body = rest.get(end + 1..end + 1 + size).ok_or_else(unreadable)?;
            rest = rest.get(end + size + 2..).ok_or_else(unreadable)?;
            tree_entries(body, id.len() / 2).ok_or_else(unreadable)
        })
        .collect()
}

fn committed(repo: &Path, commits: &[String]) -> Result<BTreeMap<String, String>, String> {
    let mut found = BTreeMap::new();
    // WHY: jj writes a conflicted commit with each side's real root inside one of these folders.
    let mut sides = BTreeMap::new();
    let roots: Vec<String> = commits.iter().map(|id| format!("{id}^{{tree}}")).collect();
    for (commit, entries) in commits.iter().zip(trees(repo, &roots)?) {
        for entry in entries {
            if entry.is_tree
                && [JJ_CONFLICT_BASE_PREFIX, JJ_CONFLICT_SIDE_PREFIX]
                    .iter()
                    .any(|prefix| entry.name.starts_with(prefix))
            {
                sides.entry(entry.id).or_insert(commit);
            } else if holds_logins(&entry.name) {
                found.entry(entry.name).or_insert_with(|| commit.clone());
            }
        }
    }
    let wanted: Vec<String> = sides.keys().cloned().collect();
    for (commit, entries) in sides.values().zip(trees(repo, &wanted)?) {
        for entry in entries.into_iter().filter(|e| holds_logins(&e.name)) {
            found
                .entry(entry.name)
                .or_insert_with(|| commit.to_string());
        }
    }
    Ok(found)
}

fn is_provider_login(name: &str) -> bool {
    matches!(name, "auth.json" | ".credentials.json") || name.ends_with(".keychain-db")
}

fn login_files(home: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    let mut folders = Vec::new();
    let mut keep = |path: PathBuf, meta: &std::fs::Metadata| {
        // WHY: git knows the empty object in every repository, so an empty file would always match.
        if meta.is_file() && meta.len() > 0 {
            files.push(path);
        }
    };
    for entry in std::fs::read_dir(home)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_lowercase();
        let meta = entry.metadata()?;
        if name == ENROLLED_CLIENT_DIR || PROVIDER_HOMES.contains(&name.as_str()) {
            if meta.is_dir() {
                folders.push((entry.path(), name != ENROLLED_CLIENT_DIR));
            }
        } else if holds_logins(&name)
            && !name.starts_with(cairn_core_base::backup::compaction::SET_NAME)
        {
            keep(entry.path(), &meta);
        }
    }
    while let Some((folder, only_logins)) = folders.pop() {
        for entry in std::fs::read_dir(folder)? {
            let entry = entry?;
            let meta = entry.metadata()?;
            if meta.is_dir() {
                folders.push((entry.path(), only_logins));
            } else if !only_logins || is_provider_login(&entry.file_name().to_string_lossy()) {
                keep(entry.path(), &meta);
            }
        }
    }
    Ok(files)
}

fn login_blobs(home: &Path) -> Result<HashMap<String, String>, String> {
    let files = login_files(home).map_err(|error| format!("list its credentials: {error}"))?;
    if files.is_empty() {
        return Ok(HashMap::new());
    }
    let paths = files
        .iter()
        .map(|path| {
            path.to_str()
                .filter(|path| !path.contains('\n'))
                .map(str::to_string)
                .ok_or_else(|| format!("{} has a name git cannot be given", path.display()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let hashed = git_over(
        home,
        &["hash-object", "--no-filters", "--stdin-paths"],
        &paths,
    )?;
    let ids: Vec<String> = String::from_utf8_lossy(&hashed)
        .lines()
        .map(str::to_string)
        .collect();
    if ids.len() != files.len() {
        return Err("git did not answer for every credential file".into());
    }
    Ok(ids
        .into_iter()
        .zip(&files)
        .map(|(id, path)| {
            let name = path.strip_prefix(home).unwrap_or(path);
            (id, name.to_string_lossy().into_owned())
        })
        .collect())
}

// WHY: a move carries every object in the repository, so this reads the object store and not the
// refs. A file that was added but never committed has no name in any tree and is found by content.
pub(super) fn held_logins(home: &Path) -> Result<HeldLogins, String> {
    let current = login_blobs(home)?;
    let listed = git(
        home,
        &[
            "cat-file",
            "--batch-all-objects",
            "--batch-check=%(objecttype) %(objectname)",
        ],
    )?;
    let mut commits = Vec::new();
    let mut copied = BTreeSet::new();
    for line in listed.lines() {
        match line.split_once(' ') {
            Some(("commit", id)) => commits.push(id.to_string()),
            Some(("blob", id)) => copied.extend(current.get(id).cloned()),
            Some(("tree" | "tag", _)) => {}
            _ => return Err("one of its objects cannot be read".into()),
        }
    }
    Ok(HeldLogins {
        committed: committed(home, &commits)?,
        copied,
    })
}
