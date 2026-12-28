use std::collections::BTreeSet;
use std::path::Path;

use cairn_core_base::jj::{self, ObjectReader};

use crate::config::checkout_fs::{self, PathError};
use crate::config::project_source;
use crate::config::project_source_context::ProjectSourceContext;

use super::recorded;

pub(crate) const DIR: &str = "recipes";

pub(crate) struct RecipeFile {
    pub path: String,
    pub text: Option<String>,
}

pub(crate) fn in_project(
    config_dir: &Path,
    ctx: &ProjectSourceContext,
    read: bool,
) -> Result<Vec<RecipeFile>, String> {
    let shown = project_source::tree_rel(DIR);
    if let Some(snapshot) = &ctx.workspace {
        return on_disk(snapshot.definitions_root(), DIR, &shown, read);
    }
    if !ctx.checkout.is_dir() {
        return Err(format!("{} is not a directory", ctx.checkout.display()));
    }
    let Some(store) = recorded::store(config_dir, ctx)? else {
        return on_disk(&ctx.checkout, &shown, &shown, read);
    };
    let branch = ctx.effective_live_default_branch(config_dir)?;
    let base = jj::recorded_default_base(&store, &branch)?;
    let objects = ObjectReader::open(&store)?;
    let mut files = match objects.commit_subtree_id(&base.commit, project_source::PROJECT_DIR)? {
        Some(tree) => committed(&objects, &tree, read)?,
        None => Vec::new(),
    };
    let named: BTreeSet<String> = files.iter().map(|file| file.path.to_lowercase()).collect();
    let mut local = on_disk(&ctx.checkout, &shown, &shown, read)?;
    local.retain(|file| !named.contains(&file.path.to_lowercase()));
    let ignored: BTreeSet<String> = cairn_vcs::init::ignored_untracked_paths(
        &ctx.checkout,
        local.iter().map(|file| (Path::new(&file.path), false)),
    )?
    .into_iter()
    .map(|path| path.to_string_lossy().into_owned())
    .collect();
    local.retain(|file| ignored.contains(&file.path));
    files.extend(local);
    files.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(files)
}

fn committed(objects: &ObjectReader, tree: &str, read: bool) -> Result<Vec<RecipeFile>, String> {
    let wanted = |name: &str| name == DIR;
    let (files, unsupported): (Vec<(String, Option<String>)>, _) = if read {
        let found = objects.read_supported_subtree(tree, wanted)?;
        let files = found
            .files
            .into_iter()
            .map(|file| (file.path, String::from_utf8(file.data).ok()));
        (files.collect(), found.unsupported)
    } else {
        let (paths, unsupported) = objects.list_supported_subtree(tree, wanted)?;
        (
            paths.into_iter().map(|path| (path, None)).collect(),
            unsupported,
        )
    };
    Ok(files
        .into_iter()
        .filter(|(path, _)| is_recipe_path(path))
        .chain(
            unsupported
                .into_iter()
                .filter(|entry| entry.path == DIR || is_recipe_path(&entry.path))
                .map(|entry| (entry.path, None)),
        )
        .map(|(path, text)| RecipeFile {
            path: project_source::tree_rel(&path),
            text,
        })
        .collect())
}

pub(crate) fn on_disk(
    root: &Path,
    rel: &str,
    shown: &str,
    read: bool,
) -> Result<Vec<RecipeFile>, String> {
    let failed = |error: String| format!("Cannot inspect {}: {error}", root.display());
    let folder = match checkout_fs::folder(root, rel) {
        Ok(Some(folder)) => folder,
        Ok(None) => return Ok(Vec::new()),
        Err(PathError::Link(link)) if link == rel => {
            return Ok(vec![RecipeFile {
                path: shown.to_owned(),
                text: None,
            }])
        }
        Err(PathError::Link(_)) => return Ok(Vec::new()),
        Err(PathError::Io(error)) => return Err(failed(error)),
    };
    let names = folder.entries().map_err(|error| match error {
        PathError::Link(why) | PathError::Io(why) => failed(why),
    })?;
    let mut files: Vec<RecipeFile> = names
        .into_iter()
        .filter(|name| is_recipe(name) && (folder.is_file(name) || folder.is_link(name)))
        .map(|name| RecipeFile {
            path: format!("{shown}/{name}"),
            text: (read && folder.is_file(&name))
                .then(|| folder.read(&name).ok().flatten())
                .flatten()
                .and_then(|bytes| String::from_utf8(bytes).ok()),
        })
        .collect();
    files.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(files)
}

fn is_recipe_path(path: &str) -> bool {
    path.strip_prefix(DIR)
        .and_then(|rest| rest.strip_prefix('/'))
        .is_some_and(is_recipe)
}

fn is_recipe(name: &str) -> bool {
    !name.contains('/')
        && Path::new(name)
            .extension()
            .is_some_and(|extension| extension == "yaml" || extension == "yml")
}
