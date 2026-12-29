use std::path::{Path, PathBuf};

use ast_grep_language::SupportLang;
use globset::{Glob, GlobSet, GlobSetBuilder};
use ignore::WalkBuilder;

use super::engine::lang_for_path;

pub trait SourceAccess: Sync {
    fn admits(&self, path: &Path) -> bool;
    fn read(&self, path: &Path) -> std::io::Result<Vec<u8>>;
}

pub struct Unguarded;

impl SourceAccess for Unguarded {
    fn admits(&self, _path: &Path) -> bool {
        true
    }

    fn read(&self, path: &Path) -> std::io::Result<Vec<u8>> {
        std::fs::read(path)
    }
}

pub(crate) fn read_text(access: &dyn SourceAccess, path: &Path) -> std::io::Result<String> {
    String::from_utf8(access.read(path)?).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "stream did not contain valid UTF-8",
        )
    })
}

pub fn build_globset(glob: &str) -> Result<GlobSet, String> {
    let mut builder = GlobSetBuilder::new();
    builder.add(Glob::new(glob).map_err(|err| format!("invalid glob '{glob}': {err}"))?);
    builder
        .build()
        .map_err(|err| format!("invalid glob '{glob}': {err}"))
}

pub fn matches_glob(glob: Option<&GlobSet>, path: &Path) -> bool {
    glob.is_none_or(|set| {
        set.is_match(path) || path.file_name().is_some_and(|name| set.is_match(name))
    })
}

pub fn select_entries<T>(
    entries: Vec<T>,
    path: impl Fn(&T) -> &str,
    glob: Option<&str>,
) -> Result<Vec<T>, String> {
    let set = glob.map(build_globset).transpose()?;
    Ok(entries
        .into_iter()
        .filter(|entry| matches_glob(set.as_ref(), Path::new(path(entry))))
        .collect())
}

pub(crate) fn relative<'a>(root: &Path, path: &'a Path) -> &'a Path {
    path.strip_prefix(root).unwrap_or(path)
}

pub(crate) fn source_files(
    root: &Path,
    dir: &Path,
    globset: Option<&GlobSet>,
    access: &dyn SourceAccess,
) -> Vec<(PathBuf, SupportLang)> {
    let mut out = Vec::new();
    for entry in WalkBuilder::new(dir).hidden(false).build().flatten() {
        if !entry.file_type().is_some_and(|t| t.is_file()) {
            continue;
        }
        let path = entry.path();
        if !access.admits(path) || !matches_glob(globset, relative(root, path)) {
            continue;
        }
        if let Some(lang) = lang_for_path(path) {
            out.push((path.to_path_buf(), lang));
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}
