use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

#[doc(hidden)]
pub const MAIN_DB: &str = "sqlite/cairn.db";

#[derive(Default)]
#[doc(hidden)]
pub struct ThreadLayout {
    paths: BTreeSet<String>,
    projects: BTreeMap<String, String>,
    next_opaque: usize,
}

impl ThreadLayout {
    pub fn allocate(&mut self, project: Option<&str>, thread: Option<&str>) -> PathBuf {
        if let Some(thread) = thread.filter(|name| portable_component(name)) {
            let relative = match project {
                Some(project) if portable_component(project) => {
                    let first = self
                        .projects
                        .entry(project.to_ascii_lowercase())
                        .or_insert_with(|| project.to_owned());
                    (first.as_str() == project)
                        .then(|| Path::new("sqlite/threads").join(project).join(thread))
                }
                None => Some(Path::new("sqlite/unmatched-threads/by-id").join(thread)),
                Some(_) => None,
            };
            if let Some(mut relative) = relative {
                relative.set_extension("db");
                if self
                    .paths
                    .insert(relative.to_string_lossy().to_ascii_lowercase())
                {
                    return relative;
                }
            }
        }
        self.next_opaque += 1;
        Path::new("sqlite/unmatched-threads/by-order").join(format!("{}.db", self.next_opaque))
    }
}

fn portable_component(value: &str) -> bool {
    let upper = value.to_ascii_uppercase();
    !value.is_empty()
        && value.len() <= 128
        && value.as_bytes()[0].is_ascii_alphanumeric()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        && !matches!(
            upper.as_str(),
            "CON"
                | "PRN"
                | "AUX"
                | "NUL"
                | "COM1"
                | "COM2"
                | "COM3"
                | "COM4"
                | "COM5"
                | "COM6"
                | "COM7"
                | "COM8"
                | "COM9"
                | "LPT1"
                | "LPT2"
                | "LPT3"
                | "LPT4"
                | "LPT5"
                | "LPT6"
                | "LPT7"
                | "LPT8"
                | "LPT9"
        )
}
