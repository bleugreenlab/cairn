use sha2::{Digest, Sha256};

pub fn build_glob_set(patterns: &[String]) -> Result<globset::GlobSet, String> {
    let mut builder = globset::GlobSetBuilder::new();
    for pattern in patterns {
        let glob = globset::GlobBuilder::new(pattern)
            .literal_separator(false)
            .build()
            .map_err(|e| format!("Invalid glob pattern '{pattern}': {e}"))?;
        builder.add(glob);
    }
    builder
        .build()
        .map_err(|e| format!("Failed to build glob set: {e}"))
}

pub fn selected_entries(
    entries: &[(String, String)],
    matches: impl Fn(&str) -> bool,
) -> Vec<&(String, String)> {
    let mut selected: Vec<&(String, String)> =
        entries.iter().filter(|(path, _)| matches(path)).collect();
    selected.sort();
    selected
}

pub fn selection_hash<'a>(selected: impl IntoIterator<Item = &'a (String, String)>) -> String {
    let mut hasher = Sha256::new();
    for (path, blob) in selected {
        hasher.update(path.as_bytes());
        hasher.update([0u8]);
        hasher.update(blob.as_bytes());
        hasher.update([0u8]);
    }
    format!("{:x}", hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entries() -> Vec<(String, String)> {
        [
            ("src-tauri/os/x/lib.rs", "blobB"),
            ("docs/x.md", "blobX"),
            ("src-tauri/a.rs", "blobA"),
        ]
        .iter()
        .map(|(path, blob)| (path.to_string(), blob.to_string()))
        .collect()
    }

    #[test]
    fn the_selection_hash_is_pinned() {
        let globs = build_glob_set(&["src-tauri/**".to_string()]).unwrap();
        let entries = entries();
        let selected = selected_entries(&entries, |path| globs.is_match(path));
        assert_eq!(
            selected
                .iter()
                .map(|(path, _)| path.as_str())
                .collect::<Vec<_>>(),
            ["src-tauri/a.rs", "src-tauri/os/x/lib.rs"]
        );
        assert_eq!(
            selection_hash(selected),
            "ae1ec7ce0b0dfd2d6e6a694a25358973e49a64266b46e648ec7c3da2f34c600e"
        );
        assert_eq!(
            selection_hash([]),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn a_star_crosses_directory_separators() {
        let globs = build_glob_set(&["src-tauri/*.rs".to_string()]).unwrap();
        assert!(globs.is_match("src-tauri/os/x/lib.rs"));
        assert!(build_glob_set(&["[".to_string()]).is_err());
    }
}
