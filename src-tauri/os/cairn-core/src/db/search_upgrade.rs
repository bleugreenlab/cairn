//! Publish a complete search generation without replacing files under readers.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use crate::storage::{DbError, DbResult, LocalDb, SearchIndex};

use super::DbState;

impl DbState {
    /// Target named by the approval; independent of the SQL metadata version.
    pub const SEARCH_UPGRADE_TARGET: &str = "operator-authored-v1";

    pub fn open_search(local: Arc<LocalDb>, base: PathBuf) -> DbResult<Self> {
        let path = active_path(&base).unwrap_or_else(|error| {
            log::warn!("Ignoring unusable search generation pointer: {error}");
            base.clone()
        });
        reclaim_inactive_generations(&base, &path);
        let index = Arc::new(open_generation(&path)?);
        let mut state = Self::new(local, index);
        state.search_path = Some(base);
        Ok(state)
    }

    /// Pin Tantivy and its companion metadata for the whole query.
    pub fn search_index(&self) -> Arc<SearchIndex> {
        self.search.snapshot()
    }

    pub fn search_upgrade_pending(&self) -> bool {
        self.search_path.is_some() && self.search_index().needs_schema_upgrade()
    }

    /// Recovery must distinguish a published upgrade from an index that
    /// started out on the current schema (for example a fresh search home).
    pub fn search_upgrade_published(&self) -> bool {
        self.search_path.as_ref().is_some_and(|base| {
            let serving = self.search_index();
            !serving.needs_rebuild()
                && !serving.needs_schema_upgrade()
                && active_path(base).is_ok_and(|path| path != *base)
        })
    }

    pub fn search_upgrade_phase(&self) -> Option<&'static str> {
        *self.search_upgrade_phase.read().unwrap()
    }

    /// Called by the approved operator request. Do not call this in boot.
    pub async fn upgrade_search_index(&self) -> DbResult<usize> {
        let _upgrade = self.search_upgrade_gate.lock().await;
        if !self.search_upgrade_pending() {
            return Ok(0);
        }
        let progress = UpgradeProgress(&self.search_upgrade_phase);
        progress.set("Building replacement");
        let base = self.search_path.as_ref().unwrap();
        let serving = self.search_index();
        let generation = uuid::Uuid::new_v4();
        let shadow = Arc::new(open_generation(&generation_path(base, generation))?);
        // Sources registered after boot (a project's files, the library)
        // belong to the serving generation; its replacement indexes them too.
        shadow.inherit_external_sources(&serving);
        serving.start_upgrade_capture().await;
        let result = async {
            let count = shadow.rebuild_shadow(&self.local).await?;
            progress.set("Replaying search changes");
            // Replay the long-build backlog without pausing serving drains.
            self.replay(&serving, &shadow, false).await?;

            let _drain = self.search.drain_gate.lock().await;
            self.replay(&serving, &shadow, true).await?;
            progress.set("Validating and activating replacement");
            shadow.validate_upgrade().await?;
            publish(base, generation)?;
            *self.search.generation.write().unwrap() = shadow;
            Ok(count)
        }
        .await;
        if result.is_err() {
            serving.take_upgrade_changes(true).await;
            // The block owned the only handle to the shadow and has been
            // dropped, so no query or drain can reach this generation; a retry
            // builds under a fresh id, so its files would otherwise accumulate.
            discard_unpublished(base, generation);
        }
        result
    }

    async fn replay(
        &self,
        serving: &SearchIndex,
        shadow: &SearchIndex,
        finish: bool,
    ) -> DbResult<()> {
        let changes = serving.take_upgrade_changes(finish).await;
        let mut projects = crate::navigation::project_authority(&self.local).await?;
        projects.push(String::new());
        shadow
            .replay_upgrade_changes(&self.local, &projects, changes)
            .await
    }
}

struct UpgradeProgress<'a>(&'a RwLock<Option<&'static str>>);

impl UpgradeProgress<'_> {
    fn set(&self, phase: &'static str) {
        *self.0.write().unwrap() = Some(phase);
    }
}

impl Drop for UpgradeProgress<'_> {
    fn drop(&mut self) {
        *self.0.write().unwrap() = None;
    }
}

fn open_generation(path: &Path) -> DbResult<SearchIndex> {
    let index = SearchIndex::open_for_serving(path)?;
    index.set_thread_row_source(Arc::new(crate::threads::search_rows::ThreadStoreRows));
    crate::search::sources::register(&index);
    Ok(index)
}

fn pointer_path(base: &Path) -> PathBuf {
    base.with_extension("search-active")
}

/// File-name prefix shared by every replacement generation of `base`. The
/// pointer shares it too, but `active` never parses as a generation id.
fn generation_prefix(base: &Path) -> String {
    base.with_extension("search-")
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default()
}

fn generation_path(base: &Path, generation: uuid::Uuid) -> PathBuf {
    base.with_file_name(format!("{}{generation}", generation_prefix(base)))
}

/// What sits beside an index directory: its metadata database and that
/// database's Turso sidecars (`-wal` and `-log` appended to the `.db` path).
const COMPANION_SUFFIXES: [&str; 3] = [".db", ".db-wal", ".db-log"];

enum Pointer {
    Absent,
    Names(uuid::Uuid),
    Garbled(uuid::Error),
}

fn read_pointer(base: &Path) -> std::io::Result<Pointer> {
    match std::fs::read_to_string(pointer_path(base)) {
        Ok(value) => Ok(match uuid::Uuid::parse_str(value.trim()) {
            Ok(id) => Pointer::Names(id),
            Err(error) => Pointer::Garbled(error),
        }),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Pointer::Absent),
        Err(error) => Err(error),
    }
}

fn active_path(base: &Path) -> DbResult<PathBuf> {
    match read_pointer(base)? {
        Pointer::Absent => Ok(base.to_path_buf()),
        Pointer::Garbled(error) => Err(DbError::Search(format!(
            "Invalid search generation pointer: {error}"
        ))),
        Pointer::Names(id) => {
            let path = generation_path(base, id);
            let metadata = PathBuf::from(format!("{}.db", path.display()));
            if !path.join("meta.json").is_file() || !metadata.is_file() {
                return Err(DbError::Search(format!(
                    "Published search generation {id} is missing its index or metadata"
                )));
            }
            Ok(path)
        }
    }
}

/// Which generation a directory entry belongs to, if it is an index
/// directory or companion file of `base` or of one of its replacements.
/// Anything else in the data directory, including the pointer and names that
/// merely resemble a generation, is never a candidate.
fn generation_member(base: &Path, name: &str) -> Option<(PathBuf, bool)> {
    let member = |owner: PathBuf, suffix: &str| {
        if suffix.is_empty() {
            Some((owner, true))
        } else if COMPANION_SUFFIXES.contains(&suffix) {
            Some((owner, false))
        } else {
            None
        }
    };
    let base_name = base.file_name()?.to_str()?;
    if let Some(found) = name
        .strip_prefix(base_name)
        .and_then(|suffix| member(base.to_path_buf(), suffix))
    {
        return Some(found);
    }
    let rest = name.strip_prefix(generation_prefix(base).as_str())?;
    let (id, suffix) = (rest.get(..36)?, &rest[36..]);
    // Only the exact form `generation_path` writes.
    let generation = uuid::Uuid::try_parse(id).ok()?;
    if generation.to_string() != id {
        return None;
    }
    member(generation_path(base, generation), suffix)
}

/// Remove every search generation other than `serving`, with its companion
/// files: the predecessor a published upgrade replaced and any generation a
/// failed or interrupted build left behind.
///
/// Safe only before `serving` is opened: the daemon is the single owner of
/// the data directory (`orch.lock`), so nothing else can be reading a
/// generation yet. Within a running process a replaced generation may still
/// be pinned by in-flight queries, whose metadata opens lazily, so replaced
/// generations wait for this startup sweep. The cache is rebuildable, so every
/// failure here is logged and ignored.
fn reclaim_inactive_generations(base: &Path, serving: &Path) {
    // If the pointer cannot be read, `serving` fell back to `base` without
    // knowing which generation is published; deleting anything could discard
    // the real one.
    if let Err(error) = read_pointer(base) {
        log::warn!("Keeping inactive search generations; pointer unreadable: {error}");
        return;
    }
    let parent = base.parent().unwrap_or_else(|| Path::new("."));
    let entries = match std::fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(error) => {
            log::warn!("Could not list search generations for reclamation: {error}");
            return;
        }
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some((owner, directory)) = name.to_str().and_then(|name| generation_member(base, name))
        else {
            continue;
        };
        if owner == serving {
            continue;
        }
        remove_member(&entry.path(), directory);
    }
}

/// Remove a generation this process built but never published.
fn discard_unpublished(base: &Path, generation: uuid::Uuid) {
    match read_pointer(base) {
        Ok(Pointer::Names(id)) if id == generation => {
            log::warn!("Keeping search generation {generation}: the pointer names it");
            return;
        }
        Ok(_) => {}
        Err(error) => {
            log::warn!("Keeping search generation {generation}; pointer unreadable: {error}");
            return;
        }
    }
    let path = generation_path(base, generation);
    remove_member(&path, true);
    for suffix in COMPANION_SUFFIXES {
        remove_member(&PathBuf::from(format!("{}{suffix}", path.display())), false);
    }
}

/// Remove one generation member without following links: a symlink, or an
/// entry of the unexpected kind, is left in place.
fn remove_member(path: &Path, directory: bool) {
    let file_type = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata.file_type(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
        Err(error) => {
            log::warn!("Could not inspect search cache {}: {error}", path.display());
            return;
        }
    };
    let removed = if directory && file_type.is_dir() {
        std::fs::remove_dir_all(path)
    } else if !directory && file_type.is_file() {
        std::fs::remove_file(path)
    } else {
        log::warn!("Leaving unexpected search cache entry {}", path.display());
        return;
    };
    match removed {
        Ok(()) => log::info!("Reclaimed inactive search cache {}", path.display()),
        Err(error) => log::warn!("Could not reclaim search cache {}: {error}", path.display()),
    }
}

fn publish(base: &Path, generation: uuid::Uuid) -> DbResult<()> {
    let parent = base.parent().unwrap_or_else(|| Path::new("."));
    let mut pointer = tempfile::NamedTempFile::new_in(parent)?;
    writeln!(pointer, "{generation}")?;
    pointer.as_file().sync_all()?;
    pointer
        .persist(pointer_path(base))
        .map_err(|error| error.error)?;
    #[cfg(unix)]
    if let Err(error) = std::fs::File::open(parent).and_then(|dir| dir.sync_all()) {
        log::warn!("Could not sync the published search generation pointer: {error}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unpublished_generation_is_never_selected_on_restart() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("cairn.search");
        let abandoned = uuid::Uuid::new_v4();
        std::fs::create_dir(generation_path(&base, abandoned)).unwrap();
        assert_eq!(active_path(&base).unwrap(), base);

        let complete = uuid::Uuid::new_v4();
        let replacement = generation_path(&base, complete);
        std::fs::create_dir(&replacement).unwrap();
        std::fs::File::create(replacement.join("meta.json")).unwrap();
        std::fs::File::create(format!("{}.db", replacement.display())).unwrap();
        assert_eq!(active_path(&base).unwrap(), base);
        publish(&base, complete).unwrap();
        assert_eq!(active_path(&base).unwrap(), replacement);
    }

    fn generation_files(path: &Path) {
        std::fs::create_dir_all(path).unwrap();
        std::fs::write(path.join("meta.json"), b"{}").unwrap();
        for suffix in COMPANION_SUFFIXES {
            std::fs::write(format!("{}{suffix}", path.display()), b"x").unwrap();
        }
    }

    fn names(dir: &Path) -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn startup_keeps_only_the_serving_generation_and_unrelated_files() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("cairn.search");
        generation_files(&base);
        let published = uuid::Uuid::new_v4();
        let serving = generation_path(&base, published);
        generation_files(&serving);
        generation_files(&generation_path(&base, uuid::Uuid::new_v4()));
        publish(&base, published).unwrap();

        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("keep"), b"x").unwrap();
        let unrelated = [
            "cairn.db",
            "cairn.db-wal",
            "cairn.searchable",
            "cairn.search.db.bak",
            "cairn.search-notes",
            "cairn.search-00000000-0000-0000-0000-00000000000Z",
        ];
        for name in unrelated {
            std::fs::write(dir.path().join(name), b"x").unwrap();
        }
        // Uppercase is a valid id but not a form `generation_path` writes.
        let foreign = "cairn.search-ABCDEF01-2345-4678-89AB-CDEF01234567".to_string();
        std::fs::create_dir(dir.path().join(&foreign)).unwrap();
        #[cfg(unix)]
        let linked = {
            let linked = generation_path(&base, uuid::Uuid::new_v4());
            std::os::unix::fs::symlink(outside.path(), &linked).unwrap();
            linked
        };

        assert_eq!(active_path(&base).unwrap(), serving);
        reclaim_inactive_generations(&base, &serving);

        let serving_name = serving.file_name().unwrap().to_string_lossy().into_owned();
        let mut expected: Vec<String> = unrelated.iter().map(|name| name.to_string()).collect();
        expected.push(foreign);
        expected.push("cairn.search-active".into());
        expected.push(serving_name.clone());
        for suffix in COMPANION_SUFFIXES {
            expected.push(format!("{serving_name}{suffix}"));
        }
        #[cfg(unix)]
        expected.push(linked.file_name().unwrap().to_string_lossy().into_owned());
        expected.sort();
        assert_eq!(names(dir.path()), expected);
        assert!(serving.join("meta.json").is_file());
        assert!(outside.path().join("keep").is_file());
    }

    #[test]
    fn startup_without_a_published_generation_clears_abandoned_builds() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("cairn.search");
        generation_files(&base);
        generation_files(&generation_path(&base, uuid::Uuid::new_v4()));
        generation_files(&generation_path(&base, uuid::Uuid::new_v4()));

        let serving = active_path(&base).unwrap();
        assert_eq!(serving, base);
        reclaim_inactive_generations(&base, &serving);

        let mut expected = vec!["cairn.search".to_string()];
        for suffix in COMPANION_SUFFIXES {
            expected.push(format!("cairn.search{suffix}"));
        }
        expected.sort();
        assert_eq!(names(dir.path()), expected);
    }

    #[test]
    fn a_failed_attempt_discards_only_its_own_unpublished_generation() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("cairn.search");
        generation_files(&base);
        let failed = uuid::Uuid::new_v4();
        generation_files(&generation_path(&base, failed));
        let other = generation_path(&base, uuid::Uuid::new_v4());
        generation_files(&other);

        discard_unpublished(&base, failed);
        assert!(!generation_path(&base, failed).exists());
        assert!(
            !PathBuf::from(format!("{}.db", generation_path(&base, failed).display())).exists()
        );
        assert!(base.join("meta.json").is_file());
        assert!(other.join("meta.json").is_file());

        // A generation the pointer names is never discarded.
        let published = uuid::Uuid::new_v4();
        generation_files(&generation_path(&base, published));
        publish(&base, published).unwrap();
        discard_unpublished(&base, published);
        assert_eq!(
            active_path(&base).unwrap(),
            generation_path(&base, published)
        );
    }
}
