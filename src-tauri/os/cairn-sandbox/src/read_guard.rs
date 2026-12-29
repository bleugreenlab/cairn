use std::collections::HashSet;
use std::fs::{File, Metadata};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::operator_credential::{lexically_normalize, resolve, same_path, ENROLLED_CLIENT_DIR};
use crate::{OperatorCredentialFloor, OPERATOR_CREDENTIAL_REFUSAL};

pub const SKIPPED_CREDENTIALS_NOTICE: &str = concat!(
    "Cairn's own credential files under this path were skipped: no agent process may read them, ",
    "so nothing here was tested against them and this answer says nothing about them."
);

type FileIdentity = (u64, u64);

#[cfg(unix)]
fn identity(metadata: &Metadata) -> Option<FileIdentity> {
    use std::os::unix::fs::MetadataExt;
    Some((metadata.dev(), metadata.ino()))
}

#[cfg(not(unix))]
fn identity(_metadata: &Metadata) -> Option<FileIdentity> {
    None
}

fn identity_at(path: &Path) -> Option<FileIdentity> {
    identity(&std::fs::metadata(path).ok()?)
}

fn refused() -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, OPERATOR_CREDENTIAL_REFUSAL)
}

#[derive(Debug)]
pub struct ReadGuard {
    floor: OperatorCredentialFloor,
    relocated_clients: Vec<PathBuf>,
    present: Vec<PathBuf>,
    // WHY: a hard link, a bind mount and macOS's `/System/Volumes/Data` spelling all resolve to a
    // path that names no home, so only the file's identity still says what it is.
    identities: HashSet<FileIdentity>,
}

impl ReadGuard {
    pub fn new(floor: OperatorCredentialFloor) -> Self {
        let present: Vec<PathBuf> = floor
            .credential_locations()
            .into_iter()
            .filter(|location| location.symlink_metadata().is_ok())
            .collect();
        let mut identities = HashSet::new();
        for location in &present {
            identities.extend(identity_at(location));
            if location.ends_with(ENROLLED_CLIENT_DIR) {
                record_client_identities(location, &mut identities);
            }
        }
        Self {
            relocated_clients: floor.relocated_client_dirs(),
            floor,
            present,
            identities,
        }
    }

    pub fn for_this_machine() -> Self {
        Self::new(OperatorCredentialFloor::for_this_machine())
    }

    pub fn refusal(&self, path: &Path) -> Option<&'static str> {
        let named = [resolve(path), lexically_normalize(path)]
            .iter()
            .any(|candidate| self.names(candidate));
        (named || identity_at(path).is_some_and(|found| self.identities.contains(&found)))
            .then_some(OPERATOR_CREDENTIAL_REFUSAL)
    }

    // WHY: a YAML type error quotes the scalar it rejected, which for a definition linked to a key
    // file is the key.
    pub fn error_about(&self, path: &Path, error: String) -> String {
        self.refusal(path).map_or(error, str::to_string)
    }

    pub fn open(&self, path: &Path) -> io::Result<File> {
        if self.refusal(path).is_some() {
            return Err(refused());
        }
        self.open_checked(path)
    }

    pub fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.open(path)?.read_to_end(&mut bytes)?;
        Ok(bytes)
    }

    pub fn read_to_string(&self, path: &Path) -> io::Result<String> {
        let mut text = String::new();
        self.open(path)?.read_to_string(&mut text)?;
        Ok(text)
    }

    fn names(&self, candidate: &Path) -> bool {
        self.floor
            .names_candidate(candidate, &self.relocated_clients)
    }

    // WHY: an agent can swap a checked path for a symlink before it is opened, so the opened file
    // is what gets judged.
    fn open_checked(&self, path: &Path) -> io::Result<File> {
        let file = File::open(path)?;
        match identity(&file.metadata()?) {
            Some(found) if self.identities.contains(&found) => Err(refused()),
            _ => Ok(file),
        }
    }

    fn holds_a_credential_under(&self, root: &Path) -> bool {
        let root_identity = identity_at(root);
        let above: HashSet<&Path> = self
            .present
            .iter()
            .flat_map(|location| location.ancestors())
            .collect();
        above.into_iter().any(|ancestor| {
            same_path(ancestor, root)
                || (root_identity.is_some() && identity_at(ancestor) == root_identity)
        })
    }
}

// WHY: every guarded read builds this, and a client folder may be a link to any tree, so the scan
// is capped. An entry past the cap is still refused by path; only a hard link to it goes unseen.
const CLIENT_ENTRIES: usize = 1024;

fn record_client_identities(root: &Path, identities: &mut HashSet<FileIdentity>) {
    let mut remaining = CLIENT_ENTRIES;
    let mut folders = vec![root.to_path_buf()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).into_iter().flatten().flatten() {
            if remaining == 0 {
                return;
            }
            remaining -= 1;
            identities.extend(identity_at(&entry.path()));
            if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                folders.push(entry.path());
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct GuardedWalk {
    guard: Arc<ReadGuard>,
    root: PathBuf,
    resolved_root: PathBuf,
    // WHY: decided before the walk, so a glob or ignore rule that hides a credential file cannot
    // change the notice and so answer whether its name matched.
    covers_a_credential: bool,
    skipped: Arc<AtomicBool>,
}

impl GuardedWalk {
    pub fn begin(guard: Arc<ReadGuard>, root: &Path) -> Result<Self, &'static str> {
        if let Some(refusal) = guard.refusal(root) {
            return Err(refusal);
        }
        let resolved_root = resolve(root);
        let walk = Self {
            covers_a_credential: guard.holds_a_credential_under(&resolved_root),
            guard,
            root: root.to_path_buf(),
            resolved_root,
            skipped: Arc::new(AtomicBool::new(false)),
        };
        walk.note_links_in(root);
        Ok(walk)
    }

    // WHY: a walker applies its globs and file types before it asks about an entry, so a notice
    // set only by the entries it asks about would say which of them the query selected. Every
    // folder entered is looked through whole instead.
    fn note_links_in(&self, folder: &Path) {
        if self.notice().is_some() {
            return;
        }
        let refuses_one = std::fs::read_dir(folder)
            .into_iter()
            .flatten()
            .flatten()
            .any(|entry| {
                let path = entry.path();
                self.refuses(&path, path.symlink_metadata().ok().as_ref())
            });
        if refuses_one {
            self.skipped.store(true, Ordering::Relaxed);
        }
    }

    pub fn admits(&self, entry: &Path) -> bool {
        let metadata = entry.symlink_metadata().ok();
        if self.refuses(entry, metadata.as_ref()) {
            self.skipped.store(true, Ordering::Relaxed);
            return false;
        }
        if metadata.is_some_and(|metadata| metadata.is_dir()) {
            self.note_links_in(entry);
        }
        true
    }

    // WHY: the walkers never follow links, so an entry's resolved path is the resolved root plus
    // its relative path, and only a link itself needs the costlier full resolution.
    fn refuses(&self, entry: &Path, metadata: Option<&Metadata>) -> bool {
        let is_link = metadata.is_some_and(|metadata| metadata.file_type().is_symlink());
        match entry.strip_prefix(&self.root) {
            Ok(relative) if !is_link => {
                self.guard.names(&self.resolved_root.join(relative))
                    || metadata
                        .and_then(identity)
                        .is_some_and(|found| self.guard.identities.contains(&found))
            }
            _ => self.guard.refusal(entry).is_some(),
        }
    }

    pub fn open(&self, admitted: &Path) -> io::Result<File> {
        if cfg!(unix) {
            self.guard.open_checked(admitted)
        } else {
            self.guard.open(admitted)
        }
    }

    pub fn notice(&self) -> Option<&'static str> {
        (self.covers_a_credential || self.skipped.load(Ordering::Relaxed))
            .then_some(SKIPPED_CREDENTIALS_NOTICE)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Planted {
        _temp: tempfile::TempDir,
        root: PathBuf,
        os_home: PathBuf,
        key: PathBuf,
        relocated: PathBuf,
        credentials: Vec<PathBuf>,
    }

    fn write(path: &Path) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, "planted").unwrap();
    }

    fn planted() -> Planted {
        let temp = tempfile::tempdir().unwrap();
        let root = resolve(temp.path());
        let os_home = root.join("user");
        let key = os_home.join(".config/cairn/secret-store-prod.key");
        let relocated = root.join("elsewhere/home");
        let mut credentials = vec![key.clone()];
        for home in [os_home.join(".cairn"), relocated.clone()] {
            for name in [
                "operator_auth_secret",
                "mcp_auth_secret",
                "secrets.sealed",
                "clients/laptop.json",
                "clients/nested/phone.json",
            ] {
                credentials.push(home.join(name));
            }
            write(&home.join("notes.json"));
        }
        let dev = os_home.join(".cairn-dev-branch");
        credentials.push(dev.join("operator_auth_secret"));
        credentials.push(dev.join("clients/laptop.json"));
        credentials.iter().for_each(|path| write(path));
        Planted {
            _temp: temp,
            root,
            os_home,
            key,
            relocated,
            credentials,
        }
    }

    impl Planted {
        fn guard(&self) -> Arc<ReadGuard> {
            Arc::new(ReadGuard::new(
                OperatorCredentialFloor::discovered(
                    Some(self.os_home.clone()),
                    [self.relocated.clone()],
                )
                .with_secret_store_keys([self.key.clone()]),
            ))
        }
    }

    #[test]
    fn every_credential_of_every_home_is_refused_and_its_neighbour_is_not() {
        let planted = planted();
        let guard = planted.guard();
        let walk = GuardedWalk::begin(guard.clone(), &planted.root).unwrap();
        for path in &planted.credentials {
            assert!(guard.refusal(path).is_some(), "{}", path.display());
            assert_eq!(
                guard.read(path).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
            assert!(!walk.admits(path), "{}", path.display());
        }
        for home in [planted.os_home.join(".cairn"), planted.relocated.clone()] {
            let neighbour = home.join("notes.json");
            assert!(walk.admits(&neighbour));
            assert_eq!(guard.read(&neighbour).unwrap(), b"planted");
        }
    }

    #[test]
    fn a_walk_inside_a_client_directory_is_refused_and_one_elsewhere_has_no_notice() {
        let planted = planted();
        let guard = planted.guard();
        for inside in [".cairn/clients", ".cairn/clients/nested"] {
            assert_eq!(
                GuardedWalk::begin(guard.clone(), &planted.os_home.join(inside)).err(),
                Some(OPERATOR_CREDENTIAL_REFUSAL)
            );
        }
        let project = planted.root.join("project");
        write(&project.join("a.rs"));
        let walk = GuardedWalk::begin(guard.clone(), &project).unwrap();
        assert!(walk.admits(&project.join("a.rs")));
        assert_eq!(walk.notice(), None);
        for covering in [planted.root.clone(), planted.os_home.join(".cairn")] {
            let walk = GuardedWalk::begin(guard.clone(), &covering).unwrap();
            assert_eq!(walk.notice(), Some(SKIPPED_CREDENTIALS_NOTICE));
        }
    }

    #[cfg(unix)]
    #[test]
    fn an_error_about_a_link_to_a_key_does_not_quote_it() {
        let planted = planted();
        let guard = planted.guard();
        let definition = planted.root.join("routes/mine.yaml");
        write(&definition);
        let quoted = || "invalid type: string \"planted\"".to_string();
        assert_eq!(guard.error_about(&definition, quoted()), quoted());
        std::fs::remove_file(&definition).unwrap();
        std::os::unix::fs::symlink(&planted.key, &definition).unwrap();
        assert_eq!(
            guard.error_about(&definition, quoted()),
            OPERATOR_CREDENTIAL_REFUSAL
        );
    }

    #[cfg(unix)]
    #[test]
    fn links_to_a_credential_are_recognised_by_target_and_by_identity() {
        let planted = planted();
        let guard = planted.guard();
        let project = planted.root.join("project");
        write(&project.join("a.rs"));
        for (index, credential) in planted.credentials.iter().enumerate() {
            let hard = project.join(format!("hard-{index}.json"));
            let soft = project.join(format!("soft-{index}.json"));
            std::fs::hard_link(credential, &hard).unwrap();
            std::os::unix::fs::symlink(credential, &soft).unwrap();
            for link in [hard, soft] {
                let walk = GuardedWalk::begin(guard.clone(), &project).unwrap();
                assert!(!walk.admits(&link), "{}", link.display());
                assert_eq!(walk.notice(), Some(SKIPPED_CREDENTIALS_NOTICE));
                assert!(guard.refusal(&link).is_some());
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn the_notice_comes_from_entering_a_folder_not_from_asking_about_a_link() {
        let planted = planted();
        let project = planted.root.join("project");
        let nested = project.join("nested");
        write(&nested.join("a.rs"));
        std::fs::hard_link(&planted.credentials[1], nested.join("b.rs")).unwrap();
        let walk = GuardedWalk::begin(planted.guard(), &project).unwrap();
        assert_eq!(walk.notice(), None);
        assert!(walk.admits(&nested));
        assert_eq!(walk.notice(), Some(SKIPPED_CREDENTIALS_NOTICE));
        let inside = GuardedWalk::begin(planted.guard(), &nested).unwrap();
        assert_eq!(inside.notice(), Some(SKIPPED_CREDENTIALS_NOTICE));
    }

    #[cfg(unix)]
    #[test]
    fn the_identity_scan_is_capped_and_never_enters_a_credential_file_location() {
        let planted = planted();
        let tree = planted.root.join("tree");
        for index in 0..CLIENT_ENTRIES + 50 {
            write(&tree.join(format!("{index}.json")));
        }
        let home = planted.root.join("linked-home");
        std::fs::create_dir_all(&home).unwrap();
        std::os::unix::fs::symlink(&tree, home.join("clients")).unwrap();
        let clients = ReadGuard::new(OperatorCredentialFloor::new(None, [home.clone()]));
        assert!(clients.identities.len() <= CLIENT_ENTRIES + 1);
        for index in [0, CLIENT_ENTRIES + 49] {
            let entry = home.join(format!("clients/{index}.json"));
            assert!(clients.refusal(&entry).is_some(), "{}", entry.display());
        }
        std::fs::remove_file(home.join("clients")).unwrap();
        std::os::unix::fs::symlink(&tree, home.join("secrets.sealed")).unwrap();
        let file = ReadGuard::new(OperatorCredentialFloor::new(None, [home]));
        assert_eq!(file.identities.len(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn a_file_swapped_for_a_link_after_it_was_admitted_is_refused_at_open() {
        let planted = planted();
        let project = planted.root.join("project");
        let file = project.join("a.rs");
        write(&file);
        let walk = GuardedWalk::begin(planted.guard(), &project).unwrap();
        assert!(walk.admits(&file));
        std::fs::remove_file(&file).unwrap();
        std::os::unix::fs::symlink(&planted.credentials[1], &file).unwrap();
        assert_eq!(
            walk.open(&file).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_home_reached_through_a_linked_root_is_still_that_home() {
        let planted = planted();
        let alias = planted.root.join("alias");
        std::os::unix::fs::symlink(planted.os_home.join(".cairn"), &alias).unwrap();
        let walk = GuardedWalk::begin(planted.guard(), &alias).unwrap();
        assert_eq!(walk.notice(), Some(SKIPPED_CREDENTIALS_NOTICE));
        assert!(!walk.admits(&alias.join("mcp_auth_secret")));
        assert!(!walk.admits(&alias.join("clients/laptop.json")));
        assert!(walk.admits(&alias.join("notes.json")));
    }
}
