//! The one place a project's `.cairn/` is named and its bytes fetched.
//!
//! Other production modules use these helpers rather than naming project paths.
//! Live reads preserve uncommitted checkout edits; immutable reads use the
//! caller's object store, which need not be the checkout's Git database.

use std::path::{Path, PathBuf};

use crate::library::{self, ProjectLayer};

pub const PROJECT_DIR: &str = ".cairn";
pub const CONFIG_REL_PATH: &str = ".cairn/config.yaml";

/// Reads one repository-relative file at an immutable commit.
pub trait TreeReader {
    fn file_at(&self, commit: &str, rel_path: &str) -> Result<Option<Vec<u8>>, String>;
}

/// Immutable access injected by core. It never reads the code checkout.
pub trait WorkspaceSnapshotAccess: Send + Sync {
    fn project_id(&self) -> &str;
    fn sha(&self) -> &str;
    fn file(&self, path: &str) -> Result<Option<Vec<u8>>, String>;
    fn definitions_root(&self) -> &Path;
}

pub enum ProjectConfigSource<'a> {
    InTree {
        checkout: &'a Path,
    },
    Workspace {
        snapshot: &'a dyn WorkspaceSnapshotAccess,
    },
}

pub enum Revision<'a> {
    Live,
    At {
        commit: &'a str,
        reader: &'a dyn TreeReader,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigRevision {
    InTreeCommit(String),
    InTreeCheckout,
    WorkspaceCommit { project_id: String, sha: String },
}

pub struct Resolved {
    pub bytes: Option<Vec<u8>>,
    pub governing: ConfigRevision,
}

/// The underlying reader's diagnostic, left unchanged for caller-specific context.
#[derive(Debug)]
pub struct ResolveError(String);

impl std::fmt::Display for ResolveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ResolveError {}

pub fn resolve(src: &ProjectConfigSource<'_>, rev: Revision<'_>) -> Result<Resolved, ResolveError> {
    let checkout = match src {
        ProjectConfigSource::Workspace { snapshot } => {
            return Ok(Resolved {
                bytes: snapshot.file("config.yaml").map_err(ResolveError)?,
                governing: ConfigRevision::WorkspaceCommit {
                    project_id: snapshot.project_id().to_owned(),
                    sha: snapshot.sha().to_owned(),
                },
            });
        }
        ProjectConfigSource::InTree { checkout } => checkout,
    };
    match rev {
        Revision::Live => {
            let bytes = match std::fs::read(live_config_path(checkout)) {
                Ok(bytes) => Some(bytes),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => return Err(ResolveError(error.to_string())),
            };
            Ok(Resolved {
                bytes,
                governing: ConfigRevision::InTreeCheckout,
            })
        }
        Revision::At { commit, reader } => Ok(Resolved {
            bytes: reader
                .file_at(commit, CONFIG_REL_PATH)
                .map_err(ResolveError)?,
            governing: ConfigRevision::InTreeCommit(commit.to_owned()),
        }),
    }
}

pub fn live_config_path(checkout: &Path) -> PathBuf {
    checkout.join(CONFIG_REL_PATH)
}

pub fn library_dir(checkout: &Path) -> PathBuf {
    checkout.join(PROJECT_DIR)
}

pub fn library_kind_dir(checkout: &Path, kind_dir: &str) -> PathBuf {
    library_dir(checkout).join(kind_dir)
}

/// Select the definitions root separately from the registered checkout identity.
/// InTree retains the registry's trust; Workspace is committed managed content.
pub fn library_root(
    source: &ProjectConfigSource<'_>,
    project_key: &str,
    checkout_identity: &Path,
) -> ProjectLayer {
    match source {
        ProjectConfigSource::InTree { checkout } => library::trust::project_layer(checkout),
        ProjectConfigSource::Workspace { snapshot } => ProjectLayer {
            key: project_key.to_owned(),
            path: checkout_identity.to_owned(),
            definitions_root: snapshot.definitions_root().to_owned(),
            trust: library::ProjectTrust::Trusted,
            pinned: true,
        },
    }
}

pub fn tree_rel(sub: &str) -> String {
    format!("{PROJECT_DIR}/{sub}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_pins_provenance_for_live_and_code_revisions() {
        struct Snapshot {
            bytes: Option<Vec<u8>>,
            fail: bool,
        }
        impl WorkspaceSnapshotAccess for Snapshot {
            fn project_id(&self) -> &str {
                "stable-project"
            }
            fn sha(&self) -> &str {
                "pinned-store-commit"
            }
            fn definitions_root(&self) -> &Path {
                Path::new("/unused")
            }
            fn file(&self, path: &str) -> Result<Option<Vec<u8>>, String> {
                assert_eq!(path, "config.yaml");
                if self.fail {
                    Err("corrupt store".into())
                } else {
                    Ok(self.bytes.clone())
                }
            }
        }
        struct Forbidden;
        impl TreeReader for Forbidden {
            fn file_at(&self, _: &str, _: &str) -> Result<Option<Vec<u8>>, String> {
                panic!("Workspace resolver consulted the code repository")
            }
        }
        for bytes in [None, Some(vec![0xff, 0x01])] {
            let snapshot = Snapshot {
                bytes: bytes.clone(),
                fail: false,
            };
            let source = ProjectConfigSource::Workspace {
                snapshot: &snapshot,
            };
            for revision in [
                Revision::Live,
                Revision::At {
                    commit: "code-sha",
                    reader: &Forbidden,
                },
            ] {
                let resolved = resolve(&source, revision).unwrap();
                assert_eq!(resolved.bytes, bytes);
                assert_eq!(
                    resolved.governing,
                    ConfigRevision::WorkspaceCommit {
                        project_id: "stable-project".into(),
                        sha: "pinned-store-commit".into()
                    }
                );
            }
        }
        let broken = Snapshot {
            bytes: None,
            fail: true,
        };
        assert_eq!(
            resolve(
                &ProjectConfigSource::Workspace { snapshot: &broken },
                Revision::Live
            )
            .err()
            .unwrap()
            .to_string(),
            "corrupt store"
        );
    }

    #[test]
    fn live_keeps_checkout_provenance_without_requiring_a_commit() {
        let checkout = tempfile::tempdir().unwrap();
        let source = ProjectConfigSource::InTree {
            checkout: checkout.path(),
        };
        let missing = resolve(&source, Revision::Live).unwrap();
        assert_eq!(missing.governing, ConfigRevision::InTreeCheckout);
        assert_eq!(missing.bytes, None);
        std::fs::create_dir(library_dir(checkout.path())).unwrap();
        std::fs::write(live_config_path(checkout.path()), b"edited").unwrap();
        let live = resolve(&source, Revision::Live).unwrap();
        assert_eq!(live.governing, ConfigRevision::InTreeCheckout);
        assert_eq!(live.bytes.as_deref(), Some(b"edited".as_slice()));
    }

    #[test]
    fn immutable_reads_keep_reader_bytes_and_never_fall_back_to_live() {
        struct Reader(Option<Vec<u8>>);
        impl TreeReader for Reader {
            fn file_at(&self, commit: &str, path: &str) -> Result<Option<Vec<u8>>, String> {
                assert_eq!(commit, "sealed");
                assert_eq!(path, CONFIG_REL_PATH);
                Ok(self.0.clone())
            }
        }
        let checkout = tempfile::tempdir().unwrap();
        std::fs::create_dir(library_dir(checkout.path())).unwrap();
        std::fs::write(live_config_path(checkout.path()), b"live").unwrap();
        let source = ProjectConfigSource::InTree {
            checkout: checkout.path(),
        };
        for bytes in [None, Some(vec![0xff])] {
            let reader = Reader(bytes.clone());
            let resolved = resolve(
                &source,
                Revision::At {
                    commit: "sealed",
                    reader: &reader,
                },
            )
            .unwrap();
            assert_eq!(
                resolved.governing,
                ConfigRevision::InTreeCommit("sealed".into())
            );
            assert_eq!(resolved.bytes, bytes);
        }
    }
}
