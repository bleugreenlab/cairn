//! The one place a project's `.cairn/` is named and its bytes fetched.
//!
//! Other production modules use these helpers rather than naming project paths.
//! Live reads preserve uncommitted checkout edits; immutable reads use the
//! caller's object store, which need not be the checkout's Git database.

use std::path::{Path, PathBuf};

use crate::library::{self, ProjectLayer};

pub const PROJECT_DIR: &str = ".cairn";
pub const CONFIG_REL_PATH: &str = ".cairn/config.yaml";
/// A project's own list of paths search leaves out, in gitignore syntax. It is
/// read from the indexed commit, so it is reviewed like any other change.
pub const SEARCHIGNORE_REL_PATH: &str = ".cairn/searchignore";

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

#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum ConfigRevision {
    InTreeCommit(String),
    InTreeCheckout,
    WorkspaceCommit { project_id: String, sha: String },
}

impl ConfigRevision {
    /// Only immutable, project-scoped configuration can govern durable evidence.
    pub fn validate_for_project(&self, project: &str) -> Result<(), String> {
        match self {
            Self::InTreeCommit(sha) if !sha.is_empty() => Ok(()),
            Self::WorkspaceCommit { project_id, sha }
                if project_id == project && !project_id.is_empty() && !sha.is_empty() =>
            {
                Ok(())
            }
            _ => Err("check provenance must name an immutable revision of this project".into()),
        }
    }

    pub fn in_tree_commit(&self) -> Option<&str> {
        match self {
            Self::InTreeCommit(sha) => Some(sha),
            _ => None,
        }
    }

    pub fn workspace_commit(&self) -> Option<(&str, &str)> {
        match self {
            Self::WorkspaceCommit { project_id, sha } => Some((project_id, sha)),
            _ => None,
        }
    }

    /// Decode explicit storage coordinates. Missing legacy provenance stays unknown.
    pub fn from_storage(
        source: Option<&str>,
        commit: Option<&str>,
        project: Option<&str>,
        store: Option<&str>,
    ) -> Result<Option<Self>, String> {
        match (source, commit, project, store) {
            (None, None, None, None) => Ok(None),
            (Some("in_tree"), Some(sha), None, None) if !sha.is_empty() => {
                Ok(Some(Self::InTreeCommit(sha.into())))
            }
            (Some("workspace"), None, Some(project_id), Some(sha))
                if !project_id.is_empty() && !sha.is_empty() =>
            {
                Ok(Some(Self::WorkspaceCommit {
                    project_id: project_id.into(),
                    sha: sha.into(),
                }))
            }
            _ => Err("invalid stored check configuration revision".into()),
        }
    }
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
        assert_eq!(
            ConfigRevision::from_storage(None, None, None, None).unwrap(),
            None
        );
        assert_eq!(
            ConfigRevision::from_storage(Some("in_tree"), Some("code"), None, None).unwrap(),
            Some(ConfigRevision::InTreeCommit("code".into()))
        );
        assert_eq!(
            ConfigRevision::from_storage(Some("workspace"), None, Some("project"), Some("store"))
                .unwrap(),
            Some(ConfigRevision::WorkspaceCommit {
                project_id: "project".into(),
                sha: "store".into()
            })
        );
        for columns in [
            (None, Some("code"), None, None),
            (Some("in_tree"), Some(""), None, None),
            (
                Some("workspace"),
                Some("code"),
                Some("project"),
                Some("store"),
            ),
            (Some("workspace"), None, Some("project"), None),
        ] {
            assert!(
                ConfigRevision::from_storage(columns.0, columns.1, columns.2, columns.3).is_err()
            );
        }
        assert!(ConfigRevision::InTreeCheckout
            .validate_for_project("project")
            .is_err());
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

/// The stored value of `projects.config_source`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigSourceKind {
    /// The checkout's `.cairn/`, read live or at a code commit.
    InTree,
    /// The append-only store under `<cairn-home>/project-config/<project-id>/`.
    Workspace,
}

impl ConfigSourceKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InTree => "in_tree",
            Self::Workspace => "workspace",
        }
    }

    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "in_tree" => Ok(Self::InTree),
            "workspace" => Ok(Self::Workspace),
            other => Err(format!("unknown project config source '{other}'")),
        }
    }
}
