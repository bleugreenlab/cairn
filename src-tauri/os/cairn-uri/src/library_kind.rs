//! The library kinds: the definitions that resolve by bare name across the
//! project, workspace and pack layers, and whose plural is both the layer
//! directory they live in and the `<kind>` segment of a pack item address
//! (`cairn://packs/<pack>/<kind>/<name>`).
//!
//! The vocabulary lives here rather than in `cairn-config` because the grammar
//! has to name it and this crate must build for wasm32; `cairn-config`
//! re-exports it as `cairn_config::library::LibraryKind`.

use std::fmt;

/// The library kinds that resolve by bare name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "lowercase")
)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub enum LibraryKind {
    Agent,
    Recipe,
    Skill,
    Response,
    Route,
    Workflow,
}

impl LibraryKind {
    pub const ALL: [LibraryKind; 6] = [
        LibraryKind::Agent,
        LibraryKind::Recipe,
        LibraryKind::Skill,
        LibraryKind::Response,
        LibraryKind::Route,
        LibraryKind::Workflow,
    ];

    /// The directory a layer keeps this kind in, which is also the plural
    /// segment of its URIs.
    pub fn dir(self) -> &'static str {
        match self {
            LibraryKind::Agent => "agents",
            LibraryKind::Recipe => "recipes",
            LibraryKind::Skill => "skills",
            LibraryKind::Response => "responses",
            LibraryKind::Route => "routes",
            LibraryKind::Workflow => "workflows",
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            LibraryKind::Agent => "agent",
            LibraryKind::Recipe => "recipe",
            LibraryKind::Skill => "skill",
            LibraryKind::Response => "response",
            LibraryKind::Route => "route",
            LibraryKind::Workflow => "workflow",
        }
    }

    /// The kind whose plural directory is `dir`: the reading the grammar
    /// gives a pack item address's `<kind>` segment.
    pub fn from_dir(dir: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.dir() == dir)
    }

    /// A kind by its singular (`agent`) or plural (`agents`) name.
    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|kind| kind.as_str() == value || kind.dir() == value)
    }
}

impl fmt::Display for LibraryKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
