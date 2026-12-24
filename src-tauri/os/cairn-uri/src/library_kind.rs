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
    Addon,
    Agent,
    Recipe,
    Skill,
    Response,
    Route,
    Workflow,
}

impl LibraryKind {
    pub const ALL: [LibraryKind; 7] = [
        LibraryKind::Addon,
        LibraryKind::Agent,
        LibraryKind::Recipe,
        LibraryKind::Skill,
        LibraryKind::Response,
        LibraryKind::Route,
        LibraryKind::Workflow,
    ];

    pub fn dir(self) -> &'static str {
        match self {
            LibraryKind::Agent => "agents",
            LibraryKind::Addon => "addons",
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
            LibraryKind::Addon => "addon",
            LibraryKind::Recipe => "recipe",
            LibraryKind::Skill => "skill",
            LibraryKind::Response => "response",
            LibraryKind::Route => "route",
            LibraryKind::Workflow => "workflow",
        }
    }

    pub fn from_dir(dir: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.dir() == dir)
    }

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
