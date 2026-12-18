/// The question a dispatched work item answers.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PurposeKey(String);

impl PurposeKey {
    /// The standing question "what is this check's whole-suite verdict on this
    /// project's default branch, on this platform" (one main-cadence lane).
    ///
    /// Deliberately free of the tip being attested: a newer tip is a newer
    /// answer to the same question. The cadence itself never arms a successor
    /// while a lane's run is live, so in practice this retires only a run an
    /// earlier process left behind.
    pub fn main_cadence(project_id: &str, check: &str, platform: &str) -> Self {
        Self(format!("main-cadence:{project_id}:{check}:{platform}"))
    }

    /// A key as it was written to the debt journal, or as an operator named it.
    pub fn from_persisted(key: String) -> Self {
        Self(key)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The suite and platform of a main-cadence question, or `None` for a key
    /// that names some other question. Read from the end, because a project
    /// id is the one part a caller does not choose the shape of.
    pub fn main_cadence_lane(&self) -> Option<(&str, &str)> {
        let rest = self.0.strip_prefix("main-cadence:")?;
        let (rest, platform) = rest.rsplit_once(':')?;
        let (_, check) = rest.rsplit_once(':')?;
        Some((check, platform))
    }
}

impl std::fmt::Display for PurposeKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// A unix-millisecond instant as an operator reads it.
pub fn stamp(unix_ms: u64) -> String {
    cairn_platform::clock::stamp_millis_with_seconds(unix_ms as i64)
        .unwrap_or_else(|| format!("unix ms {unix_ms}"))
}
