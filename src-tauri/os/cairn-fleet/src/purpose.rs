#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PurposeKey(String);

impl PurposeKey {
    pub fn main_cadence(project_id: &str, check: &str, platform: &str) -> Self {
        Self(format!("main-cadence:{project_id}:{check}:{platform}"))
    }

    pub fn from_persisted(key: String) -> Self {
        Self(key)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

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

pub fn stamp(unix_ms: u64) -> String {
    cairn_platform::clock::stamp_millis_with_seconds(unix_ms as i64)
        .unwrap_or_else(|| format!("unix ms {unix_ms}"))
}
