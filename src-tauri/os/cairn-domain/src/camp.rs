use serde::{Deserialize, Serialize};

pub const BASE_CAMP_SLUG: &str = "base";

pub const CAMP_SLUG_MAX_LEN: usize = 64;

pub fn validate_camp_slug(slug: &str) -> Result<(), String> {
    if slug.is_empty() || slug.len() > CAMP_SLUG_MAX_LEN {
        return Err(format!(
            "camp slug must be 1 to {CAMP_SLUG_MAX_LEN} characters"
        ));
    }
    if slug == BASE_CAMP_SLUG {
        return Err("camp slug `base` is reserved for the project's base camp".into());
    }
    if !slug.starts_with(|c: char| c.is_ascii_lowercase()) {
        return Err("camp slug must start with a lowercase letter".into());
    }
    if !slug
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
        || slug.ends_with('-')
        || slug.contains("--")
    {
        return Err(
            "camp slug may contain only lowercase letters, digits and single hyphens, and may not end with a hyphen"
                .into(),
        );
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CampKind {
    Base,
    Camp,
}

impl CampKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Base => "base",
            Self::Camp => "camp",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "base" => Some(Self::Base),
            "camp" => Some(Self::Camp),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CampStatus {
    Active,
    Archived,
}

impl CampStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Archived => "archived",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "active" => Some(Self::Active),
            "archived" => Some(Self::Archived),
            _ => None,
        }
    }
}

pub const OPERATOR_MEMBER_KEY: &str = "operator";

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CampSubject {
    Thread { thread_id: String },
    Operator,
}

impl CampSubject {
    // WHY: move-to-team rekeys every stored id column, member rows included; the
    // operator key is not an id and must be left alone.
    pub fn key(&self) -> String {
        match self {
            Self::Thread { thread_id } => thread_id.clone(),
            Self::Operator => OPERATOR_MEMBER_KEY.to_string(),
        }
    }

    pub fn thread_id(&self) -> Option<&str> {
        match self {
            Self::Thread { thread_id } => Some(thread_id),
            Self::Operator => None,
        }
    }

    pub fn key_is_thread(key: &str) -> bool {
        key != OPERATOR_MEMBER_KEY
    }

    pub fn from_key(key: &str) -> Self {
        if Self::key_is_thread(key) {
            Self::Thread {
                thread_id: key.to_string(),
            }
        } else {
            Self::Operator
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Camp {
    pub id: String,
    pub project_id: String,
    pub slug: String,
    pub title: String,
    pub kind: CampKind,
    pub status: CampStatus,
    pub archived_at: Option<i64>,
    pub created_at: i64,
    pub updated_at: i64,
}

impl Camp {
    pub fn is_base(&self) -> bool {
        self.kind == CampKind::Base
    }

    pub fn is_archived(&self) -> bool {
        self.status == CampStatus::Archived
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CampMember {
    pub subject_key: String,
    pub subject: CampSubject,
    pub since: i64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn member_keys_round_trip() {
        assert!(!CampSubject::key_is_thread(OPERATOR_MEMBER_KEY));
        assert_eq!(CampSubject::from_key("operator"), CampSubject::Operator);
        let thread = CampSubject::Thread {
            thread_id: "6f1c0a52-8f0e-4d55-9c1a-2b8d3a1e7f00".into(),
        };
        assert_eq!(thread.key(), "6f1c0a52-8f0e-4d55-9c1a-2b8d3a1e7f00");
        assert!(CampSubject::key_is_thread(&thread.key()));
    }

    #[test]
    fn slugs_are_address_segments_and_base_is_reserved() {
        for good in ["git-free", "m6082", "a"] {
            assert!(validate_camp_slug(good).is_ok(), "{good}");
        }
        for bad in [
            "",
            "base",
            "9lives",
            "two--hyphens",
            "trailing-",
            "has space",
        ] {
            assert!(validate_camp_slug(bad).is_err(), "{bad}");
        }
        assert!(validate_camp_slug(&"a".repeat(CAMP_SLUG_MAX_LEN + 1)).is_err());
    }
}
