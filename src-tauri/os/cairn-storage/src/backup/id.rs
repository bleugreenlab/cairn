//! Snapshot ids: `YYYYMMDDTHHMMSSZ-<6 hex>`, the UTC capture second and a
//! random suffix, so ids sort lexically by time and two captures in one second
//! still differ.

use chrono::{DateTime, NaiveDateTime, Utc};
use serde::{Deserialize, Serialize};

const TIME_FORMAT: &str = "%Y%m%dT%H%M%SZ";
const TIME_LEN: usize = 16;
const SUFFIX_LEN: usize = 6;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct SnapshotId(String);

impl SnapshotId {
    pub fn mint(now: DateTime<Utc>) -> Self {
        let suffix: u32 = rand::random::<u32>() & 0x00ff_ffff;
        Self(format!("{}-{suffix:06x}", now.format(TIME_FORMAT)))
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        let invalid = || format!("invalid snapshot id {text:?}: expected YYYYMMDDTHHMMSSZ-xxxxxx");
        let (time, suffix) = text.split_once('-').ok_or_else(invalid)?;
        if time.len() != TIME_LEN
            || suffix.len() != SUFFIX_LEN
            || !suffix
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || NaiveDateTime::parse_from_str(time, TIME_FORMAT).is_err()
        {
            return Err(invalid());
        }
        Ok(Self(text.to_string()))
    }

    /// The second the id was minted in.
    pub fn created_at(&self) -> DateTime<Utc> {
        NaiveDateTime::parse_from_str(&self.0[..TIME_LEN], TIME_FORMAT)
            .expect("validated at construction")
            .and_utc()
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for SnapshotId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for SnapshotId {
    type Error = String;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

impl From<SnapshotId> for String {
    fn from(id: SnapshotId) -> Self {
        id.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn ids_round_trip_sort_by_time_and_refuse_other_shapes() {
        let early = Utc.with_ymd_and_hms(2026, 12, 11, 7, 5, 9).unwrap();
        let late = Utc.with_ymd_and_hms(2026, 12, 11, 7, 5, 10).unwrap();
        let a = SnapshotId::mint(early);
        let b = SnapshotId::mint(late);
        assert!(a.as_str().starts_with("20261211T070509Z-"));
        assert!(a < b);
        assert_eq!(a.created_at(), early);
        assert_eq!(SnapshotId::parse(a.as_str()).unwrap(), a);
        let json = serde_json::to_string(&a).unwrap();
        assert_eq!(serde_json::from_str::<SnapshotId>(&json).unwrap(), a);
        for bad in [
            "",
            "20261211T070509Z",
            "20261211T070509Z-ABCDEF",
            "20261311T070509Z-abcdef",
            "20261211T070509Z-abcdef/..",
            "../20261211T070509Z-abcde",
        ] {
            assert!(SnapshotId::parse(bad).is_err(), "{bad:?}");
        }
    }
}
