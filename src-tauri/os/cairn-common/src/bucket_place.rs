use cairn_uri::bucket::encoded_path;
use cairn_uri::percent::{decode_component, encode_component};

pub use cairn_uri::bucket::{
    canonical_segments, validate_segment, validate_segments, MAX_ENCODED_BYTES, MAX_SEGMENTS,
};

use crate::authorization::{AuthorityAction, AuthorityMutation, AuthorityPlace, AuthorityScope};

const PLACE_PREFIX: &str = "cairn://p/";
const BUCKETS_SEGMENT: &str = "buckets";

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BucketPlace {
    pub project_id: String,
    pub thread_id: String,
    pub bucket_id: String,
    pub path: Vec<String>,
}

impl BucketPlace {
    pub fn new(
        project_id: impl Into<String>,
        thread_id: impl Into<String>,
        bucket_id: impl Into<String>,
        path: Vec<String>,
    ) -> Result<Self, String> {
        let place = Self {
            project_id: project_id.into(),
            thread_id: thread_id.into(),
            bucket_id: bucket_id.into(),
            path,
        };
        for (what, id) in [
            ("project", &place.project_id),
            ("thread", &place.thread_id),
            ("bucket", &place.bucket_id),
        ] {
            validate_segment(id, id).map_err(|error| format!("invalid {what} id: {error}"))?;
        }
        validate_segments(&place.path)?;
        Ok(place)
    }

    pub fn to_canonical_uri(&self) -> String {
        let mut uri = format!(
            "{PLACE_PREFIX}{}/@{}/{BUCKETS_SEGMENT}/{}",
            encode_component(&self.project_id),
            encode_component(&self.thread_id),
            encode_component(&self.bucket_id)
        );
        if !self.path.is_empty() {
            uri.push('/');
            uri.push_str(&encoded_path(&self.path));
        }
        uri
    }

    pub fn parse_canonical(uri: &str) -> Option<Self> {
        let rest = uri.strip_prefix(PLACE_PREFIX)?;
        let mut parts = rest.split('/');
        let project_id = decode_component(parts.next()?).ok()?;
        let thread_id = decode_component(parts.next()?.strip_prefix('@')?).ok()?;
        if parts.next()? != BUCKETS_SEGMENT {
            return None;
        }
        let bucket_id = decode_component(parts.next()?).ok()?;
        let path = parts
            .map(|part| decode_component(part).ok())
            .collect::<Option<Vec<_>>>()?;
        let place = Self::new(project_id, thread_id, bucket_id, path).ok()?;
        (place.to_canonical_uri() == uri).then_some(place)
    }

    pub fn contains(&self, other: &BucketPlace) -> bool {
        self.project_id == other.project_id
            && self.thread_id == other.thread_id
            && self.bucket_id == other.bucket_id
            && other.path.len() >= self.path.len()
            && other.path[..self.path.len()] == self.path[..]
    }

    pub fn ancestors(&self) -> Vec<BucketPlace> {
        (0..=self.path.len())
            .rev()
            .map(|depth| BucketPlace {
                path: self.path[..depth].to_vec(),
                ..self.clone()
            })
            .collect()
    }

    pub fn place(&self) -> AuthorityPlace {
        AuthorityPlace::Resource {
            canonical_uri: self.to_canonical_uri(),
        }
    }

    pub fn scope(&self, action: AuthorityAction) -> AuthorityScope {
        AuthorityScope::new(self.place(), action)
    }

    pub fn display_path(&self) -> String {
        self.path.join("/")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BucketAct {
    Read,
    Create,
    Update,
    Delete,
}

impl BucketAct {
    pub const ALL: [BucketAct; 4] = [
        BucketAct::Read,
        BucketAct::Create,
        BucketAct::Update,
        BucketAct::Delete,
    ];

    pub fn action(self) -> AuthorityAction {
        match self {
            BucketAct::Read => AuthorityAction::Read,
            _ => AuthorityAction::Write,
        }
    }

    pub fn mutation(self) -> Option<AuthorityMutation> {
        match self {
            BucketAct::Read => None,
            BucketAct::Create => Some(AuthorityMutation::Create),
            BucketAct::Update => Some(AuthorityMutation::Update),
            BucketAct::Delete => Some(AuthorityMutation::Delete),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            BucketAct::Read => "read",
            BucketAct::Create => "create",
            BucketAct::Update => "update",
            BucketAct::Delete => "delete",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BucketMode {
    ReadOnly,
    ReadWrite,
    Append,
}

impl BucketMode {
    pub fn as_str(self) -> &'static str {
        match self {
            BucketMode::ReadOnly => "read",
            BucketMode::ReadWrite => "read and write",
            BucketMode::Append => "append (create only)",
        }
    }

    pub fn short(self) -> &'static str {
        match self {
            BucketMode::ReadOnly => "ro",
            BucketMode::ReadWrite => "rw",
            BucketMode::Append => "append",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw {
            "ro" | "read" | "read_only" => Ok(BucketMode::ReadOnly),
            "rw" | "read_write" => Ok(BucketMode::ReadWrite),
            "append" => Ok(BucketMode::Append),
            other => Err(format!(
                "unknown bucket mode '{other}'; expected ro, rw or append"
            )),
        }
    }

    pub fn acts(self) -> &'static [BucketAct] {
        match self {
            BucketMode::ReadOnly => &[BucketAct::Read],
            BucketMode::ReadWrite => &BucketAct::ALL,
            BucketMode::Append => &[BucketAct::Create],
        }
    }

    pub fn grants(self) -> Vec<(AuthorityAction, Option<Vec<AuthorityMutation>>)> {
        match self {
            BucketMode::ReadOnly => vec![(AuthorityAction::Read, None)],
            BucketMode::ReadWrite => vec![
                (AuthorityAction::Read, None),
                (AuthorityAction::Write, None),
            ],
            BucketMode::Append => vec![(
                AuthorityAction::Write,
                Some(vec![AuthorityMutation::Create]),
            )],
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BucketAccessSet {
    pub read: bool,
    pub create: bool,
    pub update: bool,
    pub delete: bool,
}

impl BucketAccessSet {
    pub fn from_acts(acts: &[BucketAct]) -> Self {
        let mut set = Self::default();
        for act in acts {
            set.allow(*act);
        }
        set
    }

    pub fn allow(&mut self, act: BucketAct) {
        match act {
            BucketAct::Read => self.read = true,
            BucketAct::Create => self.create = true,
            BucketAct::Update => self.update = true,
            BucketAct::Delete => self.delete = true,
        }
    }

    pub fn allows(&self, act: BucketAct) -> bool {
        match act {
            BucketAct::Read => self.read,
            BucketAct::Create => self.create,
            BucketAct::Update => self.update,
            BucketAct::Delete => self.delete,
        }
    }

    pub fn covers(&self, mode: BucketMode) -> bool {
        mode.acts().iter().all(|act| self.allows(*act))
    }

    pub fn describe(&self) -> String {
        let acts: Vec<&str> = BucketAct::ALL
            .into_iter()
            .filter(|act| self.allows(*act))
            .map(BucketAct::as_str)
            .collect();
        if acts.is_empty() {
            "nothing".to_string()
        } else {
            acts.join(", ")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn place(path: &[&str]) -> BucketPlace {
        BucketPlace::new(
            "proj",
            "thread-1",
            "bkt-1",
            path.iter().map(|s| s.to_string()).collect(),
        )
        .unwrap()
    }

    #[test]
    fn containment_is_by_whole_segment() {
        let data = place(&["data"]);
        assert!(data.contains(&place(&["data"])));
        assert!(data.contains(&place(&["data", "x"])));
        assert!(!data.contains(&place(&["database"])));
        assert!(!data.contains(&place(&["dat"])));
        assert!(!place(&["data", "x"]).contains(&data));
        assert!(place(&[]).contains(&place(&["a", "b"])));
        let other_bucket = BucketPlace::new("proj", "thread-1", "bkt-2", vec!["data".into()]);
        assert!(!data.contains(&other_bucket.unwrap()));
        let other_thread = BucketPlace::new("proj", "thread-2", "bkt-1", vec!["data".into()]);
        assert!(!data.contains(&other_thread.unwrap()));
    }

    #[test]
    fn the_canonical_key_round_trips_and_nothing_else_parses() {
        let deep = place(&["data", "a b", "café", "%2e"]);
        let uri = deep.to_canonical_uri();
        assert_eq!(
            uri,
            "cairn://p/proj/@thread-1/buckets/bkt-1/data/a%20b/caf%C3%A9/%252e"
        );
        assert_eq!(BucketPlace::parse_canonical(&uri), Some(deep));
        let root = place(&[]);
        assert_eq!(
            BucketPlace::parse_canonical(&root.to_canonical_uri()),
            Some(root)
        );
        for other in [
            "cairn://p/proj/@thread-1/buckets/bkt-1/caf%c3%a9",
            "cairn://p/proj/@thread-1/buckets/bkt-1/%61",
            "cairn://p/proj/@thread-1/buckets/bkt-1/",
            "cairn://p/proj/@thread-1/buckets/bkt-1/..",
            "cairn://p/proj/t/thread-1/buckets/bkt-1",
            "cairn://p/cairn/6110/attachments/1",
            "cairn://dev/launch-ticket",
        ] {
            assert_eq!(BucketPlace::parse_canonical(other), None, "{other}");
        }
    }

    #[test]
    fn the_authority_key_never_resolves_as_an_address() {
        for path in [&[][..], &["data"][..], &["data", "run-7", "a.json"][..]] {
            let key = place(path).to_canonical_uri();
            let resolved = cairn_uri::parse_uri(&key).map(cairn_uri::delegate_thread_descendant);
            assert!(!matches!(resolved, Some(Ok(_))), "{key}: {resolved:?}");
        }
    }

    #[test]
    fn ancestors_run_from_the_place_to_the_root() {
        let ancestors = place(&["a", "b"]).ancestors();
        assert_eq!(
            ancestors,
            vec![place(&["a", "b"]), place(&["a"]), place(&[])]
        );
    }

    #[test]
    fn modes_name_their_acts_and_an_access_set_caps_them() {
        let mut ro = BucketAccessSet::default();
        ro.allow(BucketAct::Read);
        assert!(ro.covers(BucketMode::ReadOnly));
        assert!(!ro.covers(BucketMode::ReadWrite));
        assert!(!ro.covers(BucketMode::Append));
        let mut append = BucketAccessSet::default();
        append.allow(BucketAct::Create);
        assert!(append.covers(BucketMode::Append));
        assert!(!append.covers(BucketMode::ReadOnly));
        assert_eq!(append.describe(), "create");
        assert_eq!(BucketAct::Read.mutation(), None);
        assert_eq!(BucketAct::Update.action(), AuthorityAction::Write);
    }
}
