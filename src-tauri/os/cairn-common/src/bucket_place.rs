//! A place inside a thread-owned bucket, as authority sees it.
//!
//! A bucket is addressed to people and agents by names
//! (`cairn://p/<key>/<thread>[/<child>]/buckets/<name>[/<path>]`), but names
//! are not identities: a thread can be renamed and a former name reused
//! (tenet 1517), and a bucket name is unique only among live buckets. Authority
//! therefore keys a bucket place by ids, as [`crate::authorization::AuthorityPlace::SecretSlot`]
//! keys a slot by its minted reference. [`BucketPlace::to_canonical_uri`] is
//! that key.
//!
//! Containment is by decoded path segment: `data` covers `data/x` and not
//! `database`. Every path reaches a place only through [`canonical_segments`],
//! which decodes each segment exactly once and refuses anything that could
//! name a different path after a second decode or a filesystem walk (`..`,
//! `.`, an empty segment, an embedded `/` or `\`, control bytes), so no
//! spelling of a path escapes the prefix a grant names.

use cairn_uri::percent::{decode_component, encode_component};

use crate::authorization::{AuthorityAction, AuthorityMutation, AuthorityPlace, AuthorityScope};

/// The most segments a bucket path may have.
pub const MAX_SEGMENTS: usize = 64;
/// The most bytes a bucket path may take once canonically encoded.
pub const MAX_ENCODED_BYTES: usize = 1024;

const PLACE_PREFIX: &str = "cairn://p/";
const BUCKETS_SEGMENT: &str = "buckets";

/// A decoded segment that can name exactly one path element.
fn validate_segment(segment: &str, raw: &str) -> Result<(), String> {
    if segment.is_empty() {
        return Err(format!(
            "bucket path '{raw}' has an empty segment; a path may not contain '//'"
        ));
    }
    if segment == "." || segment == ".." {
        return Err(format!(
            "bucket path '{raw}' has a '{segment}' segment; a path names its folders literally"
        ));
    }
    if let Some(bad) = segment
        .chars()
        .find(|c| matches!(c, '/' | '\\') || c.is_control())
    {
        return Err(format!(
            "bucket path '{raw}' has a segment containing {bad:?}, which no path segment may hold"
        ));
    }
    Ok(())
}

/// The canonical, decoded segments of a bucket path, or why it names none.
///
/// `raw_path` is the part after the bucket's name, without its leading `/`.
/// Each segment is percent-decoded exactly once, so `%252e%252e` stays the
/// literal segment `%2e%2e` and never becomes `..`. One trailing `/` is
/// dropped; an empty path is the bucket root. Storage keys a bucket object's
/// path with this same function, so the place authority matches is the path
/// the index stores.
pub fn canonical_segments(raw_path: &str) -> Result<Vec<String>, String> {
    if raw_path.contains(['?', '#']) {
        return Err(format!(
            "bucket path '{raw_path}' contains '?' or '#'; encode them as %3F and %23"
        ));
    }
    let trimmed = raw_path.strip_suffix('/').unwrap_or(raw_path);
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    let mut segments = Vec::new();
    for raw in trimmed.split('/') {
        let segment = decode_component(raw)
            .map_err(|_| format!("bucket path '{raw_path}' has a malformed percent escape"))?;
        validate_segment(&segment, raw_path)?;
        segments.push(segment);
    }
    if segments.len() > MAX_SEGMENTS {
        return Err(format!(
            "bucket path '{raw_path}' has {} segments; at most {MAX_SEGMENTS} are allowed",
            segments.len()
        ));
    }
    let encoded = encoded_path(&segments).len();
    if encoded > MAX_ENCODED_BYTES {
        return Err(format!(
            "bucket path '{raw_path}' is {encoded} bytes encoded; at most {MAX_ENCODED_BYTES} are allowed"
        ));
    }
    Ok(segments)
}

fn encoded_path(segments: &[String]) -> String {
    segments
        .iter()
        .map(|segment| encode_component(segment))
        .collect::<Vec<_>>()
        .join("/")
}

/// One bucket, or one folder or object in it, keyed by ids.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BucketPlace {
    pub project_id: String,
    /// The owning thread, by id.
    pub thread_id: String,
    /// The bucket, by id: a bucket deleted and recreated under its name is a
    /// different place.
    pub bucket_id: String,
    /// Decoded segments below the bucket root; empty for the root.
    pub path: Vec<String>,
}

impl BucketPlace {
    /// A place from resolved ids and canonical segments. Refuses an empty id
    /// or a segment [`canonical_segments`] would not have produced.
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
        let joined = place.path.join("/");
        for segment in &place.path {
            validate_segment(segment, &joined)?;
        }
        if place.path.len() > MAX_SEGMENTS || encoded_path(&place.path).len() > MAX_ENCODED_BYTES {
            return Err(format!("bucket path '{joined}' is too long"));
        }
        Ok(place)
    }

    /// The authority key: `cairn://p/{project_id}/@{thread_id}/buckets/{bucket_id}[/{seg}…]`,
    /// every byte outside the RFC 3986 unreserved set percent-encoded in
    /// uppercase hex.
    ///
    /// This is an authority key, never an address: it is not rendered to a
    /// person or an agent (summaries name places through names resolved at
    /// render time), and no URI grammar registers it as a resource shape.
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

    /// The strict inverse of [`Self::to_canonical_uri`]: a string that does
    /// not round-trip byte for byte is not a bucket place.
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

    /// Whether `other` is this place or lies beneath it, by whole segments.
    pub fn contains(&self, other: &BucketPlace) -> bool {
        self.project_id == other.project_id
            && self.thread_id == other.thread_id
            && self.bucket_id == other.bucket_id
            && other.path.len() >= self.path.len()
            && other.path[..self.path.len()] == self.path[..]
    }

    /// This place and every place above it, up to the bucket root.
    pub fn ancestors(&self) -> Vec<BucketPlace> {
        (0..=self.path.len())
            .rev()
            .map(|depth| BucketPlace {
                path: self.path[..depth].to_vec(),
                ..self.clone()
            })
            .collect()
    }

    /// The authority place this bucket place is.
    pub fn place(&self) -> AuthorityPlace {
        AuthorityPlace::Resource {
            canonical_uri: self.to_canonical_uri(),
        }
    }

    /// The authority scope of `action` here.
    pub fn scope(&self, action: AuthorityAction) -> AuthorityScope {
        AuthorityScope::new(self.place(), action)
    }

    /// The path as a person reads it, `/`-joined and decoded; empty at the root.
    pub fn display_path(&self) -> String {
        self.path.join("/")
    }
}

/// The user-facing bucket address, parsed into the names it uses. Resolving
/// the names to ids, and so to a [`BucketPlace`], is the bucket store's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketAddress {
    pub project_key: String,
    pub thread: String,
    /// The child thread, for `cairn://p/<key>/<thread>/<child>/buckets/…`.
    pub child: Option<String>,
    pub bucket: String,
    /// Canonical decoded segments; empty for the bucket root.
    pub path: Vec<String>,
}

impl BucketAddress {
    /// Parse `cairn://p/<key>/<thread>[/<child>]/buckets/<name>[/<path>]`.
    pub fn parse(raw: &str) -> Result<Self, String> {
        let refuse = |why: &str| format!("'{raw}' is not a bucket address: {why}");
        let rest = raw
            .strip_prefix(PLACE_PREFIX)
            .ok_or_else(|| refuse("it must start with cairn://p/"))?;
        if rest.contains(['?', '#']) {
            return Err(refuse("a bucket address takes no query or fragment"));
        }
        let parts: Vec<&str> = rest.splitn(6, '/').collect();
        let (project_key, thread, child, after) = match parts.as_slice() {
            [key, thread, buckets, after @ ..] if *buckets == BUCKETS_SEGMENT => {
                (*key, *thread, None, after.join("/"))
            }
            [key, thread, child, buckets, after @ ..] if *buckets == BUCKETS_SEGMENT => {
                (*key, *thread, Some(*child), after.join("/"))
            }
            _ => {
                return Err(refuse(
                    "expected cairn://p/<project>/<thread>[/<child>]/buckets/<name>[/<path>]",
                ))
            }
        };
        if project_key.is_empty() {
            return Err(refuse("it names no project"));
        }
        cairn_uri::thread_name::validate_thread_name(thread).map_err(|e| refuse(&e))?;
        if let Some(child) = child {
            cairn_uri::thread_name::validate_child_thread_name(child).map_err(|e| refuse(&e))?;
        }
        let (bucket, path) = match after.split_once('/') {
            Some((bucket, path)) => (bucket, path),
            None => (after.as_str(), ""),
        };
        let bucket = decode_component(bucket).map_err(|_| refuse("malformed bucket name"))?;
        validate_segment(&bucket, raw).map_err(|_| refuse("it names no bucket"))?;
        Ok(Self {
            project_key: project_key.to_string(),
            thread: thread.to_string(),
            child: child.map(str::to_string),
            bucket,
            path: canonical_segments(path)?,
        })
    }
}

/// One act at a bucket place.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BucketAct {
    Read,
    /// Writing a path that holds no object.
    Create,
    /// Overwriting a path that holds an object.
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

    /// The mutation the act states: none for a read.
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

/// The access a grant at a bucket place confers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BucketMode {
    /// `Read`.
    ReadOnly,
    /// `Read` and `Write`.
    ReadWrite,
    /// `Write` narrowed to `Create`: new paths only, never an overwrite or a
    /// delete.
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

    /// The acts the mode allows.
    pub fn acts(self) -> &'static [BucketAct] {
        match self {
            BucketMode::ReadOnly => &[BucketAct::Read],
            BucketMode::ReadWrite => &BucketAct::ALL,
            BucketMode::Append => &[BucketAct::Create],
        }
    }

    /// The grants the mode mints: each scope's action, and the mutations it
    /// is narrowed to (`None` for an unnarrowed action).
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

/// Which acts a holder may perform at a place: what a thread may hand on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BucketAccessSet {
    pub read: bool,
    pub create: bool,
    pub update: bool,
    pub delete: bool,
}

impl BucketAccessSet {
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

    /// Whether every act `mode` allows is in this set.
    pub fn covers(&self, mode: BucketMode) -> bool {
        mode.acts().iter().all(|act| self.allows(*act))
    }

    /// The set as a person reads it, e.g. `read, create`.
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
    fn traversal_and_ambiguous_spellings_are_refused() {
        for raw in [
            "..", "a/..", ".", "a/./b", "a//b", "%2e%2e", "%2E", "a%2Fb", "a%5Cb", "a\\b", "%4",
            "a%4", "%zz", "a%00b", "a\u{0}b", "a\nb", "a?b", "a#b", "/a",
        ] {
            assert!(canonical_segments(raw).is_err(), "{raw:?} must be refused");
        }
    }

    #[test]
    fn segments_decode_exactly_once() {
        assert_eq!(canonical_segments("%61/b").unwrap(), vec!["a", "b"]);
        assert_eq!(canonical_segments("%252e%252e").unwrap(), vec!["%2e%2e"]);
        assert_eq!(canonical_segments("a/b/").unwrap(), vec!["a", "b"]);
        assert!(canonical_segments("").unwrap().is_empty());
        assert!(canonical_segments("/").unwrap().is_empty());
        assert_eq!(canonical_segments("caf%C3%A9").unwrap(), vec!["café"]);
    }

    #[test]
    fn length_bounds_hold() {
        let many = vec!["a"; MAX_SEGMENTS + 1].join("/");
        assert!(canonical_segments(&many).is_err());
        let long = "a".repeat(MAX_ENCODED_BYTES + 1);
        assert!(canonical_segments(&long).is_err());
        assert!(canonical_segments(&vec!["a"; MAX_SEGMENTS].join("/")).is_ok());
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
            // Not canonical: lowercase hex, an unneeded escape, a trailing
            // slash, a traversal, a name instead of an id marker.
            "cairn://p/proj/@thread-1/buckets/bkt-1/caf%c3%a9",
            "cairn://p/proj/@thread-1/buckets/bkt-1/%61",
            "cairn://p/proj/@thread-1/buckets/bkt-1/",
            "cairn://p/proj/@thread-1/buckets/bkt-1/..",
            "cairn://p/proj/thread-1/buckets/bkt-1",
            "cairn://p/cairn/6110/attachments/1",
            "cairn://dev/launch-ticket",
        ] {
            assert_eq!(BucketPlace::parse_canonical(other), None, "{other}");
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
    fn the_user_address_parses_names_and_a_canonical_path() {
        let address =
            BucketAddress::parse("cairn://p/cairn/storage/buckets/runs/exp%201/a/").unwrap();
        assert_eq!(address.thread, "storage");
        assert_eq!(address.child, None);
        assert_eq!(address.bucket, "runs");
        assert_eq!(address.path, vec!["exp 1", "a"]);
        let child = BucketAddress::parse("cairn://p/cairn/storage/latency/buckets/runs").unwrap();
        assert_eq!(child.child.as_deref(), Some("latency"));
        assert!(child.path.is_empty());
        for bad in [
            "cairn://p/cairn/storage/buckets",
            "cairn://p/cairn/storage/buckets/runs/../x",
            "cairn://p/cairn/storage/buckets/runs?x=1",
            "cairn://p/cairn/storage/chat/buckets/runs",
            "cairn://p/cairn/storage/a/b/buckets/runs",
        ] {
            assert!(BucketAddress::parse(bad).is_err(), "{bad}");
        }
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
