//! Verified Git pack transfer and object-database installation.
//!
//! This module is the gix-free boundary used by the execution fabric. Public
//! values are bytes, paths, counts, and lowercase SHA-1 strings only; Git's
//! internal object and pack types never cross this boundary.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use sha2::{Digest, Sha256};

use crate::pack_index::{index_pack, IndexBounds, IndexError};
use crate::packfile::{pack_scratch_dir, ExecutionPack};

const PACK_FRAME_MAGIC: &[u8; 8] = b"CAIRNPK1";
const PACK_FRAME_VERSION: u16 = 1;

/// One stable object-store envelope for pack and generated index bytes.
pub fn frame_pack(pack: &[u8], index: &[u8]) -> Vec<u8> {
    let mut framed = Vec::with_capacity(26 + pack.len() + index.len());
    framed.extend_from_slice(PACK_FRAME_MAGIC);
    framed.extend_from_slice(&PACK_FRAME_VERSION.to_be_bytes());
    framed.extend_from_slice(&(pack.len() as u64).to_be_bytes());
    framed.extend_from_slice(&(index.len() as u64).to_be_bytes());
    framed.extend_from_slice(pack);
    framed.extend_from_slice(index);
    framed
}

#[derive(Clone)]
pub struct ValidatedObjectPack {
    pub pack: Vec<u8>,
    pub index: Vec<u8>,
    pub framed: Vec<u8>,
    pub content_hash: String,
    pub pack_checksum: String,
}

pub fn validate_pack_bytes(pack: Vec<u8>) -> Result<ValidatedObjectPack, String> {
    let validated = validate_pack(&pack, PackLimits::default(), &std::env::temp_dir())
        .map_err(|error| format!("validate object pack: {error}"))?;
    let index = validated.index;
    let framed = frame_pack(&pack, &index);
    Ok(ValidatedObjectPack {
        content_hash: content_sha256(&framed),
        pack_checksum: validated.manifest.pack_checksum,
        pack,
        index,
        framed,
    })
}

pub fn content_sha256(bytes: &[u8]) -> String {
    hex_hash(hash_bytes(bytes))
}

/// [`content_sha256`] over bytes that arrive in pieces, so a body streamed to
/// disk is hashed without ever being held whole.
#[derive(Default)]
pub struct ContentHasher(Sha256);

impl ContentHasher {
    pub fn update(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }

    pub fn finish(self) -> String {
        hex_hash(self.0.finalize().into())
    }
}

fn hash_bytes(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn hex_hash(hash: [u8; 32]) -> String {
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Decode the canonical frame. The legacy two-length envelope remains readable
/// so existing execution_history.pack_hash pointers can be cataloged lazily.
pub fn unframe_pack(bytes: &[u8]) -> Result<ExecutionPack, String> {
    if bytes.starts_with(PACK_FRAME_MAGIC) {
        if bytes.len() < 26 {
            return Err("truncated pack frame header".into());
        }
        let version = u16::from_be_bytes(bytes[8..10].try_into().unwrap());
        if version != PACK_FRAME_VERSION {
            return Err(format!("unsupported pack frame version {version}"));
        }
        let pack_len = usize::try_from(u64::from_be_bytes(bytes[10..18].try_into().unwrap()))
            .map_err(|_| "pack length exceeds platform size")?;
        let index_len = usize::try_from(u64::from_be_bytes(bytes[18..26].try_into().unwrap()))
            .map_err(|_| "index length exceeds platform size")?;
        let pack_end = 26usize
            .checked_add(pack_len)
            .ok_or("pack frame length overflow")?;
        let end = pack_end
            .checked_add(index_len)
            .ok_or("pack frame length overflow")?;
        if end != bytes.len() {
            return Err("pack frame length mismatch".into());
        }
        return Ok((bytes[26..pack_end].to_vec(), bytes[pack_end..end].to_vec()));
    }

    unframe_legacy_pack(bytes)
}

fn unframe_legacy_pack(bytes: &[u8]) -> Result<ExecutionPack, String> {
    let take = |offset: usize| -> Result<usize, String> {
        let raw: [u8; 8] = bytes
            .get(offset..offset + 8)
            .ok_or("truncated legacy pack frame")?
            .try_into()
            .unwrap();
        usize::try_from(u64::from_le_bytes(raw))
            .map_err(|_| "legacy length exceeds platform size".into())
    };
    let pack_len = take(0)?;
    let pack_end = 8usize
        .checked_add(pack_len)
        .ok_or("legacy pack length overflow")?;
    let index_len = take(pack_end)?;
    let index_start = pack_end + 8;
    let end = index_start
        .checked_add(index_len)
        .ok_or("legacy index length overflow")?;
    if end != bytes.len() {
        return Err("legacy pack frame length mismatch".into());
    }
    Ok((
        bytes[8..pack_end].to_vec(),
        bytes[index_start..end].to_vec(),
    ))
}

const SHA1_HEX_LEN: usize = 40;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct PackLimits {
    max_pack_bytes: u64,
    max_object_count: u64,
    max_inflated_bytes: u64,
}

impl Default for PackLimits {
    fn default() -> Self {
        Self {
            max_pack_bytes: 512 * 1024 * 1024,
            max_object_count: 1_000_000,
            max_inflated_bytes: 4 * 1024 * 1024 * 1024,
        }
    }
}

impl PackLimits {
    /// Limits narrower than the defaults, so a test can cross every bound
    /// with a repository small enough to build in milliseconds.
    pub fn new(max_pack_bytes: u64, max_object_count: u64, max_inflated_bytes: u64) -> Self {
        Self {
            max_pack_bytes,
            max_object_count,
            max_inflated_bytes,
        }
    }

    pub fn max_pack_bytes(&self) -> u64 {
        self.max_pack_bytes
    }
}

/// Which transfer bound a pack crossed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LimitDimension {
    PackBytes,
    ObjectCount,
    InflatedBytes,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LimitViolation {
    pub dimension: LimitDimension,
    pub actual: u64,
    pub limit: u64,
}

impl std::fmt::Display for LimitViolation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let bound = match self.dimension {
            LimitDimension::PackBytes => "byte",
            LimitDimension::ObjectCount => "object",
            LimitDimension::InflatedBytes => "inflated byte",
        };
        write!(
            formatter,
            "pack exceeds {bound} limit: {} > {}",
            self.actual, self.limit
        )
    }
}

/// Why a received pack was refused: a transfer bound, or anything else.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PackValidationError {
    Limit(LimitViolation),
    Invalid(String),
}

impl std::fmt::Display for PackValidationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Limit(violation) => violation.fmt(formatter),
            Self::Invalid(message) => formatter.write_str(message),
        }
    }
}

impl From<String> for PackValidationError {
    fn from(message: String) -> Self {
        Self::Invalid(message)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObjectSize {
    pub oid: String,
    pub kind: String,
    /// Canonical, decompressed and undeltified Git object bytes.
    canonical_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PackManifest {
    pub pack_checksum: String,
    pub pack_bytes: u64,
    pub index_bytes: u64,
    pub object_count: u64,
    canonical_bytes: u64,
    pub objects: Vec<ObjectSize>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ValidatedPack {
    pub pack: Vec<u8>,
    pub index: Vec<u8>,
    pub manifest: PackManifest,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstalledPack {
    pub pack_path: PathBuf,
    index_path: PathBuf,
    pub manifest: PackManifest,
    already_present: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClosureManifest {
    commit: String,
    object_count: u64,
    canonical_bytes: u64,
    pub objects: Vec<ObjectSize>,
}

/// Build a complete, non-thin pack containing objects reachable from `wants`
/// but not reachable from `haves`. Returns `None` when the accepted haves fully
/// cover every want.
pub fn build_reachable_pack(
    repository: &Path,
    wants: &[String],
    haves: &[String],
) -> Result<Option<ExecutionPack>, String> {
    if wants.is_empty() {
        return Err("at least one wanted commit is required".into());
    }
    validate_oids(wants.iter().chain(haves))?;

    let mut args = vec!["rev-list", "--objects"];
    for want in wants {
        args.push(want);
    }
    if !haves.is_empty() {
        args.push("--not");
        for have in haves {
            args.push(have);
        }
    }
    // Each line stays "<oid> [path]": pack-objects pairs delta candidates by
    // path, and without the names its delta search finds little.
    let listed = git(repository, &args, None, &[])?;
    if listed.trim().is_empty() {
        return Ok(None);
    }
    build_pack_from_oids(repository, &listed).map(Some)
}

/// Build a complete, non-thin pack of exactly `object_ids`, which must all be
/// present in `repository`. The node scratch asks for objects by identity
/// (blob-level want lists) rather than by reachability, so a transfer that was
/// cut off resumes by asking only for what is still missing.
pub fn build_pack_of_objects(
    repository: &Path,
    object_ids: &[String],
) -> Result<ExecutionPack, String> {
    if object_ids.is_empty() {
        return Err("at least one object is required".into());
    }
    validate_oids(object_ids.iter())?;
    let mut listed = String::with_capacity(object_ids.len() * (SHA1_HEX_LEN + 1));
    for oid in object_ids {
        listed.push_str(oid);
        listed.push('\n');
    }
    build_pack_from_oids(repository, &listed)
}

/// The commits among `candidates` that `repository` holds, in their order.
///
/// A have the store does not know cannot narrow a pack, and handed to
/// `rev-list --not` it fails the whole walk, so a fetch filters its haves
/// through this first. The executor offers its checkouts' heads, and a head
/// can be a commit sealed there and not yet received here.
pub fn known_commits(repository: &Path, candidates: &[String]) -> Result<Vec<String>, String> {
    validate_oids(candidates)?;
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    let mut input = candidates.join("\n");
    input.push('\n');
    let checked = git(
        repository,
        &["cat-file", "--batch-check=%(objectname) %(objecttype)"],
        Some(input.as_bytes()),
        &[],
    )?;
    Ok(checked
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let oid = fields.next()?;
            (fields.next() == Some("commit")).then(|| oid.to_owned())
        })
        .collect())
}

/// Build the complete AllowDelta object range `base_commit..delta_commit`.
pub fn build_delta_pack(
    repository: &Path,
    delta_commit: &str,
    base_commit: &str,
) -> Result<Option<ExecutionPack>, String> {
    build_reachable_pack(
        repository,
        &[delta_commit.to_owned()],
        &[base_commit.to_owned()],
    )
}

/// Validate a received non-thin pack, derive its v2 index and canonical object
/// manifest, and enforce transfer limits. Indexing occurs against an empty ODB,
/// so a thin pack with an external delta base is rejected.
///
/// The throwaway repository the pack is indexed in is created under `scratch`
/// and removed before returning, on success and failure alike. The caller
/// names `scratch` because only it knows which filesystem it owns: a
/// process-wide temp directory is shared with every other tenant of the host
/// and can be full while the caller's own volume has ample room.
pub fn validate_pack(
    pack: &[u8],
    limits: PackLimits,
    scratch: &Path,
) -> Result<ValidatedPack, String> {
    if pack.len() as u64 > limits.max_pack_bytes {
        return Err(LimitViolation {
            dimension: LimitDimension::PackBytes,
            actual: pack.len() as u64,
            limit: limits.max_pack_bytes,
        }
        .to_string());
    }
    let staging = scratch_tempdir(scratch, ".receive-")
        .map_err(|e| format!("creating pack validation scratch under {e}"))?;
    let received = staging.path().join("received.pack");
    fs::write(&received, pack).map_err(|e| format!("writing quarantined pack: {e}"))?;
    let validated =
        validate_pack_file(&received, limits, scratch).map_err(|error| error.to_string())?;
    let index =
        fs::read(&validated.index_path).map_err(|e| format!("reading derived pack index: {e}"))?;
    Ok(ValidatedPack {
        pack: pack.to_vec(),
        index,
        manifest: validated.manifest,
    })
}

/// A validated pack still on disk, beside the index validation derived for
/// it, in a scratch directory removed when this is dropped. Receivers and
/// producers that move many packs hold one of these at a time, so no more than
/// one pack's bytes is ever resident in memory or scratch at once.
#[derive(Debug)]
pub struct ValidatedPackFile {
    _dir: tempfile::TempDir,
    pub pack_path: PathBuf,
    index_path: PathBuf,
    pub manifest: PackManifest,
}

/// [`validate_pack`] for a pack already in a file. The file is moved into the
/// validation scratch under `scratch`, so the caller's copy is gone either way;
/// on refusal the scratch is removed with it.
pub fn validate_pack_file(
    pack: &Path,
    limits: PackLimits,
    scratch: &Path,
) -> Result<ValidatedPackFile, PackValidationError> {
    let scratch_dir = scratch_tempdir(scratch, ".validate-")
        .map_err(|e| format!("creating pack validation scratch under {e}"))?;
    let pack_path = scratch_dir.path().join("incoming.pack");
    if fs::rename(pack, &pack_path).is_err() {
        fs::copy(pack, &pack_path).map_err(|e| format!("writing quarantined pack: {e}"))?;
        let _ = fs::remove_file(pack);
    }
    let pack_bytes = fs::metadata(&pack_path)
        .map_err(|e| format!("reading quarantined pack: {e}"))?
        .len();
    if pack_bytes > limits.max_pack_bytes {
        return Err(PackValidationError::Limit(LimitViolation {
            dimension: LimitDimension::PackBytes,
            actual: pack_bytes,
            limit: limits.max_pack_bytes,
        }));
    }
    let index_path = scratch_dir.path().join("incoming.idx");
    let manifest = index_quarantined_pack(&pack_path, &index_path, limits)?;
    Ok(ValidatedPackFile {
        _dir: scratch_dir,
        pack_path,
        index_path,
        manifest,
    })
}

/// Index `pack_path` in process, writing `index_path`, and hold the result to
/// `limits`. Only objects inside the pack can serve as delta bases, so a thin
/// pack is refused; commits whose parents an alternate object database
/// supplies are fine, since indexing never follows links between objects.
fn index_quarantined_pack(
    pack_path: &Path,
    index_path: &Path,
    limits: PackLimits,
) -> Result<PackManifest, PackValidationError> {
    let pack_bytes = fs::metadata(pack_path)
        .map_err(|e| format!("reading quarantined pack: {e}"))?
        .len();
    let bounds = IndexBounds {
        max_objects: limits.max_object_count,
        max_inflated_bytes: limits.max_inflated_bytes,
    };
    let indexed = index_pack(pack_path, bounds).map_err(|error| match error {
        IndexError::Invalid(detail) => {
            PackValidationError::Invalid(format!("invalid or thin pack: {detail}"))
        }
        IndexError::TooManyObjects { actual } => PackValidationError::Limit(LimitViolation {
            dimension: LimitDimension::ObjectCount,
            actual,
            limit: limits.max_object_count,
        }),
        IndexError::TooLarge { actual } => PackValidationError::Limit(LimitViolation {
            dimension: LimitDimension::InflatedBytes,
            actual,
            limit: limits.max_inflated_bytes,
        }),
    })?;
    write_synced(index_path, &indexed.index)?;
    let objects: Vec<ObjectSize> = indexed
        .objects
        .into_iter()
        .map(|object| ObjectSize {
            oid: object.oid,
            kind: object.kind.to_owned(),
            canonical_bytes: object.size,
        })
        .collect();
    let canonical_bytes = objects
        .iter()
        .map(|object| object.canonical_bytes)
        .sum::<u64>();
    Ok(PackManifest {
        pack_checksum: indexed.pack_checksum,
        pack_bytes,
        index_bytes: indexed.index.len() as u64,
        object_count: objects.len() as u64,
        canonical_bytes,
        objects,
    })
}

/// Atomically install an already validated pack into `objects_dir/pack`.
/// Quarantine files are created on the same filesystem, synced, and renamed;
/// reinstallation of the same checksum is idempotent.
pub fn install_pack(
    objects_dir: &Path,
    validated: &ValidatedPack,
) -> Result<InstalledPack, String> {
    install_with(objects_dir, &validated.manifest, |pack, index| {
        write_synced(pack, &validated.pack)?;
        write_synced(index, &validated.index)
    })
}

/// [`install_pack`] for a pack validated on disk. The files are copied, so
/// the validated pack can be installed again elsewhere.
pub fn install_pack_file(
    objects_dir: &Path,
    validated: &ValidatedPackFile,
) -> Result<InstalledPack, String> {
    install_with(objects_dir, &validated.manifest, |pack, index| {
        copy_synced(&validated.pack_path, pack)?;
        copy_synced(&validated.index_path, index)
    })
}

/// What publishing a staged pack needs: its files and identity, and no object
/// list. A receiver of many packs keeps one of these per pack until the
/// closure is proven, so what it holds grows with the pack count, never with
/// the objects the packs carry; an [`InstalledPack`]'s manifest is let go as
/// soon as the pack is staged.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StagedPack {
    pub pack_path: PathBuf,
    index_path: PathBuf,
    pub pack_checksum: String,
    pub pack_bytes: u64,
    pub index_bytes: u64,
}

impl From<InstalledPack> for StagedPack {
    fn from(installed: InstalledPack) -> Self {
        Self {
            pack_path: installed.pack_path,
            index_path: installed.index_path,
            pack_checksum: installed.manifest.pack_checksum,
            pack_bytes: installed.manifest.pack_bytes,
            index_bytes: installed.manifest.index_bytes,
        }
    }
}

/// Move a staged pack into `objects_dir`, which must be on the same volume:
/// how a staged closure is published once proven. Idempotent like
/// [`install_pack`]; the staged files are left in place when the destination
/// already holds the pack.
pub fn publish_staged_pack(objects_dir: &Path, staged: &StagedPack) -> Result<StagedPack, String> {
    let manifest = PackManifest {
        pack_checksum: staged.pack_checksum.clone(),
        pack_bytes: staged.pack_bytes,
        index_bytes: staged.index_bytes,
        object_count: 0,
        canonical_bytes: 0,
        objects: Vec::new(),
    };
    install_with(objects_dir, &manifest, |pack, index| {
        fs::rename(&staged.pack_path, pack).map_err(|e| format!("moving staged pack: {e}"))?;
        fs::rename(&staged.index_path, index).map_err(|e| format!("moving staged index: {e}"))
    })
    .map(StagedPack::from)
}

fn install_with(
    objects_dir: &Path,
    manifest: &PackManifest,
    stage: impl FnOnce(&Path, &Path) -> Result<(), String>,
) -> Result<InstalledPack, String> {
    let pack_dir = objects_dir.join("pack");
    fs::create_dir_all(&pack_dir).map_err(|e| format!("creating pack directory: {e}"))?;
    let stem = format!("pack-{}", manifest.pack_checksum);
    let pack_path = pack_dir.join(format!("{stem}.pack"));
    let index_path = pack_dir.join(format!("{stem}.idx"));
    if pack_path.is_file() && index_path.is_file() {
        return Ok(InstalledPack {
            pack_path,
            index_path,
            manifest: manifest.clone(),
            already_present: true,
        });
    }
    if pack_path.exists() || index_path.exists() {
        return Err(format!("partial existing pack installation for {stem}"));
    }

    let quarantine = tempfile::Builder::new()
        .prefix(".cairn-pack-")
        .tempdir_in(&pack_dir)
        .map_err(|e| format!("creating same-filesystem pack quarantine: {e}"))?;
    let staged_pack = quarantine.path().join(format!("{stem}.pack"));
    let staged_index = quarantine.path().join(format!("{stem}.idx"));
    stage(&staged_pack, &staged_index)?;
    fs::rename(&staged_pack, &pack_path).map_err(|e| format!("publishing pack: {e}"))?;
    if let Err(error) = fs::rename(&staged_index, &index_path) {
        let _ = fs::remove_file(&pack_path);
        return Err(format!("publishing pack index: {error}"));
    }
    // Windows does not expose directory handles through File::open. The pack
    // and index contents are already durable through write_synced; directory
    // fsync is the additional rename-durability seam on platforms that support it.
    #[cfg(not(windows))]
    File::open(&pack_dir)
        .and_then(|directory| directory.sync_all())
        .map_err(|e| format!("syncing pack directory: {e}"))?;
    Ok(InstalledPack {
        pack_path,
        index_path,
        manifest: manifest.clone(),
        already_present: false,
    })
}

/// What [`build_bounded_packs`] sent.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct BoundedPackSummary {
    pub packs: u64,
    pub objects: u64,
    pub pack_bytes: u64,
}

/// One object the closure reaches, as a limit refusal names it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClosureObject {
    pub oid: String,
    pub kind: String,
    /// The path the reachable listing reached it by; `None` for an object
    /// listed without one (a commit, a root tree).
    pub path: Option<String>,
    pub canonical_bytes: u64,
    /// The bytes of the pack that held only this object, when one was built.
    pub packed_bytes: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BoundedPackError {
    /// One object cannot fit a pack within the limits, alone. Deterministic.
    Oversized {
        object: ClosureObject,
        violation: LimitViolation,
    },
    /// The source repository lacks an object the closure reaches.
    SourceMissing(String),
    /// Listing, building or validating failed for another reason.
    Failed(String),
    /// The consumer refused a pack (it went away, or its write failed).
    Stopped(String),
}

impl std::fmt::Display for BoundedPackError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Oversized { object, violation } => write!(
                formatter,
                "{} {} ({} canonical bytes) cannot fit one legal pack: {violation}",
                object.kind, object.oid, object.canonical_bytes
            ),
            Self::SourceMissing(message) | Self::Failed(message) | Self::Stopped(message) => {
                formatter.write_str(message)
            }
        }
    }
}

/// Stops a [`build_bounded_packs`] in progress. Cancelling kills the git
/// child the build is waiting on (with its whole process group), waits for
/// it, and the build returns [`BoundedPackError::Stopped`] with its spool
/// removed. Clones share one flag.
#[derive(Clone, Debug, Default)]
pub struct CancelToken(Arc<AtomicBool>);

impl CancelToken {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

/// How often a cancellable child is checked for exit and for its token.
const CANCEL_POLL: Duration = Duration::from_millis(50);

fn cancelled() -> BoundedPackError {
    BoundedPackError::Stopped("the pack build was cancelled".into())
}

/// One reachable object on its way into a pack.
#[derive(Clone, Debug)]
struct ListedObject {
    oid: String,
    kind: String,
    canonical_bytes: u64,
    disk_bytes: u64,
    path: Option<String>,
}

/// Build the closure [`build_reachable_pack`] would, as a sequence of packs
/// each within `limits`, and hand each to `emit` as it is validated.
///
/// A closure is bounded only by disk and time; each pack is bounded by
/// `limits`. The reachable listing and its object sizes are spooled under
/// `scratch` rather than held, and objects are batched in listing order by
/// count, canonical bytes and their on-disk size. Every candidate pack is
/// non-thin and is indexed against an empty object database before `emit`
/// sees it, which is what proves it carries no delta against an object in
/// another pack. A candidate that exceeds a limit is split in half and
/// rebuilt; one object that exceeds a limit alone is a deterministic refusal
/// naming it. One pack exists at a time: `emit` owns it, and it is gone
/// before the next is built.
///
/// `cancel` is checked between objects and polled while each git child runs;
/// a cancelled build kills that child's process group, reaps it, removes its
/// spool, and returns [`BoundedPackError::Stopped`].
pub fn build_bounded_packs(
    repository: &Path,
    wants: &[String],
    haves: &[String],
    limits: PackLimits,
    scratch: &Path,
    cancel: &CancelToken,
    emit: &mut dyn FnMut(ValidatedPackFile) -> Result<(), String>,
) -> Result<BoundedPackSummary, BoundedPackError> {
    if wants.is_empty() {
        return Err(BoundedPackError::Failed(
            "at least one wanted commit is required".into(),
        ));
    }
    validate_oids(wants.iter().chain(haves)).map_err(BoundedPackError::Failed)?;
    let spool = scratch_tempdir(scratch, ".fetch-spool-")
        .map_err(|e| BoundedPackError::Failed(format!("creating object fetch spool under {e}")))?;
    let listed = spool.path().join("reachable");
    let mut args = vec!["rev-list", "--objects"];
    args.extend(wants.iter().map(String::as_str));
    if !haves.is_empty() {
        args.push("--not");
        args.extend(haves.iter().map(String::as_str));
    }
    let git_command = |args: &[&str]| {
        let mut command = Command::new("git");
        command.current_dir(repository).args(args);
        command
    };
    run_child(
        git_command(&args),
        ChildInput::Null,
        ChildOutput::File(&listed),
        &format!("git {}", args.join(" ")),
        Some(cancel),
    )
    .map_err(ChildError::into_pack_error)?;
    let sized = spool.path().join("sized");
    let size_args = [
        "cat-file",
        "--batch-check=%(objectname) %(objecttype) %(objectsize) %(objectsize:disk) %(rest)",
    ];
    run_child(
        git_command(&size_args),
        ChildInput::File(&listed),
        ChildOutput::File(&sized),
        "git cat-file --batch-check",
        Some(cancel),
    )
    .map_err(ChildError::into_pack_error)?;

    // The on-disk size is the source's representation, which a pack can
    // grow past when it undeltifies, so batches aim at half the byte limit
    // and validation remains the judge.
    let disk_budget = (limits.max_pack_bytes / 2).max(1);
    let reader = std::io::BufReader::new(
        File::open(&sized).map_err(|e| BoundedPackError::Failed(format!("reading spool: {e}")))?,
    );
    let mut summary = BoundedPackSummary::default();
    let mut batch: Vec<ListedObject> = Vec::new();
    let (mut batch_canonical, mut batch_disk) = (0u64, 0u64);
    for line in std::io::BufRead::lines(reader) {
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        let line = line.map_err(|e| BoundedPackError::Failed(format!("reading spool: {e}")))?;
        let object = parse_listed_object(&line)?;
        let over = batch.len() as u64 + 1 > limits.max_object_count
            || batch_canonical.saturating_add(object.canonical_bytes) > limits.max_inflated_bytes
            || batch_disk.saturating_add(object.disk_bytes) > disk_budget;
        if over && !batch.is_empty() {
            pack_batch(
                repository,
                std::mem::take(&mut batch),
                limits,
                spool.path(),
                cancel,
                emit,
                &mut summary,
            )?;
            batch_canonical = 0;
            batch_disk = 0;
        }
        batch_canonical = batch_canonical.saturating_add(object.canonical_bytes);
        batch_disk = batch_disk.saturating_add(object.disk_bytes);
        batch.push(object);
    }
    if !batch.is_empty() {
        pack_batch(
            repository,
            batch,
            limits,
            spool.path(),
            cancel,
            emit,
            &mut summary,
        )?;
    }
    Ok(summary)
}

fn parse_listed_object(line: &str) -> Result<ListedObject, BoundedPackError> {
    let mut fields = line.splitn(5, ' ');
    let oid = fields.next().unwrap_or_default();
    let kind = fields.next().unwrap_or_default();
    if kind == "missing" {
        return Err(BoundedPackError::SourceMissing(format!(
            "the source repository is missing object {oid}, which the closure reaches"
        )));
    }
    let malformed = || BoundedPackError::Failed(format!("malformed object listing line {line:?}"));
    validate_oid(oid).map_err(|_| malformed())?;
    let canonical_bytes = fields
        .next()
        .and_then(|size| size.parse().ok())
        .ok_or_else(malformed)?;
    let disk_bytes = fields
        .next()
        .and_then(|size| size.parse().ok())
        .ok_or_else(malformed)?;
    let path = fields
        .next()
        .map(str::trim_end)
        .filter(|path| !path.is_empty())
        .map(str::to_owned);
    Ok(ListedObject {
        oid: oid.to_owned(),
        kind: kind.to_owned(),
        canonical_bytes,
        disk_bytes,
        path,
    })
}

/// Build, validate and emit `batch` as one or more legal packs.
fn pack_batch(
    repository: &Path,
    batch: Vec<ListedObject>,
    limits: PackLimits,
    scratch: &Path,
    cancel: &CancelToken,
    emit: &mut dyn FnMut(ValidatedPackFile) -> Result<(), String>,
    summary: &mut BoundedPackSummary,
) -> Result<(), BoundedPackError> {
    let mut pending = vec![batch];
    while let Some(batch) = pending.pop() {
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        let built = build_candidate_pack(repository, &batch, scratch, cancel)?;
        let packed_bytes = fs::metadata(&built.1).map(|meta| meta.len()).ok();
        match validate_pack_file(&built.1, limits, scratch) {
            Ok(validated) => {
                drop(built);
                summary.packs += 1;
                summary.objects += validated.manifest.object_count;
                summary.pack_bytes += validated.manifest.pack_bytes;
                emit(validated).map_err(BoundedPackError::Stopped)?;
            }
            Err(PackValidationError::Limit(violation)) if batch.len() == 1 => {
                let object = batch.into_iter().next().unwrap();
                return Err(BoundedPackError::Oversized {
                    object: ClosureObject {
                        oid: object.oid,
                        kind: object.kind,
                        path: object.path,
                        canonical_bytes: object.canonical_bytes,
                        packed_bytes,
                    },
                    violation,
                });
            }
            Err(PackValidationError::Limit(_)) => {
                let mut left = batch;
                let right = left.split_off(left.len() / 2);
                // Popped from the end, so the first half goes out first.
                pending.push(right);
                pending.push(left);
            }
            Err(PackValidationError::Invalid(message)) => {
                return Err(BoundedPackError::Failed(format!(
                    "built pack failed validation: {message}"
                )));
            }
        }
    }
    Ok(())
}

/// `git pack-objects` of exactly `batch`, in a scratch directory the returned
/// guard removes. Without `--thin` Git never writes a delta whose base is
/// outside the pack; a reused delta whose base belongs to another batch is
/// searched again within the batch or written whole. Validation against an
/// empty object database proves it.
fn build_candidate_pack(
    repository: &Path,
    batch: &[ListedObject],
    scratch: &Path,
    cancel: &CancelToken,
) -> Result<(tempfile::TempDir, PathBuf), BoundedPackError> {
    let dir = scratch_tempdir(scratch, ".candidate-")
        .map_err(|e| BoundedPackError::Failed(format!("creating pack scratch under {e}")))?;
    let base = dir.path().join("candidate");
    let mut input = String::with_capacity(batch.len() * (SHA1_HEX_LEN + 2));
    for object in batch {
        input.push_str(&object.oid);
        if let Some(path) = &object.path {
            input.push(' ');
            input.push_str(path);
        }
        input.push('\n');
    }
    let mut command = Command::new("git");
    command
        .current_dir(repository)
        .args([
            "pack-objects",
            "--quiet",
            TRANSPORT_DELTA_WINDOW,
            TRANSPORT_DELTA_DEPTH,
        ])
        .arg(&base);
    let checksum = run_child(
        command,
        ChildInput::Bytes(input.as_bytes()),
        ChildOutput::Captured,
        "git pack-objects",
        Some(cancel),
    )
    .map_err(|error| match error {
        ChildError::Cancelled => cancelled(),
        ChildError::Failed(e) => BoundedPackError::Failed(format!("building a pack: {e}")),
    })?;
    let checksum = String::from_utf8_lossy(&checksum);
    let checksum = checksum.trim();
    validate_oid(checksum).map_err(BoundedPackError::Failed)?;
    let pack = dir.path().join(format!("candidate-{checksum}.pack"));
    Ok((dir, pack))
}

/// Prove `commit`'s closure is complete through a primary and alternate
/// object databases, stopping at `shallow`, without enumerating object sizes:
/// the verdict alone, for a receiver that needs no manifest. Returns how many
/// objects the closure reaches.
pub fn prove_commit_closure(
    primary_objects_dir: &Path,
    alternate_objects_dirs: &[PathBuf],
    shallow: &[String],
    commit: &str,
    scratch: &Path,
) -> Result<u64, String> {
    validate_oid(commit)?;
    validate_oids(shallow)?;
    let plumbing_repo = plumbing_repository(scratch)?;
    if !shallow.is_empty() {
        write_shallow_list(&plumbing_repo.path().join("shallow"), shallow)?;
    }
    let env = odb_env(
        plumbing_repo.path(),
        primary_objects_dir,
        alternate_objects_dirs,
    );
    let kind = git(Path::new("."), &["cat-file", "-t", commit], None, &env)?;
    if kind.trim() != "commit" {
        return Err(format!("object {commit} is not a commit"));
    }
    let listed = plumbing_repo.path().join("closure");
    let mut command = Command::new("git");
    command
        .args(["rev-list", "--objects", "--missing=print", commit])
        .envs(env.iter().cloned());
    run_to_file(command, None, &listed, "git rev-list --objects")?;
    let reader = std::io::BufReader::new(
        File::open(&listed).map_err(|e| format!("reading closure listing: {e}"))?,
    );
    let mut count = 0u64;
    for line in std::io::BufRead::lines(reader) {
        let line = line.map_err(|e| format!("reading closure listing: {e}"))?;
        let oid = line.split_whitespace().next().unwrap_or_default();
        if let Some(missing) = oid.strip_prefix('?') {
            return Err(format!("commit closure is missing object {missing}"));
        }
        validate_oid(oid)?;
        count += 1;
    }
    Ok(count)
}

/// Verify and enumerate the complete commit/tree/blob closure through a primary
/// ODB and zero or more alternate ODB directories.
///
/// `shallow` is the history boundary the closure stops at: commits whose
/// parents the objects deliberately do not hold, as a shallow clone's `shallow`
/// file records them. The walk runs in a throwaway repository that cannot see
/// any repository's own `shallow` file, so the boundary must be passed in;
/// without it a shallow source's never-fetched parent reads as a missing
/// object. Anything missing on the near side of the boundary is still refused.
///
/// The throwaway repository is created under `scratch`, for the same reason
/// [`validate_pack`] takes one.
pub fn verify_commit_closure(
    primary_objects_dir: &Path,
    alternate_objects_dirs: &[PathBuf],
    shallow: &[String],
    commit: &str,
    scratch: &Path,
) -> Result<ClosureManifest, String> {
    validate_oid(commit)?;
    validate_oids(shallow)?;
    let plumbing_repo = plumbing_repository(scratch)?;
    if !shallow.is_empty() {
        write_shallow_list(&plumbing_repo.path().join("shallow"), shallow)?;
    }
    let env = odb_env(
        plumbing_repo.path(),
        primary_objects_dir,
        alternate_objects_dirs,
    );
    let kind = git(Path::new("."), &["cat-file", "-t", commit], None, &env)?;
    if kind.trim() != "commit" {
        return Err(format!("object {commit} is not a commit"));
    }
    let listed = git(
        Path::new("."),
        &["rev-list", "--objects", "--missing=print", commit],
        None,
        &env,
    )?;
    let mut oids = Vec::new();
    for line in listed.lines() {
        let oid = line.split_whitespace().next().unwrap_or_default();
        if let Some(missing) = oid.strip_prefix('?') {
            return Err(format!("commit closure is missing object {missing}"));
        }
        validate_oid(oid)?;
        oids.push(oid.to_owned());
    }
    let objects = canonical_object_sizes(
        plumbing_repo.path(),
        primary_objects_dir,
        alternate_objects_dirs,
        &oids,
    )?;
    let canonical_bytes = objects.iter().map(|object| object.canonical_bytes).sum();
    Ok(ClosureManifest {
        commit: commit.to_owned(),
        object_count: objects.len() as u64,
        canonical_bytes,
        objects,
    })
}

/// The most boundary commits one transfer may declare. A `--depth` clone has
/// one per branch tip it was cut at; this bound only refuses a degenerate list
/// before it becomes an oversized header.
pub const MAX_SHALLOW_BOUNDARY_COMMITS: usize = 512;

/// The commits `repository` records in its `shallow` file, sorted. A complete
/// repository has none. Works for bare and non-bare repositories alike.
pub fn shallow_commits(repository: &Path) -> Result<Vec<String>, String> {
    let listed = git(
        repository,
        &["rev-parse", "--git-path", "shallow"],
        None,
        &[],
    )?;
    let path = PathBuf::from(listed.trim());
    let path = if path.is_absolute() {
        path
    } else {
        repository.join(path)
    };
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(format!("reading {}: {error}", path.display())),
    };
    let commits: BTreeSet<String> = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect();
    let commits: Vec<String> = commits.into_iter().collect();
    validate_oids(&commits)?;
    Ok(commits)
}

/// The part of `repository`'s shallow boundary that the history of `commit`
/// reaches: what a receiver of `commit`'s closure must also treat as shallow.
/// Empty, without walking anything, for a complete repository.
pub fn shallow_boundary(repository: &Path, commit: &str) -> Result<Vec<String>, String> {
    validate_oid(commit)?;
    let shallow = shallow_commits(repository)?;
    if shallow.is_empty() {
        return Ok(shallow);
    }
    // Run inside the repository, so Git honors the same boundary it reports.
    let history = git(repository, &["rev-list", commit], None, &[])?;
    let reached: BTreeSet<&str> = history.lines().map(str::trim).collect();
    Ok(shallow
        .into_iter()
        .filter(|boundary| reached.contains(boundary.as_str()))
        .collect())
}

/// `commit`'s direct parents as `repository` sees them: none for a root commit
/// or for one on the repository's shallow boundary, whose parents it does not
/// hold.
pub fn commit_parents(repository: &Path, commit: &str) -> Result<Vec<String>, String> {
    validate_oid(commit)?;
    let listed = git(
        repository,
        &["rev-list", "--parents", "-n", "1", commit],
        None,
        &[],
    )?;
    Ok(listed
        .split_whitespace()
        .skip(1)
        .map(str::to_owned)
        .collect())
}

/// Add `boundary` to `repository`'s `shallow` file, so every later walk of the
/// repository stops where its objects deliberately stop. Entries already
/// recorded are kept. Returns whether the file changed.
pub fn extend_shallow_boundary(repository: &Path, boundary: &[String]) -> Result<bool, String> {
    validate_oids(boundary)?;
    if boundary.is_empty() {
        return Ok(false);
    }
    let existing = shallow_commits(repository)?;
    let mut merged: BTreeSet<String> = existing.iter().cloned().collect();
    merged.extend(boundary.iter().cloned());
    if merged.len() == existing.len() {
        return Ok(false);
    }
    let listed = git(
        repository,
        &["rev-parse", "--git-path", "shallow"],
        None,
        &[],
    )?;
    let path = PathBuf::from(listed.trim());
    let path = if path.is_absolute() {
        path
    } else {
        repository.join(path)
    };
    let merged: Vec<String> = merged.into_iter().collect();
    write_shallow_list(&path, &merged)?;
    Ok(true)
}

/// Encode a shallow boundary as one header value: space-separated commit IDs.
pub fn encode_shallow_boundary(boundary: &[String]) -> Result<String, String> {
    validate_oids(boundary)?;
    if boundary.len() > MAX_SHALLOW_BOUNDARY_COMMITS {
        return Err(format!(
            "shallow boundary of {} commits exceeds the transfer limit of {MAX_SHALLOW_BOUNDARY_COMMITS}",
            boundary.len()
        ));
    }
    Ok(boundary.join(" "))
}

/// Parse a header value [`encode_shallow_boundary`] produced.
pub fn parse_shallow_boundary(value: &str) -> Result<Vec<String>, String> {
    let boundary: Vec<String> = value.split_whitespace().map(str::to_owned).collect();
    if boundary.len() > MAX_SHALLOW_BOUNDARY_COMMITS {
        return Err(format!(
            "shallow boundary of {} commits exceeds the transfer limit of {MAX_SHALLOW_BOUNDARY_COMMITS}",
            boundary.len()
        ));
    }
    validate_oids(&boundary)?;
    Ok(boundary)
}

/// Atomically replace a `shallow` file with `commits`, one per line.
fn write_shallow_list(path: &Path, commits: &[String]) -> Result<(), String> {
    let directory = path
        .parent()
        .ok_or_else(|| format!("shallow file {} has no parent", path.display()))?;
    let mut staged = tempfile::Builder::new()
        .prefix(".cairn-shallow-")
        .tempfile_in(directory)
        .map_err(|e| format!("staging shallow file: {e}"))?;
    for commit in commits {
        writeln!(staged, "{commit}").map_err(|e| format!("writing shallow file: {e}"))?;
    }
    staged
        .as_file()
        .sync_all()
        .map_err(|e| format!("syncing shallow file: {e}"))?;
    staged
        .persist(path)
        .map_err(|e| format!("publishing shallow file {}: {}", path.display(), e.error))?;
    Ok(())
}

/// Return canonical sizes for object IDs resolved through primary plus
/// alternates, using the throwaway `plumbing_git_dir` as the repository.
fn canonical_object_sizes(
    plumbing_git_dir: &Path,
    primary_objects_dir: &Path,
    alternate_objects_dirs: &[PathBuf],
    object_ids: &[String],
) -> Result<Vec<ObjectSize>, String> {
    validate_oids(object_ids)?;
    let mut input = object_ids.join("\n");
    if !input.is_empty() {
        input.push('\n');
    }
    let output = git(
        Path::new("."),
        &[
            "cat-file",
            "--batch-check=%(objectname) %(objecttype) %(objectsize)",
        ],
        Some(input.as_bytes()),
        &odb_env(
            plumbing_git_dir,
            primary_objects_dir,
            alternate_objects_dirs,
        ),
    )?;
    let mut result = Vec::with_capacity(object_ids.len());
    for line in output.lines() {
        let fields: Vec<_> = line.split_whitespace().collect();
        if fields.len() != 3 || fields[1] == "missing" {
            return Err(format!("unable to resolve canonical object size: {line}"));
        }
        validate_oid(fields[0])?;
        let canonical_bytes = fields[2]
            .parse::<u64>()
            .map_err(|e| format!("invalid canonical object size in {line:?}: {e}"))?;
        result.push(ObjectSize {
            oid: fields[0].to_owned(),
            kind: fields[1].to_owned(),
            canonical_bytes,
        });
    }
    if result.len() != object_ids.len() {
        return Err("git cat-file returned an incomplete size manifest".into());
    }
    Ok(result)
}

/// Delta search for transport packs. Git reuses a stored delta whose base is
/// in the pack and searches this window for the rest; a store filled from
/// undeltified packs has few deltas to reuse, and without a search every
/// object in it would travel whole. Passed explicitly so a repository's
/// `pack.window`/`pack.depth` cannot change what crosses the wire.
const TRANSPORT_DELTA_WINDOW: &str = "--window=10";
const TRANSPORT_DELTA_DEPTH: &str = "--depth=50";

/// `git pack-objects` of the `<oid> [path]` lines in `object_ids`. Without
/// `--thin` Git never writes a delta whose base is outside the pack, so the
/// pack is self-contained whatever the delta search finds.
fn build_pack_from_oids(repository: &Path, object_ids: &str) -> Result<ExecutionPack, String> {
    let scratch = pack_scratch_dir(repository)?;
    let base = scratch.path().join("range");
    let mut child = Command::new("git")
        .current_dir(repository)
        .args([
            "pack-objects",
            "--quiet",
            TRANSPORT_DELTA_WINDOW,
            TRANSPORT_DELTA_DEPTH,
        ])
        .arg(&base)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawning git pack-objects: {e}"))?;
    child
        .stdin
        .take()
        .unwrap()
        .write_all(object_ids.as_bytes())
        .map_err(|e| e.to_string())?;
    let output = child.wait_with_output().map_err(|e| e.to_string())?;
    if !output.status.success() {
        return Err(format!(
            "git pack-objects failed: {}",
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    let checksum = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    validate_oid(&checksum)?;
    let pack = fs::read(scratch.path().join(format!("range-{checksum}.pack")))
        .map_err(|e| e.to_string())?;
    let index = fs::read(scratch.path().join(format!("range-{checksum}.idx")))
        .map_err(|e| e.to_string())?;
    Ok((pack, index))
}

/// Copy `from` to a new file at `to`, durable before it is published.
///
/// The flush goes through the handle the bytes were written with: Windows'
/// `FlushFileBuffers` refuses a read-only handle, and git packs are read-only,
/// so neither reopening the copy read-only nor reopening it writable after
/// `fs::copy` carried the read-only attribute across can sync it. The source's
/// permissions are applied only once the bytes are on disk.
fn copy_synced(from: &Path, to: &Path) -> Result<(), String> {
    let mut source = File::open(from).map_err(|e| format!("opening {}: {e}", from.display()))?;
    let permissions = source
        .metadata()
        .map_err(|e| format!("reading {}: {e}", from.display()))?
        .permissions();
    let mut destination = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(to)
        .map_err(|e| format!("creating {}: {e}", to.display()))?;
    std::io::copy(&mut source, &mut destination)
        .map_err(|e| format!("copying {}: {e}", from.display()))?;
    destination
        .sync_all()
        .map_err(|e| format!("syncing {}: {e}", to.display()))?;
    drop(destination);
    fs::set_permissions(to, permissions)
        .map_err(|e| format!("setting permissions on {}: {e}", to.display()))
}

/// Run git in `cwd` with its standard output written to `stdout` and its
/// standard input, if any, read from a file: for listings too large to hold.
fn run_to_file(
    command: Command,
    stdin: Option<&Path>,
    stdout: &Path,
    name: &str,
) -> Result<(), String> {
    let input = match stdin {
        Some(path) => ChildInput::File(path),
        None => ChildInput::Null,
    };
    run_child(command, input, ChildOutput::File(stdout), name, None)
        .map(drop)
        .map_err(ChildError::into_message)
}

/// What a child reads on its standard input.
enum ChildInput<'a> {
    Null,
    File(&'a Path),
    /// Written from a thread while the output drains, so a batch command
    /// that answers each input line never deadlocks on full pipes.
    Bytes(&'a [u8]),
}

/// Where a child's standard output goes.
enum ChildOutput<'a> {
    /// Created (truncated) and written directly, for listings too large to hold.
    File(&'a Path),
    /// Returned by [`run_child`].
    Captured,
}

enum ChildError {
    Cancelled,
    Failed(String),
}

impl ChildError {
    fn into_message(self) -> String {
        match self {
            Self::Cancelled => "cancelled".into(),
            Self::Failed(message) => message,
        }
    }

    fn into_pack_error(self) -> BoundedPackError {
        match self {
            Self::Cancelled => cancelled(),
            Self::Failed(message) => BoundedPackError::Failed(message),
        }
    }
}

/// Run `command` to completion and return its captured standard output.
///
/// With a `cancel` token the child leads its own process group (on Unix) and
/// is polled every [`CANCEL_POLL`]; a cancel kills the group, reaps the
/// child, and answers [`ChildError::Cancelled`]. On Windows the child itself
/// is killed: the git plumbing run here (`rev-list`, `cat-file`,
/// `pack-objects`) starts no helpers of its own.
fn run_child(
    mut command: Command,
    input: ChildInput<'_>,
    output: ChildOutput<'_>,
    name: &str,
    cancel: Option<&CancelToken>,
) -> Result<Vec<u8>, ChildError> {
    if cancel.is_some_and(CancelToken::is_cancelled) {
        return Err(ChildError::Cancelled);
    }
    let failed = |message: String| ChildError::Failed(message);
    let stdin = match input {
        ChildInput::Null => Stdio::null(),
        ChildInput::File(path) => {
            Stdio::from(File::open(path).map_err(|e| failed(format!("opening {name} input: {e}")))?)
        }
        ChildInput::Bytes(_) => Stdio::piped(),
    };
    let stdout = match output {
        ChildOutput::File(path) => Stdio::from(
            File::create(path).map_err(|e| failed(format!("creating {name} output: {e}")))?,
        ),
        ChildOutput::Captured => Stdio::piped(),
    };
    command.stdin(stdin).stdout(stdout).stderr(Stdio::piped());
    #[cfg(unix)]
    if cancel.is_some() {
        std::os::unix::process::CommandExt::process_group(&mut command, 0);
    }
    let mut child = command
        .spawn()
        .map_err(|e| failed(format!("spawning {name}: {e}")))?;
    let writer = match input {
        ChildInput::Bytes(bytes) => {
            let bytes = bytes.to_vec();
            let mut pipe = child.stdin.take().expect("stdin was piped");
            Some(std::thread::spawn(move || pipe.write_all(&bytes)))
        }
        _ => None,
    };
    let drain = |pipe: Option<Box<dyn Read + Send>>| {
        pipe.map(|mut pipe| {
            std::thread::spawn(move || {
                let mut bytes = Vec::new();
                let _ = pipe.read_to_end(&mut bytes);
                bytes
            })
        })
    };
    let stdout = drain(
        child
            .stdout
            .take()
            .map(|pipe| Box::new(pipe) as Box<dyn Read + Send>),
    );
    let stderr = drain(
        child
            .stderr
            .take()
            .map(|pipe| Box::new(pipe) as Box<dyn Read + Send>),
    );
    let waited = match cancel {
        None => child.wait().map_err(|e| e.to_string()).map(Some),
        Some(cancel) => wait_unless_cancelled(&mut child, cancel),
    };
    let stdout = stdout
        .and_then(|reader| reader.join().ok())
        .unwrap_or_default();
    let stderr = stderr
        .and_then(|reader| reader.join().ok())
        .unwrap_or_default();
    let written = writer.map(|writer| writer.join());
    let status = match waited {
        Ok(Some(status)) => status,
        Ok(None) => return Err(ChildError::Cancelled),
        Err(error) => return Err(failed(format!("waiting for {name}: {error}"))),
    };
    if let Some(written) = written {
        written
            .map_err(|_| failed(format!("{name} input writer panicked")))?
            .map_err(|e| failed(format!("writing {name} input: {e}")))?;
    }
    if !status.success() {
        return Err(failed(format!(
            "{name} failed: {}",
            String::from_utf8_lossy(&stderr).trim()
        )));
    }
    Ok(stdout)
}

/// Wait for `child`, or kill its process group and reap it once `cancel`
/// fires (`Ok(None)`).
fn wait_unless_cancelled(
    child: &mut Child,
    cancel: &CancelToken,
) -> Result<Option<std::process::ExitStatus>, String> {
    loop {
        if cancel.is_cancelled() {
            kill_process_tree(child);
            child.wait().map_err(|e| e.to_string())?;
            return Ok(None);
        }
        match child.try_wait() {
            Ok(Some(status)) => return Ok(Some(status)),
            Ok(None) => std::thread::sleep(CANCEL_POLL),
            Err(error) => {
                kill_process_tree(child);
                let _ = child.wait();
                return Err(error.to_string());
            }
        }
    }
}

/// Kill `child` and, on Unix, every process in the group it leads.
fn kill_process_tree(child: &mut Child) {
    #[cfg(unix)]
    {
        // SAFETY: killpg only sends a signal; the group is the one this child
        // was spawned to lead, and its leader has not been reaped yet, so the
        // id cannot have been reused.
        unsafe {
            libc::killpg(child.id() as libc::pid_t, libc::SIGKILL);
        }
    }
    let _ = child.kill();
}

fn write_synced(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let mut file = File::create(path).map_err(|e| format!("creating {}: {e}", path.display()))?;
    file.write_all(bytes)
        .map_err(|e| format!("writing {}: {e}", path.display()))?;
    file.sync_all()
        .map_err(|e| format!("syncing {}: {e}", path.display()))
}

/// A uniquely named directory under `parent`, removed when dropped. The error
/// names `parent`, so a refusal says which filesystem could not take it.
fn scratch_tempdir(parent: &Path, prefix: &str) -> Result<tempfile::TempDir, String> {
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(parent)
        .map_err(|e| format!("{}: {e}", parent.display()))
}

fn plumbing_repository(scratch: &Path) -> Result<tempfile::TempDir, String> {
    let repo = scratch_tempdir(scratch, ".closure-")
        .map_err(|e| format!("creating plumbing repository under {e}"))?;
    // host-default-branch: a throwaway repository for object plumbing; no ref
    // in it is ever read.
    let output = Command::new("git")
        .args(["init", "--bare", "--quiet"])
        .arg(repo.path())
        .output()
        .map_err(|e| format!("initializing plumbing repository: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "initializing plumbing repository: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(repo)
}

fn odb_env(git_dir: &Path, primary: &Path, alternates: &[PathBuf]) -> Vec<(OsString, OsString)> {
    let mut env = vec![
        (OsString::from("GIT_DIR"), git_dir.as_os_str().to_owned()),
        (
            OsString::from("GIT_OBJECT_DIRECTORY"),
            primary.as_os_str().to_owned(),
        ),
    ];
    if !alternates.is_empty() {
        let joined =
            std::env::join_paths(alternates).expect("alternate ODB paths must be joinable");
        env.push((OsString::from("GIT_ALTERNATE_OBJECT_DIRECTORIES"), joined));
    }
    env
}

fn git(
    cwd: &Path,
    args: &[&str],
    stdin: Option<&[u8]>,
    env: &[(OsString, OsString)],
) -> Result<String, String> {
    let mut command = Command::new("git");
    command
        .current_dir(cwd)
        .args(args)
        .envs(env.iter().cloned());
    let input = match stdin {
        Some(bytes) => ChildInput::Bytes(bytes),
        None => ChildInput::Null,
    };
    run_child(
        command,
        input,
        ChildOutput::Captured,
        &format!("git {}", args.join(" ")),
        None,
    )
    .map(|stdout| String::from_utf8_lossy(&stdout).into_owned())
    .map_err(ChildError::into_message)
}

fn validate_oids<'a>(oids: impl IntoIterator<Item = &'a String>) -> Result<(), String> {
    for oid in oids {
        validate_oid(oid)?;
    }
    Ok(())
}

fn validate_oid(oid: &str) -> Result<(), String> {
    if oid.len() != SHA1_HEX_LEN
        || !oid
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(format!("invalid lowercase SHA-1 object ID {oid:?}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::{commit_all, git, init_repo, write_file};

    #[test]
    fn canonical_validator_rejects_corrupt_pack_bytes() {
        assert!(validate_pack_bytes(b"not a git pack".to_vec()).is_err());
    }

    fn objects_dir(repo: &Path) -> PathBuf {
        repo.join(".git/objects")
    }

    #[test]
    fn pack_frame_is_deterministic_versioned_and_strict() {
        let first = frame_pack(b"pack", b"index");
        assert_eq!(first, frame_pack(b"pack", b"index"));
        assert_eq!(
            unframe_pack(&first).unwrap(),
            (b"pack".to_vec(), b"index".to_vec())
        );
        let mut wrong_version = first.clone();
        wrong_version[9] = 2;
        assert!(unframe_pack(&wrong_version).is_err());
        assert!(unframe_pack(&first[..first.len() - 1]).is_err());
        let mut trailing = first;
        trailing.push(0);
        assert!(unframe_pack(&trailing).is_err());
    }

    #[test]
    fn a_synced_copy_of_a_read_only_file_keeps_its_bytes_and_read_only_state() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("pack-source.pack");
        let copy = directory.path().join("pack-copy.pack");
        let bytes: Vec<u8> = (0..=255u8).cycle().take(70_000).collect();
        fs::write(&source, &bytes).unwrap();
        let writable = fs::metadata(&source).unwrap().permissions();
        let mut read_only = writable.clone();
        read_only.set_readonly(true);
        fs::set_permissions(&source, read_only).unwrap();

        let copied = copy_synced(&source, &copy);
        let copy_read_only = fs::metadata(&copy).map(|m| m.permissions().readonly());
        let copy_bytes = fs::read(&copy);
        // Restore write access so the tempdir can be removed on every platform.
        fs::set_permissions(&source, writable.clone()).unwrap();
        if copy.exists() {
            fs::set_permissions(&copy, writable).unwrap();
        }

        copied.unwrap();
        assert_eq!(copy_bytes.unwrap(), bytes);
        assert!(copy_read_only.unwrap());
    }

    #[test]
    fn legacy_pack_frame_remains_readable_for_catalog_backfill() {
        let mut legacy = (4u64).to_le_bytes().to_vec();
        legacy.extend_from_slice(b"pack");
        legacy.extend_from_slice(&(3u64).to_le_bytes());
        legacy.extend_from_slice(b"idx");
        assert_eq!(
            unframe_pack(&legacy).unwrap(),
            (b"pack".to_vec(), b"idx".to_vec())
        );
    }

    #[test]
    fn canonical_size_exchange_drains_output_while_feeding_clone_sized_input() {
        let source = tempfile::tempdir().unwrap();
        init_repo(source.path());
        write_file(source.path(), "base.txt", b"base");
        let oid = commit_all(source.path(), "base");
        let count = 100_000;
        let object_ids = vec![oid.clone(); count];
        let scratch = tempfile::tempdir().unwrap();
        let plumbing = plumbing_repository(scratch.path()).unwrap();

        let sizes = canonical_object_sizes(
            plumbing.path(),
            &objects_dir(source.path()),
            &[],
            &object_ids,
        )
        .unwrap();

        assert_eq!(sizes.len(), count);
        assert!(sizes.iter().all(|size| size.oid == oid));
    }

    #[test]
    fn cold_closure_pack_validates_and_installs_idempotently() {
        let scratch = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        init_repo(source.path());
        write_file(source.path(), "base.txt", b"base");
        let base = commit_all(source.path(), "base");
        write_file(source.path(), "nested/new.txt", b"new payload");
        let tip = commit_all(source.path(), "tip");

        let (pack, _) = build_reachable_pack(source.path(), std::slice::from_ref(&tip), &[])
            .unwrap()
            .unwrap();
        let validated = validate_pack(&pack, PackLimits::default(), scratch.path()).unwrap();
        assert!(validated.manifest.object_count >= 6);
        assert!(validated.manifest.canonical_bytes > 0);

        let target = tempfile::tempdir().unwrap();
        let target_objects = target.path().join("objects");
        let first = install_pack(&target_objects, &validated).unwrap();
        assert!(!first.already_present);
        let second = install_pack(&target_objects, &validated).unwrap();
        assert!(second.already_present);
        let closure =
            verify_commit_closure(&target_objects, &[], &[], &tip, scratch.path()).unwrap();
        assert_eq!(closure.commit, tip);
        assert!(closure.objects.iter().any(|object| object.kind == "blob"));

        let delta = build_delta_pack(source.path(), &closure.commit, &base)
            .unwrap()
            .unwrap();
        assert!(!delta.0.is_empty());
    }

    #[test]
    fn corrupt_truncated_and_limited_packs_are_rejected_without_installation() {
        let scratch = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        init_repo(source.path());
        write_file(source.path(), "a", b"content");
        let tip = commit_all(source.path(), "tip");
        let (pack, _) = build_reachable_pack(source.path(), &[tip], &[])
            .unwrap()
            .unwrap();

        let mut corrupt = pack.clone();
        corrupt[20] ^= 0xff;
        assert!(validate_pack(&corrupt, PackLimits::default(), scratch.path()).is_err());
        assert!(validate_pack(
            &pack[..pack.len() - 8],
            PackLimits::default(),
            scratch.path()
        )
        .is_err());
        assert!(validate_pack(
            &pack,
            PackLimits {
                max_pack_bytes: 1,
                ..PackLimits::default()
            },
            scratch.path()
        )
        .is_err());
        assert!(validate_pack(
            &pack,
            PackLimits {
                max_object_count: 1,
                ..PackLimits::default()
            },
            scratch.path()
        )
        .is_err());
    }

    #[test]
    fn validation_and_closure_scratch_lives_under_the_named_parent_and_is_removed() {
        let source = tempfile::tempdir().unwrap();
        init_repo(source.path());
        write_file(source.path(), "a", b"content");
        let tip = commit_all(source.path(), "tip");
        let (pack, _) = build_reachable_pack(source.path(), std::slice::from_ref(&tip), &[])
            .unwrap()
            .unwrap();
        let scratch = tempfile::tempdir().unwrap();
        let entries = || fs::read_dir(scratch.path()).unwrap().count();

        let validated = validate_pack(&pack, PackLimits::default(), scratch.path()).unwrap();
        assert_eq!(entries(), 0, "a validated pack leaves no scratch behind");
        let mut corrupt = pack.clone();
        corrupt[20] ^= 0xff;
        assert!(validate_pack(&corrupt, PackLimits::default(), scratch.path()).is_err());
        assert_eq!(entries(), 0, "a refused pack leaves no scratch behind");

        let target = tempfile::tempdir().unwrap();
        let objects = target.path().join("objects");
        install_pack(&objects, &validated).unwrap();
        verify_commit_closure(&objects, &[], &[], &tip, scratch.path()).unwrap();
        assert_eq!(entries(), 0, "a proven closure leaves no scratch behind");
        assert!(
            verify_commit_closure(&objects, &[], &[], &"0".repeat(40), scratch.path()).is_err()
        );
        assert_eq!(
            entries(),
            0,
            "a failed closure proof leaves no scratch behind"
        );

        // A parent that cannot be written to is named in the refusal, so the
        // condition is diagnosable from the error alone.
        let missing = scratch.path().join("absent");
        let refused = validate_pack(&pack, PackLimits::default(), &missing).unwrap_err();
        assert!(
            refused.contains(&missing.display().to_string()),
            "{refused}"
        );
    }

    #[test]
    fn closure_can_resolve_through_primary_and_alternate_storage() {
        let scratch = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        init_repo(source.path());
        write_file(source.path(), "base", b"base object");
        let base = commit_all(source.path(), "base");
        write_file(source.path(), "tip", b"tip object");
        let tip = commit_all(source.path(), "tip");

        let target = tempfile::tempdir().unwrap();
        git(target.path(), &["init", "-b", "main", "-q", "--bare"]);
        let delta = build_delta_pack(source.path(), &tip, &base)
            .unwrap()
            .unwrap();
        let validated = validate_pack(&delta.0, PackLimits::default(), scratch.path()).unwrap();
        install_pack(&objects_dir(target.path()), &validated).unwrap();
        let alternate = objects_dir(source.path());
        let closure = verify_commit_closure(
            &objects_dir(target.path()),
            &[alternate],
            &[],
            &tip,
            scratch.path(),
        )
        .unwrap();
        assert!(closure.object_count > validated.manifest.object_count);

        let empty = tempfile::tempdir().unwrap();
        fs::create_dir_all(empty.path().join("objects/pack")).unwrap();
        assert!(verify_commit_closure(
            &empty.path().join("objects"),
            &[],
            &[],
            &tip,
            scratch.path()
        )
        .is_err());
    }

    /// A three-commit upstream and a `--depth 1` clone of it: the clone holds
    /// the tip and records it as shallow, and never fetched its parent.
    fn shallow_clone() -> (tempfile::TempDir, PathBuf, String, String) {
        let temp = tempfile::tempdir().unwrap();
        let upstream = temp.path().join("upstream");
        fs::create_dir_all(&upstream).unwrap();
        init_repo(&upstream);
        write_file(&upstream, "one", b"one");
        commit_all(&upstream, "one");
        write_file(&upstream, "two", b"two");
        let parent = commit_all(&upstream, "two");
        write_file(&upstream, "three", b"three");
        let tip = commit_all(&upstream, "three");
        let clone = temp.path().join("clone");
        let url = format!("file://{}", upstream.display());
        git(
            temp.path(),
            &["clone", "-q", "--depth", "1", &url, clone.to_str().unwrap()],
        );
        (temp, clone, tip, parent)
    }

    #[test]
    fn closure_stops_at_a_shallow_source_boundary_and_not_before_it() {
        let scratch = tempfile::tempdir().unwrap();
        let (_temp, clone, tip, parent) = shallow_clone();
        let shallow = shallow_commits(&clone).unwrap();
        assert_eq!(shallow, vec![tip.clone()]);

        // Blind to the boundary, the walk crosses it into the parent the clone
        // never fetched: the failure every resident batch of a shallow-cloned
        // project hit.
        let blind = verify_commit_closure(&objects_dir(&clone), &[], &[], &tip, scratch.path())
            .unwrap_err();
        assert_eq!(blind, format!("commit closure is missing object {parent}"));

        let closure =
            verify_commit_closure(&objects_dir(&clone), &[], &shallow, &tip, scratch.path())
                .unwrap();
        assert!(closure.objects.iter().any(|object| object.oid == tip));
        assert!(closure.objects.iter().all(|object| object.oid != parent));

        // The boundary excuses history, not content: a blob the tip's own tree
        // names is still required.
        let blob = git(&clone, &["rev-parse", "HEAD:three"]).trim().to_owned();
        let packed = tempfile::tempdir().unwrap();
        let (pack, _) = build_reachable_pack(&clone, std::slice::from_ref(&tip), &[])
            .unwrap()
            .unwrap();
        let validated = validate_pack(&pack, PackLimits::default(), scratch.path()).unwrap();
        let without_blob = packed.path().join("objects");
        let blob_free: Vec<_> = validated
            .manifest
            .objects
            .iter()
            .filter(|object| object.oid != blob)
            .map(|object| object.oid.clone())
            .collect();
        let (partial, _) =
            build_pack_from_oids(&clone, &format!("{}\n", blob_free.join("\n"))).unwrap();
        install_pack(
            &without_blob,
            &validate_pack(&partial, PackLimits::default(), scratch.path()).unwrap(),
        )
        .unwrap();
        assert_eq!(
            verify_commit_closure(&without_blob, &[], &shallow, &tip, scratch.path()).unwrap_err(),
            format!("commit closure is missing object {blob}")
        );
    }

    #[test]
    fn a_complete_source_missing_an_object_is_still_refused() {
        let scratch = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        init_repo(source.path());
        write_file(source.path(), "base", b"base");
        let base = commit_all(source.path(), "base");
        write_file(source.path(), "tip", b"tip");
        let tip = commit_all(source.path(), "tip");
        assert!(shallow_commits(source.path()).unwrap().is_empty());
        assert!(shallow_boundary(source.path(), &tip).unwrap().is_empty());

        // Lose the parent from a repository that never declared a boundary.
        let loose = objects_dir(source.path()).join(&base[..2]).join(&base[2..]);
        fs::remove_file(loose).unwrap();
        let shallow = shallow_commits(source.path()).unwrap();
        assert_eq!(
            verify_commit_closure(
                &objects_dir(source.path()),
                &[],
                &shallow,
                &tip,
                scratch.path()
            )
            .unwrap_err(),
            format!("commit closure is missing object {base}")
        );
    }

    #[test]
    fn the_boundary_a_commit_reaches_is_carried_and_recorded_by_a_receiver() {
        let scratch = tempfile::tempdir().unwrap();
        let (_temp, clone, tip, _parent) = shallow_clone();
        write_file(&clone, "four", b"four");
        let child = commit_all(&clone, "four");
        assert_eq!(shallow_boundary(&clone, &child).unwrap(), vec![tip.clone()]);

        // A receiver: an empty bare repository that is sent the child's
        // closure, which stops at the clone's boundary.
        let receiver = tempfile::tempdir().unwrap();
        git(receiver.path(), &["init", "-b", "main", "-q", "--bare"]);
        let (pack, _) = build_reachable_pack(&clone, std::slice::from_ref(&child), &[])
            .unwrap()
            .unwrap();
        install_pack(
            &receiver.path().join("objects"),
            &validate_pack(&pack, PackLimits::default(), scratch.path()).unwrap(),
        )
        .unwrap();
        let boundary = parse_shallow_boundary(
            &encode_shallow_boundary(&shallow_boundary(&clone, &child).unwrap()).unwrap(),
        )
        .unwrap();
        assert!(extend_shallow_boundary(receiver.path(), &boundary).unwrap());
        assert!(!extend_shallow_boundary(receiver.path(), &boundary).unwrap());
        assert_eq!(shallow_commits(receiver.path()).unwrap(), vec![tip]);

        // Git itself now agrees in the receiver: the walk the repository's own
        // tools make reports nothing missing.
        let walked = git(
            receiver.path(),
            &["rev-list", "--objects", "--missing=print", &child],
        );
        assert!(
            !walked.lines().any(|line| line.starts_with('?')),
            "{walked}"
        );
    }

    #[test]
    fn shallow_boundary_encoding_rejects_malformed_and_oversized_lists() {
        assert_eq!(parse_shallow_boundary("").unwrap(), Vec::<String>::new());
        assert!(parse_shallow_boundary("not-an-oid").is_err());
        assert!(parse_shallow_boundary(&"A".repeat(40)).is_err());
        let oversized = vec!["a".repeat(40); MAX_SHALLOW_BOUNDARY_COMMITS + 1];
        assert!(encode_shallow_boundary(&oversized).is_err());
        assert!(parse_shallow_boundary(&oversized.join(" ")).is_err());
    }

    /// `len` bytes no compressor shrinks, different for every `seed`.
    fn incompressible(seed: u64, len: usize) -> Vec<u8> {
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect()
    }

    /// A history of `commits` commits, each adding one incompressible file.
    fn history(commits: usize, file_bytes: usize) -> (tempfile::TempDir, Vec<String>) {
        let source = tempfile::tempdir().unwrap();
        init_repo(source.path());
        let tips = (0..commits)
            .map(|index| {
                write_file(
                    source.path(),
                    &format!("dir/file-{index}.bin"),
                    &incompressible(index as u64 + 1, file_bytes),
                );
                commit_all(source.path(), &format!("commit {index}"))
            })
            .collect();
        (source, tips)
    }

    /// Every emitted pack, installed alone into a fresh empty object database
    /// (so each is proven independent of the others) and also into one
    /// shared database the closure is proven against.
    fn collect_bounded(
        source: &Path,
        want: &str,
        haves: &[String],
        limits: PackLimits,
        scratch: &Path,
    ) -> (
        Result<BoundedPackSummary, BoundedPackError>,
        Vec<PackManifest>,
        tempfile::TempDir,
    ) {
        let assembled = tempfile::tempdir().unwrap();
        let mut manifests = Vec::new();
        let result = build_bounded_packs(
            source,
            &[want.to_owned()],
            haves,
            limits,
            scratch,
            &CancelToken::new(),
            &mut |pack| {
                let alone = tempfile::tempdir().unwrap();
                install_pack_file(&alone.path().join("objects"), &pack)?;
                install_pack_file(&assembled.path().join("objects"), &pack)?;
                manifests.push(pack.manifest.clone());
                Ok(())
            },
        );
        (result, manifests, assembled)
    }

    #[test]
    fn a_closure_over_every_limit_arrives_as_legal_independent_packs() {
        let scratch = tempfile::tempdir().unwrap();
        let (source, tips) = history(12, 4096);
        let tip = tips.last().unwrap();
        let full = build_reachable_pack(source.path(), std::slice::from_ref(tip), &[])
            .unwrap()
            .unwrap()
            .0;
        for limits in [
            // The aggregate pack is several times each of these bounds.
            PackLimits::new(full.len() as u64 / 4, 1_000_000, u64::MAX),
            PackLimits::new(u64::MAX, 5, u64::MAX),
            PackLimits::new(u64::MAX, 1_000_000, 3 * 4096),
        ] {
            assert!(validate_pack(&full, limits, scratch.path()).is_err());
            let (summary, manifests, assembled) =
                collect_bounded(source.path(), tip, &[], limits, scratch.path());
            let summary = summary.unwrap();
            assert!(summary.packs > 1, "{limits:?} gave {summary:?}");
            assert_eq!(summary.packs as usize, manifests.len());
            for manifest in &manifests {
                assert!(manifest.pack_bytes <= limits.max_pack_bytes);
                assert!(manifest.object_count <= limits.max_object_count);
                assert!(manifest.canonical_bytes <= limits.max_inflated_bytes);
            }
            // The assembled packs are the source's whole reachable set, and
            // its history: every commit back to the root.
            let objects = assembled.path().join("objects");
            let reached = prove_commit_closure(&objects, &[], &[], tip, scratch.path()).unwrap();
            let source_listing = git(source.path(), &["rev-list", "--objects", tip]);
            assert_eq!(reached as usize, source_listing.lines().count());
            assert_eq!(summary.objects, reached);
            for commit in &tips {
                assert!(prove_commit_closure(&objects, &[], &[], commit, scratch.path()).is_ok());
            }
        }
        assert_eq!(fs::read_dir(scratch.path()).unwrap().count(), 0);
    }

    #[test]
    fn one_object_no_pack_can_hold_is_refused_by_name_and_a_compressible_one_is_not() {
        let scratch = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        init_repo(source.path());
        write_file(source.path(), "small.txt", b"small");
        write_file(
            source.path(),
            "assets/huge.bin",
            &incompressible(7, 64 * 1024),
        );
        write_file(source.path(), "assets/zeros.bin", &vec![0u8; 256 * 1024]);
        let tip = commit_all(source.path(), "assets");
        let huge = git(source.path(), &["rev-parse", "HEAD:assets/huge.bin"])
            .trim()
            .to_owned();

        // 256 KiB of zeros compresses far below 32 KiB, so it packs; the
        // incompressible 64 KiB cannot, and is named with where it lives.
        let limits = PackLimits::new(32 * 1024, 1_000_000, u64::MAX);
        let (result, _, _) = collect_bounded(source.path(), &tip, &[], limits, scratch.path());
        let BoundedPackError::Oversized { object, violation } = result.unwrap_err() else {
            panic!("an object no pack can hold is the deterministic refusal");
        };
        assert_eq!(object.oid, huge);
        assert_eq!(object.kind, "blob");
        assert_eq!(object.path.as_deref(), Some("assets/huge.bin"));
        assert_eq!(object.canonical_bytes, 64 * 1024);
        assert_eq!(violation.dimension, LimitDimension::PackBytes);
        assert_eq!(violation.limit, 32 * 1024);
        assert_eq!(object.packed_bytes, Some(violation.actual));
        assert!(violation.actual > violation.limit);

        let limits = PackLimits::new(u64::MAX, 1_000_000, 128 * 1024);
        let (result, _, _) = collect_bounded(source.path(), &tip, &[], limits, scratch.path());
        let BoundedPackError::Oversized { object, violation } = result.unwrap_err() else {
            panic!("an object over the inflated bound is refused");
        };
        assert_eq!(object.path.as_deref(), Some("assets/zeros.bin"));
        assert_eq!(violation.dimension, LimitDimension::InflatedBytes);
        assert_eq!(fs::read_dir(scratch.path()).unwrap().count(), 0);
    }

    /// Transport packs delta-compress objects stored loose and whole, rather
    /// than sending each version of a modified file whole, and stay
    /// self-contained: each indexes against an empty object database.
    #[test]
    fn transport_packs_deltify_modified_files_and_stay_self_contained() {
        let scratch = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        init_repo(source.path());
        let mut text = String::new();
        for line in 0..2000 {
            text.push_str(&format!("line {line} of a file edited every commit\n"));
        }
        let mut tips = Vec::new();
        for version in 0..8 {
            text.push_str(&format!("version {version}\n"));
            write_file(source.path(), "notes.txt", text.as_bytes());
            tips.push(commit_all(source.path(), &format!("version {version}")));
        }
        let (first, tip) = (&tips[0], tips.last().unwrap());
        let undeltified = |range: &[&str]| {
            let mut args = vec!["rev-list", "--objects"];
            args.extend_from_slice(range);
            let listed = git(source.path(), &args);
            let packed = std::process::Command::new("git")
                .current_dir(source.path())
                .args(["pack-objects", "--stdout", "--quiet", "--window=0"])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .and_then(|mut child| {
                    child.stdin.take().unwrap().write_all(listed.as_bytes())?;
                    child.wait_with_output()
                })
                .unwrap();
            assert!(packed.status.success());
            packed.stdout.len() as u64
        };
        let cold_whole = undeltified(&[tip]);
        let range_whole = undeltified(&[tip, "--not", first]);

        let (cold, _) = build_reachable_pack(source.path(), std::slice::from_ref(tip), &[])
            .unwrap()
            .unwrap();
        let (range, _) = build_delta_pack(source.path(), tip, first)
            .unwrap()
            .unwrap();
        let (bounded, manifests, _) = collect_bounded(
            source.path(),
            tip,
            &[],
            PackLimits::default(),
            scratch.path(),
        );
        bounded.unwrap();
        assert_eq!(manifests.len(), 1);
        for (label, pack_bytes, whole) in [
            ("cold", cold.len() as u64, cold_whole),
            ("range", range.len() as u64, range_whole),
            ("bounded", manifests[0].pack_bytes, cold_whole),
        ] {
            assert!(
                pack_bytes * 3 < whole,
                "{label} pack is {pack_bytes} bytes against {whole} undeltified"
            );
        }
        for pack in [&cold, &range] {
            validate_pack(pack, PackLimits::default(), scratch.path()).unwrap();
        }
    }

    #[test]
    fn haves_narrow_the_packs_and_a_covered_want_sends_none() {
        let scratch = tempfile::tempdir().unwrap();
        let (source, tips) = history(4, 1024);
        let (cold, cold_manifests, _) = collect_bounded(
            source.path(),
            &tips[3],
            &[],
            PackLimits::default(),
            scratch.path(),
        );
        let (warm, _, _) = collect_bounded(
            source.path(),
            &tips[3],
            std::slice::from_ref(&tips[2]),
            PackLimits::default(),
            scratch.path(),
        );
        assert_eq!(cold_manifests.len(), 1);
        assert!(warm.unwrap().objects < cold.unwrap().objects);
        let (covered, manifests, _) = collect_bounded(
            source.path(),
            &tips[3],
            std::slice::from_ref(&tips[3]),
            PackLimits::default(),
            scratch.path(),
        );
        assert_eq!(covered.unwrap(), BoundedPackSummary::default());
        assert!(manifests.is_empty());
    }

    #[test]
    fn bounded_packs_of_a_shallow_source_stop_at_its_boundary() {
        let scratch = tempfile::tempdir().unwrap();
        let (_temp, clone, tip, parent) = shallow_clone();
        let (summary, manifests, assembled) =
            collect_bounded(&clone, &tip, &[], PackLimits::default(), scratch.path());
        summary.unwrap();
        assert!(manifests
            .iter()
            .flat_map(|manifest| &manifest.objects)
            .all(|object| object.oid != parent));
        let objects = assembled.path().join("objects");
        let shallow = shallow_boundary(&clone, &tip).unwrap();
        assert!(prove_commit_closure(&objects, &[], &shallow, &tip, scratch.path()).is_ok());
        assert_eq!(
            prove_commit_closure(&objects, &[], &[], &tip, scratch.path()).unwrap_err(),
            format!("commit closure is missing object {parent}")
        );
    }

    #[test]
    fn a_staged_pack_publishes_by_move_and_idempotently() {
        let scratch = tempfile::tempdir().unwrap();
        let (source, tips) = history(2, 512);
        let mut staged = Vec::new();
        let staging = tempfile::tempdir().unwrap();
        build_bounded_packs(
            source.path(),
            &[tips[1].clone()],
            &[],
            PackLimits::default(),
            scratch.path(),
            &CancelToken::new(),
            &mut |pack| {
                staged.push(StagedPack::from(install_pack_file(
                    &staging.path().join("objects"),
                    &pack,
                )?));
                Ok(())
            },
        )
        .unwrap();
        let primary = tempfile::tempdir().unwrap();
        let objects = primary.path().join("objects");
        for pack in &staged {
            let published = publish_staged_pack(&objects, pack).unwrap();
            assert!(
                !pack.pack_path.exists(),
                "publication moves the staged file"
            );
            assert!(published.pack_path.is_file());
            assert_eq!(
                publish_staged_pack(&objects, &published).unwrap(),
                published
            );
        }
        prove_commit_closure(&objects, &[], &[], &tips[1], scratch.path()).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_cancelled_child_is_killed_with_its_whole_process_group_and_reaped() {
        let cancel = CancelToken::new();
        let pid_file = tempfile::NamedTempFile::new().unwrap();
        let mut command = Command::new("sh");
        // A grandchild in the same group outlives a kill of the leader alone.
        command.args([
            "-c",
            &format!("sleep 30 & echo $$ > {}; wait", pid_file.path().display()),
        ]);
        let canceller = {
            let cancel = cancel.clone();
            let pid_file = pid_file.path().to_owned();
            std::thread::spawn(move || {
                while fs::read_to_string(&pid_file)
                    .unwrap_or_default()
                    .trim()
                    .is_empty()
                {
                    std::thread::sleep(Duration::from_millis(10));
                }
                cancel.cancel();
            })
        };
        let started = std::time::Instant::now();
        let result = run_child(
            command,
            ChildInput::Null,
            ChildOutput::Captured,
            "sh",
            Some(&cancel),
        );
        canceller.join().unwrap();
        assert!(matches!(result, Err(ChildError::Cancelled)));
        assert!(started.elapsed() < Duration::from_secs(5));
        let pgid: libc::pid_t = fs::read_to_string(pid_file.path())
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // The killed grandchild is an orphan, and stays a zombie member of the
        // group until whichever process reaps orphans here (init, or a
        // subreaper such as an executor) collects it. Give that a bound a
        // surviving `sleep 30` could never meet.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let error = loop {
            // SAFETY: signal 0 only probes for the group's existence.
            let probe = unsafe { libc::killpg(pgid, 0) };
            if probe == -1 {
                break std::io::Error::last_os_error().raw_os_error();
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the group must be gone"
            );
            std::thread::sleep(Duration::from_millis(10));
        };
        assert_eq!(error, Some(libc::ESRCH));
    }

    #[test]
    fn a_build_cancelled_before_it_starts_stops_and_leaves_no_spool() {
        let scratch = tempfile::tempdir().unwrap();
        let (source, tips) = history(2, 512);
        let cancel = CancelToken::new();
        cancel.cancel();
        let result = build_bounded_packs(
            source.path(),
            &[tips[1].clone()],
            &[],
            PackLimits::default(),
            scratch.path(),
            &cancel,
            &mut |_| panic!("a cancelled build emits nothing"),
        );
        assert!(matches!(result, Err(BoundedPackError::Stopped(_))));
        assert_eq!(fs::read_dir(scratch.path()).unwrap().count(), 0);
    }
}
