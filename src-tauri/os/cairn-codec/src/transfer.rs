use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use sha2::{Digest, Sha256};

use crate::pack_index::{index_pack, IndexBounds, IndexError};
use crate::packfile::{pack_scratch_dir, ExecutionPack};

const PACK_FRAME_MAGIC: &[u8; 8] = b"CAIRNPK1";
const PACK_FRAME_VERSION: u16 = 1;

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
        let raw: [u8; 8] = offset
            .checked_add(8)
            .and_then(|end| bytes.get(offset..end))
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
    // WHY: Git uses the optional path to find delta candidates; dropping it harms compression.
    let listed = git(repository, &args, None, &[])?;
    if listed.trim().is_empty() {
        return Ok(None);
    }
    build_pack_from_oids(repository, &listed).map(Some)
}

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

pub fn known_commits(repository: &Path, candidates: &[String]) -> Result<Vec<String>, String> {
    validate_oids(candidates)?;
    resolvable_commits(repository, candidates, &[])
}

fn resolvable_commits(
    cwd: &Path,
    candidates: &[String],
    env: &[(OsString, OsString)],
) -> Result<Vec<String>, String> {
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    let mut input = candidates.join("\n");
    input.push('\n');
    let checked = git(
        cwd,
        &["cat-file", "--batch-check=%(objectname) %(objecttype)"],
        Some(input.as_bytes()),
        env,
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

#[derive(Debug)]
pub struct ValidatedPackFile {
    _dir: tempfile::TempDir,
    pub pack_path: PathBuf,
    index_path: PathBuf,
    pub manifest: PackManifest,
}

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

pub fn install_pack(
    objects_dir: &Path,
    validated: &ValidatedPack,
) -> Result<InstalledPack, String> {
    install_with(objects_dir, &validated.manifest, |pack, index| {
        write_synced(pack, &validated.pack)?;
        write_synced(index, &validated.index)
    })
}

pub fn install_pack_file(
    objects_dir: &Path,
    validated: &ValidatedPackFile,
) -> Result<InstalledPack, String> {
    install_with(objects_dir, &validated.manifest, |pack, index| {
        copy_synced(&validated.pack_path, pack)?;
        copy_synced(&validated.index_path, index)
    })
}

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
    // WHY: File::open cannot open directory handles on Windows; the pack and index are synced separately.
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

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct BoundedPackSummary {
    pub packs: u64,
    pub objects: u64,
    pub pack_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClosureObject {
    pub oid: String,
    pub kind: String,
    pub path: Option<String>,
    pub canonical_bytes: u64,
    pub packed_bytes: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BoundedPackError {
    Oversized {
        object: ClosureObject,
        violation: LimitViolation,
    },
    SourceMissing(String),
    Failed(String),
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

const CANCEL_POLL: Duration = Duration::from_millis(50);

fn cancelled() -> BoundedPackError {
    BoundedPackError::Stopped("the pack build was cancelled".into())
}

#[derive(Clone, Debug)]
struct ListedObject {
    oid: String,
    kind: String,
    canonical_bytes: u64,
    disk_bytes: u64,
    path: Option<String>,
}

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
        let mut command = cairn_common::git_command::git();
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

    // WHY: Source disk sizes can understate pack sizes when deltas are expanded; validation still enforces the limit.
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

fn build_candidate_pack(
    repository: &Path,
    batch: &[ListedObject],
    scratch: &Path,
    cancel: &CancelToken,
) -> Result<(tempfile::TempDir, PathBuf), BoundedPackError> {
    let dir = scratch_tempdir(scratch, ".candidate-")
        .map_err(|e| BoundedPackError::Failed(format!("creating pack scratch under {e}")))?;
    let pack = dir.path().join("candidate.pack");
    let mut input = String::with_capacity(batch.len() * (SHA1_HEX_LEN + 2));
    for object in batch {
        input.push_str(&object.oid);
        if let Some(path) = &object.path {
            input.push(' ');
            input.push_str(path);
        }
        input.push('\n');
    }
    let mut command = cairn_common::git_command::git();
    command.current_dir(repository).args([
        "pack-objects",
        "--quiet",
        TRANSPORT_DELTA_WINDOW,
        TRANSPORT_DELTA_DEPTH,
        "--stdout",
    ]);
    run_child(
        command,
        ChildInput::Bytes(input.as_bytes()),
        ChildOutput::File(&pack),
        "git pack-objects",
        Some(cancel),
    )
    .map_err(|error| match error {
        ChildError::Cancelled => cancelled(),
        ChildError::Failed(e) => BoundedPackError::Failed(format!("building a pack: {e}")),
    })?;
    Ok((dir, pack))
}

// WHY: a gap below a `proven` commit is invisible to this walk, so callers pass
// only commits whose whole closure is known to be in these object directories.
pub fn prove_commit_closure(
    primary_objects_dir: &Path,
    alternate_objects_dirs: &[PathBuf],
    shallow: &[String],
    commit: &str,
    proven: &[String],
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
    let walk = |stop_points: &[String]| {
        let mut command = cairn_common::git_command::git();
        command
            .args(["rev-list", "--objects", "--missing=print", commit])
            .envs(env.iter().cloned());
        if !stop_points.is_empty() {
            command.arg("--not").args(stop_points);
        }
        run_to_file(command, None, &listed, "git rev-list --objects")
    };
    // WHY: `rev-list --not` dies on an object it cannot resolve, and a stop-point
    // only saves work, so an unusable one costs a full walk and never the proof.
    let well_formed: Vec<String> = proven
        .iter()
        .filter(|oid| validate_oid(oid).is_ok())
        .cloned()
        .collect();
    let stop_points = resolvable_commits(Path::new("."), &well_formed, &env).unwrap_or_default();
    if stop_points.is_empty() || walk(&stop_points).is_err() {
        walk(&[])?;
    }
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

pub const MAX_SHALLOW_BOUNDARY_COMMITS: usize = 512;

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

pub fn shallow_boundary(repository: &Path, commit: &str) -> Result<Vec<String>, String> {
    validate_oid(commit)?;
    let shallow = shallow_commits(repository)?;
    if shallow.is_empty() {
        return Ok(shallow);
    }
    let history = git(repository, &["rev-list", commit], None, &[])?;
    let reached: BTreeSet<&str> = history.lines().map(str::trim).collect();
    Ok(shallow
        .into_iter()
        .filter(|boundary| reached.contains(boundary.as_str()))
        .collect())
}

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

// WHY: An explicit delta window prevents repository config from controlling transport compression and lets loose objects delta-compress.
const TRANSPORT_DELTA_WINDOW: &str = "--window=10";
const TRANSPORT_DELTA_DEPTH: &str = "--depth=50";

fn build_pack_from_oids(repository: &Path, object_ids: &str) -> Result<ExecutionPack, String> {
    let scratch = pack_scratch_dir(repository)?;
    let base = scratch.path().join("range");
    let mut child = cairn_common::git_command::git()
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

// WHY: Windows cannot flush a read-only handle. Sync the writable copy before applying the source pack's read-only permissions.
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

fn run_to_file(
    command: cairn_common::git_command::GitCommand,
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

enum ChildInput<'a> {
    Null,
    File(&'a Path),
    Bytes(&'a [u8]),
}

enum ChildOutput<'a> {
    File(&'a Path),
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

fn run_child(
    mut command: cairn_common::git_command::GitCommand,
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
        command.process_group(0);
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
    // WHY: Git batch commands can fill their output pipes before consuming all input.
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

fn scratch_tempdir(parent: &Path, prefix: &str) -> Result<tempfile::TempDir, String> {
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(parent)
        .map_err(|e| format!("{}: {e}", parent.display()))
}

fn plumbing_repository(scratch: &Path) -> Result<tempfile::TempDir, String> {
    let repo = scratch_tempdir(scratch, ".closure-")
        .map_err(|e| format!("creating plumbing repository under {e}"))?;
    // host-default-branch: no ref in this throwaway object database is read.
    let output = cairn_common::git_command::git()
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
    let mut command = cairn_common::git_command::git();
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
        let hostile = (u64::MAX - 8).to_le_bytes();
        assert_eq!(
            unframe_pack(&hostile).unwrap_err(),
            "truncated legacy pack frame"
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

        let blind = verify_commit_closure(&objects_dir(&clone), &[], &[], &tip, scratch.path())
            .unwrap_err();
        assert_eq!(blind, format!("commit closure is missing object {parent}"));

        let closure =
            verify_commit_closure(&objects_dir(&clone), &[], &shallow, &tip, scratch.path())
                .unwrap();
        assert!(closure.objects.iter().any(|object| object.oid == tip));
        assert!(closure.objects.iter().all(|object| object.oid != parent));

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
    fn a_proof_bounded_by_a_proven_commit_catches_every_gap_above_it() {
        let scratch = tempfile::tempdir().unwrap();
        let (source, tips) = history(4, 64);
        let objects = objects_dir(source.path());
        let (base, middle, tip) = (&tips[1], &tips[2], &tips[3]);
        let prove = |proven: &[String]| {
            prove_commit_closure(&objects, &[], &[], tip, proven, scratch.path())
        };
        let resolve = |name: &str| git(source.path(), &["rev-parse", name]).trim().to_owned();
        let bounded = prove(std::slice::from_ref(base)).unwrap();
        assert_eq!(bounded, 8, "two commits, each with two trees and a blob");
        assert!(bounded < prove(&[]).unwrap());

        for gap in [
            resolve(&format!("{tip}:dir/file-3.bin")),
            resolve(&format!("{tip}:dir")),
            resolve(&format!("{tip}^{{tree}}")),
            middle.clone(),
        ] {
            let loose = objects.join(&gap[..2]).join(&gap[2..]);
            let aside = scratch.path().join("aside");
            fs::rename(&loose, &aside).unwrap();
            assert_eq!(
                prove(std::slice::from_ref(base)).unwrap_err(),
                format!("commit closure is missing object {gap}")
            );
            fs::rename(&aside, &loose).unwrap();
        }
        assert_eq!(prove(std::slice::from_ref(base)).unwrap(), bounded);
    }

    #[test]
    fn an_unusable_stop_point_neither_fails_a_proof_nor_hides_a_gap() {
        let scratch = tempfile::tempdir().unwrap();
        let (source, tips) = history(3, 64);
        let objects = objects_dir(source.path());
        let prove = |proven: &[String]| {
            prove_commit_closure(&objects, &[], &[], &tips[2], proven, scratch.path())
        };
        let blob = git(source.path(), &["rev-parse", "HEAD:dir/file-0.bin"])
            .trim()
            .to_owned();
        let unusable = ["a".repeat(40), "--all".to_owned(), blob.clone()];
        let whole = prove(&[]).unwrap();
        assert_eq!(prove(&unusable).unwrap(), whole);
        let mut mixed = unusable.to_vec();
        mixed.push(tips[1].clone());
        assert!(
            prove(&mixed).unwrap() < whole,
            "the usable one still bounds"
        );

        fs::remove_file(objects.join(&blob[..2]).join(&blob[2..])).unwrap();
        assert_eq!(
            prove(&unusable).unwrap_err(),
            format!("commit closure is missing object {blob}")
        );
    }

    #[test]
    fn a_stop_point_excuses_no_parent_beyond_the_declared_shallow_boundary() {
        let scratch = tempfile::tempdir().unwrap();
        let (_temp, clone, boundary, absent) = shallow_clone();
        write_file(&clone, "four", b"four");
        let child = commit_all(&clone, "four");
        let prove = |commit: &str| {
            prove_commit_closure(
                &objects_dir(&clone),
                &[],
                std::slice::from_ref(&boundary),
                commit,
                std::slice::from_ref(&boundary),
                scratch.path(),
            )
        };
        prove(&child).unwrap();

        let body = git(&clone, &["cat-file", "commit", &child]).replacen(
            "\nauthor ",
            &format!("\nparent {absent}\nauthor "),
            1,
        );
        let written = scratch.path().join("merge");
        fs::write(&written, body).unwrap();
        let merge = git(
            &clone,
            &[
                "hash-object",
                "-t",
                "commit",
                "-w",
                written.to_str().unwrap(),
            ],
        )
        .trim()
        .to_owned();
        assert_eq!(
            prove(&merge).unwrap_err(),
            format!("commit closure is missing object {absent}")
        );
    }

    #[test]
    fn the_boundary_a_commit_reaches_is_carried_and_recorded_by_a_receiver() {
        let scratch = tempfile::tempdir().unwrap();
        let (_temp, clone, tip, _parent) = shallow_clone();
        write_file(&clone, "four", b"four");
        let child = commit_all(&clone, "four");
        assert_eq!(shallow_boundary(&clone, &child).unwrap(), vec![tip.clone()]);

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
            let objects = assembled.path().join("objects");
            let reached =
                prove_commit_closure(&objects, &[], &[], tip, &[], scratch.path()).unwrap();
            let source_listing = git(source.path(), &["rev-list", "--objects", tip]);
            assert_eq!(reached as usize, source_listing.lines().count());
            assert_eq!(summary.objects, reached);
            for commit in &tips {
                assert!(
                    prove_commit_closure(&objects, &[], &[], commit, &[], scratch.path()).is_ok()
                );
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
        assert!(prove_commit_closure(&objects, &[], &shallow, &tip, &[], scratch.path()).is_ok());
        assert_eq!(
            prove_commit_closure(&objects, &[], &[], &tip, &[], scratch.path()).unwrap_err(),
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
        prove_commit_closure(&objects, &[], &[], &tips[1], &[], scratch.path()).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_cancelled_child_is_killed_with_its_whole_process_group_and_reaped() {
        let cancel = CancelToken::new();
        let pid_file = tempfile::NamedTempFile::new().unwrap();
        let mut command = std::process::Command::new("sh");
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
            cairn_common::git_command::GitCommand::from_command(command),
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
        // WHY: An orphan can remain in the group as a zombie until its adopter reaps it.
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
