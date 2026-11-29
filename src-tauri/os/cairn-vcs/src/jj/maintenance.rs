//! Bounding the ref store a project's jj store shares with its Git checkout.
//!
//! jj-lib protects every commit it writes with a `refs/jj/keep/<commit>` ref in
//! the backing Git repository, and records every operation as a full view
//! snapshot in its operation log. Neither is ever pruned unless someone runs a
//! garbage collection, so both grow with every publication, rebase, and import
//! for the life of the project. The keep refs land in the same `packed-refs` the
//! operator's checkout, every check ref, and every export contend for, and that
//! file's size is what each rewrite of it holds the lock across.
//!
//! This module is the store half of the maintenance pass that bounds them. The
//! orchestrator decides when it runs, under which locks, and what it records;
//! everything here takes paths and returns counts.
//!
//! The pass mirrors `jj util gc` from the pinned jj 0.42 except for its last
//! step. jj finishes with a bare `git gc --prune=<keep_newer>`, which also
//! expires reflogs and prunes worktree records in what is here the operator's
//! own working checkout, and which repacks the whole object database into one
//! pack (28 minutes on the Cairn project). The object database is maintained by
//! two `git repack` steps instead:
//!
//! - [`compact_object_store`] rolls small packs up geometrically and writes a
//!   multi-pack index. It never deletes an object, so it runs on its own cadence
//!   whenever git's own thresholds trip.
//! - [`reclaim_unreachable_objects`] is the only step that drops objects: a cruft
//!   repack, which drops packed unreferenced objects older than the window, then
//!   `git prune`, which drops loose ones. Geometric compaction packs every loose
//!   object, referenced or not, and `git prune` only ever looks at loose
//!   objects, so without the cruft repack packed garbage would never be
//!   reclaimed at all. What it expires is set aside, not deleted, until a
//!   check shows no commit written meanwhile reuses it.
//!
//! An unreferenced object's age is its loose file's mtime, or, once packed, the
//! mtime of the pack holding it; a cruft pack then records that age per object
//! and carries it forward. Compaction writes fresh packs, so it restamps every
//! unreferenced object it rolls up. Retention is therefore at least the window
//! from an object's last repack outside a cruft pack, not from when it was
//! written: garbage that compaction packed survives the next reclaim (into a
//! cruft pack, which compaction leaves alone) and is dropped by the one after.
//!
//! Neither runs `reflog expire` or prunes worktrees, and both walk from every
//! ref, reflog, and index, so `refs/stash`, every `refs/heads/*`, and their
//! reflogs keep everything they reach regardless of age. Commits older than the
//! window that nothing references any more (rewritten or abandoned history)
//! stop resolving by design. The reclaim must run after
//! [`collect_store_garbage`] has recreated the keep refs, so that every hidden
//! commit inside the window is reachable when it walks.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead as _, BufReader, Write as _};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures::TryStreamExt as _;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::OperationId;
use jj_lib::op_walk;
use jj_lib::operation::Operation;
use jj_lib::repo::{ReadonlyRepo, Repo as _, RepoLoader};
use jj_lib::stacked_table::TableStore;

use super::packed_refs::{with_packed_refs_patience, PackedRefs};

const NO_GC_REF_PREFIX: &str = "refs/jj/keep/";

/// The commit-id length jj's git backend keys its extra-metadata table by.
const COMMIT_ID_LENGTH: usize = 20;

/// Namespaces counted separately in a census, as paths under `refs/`. A ref in
/// none of them is counted as `other`.
pub const REF_NAMESPACES: [&str; 7] = [
    "jj/keep",
    "heads",
    "remotes",
    "tags",
    "cairn/checks",
    "cairn/stranded",
    "cairn/rescued",
];

/// The census namespace a full ref name belongs to.
pub fn ref_namespace(refname: &str) -> &'static str {
    let rest = refname.strip_prefix("refs/").unwrap_or(refname);
    REF_NAMESPACES
        .into_iter()
        .find(|namespace| {
            rest.strip_prefix(namespace)
                .is_some_and(|tail| tail.starts_with('/'))
        })
        .unwrap_or("other")
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NamespaceRefs {
    pub packed: u64,
    pub loose: u64,
}

/// The size of a repository's ref store, taken without any lock.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RefStoreCensus {
    pub packed_bytes: u64,
    pub packed_entries: u64,
    pub loose_refs: u64,
    /// Leftover `<ref>.lock` files under `refs/`. Each one blocks every update
    /// of its ref, and a ref transaction naming it fails whole.
    pub ref_locks: u64,
    pub namespaces: BTreeMap<String, NamespaceRefs>,
}

/// The Git directory whose `packed-refs` a jj store's commits contend for: the
/// one [`PackedRefs::JjStore`] waits on.
pub fn store_git_dir(store: &Path) -> Option<PathBuf> {
    super::packed_refs::git_common_dir(&super::export::resolve_backing_checkout(store)?)
}

/// Count a repository's refs by namespace.
///
/// Reads `packed-refs` as a stream and walks the loose ref directories. It never
/// takes `packed-refs.lock` or spawns git, so it is safe to run as often as a
/// measurement wants, beside any writer.
pub fn census_ref_store(git_dir: &Path) -> Result<RefStoreCensus, String> {
    let mut census = RefStoreCensus::default();
    let packed = git_dir.join("packed-refs");
    match std::fs::File::open(&packed) {
        Ok(file) => {
            census.packed_bytes = file
                .metadata()
                .map_err(|error| format!("inspect {}: {error}", packed.display()))?
                .len();
            for line in BufReader::new(file).split(b'\n') {
                let line = line.map_err(|error| format!("read {}: {error}", packed.display()))?;
                if line
                    .first()
                    .is_none_or(|first| *first == b'#' || *first == b'^')
                {
                    continue;
                }
                let Some(space) = line.iter().position(|byte| *byte == b' ') else {
                    continue;
                };
                let name = String::from_utf8_lossy(&line[space + 1..]);
                census.packed_entries += 1;
                census
                    .namespaces
                    .entry(ref_namespace(&name).to_string())
                    .or_default()
                    .packed += 1;
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("open {}: {error}", packed.display())),
    }
    count_loose_refs(&git_dir.join("refs"), "refs", &mut census)?;
    Ok(census)
}

fn count_loose_refs(dir: &Path, prefix: &str, census: &mut RefStoreCensus) -> Result<(), String> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(format!("list {}: {error}", dir.display())),
    };
    for entry in entries {
        let entry = entry.map_err(|error| format!("list {}: {error}", dir.display()))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        // Finder litters `.DS_Store` here; git never names a ref with a dot.
        if name.starts_with('.') {
            continue;
        }
        let file_type = entry
            .file_type()
            .map_err(|error| format!("inspect {}: {error}", entry.path().display()))?;
        let refname = format!("{prefix}/{name}");
        if file_type.is_dir() {
            count_loose_refs(&entry.path(), &refname, census)?;
        } else if name.ends_with(".lock") {
            census.ref_locks += 1;
        } else {
            census.loose_refs += 1;
            census
                .namespaces
                .entry(ref_namespace(&refname).to_string())
                .or_default()
                .loose += 1;
        }
    }
    Ok(())
}

/// The shape of a repository's object database, taken without any lock and
/// without spawning git.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ObjectStoreCensus {
    /// `.pack` files under `objects/pack`, kept and cruft packs included.
    pub packs: u64,
    /// Packs with a `.keep` beside them. Cairn's own are the delta pins a
    /// publication holds until its tree is committed into jj; no repack rewrites
    /// or deletes a kept pack.
    pub kept_packs: u64,
    /// Packs with a `.mtimes` beside them: cruft packs, which hold unreferenced
    /// objects with each object's own modification time.
    pub cruft_packs: u64,
    /// Bytes of the `.pack` files themselves; their indexes are not counted.
    pub pack_bytes: u64,
    /// Loose objects, estimated the way `git gc --auto` estimates them: the
    /// entries of `objects/17` times 256. Listing every loose object directory
    /// of a store holding 668k of them is what this census avoids.
    pub loose_objects: u64,
    /// Whether `objects/pack/multi-pack-index` exists.
    pub multi_pack_index: bool,
}

/// Measure a repository's object database from one listing of `objects/pack`
/// and one of `objects/17`.
pub fn census_object_store(git_dir: &Path) -> Result<ObjectStoreCensus, String> {
    let objects = git_dir.join("objects");
    let pack_dir = objects.join("pack");
    let mut census = ObjectStoreCensus::default();
    let mut names = HashSet::new();
    let mut packs = Vec::new();
    match std::fs::read_dir(&pack_dir) {
        Ok(entries) => {
            for entry in entries {
                let entry =
                    entry.map_err(|error| format!("list {}: {error}", pack_dir.display()))?;
                let name = entry.file_name().to_string_lossy().into_owned();
                if let Some(stem) = name.strip_suffix(".pack") {
                    // A pack another repack unlinked between the listing and the
                    // stat is simply gone; it is not an error in the census.
                    let bytes = entry.metadata().map(|meta| meta.len()).unwrap_or(0);
                    packs.push((stem.to_string(), bytes));
                }
                names.insert(name);
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("list {}: {error}", pack_dir.display())),
    }
    for (stem, bytes) in packs {
        census.packs += 1;
        census.pack_bytes += bytes;
        if names.contains(&format!("{stem}.keep")) {
            census.kept_packs += 1;
        }
        if names.contains(&format!("{stem}.mtimes")) {
            census.cruft_packs += 1;
        }
    }
    census.multi_pack_index = names.contains("multi-pack-index");

    let sample = objects.join("17");
    match std::fs::read_dir(&sample) {
        Ok(entries) => {
            let loose = entries
                .filter_map(Result::ok)
                .filter(|entry| {
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    name.len() == 38 && name.bytes().all(|byte| byte.is_ascii_hexdigit())
                })
                .count() as u64;
            census.loose_objects = loose * 256;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("list {}: {error}", sample.display())),
    }
    Ok(census)
}

/// What one repack of the object database did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ObjectStoreCompaction {
    pub before: ObjectStoreCensus,
    pub after: ObjectStoreCensus,
    pub duration: Duration,
}

/// Roll the repository's small packs up into a geometric progression and write
/// a multi-pack index: `git repack --geometric=2 -d -n --write-midx`.
///
/// The large base pack is left alone: a pack is rewritten only when it is less
/// than half the size of the packs below it combined, so the work is
/// proportional to what was written since the last pass, not to the store.
///
/// It never drops an object, which is what lets it run beside every other
/// reader and writer without a lock or a confirmation. Packs it replaces are
/// deleted only after the new pack and index are in place; git and gix (jj)
/// both re-scan the pack directory when an object they look up is missing, and
/// a deleted pack a reader already has mapped stays readable on Unix until it
/// is unmapped. Kept packs are neither rolled up nor deleted (git's default
/// without `--pack-kept-objects`), so a publication's in-flight delta pin is
/// safe; its pack is rolled up on a later pass, once the pin is released.
///
/// `-n` skips `update-server-info`, which would otherwise rewrite `info/refs`
/// naming every ref in the store; bitmaps are off because nothing here serves
/// fetches.
///
/// One consequence callers must know: `--geometric` packs every loose object,
/// whether anything references it or not. Unreferenced objects therefore move
/// into packs before they age out of the retention window, after which
/// `git prune` never finds them; only [`reclaim_unreachable_objects`] drops
/// them.
pub fn compact_object_store(git_dir: &Path) -> Result<ObjectStoreCompaction, String> {
    require_git(
        git_dir,
        (2, 34),
        "geometric compaction with a multi-pack index",
    )?;
    run_repack(
        git_dir,
        &["--geometric=2".to_string()],
        "git repack --geometric",
    )
}

/// Where the reclaim sets aside what it expires: inside the git directory, so
/// moving it back is a rename, and outside `objects/`, so nothing reads from it.
const SET_ASIDE_DIR: &str = "cairn-expired";

/// How a reclaim's `Err` begins when it removed nothing for good: the git on
/// this machine cannot set expired objects aside, or what it set aside was put
/// back. The next prune retries it.
pub const RECLAIM_SKIPPED: &str = "reclaim skipped: ";

/// Repack the whole object database, dropping unreferenced objects older than
/// `keep_newer`: `git repack --cruft --cruft-expiration=<keep_newer>
/// --expire-to=<set-aside> -d -n --write-midx`, then `git prune
/// --expire=<keep_newer>`, the two steps `git gc --cruft` runs, with every
/// expired object first written to a pack set aside under [`SET_ASIDE_DIR`].
///
/// The set-aside closes a race no lease can: gix, like git without its
/// freshening, skips writing an object that already exists and leaves its age
/// alone, so a tree or blob identical to one unreferenced for the whole window
/// can be referenced again by a commit written while the repack runs, and the
/// repack, which read the refs when it started, drops it. jj gives every commit
/// it writes a `refs/jj/keep/` ref, so once `settle` has passed (time for a
/// writer that found the object before the repack dropped it to write its
/// commit), every object anything still needs is reachable from a ref tip
/// that did not exist before the repack. Those tips are walked, stopping at the
/// ones that did, whose objects the repack kept. If nothing is missing the
/// set-aside is deleted; otherwise it is moved back and the reclaim reports
/// what it rescued, with nothing reclaimed until the next prune retries. A
/// set-aside left by an interrupted reclaim is moved back before anything else.
///
/// Every object reachable from any ref, any reflog, or any worktree's index goes
/// into the new main pack, so the operator's branches, stash, and reflogs keep
/// everything they reach regardless of age. Unreferenced objects younger than
/// the cutoff go into a cruft pack that records each one's age (see the module
/// doc for what restamps it); older packed ones are dropped. The repack leaves
/// expired unreferenced *loose* objects where they are, so `git prune`, which
/// walks the same refs, reflogs, and index, deletes those. Neither expires a
/// reflog or prunes a worktree, so neither needs configuration to leave them
/// alone. Kept packs are left in place.
///
/// This rewrites the base pack, so it takes as long as a full `git gc`. It is
/// the only step that removes objects, and the caller gates and schedules it
/// accordingly. Like [`collect_store_garbage`] it waits only for the object
/// leases older than itself and holds no writer off: what a later writer
/// builds is younger than `keep_newer`.
pub fn reclaim_unreachable_objects(
    git_dir: &Path,
    keep_newer: SystemTime,
    settle: Duration,
) -> Result<ObjectStoreCompaction, String> {
    reclaim_with(git_dir, keep_newer, settle, || {})
}

/// [`reclaim_unreachable_objects`], running `expired` once the expired objects
/// are gone from the store and before the check, where a racing writer lands.
fn reclaim_with(
    git_dir: &Path,
    keep_newer: SystemTime,
    settle: Duration,
    expired: impl FnOnce(),
) -> Result<ObjectStoreCompaction, String> {
    let _reclamation = super::object_lease::Reclamation::begin(
        git_dir,
        super::object_lease::RECLAMATION_PATIENCE,
    )?;
    // `--expire-to` arrived in git 2.39. Without it nothing is reclaimed: an
    // unprotected delete is never the fallback.
    require_git(
        git_dir,
        (2, 39),
        "a reclaim that sets expired objects aside",
    )
    .map_err(|error| format!("{RECLAIM_SKIPPED}{error}"))?;
    let set_aside = git_dir.join(SET_ASIDE_DIR);
    let leftover = restore_set_aside(git_dir, &set_aside)?;
    if leftover > 0 {
        log::warn!(
            "{}: restored {leftover} pack(s) an interrupted reclaim set aside",
            git_dir.display()
        );
    }
    std::fs::create_dir_all(&set_aside)
        .map_err(|error| format!("create {}: {error}", set_aside.display()))?;
    let tips_before = ref_tips(git_dir)?;
    let keep_newer = keep_newer
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let expiry = run_repack(
        git_dir,
        &[
            "--cruft".to_string(),
            format!("--cruft-expiration=@{keep_newer} +0000"),
            format!("--expire-to={SET_ASIDE_DIR}/pack"),
        ],
        "git repack --cruft",
    )
    .and_then(|step| {
        let started = Instant::now();
        git_capture(
            git_dir,
            &["prune", &format!("--expire=@{keep_newer} +0000")],
            "git prune",
        )?;
        Ok((step, started.elapsed()))
    });
    let (mut step, pruning) = match expiry {
        Ok(expiry) => expiry,
        Err(error) => {
            restore_set_aside(git_dir, &set_aside)?;
            return Err(error);
        }
    };
    expired();
    std::thread::sleep(settle);
    let started = Instant::now();
    let missing = match objects_missing_since(git_dir, &tips_before) {
        Ok(missing) => missing,
        Err(error) => {
            restore_set_aside(git_dir, &set_aside)?;
            return Err(format!(
                "{RECLAIM_SKIPPED}could not check the store after the repack, so what it \
                 set aside was restored: {error}"
            ));
        }
    };
    if missing.is_empty() {
        std::fs::remove_dir_all(&set_aside)
            .map_err(|error| format!("delete {}: {error}", set_aside.display()))?;
        step.duration += pruning + started.elapsed();
        step.after = census_object_store(git_dir)?;
        return Ok(step);
    }
    restore_set_aside(git_dir, &set_aside)?;
    let still_missing = objects_missing_since(git_dir, &tips_before)?;
    if !still_missing.is_empty() {
        return Err(format!(
            "{} object(s) a ref reaches are missing even with the set-aside restored, \
             so the reclaim did not drop them: {}",
            still_missing.len(),
            sample(&still_missing)
        ));
    }
    log::warn!(
        "{}: the reclaim set aside {} object(s) a writer referenced again while it ran, \
         and restored them: {}",
        git_dir.display(),
        missing.len(),
        missing.join(" ")
    );
    Err(format!(
        "{RECLAIM_SKIPPED}restored {} object(s) a writer referenced again during the \
         reclaim: {}",
        missing.len(),
        sample(&missing)
    ))
}

fn sample(objects: &[String]) -> String {
    let mut named = objects
        .iter()
        .take(5)
        .cloned()
        .collect::<Vec<_>>()
        .join(" ");
    if objects.len() > 5 {
        named.push_str(&format!(" and {} more", objects.len() - 5));
    }
    named
}

/// The distinct objects the store's refs point at.
fn ref_tips(git_dir: &Path) -> Result<HashSet<String>, String> {
    Ok(git_capture(
        git_dir,
        &["for-each-ref", "--format=%(objectname)"],
        "list refs",
    )?
    .lines()
    .map(str::to_string)
    .collect())
}

/// Objects reachable from a ref tip absent from `before` that the store no
/// longer has, as `git rev-list --missing=print` names them (a missing tree
/// stands for what it held). The walk stops at every tip in `before` that is
/// still a tip, because the repack, having read the refs after `before` was
/// taken, kept everything those reach.
fn objects_missing_since(git_dir: &Path, before: &HashSet<String>) -> Result<Vec<String>, String> {
    let after = ref_tips(git_dir)?;
    let mut input = String::new();
    for tip in after.difference(before) {
        input.push_str(tip);
        input.push('\n');
    }
    if input.is_empty() {
        return Ok(Vec::new());
    }
    for tip in after.intersection(before) {
        input.push('^');
        input.push_str(tip);
        input.push('\n');
    }
    let mut child = cairn_platform::env::git()
        .args([
            "--git-dir=.",
            "rev-list",
            "--objects",
            "--missing=print",
            "--stdin",
        ])
        .current_dir(git_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| format!("start git rev-list: {error}"))?;
    let mut stdin = child.stdin.take().expect("stdin is piped");
    let output = std::thread::scope(|scope| {
        let writer = scope.spawn(move || stdin.write_all(input.as_bytes()));
        let output = child.wait_with_output();
        (writer.join(), output)
    });
    let output = match output {
        (Ok(Ok(())), Ok(output)) => output,
        (_, Err(error)) | (Ok(Err(error)), _) => return Err(format!("git rev-list: {error}")),
        (Err(_), _) => return Err("git rev-list: the stdin writer panicked".to_string()),
    };
    if !output.status.success() {
        return Err(format!(
            "git rev-list: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| line.strip_prefix('?'))
        .map(str::to_string)
        .collect())
}

/// Move every pack under `set_aside` back into the object database and index
/// it in the multi-pack index, returning how many packs came back. Each `.idx`
/// moves last, because git and gix find a pack by its index.
fn restore_set_aside(git_dir: &Path, set_aside: &Path) -> Result<usize, String> {
    let entries = match std::fs::read_dir(set_aside) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(format!("list {}: {error}", set_aside.display())),
    };
    let mut files: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .collect();
    files.sort_by_key(|file| file.extension().is_some_and(|extension| extension == "idx"));
    let pack_dir = git_dir.join("objects").join("pack");
    let mut packs = 0;
    for file in files {
        let Some(name) = file.file_name() else {
            continue;
        };
        let target = pack_dir.join(name);
        if target.exists() {
            // The same pack, by its content hash, is already in the store.
            continue;
        }
        std::fs::rename(&file, &target)
            .map_err(|error| format!("restore {}: {error}", file.display()))?;
        if target
            .extension()
            .is_some_and(|extension| extension == "pack")
        {
            packs += 1;
        }
    }
    if packs > 0 {
        git_capture(
            git_dir,
            &["multi-pack-index", "write"],
            "index the restored packs",
        )?;
    }
    std::fs::remove_dir_all(set_aside)
        .map_err(|error| format!("delete {}: {error}", set_aside.display()))?;
    Ok(packs)
}

fn run_repack(
    git_dir: &Path,
    mode: &[String],
    context: &str,
) -> Result<ObjectStoreCompaction, String> {
    let before = census_object_store(git_dir)?;
    let started = Instant::now();
    let output = cairn_platform::env::git()
        .args(["--git-dir=.", "-c", "repack.writeBitmaps=false", "repack"])
        .args(mode)
        .args(["-d", "-n", "--write-midx", "--quiet"])
        .current_dir(git_dir)
        .output()
        .map_err(|error| format!("start {context}: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "{context}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    let duration = started.elapsed();
    Ok(ObjectStoreCompaction {
        before,
        after: census_object_store(git_dir)?,
        duration,
    })
}

/// Refuse, naming the version found, when the git these steps spawn is older
/// than the one that introduced the options they pass.
fn require_git(git_dir: &Path, minimum: (u32, u32), what: &str) -> Result<(), String> {
    let reported = git_capture(git_dir, &["version"], "read the git version")?;
    match parse_git_version(&reported) {
        Some(found) if found >= minimum => Ok(()),
        Some((major, minor)) => Err(format!(
            "{what} needs git {}.{} or later, and the git on this machine's PATH is {major}.{minor}",
            minimum.0, minimum.1
        )),
        None => Err(format!(
            "{what}: could not read a version from `git version` (`{}`)",
            reported.trim()
        )),
    }
}

/// `(major, minor)` from `git version 2.39.5 (Apple Git-154)` and its kin.
fn parse_git_version(reported: &str) -> Option<(u32, u32)> {
    let version = reported.trim().strip_prefix("git version ")?;
    let mut parts = version.split(|c: char| !c.is_ascii_digit());
    Some((parts.next()?.parse().ok()?, parts.next()?.parse().ok()?))
}

/// How many operations the store's operation log holds, by counting its files.
pub fn operation_count(store: &Path) -> Result<u64, String> {
    let dir = store
        .join(".jj")
        .join("repo")
        .join("op_store")
        .join("operations");
    let entries =
        std::fs::read_dir(&dir).map_err(|error| format!("list {}: {error}", dir.display()))?;
    Ok(entries.filter_map(Result::ok).count() as u64)
}

/// What truncating the operation log did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OperationLogTruncation {
    /// Retained operations rewritten onto the root operation, each with a new
    /// id: the window the prepare found, plus every catch-up.
    pub reparented: u64,
    /// Of those, operations written after the prepare's first walk and
    /// rewritten by off-lock catch-up rounds.
    pub caught_up: u64,
    pub catch_up_rounds: u64,
    /// Of those, operations rewritten under the store lock.
    pub caught_up_locked: u64,
    /// Time spent rewriting without the store lock, catch-up rounds included.
    pub prepare: Duration,
    /// Time spent linking the old head's commit index to its rewritten id,
    /// summed over every carry. Nothing is ever reindexed.
    pub index_carry: Duration,
    /// Time the finish ran, all of it under the caller's store lock.
    pub locked: Duration,
}

/// The most operations [`PreparedTruncation::finish`] rewrites under the store
/// lock; more refuses with [`TRUNCATION_BUSY`] and nothing changed. At the
/// measured 5.7 ms per operation this is about 1.2 s.
pub const LOCKED_CATCH_UP_LIMIT: usize = 200;

/// Off-lock catch-up rounds a prepare runs before it decides the store writes
/// operations faster than it can follow.
pub const CATCH_UP_ROUNDS: u64 = 5;

/// How long a prepared truncation stays usable after its first rewritten
/// operation was written. Those operations are unreachable until the finish
/// moves the head, so the store's garbage collection must not be able to
/// delete them first: its grace for unreachable operations has to exceed this.
pub const PREPARED_TRUNCATION_LIFETIME: Duration = Duration::from_secs(45 * 60);

/// The refusal a truncation returns when the store wrote more operations than
/// it can rewrite under the lock. The caller may release the lock, catch up
/// with [`PreparedTruncation::catch_up`], and finish again.
pub const TRUNCATION_BUSY: &str = "operation-log truncation refused: the store is too busy";

/// The refusal a truncation that reached its deadline returns.
pub const TRUNCATION_DEADLINE: &str = "operation-log truncation refused: it reached its deadline";

/// Names each step of [`PreparedTruncation::finish`] for whoever holds the
/// lock it runs under, so a long hold says where its time went. `()` runs
/// each step as it is.
pub trait TruncationPhases {
    fn phase<T>(&self, name: &'static str, work: impl FnOnce() -> T) -> T;
}

impl TruncationPhases for () {
    fn phase<T>(&self, _name: &'static str, work: impl FnOnce() -> T) -> T {
        work()
    }
}

/// The steps of [`PreparedTruncation::finish`], in the order they run.
pub const TRUNCATION_FINISH_PHASES: [&str; 4] = [
    "catch up operations written while waiting",
    "bring the store working copy to the head",
    "move the operation head",
    "remap the working copy operation",
];

/// Drop every operation that ended before `older_than` from the store's
/// operation log, the in-process equivalent of `jj op abandon ..<op>`, in two
/// halves: this slow one, which takes no lock, and
/// [`PreparedTruncation::finish`], which the caller runs under the store lock.
///
/// Operation ids are content hashes, so cutting the log gives every retained
/// operation a new id, and the rewrite costs about the same whatever it drops.
/// Writing the rewritten operations publishes nothing: they are new,
/// unreachable files until the operation head moves. So they are written here,
/// without the lock, and so is the commit index for the new head. The new head
/// has exactly the old head's view, so its index is the old head's, linked
/// under the new id; without that link jj finds no indexed ancestor among the
/// rewritten ids and reindexes the whole store from scratch.
///
/// Publications keep landing meanwhile. Catch-up rounds rewrite what they
/// added on top of the head, mapping each parent through the ids already
/// rewritten, until at most [`LOCKED_CATCH_UP_LIMIT`] are pending; the finish
/// rewrites that remainder under the lock. A store that keeps outrunning the
/// rounds is refused as too busy, and an operation that does not descend from
/// the rewritten log (a fork from before the cut, or a head moved backwards)
/// is refused, both with nothing changed.
///
/// The cut keeps the operation the store's own working copy records when the
/// view names no working-copy commit for the store; otherwise the finish
/// brings the working copy to the head first (see
/// [`PreparedTruncation::finish`]). Any other workspace registered in the
/// store records an id the rewrite cannot reach, so the truncation refuses
/// while one of them still exists on disk; a registration whose directory is
/// gone is a leftover nothing will load again.
///
/// It stops at `deadline` with nothing changed, the rewritten operations left
/// as unreachable files the next garbage collection deletes. `Ok(None)` is a
/// store with nothing older than the cut, or one idle for the whole window.
///
/// How many operations became unreachable is not counted here (counting means
/// loading every one of them); the garbage collection that deletes them reports
/// it.
pub fn prepare_operation_log_truncation(
    store: &Path,
    older_than: SystemTime,
    deadline: Instant,
) -> Result<Option<PreparedTruncation>, String> {
    block_on(prepare_inner(store, older_than, deadline))
}

async fn prepare_inner(
    store: &Path,
    older_than: SystemTime,
    deadline: Instant,
) -> Result<Option<PreparedTruncation>, String> {
    let started = Instant::now();
    let workspace = crate::load_workspace(store)?;
    let loader = workspace.repo_loader();
    let op_store = loader.op_store().clone();
    let head = single_head(loader).await?;
    past_deadline(deadline, 0, 0)?;
    let view = head
        .view()
        .await
        .map_err(|error| format!("load the store's head view: {error}"))?;
    refuse_live_foreign_workspaces(&workspace, &view)?;

    let mut cutoff_ms = millis_since_epoch(older_than);
    let wc_op_id = workspace.working_copy().operation_id().clone();
    if wc_op_id != *head.id() && view.get_wc_commit_id(workspace.workspace_name()).is_none() {
        let wc_op = loader
            .load_operation(&wc_op_id)
            .await
            .map_err(|error| format!("load the store working copy's operation: {error}"))?;
        cutoff_ms = cutoff_ms.min(wc_op.metadata().time.end.timestamp.0);
    }

    let mut newest_old: Option<Operation> = None;
    {
        let mut walk = std::pin::pin!(op_walk::walk_ancestors(std::slice::from_ref(&head)));
        while let Some(op) = walk
            .try_next()
            .await
            .map_err(|error| format!("walk the operation log: {error}"))?
        {
            if op.id() == op_store.root_operation_id() {
                break;
            }
            if op.metadata().time.end.timestamp.0 < cutoff_ms {
                newest_old = Some(op);
                break;
            }
        }
    }
    let Some(newest_old) = newest_old else {
        return Ok(None);
    };
    if newest_old.id() == head.id() {
        // The store has been idle for the whole window; the head itself cannot
        // be abandoned, and there is nothing older worth the rewrite.
        return Ok(None);
    }

    let root = loader.root_operation().await;
    let first_written = Instant::now();
    let rewritten = reparent_onto(op_store.as_ref(), &newest_old, &head, &root, deadline).await?;
    let mut prepared = PreparedTruncation {
        store: store.to_owned(),
        deadline,
        first_written,
        report: OperationLogTruncation {
            reparented: rewritten.ids.len() as u64,
            ..Default::default()
        },
        ids: rewritten.ids,
        old_head: head.id().clone(),
        carried: None,
    };
    prepared.new_head()?;
    prepared.carry_index(loader).await?;
    prepared.catch_up_rounds(loader).await?;
    prepared.report.prepare = started.elapsed();
    Ok(Some(prepared))
}

/// A rewritten operation log waiting for its head swap; see
/// [`prepare_operation_log_truncation`].
#[derive(Debug)]
pub struct PreparedTruncation {
    store: PathBuf,
    deadline: Instant,
    first_written: Instant,
    /// Every retained operation's new id, by its old one. The store's working
    /// copy may record any of them, not just the head.
    ids: HashMap<OperationId, OperationId>,
    /// The newest operation of the live log that has been rewritten.
    old_head: OperationId,
    /// The old head whose index was last linked to its rewritten id.
    carried: Option<OperationId>,
    report: OperationLogTruncation,
}

impl PreparedTruncation {
    pub fn store(&self) -> &Path {
        &self.store
    }

    /// Rewrite, without the lock, what the store wrote since the last
    /// catch-up: for a caller whose finish was refused as too busy, before it
    /// takes the lock again.
    pub fn catch_up(&mut self) -> Result<(), String> {
        let started = Instant::now();
        let result = block_on(async {
            let workspace = crate::load_workspace(&self.store)?;
            self.catch_up_rounds(workspace.repo_loader()).await
        });
        self.report.prepare += started.elapsed();
        result
    }

    /// Swap the operation head to the rewritten log, under the store lock the
    /// caller holds, which every restore's snapshot is taken under.
    ///
    /// The swap orphans the operations it replaces but deletes nothing, so it
    /// holds off no object lease. A detached snapshot captured before it keeps
    /// reading its captured operation by id (`--at-op`, a rollback to it), and
    /// that operation stays on disk because the collection that would delete
    /// it waits for every lease older than itself
    /// (see [`object_lease`](super::object_lease)).
    ///
    /// It rewrites what landed while the caller waited for the lock (refusing
    /// with [`TRUNCATION_BUSY`] past [`LOCKED_CATCH_UP_LIMIT`]) and links the
    /// final head's index. The store's own working copy is normally stale,
    /// because every store write except `jj workspace add` passes
    /// `--ignore-working-copy`, so it is brought to the head (the files in the
    /// store's checkout are moved to the view's working-copy commit, the
    /// direction `jj workspace update-stale` takes); then the head moves, and
    /// the working copy is remapped to the head's new id. Clamping the cut to
    /// the stale record instead would pin the retention boundary wherever the
    /// store was last refreshed.
    ///
    /// None of it grows with the window: the hold is the catch-up, a working
    /// copy refresh and two small writes. Up to the head move, a refusal
    /// (including `deadline`) changes nothing visible, and the prepared state
    /// stays usable for another attempt.
    pub fn finish(
        &mut self,
        deadline: Instant,
        phases: &impl TruncationPhases,
    ) -> Result<OperationLogTruncation, String> {
        let started = Instant::now();
        let deadline = deadline.min(self.first_written + PREPARED_TRUNCATION_LIFETIME);
        self.finish_steps(deadline, phases)?;
        self.report.locked = started.elapsed();
        Ok(self.report.clone())
    }

    fn finish_steps(
        &mut self,
        deadline: Instant,
        phases: &impl TruncationPhases,
    ) -> Result<(), String> {
        let [catch_up, refresh, move_head, remap] = TRUNCATION_FINISH_PHASES;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| format!("start the store maintenance runtime: {error}"))?;
        past_locked_deadline(deadline)?;

        let mut workspace = crate::load_workspace(&self.store)?;
        let loader = workspace.repo_loader().clone();
        let swap = phases.phase(catch_up, || {
            runtime.block_on(async {
                let (head, pending) = self.pending(&loader).await?;
                if pending.len() > LOCKED_CATCH_UP_LIMIT {
                    return Err(format!(
                        "{TRUNCATION_BUSY}: it found {} operation(s) written since its last \
                         catch-up, more than the {LOCKED_CATCH_UP_LIMIT} it rewrites under the \
                         store lock; nothing was changed",
                        pending.len()
                    ));
                }
                let caught_up = self.rewrite(&loader, &head, pending, deadline).await?;
                self.report.caught_up_locked = caught_up;
                self.report.reparented += caught_up;
                self.carry_index(&loader).await?;
                self.plan_swap(&workspace, &loader, &head).await
            })
        })?;
        past_locked_deadline(deadline)?;

        phases.phase(refresh, || match &swap.refresh_working_copy {
            Some(wc_commit) => runtime
                .block_on(workspace.check_out(swap.old_head.clone(), None, wc_commit))
                .map(drop)
                .map_err(|error| {
                    format!("bring the store's working copy to the head operation: {error}")
                }),
            None => Ok(()),
        })?;
        past_locked_deadline(deadline)?;

        phases.phase(move_head, || {
            runtime
                .block_on(
                    loader
                        .op_heads_store()
                        .update_op_heads(std::slice::from_ref(&swap.old_head), &swap.new_head),
                )
                .map_err(|error| format!("move the operation head to the truncated log: {error}"))
        })?;
        phases.phase(remap, || {
            runtime.block_on(async {
                let locked = workspace
                    .start_working_copy_mutation()
                    .await
                    .map_err(|error| format!("lock the store working copy: {error}"))?;
                locked
                    .finish(swap.new_wc_op)
                    .await
                    .map(drop)
                    .map_err(|error| format!("remap the store working copy's operation: {error}"))
            })
        })
    }

    /// What the head swap writes, decided from the head the finish caught up
    /// to, without writing anything.
    async fn plan_swap(
        &self,
        workspace: &jj_lib::workspace::Workspace,
        loader: &RepoLoader,
        head: &Operation,
    ) -> Result<HeadSwap, String> {
        let view = head
            .view()
            .await
            .map_err(|error| format!("load the store's head view: {error}"))?;
        refuse_live_foreign_workspaces(workspace, &view)?;
        let new_head = self.new_head()?;
        let wc_op_id = workspace.working_copy().operation_id();
        let (refresh_working_copy, new_wc_op) = if wc_op_id == head.id() {
            (None, new_head.clone())
        } else if let Some(wc_commit_id) = view.get_wc_commit_id(workspace.workspace_name()) {
            let wc_commit = loader
                .store()
                .get_commit(wc_commit_id)
                .map_err(|error| format!("read the store's working-copy commit: {error}"))?;
            (Some(wc_commit), new_head.clone())
        } else {
            let new_wc_op = self.ids.get(wc_op_id).cloned().ok_or_else(|| {
                format!(
                    "operation-log truncation would abandon the store working copy's operation \
                     {}; nothing was changed",
                    wc_op_id.hex()
                )
            })?;
            (None, new_wc_op)
        };
        Ok(HeadSwap {
            old_head: head.id().clone(),
            new_head,
            refresh_working_copy,
            new_wc_op,
        })
    }

    fn new_head(&self) -> Result<OperationId, String> {
        self.ids.get(&self.old_head).cloned().ok_or_else(|| {
            "operation-log truncation did not rewrite the head operation".to_string()
        })
    }

    /// Rewrite what landed on top of the head in rounds, until little enough
    /// is pending for the lock to take the rest.
    async fn catch_up_rounds(&mut self, loader: &RepoLoader) -> Result<(), String> {
        for _ in 0..CATCH_UP_ROUNDS {
            if Instant::now() >= self.first_written + PREPARED_TRUNCATION_LIFETIME {
                return Err(format!(
                    "{TRUNCATION_DEADLINE}: its rewritten operations are older than the {} \
                     minute lifetime that keeps them clear of the garbage collection; nothing \
                     was changed",
                    PREPARED_TRUNCATION_LIFETIME.as_secs() / 60
                ));
            }
            let (head, pending) = self.pending(loader).await?;
            if pending.is_empty() {
                return Ok(());
            }
            let enough = pending.len() <= LOCKED_CATCH_UP_LIMIT;
            let caught_up = self.rewrite(loader, &head, pending, self.deadline).await?;
            self.report.caught_up += caught_up;
            self.report.reparented += caught_up;
            self.report.catch_up_rounds += 1;
            self.carry_index(loader).await?;
            if enough {
                return Ok(());
            }
        }
        Err(format!(
            "{TRUNCATION_BUSY}: after {} catch-up round(s) more than {LOCKED_CATCH_UP_LIMIT} \
             operations were still being written per round; nothing was changed",
            self.report.catch_up_rounds
        ))
    }

    /// The store's single head, and the operations it has that the rewritten
    /// log does not, newest first.
    async fn pending(&self, loader: &RepoLoader) -> Result<(Operation, Vec<Operation>), String> {
        let head = single_head(loader).await?;
        if *head.id() == self.old_head {
            return Ok((head, Vec::new()));
        }
        let old_head = loader
            .load_operation(&self.old_head)
            .await
            .map_err(|error| format!("load the rewritten head operation: {error}"))?;
        let pending: Vec<Operation> = op_walk::walk_ancestors_range(
            std::slice::from_ref(&head),
            std::slice::from_ref(&old_head),
        )
        .try_collect()
        .await
        .map_err(|error| format!("walk the operation log: {error}"))?;
        // Every pending operation is an ancestor of the head, so one naming the
        // old head as a parent is what makes the head its descendant.
        if !pending
            .iter()
            .any(|op| op.parent_ids().contains(&self.old_head))
        {
            return Err(format!(
                "operation-log truncation refused: the store's head {} does not descend from \
                 the operation {} it rewrote; nothing was changed",
                head.id().hex(),
                self.old_head.hex()
            ));
        }
        Ok((head, pending))
    }

    /// Rewrite `pending` (newest first, as [`Self::pending`] returns it) onto
    /// the rewritten log and make `head` the old head. Every parent must
    /// already be rewritten: one that is not was forked from before the cut.
    async fn rewrite(
        &mut self,
        loader: &RepoLoader,
        head: &Operation,
        pending: Vec<Operation>,
        deadline: Instant,
    ) -> Result<u64, String> {
        let total = pending.len();
        let mut staged: HashMap<OperationId, OperationId> = HashMap::new();
        for old in pending.into_iter().rev() {
            past_deadline(deadline, staged.len(), total)?;
            let mut data = old.store_operation().clone();
            data.parents = data
                .parents
                .iter()
                .map(|parent| {
                    staged
                        .get(parent)
                        .or_else(|| self.ids.get(parent))
                        .cloned()
                        .ok_or_else(|| {
                            format!(
                                "operation-log truncation refused: operation {} forked from {}, \
                                 which the truncation does not keep; nothing was changed",
                                old.id().hex(),
                                parent.hex()
                            )
                        })
                })
                .collect::<Result<_, _>>()?;
            let new_id = loader
                .op_store()
                .write_operation(&data)
                .await
                .map_err(|error| format!("write a reparented operation: {error}"))?;
            staged.insert(old.id().clone(), new_id);
        }
        self.ids.extend(staged);
        self.old_head = head.id().clone();
        Ok(total as u64)
    }

    /// Link the old head's commit index to its rewritten id. Both name the
    /// same view, so an empty modification of the old index is the new one,
    /// and saving it writes only the operation link.
    async fn carry_index(&mut self, loader: &RepoLoader) -> Result<(), String> {
        if self.carried.as_ref() == Some(&self.old_head) {
            return Ok(());
        }
        let started = Instant::now();
        let load = |id: OperationId| async move {
            loader
                .load_operation(&id)
                .await
                .map_err(|error| format!("load an operation to carry its index: {error}"))
        };
        let old = load(self.old_head.clone()).await?;
        let new = load(self.new_head()?).await?;
        let index = loader
            .index_store()
            .get_index_at_op(&old, loader.store())
            .await
            .map_err(|error| format!("load the head operation's index: {error}"))?;
        loader
            .index_store()
            .write_index(index.start_modification(), &new)
            .map_err(|error| format!("link the index to the rewritten head: {error}"))?;
        self.carried = Some(self.old_head.clone());
        self.report.index_carry += started.elapsed();
        Ok(())
    }
}

struct HeadSwap {
    old_head: OperationId,
    new_head: OperationId,
    refresh_working_copy: Option<jj_lib::commit::Commit>,
    new_wc_op: OperationId,
}

/// The store's one operation head. Loading at head would merge divergent heads
/// and publish the merge, a change nobody judged; a split log is refused
/// instead, without touching the heads.
async fn single_head(loader: &RepoLoader) -> Result<Operation, String> {
    let heads = loader
        .op_heads_store()
        .get_op_heads()
        .await
        .map_err(|error| format!("read the store's operation heads: {error}"))?;
    let [head_id] = heads.as_slice() else {
        return Err(format!(
            "operation-log truncation refused: the store has {} operation heads, and \
             truncating only from one settled head; nothing was changed",
            heads.len()
        ));
    };
    loader
        .load_operation(head_id)
        .await
        .map_err(|error| format!("load the store's head operation: {error}"))
}

/// A workspace other than the store's own whose directory still exists would
/// be left recording an operation id that no longer exists.
fn refuse_live_foreign_workspaces(
    workspace: &jj_lib::workspace::Workspace,
    view: &jj_lib::view::View,
) -> Result<(), String> {
    use jj_lib::workspace_store::{SimpleWorkspaceStore, WorkspaceStore as _};
    let registry = SimpleWorkspaceStore::load(workspace.repo_path())
        .map_err(|error| format!("read the store's workspace registry: {error}"))?;
    let own = workspace.workspace_name();
    let mut live = Vec::new();
    for name in view.wc_commit_ids().keys() {
        if name.as_str() == own.as_str() {
            continue;
        }
        let Some(path) = registry
            .get_workspace_path(name)
            .map_err(|error| format!("read the store's workspace registry: {error}"))?
        else {
            continue;
        };
        let path = workspace.repo_path().join(path);
        if path.join(".jj").exists() {
            live.push(format!("{} ({})", name.as_str(), path.display()));
        }
    }
    if live.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "operation-log truncation refused: workspaces other than the store's own still \
             exist and would be left recording rewritten operation ids: {}; nothing was changed",
            live.join(", ")
        ))
    }
}

struct Reparented {
    ids: HashMap<OperationId, OperationId>,
}

/// `op_walk::reparent_range` for a single cut, keeping the whole old-to-new id
/// map instead of only the new heads: the store's working copy may record any
/// retained operation, not just the head.
async fn reparent_onto(
    op_store: &dyn jj_lib::op_store::OpStore,
    cut: &Operation,
    head: &Operation,
    dest: &Operation,
    deadline: Instant,
) -> Result<Reparented, String> {
    let to_rewrite: Vec<Operation> =
        op_walk::walk_ancestors_range(std::slice::from_ref(head), std::slice::from_ref(cut))
            .try_collect()
            .await
            .map_err(|error| format!("walk the operation log: {error}"))?;
    let total = to_rewrite.len();
    let mut ids = HashMap::new();
    for old in to_rewrite.into_iter().rev() {
        past_deadline(deadline, ids.len(), total)?;
        let mut data = old.store_operation().clone();
        let mut dest_once = Some(dest.id());
        data.parents = data
            .parents
            .iter()
            .filter_map(|id| ids.get(id).or_else(|| dest_once.take()))
            .cloned()
            .collect();
        let new_id = op_store
            .write_operation(&data)
            .await
            .map_err(|error| format!("write a reparented operation: {error}"))?;
        ids.insert(old.id().clone(), new_id);
    }
    Ok(Reparented { ids })
}

fn past_deadline(deadline: Instant, rewritten: usize, total: usize) -> Result<(), String> {
    if Instant::now() < deadline {
        return Ok(());
    }
    Err(format!(
        "{TRUNCATION_DEADLINE} after rewriting {rewritten} of {total} retained operation(s); \
         nothing was changed"
    ))
}

fn past_locked_deadline(deadline: Instant) -> Result<(), String> {
    if Instant::now() < deadline {
        return Ok(());
    }
    Err(format!(
        "{TRUNCATION_DEADLINE} under the store lock, before moving the operation head; \
         nothing was changed"
    ))
}

/// What a garbage collection removed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoreGarbageCollection {
    pub operations_before: u64,
    pub operations_after: u64,
    /// View files in the operation store. Each operation snapshots every ref
    /// and head into one, so they are nearly all of its bytes.
    pub views_before: u64,
    pub views_after: u64,
    /// Bytes of the whole operation store (operations and views).
    pub op_store_bytes_before: u64,
    pub op_store_bytes_after: u64,
    /// Visible and hidden heads the retained operation log still names: the
    /// commits that keep a `refs/jj/keep` ref.
    pub index_heads: u64,
    pub keep_refs_before: u64,
    pub keep_refs_removed: u64,
    pub keep_refs_created: u64,
    /// Keep refs left alone because a stale `<ref>.lock` blocks them.
    pub keep_refs_locked: u64,
    pub op_store_gc: Duration,
    pub ref_phase: Duration,
}

/// Garbage-collect the store.
///
/// The first two of jj 0.42's `jj util gc` phases: unreachable operations and
/// views, then the keep refs (recreated for the index heads only) and the
/// commit metadata table. Each protects what was written recently by mtime,
/// which is what lets it run beside other writers without the store lock. The
/// third phase, Git objects, is [`reclaim_unreachable_objects`], which the
/// caller runs after this so every hidden commit inside the window has its
/// keep ref when the repack walks.
///
/// Reachability in the operation store is read from the operation heads when
/// the collection starts, so `op_store_newer` only has to cover a writer
/// outside the store lock whose operation and view are written but whose
/// operation-head update has not landed yet: anything written after the heads
/// were read is younger than it. It is the grace, not the retention window:
/// the truncation decides which operations are kept, and sparing every
/// unreachable view younger than the window would keep the window's views on
/// disk whatever the truncation dropped. `extras_newer` protects the commit
/// metadata table, whose entries describe hidden commits the retention window
/// still keeps.
///
/// Keep refs get their own, much shorter, grace (`keep_refs_newer`). jj spares a
/// young loose keep ref because the commit it protects may belong to an
/// operation that has not committed yet, and that race lasts seconds. The
/// retention window is already carried by the operation log, whose index heads
/// name every hidden commit inside it, and by the object prune date; sparing
/// keep refs for the whole window measured as 15,920 surplus loose refs on the
/// first pass and would hold a month of them in steady state.
///
/// Writers are never held off. The collection first waits for the object
/// leases taken before it to end (a snapshot from before the truncation's swap
/// may still read an operation the swap orphaned), and ignores leases taken
/// after; see [`object_lease`](super::object_lease) for why that is enough. A
/// lease outliving the patience defers the collection with an error starting
/// [`RECLAMATION_DEFERRED`](super::RECLAMATION_DEFERRED), with nothing deleted.
pub fn collect_store_garbage(
    store: &Path,
    op_store_newer: SystemTime,
    extras_newer: SystemTime,
    keep_refs_newer: SystemTime,
) -> Result<StoreGarbageCollection, String> {
    let _reclamation = super::object_lease::Reclamation::for_store(
        store,
        super::object_lease::RECLAMATION_PATIENCE,
    )?;
    block_on(collect_store_garbage_inner(
        store,
        op_store_newer,
        extras_newer,
        keep_refs_newer,
    ))
}

async fn collect_store_garbage_inner(
    store: &Path,
    op_store_newer: SystemTime,
    extras_newer: SystemTime,
    keep_refs_newer: SystemTime,
) -> Result<StoreGarbageCollection, String> {
    let git_dir = store_git_dir(store)
        .ok_or_else(|| format!("resolve the Git repository behind {}", store.display()))?;
    let before = OpStoreFootprint::measure(store);
    let mut report = StoreGarbageCollection {
        operations_before: operation_count(store)?,
        views_before: before.views,
        op_store_bytes_before: before.bytes,
        ..Default::default()
    };

    let started = Instant::now();
    let repo = load_repo(store).await?;
    repo.op_store()
        .gc(std::slice::from_ref(repo.op_id()), op_store_newer)
        .await
        .map_err(|error| format!("collect unreachable operations: {error}"))?;
    report.op_store_gc = started.elapsed();
    report.operations_after = operation_count(store)?;
    let after = OpStoreFootprint::measure(store);
    report.views_after = after.views;
    report.op_store_bytes_after = after.bytes;

    let started = Instant::now();
    let root_commit = repo.store().root_commit_id().hex();
    let heads: HashSet<String> = repo
        .index()
        .all_heads_for_gc()
        .map_err(|error| format!("read the index heads: {error}"))?
        .map(|id| id.hex())
        .filter(|id| *id != root_commit)
        .collect();
    report.index_heads = heads.len() as u64;
    recreate_keep_refs(store, &git_dir, &heads, keep_refs_newer, &mut report)?;
    let extras = TableStore::load(
        store.join(".jj").join("repo").join("store").join("extra"),
        COMMIT_ID_LENGTH,
    );
    let extras_head = extras
        .get_head()
        .map_err(|error| format!("read the commit metadata table: {error}"))?;
    extras
        .gc(&extras_head, extras_newer)
        .map_err(|error| format!("collect the commit metadata table: {error}"))?;
    report.ref_phase = started.elapsed();
    Ok(report)
}

/// View files and total bytes of the store's operation store, from file
/// metadata. Only the operation store is walked: the commit metadata table
/// beside it holds hundreds of thousands of files on a long-lived store.
struct OpStoreFootprint {
    views: u64,
    bytes: u64,
}

impl OpStoreFootprint {
    fn measure(store: &Path) -> Self {
        let op_store = store.join(".jj").join("repo").join("op_store");
        let mut footprint = Self { views: 0, bytes: 0 };
        let Ok(entries) = std::fs::read_dir(&op_store) else {
            return footprint;
        };
        for entry in entries.filter_map(Result::ok) {
            let path = entry.path();
            let is_views = entry.file_name() == "views";
            match entry.file_type() {
                Ok(kind) if kind.is_dir() => {
                    let Ok(files) = std::fs::read_dir(&path) else {
                        continue;
                    };
                    for file in files.filter_map(Result::ok) {
                        let Ok(metadata) = file.metadata() else {
                            continue;
                        };
                        if metadata.is_file() {
                            footprint.bytes += metadata.len();
                            footprint.views += u64::from(is_views);
                        }
                    }
                }
                Ok(kind) if kind.is_file() => {
                    footprint.bytes += entry.metadata().map(|meta| meta.len()).unwrap_or(0);
                }
                _ => {}
            }
        }
        footprint
    }
}

/// Keep exactly one `refs/jj/keep` ref per index head, plus any loose keep ref
/// written after `keep_newer` (a commit a concurrent writer is landing right
/// now).
fn recreate_keep_refs(
    store: &Path,
    git_dir: &Path,
    heads: &HashSet<String>,
    keep_newer: SystemTime,
    report: &mut StoreGarbageCollection,
) -> Result<(), String> {
    let listing = git_capture(
        git_dir,
        &[
            "for-each-ref",
            "--format=%(objectname) %(refname)",
            NO_GC_REF_PREFIX,
        ],
        "list keep refs",
    )?;
    let mut covered = HashSet::new();
    let mut retire = Vec::new();
    for line in listing.lines() {
        let Some((oid, name)) = line.split_once(' ') else {
            continue;
        };
        report.keep_refs_before += 1;
        let named_for_target = name.strip_prefix(NO_GC_REF_PREFIX) == Some(oid);
        if named_for_target && heads.contains(oid) {
            covered.insert(oid.to_string());
            continue;
        }
        let loose = git_dir.join(name);
        if loose
            .metadata()
            .and_then(|metadata| metadata.modified())
            .is_ok_and(|modified| modified > keep_newer)
        {
            continue;
        }
        retire.push(RefTarget {
            name: name.to_string(),
            oid: oid.to_string(),
        });
    }
    // Recreate before retiring, so no head is ever without its keep ref.
    let missing: Vec<String> = heads
        .difference(&covered)
        .map(|head| format!("update {NO_GC_REF_PREFIX}{head} {head}\n"))
        .collect();
    for chunk in missing.chunks(REF_TRANSACTION_CHUNK) {
        let transaction = chunk.concat();
        with_packed_refs_patience(PackedRefs::JjStore(store), "recreate keep refs", || {
            update_refs(git_dir, &transaction)
        })?;
        report.keep_refs_created += chunk.len() as u64;
    }
    let retired = retire_refs(PackedRefs::JjStore(store), git_dir, &retire)?;
    report.keep_refs_removed = retired.removed;
    report.keep_refs_locked = retired.locked;
    Ok(())
}

/// How many refs one `update-ref` transaction carries. Every transaction that
/// touches a packed ref holds `packed-refs.lock` until it commits; deleting
/// 192,364 keep refs as one transaction held it for over two minutes, far past
/// the 30 s every other writer waits. A thousand refs commit in under a second.
const REF_TRANSACTION_CHUNK: usize = 1000;

/// A ref and the object it must still name when it is deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefTarget {
    pub name: String,
    pub oid: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RetiredRefs {
    pub removed: u64,
    /// Refs left in place because a leftover `<ref>.lock` blocks every update of
    /// them; naming one would fail the whole transaction it rode in.
    pub locked: u64,
}

/// Delete refs in bounded transactions, each waiting out `packed-refs.lock`
/// contention.
///
/// Each deletion names the object the ref must still hold, so a ref some writer
/// moved since it was listed fails its transaction rather than being deleted
/// out from under that writer. Such a failure surfaces; the refs retired in
/// earlier transactions stay retired.
pub fn retire_refs(
    scope: PackedRefs<'_>,
    git_dir: &Path,
    refs: &[RefTarget],
) -> Result<RetiredRefs, String> {
    let mut retired = RetiredRefs::default();
    let mut deletable = Vec::with_capacity(refs.len());
    for target in refs {
        if git_dir.join(format!("{}.lock", target.name)).exists() {
            retired.locked += 1;
        } else {
            deletable.push(format!("delete {} {}\n", target.name, target.oid));
        }
    }
    for chunk in deletable.chunks(REF_TRANSACTION_CHUNK) {
        let transaction = chunk.concat();
        with_packed_refs_patience(scope, "retire refs", || update_refs(git_dir, &transaction))?;
        retired.removed += chunk.len() as u64;
    }
    Ok(retired)
}

/// List refs under `prefix` with the object each names.
pub fn list_refs(git_dir: &Path, prefix: &str) -> Result<Vec<RefTarget>, String> {
    Ok(git_capture(
        git_dir,
        &["for-each-ref", "--format=%(objectname) %(refname)", prefix],
        "list refs",
    )?
    .lines()
    .filter_map(|line| line.split_once(' '))
    .map(|(oid, name)| RefTarget {
        name: name.to_string(),
        oid: oid.to_string(),
    })
    .collect())
}

/// Apply a `git update-ref --stdin` transaction: every line lands or none do.
fn update_refs(git_dir: &Path, transaction: &str) -> Result<(), String> {
    let mut child = cairn_platform::env::git()
        .arg("--git-dir=.")
        .args(["update-ref", "--stdin"])
        .current_dir(git_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| format!("start git update-ref: {error}"))?;
    child
        .stdin
        .take()
        .ok_or_else(|| "git update-ref has no stdin".to_string())?
        .write_all(transaction.as_bytes())
        .map_err(|error| format!("feed git update-ref: {error}"))?;
    let output = child
        .wait_with_output()
        .map_err(|error| format!("wait for git update-ref: {error}"))?;
    if output.status.success() {
        Ok(())
    } else {
        Err(format!(
            "git update-ref: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    }
}

fn git_capture(git_dir: &Path, args: &[&str], context: &str) -> Result<String, String> {
    let output = cairn_platform::env::git()
        .arg("--git-dir=.")
        .args(args)
        .current_dir(git_dir)
        .output()
        .map_err(|error| format!("{context}: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "{context}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// Remote bookmarks one `jj bookmark untrack` names at a time, so the command
/// line stays far below any platform's argument limit.
const UNTRACK_CHUNK: usize = 200;

/// What retiring finished branches' remote-tracking refs changed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RetiredTrackingRefs {
    /// The operation the store was at before the retirement wrote anything:
    /// restoring it brings the remote bookmarks back. Empty when nothing was
    /// retired.
    pub operation_before: String,
    /// Each `refs/remotes/<remote>/<branch>` deleted, with the object it held,
    /// which is what re-creating it takes. The `<branch>@<remote>` remote
    /// bookmark went with it.
    pub refs: Vec<RefTarget>,
    /// Finished branches whose tracking ref stays because a leftover
    /// `<ref>.lock` blocks every update of it.
    pub locked: u64,
}

/// Remove the remote-tracking ref `refs/remotes/<remote>/<branch>`, and with it
/// the `<branch>@<remote>` remote bookmark, for each branch in `finished`.
///
/// A remote bookmark anchors its whole history in the store's view, and
/// nothing else removes one: the store fetches one branch at a time and never
/// prunes, so a tracking ref outlives the branch the remote deleted after its
/// merge. Which branches are finished is the caller's decision, made from its
/// own records. It must never be read off the remote's advertisement, which can
/// lag this store's own push, so a branch missing from it may be one the store
/// has just published.
///
/// A local bookmark of the same name stays exactly where it is. jj's import
/// carries a deleted remote ref through to the local bookmark tracking it: a
/// local bookmark still at the remote's commit is deleted with it, and one that
/// moved on becomes a conflict between the move and the deletion. Each tracked
/// remote bookmark is therefore untracked first, and the import then drops only
/// the remote bookmark. Each ref deletion names the object the ref held when
/// listed, so a ref a push moved since fails the deletion instead of being
/// lost. The caller holds the store lock.
pub fn retire_remote_tracking_refs(
    jj: &super::JjEnv,
    store: &Path,
    remote: &str,
    finished: &[String],
) -> Result<RetiredTrackingRefs, String> {
    let mut retired = RetiredTrackingRefs::default();
    if finished.is_empty() {
        return Ok(retired);
    }
    let git_dir = store_git_dir(store)
        .ok_or_else(|| format!("{} has no git repository behind it", store.display()))?;
    let prefix = format!("refs/remotes/{remote}/");
    let finished: HashSet<&str> = finished.iter().map(String::as_str).collect();
    let mut lingering = Vec::new();
    for target in list_refs(&git_dir, &prefix)? {
        if !target
            .name
            .strip_prefix(&prefix)
            .is_some_and(|branch| finished.contains(branch))
        {
            continue;
        }
        if git_dir.join(format!("{}.lock", target.name)).exists() {
            retired.locked += 1;
        } else {
            lingering.push(target);
        }
    }
    if lingering.is_empty() {
        return Ok(retired);
    }

    retired.operation_before = super::operation_id(jj, store)?;
    let tracked = tracked_remote_bookmarks(jj, store, remote)?;
    let untrack: Vec<String> = lingering
        .iter()
        .map(|target| &target.name[prefix.len()..])
        .filter(|branch| tracked.contains(*branch))
        .map(|branch| format!("exact:{branch:?}"))
        .collect();
    let remote_flag = format!("--remote={remote}");
    for chunk in untrack.chunks(UNTRACK_CHUNK) {
        let mut args = vec!["bookmark", "untrack"];
        args.extend(chunk.iter().map(String::as_str));
        args.extend([remote_flag.as_str(), "--ignore-working-copy"]);
        super::run_store_rewrite(jj, store, &args, "jj bookmark untrack (finished branches)")?;
    }

    retire_refs(PackedRefs::JjStore(store), &git_dir, &lingering)?;
    super::import_git(jj, store)?;

    let remaining: HashSet<String> = list_refs(&git_dir, &prefix)?
        .into_iter()
        .map(|target| target.name)
        .collect();
    for target in lingering {
        if remaining.contains(&target.name) {
            retired.locked += 1;
        } else {
            retired.refs.push(target);
        }
    }
    Ok(retired)
}

/// Every `<branch>@<remote>` the store tracks, by branch name.
fn tracked_remote_bookmarks(
    jj: &super::JjEnv,
    store: &Path,
    remote: &str,
) -> Result<HashSet<String>, String> {
    Ok(jj
        .run(
            store,
            &[
                "bookmark",
                "list",
                "--all-remotes",
                "--ignore-working-copy",
                "-T",
                &format!("if(remote == {remote:?} && tracked, name ++ \"\\n\", \"\")"),
            ],
            "jj bookmark list (tracked remote bookmarks)",
        )?
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(ToOwned::to_owned)
        .collect())
}

/// What one sweep of a store's view changed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoreViewSweep {
    /// The operation the store was at before the sweep wrote anything: restoring
    /// it undoes the whole sweep.
    pub operation_before: String,
    /// Conflicted bookmarks settled on the version that supersets the others.
    pub bookmarks_resolved: Vec<ResolvedTwinBookmark>,
    /// Visible heads the sweep hid, and every commit hidden with them.
    pub heads_hidden: u64,
    pub commits_hidden: u64,
}

/// A conflicted bookmark whose versions were the same branch on different
/// bases, settled on the one replayed onto the newest base.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedTwinBookmark {
    pub bookmark: String,
    pub kept: String,
    pub dropped: Vec<String>,
}

/// Hide everything in a store's view that nothing references, after settling
/// the bookmark conflicts that are only a replay seen twice.
///
/// A commit stays visible while a local bookmark, a remote bookmark, a tag, a
/// working copy, or `trunk()` reaches it, or while it is younger than `grace`
/// (a writer outside the store lock may not yet have named it). Everything else
/// is superseded or abandoned history: the old version of a rebased branch that
/// a later step made visible again, a branch a squash moved its bookmark off,
/// scratch left by an interrupted rewrite. Every visible head keeps its objects
/// alive and every twin makes `divergent()` noise, so it is hidden. The hidden
/// set excludes every anchor's whole ancestry, so it is closed under
/// descendants and the abandon rebases nothing.
///
/// This changes the store's view only. Hidden commits still resolve by id, and
/// their objects stay until the object reclaim, which honours every git ref and
/// worktree HEAD, so a slot checked out at a hidden commit keeps it.
///
/// `base_branches` names the project base branches the twin rule measures base
/// advances against; `trunk()` stands in when none is given. The caller holds
/// the store lock.
pub fn sweep_store_view(
    jj: &super::JjEnv,
    store: &Path,
    base_branches: &[String],
    grace: Duration,
) -> Result<StoreViewSweep, String> {
    let mut sweep = StoreViewSweep {
        operation_before: super::operation_id(jj, store)?,
        ..StoreViewSweep::default()
    };
    let bases = if base_branches.is_empty() {
        "trunk()".to_string()
    } else {
        base_branches
            .iter()
            .map(|base| format!("bookmarks(exact:{base:?}) | remote_bookmarks(exact:{base:?})"))
            .collect::<Vec<_>>()
            .join(" | ")
    };
    sweep.bookmarks_resolved = resolve_twin_bookmark_conflicts(jj, store, &bases)?;

    let stray = format!(
        "all() ~ ::(bookmarks() | remote_bookmarks() | tags() | working_copies() | trunk() | \
         root() | committer_date(after:\"{} seconds ago\"))",
        grace.as_secs()
    );
    sweep.heads_hidden = count_revset(jj, store, &format!("heads({stray})"))?;
    if sweep.heads_hidden == 0 {
        return Ok(sweep);
    }
    sweep.commits_hidden = count_revset(jj, store, &stray)?;
    super::run_store_rewrite(
        jj,
        store,
        &["abandon", &stray, "--ignore-working-copy"],
        "jj abandon (unreferenced commits)",
    )?;
    Ok(sweep)
}

/// Settle each conflicted local bookmark whose versions are one branch replayed
/// onto different bases, keeping the version on the newest base.
///
/// One version supersets another when it carries the same changes (the same
/// change ids above the base), sits on a strictly newer base, and differs from
/// it by exactly what the base advanced (`jj diff --summary` between the two
/// versions equals it between their bases). A bookmark is settled only when
/// one version supersets every other; a conflict with a deleted side, or with
/// versions carrying different work, is a real disagreement and is left alone.
fn resolve_twin_bookmark_conflicts(
    jj: &super::JjEnv,
    store: &Path,
    bases: &str,
) -> Result<Vec<ResolvedTwinBookmark>, String> {
    let listing = jj.run(
        store,
        &[
            "bookmark",
            "list",
            "--conflicted",
            "--ignore-working-copy",
            "-T",
            "if(!self.remote(), name ++ \"\\t\" ++ \
             self.added_targets().map(|c| c.commit_id()).join(\",\") ++ \"\\t\" ++ \
             self.removed_targets().map(|c| c.commit_id()).join(\",\") ++ \"\\n\")",
        ],
        "jj bookmark list (conflicted)",
    )?;
    let mut resolved = Vec::new();
    for line in listing.lines() {
        let mut fields = line.split('\t');
        let (Some(name), Some(adds), Some(removes)) = (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        let split = |list: &str| -> Vec<String> {
            list.split(',')
                .filter(|id| !id.is_empty())
                .map(ToOwned::to_owned)
                .collect()
        };
        let (adds, removes) = (split(adds), split(removes));
        // An absent side (the bookmark deleted on one side) is dropped from the
        // listing, so the counts disagree: that is a delete against a move.
        if adds.len() < 2 || adds.len() != removes.len() + 1 {
            continue;
        }
        let Some(kept) = superset_version(jj, store, bases, &adds)? else {
            continue;
        };
        super::run_store_rewrite(
            jj,
            store,
            &[
                "bookmark",
                "set",
                name,
                "-r",
                &kept,
                "--allow-backwards",
                "--ignore-working-copy",
            ],
            "jj bookmark set (settle a replayed twin)",
        )?;
        resolved.push(ResolvedTwinBookmark {
            bookmark: name.to_string(),
            dropped: adds.iter().filter(|id| **id != kept).cloned().collect(),
            kept,
        });
    }
    Ok(resolved)
}

/// The one version among `versions` that supersets every other, if there is one.
fn superset_version(
    jj: &super::JjEnv,
    store: &Path,
    bases: &str,
    versions: &[String],
) -> Result<Option<String>, String> {
    struct Version {
        commit: String,
        base: String,
        changes: Vec<String>,
    }
    let mut described = Vec::with_capacity(versions.len());
    for commit in versions {
        let base = log_ids(
            jj,
            store,
            &format!("heads(::{commit} & ::({bases}))"),
            "commit_id",
        )?;
        let [base] = base.as_slice() else {
            return Ok(None);
        };
        let mut changes = log_ids(jj, store, &format!("::{commit} ~ ::({bases})"), "change_id")?;
        changes.sort();
        described.push(Version {
            commit: commit.clone(),
            base: base.clone(),
            changes,
        });
    }
    let supersets = |newer: &Version, older: &Version| -> Result<bool, String> {
        if newer.changes != older.changes || newer.base == older.base {
            return Ok(false);
        }
        if count_revset(jj, store, &format!("{} & ::{}", older.base, newer.base))? != 1 {
            return Ok(false);
        }
        Ok(diff_summary(jj, store, &older.commit, &newer.commit)?
            == diff_summary(jj, store, &older.base, &newer.base)?)
    };
    let mut winner = None;
    for candidate in &described {
        let mut all = true;
        for other in described
            .iter()
            .filter(|other| other.commit != candidate.commit)
        {
            if !supersets(candidate, other)? {
                all = false;
                break;
            }
        }
        if all {
            if winner.is_some() {
                return Ok(None);
            }
            winner = Some(candidate.commit.clone());
        }
    }
    Ok(winner)
}

fn log_ids(
    jj: &super::JjEnv,
    store: &Path,
    revset: &str,
    field: &str,
) -> Result<Vec<String>, String> {
    Ok(jj
        .run(
            store,
            &[
                "log",
                "-r",
                revset,
                "--no-graph",
                "-T",
                &format!("{field} ++ \"\\n\""),
                "--ignore-working-copy",
            ],
            "jj log (store sweep)",
        )?
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(ToOwned::to_owned)
        .collect())
}

fn count_revset(jj: &super::JjEnv, store: &Path, revset: &str) -> Result<u64, String> {
    Ok(log_ids(jj, store, revset, "commit_id")?.len() as u64)
}

fn diff_summary(
    jj: &super::JjEnv,
    store: &Path,
    from: &str,
    to: &str,
) -> Result<Vec<String>, String> {
    let mut lines: Vec<String> = jj
        .run(
            store,
            &[
                "diff",
                "--summary",
                "--from",
                from,
                "--to",
                to,
                "--ignore-working-copy",
            ],
            "jj diff --summary (store sweep)",
        )?
        .lines()
        .map(ToOwned::to_owned)
        .collect();
    lines.sort();
    Ok(lines)
}

async fn load_repo(store: &Path) -> Result<std::sync::Arc<ReadonlyRepo>, String> {
    crate::load_workspace(store)?
        .repo_loader()
        .load_at_head()
        .await
        .map_err(|error| format!("load the store at its operation head: {error}"))
}

fn millis_since_epoch(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or(0)
}

/// jj-lib futures are not `Send`; each maintenance step runs to completion on
/// its own current-thread runtime, the way the publication transactions do.
fn block_on<T>(future: impl std::future::Future<Output = Result<T, String>>) -> Result<T, String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("start the store maintenance runtime: {error}"))?
        .block_on(future)
}

#[cfg(test)]
mod tests {
    use super::super::testing::*;
    use super::super::*;
    use super::{block_on, load_repo, millis_since_epoch, reclaim_with, SET_ASIDE_DIR};
    use futures::TryStreamExt as _;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::op_walk;
    use jj_lib::operation::Operation;
    use jj_lib::repo::Repo as _;
    use std::collections::HashSet;
    use std::path::{Path, PathBuf};
    use std::time::{Duration, Instant, SystemTime};
    use tempfile::TempDir;

    #[test]
    fn refs_fall_into_their_census_namespace() {
        assert_eq!(ref_namespace("refs/jj/keep/abc"), "jj/keep");
        assert_eq!(ref_namespace("refs/cairn/checks/req"), "cairn/checks");
        assert_eq!(ref_namespace("refs/cairn/rescued/x/1"), "cairn/rescued");
        assert_eq!(ref_namespace("refs/heads/agent/x"), "heads");
        assert_eq!(ref_namespace("refs/headsx/y"), "other");
        assert_eq!(ref_namespace("refs/codex/snapshots/z"), "other");
    }

    #[test]
    fn census_counts_packed_and_loose_refs_without_git() {
        let temp = TempDir::new().unwrap();
        let git_dir = temp.path();
        std::fs::write(
            git_dir.join("packed-refs"),
            "# pack-refs with: peeled fully-peeled sorted \n\
             1111111111111111111111111111111111111111 refs/heads/main\n\
             2222222222222222222222222222222222222222 refs/jj/keep/2222222222222222222222222222222222222222\n\
             3333333333333333333333333333333333333333 refs/tags/v1\n\
             ^4444444444444444444444444444444444444444\n",
        )
        .unwrap();
        let keep = git_dir.join("refs/jj/keep");
        let checks = git_dir.join("refs/cairn/checks");
        std::fs::create_dir_all(&keep).unwrap();
        std::fs::create_dir_all(&checks).unwrap();
        std::fs::write(keep.join("aaaa"), "aaaa\n").unwrap();
        std::fs::write(checks.join("req-1"), "bbbb\n").unwrap();
        std::fs::write(checks.join("req-2.lock"), "").unwrap();
        std::fs::write(git_dir.join("refs/jj/.DS_Store"), "").unwrap();

        let census = census_ref_store(git_dir).unwrap();
        assert_eq!(census.packed_entries, 3, "peeled lines are not refs");
        assert_eq!(census.loose_refs, 2);
        assert_eq!(census.ref_locks, 1);
        assert_eq!(
            census.namespaces["jj/keep"],
            NamespaceRefs {
                packed: 1,
                loose: 1
            }
        );
        assert_eq!(
            census.namespaces["cairn/checks"],
            NamespaceRefs {
                packed: 0,
                loose: 1
            }
        );
        assert_eq!(census.namespaces["heads"].packed, 1);
        assert!(census.packed_bytes > 0);
    }

    #[test]
    fn retiring_refs_skips_a_locked_ref_and_refuses_a_moved_one() {
        let temp = TempDir::new().unwrap();
        let repo = temp.path();
        init_project(repo);
        let head = git_stdout(repo, &["rev-parse", "HEAD"]);
        for name in ["a", "b", "c"] {
            git(
                repo,
                &["update-ref", &format!("refs/cairn/checks/{name}"), &head],
            );
        }
        git(repo, &["pack-refs", "--all"]);
        let git_dir = repo.join(".git");
        // Packing emptied the loose directory; the leftover lock of an
        // interrupted writer is all that remains in it.
        std::fs::create_dir_all(git_dir.join("refs/cairn/checks")).unwrap();
        std::fs::write(git_dir.join("refs/cairn/checks/b.lock"), "").unwrap();
        let listed = list_refs(&git_dir, "refs/cairn/checks/").unwrap();
        assert_eq!(listed.len(), 3);

        let first_two: Vec<RefTarget> = listed
            .iter()
            .filter(|target| !target.name.ends_with("/c"))
            .cloned()
            .collect();
        let retired = retire_refs(PackedRefs::Checkout(repo), &git_dir, &first_two).unwrap();
        assert_eq!(
            retired,
            RetiredRefs {
                removed: 1,
                locked: 1
            }
        );
        let remaining: Vec<String> = list_refs(&git_dir, "refs/cairn/checks/")
            .unwrap()
            .into_iter()
            .map(|target| target.name)
            .collect();
        assert_eq!(remaining, ["refs/cairn/checks/b", "refs/cairn/checks/c"]);

        // A writer moved `c` after it was listed: the stale expectation must
        // refuse rather than delete the writer's new value.
        std::fs::write(repo.join("moved.rs"), "moved\n").unwrap();
        git(repo, &["add", "-A"]);
        git(repo, &["commit", "-q", "-m", "moved"]);
        let moved = git_stdout(repo, &["rev-parse", "HEAD"]);
        git(repo, &["update-ref", "refs/cairn/checks/c", &moved]);
        let stale: Vec<RefTarget> = listed
            .into_iter()
            .filter(|target| target.name.ends_with("/c"))
            .collect();
        assert!(retire_refs(PackedRefs::Checkout(repo), &git_dir, &stale).is_err());
        assert_eq!(
            git_stdout(repo, &["rev-parse", "refs/cairn/checks/c"]),
            moved
        );
    }

    struct Fixture {
        _home: TempDir,
        proj: TempDir,
        jj: JjEnv,
        store: PathBuf,
    }

    impl Fixture {
        fn new() -> Option<Self> {
            let bin = jj_bin()?;
            let home = TempDir::new().unwrap();
            let proj = TempDir::new().unwrap();
            init_project(proj.path());
            let jj = JjEnv::resolve(&bin, home.path());
            let store = home.path().join("jj-stores").join("proj");
            ensure_project_store(&jj, &store, proj.path()).unwrap();
            Some(Self {
                _home: home,
                proj,
                jj,
                store,
            })
        }

        fn jj(&self, args: &[&str]) -> String {
            let mut args = args.to_vec();
            args.push("--ignore-working-copy");
            self.jj
                .run(&self.store, &args, "maintenance fixture")
                .unwrap()
        }

        /// A branch whose commits were each described twice, so every rewrite
        /// leaves a hidden predecessor head behind in the operation log.
        fn rewritten_history(&self, branch: &str) {
            let mut parent = "main".to_string();
            for round in 0..3 {
                self.jj(&["new", &parent, "--no-edit", "-m", &format!("draft {round}")]);
                let commit = self.jj(&[
                    "log",
                    "-r",
                    &format!("latest(children({parent}))"),
                    "--no-graph",
                    "-T",
                    "commit_id",
                ]);
                self.jj(&["describe", "-r", &commit, "-m", &format!("final {round}")]);
                parent = self.jj(&[
                    "log",
                    "-r",
                    &format!("latest(children({parent}))"),
                    "--no-graph",
                    "-T",
                    "commit_id",
                ]);
            }
            create_bookmark_at(&self.jj, &self.store, branch, &parent).unwrap();
        }

        fn git_dir(&self) -> PathBuf {
            store_git_dir(&self.store).expect("the fixture store resolves its git dir")
        }

        fn branch_tips(&self) -> String {
            git_stdout(
                self.proj.path(),
                &[
                    "for-each-ref",
                    "--format=%(refname) %(objectname)",
                    "refs/heads",
                    "refs/stash",
                ],
            )
        }
    }

    /// History before the cut, a marker operation after it, and the store's
    /// working copy at the head: the shape of a live store a day into the pass.
    fn cut_after_rewrites(fx: &Fixture) -> SystemTime {
        fx.rewritten_history("agent/rewritten");
        std::thread::sleep(Duration::from_millis(1100));
        let cutoff = SystemTime::now();
        std::thread::sleep(Duration::from_millis(50));
        fx.jj(&["bookmark", "create", "after-cut", "-r", "main"]);
        cutoff
    }

    fn object_exists(repo: &Path, object: &str) -> bool {
        cairn_platform::env::git()
            .args(["cat-file", "-e", object])
            .current_dir(repo)
            .status()
            .unwrap()
            .success()
    }

    fn loose_object_path(git_dir: &Path, object: &str) -> PathBuf {
        git_dir
            .join("objects")
            .join(&object[..2])
            .join(&object[2..])
    }

    const DAY: Duration = Duration::from_secs(24 * 60 * 60);

    /// Write a blob nothing references, its loose file dated `age` ago.
    fn aged_dangling_blob(repo: &Path, git_dir: &Path, content: &str, age: Duration) -> String {
        std::fs::write(repo.join("aged.txt"), content).unwrap();
        let blob = git_stdout(repo, &["hash-object", "-w", "aged.txt"]);
        std::fs::remove_file(repo.join("aged.txt")).unwrap();
        // git writes loose objects read-only; setting an explicit time needs
        // only ownership, not a writable handle.
        std::fs::File::open(loose_object_path(git_dir, &blob))
            .unwrap()
            .set_modified(SystemTime::now() - age)
            .unwrap();
        blob
    }

    fn cruft_packs(git_dir: &Path) -> Vec<String> {
        let mut stems: Vec<String> = std::fs::read_dir(git_dir.join("objects/pack"))
            .unwrap()
            .filter_map(Result::ok)
            .filter_map(|entry| {
                let name = entry.file_name().to_string_lossy().into_owned();
                name.strip_suffix(".mtimes").map(str::to_string)
            })
            .collect();
        stems.sort();
        stems
    }

    /// What an unreferenced object's age is, and so when the reclaim drops it:
    /// an expired loose object goes at once, a young one moves into a cruft
    /// pack, and one compaction already packed was restamped with the new
    /// pack's date, so it outlives the next reclaim. A cruft pack is never
    /// rolled up by compaction, so the age it records carries to the reclaim
    /// after.
    #[test]
    #[serial_test::serial(jj)]
    fn the_reclaim_ages_unreferenced_objects_by_their_loose_file_or_last_pack() {
        let Some(fx) = Fixture::new() else {
            eprintln!("skipping object reclaim age test: jj not resolvable");
            return;
        };
        let repo = fx.proj.path();
        let git_dir = fx.git_dir();
        let window = SystemTime::now() - 30 * DAY;

        let expired_loose = aged_dangling_blob(repo, &git_dir, "expired\n", 60 * DAY);
        let young_loose = aged_dangling_blob(repo, &git_dir, "young\n", DAY);
        reclaim_unreachable_objects(&git_dir, window, Duration::ZERO).unwrap();
        assert!(
            !object_exists(repo, &expired_loose),
            "an expired loose object is dropped, not left loose"
        );
        assert!(object_exists(repo, &young_loose));
        assert!(!loose_object_path(&git_dir, &young_loose).exists());
        let cruft = cruft_packs(&git_dir);
        assert_eq!(cruft.len(), 1, "the young object is in a cruft pack");

        let restamped = aged_dangling_blob(repo, &git_dir, "restamped\n", 60 * DAY);
        for round in 0..4 {
            std::fs::write(repo.join(format!("round-{round}.rs")), format!("{round}\n")).unwrap();
            git(repo, &["add", "-A"]);
            git(repo, &["commit", "-q", "-m", &format!("round {round}")]);
            git(repo, &["repack", "-q", "-d"]);
        }
        compact_object_store(&git_dir).unwrap();
        assert!(!loose_object_path(&git_dir, &restamped).exists());
        assert_eq!(
            cruft_packs(&git_dir),
            cruft,
            "compaction leaves the cruft pack and the ages it records alone"
        );

        reclaim_unreachable_objects(&git_dir, window, Duration::ZERO).unwrap();
        assert!(
            object_exists(repo, &restamped),
            "compaction restamped the object with its new pack's date, so this reclaim keeps it"
        );
        assert!(object_exists(repo, &young_loose));
    }

    /// Every loose object file, counted exactly rather than estimated.
    fn loose_object_files(git_dir: &Path) -> usize {
        std::fs::read_dir(git_dir.join("objects"))
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                name.len() == 2 && name.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
            .map(|entry| std::fs::read_dir(entry.path()).unwrap().count())
            .sum()
    }

    /// `(stem, objects, kept)` for every pack, the object count read from the
    /// last fanout entry of its version-2 index.
    fn packs(git_dir: &Path) -> Vec<(String, u64, bool)> {
        let dir = git_dir.join("objects/pack");
        let mut packs: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter_map(|entry| {
                let name = entry.file_name().to_string_lossy().into_owned();
                let stem = name.strip_suffix(".pack")?.to_string();
                let index = std::fs::read(dir.join(format!("{stem}.idx"))).unwrap();
                let last_fanout = 8 + 255 * 4;
                let objects =
                    u32::from_be_bytes(index[last_fanout..last_fanout + 4].try_into().unwrap());
                let kept = dir.join(format!("{stem}.keep")).exists();
                Some((stem, u64::from(objects), kept))
            })
            .collect();
        packs.sort_by_key(|(_, objects, _)| *objects);
        packs
    }

    fn all_objects(repo: &Path) -> Vec<String> {
        git_stdout(
            repo,
            &[
                "cat-file",
                "--batch-all-objects",
                "--batch-check=%(objectname)",
            ],
        )
        .lines()
        .map(str::to_string)
        .collect()
    }

    #[test]
    fn git_versions_parse_with_and_without_a_vendor_suffix() {
        assert_eq!(
            super::parse_git_version("git version 2.52.0\n"),
            Some((2, 52))
        );
        assert_eq!(
            super::parse_git_version("git version 2.39.5 (Apple Git-154)"),
            Some((2, 39))
        );
        assert_eq!(
            super::parse_git_version("git version 2.45.1.windows.1"),
            Some((2, 45))
        );
        assert_eq!(super::parse_git_version("not git"), None);
        assert!((2, 33) < (2, 34) && (3, 0) > (2, 37));
    }

    #[test]
    fn the_object_census_counts_packs_and_estimates_loose_objects_without_git() {
        let temp = TempDir::new().unwrap();
        let git_dir = temp.path();
        let pack = git_dir.join("objects/pack");
        std::fs::create_dir_all(&pack).unwrap();
        for stem in ["pack-a", "pack-b", "cairn-delta-pin-c", "pack-cruft"] {
            std::fs::write(pack.join(format!("{stem}.pack")), [0u8; 100]).unwrap();
            std::fs::write(pack.join(format!("{stem}.idx")), [0u8; 10]).unwrap();
        }
        std::fs::write(pack.join("cairn-delta-pin-c.keep"), "").unwrap();
        std::fs::write(pack.join("pack-cruft.mtimes"), "").unwrap();
        std::fs::write(pack.join("tmp_pack_xyz"), "").unwrap();
        let sample = git_dir.join("objects/17");
        std::fs::create_dir_all(&sample).unwrap();
        std::fs::write(sample.join("a".repeat(38)), "").unwrap();
        std::fs::write(sample.join("b".repeat(38)), "").unwrap();
        std::fs::write(sample.join("tmp_obj_xyz"), "").unwrap();

        let census = census_object_store(git_dir).unwrap();
        assert_eq!(
            census,
            ObjectStoreCensus {
                packs: 4,
                kept_packs: 1,
                cruft_packs: 1,
                pack_bytes: 400,
                loose_objects: 512,
                multi_pack_index: false,
            }
        );
        std::fs::write(pack.join("multi-pack-index"), "").unwrap();
        assert!(census_object_store(git_dir).unwrap().multi_pack_index);
        assert_eq!(
            census_object_store(&temp.path().join("missing")).unwrap(),
            ObjectStoreCensus::default(),
            "a repository with no objects yet is empty, not an error"
        );
    }

    #[test]
    #[serial_test::serial(jj)]
    fn compaction_rolls_small_packs_into_a_geometric_progression_with_a_multi_pack_index() {
        let Some(fx) = Fixture::new() else {
            eprintln!("skipping object-store compaction test: jj not resolvable");
            return;
        };
        let repo = fx.proj.path();
        let git_dir = fx.git_dir();
        for round in 0..10 {
            std::fs::write(repo.join(format!("round-{round}.rs")), format!("{round}\n")).unwrap();
            git(repo, &["add", "-A"]);
            git(repo, &["commit", "-q", "-m", &format!("round {round}")]);
            git(repo, &["repack", "-q", "-d"]);
        }
        // A publication's delta pin, held while its tree is committed into jj.
        let (pinned, _, _) = packs(&git_dir).pop().unwrap();
        let keep = git_dir.join(format!("objects/pack/{pinned}.keep"));
        std::fs::write(&keep, "Cairn validated delta publication\n").unwrap();
        // Loose objects: one commit after the last repack, and a blob nothing
        // references.
        std::fs::write(repo.join("loose.rs"), "loose\n").unwrap();
        git(repo, &["add", "-A"]);
        git(repo, &["commit", "-q", "-m", "loose"]);
        std::fs::write(repo.join("dangling.txt"), "dangling\n").unwrap();
        let dangling = git_stdout(repo, &["hash-object", "-w", "dangling.txt"]);
        std::fs::remove_file(repo.join("dangling.txt")).unwrap();
        let objects = all_objects(repo);
        assert!(loose_object_files(&git_dir) > 0);

        let compaction = compact_object_store(&git_dir).unwrap();

        assert_eq!(
            compaction.before.packs, 10,
            "one pack per round: {compaction:?}"
        );
        assert_eq!(compaction.before.kept_packs, 1);
        assert!(!compaction.before.multi_pack_index);
        let after = packs(&git_dir);
        let unkept: Vec<u64> = after
            .iter()
            .filter(|(_, _, kept)| !kept)
            .map(|(_, objects, _)| *objects)
            .collect();
        assert!(
            (unkept.len() as u64) < compaction.before.packs - 1,
            "small packs were rolled up: {after:?}"
        );
        assert!(
            unkept.windows(2).all(|pair| pair[1] >= 2 * pair[0]),
            "the unkept packs form a factor-2 progression: {after:?}"
        );
        assert_eq!(compaction.after.packs, after.len() as u64);
        assert!(compaction.after.multi_pack_index);
        assert!(git_dir.join("objects/pack/multi-pack-index").exists());
        assert!(
            after.iter().any(|(stem, _, kept)| *stem == pinned && *kept),
            "the kept pack and its .keep are untouched"
        );
        assert!(keep.exists());
        assert_eq!(
            loose_object_files(&git_dir),
            0,
            "every loose object was packed"
        );
        assert_eq!(compaction.after.loose_objects, 0);
        assert!(
            object_exists(repo, &dangling),
            "compaction never drops an object, referenced or not"
        );
        let mut check = cairn_platform::env::git()
            .args(["cat-file", "--batch-check"])
            .current_dir(repo)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        std::io::Write::write_all(
            &mut check.stdin.take().unwrap(),
            format!("{}\n", objects.join("\n")).as_bytes(),
        )
        .unwrap();
        let checked = String::from_utf8(check.wait_with_output().unwrap().stdout).unwrap();
        assert_eq!(checked.lines().count(), objects.len());
        assert!(
            !checked.contains("missing"),
            "every object that existed before still resolves:\n{checked}"
        );
        // jj reads the store through gix, which must read the new layout.
        fx.jj(&["log", "-r", "all()", "--no-graph"]);
    }

    /// The backing repository is the operator's own checkout. The reclaim must
    /// leave reflogs, the stash, and every branch exactly as it found them,
    /// keep unreferenced objects inside the window, and drop the older ones,
    /// including those compaction has already moved into a pack.
    #[test]
    #[serial_test::serial(jj)]
    fn reclaim_honours_reflogs_the_stash_and_branches() {
        let Some(fx) = Fixture::new() else {
            eprintln!("skipping object reclaim reflog test: jj not resolvable");
            return;
        };
        let repo = fx.proj.path();
        let git_dir = fx.git_dir();
        // A commit only the reflog still reaches.
        std::fs::write(repo.join("reflogged.rs"), "reflogged\n").unwrap();
        git(repo, &["add", "-A"]);
        git(repo, &["commit", "-q", "-m", "reflogged only"]);
        let reflogged = git_stdout(repo, &["rev-parse", "HEAD"]);
        git(repo, &["reset", "-q", "--hard", "HEAD~1"]);
        // A stash.
        std::fs::write(repo.join("shared.rs"), "stashed\n").unwrap();
        git(repo, &["stash", "-q"]);
        let stash = git_stdout(repo, &["rev-parse", "refs/stash"]);
        // An object nothing reaches at all.
        std::fs::write(repo.join("dangling.txt"), "dangling\n").unwrap();
        let dangling = git_stdout(repo, &["hash-object", "-w", "dangling.txt"]);
        std::fs::remove_file(repo.join("dangling.txt")).unwrap();

        let tips = fx.branch_tips();
        let head_reflog = git_stdout(repo, &["reflog", "show", "HEAD"]);
        let main_reflog = git_stdout(repo, &["reflog", "show", "main"]);

        // The catch the reclaim exists for: compaction packs the dangling
        // object, so `git prune` would never see it again.
        compact_object_store(&git_dir).unwrap();
        assert!(object_exists(repo, &dangling));
        assert!(!loose_object_path(&git_dir, &dangling).exists());

        let future = SystemTime::now() + Duration::from_secs(60);
        collect_store_garbage(&fx.store, future, future, future).unwrap();

        // Inside the window, the unreferenced object survives in a cruft pack.
        let past = SystemTime::now() - DAY;
        let kept = reclaim_unreachable_objects(&git_dir, past, Duration::ZERO).unwrap();
        assert!(object_exists(repo, &dangling), "younger than the cutoff");
        assert!(!loose_object_path(&git_dir, &dangling).exists());
        assert!(kept.after.cruft_packs >= 1, "{kept:?}");
        assert!(kept.after.multi_pack_index);

        // Past the window, it is dropped; everything a ref or reflog reaches
        // is not.
        let reclaimed = reclaim_unreachable_objects(&git_dir, future, Duration::ZERO).unwrap();
        assert!(
            !object_exists(repo, &dangling),
            "the reclaim dropped what nothing reaches: {reclaimed:?}"
        );
        assert!(
            object_exists(repo, &reflogged),
            "a reflogged commit survives"
        );
        assert_eq!(git_stdout(repo, &["rev-parse", "refs/stash"]), stash);
        assert_eq!(fx.branch_tips(), tips, "no branch moved");
        assert_eq!(git_stdout(repo, &["reflog", "show", "HEAD"]), head_reflog);
        assert_eq!(git_stdout(repo, &["reflog", "show", "main"]), main_reflog);
        fx.jj(&["log", "-r", "all()", "--no-graph"]);
    }

    /// The race the set-aside exists for. A tree and blob unreferenced for
    /// longer than the window are dropped by the repack; a writer that found
    /// the tree already present before then, and so wrote only its commit and
    /// keep ref (what gix and jj do), lands after. The reclaim puts back what
    /// it set aside, reports the rescue and reclaims nothing; the next one keeps
    /// the re-referenced tree and drops the garbage nothing came back for.
    #[test]
    #[serial_test::serial(jj)]
    fn the_reclaim_restores_an_expired_tree_a_writer_references_again() {
        let Some(fx) = Fixture::new() else {
            eprintln!("skipping object reclaim race test: jj not resolvable");
            return;
        };
        let repo = fx.proj.path();
        let git_dir = fx.git_dir();
        let window = SystemTime::now() - 30 * DAY;
        let blob = aged_dangling_blob(repo, &git_dir, "raced\n", 60 * DAY);
        let mut tree_bytes = b"100644 raced.txt\0".to_vec();
        tree_bytes.extend(
            (0..blob.len())
                .step_by(2)
                .map(|at| u8::from_str_radix(&blob[at..at + 2], 16).unwrap()),
        );
        std::fs::write(repo.join("tree.bin"), tree_bytes).unwrap();
        let tree = git_stdout(repo, &["hash-object", "-t", "tree", "-w", "tree.bin"]);
        std::fs::remove_file(repo.join("tree.bin")).unwrap();
        std::fs::File::open(loose_object_path(&git_dir, &tree))
            .unwrap()
            .set_modified(SystemTime::now() - 60 * DAY)
            .unwrap();
        let garbage = aged_dangling_blob(repo, &git_dir, "garbage\n", 60 * DAY);

        let mut commit = String::new();
        let rescued = reclaim_with(&git_dir, window, Duration::ZERO, || {
            assert!(!object_exists(repo, &tree), "the repack dropped the tree");
            let parent = git_stdout(repo, &["rev-parse", "main"]);
            std::fs::write(
                repo.join("commit.txt"),
                format!(
                    "tree {tree}\nparent {parent}\nauthor w <w@w> 1 +0000\n\
                     committer w <w@w> 1 +0000\n\nraced\n"
                ),
            )
            .unwrap();
            commit = git_stdout(repo, &["hash-object", "-t", "commit", "-w", "commit.txt"]);
            std::fs::remove_file(repo.join("commit.txt")).unwrap();
            git(
                repo,
                &["update-ref", &format!("refs/jj/keep/{commit}"), &commit],
            );
        })
        .unwrap_err();
        assert!(
            rescued.starts_with(RECLAIM_SKIPPED) && rescued.contains(&tree),
            "{rescued}"
        );
        assert!(!git_dir.join(SET_ASIDE_DIR).exists());
        git(repo, &["rev-list", "--objects", &commit]);
        assert!(object_exists(repo, &blob));
        assert!(object_exists(repo, &garbage), "nothing was reclaimed");

        reclaim_unreachable_objects(&git_dir, window, Duration::ZERO).unwrap();
        assert!(!git_dir.join(SET_ASIDE_DIR).exists());
        git(repo, &["rev-list", "--objects", &commit]);
        assert!(!object_exists(repo, &garbage), "the retry reclaims");
        fx.jj(&["log", "-r", "all()", "--no-graph"]);
    }

    #[test]
    #[serial_test::serial(jj)]
    fn truncation_refuses_while_another_workspace_still_exists() {
        let Some(fx) = Fixture::new() else {
            eprintln!("skipping ref-store workspace refusal test: jj not resolvable");
            return;
        };
        let workspaces = TempDir::new().unwrap();
        let ws = workspaces.path().join("job");
        add_workspace(&fx.jj, &fx.store, &ws, "agent/job", "main", None).unwrap();
        let cutoff = cut_after_rewrites(&fx);
        let operations = operation_count(&fx.store).unwrap();

        let error = truncate(&fx.store, cutoff, far_deadline()).unwrap_err();
        assert!(error.contains("refused"), "{error}");
        assert!(error.contains("agent"), "names the live workspace: {error}");
        assert_eq!(
            operation_count(&fx.store).unwrap(),
            operations,
            "a refused truncation writes nothing"
        );

        // A registration whose directory is gone is a leftover, not a reader.
        std::fs::remove_dir_all(&ws).unwrap();
        assert!(
            truncate(&fx.store, cutoff, far_deadline())
                .unwrap()
                .reparented
                > 0
        );
    }

    fn far_deadline() -> Instant {
        Instant::now() + Duration::from_secs(600)
    }

    /// A whole truncation, prepare and finish, with no lock to report to.
    fn truncate(
        store: &Path,
        cutoff: SystemTime,
        deadline: Instant,
    ) -> Result<OperationLogTruncation, String> {
        match prepare_operation_log_truncation(store, cutoff, deadline)? {
            Some(mut prepared) => prepared.finish(deadline, &()),
            None => Ok(OperationLogTruncation::default()),
        }
    }

    /// `count` operations written in process, the way publications land,
    /// without the CLI's start-up cost.
    fn write_operations(store: &Path, count: usize, label: &str) {
        block_on(async {
            let mut repo = load_repo(store).await?;
            for n in 0..count {
                repo = repo
                    .start_transaction()
                    .commit(format!("{label} {n}"))
                    .await
                    .map_err(|error| error.to_string())?;
            }
            Ok(())
        })
        .unwrap();
    }

    /// `count` operations appended straight to the operation store, each
    /// naming the head's view: a long window without paying for a
    /// transaction per operation.
    fn append_operations(store: &Path, count: usize, label: &str) {
        block_on(async {
            let workspace = crate::load_workspace(store)?;
            let loader = workspace.repo_loader();
            let head_id = loader.op_heads_store().get_op_heads().await.unwrap()[0].clone();
            let head = loader.load_operation(&head_id).await.unwrap();
            let mut parent = head_id.clone();
            for n in 0..count {
                let mut data = head.store_operation().clone();
                data.parents = vec![parent];
                data.metadata.description = format!("{label} {n}");
                let now = jj_lib::backend::Timestamp::now();
                data.metadata.time = jj_lib::op_store::TimestampRange {
                    start: now,
                    end: now,
                };
                parent = loader.op_store().write_operation(&data).await.unwrap();
            }
            loader
                .op_heads_store()
                .update_op_heads(std::slice::from_ref(&head_id), &parent)
                .await
                .unwrap();
            Ok(())
        })
        .unwrap();
    }

    /// A cutoff after everything the fixture wrote, before what comes next.
    fn cut_now() -> SystemTime {
        std::thread::sleep(Duration::from_millis(20));
        let cutoff = SystemTime::now();
        std::thread::sleep(Duration::from_millis(20));
        cutoff
    }

    fn file_names(dir: &Path) -> HashSet<String> {
        std::fs::read_dir(dir)
            .map(|entries| {
                entries
                    .filter_map(Result::ok)
                    .map(|entry| entry.file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Records the finish's phases, and which operations had a commit index
    /// linked when the head was about to move.
    struct RecordedPhases {
        op_links: PathBuf,
        names: std::cell::RefCell<Vec<&'static str>>,
        linked_before_move: std::cell::RefCell<HashSet<String>>,
    }

    impl RecordedPhases {
        fn new(store: &Path) -> Self {
            Self {
                op_links: store.join(".jj/repo/index/op_links"),
                names: Default::default(),
                linked_before_move: Default::default(),
            }
        }
    }

    impl TruncationPhases for RecordedPhases {
        fn phase<T>(&self, name: &'static str, work: impl FnOnce() -> T) -> T {
            self.names.borrow_mut().push(name);
            if name == "move the operation head" {
                *self.linked_before_move.borrow_mut() = file_names(&self.op_links);
            }
            work()
        }
    }

    /// The acceptance test for the lock bound: whether the window holds 100
    /// operations or 1,000, the locked finish rewrites only what landed while
    /// it waited, and nothing is reindexed, because the new head's index was
    /// linked before the head moved. Each operation costs the rewrite a few
    /// milliseconds whatever the store, so the window sizes are the test's
    /// cost.
    #[test]
    #[serial_test::serial(jj)]
    fn the_locked_finish_does_not_grow_with_the_window() {
        for window in [100, 1_000] {
            let Some(fx) = Fixture::new() else {
                eprintln!("skipping locked finish test: jj not resolvable");
                return;
            };
            let cutoff = cut_now();
            append_operations(&fx.store, window, "inside the window");
            let mut prepared = prepare_operation_log_truncation(&fx.store, cutoff, far_deadline())
                .unwrap()
                .expect("a window to rewrite");
            write_operations(&fx.store, 25, "published while the finish waited");
            let segments = file_names(&fx.store.join(".jj/repo/index/segments"));
            let phases = RecordedPhases::new(&fx.store);

            let truncation = prepared.finish(far_deadline(), &phases).unwrap();

            assert_eq!(truncation.caught_up_locked, 25, "window {window}");
            assert_eq!(truncation.reparented, window as u64 + 25);
            assert_eq!(*phases.names.borrow(), TRUNCATION_FINISH_PHASES);
            let heads = op_heads(&fx.store);
            assert_eq!(heads.len(), 1);
            assert!(
                phases.linked_before_move.borrow().contains(&heads[0]),
                "the new head's index was linked before the head moved"
            );
            assert!(
                truncation.locked < Duration::from_secs(5),
                "window {window}: {truncation:?}"
            );
            block_on(load_repo(&fx.store)).unwrap();
            assert_eq!(
                file_names(&fx.store.join(".jj/repo/index/segments")),
                segments,
                "loading the truncated store indexed nothing"
            );
            assert_eq!(operation_log(&fx.store).len(), window + 25);
            fx.jj(&["log", "-r", "all()", "--no-graph"]);
        }
    }

    fn all_commits(fx: &Fixture) -> HashSet<String> {
        fx.jj(&[
            "log",
            "-r",
            "all()",
            "--no-graph",
            "-T",
            "commit_id ++ \"\\n\"",
        ])
        .lines()
        .map(str::to_string)
        .collect()
    }

    /// The carried index is the one the new head needs, not merely a file:
    /// with commits created inside the window and more created by operations
    /// the locked catch-up rewrites (publications landing during the prepare,
    /// which production sees every day), the truncated store resolves exactly
    /// the commits it did before, each caught-up commit by id through the
    /// index at the new head, and loading it writes no segment.
    #[test]
    #[serial_test::serial(jj)]
    fn the_carried_index_resolves_every_commit_the_caught_up_operations_created() {
        let Some(fx) = Fixture::new() else {
            eprintln!("skipping carried index test: jj not resolvable");
            return;
        };
        let cutoff = cut_now();
        for n in 0..3 {
            fx.jj(&["new", "main", "--no-edit", "-m", &format!("window {n}")]);
        }
        let mut prepared = prepare_operation_log_truncation(&fx.store, cutoff, far_deadline())
            .unwrap()
            .expect("a window to rewrite");
        let prepared_commits = all_commits(&fx);
        for n in 0..3 {
            fx.jj(&["new", "main", "--no-edit", "-m", &format!("caught up {n}")]);
        }
        let before = all_commits(&fx);
        let caught_up: Vec<&String> = before.difference(&prepared_commits).collect();
        assert_eq!(caught_up.len(), 3, "precondition: {caught_up:?}");
        let segments = file_names(&fx.store.join(".jj/repo/index/segments"));

        let truncation = prepared.finish(far_deadline(), &()).unwrap();

        assert_eq!(truncation.caught_up_locked, 3);
        let repo = block_on(load_repo(&fx.store)).unwrap();
        for id in &caught_up {
            let id = jj_lib::backend::CommitId::try_from_hex(id.as_str()).unwrap();
            assert!(
                repo.index().has_id(&id).unwrap(),
                "{} resolves through the index at the new head",
                id.hex()
            );
        }
        assert_eq!(
            all_commits(&fx),
            before,
            "the same commits, no more, no fewer"
        );
        assert_eq!(
            fx.jj(&["log", "-r", caught_up[0], "--no-graph", "-T", "commit_id"]),
            *caught_up[0]
        );
        assert_eq!(
            file_names(&fx.store.join(".jj/repo/index/segments")),
            segments,
            "nothing was reindexed"
        );
    }

    /// More than the lock takes refuses with nothing changed, and the same
    /// prepared truncation catches up off the lock and then finishes.
    #[test]
    #[serial_test::serial(jj)]
    fn a_finish_past_the_locked_catch_up_limit_changes_nothing() {
        let Some(fx) = Fixture::new() else {
            eprintln!("skipping catch-up limit test: jj not resolvable");
            return;
        };
        let cutoff = cut_now();
        write_operations(&fx.store, 10, "inside the window");
        let mut prepared = prepare_operation_log_truncation(&fx.store, cutoff, far_deadline())
            .unwrap()
            .expect("a window to rewrite");
        write_operations(&fx.store, LOCKED_CATCH_UP_LIMIT + 1, "a burst");
        let heads = op_heads(&fx.store);
        let working_copy = working_copy_operation(&fx.store);
        let log = operation_log(&fx.store);

        let error = prepared.finish(far_deadline(), &()).unwrap_err();

        assert!(error.starts_with(TRUNCATION_BUSY), "{error}");
        assert!(error.contains("nothing was changed"), "{error}");
        assert_eq!(op_heads(&fx.store), heads);
        assert_eq!(working_copy_operation(&fx.store), working_copy);
        assert_eq!(operation_log(&fx.store), log);

        prepared.catch_up().unwrap();
        let truncation = prepared.finish(far_deadline(), &()).unwrap();
        assert_eq!(truncation.caught_up, LOCKED_CATCH_UP_LIMIT as u64 + 1);
        assert_eq!(truncation.catch_up_rounds, 1);
        assert_eq!(truncation.caught_up_locked, 0);
        assert_eq!(
            operation_log(&fx.store).len(),
            10 + LOCKED_CATCH_UP_LIMIT + 1
        );
    }

    /// An operation written after the prepare whose parent the truncation
    /// drops would lose that parent's history; it is refused with nothing
    /// changed.
    #[test]
    #[serial_test::serial(jj)]
    fn a_fork_from_before_the_cut_refuses_the_finish() {
        let Some(fx) = Fixture::new() else {
            eprintln!("skipping forked operation test: jj not resolvable");
            return;
        };
        let before_cut = op_heads(&fx.store).remove(0);
        let cutoff = cut_now();
        write_operations(&fx.store, 5, "inside the window");
        let mut prepared = prepare_operation_log_truncation(&fx.store, cutoff, far_deadline())
            .unwrap()
            .expect("a window to rewrite");
        // A merge of the head with a writer that started from before the cut.
        block_on(async {
            let workspace = crate::load_workspace(&fx.store)?;
            let loader = workspace.repo_loader();
            let head_id = loader.op_heads_store().get_op_heads().await.unwrap()[0].clone();
            let head = loader.load_operation(&head_id).await.unwrap();
            let mut merge = head.store_operation().clone();
            merge.parents = vec![
                head_id.clone(),
                jj_lib::op_store::OperationId::try_from_hex(&before_cut).unwrap(),
            ];
            let merge = loader.op_store().write_operation(&merge).await.unwrap();
            loader
                .op_heads_store()
                .update_op_heads(std::slice::from_ref(&head_id), &merge)
                .await
                .unwrap();
            Ok(())
        })
        .unwrap();
        let heads = op_heads(&fx.store);
        let working_copy = working_copy_operation(&fx.store);

        let error = prepared.finish(far_deadline(), &()).unwrap_err();

        assert!(error.contains("refused"), "{error}");
        assert!(
            error.contains(&before_cut),
            "names the dropped parent: {error}"
        );
        assert!(error.contains("nothing was changed"), "{error}");
        assert_eq!(op_heads(&fx.store), heads);
        assert_eq!(working_copy_operation(&fx.store), working_copy);
    }

    /// One operation as the log holds it, minus its id, which a truncation
    /// rewrites.
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct LoggedOperation {
        description: String,
        end_ms: i64,
        view: String,
    }

    /// The operation log from its head back to the root, the root excluded.
    fn operation_log(store: &Path) -> Vec<LoggedOperation> {
        block_on(async {
            let repo = load_repo(store).await?;
            let root = repo.op_store().root_operation_id().clone();
            let ops: Vec<Operation> =
                op_walk::walk_ancestors(std::slice::from_ref(repo.operation()))
                    .try_collect()
                    .await
                    .map_err(|error| error.to_string())?;
            Ok(ops
                .into_iter()
                .filter(|op| *op.id() != root)
                .map(|op| LoggedOperation {
                    description: op.metadata().description.clone(),
                    end_ms: op.metadata().time.end.timestamp.0,
                    view: op.view_id().hex(),
                })
                .collect())
        })
        .unwrap()
    }

    fn op_heads(store: &Path) -> Vec<String> {
        let mut heads: Vec<String> = std::fs::read_dir(store.join(".jj/repo/op_heads/heads"))
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        heads.sort();
        heads
    }

    fn working_copy_operation(store: &Path) -> String {
        crate::load_workspace(store)
            .unwrap()
            .working_copy()
            .operation_id()
            .hex()
    }

    fn view_exists(store: &Path, view: &str) -> bool {
        store.join(".jj/repo/op_store/views").join(view).exists()
    }

    /// Exactly the operations that ended at or after the cut survive, each
    /// rewritten with its description, time and view intact; and a store
    /// whose head is itself older than the cut is left as it was.
    #[test]
    #[serial_test::serial(jj)]
    fn truncation_never_abandons_an_operation_inside_the_window() {
        let Some(fx) = Fixture::new() else {
            eprintln!("skipping truncation window test: jj not resolvable");
            return;
        };
        let cutoff = cut_after_rewrites(&fx);
        fx.jj(&["bookmark", "create", "also-after-cut", "-r", "main"]);
        let before = operation_log(&fx.store);
        let cutoff_ms = millis_since_epoch(cutoff);
        let inside: Vec<LoggedOperation> = before
            .iter()
            .filter(|op| op.end_ms >= cutoff_ms)
            .cloned()
            .collect();
        assert!(inside.len() >= 2, "precondition: {before:#?}");
        assert!(
            inside.len() < before.len(),
            "precondition: operations before the cut: {before:#?}"
        );

        let truncation = truncate(&fx.store, cutoff, far_deadline()).unwrap();

        assert_eq!(truncation.reparented, inside.len() as u64);
        assert_eq!(
            operation_log(&fx.store),
            inside,
            "every operation inside the window, and nothing older"
        );
        fx.jj(&["log", "-r", "all()", "--no-graph"]);

        // The whole log is now older than a cut taken after its head.
        std::thread::sleep(Duration::from_millis(50));
        let after_head = SystemTime::now();
        let heads = op_heads(&fx.store);
        let idle = truncate(&fx.store, after_head, far_deadline()).unwrap();
        assert_eq!(idle.reparented, 0);
        assert_eq!(op_heads(&fx.store), heads, "an idle store is not rewritten");
        assert_eq!(operation_log(&fx.store), inside);
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_truncation_past_its_deadline_changes_nothing() {
        let Some(fx) = Fixture::new() else {
            eprintln!("skipping truncation deadline test: jj not resolvable");
            return;
        };
        let cutoff = cut_after_rewrites(&fx);
        let heads = op_heads(&fx.store);
        let working_copy = working_copy_operation(&fx.store);
        let log = operation_log(&fx.store);
        assert_ne!(
            working_copy, heads[0],
            "precondition: the store's working copy is stale, so a truncation would move it"
        );

        let error = truncate(&fx.store, cutoff, Instant::now()).unwrap_err();

        assert!(error.starts_with(TRUNCATION_DEADLINE), "{error}");
        assert!(error.contains("nothing was changed"), "{error}");
        assert_eq!(op_heads(&fx.store), heads);
        assert_eq!(working_copy_operation(&fx.store), working_copy);
        assert_eq!(operation_log(&fx.store), log);

        // A finish that reaches its own deadline under the lock refuses before
        // anything moves too.
        let mut prepared = prepare_operation_log_truncation(&fx.store, cutoff, far_deadline())
            .unwrap()
            .expect("a window to rewrite");
        let error = prepared.finish(Instant::now(), &()).unwrap_err();
        assert!(error.starts_with(TRUNCATION_DEADLINE), "{error}");
        assert!(error.contains("nothing was changed"), "{error}");
        assert_eq!(op_heads(&fx.store), heads);
        assert_eq!(working_copy_operation(&fx.store), working_copy);
        assert_eq!(operation_log(&fx.store), log);
    }

    /// A split operation log would be merged, and the merge published, by
    /// loading the store at its head. The truncation refuses it before loading
    /// anything, deadline or not, and leaves every head where it was.
    #[test]
    #[serial_test::serial(jj)]
    fn a_truncation_refuses_a_split_operation_log_without_merging_it() {
        let Some(fx) = Fixture::new() else {
            eprintln!("skipping split operation log test: jj not resolvable");
            return;
        };
        let cutoff = cut_after_rewrites(&fx);
        let earlier = fx.jj(&["op", "log", "--no-graph", "-T", "id ++ \"\\n\""]);
        let earlier = earlier
            .lines()
            .nth(2)
            .expect("an operation before the head");
        std::fs::write(fx.store.join(".jj/repo/op_heads/heads").join(earlier), "").unwrap();
        let heads = op_heads(&fx.store);
        assert_eq!(heads.len(), 2, "precondition: a split log");
        let working_copy = working_copy_operation(&fx.store);

        for deadline in [Instant::now(), far_deadline()] {
            let error = truncate(&fx.store, cutoff, deadline).unwrap_err();
            assert!(error.contains("refused"), "{error}");
            assert!(error.contains("2 operation heads"), "{error}");
            assert!(error.contains("nothing was changed"), "{error}");
            assert_eq!(op_heads(&fx.store), heads, "the split was not merged");
            assert_eq!(working_copy_operation(&fx.store), working_copy);
        }
    }

    /// What frees the bytes: the truncation only rewrites, and the collection
    /// after it deletes the views only abandoned operations named.
    #[test]
    #[serial_test::serial(jj)]
    fn the_op_store_collection_deletes_abandoned_views_past_its_grace() {
        let Some(fx) = Fixture::new() else {
            eprintln!("skipping op-store collection test: jj not resolvable");
            return;
        };
        let cutoff = cut_after_rewrites(&fx);
        let before = operation_log(&fx.store);
        truncate(&fx.store, cutoff, far_deadline()).unwrap();
        let retained: HashSet<String> = operation_log(&fx.store)
            .into_iter()
            .map(|op| op.view)
            .collect();
        let abandoned: HashSet<String> = before
            .into_iter()
            .map(|op| op.view)
            .filter(|view| !retained.contains(view))
            .collect();
        assert!(!abandoned.is_empty(), "precondition");
        assert!(abandoned.iter().all(|view| view_exists(&fx.store, view)));

        let future = SystemTime::now() + Duration::from_secs(60);
        let past = SystemTime::now() - DAY;
        let gc = collect_store_garbage(&fx.store, future, past, future).unwrap();

        for view in &abandoned {
            assert!(
                !view_exists(&fx.store, view),
                "abandoned view {view} survived"
            );
        }
        for view in &retained {
            assert!(view_exists(&fx.store, view), "retained view {view} is gone");
        }
        let on_disk = std::fs::read_dir(fx.store.join(".jj/repo/op_store/views"))
            .unwrap()
            .count() as u64;
        assert_eq!(gc.views_after, on_disk);
        assert!(
            gc.views_before >= gc.views_after + abandoned.len() as u64,
            "{gc:?}"
        );
        assert!(gc.op_store_bytes_before > gc.op_store_bytes_after, "{gc:?}");
        assert!(gc.operations_before > gc.operations_after, "{gc:?}");
        fx.jj(&["log", "-r", "all()", "--no-graph"]);
    }

    /// Every operation and view file in the store, dated `age` ago: the
    /// fixture's whole history becomes old enough for the real graces to
    /// collect, while what is written afterwards is as young as it would be.
    fn age_op_store(store: &Path, age: Duration) {
        let when = SystemTime::now() - age;
        for dir in ["operations", "views"] {
            for entry in std::fs::read_dir(store.join(".jj/repo/op_store").join(dir)).unwrap() {
                std::fs::File::options()
                    .write(true)
                    .open(entry.unwrap().path())
                    .unwrap()
                    .set_modified(when)
                    .unwrap();
            }
        }
    }

    /// What a detached landing leaves while it validates: a hidden commit on
    /// `main` and an unpublished operation indexing it, which no head names.
    struct UnpublishedLanding {
        operation: String,
        view: String,
        commit: String,
    }

    fn unpublished_landing(store: &Path, label: &str) -> UnpublishedLanding {
        block_on(async {
            let repo = load_repo(store).await?;
            let main = repo
                .view()
                .get_local_bookmark(jj_lib::ref_name::RefName::new("main"))
                .as_normal()
                .cloned()
                .ok_or("main is not a normal bookmark")?;
            let main = repo
                .store()
                .get_commit(&main)
                .map_err(|error| error.to_string())?;
            let mut tx = repo.start_transaction();
            let commit = tx
                .repo_mut()
                .new_commit(vec![main.id().clone()], main.tree())
                .set_description(label)
                .detach()
                .write_hidden()
                .await
                .map_err(|error| error.to_string())?;
            tx.repo_mut()
                .add_head(&commit)
                .await
                .map_err(|error| error.to_string())?;
            let unpublished = tx.write(label).await.map_err(|error| error.to_string())?;
            let landing = UnpublishedLanding {
                operation: unpublished.operation().id().hex(),
                view: unpublished.operation().view_id().hex(),
                commit: commit.id().hex(),
            };
            unpublished.leave_unpublished();
            Ok(landing)
        })
        .unwrap()
    }

    fn operation_exists(store: &Path, operation: &str) -> bool {
        store
            .join(".jj/repo/op_store/operations")
            .join(operation)
            .exists()
    }

    /// One writer's round, timed: the lease a landing or advance takes, a
    /// detached landing under it, a base-advance capture, and an ordinary
    /// commit published through the CLI.
    #[derive(Default)]
    struct WriterLog {
        rounds: usize,
        longest_lease: Duration,
        longest_capture: Duration,
        longest_commit: Duration,
        landings: Vec<UnpublishedLanding>,
        captured: Vec<String>,
        commits: Vec<String>,
    }

    /// The acceptance test for maintenance never holding a writer off. A
    /// detached landing whose lease predates the collection, and whose
    /// unpublished operation is older than the grace, holds the collection
    /// off until it ends. Meanwhile, and while the collection and the reclaim
    /// run, detached landings, base-advance captures and ordinary commits all
    /// go through without a refusal or a wait, and nothing any of them read
    /// or wrote is deleted, while the collection still deletes the abandoned
    /// window it exists to delete.
    #[test]
    #[serial_test::serial(jj)]
    fn maintenance_never_holds_a_writer_off_or_deletes_what_one_holds() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex};

        let Some(fx) = Fixture::new() else {
            eprintln!("skipping concurrent maintenance test: jj not resolvable");
            return;
        };
        let cutoff = cut_after_rewrites(&fx);
        truncate(&fx.store, cutoff, far_deadline()).unwrap();
        let views_on_disk = file_names(&fx.store.join(".jj/repo/op_store/views")).len();

        // In flight since before maintenance began, and old.
        let older_lease = StoreObjectLease::for_store(&fx.store).unwrap();
        let older = unpublished_landing(&fx.store, "older landing");
        age_op_store(&fx.store, 2 * DAY);

        let stop = Arc::new(AtomicBool::new(false));
        let rounds = Arc::new(AtomicUsize::new(0));
        let log = Arc::new(Mutex::new(WriterLog::default()));
        let writer = std::thread::spawn({
            let (store, jj) = (fx.store.clone(), fx.jj.clone());
            let (stop, rounds, log) = (stop.clone(), rounds.clone(), log.clone());
            move || {
                while !stop.load(Ordering::SeqCst) {
                    let n = rounds.load(Ordering::SeqCst);
                    let started = Instant::now();
                    let lease = StoreObjectLease::for_store(&store).unwrap();
                    let lease_wait = started.elapsed();
                    let landing = unpublished_landing(&store, &format!("landing {n}"));
                    let started = Instant::now();
                    let snapshot = capture_branch_advance(&store, "agent/rewritten", "main")
                        .expect("a base-advance capture is never refused");
                    let capture_wait = started.elapsed();
                    let started = Instant::now();
                    jj.run(
                        &store,
                        &[
                            "new",
                            "main",
                            "--no-edit",
                            "-m",
                            &format!("writer commit {n}"),
                            "--ignore-working-copy",
                        ],
                        "concurrent writer",
                    )
                    .expect("an ordinary commit is never refused");
                    let commit_wait = started.elapsed();
                    let commit = jj
                        .run(
                            &store,
                            &[
                                "log",
                                "-r",
                                "latest(children(main))",
                                "--no-graph",
                                "-T",
                                "commit_id",
                                "--ignore-working-copy",
                            ],
                            "concurrent writer",
                        )
                        .unwrap();
                    let mut log = log.lock().unwrap();
                    log.longest_lease = log.longest_lease.max(lease_wait);
                    log.longest_capture = log.longest_capture.max(capture_wait);
                    log.longest_commit = log.longest_commit.max(commit_wait);
                    log.captured.push(snapshot.operation());
                    log.landings.push(landing);
                    log.commits.push(commit.trim().to_string());
                    log.rounds += 1;
                    drop(log);
                    drop(snapshot);
                    drop(lease);
                    rounds.fetch_add(1, Ordering::SeqCst);
                }
            }
        });
        let await_rounds = |target: usize| {
            let deadline = Instant::now() + Duration::from_secs(120);
            while rounds.load(Ordering::SeqCst) < target {
                assert!(Instant::now() < deadline, "the writer stalled");
                std::thread::sleep(Duration::from_millis(20));
            }
        };
        await_rounds(2);

        let collector = std::thread::spawn({
            let (store, git_dir) = (fx.store.clone(), fx.git_dir());
            move || {
                let now = SystemTime::now();
                let gc = collect_store_garbage(
                    &store,
                    now - Duration::from_secs(60 * 60),
                    now - 30 * DAY,
                    now - Duration::from_secs(60 * 60),
                )?;
                let reclaim =
                    reclaim_unreachable_objects(&git_dir, now - 30 * DAY, Duration::ZERO)?;
                Ok::<_, String>((gc, reclaim))
            }
        });
        let at_start = rounds.load(Ordering::SeqCst);
        await_rounds(at_start + 3);
        assert!(
            !collector.is_finished(),
            "the landing older than the collection holds it off"
        );
        assert!(operation_exists(&fx.store, &older.operation));
        assert!(view_exists(&fx.store, &older.view));
        fx.jj(&["log", "--at-op", &older.operation, "-r", &older.commit]);
        drop(older_lease);

        let (gc, reclaim) = collector.join().unwrap().unwrap();
        let at_end = rounds.load(Ordering::SeqCst);
        await_rounds(at_end + 2);
        stop.store(true, Ordering::SeqCst);
        writer.join().unwrap();

        assert!(
            gc.views_after < gc.views_before && gc.views_before as usize >= views_on_disk,
            "the collection still deletes the abandoned window: {gc:?}"
        );
        assert!(
            reclaim.after.packs >= 1,
            "the reclaim ran: {:?}",
            reclaim.after
        );
        let log = log.lock().unwrap();
        eprintln!(
            "{} writer rounds; longest lease {:?}, capture {:?}, commit {:?}",
            log.rounds, log.longest_lease, log.longest_capture, log.longest_commit
        );
        assert!(
            log.longest_lease < Duration::from_secs(1),
            "a lease waited {:?}",
            log.longest_lease
        );
        for landing in &log.landings {
            assert!(
                operation_exists(&fx.store, &landing.operation),
                "a landing's unpublished operation {} was collected",
                landing.operation
            );
            assert!(view_exists(&fx.store, &landing.view));
            fx.jj(&["log", "--at-op", &landing.operation, "-r", &landing.commit]);
            assert!(object_exists(fx.proj.path(), &landing.commit));
        }
        for operation in &log.captured {
            assert!(
                operation_exists(&fx.store, operation),
                "a capture's operation {operation} was collected"
            );
        }
        for commit in &log.commits {
            assert!(
                object_exists(fx.proj.path(), commit),
                "commit {commit} is gone"
            );
        }
        fx.jj(&["log", "-r", "all()", "--no-graph"]);
    }
}
