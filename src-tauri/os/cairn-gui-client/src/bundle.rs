use std::collections::HashSet;
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use bytes::Bytes;
use cairn_common::remote_gui::{
    is_digest, verify_manifest_digest, Asset, Manifest, ENTRY, GUI_PROTOCOL, MAX_ASSETS,
    MAX_ASSET_BYTES, MIN_BRIDGE,
};
use futures::stream::{FuturesUnordered, StreamExt};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::error::Error;
use crate::fsutil;

const MANIFEST_FILE: &str = "manifest.json";
const ASSETS_DIR: &str = "assets";
const CURRENT: &str = "current";
const PREVIOUS: &str = "previous";
const STAGING_PREFIX: &str = ".staging-";
const MAX_MANIFEST_BYTES: u64 = 1024 * 1024;
// WHY: a bundle has about 2,000 assets, and each request costs its own challenge and signature.
pub(crate) const PARALLEL_ASSETS: usize = 16;

pub fn etag_for(bundle: &str) -> String {
    format!("\"{bundle}\"")
}

pub enum ManifestReply {
    NotModified,
    Fresh(Manifest),
}

#[async_trait]
pub trait AssetBody: Send {
    async fn chunk(&mut self) -> Result<Option<Bytes>, Error>;
}

#[async_trait]
pub trait BundleSource: Send + Sync {
    async fn manifest(&self, if_none_match: Option<&str>) -> Result<ManifestReply, Error>;
    async fn asset(&self, sha256: &str) -> Result<Box<dyn AssetBody>, Error>;
}

#[derive(Clone, Debug)]
pub struct ActiveBundle {
    pub manifest: Manifest,
    dir: PathBuf,
}

impl ActiveBundle {
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn asset_path(&self, sha256: &str) -> PathBuf {
        self.dir.join(ASSETS_DIR).join(sha256)
    }

    pub fn resolve(&self, path: &str) -> Option<(&Asset, PathBuf)> {
        let asset = self
            .manifest
            .assets
            .iter()
            .find(|asset| asset.path == path)?;
        Some((asset, self.asset_path(&asset.sha256)))
    }
}

#[derive(Debug)]
pub enum SyncOutcome {
    Unchanged(ActiveBundle),
    Updated {
        bundle: ActiveBundle,
        fetched: usize,
        reused: usize,
    },
}

impl SyncOutcome {
    pub fn bundle(&self) -> &ActiveBundle {
        match self {
            Self::Unchanged(bundle) | Self::Updated { bundle, .. } => bundle,
        }
    }
}

pub struct BundleCache {
    root: PathBuf,
}

impl BundleCache {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn current(&self) -> Result<Option<ActiveBundle>, Error> {
        self.linked(CURRENT)
    }

    fn linked(&self, name: &str) -> Result<Option<ActiveBundle>, Error> {
        let Some(bundle) = self.link_target(name)? else {
            return Ok(None);
        };
        let dir = self.root.join(&bundle);
        let manifest = read_manifest(&dir)?;
        if manifest.bundle != bundle {
            return Err(Error::Bundle(format!("{name} names the wrong bundle")));
        }
        check_manifest(&manifest)?;
        for asset in &manifest.assets {
            let length = fs::metadata(dir.join(ASSETS_DIR).join(&asset.sha256))
                .map_err(|_| Error::Bundle(format!("{} is missing", asset.path)))?
                .len();
            if length != asset.length {
                return Err(Error::Bundle(format!(
                    "{} has the wrong length",
                    asset.path
                )));
            }
        }
        Ok(Some(ActiveBundle { manifest, dir }))
    }

    fn link_target(&self, name: &str) -> Result<Option<String>, Error> {
        match fs::read_link(self.root.join(name)) {
            Ok(target) => {
                let target = target.to_string_lossy().into_owned();
                if is_digest(&target) {
                    Ok(Some(target))
                } else {
                    Err(Error::Bundle(format!("{name} does not name a bundle")))
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn adopt(&self, bundle: &str) -> Result<ActiveBundle, Error> {
        if !is_digest(bundle) {
            return Err(Error::Bundle("bundle name is not a SHA-256 digest".into()));
        }
        let dir = self.root.join(bundle);
        let expected = bundle.to_owned();
        let manifest = blocking(move || verify_dir(&dir, Some(&expected))).await?;
        self.activate(&manifest.bundle)?;
        Ok(ActiveBundle {
            dir: self.root.join(&manifest.bundle),
            manifest,
        })
    }

    pub async fn sync(&self, source: &dyn BundleSource) -> Result<SyncOutcome, Error> {
        fsutil::private_dir(&self.root)?;
        self.sweep_staging();
        let current = self.current().ok().flatten();
        let tag = current
            .as_ref()
            .map(|bundle| etag_for(&bundle.manifest.bundle));
        match source.manifest(tag.as_deref()).await? {
            ManifestReply::NotModified => current.map(SyncOutcome::Unchanged).ok_or_else(|| {
                Error::Protocol(
                    "the runner reported no change to a bundle this device lacks".into(),
                )
            }),
            ManifestReply::Fresh(manifest) => {
                if let Some(current) = current.filter(|c| c.manifest.bundle == manifest.bundle) {
                    return Ok(SyncOutcome::Unchanged(current));
                }
                self.install(source, manifest).await
            }
        }
    }

    async fn install(
        &self,
        source: &dyn BundleSource,
        manifest: Manifest,
    ) -> Result<SyncOutcome, Error> {
        check_manifest(&manifest)?;
        let final_dir = self.root.join(&manifest.bundle);
        if final_dir.exists() {
            let (dir, expected) = (final_dir.clone(), manifest.bundle.clone());
            if blocking(move || verify_dir(&dir, Some(&expected)))
                .await
                .is_ok()
            {
                self.activate(&manifest.bundle)?;
                return Ok(SyncOutcome::Updated {
                    bundle: ActiveBundle {
                        manifest,
                        dir: final_dir,
                    },
                    fetched: 0,
                    reused: 0,
                });
            }
        }
        let staging = self
            .root
            .join(format!("{STAGING_PREFIX}{}", uuid::Uuid::new_v4().simple()));
        let filled = self.fill(source, &manifest, &staging).await;
        let (fetched, reused) = match filled {
            Ok(counts) => counts,
            Err(error) => {
                let _ = fs::remove_dir_all(&staging);
                return Err(error);
            }
        };
        let published = (|| -> Result<(), Error> {
            if final_dir.exists() {
                fs::remove_dir_all(&final_dir)?;
            }
            fs::rename(&staging, &final_dir)?;
            fsutil::sync_dir(&self.root)?;
            self.activate(&manifest.bundle)
        })();
        if let Err(error) = published {
            let _ = fs::remove_dir_all(&staging);
            return Err(error);
        }
        Ok(SyncOutcome::Updated {
            bundle: ActiveBundle {
                manifest,
                dir: final_dir,
            },
            fetched,
            reused,
        })
    }

    async fn fill(
        &self,
        source: &dyn BundleSource,
        manifest: &Manifest,
        staging: &Path,
    ) -> Result<(usize, usize), Error> {
        let assets = staging.join(ASSETS_DIR);
        fsutil::private_dir(&assets)?;
        let donors: Vec<PathBuf> = [CURRENT, PREVIOUS]
            .iter()
            .filter_map(|name| self.link_target(name).ok().flatten())
            .map(|bundle| self.root.join(bundle).join(ASSETS_DIR))
            .collect();
        let (mut fetched, mut reused) = (0, 0);
        let mut seen = HashSet::new();
        let mut distinct: Vec<Asset> = manifest.assets.clone();
        distinct.retain(|asset| seen.insert(asset.sha256.clone()));
        let mut waiting = distinct.into_iter();
        let mut running = FuturesUnordered::new();
        // WHY: the caller deletes the staging directory on failure, so the assets already being
        // written are waited for; dropping them would leave their file writes running.
        let mut failure = None;
        loop {
            while failure.is_none() && running.len() < PARALLEL_ASSETS {
                let Some(asset) = waiting.next() else {
                    break;
                };
                let target = assets.join(&asset.sha256);
                running.push(place(source, asset, donors.clone(), target));
            }
            match running.next().await {
                None => break,
                Some(Ok(true)) => fetched += 1,
                Some(Ok(false)) => reused += 1,
                Some(Err(error)) => {
                    failure.get_or_insert(error);
                }
            }
        }
        drop(running);
        if let Some(error) = failure {
            return Err(error);
        }
        let bytes =
            serde_json::to_vec(manifest).map_err(|error| Error::Bundle(error.to_string()))?;
        let staging = staging.to_owned();
        blocking(move || {
            let mut file = fsutil::create_private_file(&staging.join(MANIFEST_FILE))?;
            io::Write::write_all(&mut file, &bytes)?;
            file.sync_all()?;
            fsutil::sync_dir(&staging.join(ASSETS_DIR))?;
            fsutil::sync_dir(&staging)?;
            Ok(())
        })
        .await?;
        Ok((fetched, reused))
    }

    fn activate(&self, bundle: &str) -> Result<(), Error> {
        let old = self.link_target(CURRENT).ok().flatten();
        if let Some(old) = old.as_deref().filter(|old| *old != bundle) {
            self.point(PREVIOUS, old)?;
        }
        self.point(CURRENT, bundle)?;
        let keep: HashSet<String> = [Some(bundle.to_owned()), old]
            .into_iter()
            .flatten()
            .collect();
        self.prune(&keep);
        Ok(())
    }

    fn point(&self, name: &str, bundle: &str) -> Result<(), Error> {
        let temporary = self
            .root
            .join(format!(".link-{}", uuid::Uuid::new_v4().simple()));
        link(bundle, &temporary)?;
        if let Err(error) = fs::rename(&temporary, self.root.join(name)) {
            let _ = fs::remove_file(&temporary);
            return Err(error.into());
        }
        fsutil::sync_dir(&self.root)?;
        Ok(())
    }

    fn prune(&self, keep: &HashSet<String>) {
        let Ok(entries) = fs::read_dir(&self.root) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if is_digest(&name) && !keep.contains(&name) {
                let _ = fs::remove_dir_all(entry.path());
            }
        }
    }

    fn sweep_staging(&self) {
        let Ok(entries) = fs::read_dir(&self.root) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with(STAGING_PREFIX) {
                let _ = fs::remove_dir_all(entry.path());
            } else if name.starts_with(".link-") {
                let _ = fs::remove_file(entry.path());
            }
        }
    }
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, Error> + Send + 'static,
) -> Result<T, Error> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| Error::Bundle(format!("cache task failed: {error}")))?
}

#[cfg(unix)]
fn link(target: &str, link: &Path) -> io::Result<()> {
    std::os::unix::fs::symlink(target, link)
}

#[cfg(not(unix))]
fn link(_target: &str, _link: &Path) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "the GUI bundle cache needs symlinks, which this platform does not provide",
    ))
}

fn read_manifest(dir: &Path) -> Result<Manifest, Error> {
    let file = fs::File::open(dir.join(MANIFEST_FILE))
        .map_err(|error| Error::Bundle(format!("manifest.json: {error}")))?;
    let mut bytes = Vec::new();
    file.take(MAX_MANIFEST_BYTES + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_MANIFEST_BYTES {
        return Err(Error::Bundle("manifest.json is too large".into()));
    }
    serde_json::from_slice(&bytes).map_err(|error| Error::Bundle(format!("manifest.json: {error}")))
}

fn check_manifest(manifest: &Manifest) -> Result<(), Error> {
    if manifest.protocol.gui != GUI_PROTOCOL || manifest.protocol.min_bridge > MIN_BRIDGE {
        return Err(Error::IncompatibleBundle(format!(
            "bundle speaks gui {} and needs bridge {}; this client speaks gui {GUI_PROTOCOL} and bridge {MIN_BRIDGE}",
            manifest.protocol.gui, manifest.protocol.min_bridge
        )));
    }
    if !is_digest(&manifest.bundle) || !verify_manifest_digest(manifest) {
        return Err(Error::Bundle(
            "the manifest does not match its bundle digest".into(),
        ));
    }
    if manifest.assets.is_empty() || manifest.assets.len() > MAX_ASSETS {
        return Err(Error::Bundle("the manifest lists no usable assets".into()));
    }
    if manifest.entry != ENTRY
        || !manifest
            .assets
            .iter()
            .any(|asset| asset.path == manifest.entry)
    {
        return Err(Error::Bundle("the manifest has no entry asset".into()));
    }
    let mut lengths = std::collections::HashMap::new();
    for asset in &manifest.assets {
        let path_ok = !asset.path.is_empty()
            && !asset.path.starts_with('/')
            && !asset.path.contains(['\\', '\0'])
            && !asset
                .path
                .split('/')
                .any(|part| part.is_empty() || part == ".." || part == ".");
        if !path_ok || !is_digest(&asset.sha256) || asset.length > MAX_ASSET_BYTES {
            return Err(Error::Bundle(format!(
                "asset {:?} is not acceptable",
                asset.path
            )));
        }
        if lengths
            .insert(&asset.sha256, asset.length)
            .is_some_and(|seen| seen != asset.length)
        {
            return Err(Error::Bundle(
                "one digest is listed with two lengths".into(),
            ));
        }
    }
    Ok(())
}

pub fn verify_dir(dir: &Path, expected: Option<&str>) -> Result<Manifest, Error> {
    let manifest = read_manifest(dir)?;
    check_manifest(&manifest)?;
    if expected.is_some_and(|bundle| bundle != manifest.bundle) {
        return Err(Error::Bundle(
            "the staged bundle is not the one the runner named".into(),
        ));
    }
    let mut seen = HashSet::new();
    for asset in &manifest.assets {
        if seen.insert(&asset.sha256) {
            verify_file(&dir.join(ASSETS_DIR).join(&asset.sha256), asset)?;
        }
    }
    Ok(manifest)
}

fn verify_file(path: &Path, asset: &Asset) -> Result<(), Error> {
    let mut file =
        fs::File::open(path).map_err(|error| Error::Bundle(format!("{}: {error}", asset.path)))?;
    if file.metadata()?.len() != asset.length {
        return Err(Error::Bundle(format!(
            "{} has the wrong length",
            asset.path
        )));
    }
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    if hex::encode(hasher.finalize()) != asset.sha256 {
        return Err(Error::Bundle(format!(
            "{} does not match its digest",
            asset.path
        )));
    }
    Ok(())
}

fn reuse(donors: &[PathBuf], asset: &Asset, target: &Path) -> Result<bool, Error> {
    for donor in donors {
        let source = donor.join(&asset.sha256);
        if !source.is_file() {
            continue;
        }
        if fs::hard_link(&source, target).is_err() && fs::copy(&source, target).is_err() {
            let _ = fs::remove_file(target);
            continue;
        }
        if verify_file(target, asset).is_ok() {
            return Ok(true);
        }
        let _ = fs::remove_file(target);
    }
    Ok(false)
}

async fn place(
    source: &dyn BundleSource,
    asset: Asset,
    donors: Vec<PathBuf>,
    target: PathBuf,
) -> Result<bool, Error> {
    let (wanted, held) = (asset.clone(), target.clone());
    if blocking(move || reuse(&donors, &wanted, &held)).await? {
        return Ok(false);
    }
    download(source, &asset, &target).await?;
    Ok(true)
}

async fn download(source: &dyn BundleSource, asset: &Asset, target: &Path) -> Result<(), Error> {
    let mut body = source.asset(&asset.sha256).await?;
    let mut file = tokio::fs::File::from_std(fsutil::create_private_file(target)?);
    let mut hasher = Sha256::new();
    let mut received = 0u64;
    while let Some(chunk) = body.chunk().await? {
        received += chunk.len() as u64;
        if received > asset.length {
            return Err(Error::Bundle(format!(
                "{} is longer than its manifest says",
                asset.path
            )));
        }
        hasher.update(&chunk);
        file.write_all(&chunk).await?;
    }
    if received != asset.length {
        return Err(Error::Bundle(format!("{} was cut short", asset.path)));
    }
    if hex::encode(hasher.finalize()) != asset.sha256 {
        return Err(Error::Bundle(format!(
            "{} does not match its digest",
            asset.path
        )));
    }
    file.sync_all().await?;
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use cairn_common::remote_gui::{bundle_digest, Protocol, MANIFEST_VERSION};
    use std::sync::Mutex;

    fn manifest_for(files: &[(&str, &[u8])], protocol: Protocol) -> Manifest {
        let assets: Vec<Asset> = files
            .iter()
            .map(|(path, bytes)| Asset {
                path: (*path).into(),
                sha256: hex::encode(Sha256::digest(bytes)),
                length: bytes.len() as u64,
                immutable: *path != ENTRY,
            })
            .collect();
        Manifest {
            version: MANIFEST_VERSION,
            bundle: bundle_digest(protocol, ENTRY, &assets),
            protocol,
            entry: ENTRY.into(),
            assets,
        }
    }

    fn compatible() -> Protocol {
        Protocol {
            gui: GUI_PROTOCOL,
            min_bridge: MIN_BRIDGE,
        }
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Fault {
        None,
        Truncate,
        Corrupt,
        Overlong,
        Interrupt,
    }

    struct Source {
        manifest: Mutex<Manifest>,
        files: Mutex<Vec<Vec<u8>>>,
        manifests: Mutex<Vec<Option<String>>>,
        assets: Mutex<Vec<String>>,
        fault: Mutex<Fault>,
    }

    impl Source {
        fn new(files: &[(&str, &[u8])]) -> Self {
            let source = Self {
                manifest: Mutex::new(manifest_for(&[(ENTRY, b"x")], compatible())),
                files: Mutex::default(),
                manifests: Mutex::default(),
                assets: Mutex::default(),
                fault: Mutex::new(Fault::None),
            };
            source.publish(files, compatible());
            source
        }

        fn publish(&self, files: &[(&str, &[u8])], protocol: Protocol) {
            *self.manifest.lock().unwrap() = manifest_for(files, protocol);
            *self.files.lock().unwrap() = files.iter().map(|(_, bytes)| bytes.to_vec()).collect();
        }

        fn fault(&self, fault: Fault) {
            *self.fault.lock().unwrap() = fault;
        }

        fn asset_requests(&self) -> usize {
            self.assets.lock().unwrap().len()
        }

        fn reset(&self) {
            self.assets.lock().unwrap().clear();
            self.manifests.lock().unwrap().clear();
        }
    }

    struct Body {
        chunks: Vec<Result<Bytes, ()>>,
    }

    #[async_trait]
    impl AssetBody for Body {
        async fn chunk(&mut self) -> Result<Option<Bytes>, Error> {
            if self.chunks.is_empty() {
                return Ok(None);
            }
            match self.chunks.remove(0) {
                Ok(bytes) => Ok(Some(bytes)),
                Err(()) => Err(Error::Protocol("connection reset".into())),
            }
        }
    }

    #[async_trait]
    impl BundleSource for Source {
        async fn manifest(&self, if_none_match: Option<&str>) -> Result<ManifestReply, Error> {
            self.manifests
                .lock()
                .unwrap()
                .push(if_none_match.map(str::to_owned));
            let manifest = self.manifest.lock().unwrap().clone();
            if if_none_match == Some(etag_for(&manifest.bundle).as_str()) {
                return Ok(ManifestReply::NotModified);
            }
            Ok(ManifestReply::Fresh(manifest))
        }

        async fn asset(&self, sha256: &str) -> Result<Box<dyn AssetBody>, Error> {
            self.assets.lock().unwrap().push(sha256.to_owned());
            let bytes = self
                .files
                .lock()
                .unwrap()
                .iter()
                .find(|bytes| hex::encode(Sha256::digest(bytes)) == sha256)
                .cloned()
                .ok_or(Error::Http(404))?;
            let half = bytes.len() / 2;
            let chunks = match *self.fault.lock().unwrap() {
                Fault::None => vec![Ok(Bytes::from(bytes))],
                Fault::Truncate => vec![Ok(Bytes::from(bytes[..half].to_vec()))],
                Fault::Corrupt => {
                    let mut bad = bytes.clone();
                    bad[0] ^= 0xff;
                    vec![Ok(Bytes::from(bad))]
                }
                Fault::Overlong => {
                    let mut long = bytes.clone();
                    long.push(0);
                    vec![Ok(Bytes::from(long))]
                }
                Fault::Interrupt => vec![Ok(Bytes::from(bytes[..half].to_vec())), Err(())],
            };
            Ok(Box::new(Body { chunks }))
        }
    }

    const V1: &[(&str, &[u8])] = &[
        (ENTRY, b"<html>1</html>"),
        ("assets/app.js", b"console.log(1)"),
    ];
    const V2: &[(&str, &[u8])] = &[
        (ENTRY, b"<html>2</html>"),
        ("assets/app.js", b"console.log(1)"),
    ];

    fn bundle_dirs(cache: &BundleCache) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(cache.root())
            .unwrap()
            .flatten()
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[tokio::test]
    async fn a_warm_reopen_is_one_conditional_probe_and_no_asset_requests() {
        let root = tempfile::tempdir().unwrap();
        let cache = BundleCache::new(root.path().join("bundles"));
        let source = Source::new(V1);

        let SyncOutcome::Updated {
            fetched, reused, ..
        } = cache.sync(&source).await.unwrap()
        else {
            panic!("a cold cache installs the bundle");
        };
        assert_eq!((fetched, reused), (2, 0));
        source.reset();

        let outcome = cache.sync(&source).await.unwrap();
        assert!(matches!(outcome, SyncOutcome::Unchanged(_)));
        assert_eq!(source.asset_requests(), 0);
        let expected = etag_for(&outcome.bundle().manifest.bundle);
        assert_eq!(*source.manifests.lock().unwrap(), vec![Some(expected)]);
    }

    struct Together(Source, tokio::sync::Barrier);

    #[async_trait]
    impl BundleSource for Together {
        async fn manifest(&self, if_none_match: Option<&str>) -> Result<ManifestReply, Error> {
            self.0.manifest(if_none_match).await
        }

        async fn asset(&self, sha256: &str) -> Result<Box<dyn AssetBody>, Error> {
            tokio::time::timeout(std::time::Duration::from_secs(5), self.1.wait())
                .await
                .map_err(|_| Error::Protocol("this asset was requested alone".into()))?;
            self.0.asset(sha256).await
        }
    }

    #[tokio::test]
    async fn a_cold_cache_requests_its_assets_together_from_a_background_task() {
        let root = tempfile::tempdir().unwrap();
        let cache = BundleCache::new(root.path().join("bundles"));
        let source = Together(Source::new(V1), tokio::sync::Barrier::new(V1.len()));
        let requests = cairn_common::task::spawn(async move {
            cache.sync(&source).await.unwrap();
            source.0.asset_requests()
        });
        assert_eq!(requests.await.unwrap(), V1.len());
    }

    #[tokio::test]
    async fn a_changed_entry_fetches_exactly_that_asset() {
        let root = tempfile::tempdir().unwrap();
        let cache = BundleCache::new(root.path().join("bundles"));
        let source = Source::new(V1);
        cache.sync(&source).await.unwrap();
        source.reset();
        source.publish(V2, compatible());

        let SyncOutcome::Updated {
            bundle,
            fetched,
            reused,
        } = cache.sync(&source).await.unwrap()
        else {
            panic!("a new bundle is installed");
        };
        assert_eq!((fetched, reused), (1, 1));
        assert_eq!(source.asset_requests(), 1);
        assert_eq!(
            fs::read(bundle.asset_path(&bundle.manifest.assets[0].sha256)).unwrap(),
            b"<html>2</html>"
        );
        assert_eq!(cache.current().unwrap().unwrap().manifest, bundle.manifest);
    }

    #[tokio::test]
    async fn a_bad_download_leaves_the_current_bundle_and_no_staging() {
        for fault in [
            Fault::Truncate,
            Fault::Corrupt,
            Fault::Overlong,
            Fault::Interrupt,
        ] {
            let root = tempfile::tempdir().unwrap();
            let cache = BundleCache::new(root.path().join("bundles"));
            let source = Source::new(V1);
            let first = cache
                .sync(&source)
                .await
                .unwrap()
                .bundle()
                .manifest
                .bundle
                .clone();
            let before = bundle_dirs(&cache);

            source.publish(V2, compatible());
            source.fault(fault);
            cache.sync(&source).await.unwrap_err();

            assert_eq!(cache.current().unwrap().unwrap().manifest.bundle, first);
            assert_eq!(bundle_dirs(&cache), before);
        }
    }

    #[tokio::test]
    async fn a_manifest_that_does_not_match_its_digest_is_refused_before_any_download() {
        let root = tempfile::tempdir().unwrap();
        let cache = BundleCache::new(root.path().join("bundles"));
        let source = Source::new(V1);
        cache.sync(&source).await.unwrap();
        source.reset();
        source.publish(V2, compatible());
        source.manifest.lock().unwrap().assets[0].length += 1;

        assert!(matches!(cache.sync(&source).await, Err(Error::Bundle(_))));
        assert_eq!(source.asset_requests(), 0);
    }

    #[tokio::test]
    async fn an_incompatible_protocol_is_refused_without_replacing_current() {
        let root = tempfile::tempdir().unwrap();
        let cache = BundleCache::new(root.path().join("bundles"));
        let source = Source::new(V1);
        let first = cache
            .sync(&source)
            .await
            .unwrap()
            .bundle()
            .manifest
            .bundle
            .clone();
        source.reset();

        for protocol in [
            Protocol {
                gui: GUI_PROTOCOL + 1,
                min_bridge: MIN_BRIDGE,
            },
            Protocol {
                gui: GUI_PROTOCOL,
                min_bridge: MIN_BRIDGE + 1,
            },
        ] {
            source.publish(V2, protocol);
            assert!(matches!(
                cache.sync(&source).await,
                Err(Error::IncompatibleBundle(_))
            ));
        }
        assert_eq!(source.asset_requests(), 0);
        assert_eq!(cache.current().unwrap().unwrap().manifest.bundle, first);
    }

    #[tokio::test]
    async fn retention_keeps_the_current_and_one_previous_bundle() {
        let root = tempfile::tempdir().unwrap();
        let cache = BundleCache::new(root.path().join("bundles"));
        let source = Source::new(V1);
        let mut installed = Vec::new();
        for generation in 0..4u8 {
            let entry = format!("<html>{generation}</html>");
            source.publish(
                &[
                    (ENTRY, entry.as_bytes()),
                    ("assets/app.js", b"console.log(1)"),
                ],
                compatible(),
            );
            installed.push(
                cache
                    .sync(&source)
                    .await
                    .unwrap()
                    .bundle()
                    .manifest
                    .bundle
                    .clone(),
            );
        }
        let mut expected = vec![installed[2].clone(), installed[3].clone()];
        expected.extend(["current".to_owned(), "previous".to_owned()]);
        expected.sort();
        assert_eq!(bundle_dirs(&cache), expected);
        assert_eq!(cache.link_target("current").unwrap().unwrap(), installed[3]);
        assert_eq!(
            cache.link_target("previous").unwrap().unwrap(),
            installed[2]
        );
    }

    #[tokio::test]
    async fn a_staged_bundle_is_adopted_only_after_full_verification() {
        let root = tempfile::tempdir().unwrap();
        let cache = BundleCache::new(root.path().join("bundles"));
        let source = Source::new(V1);
        let manifest = source.manifest.lock().unwrap().clone();
        let staged = root.path().join("bundles").join(&manifest.bundle);
        fs::create_dir_all(staged.join(ASSETS_DIR)).unwrap();
        fs::write(
            staged.join(MANIFEST_FILE),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        for (_, bytes) in V1 {
            fs::write(
                staged
                    .join(ASSETS_DIR)
                    .join(hex::encode(Sha256::digest(bytes))),
                bytes,
            )
            .unwrap();
        }

        let adopted = cache.adopt(&manifest.bundle).await.unwrap();
        assert_eq!(adopted.manifest, manifest);
        assert_eq!(cache.current().unwrap().unwrap().manifest, manifest);

        let entry = staged.join(ASSETS_DIR).join(&manifest.assets[0].sha256);
        fs::write(&entry, b"<html>X</html>").unwrap();
        fs::remove_file(root.path().join("bundles").join(CURRENT)).unwrap();
        assert!(matches!(
            cache.adopt(&manifest.bundle).await,
            Err(Error::Bundle(_))
        ));
        assert!(cache.current().unwrap().is_none());
        assert!(verify_dir(&staged, Some(&"0".repeat(64))).is_err());
    }
}
