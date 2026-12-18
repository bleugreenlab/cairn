use super::{
    engine_asset_name, ManagedComponent, ModelArtifact, VoiceError, VoiceModel, VoiceResult,
    PROTOCOL_VERSION,
};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::sync::{Mutex, OwnedMutexGuard};
use uuid::Uuid;

const MAX_ENGINE_BYTES: u64 = 256 * 1024 * 1024;
const MAX_CHECKSUM_BYTES: u64 = 1024;
const PROGRESS_INTERVAL: Duration = Duration::from_millis(100);
const DOWNLOAD_STALL_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstallEvent {
    Started {
        operation_id: String,
        component: String,
        total_bytes: Option<u64>,
    },
    Progress {
        operation_id: String,
        component: String,
        downloaded_bytes: u64,
        total_bytes: Option<u64>,
    },
    Finished {
        operation_id: String,
        component: String,
    },
}

fn should_report(
    downloaded: u64,
    last_reported: u64,
    total_bytes: Option<u64>,
    since_last_report: Duration,
) -> bool {
    since_last_report >= PROGRESS_INTERVAL
        || total_bytes.is_some_and(|total| {
            total >= 100 && downloaded.saturating_sub(last_reported) >= total / 100
        })
}

struct DownloadReporter<'a> {
    events: &'a EventSink,
    operation_id: String,
    component: String,
    total_bytes: Option<u64>,
    reported_at: Instant,
    reported_bytes: u64,
}

impl<'a> DownloadReporter<'a> {
    fn started(events: &'a EventSink, component: &str, total_bytes: Option<u64>) -> Self {
        let operation_id = Uuid::new_v4().to_string();
        events(InstallEvent::Started {
            operation_id: operation_id.clone(),
            component: component.to_owned(),
            total_bytes,
        });
        Self {
            events,
            operation_id,
            component: component.to_owned(),
            total_bytes,
            reported_at: Instant::now(),
            reported_bytes: 0,
        }
    }

    fn advanced(&mut self, downloaded: u64) {
        if !should_report(
            downloaded,
            self.reported_bytes,
            self.total_bytes,
            self.reported_at.elapsed(),
        ) {
            return;
        }
        self.report(downloaded);
    }

    fn finished(&mut self, downloaded: u64) {
        if self.reported_bytes != downloaded {
            self.report(downloaded);
        }
        (self.events)(InstallEvent::Finished {
            operation_id: self.operation_id.clone(),
            component: self.component.clone(),
        });
    }

    fn report(&mut self, downloaded: u64) {
        (self.events)(InstallEvent::Progress {
            operation_id: self.operation_id.clone(),
            component: self.component.clone(),
            downloaded_bytes: downloaded,
            total_bytes: self.total_bytes,
        });
        self.reported_at = Instant::now();
        self.reported_bytes = downloaded;
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManagedManifest {
    pub components: Vec<ManagedComponent>,
}

type EventSink = Arc<dyn Fn(InstallEvent) + Send + Sync>;

pub struct ComponentInstaller {
    root: PathBuf,
    release_base: String,
    app_version: String,
    build_identity: String,
    client: reqwest::Client,
    stall_timeout: Duration,
    events: EventSink,
    install_lock: Arc<Mutex<()>>,
    capabilities: std::sync::Mutex<HashMap<String, EngineCapabilities>>,
    // WHY: Serialize verification with publication and removal so an in-flight hash cannot restore invalidated memo state.
    verified: Arc<Mutex<HashMap<PathBuf, VerifiedFile>>>,
    #[cfg(test)]
    verification_hashes: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(test)]
    verification_gate: Option<Arc<CommitGate>>,
    #[cfg(test)]
    commit_gate: Option<Arc<CommitGate>>,
}

#[derive(PartialEq, Eq)]
struct VerifiedFile {
    size: u64,
    modified: std::time::SystemTime,
    sha256: String,
}

#[cfg(test)]
#[derive(Default)]
struct CommitGate {
    reached: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct LocalEngineHandoff {
    build_id: String,
    asset: String,
}

const HANDOFF_FILE: &str = "handoff.json";

impl ComponentInstaller {
    pub fn new(
        root: PathBuf,
        release_base: impl Into<String>,
        app_version: impl Into<String>,
        build_identity: impl Into<String>,
        events: impl Fn(InstallEvent) + Send + Sync + 'static,
    ) -> Self {
        Self {
            root,
            release_base: release_base.into().trim_end_matches('/').to_owned(),
            app_version: app_version.into(),
            build_identity: build_identity.into(),
            client: cairn_tls::client().clone(),
            stall_timeout: DOWNLOAD_STALL_TIMEOUT,
            events: Arc::new(events),
            install_lock: Arc::new(Mutex::new(())),
            capabilities: std::sync::Mutex::new(HashMap::new()),
            verified: Arc::new(Mutex::new(HashMap::new())),
            #[cfg(test)]
            verification_hashes: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            #[cfg(test)]
            verification_gate: None,
            #[cfg(test)]
            commit_gate: None,
        }
    }

    pub async fn install_engine(&self, target: &str) -> VoiceResult<ManagedComponent> {
        let guard = self.install_lock.clone().lock_owned().await;
        let asset = engine_asset_name(&self.app_version, target);
        if tokio::fs::try_exists(self.engine_backup_path(&asset))
            .await
            .unwrap_or(false)
        {
            let mut verified = self.verified.lock().await;
            verified.remove(&self.engine_dir().join(&asset));
            recover_engine_backup(
                &self.root,
                &self.engine_dir().join(&asset),
                &self.engine_backup_path(&asset),
            )
            .await?;
        }
        // WHY: A handoff reuses the old asset name, so the current-asset check must follow adoption.
        if let Some(handoff) = self.local_engine_handoff().await {
            return self.install_local_engine(guard, target, handoff).await;
        }
        let manifest = self.manifest().await?;
        if let Some(component) = manifest
            .components
            .iter()
            .find(|component| component.kind == "engine" && component.id == asset)
        {
            if self.verify(component).await.is_ok() {
                return Ok(component.clone());
            }
        }
        let previous_engine = manifest
            .components
            .into_iter()
            .find(|component| component.kind == "engine");
        let url = format!(
            "{}/{}/{}",
            self.release_base,
            cairn_common::update_channel::release_tag(&self.app_version),
            asset
        );
        let checksum_url = format!("{url}.sha256");
        let checksum = self.fetch_small(&checksum_url, MAX_CHECKSUM_BYTES).await?;
        let digest = parse_checksum(&checksum, &asset)?;
        let staged = self.staged_engine_path(&asset);
        let component = self
            .download_verified("engine", &url, &staged, None, &digest, MAX_ENGINE_BYTES)
            .await?;
        self.publish_engine(guard, &staged, target, component, previous_engine, None)
            .await
    }

    pub async fn local_engine_pending(&self) -> bool {
        self.local_engine_handoff().await.is_some()
    }

    async fn local_engine_handoff(&self) -> Option<LocalEngineHandoff> {
        let path = self.local_engine_dir().join(HANDOFF_FILE);
        let bytes = match tokio::fs::read(&path).await {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return None,
            Err(error) => {
                log::warn!(
                    "Could not read voice engine handoff {}: {error}",
                    path.display()
                );
                return None;
            }
        };
        let handoff: LocalEngineHandoff = match serde_json::from_slice(&bytes) {
            Ok(handoff) => handoff,
            Err(error) => {
                log::warn!(
                    "Ignoring invalid voice engine handoff {}: {error}",
                    path.display()
                );
                return None;
            }
        };
        (handoff.build_id == self.build_identity).then_some(handoff)
    }

    async fn install_local_engine(
        &self,
        guard: OwnedMutexGuard<()>,
        target: &str,
        handoff: LocalEngineHandoff,
    ) -> VoiceResult<ManagedComponent> {
        let result = self.adopt_local_engine(guard, target, &handoff).await;
        // WHY: Consume a refused handoff too, so later requests can use the previous engine without retrying it.
        match tokio::fs::remove_dir_all(self.local_engine_dir()).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => log::warn!("Could not remove voice engine handoff: {error}"),
        }
        if let Err(error) = &result {
            log::warn!("Refused handed-off voice engine {}: {error}", handoff.asset);
        }
        result
    }

    async fn adopt_local_engine(
        &self,
        guard: OwnedMutexGuard<()>,
        target: &str,
        handoff: &LocalEngineHandoff,
    ) -> VoiceResult<ManagedComponent> {
        let asset = engine_asset_name(&self.app_version, target);
        if handoff.asset != asset {
            return Err(VoiceError::Incompatible(format!(
                "handed-off engine {} is not this app's {asset}",
                handoff.asset
            )));
        }
        let source_dir = self.local_engine_dir();
        let checksum = read_small(
            &source_dir.join(format!("{asset}.sha256")),
            MAX_CHECKSUM_BYTES,
        )
        .await?;
        let digest = parse_checksum(&checksum, &asset)?;
        let previous_engine = self
            .manifest()
            .await?
            .components
            .into_iter()
            .find(|component| component.kind == "engine");
        let staged = self.staged_engine_path(&asset);
        let size_bytes =
            copy_verified(&source_dir.join(&asset), &staged, &digest, MAX_ENGINE_BYTES).await?;
        let component = ManagedComponent {
            kind: "engine".into(),
            id: asset,
            target: Some(target.to_owned()),
            size_bytes,
            sha256: digest,
            path: staged.clone(),
        };
        self.publish_engine(
            guard,
            &staged,
            target,
            component,
            previous_engine,
            Some(self.local_engine_dir()),
        )
        .await
    }

    async fn publish_engine(
        &self,
        guard: OwnedMutexGuard<()>,
        staged: &Path,
        target: &str,
        mut component: ManagedComponent,
        previous_engine: Option<ManagedComponent>,
        handoff: Option<PathBuf>,
    ) -> VoiceResult<ManagedComponent> {
        let asset = engine_asset_name(&self.app_version, target);
        let probed = async {
            set_executable(staged).await?;
            clear_quarantine(staged).await?;
            probe_engine(staged, &self.app_version).await
        }
        .await;
        let capabilities = match probed {
            Ok(capabilities) => capabilities,
            Err(error) => {
                let _ = tokio::fs::remove_file(staged).await;
                return Err(error);
            }
        };
        self.remember_capabilities(&component.sha256, capabilities);
        let destination = self.engine_dir().join(&asset);
        component.id = asset.clone();
        component.target = Some(target.to_owned());
        component.path = destination.clone();
        let commit = EngineCommit {
            verified: self.verified.clone(),
            root: self.root.clone(),
            staged: staged.to_owned(),
            destination,
            backup: self.engine_backup_path(&asset),
            component: component.clone(),
            superseded: previous_engine,
            handoff,
            #[cfg(test)]
            gate: self.commit_gate.clone(),
        };
        cairn_common::task::spawn(async move {
            let result = commit.run().await;
            drop(guard);
            result
        })
        .await
        .map_err(|error| {
            VoiceError::Install(format!("engine publication task failed: {error}"))
        })??;
        Ok(component)
    }

    pub(crate) async fn engine_capabilities(
        &self,
        component: &ManagedComponent,
    ) -> VoiceResult<EngineCapabilities> {
        let known = self
            .capabilities
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&component.sha256)
            .copied();
        if let Some(known) = known {
            return Ok(known);
        }
        let probed = probe_engine(&component.path, &self.app_version).await?;
        self.remember_capabilities(&component.sha256, probed);
        Ok(probed)
    }

    fn remember_capabilities(&self, sha256: &str, capabilities: EngineCapabilities) {
        self.capabilities
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(sha256.to_owned(), capabilities);
    }

    pub fn engine_is_current(&self, component: &ManagedComponent, target: &str) -> bool {
        component.kind == "engine" && component.id == engine_asset_name(&self.app_version, target)
    }

    pub async fn install_model(&self, artifact: &ModelArtifact) -> VoiceResult<ManagedComponent> {
        let _guard = self.install_lock.lock().await;
        let kind = format!("model:{:?}", artifact.model).to_lowercase();
        if let Some(installed) = self
            .manifest()
            .await?
            .components
            .into_iter()
            .find(|component| component.kind == kind && component.sha256 == artifact.sha256)
        {
            if self.verify(&installed).await.is_ok() {
                return Ok(installed);
            }
        }
        let destination = self.root.join("models").join(artifact.file_name);
        let component = self
            .download_verified(
                &kind,
                artifact.url,
                &destination,
                Some(artifact.size_bytes),
                artifact.sha256,
                artifact.size_bytes,
            )
            .await?;
        self.publish(component.clone()).await?;
        Ok(component)
    }

    pub async fn manifest(&self) -> VoiceResult<ManagedManifest> {
        read_manifest(&self.root).await
    }

    pub async fn verify(&self, component: &ManagedComponent) -> VoiceResult<()> {
        ensure_managed_path(&self.root, &component.path)?;
        let mut verified = self.verified.clone().lock_owned().await;
        let component = component.clone();
        #[cfg(test)]
        let hashes = self.verification_hashes.clone();
        #[cfg(test)]
        let gate = self.verification_gate.clone();
        // WHY: The blocking hash can outlive its caller; the worker must own the admission guard.
        cairn_common::task::spawn(async move {
            let previous = verified.remove(&component.path);
            let metadata = tokio::fs::metadata(&component.path)
                .await
                .map_err(|error| VoiceError::Corrupt(error.to_string()))?;
            if metadata.len() != component.size_bytes {
                return Err(VoiceError::Corrupt(format!(
                    "{} size mismatch",
                    component.id
                )));
            }
            let identity = VerifiedFile {
                size: metadata.len(),
                modified: metadata
                    .modified()
                    .map_err(|error| VoiceError::Corrupt(error.to_string()))?,
                sha256: component.sha256.clone(),
            };
            if previous.as_ref() == Some(&identity) {
                verified.insert(component.path.clone(), identity);
                return Ok(());
            }
            #[cfg(test)]
            {
                hashes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if let Some(gate) = gate {
                    gate.reached.notify_one();
                    gate.release.notified().await;
                }
            }
            let actual = hash_file(&component.path).await?;
            if actual != component.sha256 {
                return Err(VoiceError::Corrupt(format!(
                    "{} checksum mismatch",
                    component.id
                )));
            }
            verified.insert(component.path.clone(), identity);
            Ok(())
        })
        .await
        .map_err(|error| VoiceError::Corrupt(format!("verification task failed: {error}")))?
    }

    pub async fn remove_managed(&self) -> VoiceResult<()> {
        let _guard = self.install_lock.lock().await;
        let manifest = self.manifest().await?;
        let mut verified = self.verified.lock().await;
        for component in manifest.components {
            verified.remove(&component.path);
            ensure_managed_path(&self.root, &component.path)?;
            match tokio::fs::remove_file(&component.path).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(VoiceError::Install(error.to_string())),
            }
        }
        match tokio::fs::remove_file(self.manifest_path()).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(VoiceError::Install(error.to_string())),
        }
    }

    async fn fetch_small(&self, url: &str, limit: u64) -> VoiceResult<Vec<u8>> {
        let response = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|error| VoiceError::Install(format!("download failed: {error}")))?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Err(VoiceError::ReleaseAssetMissing(format!(
                "{url} returned 404 Not Found"
            )));
        }
        let response = response.error_for_status().map_err(|error| {
            VoiceError::Install(format!("release asset request failed: {error}"))
        })?;
        if response
            .content_length()
            .is_some_and(|length| length > limit)
        {
            return Err(VoiceError::Install("response exceeds size limit".into()));
        }
        let bytes = response
            .bytes()
            .await
            .map_err(|error| VoiceError::Install(error.to_string()))?;
        if bytes.len() as u64 > limit {
            return Err(VoiceError::Install("response exceeds size limit".into()));
        }
        Ok(bytes.to_vec())
    }

    fn stalled(&self) -> VoiceError {
        VoiceError::Install(format!(
            "download stalled: no data for {:?}",
            self.stall_timeout
        ))
    }

    async fn download_verified(
        &self,
        kind: &str,
        url: &str,
        destination: &Path,
        exact_size: Option<u64>,
        digest: &str,
        maximum: u64,
    ) -> VoiceResult<ManagedComponent> {
        validate_digest(digest)?;
        if let Some(parent) = destination.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|error| VoiceError::Install(error.to_string()))?;
        }
        let partial = destination.with_extension(format!(
            "{}partial",
            destination
                .extension()
                .and_then(|value| value.to_str())
                .map(|value| format!("{value}."))
                .unwrap_or_default()
        ));
        let _ = tokio::fs::remove_file(&partial).await;
        let response = tokio::time::timeout(self.stall_timeout, self.client.get(url).send())
            .await
            .map_err(|_| self.stalled())?
            .map_err(|error| VoiceError::Install(format!("download failed: {error}")))?
            .error_for_status()
            .map_err(|error| VoiceError::Install(format!("download failed: {error}")))?;
        let total = response.content_length();
        if total.is_some_and(|length| {
            length > maximum || exact_size.is_some_and(|expected| expected != length)
        }) {
            return Err(VoiceError::Install(
                "download Content-Length does not match catalog".into(),
            ));
        }
        let mut reporter = DownloadReporter::started(&self.events, kind, total.or(exact_size));
        let mut file = tokio::fs::File::create(&partial)
            .await
            .map_err(|error| VoiceError::Install(error.to_string()))?;
        let mut stream = response.bytes_stream();
        let mut downloaded = 0_u64;
        let mut hasher = Sha256::new();
        while let Some(chunk) = tokio::time::timeout(self.stall_timeout, stream.next())
            .await
            .map_err(|_| self.stalled())?
        {
            let chunk = chunk
                .map_err(|error| VoiceError::Install(format!("download interrupted: {error}")))?;
            downloaded = downloaded.saturating_add(chunk.len() as u64);
            if downloaded > maximum || exact_size.is_some_and(|expected| downloaded > expected) {
                let _ = tokio::fs::remove_file(&partial).await;
                return Err(VoiceError::Install(
                    "download exceeded catalogued size".into(),
                ));
            }
            hasher.update(&chunk);
            file.write_all(&chunk)
                .await
                .map_err(|error| VoiceError::Install(error.to_string()))?;
            reporter.advanced(downloaded);
        }
        file.flush()
            .await
            .map_err(|error| VoiceError::Install(error.to_string()))?;
        drop(file);
        if exact_size.is_some_and(|expected| downloaded != expected) {
            let _ = tokio::fs::remove_file(&partial).await;
            return Err(VoiceError::Install("download size mismatch".into()));
        }
        let actual = format!("{:x}", hasher.finalize());
        if actual != digest {
            let _ = tokio::fs::remove_file(&partial).await;
            return Err(VoiceError::Install("download checksum mismatch".into()));
        }
        let mut verified = self.verified.lock().await;
        verified.remove(destination);
        if cfg!(windows) {
            let _ = tokio::fs::remove_file(destination).await;
        }
        tokio::fs::rename(&partial, destination)
            .await
            .map_err(|error| VoiceError::Install(format!("atomic publication failed: {error}")))?;
        reporter.finished(downloaded);
        Ok(ManagedComponent {
            kind: kind.into(),
            id: destination
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned(),
            target: None,
            size_bytes: downloaded,
            sha256: digest.into(),
            path: destination.to_owned(),
        })
    }

    async fn publish(&self, component: ManagedComponent) -> VoiceResult<()> {
        publish_component(&self.root, component).await
    }

    fn manifest_path(&self) -> PathBuf {
        manifest_file(&self.root)
    }

    fn engine_dir(&self) -> PathBuf {
        self.root.join("voice").join("engine")
    }

    fn staged_engine_path(&self, asset: &str) -> PathBuf {
        self.engine_dir().join(format!(".{asset}.candidate"))
    }

    fn engine_backup_path(&self, asset: &str) -> PathBuf {
        self.engine_dir().join(format!(".{asset}.previous"))
    }

    fn local_engine_dir(&self) -> PathBuf {
        self.root.join("voice").join("local-engine")
    }
}

fn manifest_file(root: &Path) -> PathBuf {
    root.join("voice-components.json")
}

async fn read_manifest(root: &Path) -> VoiceResult<ManagedManifest> {
    let bytes = match tokio::fs::read(manifest_file(root)).await {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(ManagedManifest::default())
        }
        Err(error) => return Err(VoiceError::Install(error.to_string())),
    };
    serde_json::from_slice(&bytes)
        .map_err(|error| VoiceError::Install(format!("managed manifest is invalid: {error}")))
}

async fn publish_component(root: &Path, component: ManagedComponent) -> VoiceResult<()> {
    let mut manifest = read_manifest(root).await?;
    manifest
        .components
        .retain(|existing| existing.kind != component.kind);
    manifest.components.push(component);
    tokio::fs::create_dir_all(root)
        .await
        .map_err(|error| VoiceError::Install(error.to_string()))?;
    let temporary = manifest_file(root).with_extension("json.partial");
    let bytes = serde_json::to_vec_pretty(&manifest)
        .map_err(|error| VoiceError::Install(error.to_string()))?;
    tokio::fs::write(&temporary, bytes)
        .await
        .map_err(|error| VoiceError::Install(error.to_string()))?;
    if cfg!(windows) {
        let _ = tokio::fs::remove_file(manifest_file(root)).await;
    }
    tokio::fs::rename(temporary, manifest_file(root))
        .await
        .map_err(|error| VoiceError::Install(error.to_string()))
}

async fn remove_superseded_engine(
    root: &Path,
    previous: &ManagedComponent,
    current_path: &Path,
) -> VoiceResult<()> {
    if previous.kind != "engine" || previous.path == current_path {
        return Ok(());
    }
    ensure_managed_path(root, &previous.path)?;
    match tokio::fs::remove_file(&previous.path).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(VoiceError::Install(format!(
            "removing superseded engine failed: {error}"
        ))),
    }
}

struct EngineCommit {
    verified: Arc<Mutex<HashMap<PathBuf, VerifiedFile>>>,
    root: PathBuf,
    staged: PathBuf,
    destination: PathBuf,
    backup: PathBuf,
    component: ManagedComponent,
    superseded: Option<ManagedComponent>,
    handoff: Option<PathBuf>,
    #[cfg(test)]
    gate: Option<Arc<CommitGate>>,
}

impl EngineCommit {
    async fn run(self) -> VoiceResult<()> {
        let mut verified = self.verified.lock().await;
        verified.remove(&self.destination);
        if let Some(previous) = &self.superseded {
            verified.remove(&previous.path);
        }
        let result = self.commit().await;
        let _ = tokio::fs::remove_file(&self.staged).await;
        if let Some(handoff) = &self.handoff {
            match tokio::fs::remove_dir_all(handoff).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => log::warn!("Could not remove voice engine handoff: {error}"),
            }
        }
        if result.is_ok() {
            if let Some(previous) = &self.superseded {
                if let Err(error) =
                    remove_superseded_engine(&self.root, previous, &self.destination).await
                {
                    log::warn!("Could not remove superseded voice engine: {error}");
                }
            }
        }
        result
    }

    async fn commit(&self) -> VoiceResult<()> {
        let backed_up = match tokio::fs::hard_link(&self.destination, &self.backup).await {
            Ok(()) => true,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
            Err(error) => {
                return Err(VoiceError::Install(format!(
                    "keeping the previous engine failed: {error}"
                )))
            }
        };
        let committed = async {
            replace_file(&self.staged, &self.destination).await?;
            self.pause_before_recording().await;
            publish_component(&self.root, self.component.clone()).await
        }
        .await;
        match &committed {
            Ok(()) if backed_up => {
                let _ = tokio::fs::remove_file(&self.backup).await;
            }
            Ok(()) => {}
            Err(_) if backed_up => {
                match replace_file(&self.backup, &self.destination).await {
                    // WHY: A rename between two hard links to the same file can succeed without removing the backup name.
                    Ok(()) => {
                        let _ = tokio::fs::remove_file(&self.backup).await;
                    }
                    Err(restore) => log::error!(
                        "Could not restore the previous voice engine from {}: {restore}",
                        self.backup.display()
                    ),
                }
            }
            Err(_) => {
                let _ = tokio::fs::remove_file(&self.destination).await;
            }
        }
        committed
    }

    #[cfg(test)]
    async fn pause_before_recording(&self) {
        if let Some(gate) = &self.gate {
            gate.reached.notify_one();
            gate.release.notified().await;
        }
    }

    #[cfg(not(test))]
    async fn pause_before_recording(&self) {}
}

async fn recover_engine_backup(root: &Path, destination: &Path, backup: &Path) -> VoiceResult<()> {
    if !tokio::fs::try_exists(backup).await.unwrap_or(false) {
        return Ok(());
    }
    let recorded = read_manifest(root)
        .await?
        .components
        .into_iter()
        .find(|component| component.kind == "engine" && component.path == destination);
    if let Some(recorded) = recorded {
        if file_matches(destination, &recorded).await {
            let _ = tokio::fs::remove_file(backup).await;
            return Ok(());
        }
        if file_matches(backup, &recorded).await {
            log::warn!("Restoring the voice engine an interrupted replacement left behind");
            return replace_file(backup, destination).await;
        }
    }
    let orphan = backup.with_extension(format!("orphan-{}", Uuid::new_v4()));
    log::warn!(
        "Setting aside an unexplained voice engine backup as {}",
        orphan.display()
    );
    tokio::fs::rename(backup, &orphan).await.map_err(|error| {
        VoiceError::Install(format!("setting aside {}: {error}", backup.display()))
    })
}

async fn file_matches(path: &Path, component: &ManagedComponent) -> bool {
    match tokio::fs::metadata(path).await {
        Ok(metadata) if metadata.len() == component.size_bytes => hash_file(path)
            .await
            .is_ok_and(|digest| digest == component.sha256),
        _ => false,
    }
}

async fn replace_file(from: &Path, to: &Path) -> VoiceResult<()> {
    if cfg!(windows) {
        let _ = tokio::fs::remove_file(to).await;
    }
    tokio::fs::rename(from, to)
        .await
        .map_err(|error| VoiceError::Install(format!("engine publication failed: {error}")))
}

async fn read_small(path: &Path, limit: u64) -> VoiceResult<Vec<u8>> {
    let metadata = tokio::fs::metadata(path)
        .await
        .map_err(|error| VoiceError::Install(format!("{}: {error}", path.display())))?;
    if metadata.len() > limit {
        return Err(VoiceError::Install(format!(
            "{} exceeds size limit",
            path.display()
        )));
    }
    tokio::fs::read(path)
        .await
        .map_err(|error| VoiceError::Install(format!("{}: {error}", path.display())))
}

async fn copy_verified(
    source: &Path,
    destination: &Path,
    digest: &str,
    maximum: u64,
) -> VoiceResult<u64> {
    use tokio::io::AsyncReadExt;
    validate_digest(digest)?;
    if let Some(parent) = destination.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|error| VoiceError::Install(error.to_string()))?;
    }
    let copied = async {
        let mut input = tokio::fs::File::open(source).await.map_err(|error| {
            VoiceError::Install(format!("{} is unreadable: {error}", source.display()))
        })?;
        let mut output = tokio::fs::File::create(destination)
            .await
            .map_err(|error| VoiceError::Install(error.to_string()))?;
        let mut hasher = Sha256::new();
        let mut buffer = vec![0_u8; 64 * 1024];
        let mut copied = 0_u64;
        loop {
            let read = input
                .read(&mut buffer)
                .await
                .map_err(|error| VoiceError::Install(error.to_string()))?;
            if read == 0 {
                break;
            }
            copied = copied.saturating_add(read as u64);
            if copied > maximum {
                return Err(VoiceError::Install("engine exceeds size limit".into()));
            }
            hasher.update(&buffer[..read]);
            output
                .write_all(&buffer[..read])
                .await
                .map_err(|error| VoiceError::Install(error.to_string()))?;
        }
        output
            .flush()
            .await
            .map_err(|error| VoiceError::Install(error.to_string()))?;
        if format!("{:x}", hasher.finalize()) != digest {
            return Err(VoiceError::Install("engine checksum mismatch".into()));
        }
        Ok(copied)
    }
    .await;
    if copied.is_err() {
        let _ = tokio::fs::remove_file(destination).await;
    }
    copied
}

fn parse_checksum(bytes: &[u8], expected_name: &str) -> VoiceResult<String> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| VoiceError::Install("checksum is not UTF-8".into()))?;
    let line = text
        .strip_suffix('\n')
        .unwrap_or(text)
        .strip_suffix('\r')
        .unwrap_or(text.strip_suffix('\n').unwrap_or(text));
    let (digest, name) = line
        .split_once("  ")
        .ok_or_else(|| VoiceError::Install("checksum must use sha256sum format".into()))?;
    validate_digest(digest)?;
    if name != expected_name || line.lines().count() != 1 {
        return Err(VoiceError::Install(
            "checksum names an unexpected asset".into(),
        ));
    }
    Ok(digest.to_ascii_lowercase())
}

fn validate_digest(digest: &str) -> VoiceResult<()> {
    if digest.len() != 64 || !digest.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(VoiceError::Install("invalid SHA-256 digest".into()));
    }
    Ok(())
}

fn ensure_managed_path(root: &Path, path: &Path) -> VoiceResult<()> {
    if !path.is_absolute()
        || !path.starts_with(root)
        || path
            .components()
            .any(|part| matches!(part, std::path::Component::ParentDir))
    {
        return Err(VoiceError::Install(
            "manifest contains a path outside the managed root".into(),
        ));
    }
    Ok(())
}

async fn hash_file(path: &Path) -> VoiceResult<String> {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        use std::io::Read;
        let hash = || -> std::io::Result<String> {
            let mut file = std::fs::File::open(path)?;
            let mut hasher = Sha256::new();
            let mut buffer = [0_u8; 64 * 1024];
            loop {
                let read = file.read(&mut buffer)?;
                if read == 0 {
                    break;
                }
                hasher.update(&buffer[..read]);
            }
            Ok(format!("{:x}", hasher.finalize()))
        };
        hash().map_err(|error| VoiceError::Corrupt(error.to_string()))
    })
    .await
    .map_err(|error| VoiceError::Corrupt(format!("checksum task failed: {error}")))?
}

#[cfg(unix)]
async fn set_executable(path: &Path) -> VoiceResult<()> {
    use std::os::unix::fs::PermissionsExt;
    tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755))
        .await
        .map_err(|error| {
            VoiceError::Install(format!("setting executable permissions failed: {error}"))
        })
}
#[cfg(not(unix))]
async fn set_executable(_: &Path) -> VoiceResult<()> {
    Ok(())
}

#[cfg(target_os = "macos")]
async fn clear_quarantine(path: &Path) -> VoiceResult<()> {
    let status = cairn_common::spawn::tokio_command("/usr/bin/xattr")
        .arg("-d")
        .arg("com.apple.quarantine")
        .arg(path)
        .status()
        .await
        .map_err(|error| VoiceError::Install(format!("clearing quarantine failed: {error}")))?;
    if !status.success() {
        let check = cairn_common::spawn::tokio_command("/usr/bin/xattr")
            .arg("-p")
            .arg("com.apple.quarantine")
            .arg(path)
            .status()
            .await;
        if check.is_ok_and(|status| status.success()) {
            return Err(VoiceError::Install("clearing quarantine failed".into()));
        }
    }
    Ok(())
}
#[cfg(not(target_os = "macos"))]
async fn clear_quarantine(_: &Path) -> VoiceResult<()> {
    Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DistributionInfo {
    name: String,
    version: String,
    protocol_version: u32,
    #[serde(default)]
    parakeet: Option<serde::de::IgnoredAny>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EngineCapabilities {
    pub realtime: bool,
}

impl EngineCapabilities {
    pub fn admit(self, model: VoiceModel) -> VoiceResult<()> {
        if model == VoiceModel::Realtime && !self.realtime {
            return Err(VoiceError::RealtimeUnsupported);
        }
        Ok(())
    }
}

pub(crate) async fn probe_engine(path: &Path, version: &str) -> VoiceResult<EngineCapabilities> {
    let probe_failed = |error: std::io::Error| {
        VoiceError::Install(format!("engine identity probe failed: {error}"))
    };
    let mut command = cairn_common::spawn::tokio_command(path);
    command
        .arg("--distribution-info")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let output = super::supervisor::spawn_engine(&mut command)
        .await
        .map_err(probe_failed)?
        .wait_with_output()
        .await
        .map_err(probe_failed)?;
    if !output.status.success() {
        return Err(VoiceError::Install("engine identity probe failed".into()));
    }
    let info: DistributionInfo = serde_json::from_slice(&output.stdout).map_err(|error| {
        VoiceError::Install(format!(
            "engine identity probe returned invalid JSON: {error}"
        ))
    })?;
    if info.name != "cairn-voice"
        || info.version != version
        || info.protocol_version != PROTOCOL_VERSION
    {
        return Err(VoiceError::Incompatible(
            "engine distribution identity does not match this app".into(),
        ));
    }
    Ok(EngineCapabilities {
        realtime: info.parakeet.is_some(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelling_verification_keeps_hash_admission_until_memoized() {
        use std::sync::atomic::Ordering;
        let directory = tempfile::tempdir().unwrap();
        let gate = Arc::new(CommitGate::default());
        let mut installer = ComponentInstaller::new(
            directory.path().to_owned(),
            "http://127.0.0.1:1",
            "test",
            "test",
            |_| {},
        );
        installer.verification_gate = Some(gate.clone());
        let installer = Arc::new(installer);
        let path = directory.path().join("model");
        std::fs::write(&path, b"good").unwrap();
        let component = ManagedComponent {
            kind: "model:fast".into(),
            id: "model".into(),
            target: None,
            size_bytes: 4,
            sha256: format!("{:x}", Sha256::digest(b"good")),
            path,
        };
        let first = cairn_common::task::spawn({
            let installer = installer.clone();
            let component = component.clone();
            async move { installer.verify(&component).await }
        });
        gate.reached.notified().await;
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        let second = installer.verify(&component);
        tokio::pin!(second);
        assert!(futures_util::poll!(&mut second).is_pending());
        assert!(
            installer.verified.try_lock().is_err(),
            "the verification job, not its cancelled waiter, owns admission"
        );
        assert_eq!(installer.verification_hashes.load(Ordering::Relaxed), 1);
        gate.release.notify_one();
        second.await.unwrap();
        assert_eq!(
            installer.verification_hashes.load(Ordering::Relaxed),
            1,
            "the second caller reuses the detached job's completed hash"
        );
    }

    #[tokio::test]
    async fn verification_memo_requires_metadata_and_expected_digest() {
        use std::sync::atomic::Ordering;
        let directory = tempfile::tempdir().unwrap();
        let installer = ComponentInstaller::new(
            directory.path().to_owned(),
            "http://127.0.0.1:1",
            "test",
            "test",
            |_| {},
        );
        let path = directory.path().join("model");
        std::fs::write(&path, b"good").unwrap();
        let mut component = ManagedComponent {
            kind: "model:fast".into(),
            id: "model".into(),
            target: None,
            size_bytes: 4,
            sha256: format!("{:x}", Sha256::digest(b"good")),
            path,
        };
        installer.verify(&component).await.unwrap();
        installer.verify(&component).await.unwrap();
        assert_eq!(installer.verification_hashes.load(Ordering::Relaxed), 1);

        component.sha256 = format!("{:x}", Sha256::digest(b"evil"));
        assert!(matches!(
            installer.verify(&component).await,
            Err(VoiceError::Corrupt(_))
        ));
        assert!(matches!(
            installer.verify(&component).await,
            Err(VoiceError::Corrupt(_))
        ));
        assert_eq!(
            installer.verification_hashes.load(Ordering::Relaxed),
            3,
            "a different expectation rehashes and failures are never memoized"
        );
        component.sha256 = format!("{:x}", Sha256::digest(b"good"));
        installer.verify(&component).await.unwrap();
        assert_eq!(installer.verification_hashes.load(Ordering::Relaxed), 4);
    }

    #[tokio::test]
    async fn downloaded_replacement_invalidates_verification_even_with_preserved_metadata() {
        use std::sync::atomic::Ordering;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let directory = tempfile::tempdir().unwrap();
        let installer = ComponentInstaller::new(
            directory.path().to_owned(),
            "http://127.0.0.1:1",
            "test",
            "test",
            |_| {},
        );
        let path = directory.path().join("models/model");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"good").unwrap();
        let component = ManagedComponent {
            kind: "model:fast".into(),
            id: "model".into(),
            target: None,
            size_bytes: 4,
            sha256: format!("{:x}", Sha256::digest(b"good")),
            path,
        };
        installer.publish(component.clone()).await.unwrap();
        installer.verify(&component).await.unwrap();
        let modified = std::fs::metadata(&component.path)
            .unwrap()
            .modified()
            .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/model", listener.local_addr().unwrap());
        let server = cairn_common::task::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            let mut received = 0;
            while !request[..received].ends_with(b"\r\n\r\n") {
                assert!(
                    received < request.len(),
                    "request header exceeds fixture buffer"
                );
                let count = socket.read(&mut request[received..]).await.unwrap();
                assert_ne!(
                    count, 0,
                    "connection closed before request header completed"
                );
                received += count;
            }
            socket
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 4\r\nconnection: close\r\n\r\nevil")
                .await
                .unwrap();
        });
        let artifact = ModelArtifact {
            model: VoiceModel::Fast,
            file_name: "model",
            url: Box::leak(url.into_boxed_str()),
            size_bytes: 4,
            sha256: Box::leak(format!("{:x}", Sha256::digest(b"evil")).into_boxed_str()),
        };
        let replacement = installer.install_model(&artifact).await.unwrap();
        server.await.unwrap();
        filetime::set_file_mtime(
            &component.path,
            filetime::FileTime::from_system_time(modified),
        )
        .unwrap();
        assert!(
            matches!(
                installer.verify(&component).await,
                Err(VoiceError::Corrupt(_))
            ),
            "publication must discard a success even if metadata is preserved"
        );
        installer.verify(&replacement).await.unwrap();
        installer.verify(&replacement).await.unwrap();
        assert_eq!(installer.verification_hashes.load(Ordering::Relaxed), 3);
        installer.remove_managed().await.unwrap();
        assert!(installer.verified.lock().await.is_empty());
        assert!(!component.path.exists());
    }

    #[tokio::test]
    async fn streaming_hash_covers_multiple_buffers_and_tail() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("model");
        let bytes: Vec<u8> = (0..(3 * 64 * 1024 + 17)).map(|n| (n % 251) as u8).collect();
        std::fs::write(&path, &bytes).unwrap();
        assert_eq!(
            hash_file(&path).await.unwrap(),
            format!("{:x}", Sha256::digest(&bytes))
        );
        std::fs::write(&path, []).unwrap();
        assert_eq!(
            hash_file(&path).await.unwrap(),
            format!("{:x}", Sha256::digest([]))
        );
    }

    #[test]
    fn checksum_parser_requires_exact_asset_and_format() {
        let digest = "a".repeat(64);
        assert_eq!(
            parse_checksum(format!("{digest}  engine\n").as_bytes(), "engine").unwrap(),
            digest
        );
        assert!(parse_checksum(format!("{digest} engine\n").as_bytes(), "engine").is_err());
        assert!(parse_checksum(format!("{digest}  other\n").as_bytes(), "engine").is_err());
    }

    fn recording_sink() -> (EventSink, Arc<std::sync::Mutex<Vec<InstallEvent>>>) {
        let recorded = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = recorded.clone();
        let events: EventSink = Arc::new(move |event| sink.lock().unwrap().push(event));
        (events, recorded)
    }

    fn operation_id(event: &InstallEvent) -> &str {
        match event {
            InstallEvent::Started { operation_id, .. }
            | InstallEvent::Progress { operation_id, .. }
            | InstallEvent::Finished { operation_id, .. } => operation_id,
        }
    }

    fn stream_download(events: &EventSink, total: u64, chunks: u64) {
        let mut reporter = DownloadReporter::started(events, "model:fast", Some(total));
        let mut downloaded = 0;
        for _ in 0..chunks {
            downloaded += total / chunks;
            reporter.advanced(downloaded);
        }
        reporter.finished(total);
    }

    #[test]
    fn progress_reports_on_a_whole_percent_or_the_time_step() {
        let total = Some(100_000);
        assert!(!should_report(999, 0, total, Duration::ZERO));
        assert!(should_report(1_000, 0, total, Duration::ZERO));
        assert!(should_report(1, 0, total, PROGRESS_INTERVAL));
        assert!(!should_report(9_000_000, 0, None, Duration::ZERO));
        assert!(should_report(1, 0, None, PROGRESS_INTERVAL));
    }

    #[test]
    fn one_download_carries_one_fresh_operation_id_from_start_to_finish() {
        let (events, recorded) = recording_sink();
        stream_download(&events, 1_000_000, 500);
        let first = recorded.lock().unwrap().clone();
        recorded.lock().unwrap().clear();
        stream_download(&events, 1_000_000, 500);
        let second = recorded.lock().unwrap().clone();

        let id = operation_id(&first[0]).to_owned();
        assert!(matches!(first[0], InstallEvent::Started { .. }));
        assert!(first.iter().all(|event| operation_id(event) == id));
        assert!(matches!(
            first.last().expect("a download finishes"),
            InstallEvent::Finished { .. }
        ));
        assert_ne!(
            operation_id(&second[0]),
            id,
            "a second download is its own operation"
        );
    }

    #[test]
    fn a_large_download_reports_percent_steps_rather_than_chunks() {
        let total = 547 * 1024 * 1024;
        let (events, recorded) = recording_sink();
        stream_download(&events, total, 60_000);
        let recorded = recorded.lock().unwrap();

        let progress: Vec<_> = recorded
            .iter()
            .filter_map(|event| match event {
                InstallEvent::Progress {
                    downloaded_bytes, ..
                } => Some(*downloaded_bytes),
                _ => None,
            })
            .collect();
        assert!(
            (100..=400).contains(&progress.len()),
            "expected roughly one report per percent, got {}",
            progress.len()
        );
        assert_eq!(progress.last(), Some(&total));
    }

    #[test]
    fn the_identity_probe_tolerates_fields_it_does_not_read() {
        let info: DistributionInfo = serde_json::from_str(
            r#"{"name":"cairn-voice","version":"1.2.3","protocolVersion":1,"future":true,
                "parakeet":{"commit":"abc","ggmlCommit":"def","patches":[],"device":"metal"}}"#,
        )
        .expect("unknown fields are ignored");
        assert!(
            info.parakeet.is_some(),
            "Parakeet provenance means the engine runs Realtime"
        );
    }

    #[test]
    fn managed_paths_cannot_escape_root() {
        let root = Path::new("/managed");
        assert!(ensure_managed_path(root, Path::new("/managed/models/model.bin")).is_ok());
        assert!(ensure_managed_path(root, Path::new("/tmp/model.bin")).is_err());
        assert!(ensure_managed_path(root, Path::new("/managed/../tmp/model.bin")).is_err());
    }

    #[tokio::test]
    async fn replacing_an_engine_removes_only_the_superseded_binary() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let installer = ComponentInstaller::new(
            root.to_path_buf(),
            "http://127.0.0.1:1",
            "1.2.3",
            "test-build",
            |_| {},
        );
        let old_path = root.join("voice/engine/cairn-voice-v1.2.2-test");
        let new_path = root.join("voice/engine/cairn-voice-v1.2.3-test");
        let model_path = root.join("models/model-fast");
        let realtime_path = root.join("models/model-realtime.gguf");
        tokio::fs::create_dir_all(old_path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::create_dir_all(model_path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&old_path, b"old").await.unwrap();
        tokio::fs::write(&new_path, b"new").await.unwrap();
        tokio::fs::write(&model_path, b"model").await.unwrap();
        tokio::fs::write(&realtime_path, b"gguf").await.unwrap();
        let old_engine = ManagedComponent {
            kind: "engine".into(),
            id: "cairn-voice-v1.2.2-test".into(),
            target: Some("test".into()),
            size_bytes: 3,
            sha256: format!("{:x}", Sha256::digest(b"old")),
            path: old_path.clone(),
        };
        let model = ManagedComponent {
            kind: "model:fast".into(),
            id: "model-fast".into(),
            target: None,
            size_bytes: 5,
            sha256: format!("{:x}", Sha256::digest(b"model")),
            path: model_path.clone(),
        };
        let realtime = ManagedComponent {
            kind: "model:realtime".into(),
            id: "model-realtime.gguf".into(),
            target: None,
            size_bytes: 4,
            sha256: format!("{:x}", Sha256::digest(b"gguf")),
            path: realtime_path.clone(),
        };
        installer.publish(old_engine.clone()).await.unwrap();
        installer.publish(model.clone()).await.unwrap();
        installer.publish(realtime.clone()).await.unwrap();
        let current_engine = ManagedComponent {
            kind: "engine".into(),
            id: "cairn-voice-v1.2.3-test".into(),
            target: Some("test".into()),
            size_bytes: 3,
            sha256: format!("{:x}", Sha256::digest(b"new")),
            path: new_path.clone(),
        };

        installer.publish(current_engine.clone()).await.unwrap();
        remove_superseded_engine(root, &old_engine, &current_engine.path)
            .await
            .unwrap();

        assert!(!old_path.exists());
        assert!(new_path.exists());
        assert!(model_path.exists());
        assert!(
            realtime_path.exists(),
            "an engine refresh never touches models"
        );
        let manifest = installer.manifest().await.unwrap();
        assert!(manifest
            .components
            .iter()
            .any(|component| component.id == realtime.id));
        assert!(manifest
            .components
            .iter()
            .any(|component| component.id == current_engine.id));
        assert!(manifest
            .components
            .iter()
            .any(|component| component.id == model.id));
    }

    #[tokio::test]
    async fn installing_a_verified_model_again_makes_no_request() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let bytes = b"a verified model";
        let sha256: &'static str =
            Box::leak(format!("{:x}", Sha256::digest(bytes)).into_boxed_str());
        let artifact = ModelArtifact {
            model: super::super::VoiceModel::Fast,
            file_name: "model-fast.bin",
            url: "http://127.0.0.1:1/model-fast.bin",
            size_bytes: bytes.len() as u64,
            sha256,
        };
        let path = root.join("models").join(artifact.file_name);
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&path, bytes).await.unwrap();
        let (events, recorded) = recording_sink();
        let installer = ComponentInstaller::new(
            root.to_path_buf(),
            "http://127.0.0.1:1",
            "1.2.3",
            "test-build",
            move |event| events(event),
        );
        installer
            .publish(ManagedComponent {
                kind: "model:fast".into(),
                id: artifact.file_name.into(),
                target: None,
                size_bytes: artifact.size_bytes,
                sha256: sha256.into(),
                path: path.clone(),
            })
            .await
            .unwrap();

        let reinstalled = installer
            .install_model(&artifact)
            .await
            .expect("a verified model installs without a request");
        assert_eq!(reinstalled.path, path);
        assert!(recorded.lock().unwrap().is_empty(), "no download started");

        tokio::fs::write(&path, b"a corrupted model").await.unwrap();
        let error = installer
            .install_model(&artifact)
            .await
            .expect_err("a model that no longer verifies is downloaded again");
        assert!(
            matches!(&error, VoiceError::Install(message) if message.starts_with("download failed")),
            "{error}"
        );
    }

    #[tokio::test]
    async fn a_download_that_stops_receiving_data_fails_as_stalled() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        cairn_common::task::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buffer = [0_u8; 1024];
            let _ = socket.read(&mut buffer).await;
            let _ = socket
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 16\r\n\r\nfour")
                .await;
            tokio::time::sleep(Duration::from_secs(60)).await;
            drop(socket);
        });
        let directory = tempfile::tempdir().unwrap();
        let artifact = ModelArtifact {
            model: super::super::VoiceModel::Fast,
            file_name: "model-fast.bin",
            url: Box::leak(format!("http://{address}/model-fast.bin").into_boxed_str()),
            size_bytes: 16,
            sha256: Box::leak(
                format!("{:x}", Sha256::digest(b"sixteen bytes!!!")).into_boxed_str(),
            ),
        };
        let mut installer = ComponentInstaller::new(
            directory.path().to_path_buf(),
            "http://127.0.0.1:1",
            "1.2.3",
            "test-build",
            |_| {},
        );
        installer.stall_timeout = Duration::from_millis(200);

        let error =
            tokio::time::timeout(Duration::from_secs(10), installer.install_model(&artifact))
                .await
                .expect("the stall bound ends the download")
                .expect_err("a stalled download does not install");
        assert!(
            matches!(&error, VoiceError::Install(message) if message.starts_with("download stalled")),
            "{error}"
        );
        assert!(!directory
            .path()
            .join("models")
            .join(artifact.file_name)
            .exists());
    }

    #[test]
    fn the_handoff_file_is_the_shape_the_self_rebuild_writes() {
        let handoff: LocalEngineHandoff = serde_json::from_str(
            r#"{"buildId":"content-v2:0123456789abcdef0123456789abcdef","asset":"cairn-voice-v1.2.3-aarch64-apple-darwin"}"#,
        )
        .expect("the self-rebuild's handoff parses");
        assert_eq!(
            handoff.build_id,
            "content-v2:0123456789abcdef0123456789abcdef"
        );
        assert_eq!(handoff.asset, "cairn-voice-v1.2.3-aarch64-apple-darwin");
    }

    #[cfg(unix)]
    mod handoff {
        use super::*;
        use std::os::unix::fs::PermissionsExt;

        const VERSION: &str = "1.2.3";
        const THIS_RUNNER: &str = "content-v2:this-runner";

        fn engine_script(name: &str, version: &str, status: i32, marker: &str) -> Vec<u8> {
            format!(
                "#!/bin/sh\n# {marker}\nif [ \"$1\" = '--distribution-info' ]; then\n  printf '{{\"name\":\"{name}\",\"version\":\"{version}\",\"protocolVersion\":{PROTOCOL_VERSION}}}\\n'\n  exit {status}\nfi\nexit 0\n"
            )
            .into_bytes()
        }

        fn counting_engine(log: &Path, parakeet: bool) -> Vec<u8> {
            let provenance = if parakeet {
                r#","parakeet":{"commit":"c","ggmlCommit":"g","patches":[],"device":"cpu"}"#
            } else {
                ""
            };
            format!(
                "#!/bin/sh\nif [ \"$1\" = '--distribution-info' ]; then\n  echo probed >> '{log}'\n  printf '{{\"name\":\"cairn-voice\",\"version\":\"{VERSION}\",\"protocolVersion\":{PROTOCOL_VERSION}{provenance}}}\\n'\n  exit 0\nfi\nexit 0\n",
                log = log.display()
            )
            .into_bytes()
        }

        fn probes(log: &Path) -> usize {
            std::fs::read_to_string(log)
                .unwrap_or_default()
                .lines()
                .count()
        }

        fn component(
            kind: &str,
            path: PathBuf,
            bytes: &[u8],
            target: Option<&str>,
        ) -> ManagedComponent {
            ManagedComponent {
                kind: kind.into(),
                id: path.file_name().unwrap().to_string_lossy().into_owned(),
                target: target.map(str::to_owned),
                size_bytes: bytes.len() as u64,
                sha256: format!("{:x}", Sha256::digest(bytes)),
                path,
            }
        }

        struct Fixture {
            directory: tempfile::TempDir,
            installer: ComponentInstaller,
            target: &'static str,
            asset: String,
        }

        impl Fixture {
            async fn new() -> Fixture {
                let directory = tempfile::tempdir().unwrap();
                let root = directory.path();
                let target = crate::voice::catalog::TEST_TARGET;
                let asset = engine_asset_name(VERSION, target);
                let installer = ComponentInstaller::new(
                    root.to_path_buf(),
                    "http://127.0.0.1:1",
                    VERSION,
                    THIS_RUNNER,
                    |_| {},
                );
                let engine_path = root.join("voice/engine").join(&asset);
                std::fs::create_dir_all(engine_path.parent().unwrap()).unwrap();
                let published = engine_script("cairn-voice", VERSION, 0, "published");
                std::fs::write(&engine_path, &published).unwrap();
                std::fs::set_permissions(&engine_path, std::fs::Permissions::from_mode(0o755))
                    .unwrap();
                let model_path = root.join("models/model-fast");
                std::fs::create_dir_all(model_path.parent().unwrap()).unwrap();
                std::fs::write(&model_path, b"model").unwrap();
                let engine = component("engine", engine_path, &published, Some(target));
                let model = component("model:fast", model_path, b"model", None);
                installer.publish(engine).await.unwrap();
                installer.publish(model).await.unwrap();
                Fixture {
                    directory,
                    installer,
                    target,
                    asset,
                }
            }

            fn handoff_dir(&self) -> PathBuf {
                self.directory.path().join("voice/local-engine")
            }

            fn hand_off(&self, build_id: &str, engine: &[u8], checksum_of: &[u8]) {
                let dir = self.handoff_dir();
                std::fs::create_dir_all(&dir).unwrap();
                std::fs::write(dir.join(&self.asset), engine).unwrap();
                std::fs::write(
                    dir.join(format!("{}.sha256", self.asset)),
                    format!("{:x}  {}\n", Sha256::digest(checksum_of), self.asset),
                )
                .unwrap();
                std::fs::write(
                    dir.join(HANDOFF_FILE),
                    serde_json::json!({ "buildId": build_id, "asset": self.asset }).to_string(),
                )
                .unwrap();
            }
        }

        #[tokio::test]
        async fn an_engine_installed_before_capabilities_were_read_is_probed_once() {
            let fixture = Fixture::new().await;
            let root = fixture.directory.path();
            let log = root.join("probes.log");
            let path = root.join("voice/engine/hand-installed");
            let bytes = counting_engine(&log, false);
            std::fs::write(&path, &bytes).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            let engine = component("engine", path, &bytes, Some(fixture.target));

            for _ in 0..3 {
                let capabilities = fixture
                    .installer
                    .engine_capabilities(&engine)
                    .await
                    .unwrap();
                assert!(
                    !capabilities.realtime,
                    "no Parakeet provenance, no Realtime"
                );
            }
            assert_eq!(probes(&log), 1, "one probe per engine build");
        }

        #[tokio::test]
        async fn a_published_engine_answers_from_its_install_probe() {
            let fixture = Fixture::new().await;
            let log = fixture.directory.path().join("probes.log");
            let engine = counting_engine(&log, true);
            fixture.hand_off(THIS_RUNNER, &engine, &engine);

            let installed = fixture
                .installer
                .install_engine(fixture.target)
                .await
                .expect("the handed-off engine is adopted");
            let capabilities = fixture
                .installer
                .engine_capabilities(&installed)
                .await
                .unwrap();

            assert!(capabilities.realtime);
            assert_eq!(probes(&log), 1, "the install probe is the only probe");
        }
    }
}
