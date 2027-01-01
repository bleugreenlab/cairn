use super::installer::EngineCapabilities;
use super::owner::{self, OwnerLock};
use super::{
    current_target, model_catalog, ComponentInstaller, ComponentState, DictationMode, EngineState,
    InstallEvent, ManagedComponent, ModelPurpose, ProtocolCommand, ProtocolEvent, Transcript,
    VoiceError, VoiceEvent, VoiceFailure, VoiceModel, VoiceProcess, VoiceResult, VoiceStatus,
};
use cairn_platform::services::emitter::EventEmitter;
use serde_json::Value;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{watch, Mutex, Notify, Semaphore};
use uuid::Uuid;

const RELEASE_BASE: &str = "https://github.com/bleugreenlab/cairn/releases/download";
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
pub const VOICE_EVENT_NAME: &str = "voice-event";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
enum StreamState {
    #[default]
    Idle,
    Open(String),
    Closing(String),
}

async fn engine_component_state(
    installer: &ComponentInstaller,
    target: Option<&str>,
    components: &[super::ManagedComponent],
) -> ComponentState {
    let Some(component) = components
        .iter()
        .find(|component| component.kind == "engine")
    else {
        return ComponentState::Missing;
    };
    let Some(target) = target else {
        return ComponentState::Incompatible;
    };
    if !installer.engine_is_current(component, target) {
        return ComponentState::Incompatible;
    }
    match installer.verify(component).await {
        Ok(()) => ComponentState::Installed,
        Err(_) => ComponentState::Corrupt,
    }
}

impl StreamState {
    fn is_idle(&self) -> bool {
        matches!(self, StreamState::Idle)
    }

    fn names(&self, stream_id: &str) -> bool {
        match self {
            StreamState::Open(id) | StreamState::Closing(id) => id == stream_id,
            StreamState::Idle => false,
        }
    }
}

struct VoiceServiceInner {
    installer: ComponentInstaller,
    config_dir: PathBuf,
    app_version: String,
    target: Option<&'static str>,
    engine_override: Option<PathBuf>,
    enabled: AtomicBool,
    preferred_file_model: Mutex<VoiceModel>,
    preferred_dictation_model: Mutex<VoiceModel>,
    dictation_mode: Mutex<DictationMode>,
    input_device_id: Mutex<Option<String>>,
    loaded_model: Mutex<Option<VoiceModel>>,
    stream_state: Mutex<StreamState>,
    shutting_down: watch::Sender<bool>,
    process: Mutex<Option<VoiceProcess>>,
    file_transcription_cancellations: Mutex<HashMap<String, Arc<Notify>>>,
    stream_feed_admission: Arc<Semaphore>,
    engine_state: Mutex<EngineState>,
    engine_failure: Mutex<Option<VoiceFailure>>,
    restart_attempts: AtomicU32,
    emitter: Arc<dyn EventEmitter>,
    // WHY: declared last and held here rather than by the service, so the home stays claimed until
    // the engine and the last work in flight are gone.
    _owner: OwnerLock,
}

#[derive(Clone)]
pub struct VoiceServiceHandle(Arc<VoiceServiceInner>);

pub struct VoiceService {
    handle: VoiceServiceHandle,
}

impl VoiceService {
    pub fn new(
        data_dir: PathBuf,
        app_version: impl Into<String>,
        build_identity: impl Into<String>,
        emitter: Arc<dyn EventEmitter>,
    ) -> VoiceResult<Self> {
        let engine_override = cfg!(debug_assertions)
            .then(|| std::env::var_os("CAIRN_VOICE_ENGINE_PATH").map(PathBuf::from))
            .flatten();
        Self::with_engine(
            data_dir,
            app_version,
            build_identity,
            emitter,
            RELEASE_BASE,
            current_target(),
            engine_override,
        )
    }

    fn with_engine(
        data_dir: PathBuf,
        app_version: impl Into<String>,
        build_identity: impl Into<String>,
        emitter: Arc<dyn EventEmitter>,
        release_base: &str,
        target: Option<&'static str>,
        engine_override: Option<PathBuf>,
    ) -> VoiceResult<Self> {
        let owner = owner::claim(&data_dir)?;
        let app_version = app_version.into();
        let preferences = cairn_config::settings::load_voice_preferences(&data_dir);
        let install_emitter = emitter.clone();
        let installer = ComponentInstaller::new(
            data_dir.clone(),
            release_base,
            app_version.clone(),
            build_identity,
            move |event| {
                let event = match event {
                    InstallEvent::Started {
                        operation_id,
                        component,
                        total_bytes,
                    } => VoiceEvent::DownloadStarted {
                        operation_id,
                        component,
                        total_bytes,
                    },
                    InstallEvent::Progress {
                        operation_id,
                        component,
                        downloaded_bytes,
                        total_bytes,
                    } => VoiceEvent::DownloadProgress {
                        operation_id,
                        component,
                        downloaded_bytes,
                        total_bytes,
                    },
                    InstallEvent::Finished {
                        operation_id,
                        component,
                    } => VoiceEvent::DownloadFinished {
                        operation_id,
                        component,
                    },
                };
                emit_voice_event(install_emitter.as_ref(), event);
            },
        );
        Ok(Self {
            handle: VoiceServiceHandle(Arc::new(VoiceServiceInner {
                installer,
                config_dir: data_dir,
                app_version,
                target,
                engine_override,
                enabled: AtomicBool::new(preferences.enabled),
                preferred_file_model: Mutex::new(preferences.preferred_file_model),
                preferred_dictation_model: Mutex::new(preferences.preferred_dictation_model),
                dictation_mode: Mutex::new(preferences.dictation_mode),
                input_device_id: Mutex::new(preferences.input_device_id),
                loaded_model: Mutex::new(None),
                stream_state: Mutex::new(StreamState::Idle),
                shutting_down: watch::Sender::new(false),
                process: Mutex::new(None),
                file_transcription_cancellations: Mutex::new(HashMap::new()),
                stream_feed_admission: Arc::new(Semaphore::new(8)),
                engine_state: Mutex::new(EngineState::Stopped),
                engine_failure: Mutex::new(None),
                restart_attempts: AtomicU32::new(0),
                emitter,
                _owner: owner,
            })),
        })
    }

    pub fn handle(&self) -> VoiceServiceHandle {
        self.handle.clone()
    }

    pub fn start_background_refresh(&self) {
        if !self.handle.0.enabled.load(Ordering::Acquire) {
            return;
        }
        let voice = self.handle.clone();
        cairn_common::task::spawn(async move {
            tokio::select! {
                () = async {
                    voice.refresh_engine().await;
                    voice.warm_dictation_model().await;
                } => {}
                () = voice.until_shutdown() => {}
            }
        });
    }

    pub fn begin_shutdown(&self) {
        self.handle.begin_shutdown();
    }

    pub async fn shutdown(self) {
        self.begin_shutdown();
        let _ = self.handle.stop_process().await;
    }
}

impl VoiceServiceHandle {
    async fn refresh_engine(&self) {
        if self.0.engine_override.is_some() {
            return;
        }
        let Some(target) = self.0.target else {
            return;
        };
        let stale = match self.0.installer.manifest().await {
            Ok(manifest) => manifest
                .components
                .iter()
                .find(|component| component.kind == "engine")
                .is_some_and(|component| !self.0.installer.engine_is_current(component, target)),
            Err(error) => {
                log::warn!("Could not inspect voice engine during startup: {error}");
                return;
            }
        };
        if stale || self.0.installer.local_engine_pending().await {
            if let Err(error) = self.install_engine(target).await {
                log::warn!("Could not refresh voice engine during startup: {error}");
            }
        }
    }

    async fn install_engine(&self, target: &str) -> VoiceResult<ManagedComponent> {
        let result = self.0.installer.install_engine(target).await;
        let failure = result.as_ref().err().map(|error| VoiceFailure {
            code: error.code().into(),
            message: error.to_string(),
        });
        let changed = {
            let mut recorded = self.0.engine_failure.lock().await;
            let changed = *recorded != failure;
            recorded.clone_from(&failure);
            changed
        };
        if changed {
            emit_voice_event(
                self.0.emitter.as_ref(),
                VoiceEvent::EngineChanged {
                    state: self.0.engine_state.lock().await.clone(),
                    detail: failure.map(|failure| failure.message),
                },
            );
        }
        result
    }

    pub fn prewarm_dictation(&self) {
        let voice = self.clone();
        cairn_common::task::spawn(async move {
            tokio::select! {
                _ = voice.warm_dictation_model() => {}
                () = voice.until_shutdown() => {}
            }
        });
    }

    async fn warm_dictation_model(&self) -> bool {
        if self.is_shutting_down() || !self.0.enabled.load(Ordering::Acquire) {
            return false;
        }
        if !self
            .can_load_without_installing(self.preferred_dictation_model().await)
            .await
        {
            return false;
        }
        let Ok(guard) = self.0.process.try_lock() else {
            return false;
        };
        {
            let cancellations = self.0.file_transcription_cancellations.lock().await;
            if !cancellations.is_empty() || !self.0.stream_state.lock().await.is_idle() {
                return false;
            }
        }
        let model = self.preferred_dictation_model().await;
        let result = self.load_into(guard, model).await.map(drop);
        self.invalidate_on_transport(&result).await;
        if let Err(error) = &result {
            log::warn!("Could not pre-warm the dictation model: {error}");
        }
        result.is_ok()
    }

    async fn can_load_without_installing(&self, model: VoiceModel) -> bool {
        let Ok(manifest) = self.0.installer.manifest().await else {
            return false;
        };
        if find_component(&manifest.components, model_kind(model)).is_err() {
            return false;
        }
        if self.0.engine_override.is_some() {
            return true;
        }
        let Some(target) = self.0.target else {
            return false;
        };
        find_component(&manifest.components, "engine")
            .is_ok_and(|engine| self.0.installer.engine_is_current(engine, target))
    }

    pub async fn set_dictation_mode(&self, mode: DictationMode) -> VoiceResult<VoiceStatus> {
        let mut preferences = self
            .preferences(self.0.enabled.load(Ordering::Acquire))
            .await;
        preferences.dictation_mode = mode;
        self.persist_preferences(preferences)?;
        *self.0.dictation_mode.lock().await = mode;
        self.status().await
    }

    pub async fn set_input_device(&self, device_id: Option<String>) -> VoiceResult<VoiceStatus> {
        let mut preferences = self
            .preferences(self.0.enabled.load(Ordering::Acquire))
            .await;
        preferences.input_device_id = device_id.clone();
        self.persist_preferences(preferences)?;
        *self.0.input_device_id.lock().await = device_id;
        self.status().await
    }

    pub async fn preferred_file_model(&self) -> VoiceModel {
        *self.0.preferred_file_model.lock().await
    }

    pub async fn preferred_dictation_model(&self) -> VoiceModel {
        *self.0.preferred_dictation_model.lock().await
    }
    pub fn begin_shutdown(&self) {
        self.0.shutting_down.send_replace(true);
    }

    fn is_shutting_down(&self) -> bool {
        *self.0.shutting_down.borrow()
    }

    pub(crate) async fn until_shutdown(&self) {
        let mut shutting_down = self.0.shutting_down.subscribe();
        let _ = shutting_down.wait_for(|begun| *begun).await;
    }

    pub async fn status(&self) -> VoiceResult<VoiceStatus> {
        let manifest = self.0.installer.manifest().await?;
        let (engine, capabilities, probe_failure) = if let Some(path) = &self.0.engine_override {
            match super::installer::probe_engine(path, &self.0.app_version).await {
                Ok(capabilities) => (ComponentState::Installed, Some(capabilities), None),
                Err(error) => (
                    ComponentState::Incompatible,
                    None,
                    Some(VoiceFailure {
                        code: error.code().into(),
                        message: error.to_string(),
                    }),
                ),
            }
        } else {
            let state =
                engine_component_state(&self.0.installer, self.0.target, &manifest.components)
                    .await;
            let capabilities = match find_component(&manifest.components, "engine") {
                Ok(component) if state == ComponentState::Installed => {
                    self.0.installer.engine_capabilities(component).await.ok()
                }
                _ => None,
            };
            (state, capabilities, None)
        };
        let engine_failure = if engine == ComponentState::Installed {
            None
        } else if probe_failure.is_some() {
            probe_failure
        } else {
            self.0.engine_failure.lock().await.clone()
        };
        let fast_model =
            component_state(&self.0.installer, &manifest.components, "model:fast").await;
        let accurate_model =
            component_state(&self.0.installer, &manifest.components, "model:accurate").await;
        let realtime_model = if capabilities.is_some_and(|capabilities| !capabilities.realtime) {
            ComponentState::Incompatible
        } else {
            component_state(&self.0.installer, &manifest.components, "model:realtime").await
        };
        Ok(VoiceStatus {
            supported: self.0.target.is_some(),
            enabled: self.0.enabled.load(Ordering::Acquire),
            engine,
            engine_state: self.0.engine_state.lock().await.clone(),
            fast_model,
            accurate_model,
            realtime_model,
            preferred_file_model: *self.0.preferred_file_model.lock().await,
            preferred_dictation_model: *self.0.preferred_dictation_model.lock().await,
            dictation_mode: *self.0.dictation_mode.lock().await,
            input_device_id: self.0.input_device_id.lock().await.clone(),
            engine_failure,
        })
    }

    pub async fn enable(&self) -> VoiceResult<VoiceStatus> {
        self.ensure_available()?;
        let target = self.0.target.ok_or(VoiceError::UnsupportedTarget)?;
        if let Some(path) = &self.0.engine_override {
            super::installer::probe_engine(path, &self.0.app_version).await?;
        } else {
            self.install_engine(target).await?;
        }
        if !self.preferred_models_installed().await {
            self.0.installer.install_model(&model_catalog()[0]).await?;
        }
        self.persist_preferences(self.preferences(true).await)?;
        self.0.enabled.store(true, Ordering::Release);
        self.prewarm_dictation();
        self.status().await
    }

    async fn preferred_models_installed(&self) -> bool {
        let Ok(manifest) = self.0.installer.manifest().await else {
            return false;
        };
        let dictation = self.preferred_dictation_model().await;
        let file = self.preferred_file_model().await;
        let mut preferred = vec![dictation];
        if file != dictation {
            preferred.push(file);
        }
        for model in preferred {
            let Ok(component) = find_component(&manifest.components, model_kind(model)) else {
                return false;
            };
            if self.0.installer.verify(component).await.is_err() {
                return false;
            }
        }
        true
    }

    pub async fn set_preferred_model(
        &self,
        purpose: ModelPurpose,
        model: VoiceModel,
    ) -> VoiceResult<VoiceStatus> {
        let manifest = self.0.installer.manifest().await?;
        self.0
            .installer
            .verify(find_component(&manifest.components, model_kind(model))?)
            .await?;
        self.admit_on_current_engine(model).await?;
        let mut preferences = self
            .preferences(self.0.enabled.load(Ordering::Acquire))
            .await;
        match purpose {
            ModelPurpose::File => preferences.preferred_file_model = model,
            ModelPurpose::Dictation => preferences.preferred_dictation_model = model,
        }
        self.persist_preferences(preferences)?;
        match purpose {
            ModelPurpose::File => *self.0.preferred_file_model.lock().await = model,
            ModelPurpose::Dictation => {
                let previous =
                    std::mem::replace(&mut *self.0.preferred_dictation_model.lock().await, model);
                if previous != model {
                    self.prewarm_dictation();
                }
            }
        }
        self.status().await
    }

    async fn current_engine_capabilities(&self) -> VoiceResult<Option<EngineCapabilities>> {
        if let Some(path) = &self.0.engine_override {
            return super::installer::probe_engine(path, &self.0.app_version)
                .await
                .map(Some);
        }
        let Some(target) = self.0.target else {
            return Ok(None);
        };
        let manifest = self.0.installer.manifest().await?;
        let Ok(engine) = find_component(&manifest.components, "engine") else {
            return Ok(None);
        };
        if !self.0.installer.engine_is_current(engine, target) {
            return Ok(None);
        }
        self.0.installer.engine_capabilities(engine).await.map(Some)
    }

    async fn admit_on_current_engine(&self, model: VoiceModel) -> VoiceResult<()> {
        if model != VoiceModel::Realtime {
            return Ok(());
        }
        match self.current_engine_capabilities().await? {
            Some(capabilities) => capabilities.admit(model),
            None => Ok(()),
        }
    }

    pub async fn download_model(&self, model: VoiceModel) -> VoiceResult<VoiceStatus> {
        self.ensure_available()?;
        let artifact = model_catalog()
            .iter()
            .find(|entry| entry.model == model)
            .ok_or_else(|| VoiceError::InvalidInput("unknown voice model".into()))?;
        self.0.installer.install_model(artifact).await?;
        self.status().await
    }

    pub async fn disable(&self) -> VoiceResult<VoiceStatus> {
        self.persist_preferences(self.preferences(false).await)?;
        self.0.enabled.store(false, Ordering::Release);
        self.stop_process().await?;
        self.status().await
    }

    pub async fn remove(&self) -> VoiceResult<VoiceStatus> {
        self.disable().await?;
        self.0.installer.remove_managed().await?;
        *self.0.engine_failure.lock().await = None;
        self.status().await
    }

    pub async fn transcribe_file(
        &self,
        path: &Path,
        model: VoiceModel,
        request_id: Option<String>,
    ) -> VoiceResult<Transcript> {
        let request_id = request_id.unwrap_or_else(|| Uuid::new_v4().to_string());
        let cancellation = Arc::new(Notify::new());
        {
            // WHY: A queued file request can keep dictation off the engine long enough for its bounded audio buffer to discard speech.
            let mut cancellations = self.0.file_transcription_cancellations.lock().await;
            if !self.0.stream_state.lock().await.is_idle() {
                return Err(VoiceError::Busy);
            }
            cancellations.insert(request_id.clone(), cancellation.clone());
        }
        let active = Arc::new(AtomicBool::new(false));
        let active_request = active.clone();
        *self.0.engine_state.lock().await = EngineState::Busy;
        emit_voice_event(
            self.0.emitter.as_ref(),
            VoiceEvent::EngineChanged {
                state: EngineState::Busy,
                detail: None,
            },
        );
        let request = async {
            let process = self.process_for(model).await?;
            active_request.store(true, Ordering::Release);
            process
                .request(
                    &ProtocolCommand::TranscribeFile {
                        request_id: request_id.clone(),
                        path: path.to_string_lossy().into_owned(),
                        options: Value::Object(Default::default()),
                    },
                    &request_id,
                )
                .await
        };
        let result = tokio::select! {
            result = request => result,
            () = cancellation.notified() => {
                if active.load(Ordering::Acquire) {
                    self.0.process.lock().await.take();
                    *self.0.loaded_model.lock().await = None;
                }
                Err(VoiceError::Request {
                    code: "cancelled".into(),
                    message: "file transcription was cancelled".into(),
                })
            }
        };
        self.0
            .file_transcription_cancellations
            .lock()
            .await
            .remove(&request_id);
        self.invalidate_on_transport(&result).await;
        let process_restarts = matches!(result, Err(VoiceError::Transport(_)))
            || matches!(result, Err(VoiceError::Request { ref code, .. }) if code == "cancelled");
        let final_state = if process_restarts {
            EngineState::Restarting
        } else {
            EngineState::Ready
        };
        *self.0.engine_state.lock().await = final_state.clone();
        emit_voice_event(
            self.0.emitter.as_ref(),
            VoiceEvent::EngineChanged {
                state: final_state,
                detail: None,
            },
        );
        result
    }

    pub async fn cancel_file_transcription(&self, request_id: &str) {
        if let Some(cancellation) = self
            .0
            .file_transcription_cancellations
            .lock()
            .await
            .get(request_id)
            .cloned()
        {
            cancellation.notify_one();
        }
    }

    pub async fn stream_start(&self) -> VoiceResult<String> {
        let stream_id = Uuid::new_v4().to_string();
        let stale = {
            let cancellations = self.0.file_transcription_cancellations.lock().await;
            if !cancellations.is_empty() {
                return Err(VoiceError::Busy);
            }
            let mut state = self.0.stream_state.lock().await;
            match &*state {
                StreamState::Closing(_) => return Err(VoiceError::Busy),
                StreamState::Open(open) => {
                    let stale = open.clone();
                    *state = StreamState::Open(stream_id.clone());
                    Some(stale)
                }
                StreamState::Idle => {
                    *state = StreamState::Open(stream_id.clone());
                    None
                }
            }
        };
        if let Some(stale) = stale {
            let _ = self.end_stream(stale).await;
        }

        let model = self.preferred_dictation_model().await;
        let request_id = Uuid::new_v4().to_string();
        let result = async {
            let process = self.process_for(model).await?;
            let outcome = process
                .command(
                    &ProtocolCommand::BeginStream {
                        request_id: request_id.clone(),
                        stream_id: stream_id.clone(),
                        options: Value::Object(Default::default()),
                    },
                    &request_id,
                )
                .await;
            drop(process);
            outcome
        }
        .await;
        self.invalidate_on_transport(&result).await;
        if let Err(error) = result {
            self.forget_stream(&stream_id).await;
            if matches!(&error, VoiceError::Request { code, .. } if code == "stream_already_active")
            {
                self.recycle_process().await;
            }
            return Err(error);
        }
        Ok(stream_id)
    }

    pub async fn stream_feed(&self, stream_id: String, data: String) -> VoiceResult<()> {
        let _permit = self
            .0
            .stream_feed_admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| VoiceError::Backpressure)?;
        let mut guard = self.0.process.lock().await;
        let process = guard.as_mut().ok_or(VoiceError::NotInstalled)?;
        let request_id = Uuid::new_v4().to_string();
        let result = process.feed_audio(request_id, stream_id, data).await;
        drop(guard);
        self.invalidate_on_transport(&result).await;
        result
    }

    pub async fn stream_finish(&self, stream_id: String) -> VoiceResult<Transcript> {
        self.end_stream(stream_id).await
    }

    pub async fn stream_cancel(&self, stream_id: String) -> VoiceResult<()> {
        self.end_stream(stream_id).await.map(|_| ())
    }

    async fn end_stream(&self, stream_id: String) -> VoiceResult<Transcript> {
        // WHY: Keep the stream in closing state until the engine answers so file work declines rather than queues behind the close.
        {
            let mut state = self.0.stream_state.lock().await;
            if matches!(&*state, StreamState::Open(open) if open == &stream_id) {
                *state = StreamState::Closing(stream_id.clone());
            }
        }

        let request_id = Uuid::new_v4().to_string();
        let mut guard = self.0.process.lock().await;
        let result = match guard.as_mut() {
            Some(process) => {
                process
                    .request(
                        &ProtocolCommand::EndStream {
                            request_id: request_id.clone(),
                            stream_id: stream_id.clone(),
                        },
                        &request_id,
                    )
                    .await
            }
            None => Err(VoiceError::NotInstalled),
        };
        drop(guard);
        self.invalidate_on_transport(&result).await;
        if result.is_err() {
            self.recycle_process().await;
        }
        self.forget_stream(&stream_id).await;
        result
    }

    async fn forget_stream(&self, stream_id: &str) {
        let mut state = self.0.stream_state.lock().await;
        if state.names(stream_id) {
            *state = StreamState::Idle;
        }
    }

    async fn recycle_process(&self) {
        self.0.process.lock().await.take();
        *self.0.loaded_model.lock().await = None;
        *self.0.stream_state.lock().await = StreamState::Idle;
        *self.0.engine_state.lock().await = EngineState::Restarting;
    }

    fn ensure_available(&self) -> VoiceResult<()> {
        if self.is_shutting_down() {
            return Err(VoiceError::Transport(
                "voice service is shutting down".into(),
            ));
        }
        Ok(())
    }

    async fn preferences(&self, enabled: bool) -> super::VoicePreferences {
        super::VoicePreferences {
            enabled,
            preferred_file_model: *self.0.preferred_file_model.lock().await,
            preferred_dictation_model: *self.0.preferred_dictation_model.lock().await,
            dictation_mode: *self.0.dictation_mode.lock().await,
            input_device_id: self.0.input_device_id.lock().await.clone(),
        }
    }

    fn persist_preferences(&self, preferences: super::VoicePreferences) -> VoiceResult<()> {
        cairn_config::settings::set_voice_preferences(&self.0.config_dir, &preferences)
            .map_err(VoiceError::Install)
    }

    async fn process_for(
        &self,
        model: VoiceModel,
    ) -> VoiceResult<tokio::sync::MappedMutexGuard<'_, VoiceProcess>> {
        let guard = self.0.process.lock().await;
        self.load_into(guard, model).await
    }

    async fn load_into<'a>(
        &'a self,
        mut guard: tokio::sync::MutexGuard<'a, Option<VoiceProcess>>,
        model: VoiceModel,
    ) -> VoiceResult<tokio::sync::MappedMutexGuard<'a, VoiceProcess>> {
        self.ensure_available()?;
        if !self.0.enabled.load(Ordering::Acquire) {
            return Err(VoiceError::NotInstalled);
        }
        let process_crashed = match guard.as_ref() {
            Some(process) => !process.is_running().await,
            None => false,
        };
        if process_crashed {
            guard.take();
            *self.0.loaded_model.lock().await = None;
            *self.0.stream_state.lock().await = StreamState::Idle;
            *self.0.engine_state.lock().await = EngineState::Restarting;
            let attempt = self
                .0
                .restart_attempts
                .fetch_add(1, Ordering::AcqRel)
                .min(4);
            tokio::time::sleep(std::time::Duration::from_millis(100 * (1_u64 << attempt))).await;
        }
        let adopt_handoff =
            self.0.engine_override.is_none() && self.0.installer.local_engine_pending().await;
        if adopt_handoff && guard.is_some() {
            guard.take();
            *self.0.loaded_model.lock().await = None;
        }
        if guard.is_none() {
            let manifest = self.0.installer.manifest().await?;
            let engine_path = if let Some(path) = &self.0.engine_override {
                super::installer::probe_engine(path, &self.0.app_version)
                    .await?
                    .admit(model)?;
                path.clone()
            } else {
                let target = self.0.target.ok_or(VoiceError::UnsupportedTarget)?;
                let engine = find_component(&manifest.components, "engine")?;
                let engine = if !adopt_handoff && self.0.installer.engine_is_current(engine, target)
                {
                    engine.clone()
                } else {
                    self.install_engine(target).await?
                };
                self.0.installer.verify(&engine).await?;
                if model == VoiceModel::Realtime {
                    self.0
                        .installer
                        .engine_capabilities(&engine)
                        .await?
                        .admit(model)?;
                }
                engine.path
            };
            let model_component = find_component(&manifest.components, model_kind(model))?;
            self.0.installer.verify(model_component).await?;
            *self.0.engine_state.lock().await = EngineState::Starting;
            let emitter = self.0.emitter.clone();
            let started = async {
                let process =
                    VoiceProcess::spawn(&engine_path, self.0.app_version.clone(), move |event| {
                        forward_protocol_event(emitter.as_ref(), event);
                    })
                    .await?;
                process
                    .load_model(Uuid::new_v4().to_string(), &model_component.path)
                    .await?;
                VoiceResult::Ok(process)
            }
            .await;
            let process = match started {
                Ok(process) => process,
                Err(error) => {
                    *self.0.engine_state.lock().await = EngineState::Failed;
                    emit_voice_event(
                        self.0.emitter.as_ref(),
                        VoiceEvent::EngineChanged {
                            state: EngineState::Failed,
                            detail: Some(error.to_string()),
                        },
                    );
                    return Err(error);
                }
            };
            *self.0.engine_state.lock().await = EngineState::Ready;
            emit_voice_event(
                self.0.emitter.as_ref(),
                VoiceEvent::EngineChanged {
                    state: EngineState::Ready,
                    detail: None,
                },
            );
            *guard = Some(process);
            self.0.restart_attempts.store(0, Ordering::Release);
            *self.0.loaded_model.lock().await = Some(model);
        } else if *self.0.loaded_model.lock().await != Some(model) {
            self.admit_on_current_engine(model).await?;
            let manifest = self.0.installer.manifest().await?;
            let component = find_component(&manifest.components, model_kind(model))?;
            self.0.installer.verify(component).await?;
            guard
                .as_mut()
                .expect("checked above")
                .load_model(Uuid::new_v4().to_string(), &component.path)
                .await?;
            *self.0.loaded_model.lock().await = Some(model);
        }
        Ok(tokio::sync::MutexGuard::map(guard, |process| {
            process.as_mut().expect("voice process initialized above")
        }))
    }

    async fn invalidate_on_transport<T>(&self, result: &VoiceResult<T>) {
        if matches!(result, Err(VoiceError::Transport(_))) {
            self.recycle_process().await;
        }
    }

    async fn stop_process(&self) -> VoiceResult<()> {
        let deadline = tokio::time::Instant::now() + SHUTDOWN_TIMEOUT;
        let process = tokio::time::timeout_at(deadline, self.0.process.lock())
            .await
            .map_err(|_| {
                VoiceError::Transport("timed out acquiring voice process for shutdown".into())
            })?
            .take();
        if let Ok(mut loaded_model) = self.0.loaded_model.try_lock() {
            *loaded_model = None;
        }
        if let Ok(mut stream_state) = self.0.stream_state.try_lock() {
            *stream_state = StreamState::Idle;
        }
        if let Some(process) = process {
            process.shutdown_until(deadline).await?;
        }
        if let Ok(mut engine_state) = self.0.engine_state.try_lock() {
            *engine_state = EngineState::Stopped;
        }
        Ok(())
    }
}

fn model_kind(model: VoiceModel) -> &'static str {
    match model {
        VoiceModel::Fast => "model:fast",
        VoiceModel::Accurate => "model:accurate",
        VoiceModel::Realtime => "model:realtime",
    }
}

fn find_component<'a>(
    components: &'a [super::ManagedComponent],
    kind: &str,
) -> VoiceResult<&'a super::ManagedComponent> {
    components
        .iter()
        .find(|component| component.kind == kind)
        .ok_or(VoiceError::NotInstalled)
}

async fn component_state(
    installer: &ComponentInstaller,
    components: &[super::ManagedComponent],
    kind: &str,
) -> ComponentState {
    let Some(component) = components.iter().find(|component| component.kind == kind) else {
        return ComponentState::Missing;
    };
    match installer.verify(component).await {
        Ok(()) => ComponentState::Installed,
        Err(_) => ComponentState::Corrupt,
    }
}

fn emit_voice_event(emitter: &dyn EventEmitter, event: VoiceEvent) {
    if let Ok(payload) = serde_json::to_value(event) {
        let _ = emitter.emit(VOICE_EVENT_NAME, payload);
    }
}

fn forward_protocol_event(emitter: &dyn EventEmitter, event: ProtocolEvent) {
    match event {
        ProtocolEvent::Progress {
            request_id,
            stage,
            progress,
        } => emit_voice_event(
            emitter,
            VoiceEvent::TranscriptionProgress {
                request_id,
                stage,
                progress,
            },
        ),
        ProtocolEvent::Segment {
            request_id,
            index,
            start_ms,
            end_ms,
            text,
            ..
        } => emit_voice_event(
            emitter,
            VoiceEvent::Segment {
                request_id,
                segment: super::Segment {
                    index,
                    start_ms,
                    end_ms,
                    text,
                },
            },
        ),
        ProtocolEvent::Partial {
            stream_id,
            revision,
            window_start_ms,
            window_end_ms,
            text,
            ..
        } => emit_voice_event(
            emitter,
            VoiceEvent::Partial(super::StreamPartial {
                stream_id,
                revision,
                window_start_ms,
                window_end_ms,
                text,
            }),
        ),
        _ => {}
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::super::catalog::TEST_TARGET;
    use super::*;
    use cairn_platform::services::emitter::CapturingEmitter;
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::PermissionsExt;

    const APP_VERSION: &str = "0.0.0-test";
    const BUILD_IDENTITY: &str = "content-v2:test-build";
    const OFFLINE_RELEASES: &str = "http://127.0.0.1:1";

    fn write_stale_install(root: &Path) -> Vec<super::super::ManagedComponent> {
        let target = TEST_TARGET;
        let make_component = |kind: &str, id: &str, bytes: &[u8]| {
            let path = root.join(id);
            std::fs::write(&path, bytes).unwrap();
            super::super::ManagedComponent {
                kind: kind.into(),
                id: id.into(),
                target: (kind == "engine").then(|| target.into()),
                size_bytes: bytes.len() as u64,
                sha256: format!("{:x}", Sha256::digest(bytes)),
                path,
            }
        };
        let components = vec![
            make_component(
                "engine",
                &super::super::engine_asset_name("0.0.0-older", target),
                b"old engine",
            ),
            make_component("model:fast", "model-fast", b"unchanged model"),
            make_component("model:realtime", "model-realtime", b"unchanged gguf"),
        ];
        std::fs::write(
            root.join("voice-components.json"),
            serde_json::to_vec(&super::super::ManagedManifest {
                components: components.clone(),
            })
            .unwrap(),
        )
        .unwrap();
        components
    }

    async fn unpublished_release_server() -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let requested = Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = requested.clone();
        cairn_common::task::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut request = Vec::new();
                let mut buffer = [0_u8; 1024];
                while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                    match socket.read(&mut buffer).await {
                        Ok(0) | Err(_) => break,
                        Ok(read) => request.extend_from_slice(&buffer[..read]),
                    }
                }
                if let Some(path) = String::from_utf8_lossy(&request).split_whitespace().nth(1) {
                    log.lock().unwrap().push(path.to_owned());
                }
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                    )
                    .await;
                let _ = socket.shutdown().await;
            }
        });
        (format!("http://{address}"), requested)
    }

    #[tokio::test]
    async fn status_detects_changed_models_and_removal_after_memoized_success() {
        for same_size in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let components = write_stale_install(directory.path());
            let service = VoiceService::with_engine(
                directory.path().to_owned(),
                APP_VERSION,
                BUILD_IDENTITY,
                Arc::new(CapturingEmitter::new()),
                OFFLINE_RELEASES,
                Some(TEST_TARGET),
                None,
            )
            .unwrap();
            let voice = service.handle();
            assert_eq!(
                voice.status().await.unwrap().fast_model,
                ComponentState::Installed
            );
            assert_eq!(
                voice.status().await.unwrap().fast_model,
                ComponentState::Installed
            );
            let model = components.iter().find(|c| c.kind == "model:fast").unwrap();
            let modified = std::fs::metadata(&model.path).unwrap().modified().unwrap();
            let size = if same_size {
                model.size_bytes as usize
            } else {
                1
            };
            std::fs::write(&model.path, vec![b'x'; size]).unwrap();
            let modified = if same_size {
                modified + Duration::from_secs(2)
            } else {
                modified
            };
            filetime::set_file_mtime(&model.path, filetime::FileTime::from_system_time(modified))
                .unwrap();
            assert_eq!(
                voice.status().await.unwrap().fast_model,
                ComponentState::Corrupt
            );
            voice.0.installer.remove_managed().await.unwrap();
            let status = voice.status().await.unwrap();
            assert_eq!(status.fast_model, ComponentState::Missing);
            assert_eq!(status.realtime_model, ComponentState::Missing);
            assert_eq!(status.engine, ComponentState::Missing);
        }
    }

    #[tokio::test]
    async fn missing_engine_override_reports_probe_failure() {
        let directory = tempfile::tempdir().unwrap();
        let missing = directory.path().join("missing-voice-engine");
        let error = super::super::installer::probe_engine(&missing, APP_VERSION)
            .await
            .unwrap_err();
        let harness = Harness::start(directory, Default::default(), Some(missing));
        let status = harness.voice().status().await.unwrap();

        assert_eq!(status.engine, ComponentState::Incompatible);
        let failure = status
            .engine_failure
            .expect("the probe's error reaches status");
        assert_eq!(failure.code, "install_failed");
        assert_eq!(failure.message, error.to_string());
    }

    #[tokio::test]
    async fn a_target_without_an_engine_is_unsupported_and_refuses_enable() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        write_stale_install(root);
        let (release_base, requested) = unpublished_release_server().await;
        let service = VoiceService::with_engine(
            root.to_path_buf(),
            APP_VERSION,
            BUILD_IDENTITY,
            Arc::new(CapturingEmitter::new()),
            &release_base,
            None,
            None,
        )
        .unwrap();
        let voice = service.handle();

        voice.refresh_engine().await;
        let status = voice.status().await.unwrap();
        assert!(!status.supported);
        assert_eq!(status.engine, ComponentState::Incompatible);

        let error = voice
            .enable()
            .await
            .expect_err("Enable has no engine to install");
        assert!(matches!(error, VoiceError::UnsupportedTarget), "{error:?}");
        assert!(
            requested.lock().unwrap().is_empty(),
            "nothing asks the release server for an engine: {:?}",
            requested.lock().unwrap()
        );
        assert!(!voice.status().await.unwrap().enabled);
    }

    const PREAMBLE: &str = r#"#!/bin/sh
LOG='@LOG@'
if [ "$1" = '--distribution-info' ]; then
  printf '{"name":"cairn-voice","version":"@VERSION@","protocolVersion":@PROTOCOL@@PARAKEET@}\n'
  exit 0
fi
printf '{"type":"hello","protocolVersion":@PROTOCOL@,"engineVersion":"@VERSION@"}\n'
while IFS= read -r command; do
  printf '%s\n' "$command" >> "$LOG"
  id=$(printf '%s' "$command" | sed -n 's/.*"requestId":"\([^"]*\)".*/\1/p')
  case "$command" in
    *'"type":"loadModel"'*)
      if [ -e "$LOG.slow-load" ]; then sleep 1; fi
      printf '{"type":"ready","requestId":"%s","model":{"path":"m","sizeBytes":1,"multilingual":true,"modelType":"test"}}\n' "$id" ;;
@SCRIPT@
  esac
done
: > "$LOG.ended"
"#;

    const COOPERATIVE: &str = r#"    *'"type":"beginStream"'*)
      printf '{"type":"accepted","requestId":"%s"}\n' "$id" ;;
    *'"type":"endStream"'*)
      printf '{"type":"done","requestId":"%s","text":"","segments":[],"audioDurationMs":0}\n' "$id" ;;
    *'"type":"transcribeFile"'*)
      printf '{"type":"done","requestId":"%s","text":"a file","segments":[],"audioDurationMs":1}\n' "$id" ;;"#;

    const PARAKEET_PROVENANCE: &str =
        r#","parakeet":{"commit":"test","ggmlCommit":"test","patches":[],"device":"cpu"}"#;

    fn engine_script(log: &Path, script: &str) -> String {
        engine_script_reporting(log, script, "")
    }

    fn engine_script_reporting(log: &Path, script: &str, provenance: &str) -> String {
        PREAMBLE
            .replace("@LOG@", &log.display().to_string())
            .replace("@VERSION@", APP_VERSION)
            .replace("@PROTOCOL@", &crate::PROTOCOL_VERSION.to_string())
            .replace("@PARAKEET@", provenance)
            .replace("@SCRIPT@", script)
    }

    fn scripted_engine(root: &Path, script: &str, provenance: &str) -> PathBuf {
        let executable = root.join("fake-voice-engine");
        std::fs::write(
            &executable,
            engine_script_reporting(&root.join("commands.log"), script, provenance),
        )
        .unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
        executable
    }

    fn manifest(root: &Path) -> Value {
        std::fs::create_dir_all(root.join("models")).unwrap();
        let components: Vec<Value> = ["model:fast", "model:accurate"]
            .iter()
            .map(|kind| {
                let id = kind.replace(':', "-");
                let path = root.join("models").join(&id);
                std::fs::write(&path, kind.as_bytes()).unwrap();
                serde_json::json!({
                    "kind": kind,
                    "id": id,
                    "target": Value::Null,
                    "sizeBytes": kind.len(),
                    "sha256": format!("{:x}", Sha256::digest(kind.as_bytes())),
                    "path": path,
                })
            })
            .collect();
        serde_json::json!({ "components": components })
    }

    struct Harness {
        directory: tempfile::TempDir,
        service: VoiceService,
    }

    impl Harness {
        fn new(script: &str) -> Harness {
            Harness::with_preferences(
                script,
                super::super::VoicePreferences {
                    enabled: true,
                    ..Default::default()
                },
            )
        }

        fn with_preferences(script: &str, preferences: super::super::VoicePreferences) -> Harness {
            Harness::reporting(script, preferences, "")
        }

        fn parakeet(script: &str) -> Harness {
            Harness::reporting(
                script,
                super::super::VoicePreferences {
                    enabled: true,
                    ..Default::default()
                },
                PARAKEET_PROVENANCE,
            )
        }

        fn reporting(
            script: &str,
            preferences: super::super::VoicePreferences,
            provenance: &str,
        ) -> Harness {
            let directory = tempfile::tempdir().unwrap();
            let root = directory.path().to_path_buf();
            let engine = scripted_engine(&root, script, provenance);
            std::fs::write(
                root.join("voice-components.json"),
                serde_json::to_vec(&manifest(&root)).unwrap(),
            )
            .unwrap();
            Self::start(directory, preferences, Some(engine))
        }

        fn managed(script: &str) -> Harness {
            let directory = tempfile::tempdir().unwrap();
            let root = directory.path().to_path_buf();
            let target = TEST_TARGET;
            let asset = super::super::engine_asset_name(APP_VERSION, target);
            let engine_path = root.join("voice/engine").join(&asset);
            std::fs::create_dir_all(engine_path.parent().unwrap()).unwrap();
            let body = engine_script(&root.join("commands.log"), script);
            std::fs::write(&engine_path, &body).unwrap();
            std::fs::set_permissions(&engine_path, std::fs::Permissions::from_mode(0o755)).unwrap();
            let mut manifest = manifest(&root);
            manifest["components"]
                .as_array_mut()
                .unwrap()
                .push(serde_json::json!({
                    "kind": "engine",
                    "id": asset,
                    "target": target,
                    "sizeBytes": body.len(),
                    "sha256": format!("{:x}", Sha256::digest(body.as_bytes())),
                    "path": engine_path,
                }));
            std::fs::write(
                root.join("voice-components.json"),
                serde_json::to_vec(&manifest).unwrap(),
            )
            .unwrap();
            Self::start(
                directory,
                super::super::VoicePreferences {
                    enabled: true,
                    ..Default::default()
                },
                None,
            )
        }

        fn start(
            directory: tempfile::TempDir,
            preferences: super::super::VoicePreferences,
            engine_override: Option<PathBuf>,
        ) -> Harness {
            let root = directory.path().to_path_buf();
            std::fs::write(
                cairn_config::settings::get_settings_path(&root),
                serde_yaml::to_string(&serde_json::json!({ "voice": preferences })).unwrap(),
            )
            .unwrap();
            Harness {
                service: VoiceService::with_engine(
                    root,
                    APP_VERSION,
                    BUILD_IDENTITY,
                    Arc::new(CapturingEmitter::new()),
                    OFFLINE_RELEASES,
                    Some(TEST_TARGET),
                    engine_override,
                )
                .unwrap(),
                directory,
            }
        }

        fn voice(&self) -> VoiceServiceHandle {
            self.service.handle()
        }

        fn install_realtime(&self) {
            let root = self.directory.path();
            let manifest_path = root.join("voice-components.json");
            let mut manifest: Value =
                serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
            let bytes = b"model:realtime";
            let path = root.join("models/model-realtime");
            std::fs::write(&path, bytes).unwrap();
            manifest["components"]
                .as_array_mut()
                .unwrap()
                .push(serde_json::json!({
                    "kind": "model:realtime",
                    "id": "model-realtime",
                    "target": Value::Null,
                    "sizeBytes": bytes.len(),
                    "sha256": format!("{:x}", Sha256::digest(bytes)),
                    "path": path,
                }));
            std::fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        }

        fn commands(&self) -> Vec<String> {
            std::fs::read_to_string(self.directory.path().join("commands.log"))
                .unwrap_or_default()
                .lines()
                .map(str::to_string)
                .collect()
        }

        fn count_command(&self, kind: &str) -> usize {
            self.commands()
                .iter()
                .filter(|line| line.contains(&format!("\"type\":\"{kind}\"")))
                .count()
        }

        fn loads(&self) -> Vec<String> {
            self.commands()
                .into_iter()
                .filter(|line| line.contains("\"type\":\"loadModel\""))
                .map(|line| {
                    ["model-fast", "model-accurate", "model-realtime"]
                        .into_iter()
                        .find(|model| line.contains(model))
                        .unwrap_or("unknown")
                        .to_string()
                })
                .collect()
        }

        fn slow_loads(&self) {
            std::fs::write(self.directory.path().join("commands.log.slow-load"), b"").unwrap();
        }

        async fn wait_for_loads(&self, count: usize) {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
            while self.loads().len() < count {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "expected {count} model loads, saw {:?}",
                    self.loads()
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }

        fn last_command(&self, kind: &str) -> String {
            self.commands()
                .into_iter()
                .rev()
                .find(|line| line.contains(&format!("\"type\":\"{kind}\"")))
                .unwrap_or_else(|| panic!("no {kind} command was sent"))
        }
    }

    fn open_with_fake_engine(root: &Path) -> VoiceResult<VoiceService> {
        VoiceService::with_engine(
            root.to_path_buf(),
            APP_VERSION,
            BUILD_IDENTITY,
            Arc::new(CapturingEmitter::new()),
            OFFLINE_RELEASES,
            Some(TEST_TARGET),
            Some(root.join("fake-voice-engine")),
        )
    }

    fn host_on(root: &Path) -> crate::VoiceHost {
        let root = root.to_path_buf();
        crate::VoiceHost::opening(move || open_with_fake_engine(&root))
    }

    async fn appears(path: &Path) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        while !path.exists() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "{} never appeared",
                path.display()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[tokio::test]
    async fn a_second_host_waits_for_the_first_to_end_and_then_takes_over() {
        let harness = Harness::new(COOPERATIVE);
        let root = harness.directory.path();
        let (first, second) = (harness.voice(), host_on(root));
        first.stream_start().await.expect("session opens");

        let args = serde_json::json!({});
        let refused = second.invoke("voice_status", &args).await.unwrap_err();
        assert!(matches!(refused, VoiceError::InUse), "{refused:?}");

        let Harness { service, directory } = harness;
        service.shutdown().await;
        assert!(
            directory.path().join("commands.log.ended").exists(),
            "shutdown returns only once the engine has exited"
        );
        let refused = second.invoke("voice_status", &args).await.unwrap_err();
        assert!(
            matches!(refused, VoiceError::InUse),
            "work still holding the first service keeps the home: {refused:?}"
        );

        drop(first);
        let status = second.invoke("voice_status", &args).await.unwrap();
        assert_eq!(status["enabled"], true);
        second.shutdown().await;
        assert!(second.invoke("voice_status", &args).await.is_err());
    }

    #[tokio::test]
    async fn shutdown_ends_work_in_flight_and_frees_the_home() {
        let harness = Harness::new(COOPERATIVE);
        harness.slow_loads();
        let Harness { service, directory } = harness;
        drop(service);
        let host = host_on(directory.path());
        let starting = {
            let host = host.clone();
            cairn_common::task::spawn(async move {
                host.invoke("voice_stream_start", &serde_json::json!({}))
                    .await
            })
        };
        appears(&directory.path().join("commands.log")).await;

        host.shutdown().await;
        let ended = starting.await.unwrap();
        assert!(matches!(ended, Err(VoiceError::Transport(_))), "{ended:?}");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while let Err(error) = open_with_fake_engine(directory.path()) {
            assert!(tokio::time::Instant::now() < deadline, "{error}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[tokio::test]
    async fn a_killed_host_takes_its_engine_with_it() {
        const HOME: &str = "CAIRN_VOICE_TEST_KILLED_HOST";
        if let Some(root) = std::env::var_os(HOME).map(PathBuf::from) {
            let service = open_with_fake_engine(&root).unwrap();
            service.handle().stream_start().await.unwrap();
            std::fs::write(root.join("dictating"), b"").unwrap();
            let _ = std::io::stdin().read_line(&mut String::new());
            return;
        }

        let Harness { service, directory } = Harness::new(COOPERATIVE);
        drop(service);
        let root = directory.path();
        let mut host = cairn_common::spawn::tokio_command(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "service::tests::a_killed_host_takes_its_engine_with_it",
            ])
            .env(HOME, root)
            .stdin(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        appears(&root.join("dictating")).await;
        assert!(matches!(
            open_with_fake_engine(root),
            Err(VoiceError::InUse)
        ));

        host.kill().await.unwrap();
        appears(&root.join("commands.log.ended")).await;
        assert!(open_with_fake_engine(root).is_ok());
    }

    #[tokio::test]
    async fn a_live_session_opens_with_the_model_dictation_is_set_to() {
        let harness = Harness::new(COOPERATIVE);
        let voice = harness.voice();

        let first = voice.stream_start().await.expect("session opens");
        voice.stream_finish(first).await.expect("session closes");
        assert!(
            harness.last_command("loadModel").contains("model-fast"),
            "dictation defaults to Fast: {:?}",
            harness.last_command("loadModel")
        );

        voice
            .set_preferred_model(ModelPurpose::Dictation, VoiceModel::Accurate)
            .await
            .expect("the preference is accepted");
        let second = voice.stream_start().await.expect("session opens");
        voice.stream_finish(second).await.expect("session closes");

        assert!(
            harness.last_command("loadModel").contains("model-accurate"),
            "the next session must open on the chosen model: {:?}",
            harness.last_command("loadModel")
        );
        assert_eq!(
            voice.preferred_file_model().await,
            VoiceModel::Fast,
            "choosing a dictation model must not move the file setting"
        );
    }

    #[tokio::test]
    async fn an_engine_without_parakeet_reports_realtime_incompatible_and_refuses_it() {
        let harness = Harness::new(COOPERATIVE);
        harness.install_realtime();
        let voice = harness.voice();

        let status = voice.status().await.unwrap();
        assert_eq!(status.engine, ComponentState::Installed);
        assert_eq!(status.realtime_model, ComponentState::Incompatible);
        assert_eq!(status.fast_model, ComponentState::Installed);

        let error = voice
            .set_preferred_model(ModelPurpose::Dictation, VoiceModel::Realtime)
            .await
            .expect_err("Realtime cannot be chosen on this engine");
        assert_eq!(error.code(), "realtime_unsupported");
        assert_eq!(
            voice.preferred_dictation_model().await,
            VoiceModel::Fast,
            "a refused choice is not remembered"
        );
    }

    #[tokio::test]
    async fn a_saved_realtime_preference_on_an_engine_without_parakeet_never_loads() {
        let harness = Harness::with_preferences(
            COOPERATIVE,
            super::super::VoicePreferences {
                enabled: true,
                preferred_dictation_model: VoiceModel::Realtime,
                ..Default::default()
            },
        );
        harness.install_realtime();
        let voice = harness.voice();

        let error = voice
            .stream_start()
            .await
            .expect_err("dictation cannot open on Realtime here");
        assert_eq!(error.code(), "realtime_unsupported");
        assert_eq!(harness.count_command("loadModel"), 0);
    }

    #[tokio::test]
    async fn a_managed_engine_without_parakeet_refuses_a_swap_to_realtime() {
        let harness = Harness::managed(COOPERATIVE);
        harness.install_realtime();
        let voice = harness.voice();
        assert_eq!(
            voice.status().await.unwrap().realtime_model,
            ComponentState::Incompatible
        );

        let stream = voice.stream_start().await.expect("Fast still dictates");
        voice.stream_finish(stream).await.expect("session closes");
        let error = voice
            .transcribe_file(Path::new("/tmp/whatever.wav"), VoiceModel::Realtime, None)
            .await
            .expect_err("the running engine cannot swap to Realtime");
        assert_eq!(error.code(), "realtime_unsupported");
        assert_eq!(harness.loads(), ["model-fast"]);
    }

    #[tokio::test]
    async fn an_engine_with_parakeet_offers_and_loads_realtime() {
        let harness = Harness::parakeet(COOPERATIVE);
        harness.install_realtime();
        let voice = harness.voice();
        assert_eq!(
            voice.status().await.unwrap().realtime_model,
            ComponentState::Installed
        );

        voice
            .set_preferred_model(ModelPurpose::Dictation, VoiceModel::Realtime)
            .await
            .expect("Realtime can be chosen");
        let stream = voice.stream_start().await.expect("session opens");
        voice.stream_finish(stream).await.expect("session closes");
        assert_eq!(
            harness.loads().last().map(String::as_str),
            Some("model-realtime")
        );
    }

    #[tokio::test]
    async fn a_stream_nobody_closed_does_not_wedge_the_next_dictation() {
        let harness = Harness::new(COOPERATIVE);
        let voice = harness.voice();

        let abandoned = voice.stream_start().await.expect("first session opens");
        let replacement = voice.stream_start().await.expect("dictation still works");
        assert_ne!(abandoned, replacement);

        let commands = harness.commands();
        let closed = commands
            .iter()
            .position(|line| line.contains("endStream") && line.contains(&abandoned))
            .expect("the abandoned session must be closed");
        let reopened = commands
            .iter()
            .position(|line| line.contains("beginStream") && line.contains(&replacement))
            .expect("the replacement session must be opened");
        assert!(
            closed < reopened,
            "the stale session must be closed before the new one opens: {commands:?}"
        );
    }

    #[tokio::test]
    async fn a_stream_already_active_refusal_rebuilds_the_engine() {
        let harness = Harness::new(
            r#"    *'"type":"beginStream"'*)
      if [ -e "$LOG.refused" ]; then
        printf '{"type":"accepted","requestId":"%s"}\n' "$id"
      else
        : > "$LOG.refused"
        printf '{"type":"error","requestId":"%s","code":"stream_already_active","message":"a stream is already open"}\n' "$id"
      fi ;;"#,
        );
        let voice = harness.voice();

        let error = voice
            .stream_start()
            .await
            .expect_err("the engine refuses the first attempt");
        assert!(
            matches!(&error, VoiceError::Request { code, .. } if code == "stream_already_active"),
            "{error:?}"
        );
        voice
            .stream_start()
            .await
            .expect("the next attempt gets a clean engine");
    }

    #[tokio::test]
    async fn a_file_transcription_is_declined_while_dictation_is_live() {
        let harness = Harness::new(COOPERATIVE);
        let voice = harness.voice();
        let stream = voice.stream_start().await.expect("session opens");

        let error = voice
            .transcribe_file(Path::new("/tmp/whatever.wav"), VoiceModel::Fast, None)
            .await
            .expect_err("a file job must not run under a live session");
        assert!(matches!(error, VoiceError::Busy), "{error:?}");

        voice.stream_finish(stream).await.expect("session finishes");
        voice
            .transcribe_file(Path::new("/tmp/whatever.wav"), VoiceModel::Fast, None)
            .await
            .expect("the engine is free once the session is closed");
    }

    #[tokio::test]
    async fn dictation_is_declined_while_a_file_transcription_is_in_flight() {
        let harness = Harness::new(
            r#"    *'"type":"beginStream"'*)
      printf '{"type":"accepted","requestId":"%s"}\n' "$id" ;;
    *'"type":"endStream"'*)
      printf '{"type":"done","requestId":"%s","text":"","segments":[],"audioDurationMs":0}\n' "$id" ;;
    *'"type":"transcribeFile"'*)
      sleep 1
      printf '{"type":"done","requestId":"%s","text":"a file","segments":[],"audioDurationMs":1}\n' "$id" ;;"#,
        );
        let voice = harness.voice();

        let transcribing = {
            let voice = voice.clone();
            cairn_common::task::spawn(async move {
                voice
                    .transcribe_file(Path::new("/tmp/whatever.wav"), VoiceModel::Fast, None)
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;

        let error = voice
            .stream_start()
            .await
            .expect_err("dictation must decline rather than park behind the file");
        assert!(matches!(error, VoiceError::Busy), "{error:?}");

        transcribing.await.unwrap().expect("the file job completes");
        voice
            .stream_start()
            .await
            .expect("dictation works again once the engine is free");
    }

    #[tokio::test]
    async fn nothing_is_admitted_while_a_close_is_still_in_flight() {
        let harness = Harness::new(
            r#"    *'"type":"beginStream"'*)
      printf '{"type":"accepted","requestId":"%s"}\n' "$id" ;;
    *'"type":"endStream"'*)
      sleep 1
      printf '{"type":"done","requestId":"%s","text":"","segments":[],"audioDurationMs":0}\n' "$id" ;;
    *'"type":"transcribeFile"'*)
      printf '{"type":"done","requestId":"%s","text":"a file","segments":[],"audioDurationMs":1}\n' "$id" ;;"#,
        );
        let voice = harness.voice();
        let stream = voice.stream_start().await.expect("session opens");

        let closing = {
            let voice = voice.clone();
            cairn_common::task::spawn(async move { voice.stream_finish(stream).await })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;

        let file = voice
            .transcribe_file(Path::new("/tmp/whatever.wav"), VoiceModel::Fast, None)
            .await
            .expect_err("a file job must not be admitted mid-close");
        assert!(matches!(file, VoiceError::Busy), "{file:?}");
        let dictation = voice
            .stream_start()
            .await
            .expect_err("a session must not open onto an engine still closing one");
        assert!(matches!(dictation, VoiceError::Busy), "{dictation:?}");

        closing.await.unwrap().expect("the close completes");

        voice
            .transcribe_file(Path::new("/tmp/whatever.wav"), VoiceModel::Fast, None)
            .await
            .expect("the engine is free once the close lands");
    }

    fn dictating_with(model: VoiceModel) -> super::super::VoicePreferences {
        super::super::VoicePreferences {
            enabled: true,
            preferred_dictation_model: model,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn startup_warms_the_dictation_model_before_anyone_dictates() {
        let harness = Harness::with_preferences(COOPERATIVE, dictating_with(VoiceModel::Accurate));
        let voice = harness.voice();

        harness.service.start_background_refresh();
        harness.wait_for_loads(1).await;
        assert_eq!(
            harness.loads(),
            ["model-accurate"],
            "the warm-up loads the model dictation is set to, not the file one"
        );

        let stream = voice.stream_start().await.expect("session opens");
        voice.stream_finish(stream).await.expect("session closes");
        assert_eq!(
            harness.loads(),
            ["model-accurate"],
            "a dictation after the warm-up opens on the loaded model"
        );
    }

    #[tokio::test]
    async fn a_dictation_pressed_mid_warm_up_waits_on_the_same_load() {
        let harness = Harness::with_preferences(COOPERATIVE, dictating_with(VoiceModel::Accurate));
        harness.slow_loads();
        let voice = harness.voice();

        voice.prewarm_dictation();
        harness.wait_for_loads(1).await;
        let stream = voice
            .stream_start()
            .await
            .expect("the session opens once the load lands");
        voice.stream_finish(stream).await.expect("session closes");

        assert_eq!(
            harness.loads(),
            ["model-accurate"],
            "the session must reuse the warm-up's load, not start a second one"
        );
        let commands = harness.commands();
        let loaded = commands
            .iter()
            .position(|line| line.contains("\"type\":\"loadModel\""))
            .unwrap();
        let began = commands
            .iter()
            .position(|line| line.contains("\"type\":\"beginStream\""))
            .unwrap();
        assert!(loaded < began, "{commands:?}");
    }

    #[tokio::test]
    async fn a_warm_up_declines_while_a_file_transcription_owns_the_engine() {
        let harness = Harness::with_preferences(
            r#"    *'"type":"transcribeFile"'*)
      sleep 1
      printf '{"type":"done","requestId":"%s","text":"a file","segments":[],"audioDurationMs":1}\n' "$id" ;;"#,
            dictating_with(VoiceModel::Accurate),
        );
        let voice = harness.voice();
        let transcribing = {
            let voice = voice.clone();
            cairn_common::task::spawn(async move {
                voice
                    .transcribe_file(Path::new("/tmp/whatever.wav"), VoiceModel::Fast, None)
                    .await
            })
        };
        harness.wait_for_loads(1).await;

        let started = tokio::time::Instant::now();
        assert!(
            !voice.warm_dictation_model().await,
            "the warm-up must decline under a file job"
        );
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "declining must not wait for the file job"
        );

        transcribing.await.unwrap().expect("the file job completes");
        assert_eq!(harness.loads(), ["model-fast"]);
    }

    #[tokio::test]
    async fn a_warm_up_never_waits_for_an_engine_someone_else_holds() {
        let harness = Harness::new(COOPERATIVE);
        let voice = harness.voice();
        let held = voice.0.process.lock().await;

        let warmed = tokio::time::timeout(Duration::from_millis(500), voice.warm_dictation_model())
            .await
            .expect("the warm-up must decline, not queue");
        assert!(!warmed);
        drop(held);
        assert!(harness.loads().is_empty(), "{:?}", harness.loads());
    }

    #[tokio::test]
    async fn a_file_job_arriving_mid_warm_up_runs_after_the_load() {
        let harness = Harness::with_preferences(COOPERATIVE, dictating_with(VoiceModel::Accurate));
        harness.slow_loads();
        let voice = harness.voice();

        voice.prewarm_dictation();
        harness.wait_for_loads(1).await;
        voice
            .transcribe_file(Path::new("/tmp/whatever.wav"), VoiceModel::Fast, None)
            .await
            .expect("the file job runs once the warm-up's load lands");
        assert_eq!(harness.loads(), ["model-accurate", "model-fast"]);
    }

    #[tokio::test]
    async fn a_load_overtaken_by_disable_or_shutdown_spawns_nothing() {
        let harness = Harness::new(COOPERATIVE);
        let voice = harness.voice();

        let guard = voice.0.process.lock().await;
        voice.0.enabled.store(false, Ordering::Release);
        let disabled = voice.load_into(guard, VoiceModel::Fast).await.map(drop);
        assert!(
            matches!(disabled, Err(VoiceError::NotInstalled)),
            "{disabled:?}"
        );

        voice.0.enabled.store(true, Ordering::Release);
        let guard = voice.0.process.lock().await;
        voice.begin_shutdown();
        let shut_down = voice.load_into(guard, VoiceModel::Fast).await.map(drop);
        assert!(
            matches!(shut_down, Err(VoiceError::Transport(_))),
            "{shut_down:?}"
        );

        assert!(voice.0.process.lock().await.is_none());
        assert!(harness.commands().is_empty(), "{:?}", harness.commands());
    }

    #[tokio::test]
    async fn a_warm_up_declines_while_a_session_is_open() {
        let harness = Harness::new(COOPERATIVE);
        let voice = harness.voice();
        let stream = voice.stream_start().await.expect("session opens");

        assert!(!voice.warm_dictation_model().await);
        voice.stream_finish(stream).await.expect("session closes");
        assert_eq!(harness.loads(), ["model-fast"]);
    }

    #[tokio::test]
    async fn choosing_a_dictation_model_warms_it() {
        let harness = Harness::new(COOPERATIVE);
        let voice = harness.voice();
        assert!(voice.warm_dictation_model().await);
        assert_eq!(harness.loads(), ["model-fast"]);

        voice
            .set_preferred_model(ModelPurpose::Dictation, VoiceModel::Accurate)
            .await
            .expect("the preference is accepted");
        harness.wait_for_loads(2).await;
        assert_eq!(harness.loads(), ["model-fast", "model-accurate"]);

        let stream = voice.stream_start().await.expect("session opens");
        voice.stream_finish(stream).await.expect("session closes");
        assert_eq!(
            harness.loads(),
            ["model-fast", "model-accurate"],
            "the session opens on the model the change already warmed"
        );

        voice
            .set_preferred_model(ModelPurpose::Dictation, VoiceModel::Accurate)
            .await
            .unwrap();
        voice
            .set_preferred_model(ModelPurpose::File, VoiceModel::Fast)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(harness.loads(), ["model-fast", "model-accurate"]);
    }

    #[tokio::test]
    async fn a_disabled_voice_stays_cold() {
        let harness = Harness::with_preferences(
            COOPERATIVE,
            super::super::VoicePreferences {
                enabled: false,
                ..Default::default()
            },
        );

        harness.service.start_background_refresh();
        assert!(!harness.voice().warm_dictation_model().await);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(harness.commands().is_empty(), "{:?}", harness.commands());
    }

    #[tokio::test]
    async fn a_close_that_fails_recycles_the_engine_before_admitting_anyone() {
        let harness = Harness::new(
            r#"    *'"type":"beginStream"'*)
      printf '{"type":"accepted","requestId":"%s"}\n' "$id" ;;
    *'"type":"endStream"'*)
      printf '{"type":"error","requestId":"%s","code":"unknown_stream","message":"no such stream"}\n' "$id" ;;
    *'"type":"transcribeFile"'*)
      printf '{"type":"done","requestId":"%s","text":"a file","segments":[],"audioDurationMs":1}\n' "$id" ;;"#,
        );
        let voice = harness.voice();

        let stream = voice.stream_start().await.expect("session opens");
        let loads_before = harness.count_command("loadModel");
        voice
            .stream_finish(stream)
            .await
            .expect_err("the engine refuses the close");

        voice
            .transcribe_file(Path::new("/tmp/whatever.wav"), VoiceModel::Fast, None)
            .await
            .expect("a fresh engine serves the next request");
        assert!(
            harness.count_command("loadModel") > loads_before,
            "a failed close must recycle the process, not just drop the handle: {:?}",
            harness.commands()
        );
    }
}
