use super::commands::dispatch;
use super::{VoiceError, VoiceResult, VoiceService, VoiceServiceHandle};
use cairn_platform::services::emitter::EventEmitter;
use serde_json::Value;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

type Open = dyn Fn() -> VoiceResult<VoiceService> + Send + Sync;

enum State {
    Unclaimed,
    Running(VoiceService),
    Closed,
}

struct Inner {
    open: Box<Open>,
    state: Mutex<State>,
}

#[derive(Clone)]
pub struct VoiceHost(Arc<Inner>);

impl VoiceHost {
    pub fn new(
        data_dir: PathBuf,
        app_version: impl Into<String>,
        build_identity: impl Into<String>,
        emitter: Arc<dyn EventEmitter>,
    ) -> Self {
        let (app_version, build_identity) = (app_version.into(), build_identity.into());
        Self::opening(move || {
            VoiceService::new(
                data_dir.clone(),
                app_version.clone(),
                build_identity.clone(),
                emitter.clone(),
            )
        })
    }

    pub(crate) fn opening(
        open: impl Fn() -> VoiceResult<VoiceService> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(Inner {
            open: Box::new(open),
            state: Mutex::new(State::Unclaimed),
        }))
    }

    pub fn start(&self) {
        if let Err(error) = self.handle() {
            log::warn!("Voice did not start and will be tried again on its next use: {error}");
        }
    }

    pub fn handle(&self) -> VoiceResult<VoiceServiceHandle> {
        let mut state = self.0.state.lock().expect("voice host mutex poisoned");
        match &*state {
            State::Running(service) => Ok(service.handle()),
            State::Closed => Err(VoiceError::Transport(
                "voice service is shutting down".into(),
            )),
            State::Unclaimed => {
                let service = (self.0.open)()?;
                service.start_background_refresh();
                let handle = service.handle();
                *state = State::Running(service);
                Ok(handle)
            }
        }
    }

    pub async fn invoke(&self, command: &str, args: &Value) -> VoiceResult<Value> {
        let voice = self.handle()?;
        tokio::select! {
            result = dispatch(&voice, command, args) => result,
            () = voice.until_shutdown() => Err(VoiceError::Transport(
                "voice service is shutting down".into(),
            )),
        }
    }

    pub fn begin_shutdown(&self) {
        let mut state = self.0.state.lock().expect("voice host mutex poisoned");
        match &*state {
            State::Running(service) => service.begin_shutdown(),
            State::Unclaimed => *state = State::Closed,
            State::Closed => {}
        }
    }

    pub async fn shutdown(&self) {
        let state = std::mem::replace(
            &mut *self.0.state.lock().expect("voice host mutex poisoned"),
            State::Closed,
        );
        if let State::Running(service) = state {
            service.shutdown().await;
        }
    }
}
