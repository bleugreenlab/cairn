mod clock;
mod emitter;
mod fs;
mod git;
pub mod host_network;
mod http;
mod process;
mod pty;
pub mod pty_osc;
pub mod sandbox;
pub mod shell_integration;
pub mod terminal_checkout;

pub use cairn_platform::clock::stamp;
pub use clock::{Clock, RealClock};
pub use emitter::EventEmitter;
pub use fs::{
    guarded_copy_file, guarded_copy_tree, guarded_resolve_file, guarded_tree_files, FileSystem,
    GuardedTreeFile, RealFileSystem, GUARDED_TREE_MAX_FILES, GUARDED_TREE_MAX_FILE_BYTES,
    GUARDED_TREE_MAX_TOTAL_BYTES,
};
pub use git::{GitClient, GitOutput, RealGitClient};
pub use http::{
    transport_kind, HttpClient, HttpConfig, HttpError, HttpMethod, HttpResponse, RealHttpClient,
    RedirectTarget, TransportKind,
};
pub use process::{
    ChildProcess, CommandOutput, KillOnDrop, ProcessSpawner, RealChildProcess, RealProcessSpawner,
    SpawnConfig,
};
pub use pty::{
    ensure_submitted_line, get_default_shell, scan_for_phrase, CommandState, LeaseTerminalBinding,
    NewOutput, OutputRing, PhraseScan, PortableTerminalChild, PtyComponents, PtyFactory, PtyPair,
    PtyResult, PtySession, PtyState, RealPtyFactory, RemoteTerminalChild, TerminalChild,
    TerminalOutputWatcher, MAX_BUFFER_SIZE, PHRASE_EXCERPT_MAX,
};
pub use pty_osc::{Osc133Event, Osc133Parser};
pub use sandbox::SandboxPolicy;
pub use shell_integration::{apply_shell_integration, integration_dir};

use std::sync::Arc;

#[derive(Clone)]
pub struct Services {
    pub process: Arc<dyn ProcessSpawner>,
    pub git: Arc<dyn GitClient>,
    pub http: Arc<dyn HttpClient>,
    pub emitter: Arc<dyn EventEmitter>,
    pub clock: Arc<dyn Clock>,
    pub fs: Arc<dyn FileSystem>,
    pub pty_factory: Arc<dyn PtyFactory>,
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {

    pub use super::clock::MockClock;
    pub use super::emitter::{CapturingEmitter, MockEventEmitter};
    pub use super::fs::MockFileSystem;
    pub use super::git::MockGitClient;
    pub use super::http::{MockHttpClient, RecordedRequest};
    pub use super::process::{MockChildProcess, MockProcessSpawner, RecordingProcessSpawner};
    pub use super::pty::MockPtyFactory;

    use super::*;

    pub fn transcript_session_for_test(
        pty_state: &PtyState,
        session_id: &str,
    ) -> Arc<std::sync::Mutex<OutputRing>> {
        let output_buffer = Arc::new(std::sync::Mutex::new(OutputRing::default()));
        let session = Arc::new(std::sync::Mutex::new(PtySession {
            master: None,
            writer: None,
            lease: None,
            child: Box::new(RemoteTerminalChild),
            output_buffer: Some(output_buffer.clone()),
            is_agent_spawned: true,
            last_output_at: None,
            command_state: None,
            output_watchers: None,
            output_log: Some(Arc::new(std::sync::Mutex::new(None))),
        }));
        pty_state
            .sessions
            .lock()
            .unwrap()
            .insert(session_id.to_string(), session);
        output_buffer
    }

    macro_rules! service_setter {
        ($name:ident, $field:ident, $trait:path, $arg:ident) => {
            #[doc = concat!("Set a custom ", stringify!($trait), " implementation.")]
            pub fn $name<S: $trait + 'static>(mut self, $arg: S) -> Self {
                self.$field = Some(Arc::new($arg));
                self
            }
        };
    }

    pub struct TestServicesBuilder {
        pub clock: Option<Arc<dyn Clock>>,
        pub fs: Option<Arc<dyn FileSystem>>,
        pub git: Option<Arc<dyn GitClient>>,
        pub http: Option<Arc<dyn HttpClient>>,
        pub process: Option<Arc<dyn ProcessSpawner>>,
        pub emitter: Option<Arc<dyn EventEmitter>>,
        pub pty_factory: Option<Arc<dyn PtyFactory>>,
    }

    impl TestServicesBuilder {
        pub fn new() -> Self {
            Self {
                clock: None,
                fs: None,
                git: None,
                http: None,
                process: None,
                emitter: None,
                pty_factory: None,
            }
        }

        service_setter!(with_clock, clock, Clock, clock);
        service_setter!(with_fs, fs, FileSystem, fs);
        service_setter!(with_git, git, GitClient, git);
        service_setter!(with_http, http, HttpClient, http);
        service_setter!(with_process, process, ProcessSpawner, process);
        service_setter!(with_emitter, emitter, EventEmitter, emitter);
        service_setter!(with_pty_factory, pty_factory, PtyFactory, pty_factory);

        pub fn build(self) -> Services {
            let process_arc = self.process.unwrap_or_else(|| {
                let mock = MockProcessSpawner::new();
                Arc::new(mock)
            });

            Services {
                clock: self.clock.unwrap_or_else(|| {
                    let mut mock = MockClock::new();
                    mock.expect_now().returning(|| 0);
                    mock.expect_now_u64().returning(|| 0);
                    mock.expect_now_ms().returning(|| 0);
                    Arc::new(mock)
                }),
                fs: self.fs.unwrap_or_else(|| {
                    let mock = MockFileSystem::new();
                    Arc::new(mock)
                }),
                git: self.git.unwrap_or_else(|| {
                    let mock = MockGitClient::new();
                    Arc::new(mock)
                }),
                http: self.http.unwrap_or_else(|| {
                    let mock = MockHttpClient::new();
                    Arc::new(mock)
                }),
                process: process_arc,
                emitter: self
                    .emitter
                    .unwrap_or_else(|| Arc::new(CapturingEmitter::new())),
                pty_factory: self.pty_factory.unwrap_or_else(|| {
                    let mock = MockPtyFactory::new();
                    Arc::new(mock)
                }),
            }
        }
    }

    impl Default for TestServicesBuilder {
        fn default() -> Self {
            Self::new()
        }
    }
}
