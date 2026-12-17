use std::panic::Location;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Once, OnceLock};
use std::time::{Duration, Instant};

use rustls::{ClientConfig, RootCertStore};
use tokio::sync::Notify;

pub const USER_AGENT: &str = concat!(
    "Cairn/",
    env!("CARGO_PKG_VERSION"),
    " (+https://cairn.computer)"
);

pub const LOADER_THREAD: &str = "cairn-tls-roots";

struct Trust {
    roots: Arc<RootCertStore>,
    http: ClientConfig,
    websocket: Arc<ClientConfig>,
    report: LoadReport,
}

#[derive(Debug, Clone)]
pub struct LoadReport {
    pub thread: Option<String>,
    pub certificates: usize,
    pub elapsed: Duration,
}

static TRUST: OnceLock<Trust> = OnceLock::new();
static LOADS: AtomicUsize = AtomicUsize::new(0);
static LOADER: Once = Once::new();
static LOADED: Notify = Notify::const_new();
static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();

pub fn install_crypto_provider() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

fn trust_for(caller: &'static Location<'static>) -> &'static Trust {
    if let Some(trust) = TRUST.get() {
        return trust;
    }
    let thread = std::thread::current();
    if thread.name() != Some(LOADER_THREAD) {
        log::warn!(
            "{caller} reached the TLS trust config on thread {} before the platform root store finished loading; the thread waits for the load (await cairn_tls::ready() first)",
            thread.name().unwrap_or("<unnamed>")
        );
    }
    TRUST.get_or_init(load)
}

fn load() -> Trust {
    LOADS.fetch_add(1, Ordering::Relaxed);
    let started = Instant::now();
    let loaded = rustls_native_certs::load_native_certs();
    if !loaded.errors.is_empty() {
        log::warn!(
            "some platform root certificates could not be loaded: {:?}",
            loaded.errors
        );
    }
    let mut roots = RootCertStore::empty();
    let (certificates, unparsable) = roots.add_parsable_certificates(loaded.certs);
    let elapsed = started.elapsed();
    if certificates == 0 {
        log::error!(
            "the platform root store yielded no usable certificates, so no TLS server can be verified"
        );
    } else {
        log::info!(
            "loaded {certificates} platform root certificates in {} ms ({unparsable} unparsable)",
            elapsed.as_millis()
        );
    }
    let roots = Arc::new(roots);
    Trust {
        // WHY: reqwest adds no ALPN to a preconfigured config; this is the pair it
        // advertises itself with http2 on.
        http: config(&roots, vec![b"h2".to_vec(), b"http/1.1".to_vec()]),
        // WHY: tungstenite speaks HTTP/1.1 only; offering h2 would let a server pick a
        // protocol it cannot speak.
        websocket: Arc::new(config(&roots, Vec::new())),
        roots,
        report: LoadReport {
            thread: std::thread::current().name().map(str::to_owned),
            certificates,
            elapsed,
        },
    }
}

fn config(roots: &Arc<RootCertStore>, alpn: Vec<Vec<u8>>) -> ClientConfig {
    let mut config =
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .expect("ring supports rustls' default protocol versions")
            .with_root_certificates(Arc::clone(roots))
            .with_no_client_auth();
    config.alpn_protocols = alpn;
    config
}

pub fn preload() {
    install_crypto_provider();
    LOADER.call_once(|| {
        let spawned = std::thread::Builder::new()
            .name(LOADER_THREAD.to_owned())
            .spawn(|| {
                trust_for(Location::caller());
                LOADED.notify_waiters();
            });
        if let Err(error) = spawned {
            log::warn!("could not start the {LOADER_THREAD} thread ({error}); loading inline");
            trust_for(Location::caller());
            LOADED.notify_waiters();
        }
    });
}

pub async fn ready() {
    loop {
        // WHY: registered before the check so a load finishing in between still wakes
        // this waiter.
        let mut loaded = pin!(LOADED.notified());
        loaded.as_mut().enable();
        if TRUST.get().is_some() {
            return;
        }
        preload();
        loaded.await;
    }
}

#[track_caller]
pub fn root_store() -> Arc<RootCertStore> {
    Arc::clone(&trust_for(Location::caller()).roots)
}

#[track_caller]
pub fn http_config() -> ClientConfig {
    trust_for(Location::caller()).http.clone()
}

#[track_caller]
pub fn websocket_config() -> Arc<ClientConfig> {
    Arc::clone(&trust_for(Location::caller()).websocket)
}

#[track_caller]
pub fn client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .use_preconfigured_tls(http_config())
        .user_agent(USER_AGENT)
}

#[track_caller]
pub fn blocking_client_builder() -> reqwest::blocking::ClientBuilder {
    reqwest::blocking::Client::builder()
        .use_preconfigured_tls(http_config())
        .user_agent(USER_AGENT)
}

#[track_caller]
pub fn client() -> &'static reqwest::Client {
    let caller = Location::caller();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .use_preconfigured_tls(trust_for(caller).http.clone())
            .user_agent(USER_AGENT)
            .build()
            .expect("reqwest builds a client on the shared TLS config")
    })
}

pub fn load_report() -> Option<&'static LoadReport> {
    TRUST.get().map(|trust| &trust.report)
}

pub fn root_store_loads() -> usize {
    LOADS.load(Ordering::Relaxed)
}
