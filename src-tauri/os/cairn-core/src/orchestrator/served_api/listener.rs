//! Where the served API's listener stands, and the one door that changes where
//! it should stand.
//!
//! `cairn-orch`'s listener supervisor reads the `servedApi` section whenever
//! [`write_settings`] signals a change, and starts, stops or rebinds the
//! listener to match, so neither `cairn://settings` nor Settings → Grants
//! needs an orch restart. The `--served-api-listen` flag, when given, holds the
//! listener at its address whatever the setting says ([`flag`]). The
//! supervisor publishes each step ([`publish`]) for `cairn://models/clients`,
//! the catalog page and the Settings control, which all read [`view`].

use std::path::Path;
use std::sync::{LazyLock, RwLock};

use cairn_config::served_api::{ServedApiSettings, DEFAULT_LAN_PORT};
use serde::Serialize;
use tokio::sync::watch;

/// Where the listener stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListenerState {
    /// Nothing asks for a listener.
    Off,
    /// Asked for at `address`; the first bind has not answered yet.
    Binding { address: String },
    /// Serving at `url` (`http://0.0.0.0:8090`).
    Serving { url: String },
    /// Asked for but not bound, and why; a bind failure is retried.
    NotBound { reason: String },
}

impl ListenerState {
    /// The state in words, as `cairn://models/clients` prints it.
    pub fn describe(&self) -> String {
        match self {
            Self::Off => "off".to_string(),
            Self::Binding { address } => format!("binding {address}"),
            Self::Serving { url } => format!("serving on {url}"),
            Self::NotBound { reason } => format!("not bound: {reason}"),
        }
    }
}

static STATE: RwLock<ListenerState> = RwLock::new(ListenerState::Off);

static FLAG: RwLock<Option<String>> = RwLock::new(None);

/// Bumped by every [`write_settings`]; the supervisor waits on it.
static CHANGES: LazyLock<watch::Sender<u64>> = LazyLock::new(|| watch::channel(0).0);

/// Record where the listener stands, for every surface that shows it.
pub fn publish(state: ListenerState) {
    *STATE.write().unwrap_or_else(|error| error.into_inner()) = state;
}

pub fn state() -> ListenerState {
    STATE
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

/// Record the orch's `--served-api-listen` address, which wins over the
/// setting for as long as the orch runs.
pub fn set_flag(flag: Option<String>) {
    *FLAG.write().unwrap_or_else(|error| error.into_inner()) = flag;
}

/// The `--served-api-listen` address holding the listener, when one does.
pub fn flag() -> Option<String> {
    FLAG.read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

/// Where the listener binds: the flag, then the setting, else nowhere.
pub fn decide_bind(flag: Option<&str>, setting: Option<&str>) -> Option<String> {
    flag.map(str::trim)
        .filter(|flag| !flag.is_empty())
        .or_else(|| setting.map(str::trim).filter(|bind| !bind.is_empty()))
        .map(str::to_string)
}

/// Replace the `servedApi` section and tell the listener supervisor to apply
/// it. Every write of the section goes through here.
pub fn write_settings(config_dir: &Path, settings: &ServedApiSettings) -> Result<(), String> {
    cairn_config::settings::set_served_api(config_dir, settings)?;
    CHANGES.send_modify(|generation| *generation = generation.wrapping_add(1));
    Ok(())
}

/// Where the listener stands, in words; `off` when nothing asks for one.
pub fn listener_status() -> String {
    state().describe()
}

/// A receiver that wakes on every [`write_settings`].
pub fn settings_changes() -> watch::Receiver<u64> {
    CHANGES.subscribe()
}

/// Turn local-network access on at `0.0.0.0:<port>`, or off, keeping the
/// section's TLS and load wait. Returns the section as written.
pub fn set_lan_access(
    config_dir: &Path,
    enabled: bool,
    port: u16,
) -> Result<ServedApiSettings, String> {
    if enabled && port == 0 {
        return Err("the port must be from 1 to 65535".to_string());
    }
    let mut settings = cairn_config::settings::load_served_api(config_dir);
    settings.bind = enabled.then(|| format!("0.0.0.0:{port}"));
    write_settings(config_dir, &settings)?;
    Ok(settings)
}

/// The listener as the Settings control shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ListenerView {
    /// `off`, `binding`, `serving` or `notBound`.
    pub state: &'static str,
    /// Where it stands, in words.
    pub status: String,
    /// Why a listener that was asked for is not bound.
    pub reason: Option<String>,
    /// The base URL clients send requests to, while it serves.
    pub url: Option<String>,
    /// The `--served-api-listen` address, when the flag holds the listener.
    pub fixed_by_flag: Option<String>,
    /// Whether the setting asks for a listener.
    pub enabled: bool,
    /// The setting's port, or the default a new listener takes.
    pub port: u16,
}

pub fn view(config_dir: &Path) -> ListenerView {
    let settings = cairn_config::settings::load_served_api(config_dir);
    let port = settings
        .bind
        .as_deref()
        .and_then(|bind| bind.trim().parse::<std::net::SocketAddr>().ok())
        .map(|address| address.port())
        .unwrap_or(DEFAULT_LAN_PORT);
    let state = state();
    ListenerView {
        state: match &state {
            ListenerState::Off => "off",
            ListenerState::Binding { .. } => "binding",
            ListenerState::Serving { .. } => "serving",
            ListenerState::NotBound { .. } => "notBound",
        },
        status: state.describe(),
        reason: match &state {
            ListenerState::NotBound { reason } => Some(reason.clone()),
            _ => None,
        },
        url: served_api_address(),
        fixed_by_flag: flag(),
        enabled: settings.bind.is_some(),
        port,
    }
}

/// The base URL a client on the network sends OpenAI-compatible requests to
/// (`http://192.168.1.20:8090/v1`) while the listener serves; `None` while it
/// does not. A listener bound to every interface is addressed by this
/// machine's LAN address, else its hostname.
pub fn served_api_address() -> Option<String> {
    let ListenerState::Serving { url } = state() else {
        return None;
    };
    Some(format!("{}/v1", for_clients(&url, address_of_this_machine)))
}

/// The address another host on the LAN reaches this machine by. A home
/// network's `192.168.0.0/16` comes before `10.0.0.0/8`, and both before
/// `172.16.0.0/12`, where container bridges usually sit.
fn address_of_this_machine() -> Option<String> {
    let mut addresses = cairn_common::net::lan_ipv4_addresses();
    addresses.sort_by_key(|address| match address.octets() {
        [192, 168, ..] => 0,
        [10, ..] => 1,
        _ => 2,
    });
    addresses.first().map(ToString::to_string).or_else(|| {
        hostname::get()
            .ok()
            .map(|name| name.to_string_lossy().into_owned())
            .filter(|name| !name.is_empty())
    })
}

/// `url` with an unspecified bind address (`0.0.0.0`, `[::]`) replaced by
/// `host`, which a client can reach.
fn for_clients(url: &str, host: impl FnOnce() -> Option<String>) -> String {
    let Some((scheme, address)) = url.split_once("://") else {
        return url.to_string();
    };
    match address.parse::<std::net::SocketAddr>() {
        Ok(socket) if socket.ip().is_unspecified() => match host() {
            Some(host) => format!("{scheme}://{host}:{}", socket.port()),
            None => url.to_string(),
        },
        _ => url.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_flag_wins_then_the_setting_then_nothing() {
        assert_eq!(
            decide_bind(Some("127.0.0.1:8080"), Some("0.0.0.0:80")).as_deref(),
            Some("127.0.0.1:8080")
        );
        assert_eq!(
            decide_bind(Some(" "), Some("0.0.0.0:80")).as_deref(),
            Some("0.0.0.0:80")
        );
        assert_eq!(decide_bind(None, None), None);
    }

    #[test]
    fn a_served_address_names_a_reachable_host_and_only_while_serving() {
        let host = || Some("192.168.1.20".to_string());
        assert_eq!(
            for_clients("http://0.0.0.0:80", host),
            "http://192.168.1.20:80"
        );
        assert_eq!(
            for_clients("https://[::]:8443", host),
            "https://192.168.1.20:8443"
        );
        assert_eq!(
            for_clients("http://10.0.0.5:80", host),
            "http://10.0.0.5:80"
        );
        publish(ListenerState::Serving {
            url: "http://127.0.0.1:8080".into(),
        });
        assert_eq!(
            served_api_address().as_deref(),
            Some("http://127.0.0.1:8080/v1")
        );
        publish(ListenerState::Off);
        assert_eq!(served_api_address(), None);
    }

    #[test]
    fn lan_access_writes_the_wildcard_bind_and_keeps_the_rest_of_the_section() {
        let dir = tempfile::tempdir().unwrap();
        let mut changes = settings_changes();
        write_settings(
            dir.path(),
            &ServedApiSettings {
                load_wait_secs: Some(600),
                ..Default::default()
            },
        )
        .unwrap();
        let on = set_lan_access(dir.path(), true, 8091).unwrap();
        assert_eq!(on.bind.as_deref(), Some("0.0.0.0:8091"));
        assert_eq!(on.load_wait_secs, Some(600));
        assert!(changes.has_changed().unwrap(), "the supervisor is told");
        let view = view(dir.path());
        assert!(view.enabled);
        assert_eq!(view.port, 8091);
        let off = set_lan_access(dir.path(), false, 8091).unwrap();
        assert_eq!(off.bind, None);
        assert_eq!(off.load_wait_secs, Some(600));
        assert_eq!(super::view(dir.path()).port, DEFAULT_LAN_PORT);
        assert!(set_lan_access(dir.path(), true, 0).is_err());
    }
}
