mod candidate;

pub use candidate::{settings_snapshot, SettingsCandidate};

pub const REBIND_DRAIN: std::time::Duration = std::time::Duration::from_secs(5);

use std::path::Path;
use std::sync::{LazyLock, RwLock};

use cairn_config::served_api::{ServedApiSettings, DEFAULT_LAN_PORT};
use serde::Serialize;
use tokio::sync::watch;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListenerState {
    Off,
    Binding { address: String },
    Serving { url: String },
    NotBound { reason: String },
}

impl ListenerState {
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

static CHANGES: LazyLock<watch::Sender<u64>> = LazyLock::new(|| watch::channel(0).0);

pub fn publish(state: ListenerState) {
    *STATE.write().unwrap_or_else(|error| error.into_inner()) = state;
}

pub fn state() -> ListenerState {
    STATE
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

pub fn set_flag(flag: Option<String>) {
    *FLAG.write().unwrap_or_else(|error| error.into_inner()) = flag;
}

pub fn flag() -> Option<String> {
    FLAG.read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

pub fn decide_bind(flag: Option<&str>, setting: Option<&str>) -> Option<String> {
    flag.map(str::trim)
        .filter(|flag| !flag.is_empty())
        .or_else(|| setting.map(str::trim).filter(|bind| !bind.is_empty()))
        .map(str::to_string)
}

pub fn write_settings(config_dir: &Path, settings: &ServedApiSettings) -> Result<(), String> {
    cairn_config::settings::set_served_api(config_dir, settings)?;
    CHANGES.send_modify(|generation| *generation = generation.wrapping_add(1));
    Ok(())
}

pub fn listener_status() -> String {
    state().describe()
}

pub fn settings_changes() -> watch::Receiver<u64> {
    CHANGES.subscribe()
}

pub fn set_lan_access(
    config_dir: &Path,
    enabled: bool,
    port: u16,
) -> Result<ServedApiSettings, String> {
    if enabled && port == 0 {
        return Err("the port must be from 1 to 65535".to_string());
    }
    cairn_config::settings::with_settings_revision(config_dir, None, || {
        let mut settings = cairn_config::settings::load_served_api(config_dir);
        settings.bind = enabled.then(|| format!("0.0.0.0:{port}"));
        write_settings(config_dir, &settings)?;
        Ok(settings)
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ListenerView {
    pub state: &'static str,
    pub status: String,
    pub reason: Option<String>,
    pub url: Option<String>,
    pub fixed_by_flag: Option<String>,
    pub enabled: bool,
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

pub fn served_api_address() -> Option<String> {
    let ListenerState::Serving { url } = state() else {
        return None;
    };
    Some(format!("{}/v1", for_clients(&url, address_of_this_machine)))
}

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
        let changes = settings_changes();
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
