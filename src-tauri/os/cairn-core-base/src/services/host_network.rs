use cairn_db::storage::HostOfflineHold;
use std::io::ErrorKind;
use std::net::{SocketAddr, UdpSocket};
use std::sync::Mutex;

pub const ONLINE_POLL: std::time::Duration = std::time::Duration::from_secs(5);
pub const OUTAGE_POLL: std::time::Duration = std::time::Duration::from_secs(2);

pub const LOCAL_HOST: &str = "local";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteEvidence {
    UsableRoute,
    NoRoute,
    Unknown(String),
}

impl RouteEvidence {
    pub fn describe(&self) -> String {
        match self {
            RouteEvidence::UsableRoute => "usable_route".into(),
            RouteEvidence::NoRoute => "no_route".into(),
            RouteEvidence::Unknown(detail) => format!("unknown: {detail}"),
        }
    }
}

pub trait RouteObserver: Send + Sync {
    fn observe(&self) -> RouteEvidence;
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum FamilyAnswer {
    Route,
    NoRoute,
    Unusable,
    Unknown(String),
}

pub struct UdpRouteObserver {
    v4: SocketAddr,
    v6: SocketAddr,
}

impl Default for HostNetwork {
    fn default() -> Self {
        Self::new(Box::new(UdpRouteObserver::default()))
    }
}

impl Default for UdpRouteObserver {
    fn default() -> Self {
        Self {
            v4: "1.1.1.1:53".parse().expect("literal IPv4 address"),
            v6: "[2606:4700:4700::1111]:53"
                .parse()
                .expect("literal IPv6 address"),
        }
    }
}

fn classify_connect_error(error: &std::io::Error) -> FamilyAnswer {
    match error.kind() {
        ErrorKind::NetworkUnreachable | ErrorKind::HostUnreachable => FamilyAnswer::NoRoute,
        ErrorKind::AddrNotAvailable | ErrorKind::Unsupported => FamilyAnswer::Unusable,
        _ => FamilyAnswer::Unknown(error.to_string()),
    }
}

fn ask(bind: &str, destination: SocketAddr) -> FamilyAnswer {
    let socket = match UdpSocket::bind(bind) {
        Ok(socket) => socket,
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::AddrNotAvailable | ErrorKind::Unsupported
            ) || error.raw_os_error() == Some(address_family_unsupported()) =>
        {
            return FamilyAnswer::Unusable
        }
        Err(error) => return FamilyAnswer::Unknown(error.to_string()),
    };
    match socket.connect(destination) {
        Ok(()) => FamilyAnswer::Route,
        Err(error) => classify_connect_error(&error),
    }
}

// WHY: std reports EAFNOSUPPORT as an uncategorized error.
fn address_family_unsupported() -> i32 {
    #[cfg(target_os = "macos")]
    return 47;
    #[cfg(target_os = "linux")]
    return 97;
    #[cfg(windows)]
    return 10047;
    #[allow(unreachable_code)]
    -1
}

fn combine(v4: FamilyAnswer, v6: FamilyAnswer) -> RouteEvidence {
    use FamilyAnswer::*;
    match (v4, v6) {
        (Route, _) | (_, Route) => RouteEvidence::UsableRoute,
        (NoRoute, NoRoute) | (NoRoute, Unusable) | (Unusable, NoRoute) => RouteEvidence::NoRoute,
        (Unusable, Unusable) => RouteEvidence::Unknown("no usable address family".into()),
        (Unknown(detail), _) | (_, Unknown(detail)) => RouteEvidence::Unknown(detail),
    }
}

impl RouteObserver for UdpRouteObserver {
    fn observe(&self) -> RouteEvidence {
        combine(ask("0.0.0.0:0", self.v4), ask("[::]:0", self.v6))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EpisodeTransition {
    Opened { since: i64, evidence: String },
    Recovered { at: i64, evidence: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Connectivity {
    Unknown,
    Online,
    Offline(HostOfflineHold),
}

#[derive(Debug, Clone)]
pub struct EpisodeTracker {
    state: Connectivity,
    pending_since: Option<i64>,
}

impl Default for EpisodeTracker {
    fn default() -> Self {
        Self {
            state: Connectivity::Unknown,
            pending_since: None,
        }
    }
}

impl EpisodeTracker {
    pub fn resuming(hold: HostOfflineHold) -> Self {
        Self {
            state: Connectivity::Offline(hold),
            pending_since: None,
        }
    }

    pub fn state(&self) -> &Connectivity {
        &self.state
    }

    pub fn confirming(&self) -> bool {
        self.pending_since.is_some()
    }

    pub fn opened(&mut self, hold: HostOfflineHold) {
        self.state = Connectivity::Offline(hold);
    }

    pub fn observe(&mut self, evidence: &RouteEvidence, now: i64) -> Option<EpisodeTransition> {
        match evidence {
            RouteEvidence::NoRoute => {
                if matches!(self.state, Connectivity::Offline(_)) {
                    return None;
                }
                match self.pending_since {
                    None => {
                        self.pending_since = Some(now);
                        None
                    }
                    Some(since) => {
                        self.pending_since = None;
                        Some(EpisodeTransition::Opened {
                            since,
                            evidence: evidence.describe(),
                        })
                    }
                }
            }
            RouteEvidence::UsableRoute => {
                self.pending_since = None;
                let was_offline = matches!(self.state, Connectivity::Offline(_));
                self.state = Connectivity::Online;
                was_offline.then(|| EpisodeTransition::Recovered {
                    at: now,
                    evidence: evidence.describe(),
                })
            }
            RouteEvidence::Unknown(_) => {
                self.pending_since = None;
                None
            }
        }
    }
}

pub struct HostNetwork {
    observer: Box<dyn RouteObserver>,
    tracker: Mutex<EpisodeTracker>,
    reconciled: tokio::sync::watch::Sender<bool>,
    sampled: std::sync::atomic::AtomicBool,
}

impl HostNetwork {
    pub fn new(observer: Box<dyn RouteObserver>) -> Self {
        Self {
            observer,
            tracker: Mutex::new(EpisodeTracker::default()),
            reconciled: tokio::sync::watch::Sender::new(false),
            sampled: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub fn claim_sampler(&self) -> bool {
        !self.sampled.swap(true, std::sync::atomic::Ordering::SeqCst)
    }

    pub fn sample(&self) -> RouteEvidence {
        self.observer.observe()
    }

    pub fn with_tracker<T>(&self, f: impl FnOnce(&mut EpisodeTracker) -> T) -> T {
        f(&mut self
            .tracker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()))
    }

    pub fn connectivity(&self) -> Connectivity {
        self.with_tracker(|tracker| tracker.state().clone())
    }

    pub fn offline_hold(&self) -> Option<HostOfflineHold> {
        match self.connectivity() {
            Connectivity::Offline(hold) => Some(hold),
            _ => None,
        }
    }

    pub fn next_poll(&self) -> std::time::Duration {
        self.with_tracker(|tracker| {
            if tracker.confirming() || matches!(tracker.state(), Connectivity::Offline(_)) {
                OUTAGE_POLL
            } else {
                ONLINE_POLL
            }
        })
    }

    pub fn mark_reconciled(&self) {
        self.reconciled.send_replace(true);
    }

    pub fn is_reconciled(&self) -> bool {
        *self.reconciled.borrow()
    }

    pub async fn wait_reconciled(&self, bound: std::time::Duration) -> bool {
        if !self.sampled.load(std::sync::atomic::Ordering::SeqCst) {
            return true;
        }
        let mut receiver = self.reconciled.subscribe();
        tokio::time::timeout(bound, receiver.wait_for(|reconciled| *reconciled))
            .await
            .is_ok_and(|waited| waited.is_ok())
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub struct ScriptedRouteObserver(pub Mutex<std::collections::VecDeque<RouteEvidence>>);

#[cfg(any(test, feature = "test-utils"))]
impl RouteObserver for ScriptedRouteObserver {
    fn observe(&self) -> RouteEvidence {
        self.0
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(RouteEvidence::UsableRoute)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hold(id: &str, since: i64) -> HostOfflineHold {
        HostOfflineHold {
            episode_id: id.into(),
            since,
        }
    }

    #[test]
    fn two_consecutive_no_routes_open_an_episode_dated_at_the_first() {
        let mut tracker = EpisodeTracker::default();
        assert_eq!(tracker.observe(&RouteEvidence::NoRoute, 10), None);
        assert!(tracker.confirming());
        assert_eq!(
            tracker.observe(&RouteEvidence::NoRoute, 12),
            Some(EpisodeTransition::Opened {
                since: 10,
                evidence: "no_route".into()
            })
        );
        tracker.opened(hold("e", 10));
        assert_eq!(tracker.observe(&RouteEvidence::NoRoute, 14), None);
        assert_eq!(tracker.state(), &Connectivity::Offline(hold("e", 10)));
    }

    #[test]
    fn unknown_breaks_a_confirmation_and_never_recovers_an_outage() {
        let mut tracker = EpisodeTracker::default();
        tracker.observe(&RouteEvidence::NoRoute, 10);
        assert_eq!(
            tracker.observe(&RouteEvidence::Unknown("eperm".into()), 12),
            None
        );
        assert_eq!(
            tracker.observe(&RouteEvidence::NoRoute, 14),
            None,
            "the run restarts after unknown evidence"
        );
        assert!(tracker.observe(&RouteEvidence::NoRoute, 16).is_some());
        tracker.opened(hold("e", 14));
        assert_eq!(
            tracker.observe(&RouteEvidence::Unknown("eperm".into()), 18),
            None
        );
        assert_eq!(tracker.state(), &Connectivity::Offline(hold("e", 14)));
        assert_eq!(
            tracker.observe(&RouteEvidence::UsableRoute, 20),
            Some(EpisodeTransition::Recovered {
                at: 20,
                evidence: "usable_route".into()
            })
        );
        assert_eq!(tracker.state(), &Connectivity::Online);
    }

    #[test]
    fn one_no_route_between_routes_opens_nothing_and_a_later_outage_is_new() {
        let mut tracker = EpisodeTracker::default();
        tracker.observe(&RouteEvidence::NoRoute, 10);
        assert_eq!(tracker.observe(&RouteEvidence::UsableRoute, 12), None);
        assert_eq!(tracker.state(), &Connectivity::Online);
        tracker.observe(&RouteEvidence::NoRoute, 20);
        assert_eq!(
            tracker.observe(&RouteEvidence::NoRoute, 22),
            Some(EpisodeTransition::Opened {
                since: 20,
                evidence: "no_route".into()
            })
        );
    }

    #[test]
    fn a_resumed_outage_holds_until_a_route_is_seen() {
        let mut tracker = EpisodeTracker::resuming(hold("old", 5));
        assert_eq!(
            tracker.observe(&RouteEvidence::Unknown("x".into()), 9),
            None
        );
        assert_eq!(tracker.observe(&RouteEvidence::NoRoute, 11), None);
        assert!(matches!(
            tracker.observe(&RouteEvidence::UsableRoute, 13),
            Some(EpisodeTransition::Recovered { at: 13, .. })
        ));
    }

    #[test]
    fn families_combine_on_explicit_no_route_only() {
        use FamilyAnswer::*;
        assert_eq!(combine(NoRoute, NoRoute), RouteEvidence::NoRoute);
        assert_eq!(
            combine(NoRoute, Unusable),
            RouteEvidence::NoRoute,
            "a host without IPv6 is decided by IPv4"
        );
        assert_eq!(combine(NoRoute, Route), RouteEvidence::UsableRoute);
        assert_eq!(
            combine(Route, Unknown("x".into())),
            RouteEvidence::UsableRoute
        );
        assert!(matches!(
            combine(NoRoute, Unknown("denied".into())),
            RouteEvidence::Unknown(_)
        ));
        assert!(matches!(
            combine(Unusable, Unusable),
            RouteEvidence::Unknown(_)
        ));
    }

    #[test]
    fn connect_errors_classify_by_kind_not_text() {
        let unreachable = std::io::Error::from(ErrorKind::NetworkUnreachable);
        assert_eq!(classify_connect_error(&unreachable), FamilyAnswer::NoRoute);
        let host = std::io::Error::from(ErrorKind::HostUnreachable);
        assert_eq!(classify_connect_error(&host), FamilyAnswer::NoRoute);
        let denied = std::io::Error::from(ErrorKind::PermissionDenied);
        assert!(matches!(
            classify_connect_error(&denied),
            FamilyAnswer::Unknown(_)
        ));
    }

    #[test]
    fn the_udp_adapter_answers_without_sending() {
        let evidence = UdpRouteObserver::default().observe();
        assert_ne!(
            evidence,
            RouteEvidence::NoRoute,
            "a test host with a network has a route"
        );
    }
}
