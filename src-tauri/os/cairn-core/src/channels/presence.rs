use serde::{Deserialize, Serialize};
use std::sync::{Mutex, MutexGuard, OnceLock};

use super::{runtime_slot, ChannelProvider, OperatorPresence};

static PRESENCE: OnceLock<Mutex<PresenceModel>> = OnceLock::new();

const DESKTOP_IDLE_LIMIT_MS: i64 = 60_000;
const DESKTOP_INPUT_NOW_MS: i64 = 15_000;
const LOCK_OBSERVATION_MS: i64 = 60_000;
const DEFAULT_EXTERNAL_TTL_SECONDS: u32 = 180;
const MAX_EXTERNAL_TTL_SECONDS: u32 = 3_600;
const MAX_SOURCE_CHARS: usize = 64;
const MANUAL_SOURCE: &str = "manual";
const DESKTOP_SOURCE: &str = "desktop";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub enum OperatorPresenceMode {
    #[default]
    Auto,
    Active,
    Idle,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ExternalPresence {
    Present,
    Away,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OperatorPresenceStatus {
    pub mode: OperatorPresenceMode,
    pub presence: OperatorPresence,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub screen_locked: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since_ms: Option<i64>,
}

#[derive(Debug, Clone, Copy)]
struct DesktopSample {
    sampled_at: i64,
    last_input_at: i64,
    locked: bool,
}

impl DesktopSample {
    fn new(idle_seconds: u64, locked: bool, now: i64) -> Self {
        let idle_ms = i64::try_from(idle_seconds)
            .unwrap_or(i64::MAX)
            .saturating_mul(1_000);
        Self {
            sampled_at: now,
            last_input_at: now.saturating_sub(idle_ms),
            locked,
        }
    }

    fn in_use(&self, within_ms: i64, at: i64) -> bool {
        !self.locked && at < self.last_input_at.saturating_add(within_ms)
    }
}

#[derive(Debug, Clone)]
struct ExternalSignal {
    source: String,
    presence: OperatorPresence,
    expires_at: i64,
}

#[derive(Debug, Clone, Copy)]
struct Current {
    presence: OperatorPresence,
    since: Option<i64>,
}

// WHY: times are wall-clock milliseconds because the monotonic clock stops while a Mac sleeps,
// which would shorten an overnight absence to minutes and carry a stale signal across the sleep.
#[derive(Debug, Default)]
struct PresenceModel {
    mode: OperatorPresenceMode,
    desktop: Option<DesktopSample>,
    external: Option<ExternalSignal>,
    current: Option<Current>,
    settled_at: Option<i64>,
}

impl PresenceModel {
    fn evaluate(&self, at: i64) -> Option<(OperatorPresence, &str)> {
        match self.mode {
            OperatorPresenceMode::Active => {
                return Some((OperatorPresence::Present, MANUAL_SOURCE))
            }
            OperatorPresenceMode::Idle => return Some((OperatorPresence::Away, MANUAL_SOURCE)),
            OperatorPresenceMode::Auto => {}
        }
        if let Some(external) = self.external.as_ref().filter(|e| at < e.expires_at) {
            let input_now = self
                .desktop
                .is_some_and(|desktop| desktop.in_use(DESKTOP_INPUT_NOW_MS, at));
            return Some(
                if external.presence == OperatorPresence::Away && input_now {
                    (OperatorPresence::Present, DESKTOP_SOURCE)
                } else {
                    (external.presence, external.source.as_str())
                },
            );
        }
        self.desktop.map(|desktop| {
            let presence = if desktop.in_use(DESKTOP_IDLE_LIMIT_MS, at) {
                OperatorPresence::Present
            } else {
                OperatorPresence::Away
            };
            (presence, DESKTOP_SOURCE)
        })
    }

    fn observe(&mut self, at: i64) {
        if self.mode == OperatorPresenceMode::Active && self.desktop.is_some_and(|d| d.locked) {
            self.mode = OperatorPresenceMode::Auto;
        }
        let next = self.evaluate(at).map(|(presence, _)| presence);
        self.current = next.map(|presence| match self.current {
            Some(current) if current.presence != presence => Current {
                presence,
                since: Some(at),
            },
            current => Current {
                presence,
                since: current
                    .and_then(|current| current.since)
                    .or_else(|| self.idle_away_since(presence, at)),
            },
        });
    }

    fn idle_away_since(&self, presence: OperatorPresence, at: i64) -> Option<i64> {
        let since = self
            .desktop?
            .last_input_at
            .saturating_add(DESKTOP_IDLE_LIMIT_MS);
        (presence == OperatorPresence::Away && since <= at).then_some(since)
    }

    fn pass_deadlines(&mut self, now: i64) {
        if let Some(settled_at) = self.settled_at {
            let input_deadlines = self.desktop.into_iter().flat_map(|desktop| {
                [DESKTOP_INPUT_NOW_MS, DESKTOP_IDLE_LIMIT_MS]
                    .map(|limit| desktop.last_input_at.saturating_add(limit))
            });
            let mut deadlines: Vec<i64> = input_deadlines
                .chain(self.external.as_ref().map(|external| external.expires_at))
                .filter(|deadline| *deadline > settled_at && *deadline < now)
                .collect();
            deadlines.sort_unstable();
            for deadline in deadlines {
                self.observe(deadline);
            }
        }
    }

    fn settle(&mut self, now: i64) {
        self.pass_deadlines(now);
        self.observe(now);
        self.settled_at = Some(now);
    }

    fn set_mode(&mut self, mode: OperatorPresenceMode, now: i64) {
        self.settle(now);
        self.mode = mode;
        self.settle(now);
    }

    fn report_desktop(&mut self, idle_seconds: u64, locked: bool, now: i64) {
        let sample = DesktopSample::new(idle_seconds, locked, now);
        // WHY: input after the previous sample disproves the idle deadlines extrapolated from it,
        // so the old sample only speaks for the time up to that input.
        if self
            .settled_at
            .is_some_and(|settled_at| sample.last_input_at > settled_at)
        {
            self.settle(sample.last_input_at);
        }
        // WHY: idle time describes the past but a lock reading only the present, so deadlines before
        // this report are judged by the lock state known then.
        let known_lock = self.desktop.map_or(locked, |desktop| desktop.locked);
        self.desktop = Some(DesktopSample {
            locked: known_lock,
            ..sample
        });
        self.pass_deadlines(now);
        self.desktop = Some(sample);
        self.observe(now);
        self.settled_at = Some(now);
    }

    fn report_external(&mut self, signal: Option<ExternalSignal>, now: i64) {
        self.settle(now);
        self.external = signal;
        self.settle(now);
    }

    fn status(&mut self, now: i64) -> Option<OperatorPresenceStatus> {
        self.settle(now);
        let (presence, source) = self.evaluate(now)?;
        Some(OperatorPresenceStatus {
            mode: self.mode,
            presence,
            source: Some(source.to_string()),
            screen_locked: self
                .desktop
                .filter(|desktop| now < desktop.sampled_at.saturating_add(LOCK_OBSERVATION_MS))
                .map(|desktop| desktop.locked),
            since_ms: self.current.and_then(|current| current.since),
        })
    }
}

fn external_signal(
    source: &str,
    state: ExternalPresence,
    ttl_seconds: Option<u32>,
    now: i64,
) -> Result<Option<ExternalSignal>, String> {
    let source = source.trim();
    if source.is_empty() {
        return Err("Invalid arg 'source': name the sensor, e.g. \"home-assistant\"".into());
    }
    if source.chars().count() > MAX_SOURCE_CHARS || source.chars().any(char::is_control) {
        return Err(format!(
            "Invalid arg 'source': use at most {MAX_SOURCE_CHARS} characters on one line"
        ));
    }
    if [MANUAL_SOURCE, DESKTOP_SOURCE].contains(&source) {
        return Err(format!(
            "Invalid arg 'source': \"{source}\" names one of Cairn's own presence sources"
        ));
    }
    let ttl_seconds = ttl_seconds.unwrap_or(DEFAULT_EXTERNAL_TTL_SECONDS);
    if !(1..=MAX_EXTERNAL_TTL_SECONDS).contains(&ttl_seconds) {
        return Err(format!(
            "Invalid arg 'ttlSeconds': use 1 to {MAX_EXTERNAL_TTL_SECONDS}, not {ttl_seconds}"
        ));
    }
    let presence = match state {
        ExternalPresence::Present => OperatorPresence::Present,
        ExternalPresence::Away => OperatorPresence::Away,
        ExternalPresence::Unknown => return Ok(None),
    };
    Ok(Some(ExternalSignal {
        source: source.to_string(),
        presence,
        expires_at: now.saturating_add(i64::from(ttl_seconds) * 1_000),
    }))
}

fn model() -> MutexGuard<'static, PresenceModel> {
    PRESENCE
        .get_or_init(Mutex::default)
        .lock()
        .expect("operator presence state lock poisoned")
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub fn report_desktop_presence(idle_seconds: u64, locked: bool) {
    model().report_desktop(idle_seconds, locked, now_ms());
}

pub fn report_external_presence(
    source: &str,
    state: ExternalPresence,
    ttl_seconds: Option<u32>,
) -> Result<(), String> {
    let now = now_ms();
    let signal = external_signal(source, state, ttl_seconds, now)?;
    model().report_external(signal, now);
    Ok(())
}

pub fn operator_presence_mode() -> OperatorPresenceMode {
    model().mode
}

pub fn set_operator_presence_mode(mode: OperatorPresenceMode) {
    model().set_mode(mode, now_ms());
}

pub async fn operator_presence(provider: Option<&dyn ChannelProvider>) -> OperatorPresence {
    status_with_fallback(provider).await.presence
}

pub async fn operator_presence_status() -> OperatorPresenceStatus {
    let runtime = runtime_slot()
        .lock()
        .expect("channel runtime lock poisoned")
        .clone();
    let provider = runtime.get("imessage").or_else(|| runtime.values().next());
    status_with_fallback(provider.map(|provider| provider.as_ref())).await
}

async fn status_with_fallback(provider: Option<&dyn ChannelProvider>) -> OperatorPresenceStatus {
    let observed = model().status(now_ms());
    if let Some(status) = observed {
        return status;
    }
    OperatorPresenceStatus {
        mode: OperatorPresenceMode::Auto,
        presence: match provider {
            Some(provider) => provider.operator_presence().await,
            None => OperatorPresence::Away,
        },
        source: None,
        screen_locked: None,
        since_ms: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use OperatorPresence::{Away, Present};

    const T0: i64 = 1_800_000_000_000;

    fn at(seconds: i64) -> i64 {
        T0 + seconds * 1_000
    }

    fn external(model: &mut PresenceModel, state: ExternalPresence, seconds: i64) {
        let signal = external_signal("home-assistant", state, None, at(seconds)).unwrap();
        model.report_external(signal, at(seconds));
    }

    fn read(model: &mut PresenceModel, seconds: i64) -> (OperatorPresence, String, Option<i64>) {
        let status = model.status(at(seconds)).unwrap();
        (
            status.presence,
            status.source.unwrap(),
            status.since_ms.map(|since| (since - T0) / 1_000),
        )
    }

    fn seen(
        presence: OperatorPresence,
        source: &str,
        since: Option<i64>,
    ) -> (OperatorPresence, String, Option<i64>) {
        (presence, source.to_string(), since)
    }

    #[tokio::test]
    #[serial_test::serial(operator_presence)]
    async fn status_remains_operable_without_a_channel_runtime() {
        assert!(runtime_slot().lock().unwrap().is_empty());
        for (mode, presence) in [
            (OperatorPresenceMode::Active, Present),
            (OperatorPresenceMode::Idle, Away),
        ] {
            set_operator_presence_mode(mode);
            let status = operator_presence_status().await;
            assert_eq!((status.mode, status.presence), (mode, presence));
        }
        set_operator_presence_mode(OperatorPresenceMode::Auto);
    }

    #[test]
    fn nothing_is_known_before_the_first_report() {
        assert_eq!(PresenceModel::default().status(at(0)), None);
    }

    #[test]
    fn desktop_input_expires_at_the_idle_limit_and_is_dated_there() {
        let mut model = PresenceModel::default();
        model.report_desktop(0, false, at(0));
        assert_eq!(read(&mut model, 59), seen(Present, "desktop", None));
        assert_eq!(read(&mut model, 60), seen(Away, "desktop", Some(60)));

        let mut unread = PresenceModel::default();
        unread.report_desktop(0, false, at(0));
        assert_eq!(read(&mut unread, 600), seen(Away, "desktop", Some(60)));
    }

    #[test]
    fn input_between_samples_does_not_restart_the_time_at_the_desk() {
        let mut model = PresenceModel::default();
        model.report_desktop(120, false, at(0));
        model.report_desktop(0, false, at(10));
        model.report_desktop(57, false, at(67));
        model.report_desktop(4, false, at(72));
        assert_eq!(read(&mut model, 72), seen(Present, "desktop", Some(10)));
    }

    #[test]
    fn a_lock_report_dates_absence_the_same_whether_or_not_presence_was_read() {
        for read_first in [false, true] {
            let mut idle = PresenceModel::default();
            idle.report_desktop(0, false, at(0));
            let mut recent = PresenceModel::default();
            recent.report_desktop(0, false, at(0));
            let mut first_sample = PresenceModel::default();
            if read_first {
                read(&mut idle, 90);
                read(&mut recent, 30);
                assert_eq!(first_sample.status(at(0)), None);
            }
            idle.report_desktop(90, true, at(90));
            assert_eq!(read(&mut idle, 90), seen(Away, "desktop", Some(60)));
            recent.report_desktop(30, true, at(30));
            assert_eq!(read(&mut recent, 30), seen(Away, "desktop", Some(30)));
            first_sample.report_desktop(20, true, at(90));
            assert_eq!(read(&mut first_sample, 90), seen(Away, "desktop", None));
        }
    }

    #[test]
    fn manual_modes_outrank_every_signal() {
        let mut model = PresenceModel::default();
        model.report_desktop(0, false, at(0));
        external(&mut model, ExternalPresence::Present, 0);
        model.set_mode(OperatorPresenceMode::Idle, at(5));
        assert_eq!(read(&mut model, 3_600), seen(Away, "manual", Some(5)));
        assert_eq!(model.mode, OperatorPresenceMode::Idle);

        external(&mut model, ExternalPresence::Away, 3_600);
        model.set_mode(OperatorPresenceMode::Active, at(3_601));
        assert_eq!(
            read(&mut model, 7_200),
            seen(Present, "manual", Some(3_601))
        );
        assert_eq!(model.mode, OperatorPresenceMode::Active);
    }

    #[test]
    fn a_screen_lock_releases_a_manual_active_pin_but_not_an_idle_one() {
        let mut model = PresenceModel::default();
        model.set_mode(OperatorPresenceMode::Active, at(0));
        model.report_desktop(5, true, at(10));
        assert_eq!(model.mode, OperatorPresenceMode::Auto);
        assert_eq!(read(&mut model, 10), seen(Away, "desktop", Some(10)));

        model.set_mode(OperatorPresenceMode::Idle, at(11));
        model.report_desktop(5, true, at(15));
        assert_eq!(model.mode, OperatorPresenceMode::Idle);
    }

    #[test]
    fn external_presence_outranks_idle_input_and_a_locked_screen() {
        let mut model = PresenceModel::default();
        external(&mut model, ExternalPresence::Present, 0);
        model.report_desktop(3_000, false, at(1));
        assert_eq!(read(&mut model, 1), seen(Present, "home-assistant", None));

        model.report_desktop(3_005, true, at(6));
        let status = model.status(at(6)).unwrap();
        assert_eq!(status.presence, Present);
        assert_eq!(status.screen_locked, Some(true));
    }

    #[test]
    fn external_absence_yields_only_to_input_in_the_last_fifteen_seconds() {
        let mut model = PresenceModel::default();
        model.report_desktop(14, false, at(0));
        external(&mut model, ExternalPresence::Away, 0);
        assert_eq!(read(&mut model, 0), seen(Present, "desktop", None));
        assert_eq!(read(&mut model, 1), seen(Away, "home-assistant", Some(1)));

        model.report_desktop(0, false, at(5));
        assert_eq!(read(&mut model, 5), seen(Present, "desktop", Some(5)));
        model.report_desktop(0, true, at(8));
        assert_eq!(read(&mut model, 8), seen(Away, "home-assistant", Some(8)));
    }

    #[test]
    fn unknown_clears_the_external_signal_at_once() {
        let mut model = PresenceModel::default();
        model.report_desktop(90, false, at(0));
        external(&mut model, ExternalPresence::Present, 0);
        external(&mut model, ExternalPresence::Unknown, 10);
        assert_eq!(read(&mut model, 10), seen(Away, "desktop", Some(10)));

        let mut alone = PresenceModel::default();
        external(&mut alone, ExternalPresence::Present, 0);
        external(&mut alone, ExternalPresence::Unknown, 10);
        assert_eq!(alone.status(at(10)), None);
    }

    #[test]
    fn an_expired_signal_falls_back_to_the_desktop_and_is_dated_at_its_expiry() {
        let mut model = PresenceModel::default();
        model.report_desktop(90, false, at(0));
        external(&mut model, ExternalPresence::Present, 0);
        assert_eq!(
            read(&mut model, 179),
            seen(Present, "home-assistant", Some(0))
        );
        assert_eq!(read(&mut model, 500), seen(Away, "desktop", Some(180)));
    }

    #[test]
    fn heartbeats_extend_the_signal_without_moving_its_start() {
        let mut model = PresenceModel::default();
        external(&mut model, ExternalPresence::Present, 0);
        for (state, presence, start) in [
            (ExternalPresence::Away, Away, 60),
            (ExternalPresence::Present, Present, 400),
        ] {
            for beat in 0..5 {
                external(&mut model, state, start + beat * 60);
            }
            assert_eq!(
                read(&mut model, start + 300),
                seen(presence, "home-assistant", Some(start))
            );
        }
    }

    #[test]
    fn a_first_observation_claims_only_the_absence_that_idle_input_proves() {
        let cold = |idle, locked| {
            let mut model = PresenceModel::default();
            model.report_desktop(idle, locked, at(0));
            read(&mut model, 0)
        };
        assert_eq!(cold(5, false), seen(Present, "desktop", None));
        assert_eq!(cold(5, true), seen(Away, "desktop", None));
        assert_eq!(cold(660, false), seen(Away, "desktop", Some(-600)));

        let mut sensor_first = PresenceModel::default();
        external(&mut sensor_first, ExternalPresence::Away, 0);
        assert_eq!(
            read(&mut sensor_first, 1),
            seen(Away, "home-assistant", None)
        );
        sensor_first.report_desktop(661, false, at(1));
        assert_eq!(
            read(&mut sensor_first, 1),
            seen(Away, "home-assistant", Some(-600))
        );
    }

    #[test]
    fn an_old_lock_reading_is_not_reported_as_current() {
        let mut model = PresenceModel::default();
        model.report_desktop(0, true, at(0));
        external(&mut model, ExternalPresence::Present, 0);
        assert_eq!(model.status(at(59)).unwrap().screen_locked, Some(true));
        assert_eq!(model.status(at(60)).unwrap().screen_locked, None);
    }

    #[test]
    fn external_reports_are_validated() {
        let check =
            |source: &str, ttl| external_signal(source, ExternalPresence::Present, ttl, at(0));
        let signal = check("  home-assistant ", None).unwrap().unwrap();
        assert_eq!(signal.source, "home-assistant");
        assert_eq!(signal.expires_at, at(180));
        assert_eq!(
            check("desk", Some(3_600)).unwrap().unwrap().expires_at,
            at(3_600)
        );

        let long = "x".repeat(65);
        for source in ["", "  ", "a\nb", "manual", "desktop", long.as_str()] {
            let error = check(source, None).unwrap_err();
            assert!(error.contains("'source'"), "{error}");
        }
        for ttl in [0, 3_601] {
            let error = check("desk", Some(ttl)).unwrap_err();
            assert!(error.contains("'ttlSeconds'"), "{error}");
        }
    }
}
