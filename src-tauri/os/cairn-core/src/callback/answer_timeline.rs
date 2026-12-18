use std::cell::RefCell;
use std::future::Future;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnswerOutcome {
    Answered,
    Held,
    Parked,
    Refused,
    Detached,
    Cancelled,
    Error,
}

impl AnswerOutcome {
    pub fn word(self) -> &'static str {
        match self {
            Self::Answered => "answered",
            Self::Held => "held",
            Self::Parked => "parked",
            Self::Refused => "refused",
            Self::Detached => "detached",
            Self::Cancelled => "cancelled",
            Self::Error => "error",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AnswerTimeline {
    pub outcome: Option<AnswerOutcome>,
    pub phases: Vec<(&'static str, Duration)>,
}

impl AnswerTimeline {
    pub fn render_phases(&self) -> String {
        let phases = self
            .phases
            .iter()
            .map(|(name, took)| format!("{name}={}ms", took.as_millis()))
            .collect::<Vec<_>>()
            .join(", ");
        format!("[{phases}]")
    }
}

tokio::task_local! {
    static TIMELINE: RefCell<AnswerTimeline>;
}

pub async fn scope<F: Future>(future: F) -> (F::Output, AnswerTimeline) {
    TIMELINE
        .scope(RefCell::new(AnswerTimeline::default()), async move {
            let output = future.await;
            let timeline = TIMELINE.with(|timeline| timeline.take());
            (output, timeline)
        })
        .await
}

pub fn record_phase(name: &'static str, took: Duration) {
    let _ = TIMELINE.try_with(|timeline| timeline.borrow_mut().phases.push((name, took)));
}

pub fn set_outcome(outcome: AnswerOutcome) {
    let _ = TIMELINE.try_with(|timeline| timeline.borrow_mut().outcome = Some(outcome));
}
