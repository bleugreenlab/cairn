//! Turning the CLI's counters into a turn's usage and a context estimate.
//!
//! A `result`'s usage is cumulative over the whole conversation, and a
//! resumed process continues the count rather than restarting it, so a turn's
//! own usage is the difference from the last accepted result.
//! [`CumulativeUsage`] holds that baseline; the runtime persists it with the
//! conversation so a new process (or a restarted Cairn) picks up where the
//! count left off. A difference that cannot be computed honestly (no
//! baseline, a missing counter, a counter that went down) is unknown, never a
//! zero, a negative, or the cumulative figure charged again.
//!
//! A `step_update`'s usage is one model call's. [`last_model_call_estimate`]
//! reads the latest finished model response as an estimate of what the model
//! last saw: input plus cache reads plus output. It is an estimate, not the
//! context's current occupancy, and the window it would be a fraction of is
//! not reported by the CLI.

use super::event::{AgyUsage, StepState, StepType, StepUpdate};
use crate::TurnUsage;

/// Why a turn's usage is unknown.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnknownUsage {
    /// No baseline to subtract from: a resumed conversation whose last
    /// accepted counters were never recorded.
    MissingBaseline,
    /// The result carried no usage. The next result's counters then cover
    /// this turn too, so they are learned as a new baseline, not charged.
    MissingCounters,
    /// Every counter reported zero against a non-zero baseline: the measured
    /// shape of an interrupted turn. The conversation keeps counting from the
    /// old figure afterwards (measured across a resume), so the baseline
    /// stays.
    InterruptedZeros,
    /// A counter went down other than to all zeros: a reset or a different
    /// count. Not a turn's usage; the new figure becomes the baseline.
    Decreased {
        field: &'static str,
        baseline: u64,
        current: u64,
    },
}

/// A turn's usage, from the cumulative counters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UsageDelta {
    /// This turn's own counters. A counter missing from either side is
    /// `None`, not zero.
    Known(AgyUsage),
    Unknown(UnknownUsage),
}

/// The last accepted cumulative counters of one conversation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CumulativeUsage {
    baseline: Option<AgyUsage>,
}

impl CumulativeUsage {
    /// A conversation this process is starting: nothing counted yet.
    pub fn fresh() -> Self {
        Self {
            baseline: Some(AgyUsage::ZERO),
        }
    }

    /// A resumed conversation, with the baseline recorded when its last turn
    /// settled, or `None` when there is no record.
    pub fn resumed(baseline: Option<AgyUsage>) -> Self {
        Self { baseline }
    }

    /// The baseline to persist after a turn settles.
    pub fn baseline(&self) -> Option<AgyUsage> {
        self.baseline
    }

    /// Settle one turn's result counters: the turn's usage, and the baseline
    /// for the next.
    ///
    /// A difference is charged to this turn only when both sides of it were
    /// seen at consecutive settled turns. A counter this result lacks leaves
    /// that counter without a baseline, so its next value is learned rather
    /// than charged to one turn when it covers two; a result with no usage at
    /// all does the same for every counter.
    pub fn settle(&mut self, current: Option<&AgyUsage>) -> UsageDelta {
        let Some(current) = current else {
            self.baseline = None;
            return UsageDelta::Unknown(UnknownUsage::MissingCounters);
        };
        let Some(baseline) = self.baseline else {
            self.baseline = Some(*current);
            return UsageDelta::Unknown(UnknownUsage::MissingBaseline);
        };
        let all_zero = current.fields().iter().all(|(_, now)| *now == Some(0));
        let counted = baseline
            .fields()
            .iter()
            .any(|(_, before)| before.unwrap_or(0) > 0);
        if all_zero && counted {
            return UsageDelta::Unknown(UnknownUsage::InterruptedZeros);
        }
        let mut delta = [None; 5];
        for (index, ((field, before), (_, now))) in baseline
            .fields()
            .into_iter()
            .zip(current.fields())
            .enumerate()
        {
            if let (Some(before), Some(now)) = (before, now) {
                if now < before {
                    self.baseline = Some(*current);
                    return UsageDelta::Unknown(UnknownUsage::Decreased {
                        field,
                        baseline: before,
                        current: now,
                    });
                }
                delta[index] = Some(now - before);
            }
        }
        self.baseline = Some(*current);
        if delta.iter().all(Option::is_none) {
            return UsageDelta::Unknown(UnknownUsage::MissingBaseline);
        }
        UsageDelta::Known(AgyUsage::from_fields(delta))
    }
}

/// A turn's counters in the neutral shape: the whole prompt (uncached input
/// plus cache reads) as `prompt_tokens` with the cached part named, output as
/// `completion_tokens`, and thinking as `reasoning_tokens`, a breakdown of the
/// output that is never added to it.
pub fn neutral_usage(usage: &AgyUsage) -> TurnUsage {
    let count = |tokens: u64| i32::try_from(tokens).unwrap_or(i32::MAX);
    let mut neutral = TurnUsage::from_anthropic(
        usage.input_tokens.map(count),
        usage.output_tokens.map(count),
        usage.cache_read_tokens.map(count),
        None,
        None,
    );
    neutral.reasoning_tokens = usage.thinking_tokens.map(count);
    neutral
}

/// The tokens the model handled on this step's call, when the step is a
/// finished model response with input, cache-read, and output counters:
/// `input + cache_read + output`. Thinking is part of output on this wire, so
/// it is not added again. Every other step (a tool, a checkpoint, a streaming
/// update, a step missing a counter) has no estimate.
pub fn last_model_call_estimate(step: &StepUpdate) -> Option<u64> {
    if step.step_type != StepType::AgentResponse || step.state != StepState::Done {
        return None;
    }
    let usage = step.usage.as_ref()?;
    usage
        .input_tokens?
        .checked_add(usage.cache_read_tokens?)?
        .checked_add(usage.output_tokens?)
}
