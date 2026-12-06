//! The judgement: does one concluded piece of work support, contradict, or not
//! bear on each of a few candidate tenets, and did a merge retire one?
//!
//! A merged issue's input leads with its merge digest, read from the merged
//! diff, and labels the authors' prose as possibly stale ([`judge_input`]):
//! prose written while a stale tenet stood repeats it, and would otherwise
//! read as support for it. Only with a digest is `retires` offered.
//!
//! It is asked through the models facet's `decide` verb, never as a Response:
//! one decision per event, one `choice` question per candidate tenet. A
//! generating model reporting how sure it is would not be a measurement, and
//! everything downstream does arithmetic on this number (the confidence floor,
//! the contradiction weight, the wake threshold). `decide` answers with a
//! probability measured natively or from logprobs, and refuses outright when
//! nothing configured can measure one.

use crate::models::decision::{
    Decision, DecisionAnswer, DecisionNode, DecisionOption, DecisionQuestion, MeasuredBy,
    Thresholds,
};
use crate::tenets::TenetView;

/// What every question tells the model about the rule it is applying. The
/// input is the concluded work; the question carries one tenet.
const PREAMBLE: &str = "The input is one piece of concluded work. Below is a tenet: a statement of how the project does things, which the operator approved. Anything the statement rules out was explicitly ruled out. Does the concluded work support this tenet, contradict it, or neither? Work that did what the statement rules out contradicts the tenet. Work that only shares the tenet's topic or vocabulary is neither. Support means the change itself followed or relied on the statement; a sentence claiming the tenet still holds is not support. When the input includes what the merge changed, read from the merged diff, that section is authoritative: where it and the authors' prose disagree, the diff wins. When unsure, answer neither.";

/// Added to the preamble when the input carries a merge digest, the only
/// case in which `retires` is offered.
const RETIRES_PREAMBLE: &str = "The merged diff is shown, so a fourth answer is open: retires, when the diff deleted or replaced the mechanism the statement describes, so the statement no longer describes the code. A tenet approved after the merge was written knowing the change, so the merge cannot retire it. A statement that itself says a mechanism is gone (for example 'there is no X') is followed, not retired, by a diff that removes X. Beside a tenet are the names it uses that the merge removed, and the code it names looked up in the tree at the merge commit. Answer retires only when what the statement's rule depends on is gone; a tenet most of whose named code is still present is not retired by this merge, whatever else the diff deleted. A file the diff renamed was moved, not deleted.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sign {
    Supports,
    Contradicts,
    Neither,
    /// The merged diff deleted or replaced the mechanism the statement
    /// describes. Offered only when the input carries a merge digest.
    Retires,
}

impl Sign {
    pub const ALL: [Sign; 4] = [
        Sign::Supports,
        Sign::Contradicts,
        Sign::Neither,
        Sign::Retires,
    ];

    /// The options a question without a merge digest offers.
    const PROSE: [Sign; 3] = [Sign::Supports, Sign::Contradicts, Sign::Neither];

    /// The options a question offers: `retires` only beside a merge digest.
    pub fn offered(offer_retires: bool) -> &'static [Sign] {
        if offer_retires {
            &Self::ALL
        } else {
            &Self::PROSE
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Sign::Supports => "supports",
            Sign::Contradicts => "contradicts",
            Sign::Neither => "neither",
            Sign::Retires => "retires",
        }
    }

    fn description(self) -> &'static str {
        match self {
            Sign::Supports => "the change itself followed the statement or relied on it; prose saying the tenet still holds is not support",
            Sign::Contradicts => "the work did what the tenet rules out: it took a path the statement rejects, reversed or bypassed the decision, or concluded the decision was wrong",
            Sign::Neither => "the work does not bear on the tenet, or only shares its topic or vocabulary",
            Sign::Retires => "the merged diff deleted or replaced the mechanism the statement describes, so the statement no longer describes the code",
        }
    }

    fn parse(value: &str) -> Option<Sign> {
        Sign::ALL.into_iter().find(|sign| sign.as_str() == value)
    }
}

/// The name of the question about tenet `number`, unique within one event's
/// decision because tenet numbers are unique within a project.
pub fn question_name(number: i64) -> String {
    format!("tenet-{number}")
}

/// One tenet as the judge reads it: its statement, and when it was approved,
/// so a tenet approved after a change is told from one the change found.
pub fn tenet_block(view: &TenetView) -> String {
    match view.row.answered_at {
        Some(at) => format!(
            "Statement: {}\nApproved: {}",
            view.row.statement,
            super::utc_date(at, "%Y-%m-%d %H:%M UTC")
        ),
        None => format!("Statement: {}", view.row.statement),
    }
}

/// The question asked about one candidate tenet. `offer_retires` is set
/// exactly when the input carries a merge digest; `code` is what the merged
/// tree holds of the code the tenet names ([`super::anchors::TreeFacts::render_anchors`]).
pub fn question(view: &TenetView, offer_retires: bool, code: Option<&str>) -> DecisionQuestion {
    let preamble = if offer_retires {
        format!("{PREAMBLE} {RETIRES_PREAMBLE}")
    } else {
        PREAMBLE.to_string()
    };
    DecisionQuestion::choice(
        question_name(view.row.number),
        match code {
            Some(code) => format!(
                "{preamble}\n\nTenet #{}\n{}\n{code}",
                view.row.number,
                tenet_block(view)
            ),
            None => format!(
                "{preamble}\n\nTenet #{}\n{}",
                view.row.number,
                tenet_block(view)
            ),
        },
        Sign::offered(offer_retires)
            .iter()
            .map(|sign| DecisionOption::new(sign.as_str(), Some(sign.description().to_string())))
            .collect(),
    )
}

/// The heading of the digest section of a merged issue's input.
pub const DIGEST_HEADING: &str =
    "## What the merge changed (read from the merged diff; authoritative)";
/// The heading of the prose section beneath a digest.
pub const PROSE_HEADING: &str =
    "## What the authors wrote (prose; it may predate the change and be stale)";

/// The decision's input: with a rendered digest, the digest first and the
/// event's prose after it, labelled as possibly stale; without one, the
/// event text alone.
pub fn judge_input(digest: Option<&str>, event_text: &str) -> String {
    match digest {
        Some(digest) => format!("{DIGEST_HEADING}\n{digest}\n\n{PROSE_HEADING}\n{event_text}"),
        None => event_text.to_string(),
    }
}

/// The decision asked about one event: one question per candidate, in
/// candidate order, answered by the workspace's first decision-capable offer.
/// The event text is the decision's input, so it is sent once rather than
/// repeated inside every question. `codes` holds each candidate's code
/// lookup, by position; a missing entry asks without one.
pub fn decision(
    candidates: &[&TenetView],
    offer_retires: bool,
    codes: &[Option<String>],
) -> DecisionNode {
    DecisionNode {
        questions: candidates
            .iter()
            .enumerate()
            .map(|(index, view)| {
                let code = codes.get(index).and_then(|code| code.as_deref());
                question(view, offer_retires, code)
            })
            .collect(),
        models: None,
        // The worker applies `CONFIDENCE_FLOOR` itself, to the chosen
        // option's probability rather than to `DecisionAnswer::confidence`.
        thresholds: Thresholds::default(),
    }
}

/// One verdict about one candidate, by its 0-based candidate index.
#[derive(Debug, Clone, PartialEq)]
pub struct Verdict {
    pub candidate: usize,
    pub sign: Sign,
    /// The measured probability of the chosen option. `None` when the answer
    /// reported no per-option probabilities, so no floor can be shown to hold.
    pub probability: Option<f64>,
    pub measured_by: MeasuredBy,
}

/// The verdicts in a decision, at most one per candidate.
///
/// A candidate whose question was refused, went unanswered, or picked a value
/// that is not a sign gets no verdict: a refusal is never a `neither` with a
/// probability. The probability is the chosen option's own, not the answer's
/// `confidence`, which rescales it against an even split.
pub fn parse(decision: &Decision, candidates: &[&TenetView]) -> Vec<Verdict> {
    candidates
        .iter()
        .enumerate()
        .filter_map(|(candidate, view)| {
            let DecisionAnswer::Choice {
                measured_by,
                pick,
                probabilities,
                ..
            } = decision.answer(&question_name(view.row.number))?
            else {
                return None;
            };
            let sign = Sign::parse(pick)?;
            let probability = probabilities
                .iter()
                .find(|option| option.value == *pick)
                .map(|option| option.probability.clamp(0.0, 1.0));
            Some(Verdict {
                candidate,
                sign,
                probability,
                measured_by: *measured_by,
            })
        })
        .collect()
}
