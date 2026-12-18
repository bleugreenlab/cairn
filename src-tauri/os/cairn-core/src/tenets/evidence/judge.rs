use crate::models::decision::{
    Decision, DecisionAnswer, DecisionNode, DecisionOption, DecisionQuestion, MeasuredBy,
    Thresholds,
};
use crate::tenets::TenetView;

const PREAMBLE: &str = "The input is one piece of concluded work. Below is a tenet: a statement of how the project does things, which the operator approved. Anything the statement rules out was explicitly ruled out. Does the concluded work support this tenet, contradict it, or neither? Work that did what the statement rules out contradicts the tenet. Work that only shares the tenet's topic or vocabulary is neither. Support means the change itself followed or relied on the statement; a sentence claiming the tenet still holds is not support. When the input includes what the merge changed, read from the merged diff, that section is authoritative: where it and the authors' prose disagree, the diff wins. When unsure, answer neither.";

const RETIRES_PREAMBLE: &str = "The merged diff is shown, so a fourth answer is open: retires, when the diff deleted or replaced the mechanism the statement describes, so the statement no longer describes the code. A tenet approved after the merge was written knowing the change, so the merge cannot retire it. A statement that itself says a mechanism is gone (for example 'there is no X') is followed, not retired, by a diff that removes X. Beside a tenet are the names it uses that the merge removed, and the code it names looked up in the tree at the merge commit. Answer retires only when what the statement's rule depends on is gone; a tenet most of whose named code is still present is not retired by this merge, whatever else the diff deleted. A file the diff renamed was moved, not deleted.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sign {
    Supports,
    Contradicts,
    Neither,
    Retires,
}

impl Sign {
    pub const ALL: [Sign; 4] = [
        Sign::Supports,
        Sign::Contradicts,
        Sign::Neither,
        Sign::Retires,
    ];

    const PROSE: [Sign; 3] = [Sign::Supports, Sign::Contradicts, Sign::Neither];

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

pub fn question_name(number: i64) -> String {
    format!("tenet-{number}")
}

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

pub const DIGEST_HEADING: &str =
    "## What the merge changed (read from the merged diff; authoritative)";
pub const PROSE_HEADING: &str =
    "## What the authors wrote (prose; it may predate the change and be stale)";

pub fn judge_input(digest: Option<&str>, event_text: &str) -> String {
    match digest {
        Some(digest) => format!("{DIGEST_HEADING}\n{digest}\n\n{PROSE_HEADING}\n{event_text}"),
        None => event_text.to_string(),
    }
}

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
        thresholds: Thresholds::default(),
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Verdict {
    pub candidate: usize,
    pub sign: Sign,
    pub probability: Option<f64>,
    pub measured_by: MeasuredBy,
}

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
