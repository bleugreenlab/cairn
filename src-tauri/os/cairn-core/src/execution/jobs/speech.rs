use cairn_models::interface::session::{InputAuthor, OperatorQuote};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[doc(hidden)]
pub enum Speaker {
    Operator,
    Peer,
    Cairn,
    Framing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[doc(hidden)]
pub struct SpokenPart<'a> {
    pub speaker: Speaker,
    pub text: Cow<'a, str>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ResumeMessage<'a> {
    parts: Vec<SpokenPart<'a>>,
}

impl<'a> ResumeMessage<'a> {
    pub fn operator(text: impl Into<Cow<'a, str>>) -> Self {
        Self::spoken(Speaker::Operator, text)
    }

    pub fn peer(text: impl Into<Cow<'a, str>>) -> Self {
        Self::spoken(Speaker::Peer, text)
    }

    pub fn cairn(text: impl Into<Cow<'a, str>>) -> Self {
        Self::spoken(Speaker::Cairn, text)
    }

    pub(crate) fn framed(self, text: impl Into<Cow<'a, str>>) -> Self {
        self.then(Self::spoken(Speaker::Framing, text))
    }

    fn spoken(speaker: Speaker, text: impl Into<Cow<'a, str>>) -> Self {
        Self {
            parts: vec![SpokenPart {
                speaker,
                text: text.into(),
            }],
        }
    }

    // WHY: a hold written before parts were recorded names no speaker, so its words are never
    // taken for the operator's.
    #[doc(hidden)]
    pub fn unattributed(text: &str, cites: Option<&str>) -> ResumeMessage<'static> {
        let own = |text: &str| text.to_string();
        match cites {
            Some("") => ResumeMessage::cairn(own(text)),
            Some(cites) if cites != text => {
                if let Some(notice) = text.strip_prefix(cites) {
                    ResumeMessage::peer(own(cites))
                        .then(ResumeMessage::cairn(own(notice.trim_start())))
                } else if let Some(notice) = text.strip_suffix(cites) {
                    ResumeMessage::cairn(own(notice.trim_end()))
                        .then(ResumeMessage::peer(own(cites)))
                } else {
                    ResumeMessage::peer(own(text))
                }
            }
            _ => ResumeMessage::peer(own(text)),
        }
    }

    #[doc(hidden)]
    pub fn then(mut self, next: Self) -> Self {
        self.parts.extend(next.parts);
        self
    }

    pub(super) fn into_owned(self) -> ResumeMessage<'static> {
        ResumeMessage {
            parts: self
                .parts
                .into_iter()
                .map(|part| SpokenPart {
                    speaker: part.speaker,
                    text: Cow::Owned(part.text.into_owned()),
                })
                .collect(),
        }
    }

    #[doc(hidden)]
    pub fn parts(&self) -> impl Iterator<Item = &SpokenPart<'a>> {
        self.parts
            .iter()
            .filter(|part| !part.text.trim().is_empty())
    }

    #[doc(hidden)]
    pub fn is_blank(&self) -> bool {
        self.parts().next().is_none()
    }

    #[doc(hidden)]
    pub fn cites(&self) -> String {
        self.parts()
            .filter(|part| matches!(part.speaker, Speaker::Operator | Speaker::Peer))
            .map(|part| part.text.as_ref())
            .collect::<Vec<_>>()
            .join("\n\n")
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn text(&self) -> String {
        self.parts()
            .map(|part| part.text.as_ref())
            .collect::<Vec<_>>()
            .join("\n\n")
    }
}

enum Segment {
    Operator {
        before: String,
        words: String,
        after: String,
    },
    Relayed(String),
    Framing(String),
}

#[doc(hidden)]
pub const QUOTE_BYTES: usize = 75;
const JOIN_BYTES: usize = 2;

impl Segment {
    fn rendered_len(&self) -> usize {
        let guarded = |text: &str| OperatorQuote::guard(text).len();
        JOIN_BYTES
            + match self {
                Self::Operator {
                    before,
                    words,
                    after,
                } => guarded(before) + QUOTE_BYTES + words.len() + guarded(after),
                Self::Relayed(text) | Self::Framing(text) => guarded(text),
            }
    }
}

#[derive(Default)]
#[doc(hidden)]
pub struct SpokenPrompt {
    segments: Vec<Segment>,
}

impl SpokenPrompt {
    #[doc(hidden)]
    pub fn operator(&mut self, words: &str) {
        self.operator_within(words, 0..words.len());
    }

    #[doc(hidden)]
    pub fn operator_within(&mut self, text: &str, words: std::ops::Range<usize>) {
        if !text[words.clone()].trim().is_empty() {
            self.segments.push(Segment::Operator {
                before: text[..words.start].to_string(),
                words: text[words.clone()].to_string(),
                after: text[words.end..].to_string(),
            });
        } else {
            self.relayed(text);
        }
    }

    #[doc(hidden)]
    pub fn relayed(&mut self, text: &str) {
        if !text.is_empty() {
            self.segments.push(Segment::Relayed(text.to_string()));
        }
    }

    #[doc(hidden)]
    pub fn framing(&mut self, text: &str) {
        if !text.is_empty() {
            self.segments.push(Segment::Framing(text.to_string()));
        }
    }

    pub(super) fn append(&mut self, mut next: Self) {
        self.segments.append(&mut next.segments);
    }

    pub(super) fn is_empty(&self) -> bool {
        self.segments.is_empty()
    }

    // WHY: his words are cut only when the rest is already down to its floor, because a message
    // too large to send would otherwise be refused, requeued and refused again with every later one.
    #[doc(hidden)]
    pub fn cut_to(&mut self, ceiling: usize, address_of: impl Fn(&str) -> String) {
        let is_operator = |segment: &Segment| matches!(segment, Segment::Operator { .. });
        let total = |operator: bool| -> usize {
            self.segments
                .iter()
                .filter(|segment| is_operator(segment) == operator)
                .map(Segment::rendered_len)
                .sum()
        };
        let (operator, composed) = (total(true), total(false));
        if operator + composed <= ceiling {
            return;
        }
        let composed_budget = ceiling
            .saturating_sub(operator)
            .max(composed.min(ceiling / 10))
            .min(composed);
        let mut shares = [
            self.shares(true, ceiling - composed_budget),
            self.shares(false, composed_budget),
        ];
        let whole = self.join(OperatorQuote::guard, OperatorQuote::guard);
        for segment in std::mem::take(&mut self.segments) {
            let share = shares[usize::from(!is_operator(&segment))]
                .pop_front()
                .unwrap_or_default();
            self.push_cut(segment, share, &address_of);
        }
        // WHY: thousands of short messages can each fit their share and still not fit together.
        let rendered: usize = self.segments.iter().map(Segment::rendered_len).sum();
        if rendered > ceiling + ceiling / 10 {
            self.segments = vec![Segment::Relayed(
                cairn_common::delivery::cut_to_reference(
                    &whole,
                    ceiling,
                    cairn_common::delivery::TRANSCRIPT_ADDRESS,
                )
                .into_owned(),
            )];
        }
    }

    fn shares(&self, operator: bool, budget: usize) -> std::collections::VecDeque<usize> {
        let natural: Vec<usize> = self
            .segments
            .iter()
            .filter(|segment| matches!(segment, Segment::Operator { .. }) == operator)
            .map(Segment::rendered_len)
            .collect();
        crate::runs::batches::output::water_fill_budgets(&natural, budget).into()
    }

    fn push_cut(&mut self, segment: Segment, share: usize, address_of: &impl Fn(&str) -> String) {
        use cairn_common::delivery::{cut_text_notice, cut_to_reference};
        if segment.rendered_len() <= share {
            self.segments.push(segment);
            return;
        }
        let cut = |text: &str| {
            let share = share.saturating_sub(JOIN_BYTES);
            cut_to_reference(&OperatorQuote::guard(text), share, &address_of(text)).into_owned()
        };
        let (before, words, after) = match segment {
            Segment::Relayed(text) => {
                self.segments.push(Segment::Relayed(cut(&text)));
                return;
            }
            Segment::Framing(text) => {
                self.segments.push(Segment::Framing(cut(&text)));
                return;
            }
            Segment::Operator {
                before,
                words,
                after,
            } => (before, words, after),
        };
        let notice = cut_text_notice(words.len(), &address_of(&words));
        let framing = 2 * QUOTE_BYTES + 3 * JOIN_BYTES;
        let around = OperatorQuote::guard(&before).len() + OperatorQuote::guard(&after).len();
        let budget = share.saturating_sub(framing + around + notice.len());
        let Some((head, tail)) = cairn_common::read::split_tail_biased(&words, budget) else {
            self.segments.push(Segment::Operator {
                before,
                words,
                after,
            });
            return;
        };
        self.operator_within(
            &format!("{before}{head}"),
            before.len()..before.len() + head.len(),
        );
        self.relayed(&notice);
        self.operator_within(&format!("{tail}{after}"), 0..tail.len());
    }

    #[doc(hidden)]
    pub fn render(&self) -> (String, InputAuthor) {
        let spoken = self
            .segments
            .iter()
            .any(|segment| matches!(segment, Segment::Operator { .. }));
        let relayed = self
            .segments
            .iter()
            .any(|segment| matches!(segment, Segment::Relayed(_)));
        if spoken && !relayed {
            let text = self.join(|text| text.to_string(), |words| words.to_string());
            return (text, InputAuthor::Operator);
        }
        if !spoken {
            return (
                self.join(OperatorQuote::guard, OperatorQuote::guard),
                InputAuthor::Cairn,
            );
        }
        let quote = OperatorQuote::fresh();
        let body = self.join(OperatorQuote::guard, |words| quote.quote(words));
        (
            format!("{}\n\n{body}", quote.declaration()),
            InputAuthor::Cairn,
        )
    }

    fn join(&self, other: impl Fn(&str) -> String, own: impl Fn(&str) -> String) -> String {
        self.segments
            .iter()
            .map(|segment| match segment {
                Segment::Operator {
                    before,
                    words,
                    after,
                } => format!("{}{}{}", other(before), own(words), other(after)),
                Segment::Relayed(text) | Segment::Framing(text) => other(text),
            })
            .collect::<Vec<_>>()
            .join("\n\n")
    }
}
