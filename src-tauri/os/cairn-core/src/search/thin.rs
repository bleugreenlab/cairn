//! Thinness is lexical coverage, not the number of disjunctive hits.
use cairn_db::storage::QueryTerms;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ThinReason {
    Empty,
    DeadWord,
    NoFullCoverage,
}

impl ThinReason {
    pub(super) fn description(self) -> &'static str {
        match self {
            Self::Empty => "no local places matched",
            Self::DeadWord => "a query word is absent locally",
            Self::NoFullCoverage => "no place holds all the distinctive query words",
        }
    }
}

pub(super) fn thin(terms: &QueryTerms, mut masks: impl Iterator<Item = u64>) -> Option<ThinReason> {
    let Some(first) = masks.next() else {
        return Some(ThinReason::Empty);
    };
    if terms.terms.iter().any(|term| !term.in_corpus) {
        return Some(ThinReason::DeadWord);
    }
    let counted = terms.counted_mask();
    (counted.count_ones() >= 2
        && !std::iter::once(first)
            .chain(masks)
            .any(|mask| mask & counted == counted))
    .then_some(ThinReason::NoFullCoverage)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coverage_distinguishes_thin_from_merely_short() {
        let terms = |words: &[(&str, bool, bool)]| QueryTerms {
            num_docs: 1_000,
            terms: words
                .iter()
                .map(
                    |&(text, in_corpus, distinctive)| cairn_db::storage::QueryTerm {
                        text: text.into(),
                        prefix: false,
                        in_corpus,
                        distinctive,
                        doc_freq: 2,
                        forms: Vec::new(),
                    },
                )
                .collect(),
            phrases: Vec::new(),
        };
        let topic = terms(&[("antigravity", true, true), ("yardstick", true, true)]);
        assert_eq!(thin(&topic, [].into_iter()), Some(ThinReason::Empty));
        assert_eq!(
            thin(&topic, [1, 2].into_iter()),
            Some(ThinReason::NoFullCoverage)
        );
        assert_eq!(thin(&topic, [3].into_iter()), None);
        let missing = terms(&[
            ("antigravity", true, true),
            ("autooptimization", false, false),
            ("yardstick", true, true),
        ]);
        assert_eq!(thin(&missing, [5].into_iter()), Some(ThinReason::DeadWord));
        // Both words are common; split coverage among places does not make this thin.
        let leading_searches = terms(&[("leading", true, false), ("searches", true, false)]);
        assert_eq!(thin(&leading_searches, [1, 2].into_iter()), None);
    }
}
