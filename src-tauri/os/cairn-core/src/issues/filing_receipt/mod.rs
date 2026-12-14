//! The filing receipt: the earlier issues most likely to be the same work,
//! named in the reply to a filing.
//!
//! A filing is answered with at most [`MAX_SHOWN`] issues of its own project
//! that a lexical search of the filing's own words finds and that clear
//! [`GATE`], each with its number, title, state and address. The search is the
//! ranked read's text lane ([`crate::search::resource::issue_matches`]); the
//! gate reads only what that lane already measures (which query words each
//! issue holds, and how many documents hold each word), so there is no second
//! matcher. The gate and the query form were chosen against
//! `bench/search-ranking/filing-cases.json` (`docs/search.md`, "The filing
//! receipt").
//!
//! The receipt is advisory. It runs after the issue is filed and any requested
//! start has been dispatched, it never holds or refuses either, and it gives up
//! at [`DEADLINE`]: a lookup that fails or runs out of time says the candidates
//! were not looked up, and one that finds nothing clearing the gate says
//! nothing at all.

use crate::search::resource::{IssueMatch, IssueMatches};

#[cfg(test)]
mod eval;
mod live;

pub use live::{look_up, Candidate, Receipt, Unavailable, WAIT};

/// Issues the search reads before the gate: the ranked read's default page.
pub const DEPTH: usize = 20;

/// The most candidates a receipt names.
pub const MAX_SHOWN: usize = 3;

/// What the receipt searches with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryForm {
    /// The filing's title.
    Title,
    /// The title and the first sentence of the description.
    TitleAndFirstSentence,
}

/// When an issue the search found is shown. The gate counts the query's rare
/// words, those fewer than `rarity` of the indexed documents hold (at 0.001
/// that is the ranked read's own distinctive words), and how many of them the
/// issue holds.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Gate {
    /// The share of indexed documents under which a query word counts.
    pub rarity: f64,
    /// Rare query words the issue must hold.
    pub min_held: u32,
    /// Share of the query's rare words the issue must hold.
    pub min_share: f64,
    /// Abstain when more qualifying issues than this hold as many rare words
    /// as the best one: the words cannot tell them apart. `None` never
    /// abstains.
    pub max_tied: Option<usize>,
}

impl Gate {
    /// How many rare words `found` holds, when that clears the gate.
    fn held(&self, found: &IssueMatch, rare: u64) -> Option<u32> {
        let live = rare.count_ones();
        let held = (found.matched & rare).count_ones();
        (live > 0 && held >= self.min_held && f64::from(held) >= self.min_share * f64::from(live))
            .then_some(held)
    }
}

/// The query form the receipt uses.
pub const FORM: QueryForm = QueryForm::Title;

/// The gate the receipt uses. On the calibration cases it showed the earlier
/// issue for 25 of 71 known duplicates, and showed anything at all for 6.9%
/// (weighted) of sampled filings, 13 of whose 22 were adjudicated as the same
/// problem or worth seeing. Counting only the ranked read's distinctive words
/// (rarity 0.001) reached 10 of 71 at a similar rate.
pub const GATE: Gate = Gate {
    rarity: 0.05,
    min_held: 5,
    min_share: 0.75,
    max_tied: Some(MAX_SHOWN),
};

/// The text a filing is searched with.
pub fn query_text(form: QueryForm, title: &str, description: Option<&str>) -> String {
    match (form, description.and_then(first_sentence)) {
        (QueryForm::TitleAndFirstSentence, Some(sentence)) => format!("{title} {sentence}"),
        _ => title.to_string(),
    }
}

/// The description's first sentence: its first line of prose (headings, rules,
/// fences and blank lines skipped), cut at the first sentence end and at 300
/// characters.
pub fn first_sentence(description: &str) -> Option<String> {
    let line = description
        .lines()
        .map(str::trim)
        .find(|line| {
            !line.is_empty()
                && !line.starts_with('#')
                && !line.starts_with("```")
                && !line.chars().all(|c| matches!(c, '-' | '*' | '_' | '='))
        })?
        .trim_start_matches(['-', '*', '>', ' ']);
    let mut end = line.len();
    for (index, _) in line.match_indices(['.', '!', '?']) {
        let after = line[index + 1..].chars().next();
        if after.is_none_or(char::is_whitespace) {
            end = index + 1;
            break;
        }
    }
    let sentence: String = line[..end].chars().take(300).collect();
    let sentence = sentence.trim();
    (!sentence.is_empty()).then(|| sentence.to_string())
}

/// The issues a receipt shows, in rank order, as `(issue id, number)`.
///
/// `number_of` gives each found issue's number in the filing's project, or
/// `None` for one that is not there (deleted, or never an issue of the
/// project), which is skipped. An issue the filing's own text cites is
/// skipped: the filer named it, so it is related on purpose, not unknown.
pub fn select(
    found: &IssueMatches,
    number_of: impl Fn(&str) -> Option<i64>,
    filing_text: &str,
    project_key: &str,
    gate: Gate,
) -> Vec<(String, i64)> {
    let rare = found.rare_mask(gate.rarity);
    let qualifying: Vec<(&IssueMatch, i64, u32)> = found
        .matches
        .iter()
        .filter_map(|candidate| {
            let number = number_of(&candidate.issue_id)?;
            let held = gate.held(candidate, rare)?;
            Some((candidate, number, held))
        })
        .filter(|(_, number, _)| !super::relations::cites(filing_text, project_key, *number))
        .collect();
    if let (Some(limit), Some((_, _, best))) = (gate.max_tied, qualifying.first()) {
        let tied = qualifying
            .iter()
            .filter(|(_, _, held)| held == best)
            .count();
        if tied > limit {
            return Vec::new();
        }
    }
    qualifying
        .into_iter()
        .take(MAX_SHOWN)
        .map(|(candidate, number, _)| (candidate.issue_id.clone(), number))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    use cairn_db::storage::{QueryTerm, QueryTerms};

    /// A query of `rare` words one document in a thousand holds, then one word
    /// half the corpus holds; issue `i` holds the first `held[i]` rare words and
    /// the common one.
    fn found(held: &[u32], rare: u32) -> IssueMatches {
        let term = |text: String, doc_freq: u64| QueryTerm {
            text,
            prefix: false,
            in_corpus: true,
            doc_freq,
            distinctive: false,
            forms: Vec::new(),
        };
        let mut terms: Vec<QueryTerm> = (0..rare).map(|i| term(format!("w{i}"), 1)).collect();
        terms.push(term("common".into(), 500));
        IssueMatches {
            matches: held
                .iter()
                .enumerate()
                .map(|(index, held)| IssueMatch {
                    issue_id: format!("i{index}"),
                    matched: ((1u64 << held) - 1) | 1 << rare,
                    covered: 0,
                    rank: 1.0,
                    created_at: 0,
                })
                .collect(),
            terms: QueryTerms {
                terms,
                phrases: Vec::new(),
                num_docs: 1000,
            },
        }
    }

    fn gate(min_held: u32, min_share: f64, max_tied: Option<usize>) -> Gate {
        Gate {
            rarity: 0.01,
            min_held,
            min_share,
            max_tied,
        }
    }

    fn number(id: &str) -> Option<i64> {
        id.strip_prefix('i')
            .and_then(|n| n.parse::<i64>().ok())
            .map(|n| n + 100)
    }

    #[test]
    fn the_gate_counts_rare_words_and_their_share() {
        let gate = gate(2, 0.5, None);
        let shown = select(&found(&[4, 3, 2, 1], 6), number, "", "p", gate);
        assert_eq!(
            shown,
            vec![("i0".to_string(), 100), ("i1".to_string(), 101)]
        );
        assert!(select(&found(&[1], 0), number, "", "p", gate).is_empty());
    }

    #[test]
    fn issues_the_filing_cites_or_cannot_name_are_skipped() {
        let gate = gate(1, 0.0, None);
        let cited = "Follows cairn://p/p/100/1/reporter/report and p/102.";
        let shown = select(&found(&[3, 3, 3, 3], 3), number, cited, "p", gate);
        assert_eq!(
            shown,
            vec![("i1".to_string(), 101), ("i3".to_string(), 103)]
        );
        let none = |_: &str| None;
        assert!(select(&found(&[3], 3), none, "", "p", gate).is_empty());
    }

    #[test]
    fn too_many_equally_supported_issues_abstain() {
        let gate = gate(1, 0.0, Some(3));
        assert!(select(&found(&[2, 2, 2, 2], 2), number, "", "p", gate).is_empty());
        assert_eq!(
            select(&found(&[2, 2, 2, 1], 2), number, "", "p", gate).len(),
            3
        );
    }

    #[test]
    fn the_first_sentence_skips_markup_and_stops_at_its_end() {
        assert_eq!(
            first_sentence("## Problem\n\nThe reaper kills queued launches. It does not know.")
                .as_deref(),
            Some("The reaper kills queued launches.")
        );
        assert_eq!(
            first_sentence("- version 1.2 is out").as_deref(),
            Some("version 1.2 is out")
        );
        assert_eq!(first_sentence("# Only a heading\n"), None);
        assert_eq!(
            query_text(
                QueryForm::TitleAndFirstSentence,
                "T",
                Some("Body one. Two.")
            ),
            "T Body one."
        );
        assert_eq!(query_text(QueryForm::Title, "T", Some("Body.")), "T");
    }
}
