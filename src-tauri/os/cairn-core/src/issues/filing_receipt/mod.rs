use crate::search_port::{IssueMatch, IssueMatches};
mod live;

pub use live::{look_up, Candidate, Receipt, Unavailable, WAIT};

pub const DEPTH: usize = 20;

pub const MAX_SHOWN: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryForm {
    Title,
    TitleAndFirstSentence,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Gate {
    pub rarity: f64,
    pub min_held: u32,
    pub min_share: f64,
    pub max_tied: Option<usize>,
}

impl Gate {
    fn held(&self, found: &IssueMatch, rare: u64) -> Option<u32> {
        let live = rare.count_ones();
        let held = (found.matched & rare).count_ones();
        (live > 0 && held >= self.min_held && f64::from(held) >= self.min_share * f64::from(live))
            .then_some(held)
    }
}

pub const FORM: QueryForm = QueryForm::Title;

pub const GATE: Gate = Gate {
    rarity: 0.05,
    min_held: 5,
    min_share: 0.75,
    max_tied: Some(MAX_SHOWN),
};

pub fn query_text(form: QueryForm, title: &str, description: Option<&str>) -> String {
    match (form, description.and_then(first_sentence)) {
        (QueryForm::TitleAndFirstSentence, Some(sentence)) => format!("{title} {sentence}"),
        _ => title.to_string(),
    }
}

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
                quoted: Vec::new(),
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
