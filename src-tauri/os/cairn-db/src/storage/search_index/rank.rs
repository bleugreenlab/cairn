use std::collections::HashSet;

use tantivy::collector::{Collector, TopDocs};
use tantivy::query::Weight;
use tantivy::{DocAddress, DocId, DocSet, Score, SegmentReader, TERMINATED};

use super::query::WordWeights;
use crate::models::SearchOrder;

const RECENCY_WEIGHT: f32 = 0.5;

const RECENCY_HALF_LIFE_SECS: f64 = 60.0 * 60.0 * 24.0 * 30.0;

pub(super) fn ranked(
    limit: usize,
    coverage: WordWeights,
    exact: u64,
    order: SearchOrder,
) -> impl Collector<Fruit = Vec<(RankKey, DocAddress)>> {
    let now_secs = chrono::Utc::now().timestamp();
    TopDocs::with_limit(limit).tweak_score(move |segment_reader: &SegmentReader| {
        let created = segment_reader.fast_fields().i64("created_at").ok();
        let words = WordMatchers::open(&coverage, segment_reader);
        move |doc: DocId, original_score: Score| {
            let created_at = created
                .as_ref()
                .and_then(|column| column.first(doc))
                .unwrap_or(0);
            let matched = words.matched(doc);
            RankKey {
                dated: order.precedence(created_at),
                exact: (matched & exact).count_ones(),
                covered: (matched & !exact).count_ones(),
                score: original_score + recency_bonus(now_secs, created_at),
                matched,
            }
        }
    })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, PartialOrd)]
pub(super) struct RankKey {
    dated: i64,
    exact: u32,
    covered: u32,
    pub(super) score: Score,
    pub(super) matched: u64,
}

struct WordMatchers(Vec<(u32, HashSet<DocId>)>);

impl WordMatchers {
    fn open(weights: &[(u32, Box<dyn Weight>)], segment: &SegmentReader) -> Self {
        Self(
            weights
                .iter()
                .filter_map(|(bit, weight)| {
                    let mut scorer = weight.scorer(segment, 1.0).ok()?;
                    let mut docs = HashSet::new();
                    while scorer.doc() != TERMINATED {
                        docs.insert(scorer.doc());
                        scorer.advance();
                    }
                    Some((*bit, docs))
                })
                .collect(),
        )
    }

    fn matched(&self, doc: DocId) -> u64 {
        self.0
            .iter()
            .filter(|(_, docs)| docs.contains(&doc))
            .fold(0, |matched, (bit, _)| matched | 1 << bit)
    }
}

fn recency_bonus(now_secs: i64, created_at: i64) -> f32 {
    let age = (now_secs - created_at).max(0) as f64;
    (RECENCY_WEIGHT as f64 / (1.0 + age / RECENCY_HALF_LIFE_SECS)) as f32
}
