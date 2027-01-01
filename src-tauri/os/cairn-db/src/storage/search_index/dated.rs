use std::cmp::Reverse;
use std::collections::BinaryHeap;

use tantivy::collector::{Collector, SegmentCollector};
use tantivy::columnar::{Column, StrColumn};
use tantivy::{DocAddress, DocId, Score, SegmentOrdinal, SegmentReader};

use crate::models::SearchOrder;

type Ranked = (Reverse<i64>, String, DocAddress);

pub(super) struct FirstByDate {
    pub limit: usize,
    pub order: SearchOrder,
}

pub(super) struct SegmentFirst {
    limit: usize,
    order: SearchOrder,
    segment: SegmentOrdinal,
    created: Option<Column<i64>>,
    keys: Option<StrColumn>,
    // WHY: a segment's key ordinals sort as its keys do, so strings are read only for the kept
    // documents. Ordinals of different segments do not compare.
    kept: BinaryHeap<(Reverse<i64>, u64, DocId)>,
}

impl Collector for FirstByDate {
    type Fruit = Vec<DocAddress>;
    type Child = SegmentFirst;

    fn for_segment(
        &self,
        segment: SegmentOrdinal,
        reader: &SegmentReader,
    ) -> tantivy::Result<SegmentFirst> {
        let columns = reader.fast_fields();
        Ok(SegmentFirst {
            limit: self.limit,
            order: self.order,
            segment,
            created: columns.i64("created_at").ok(),
            keys: columns.str("source_key")?,
            kept: BinaryHeap::new(),
        })
    }

    fn requires_scoring(&self) -> bool {
        false
    }

    fn merge_fruits(
        &self,
        segments: Vec<tantivy::Result<Vec<Ranked>>>,
    ) -> tantivy::Result<Vec<DocAddress>> {
        let mut all = Vec::new();
        for segment in segments {
            all.extend(segment?);
        }
        all.sort();
        all.truncate(self.limit);
        Ok(all.into_iter().map(|(_, _, address)| address).collect())
    }
}

impl SegmentCollector for SegmentFirst {
    type Fruit = tantivy::Result<Vec<Ranked>>;

    fn collect(&mut self, doc: DocId, _: Score) {
        let created = self.created.as_ref().and_then(|column| column.first(doc));
        let key = self
            .keys
            .as_ref()
            .and_then(|column| column.term_ords(doc).next());
        let entry = (
            Reverse(self.order.precedence(created.unwrap_or(0))),
            key.unwrap_or(u64::MAX),
            doc,
        );
        if self.kept.len() < self.limit {
            self.kept.push(entry);
        } else if let Some(mut last) = self.kept.peek_mut() {
            if entry < *last {
                *last = entry;
            }
        }
    }

    fn harvest(self) -> Self::Fruit {
        let mut ranked = Vec::with_capacity(self.kept.len());
        for (date, ord, doc) in self.kept {
            let mut key = String::new();
            if let Some(column) = self.keys.as_ref().filter(|_| ord != u64::MAX) {
                column.ord_to_str(ord, &mut key)?;
            }
            ranked.push((date, key, DocAddress::new(self.segment, doc)));
        }
        Ok(ranked)
    }
}
