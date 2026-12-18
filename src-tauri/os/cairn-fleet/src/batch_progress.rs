use cairn_common::batch_progress::BatchItemProgress;

// WHY: every sample replaces the whole list: an item missing from a newer
// sample has exited.
#[derive(Debug, Clone, Default)]
pub struct BatchProgressIndex {
    received_at_ms: u64,
    items: Vec<BatchItemProgress>,
}

impl BatchProgressIndex {
    pub fn adopt(&mut self, items: &[BatchItemProgress], received_at_ms: u64) {
        self.received_at_ms = received_at_ms;
        self.items = items.to_vec();
    }

    pub fn request_ids(&self) -> impl Iterator<Item = &str> {
        self.items.iter().map(|item| item.request_id.as_str())
    }

    pub fn sample(
        &self,
        request_id: &str,
        executing: impl FnOnce() -> bool,
    ) -> Option<SampledProgress> {
        if self.received_at_ms == 0 {
            return None;
        }
        let items: Vec<_> = self
            .items
            .iter()
            .filter(|item| item.request_id == request_id)
            .cloned()
            .collect();
        (!items.is_empty() || executing()).then_some(SampledProgress {
            received_at_ms: self.received_at_ms,
            items,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SampledProgress {
    pub received_at_ms: u64,
    pub items: Vec<BatchItemProgress>,
}
