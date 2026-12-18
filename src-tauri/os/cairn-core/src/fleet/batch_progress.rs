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
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SampledProgress {
    pub received_at_ms: u64,
    pub items: Vec<BatchItemProgress>,
}

impl super::Fleet {
    pub fn reported_progress_requests(&self) -> Vec<String> {
        let connections = self.lock_connections();
        let mut requests: Vec<String> = connections
            .values()
            .flat_map(|entry| entry.batch_progress.items.iter())
            .map(|item| item.request_id.clone())
            .collect();
        requests.sort();
        requests.dedup();
        requests
    }

    pub fn batch_progress(&self, request_id: &str) -> Option<SampledProgress> {
        let connections = self.lock_connections();
        connections.values().find_map(|entry| {
            let index = &entry.batch_progress;
            if index.received_at_ms == 0 {
                return None;
            }
            let items: Vec<_> = index
                .items
                .iter()
                .filter(|item| item.request_id == request_id)
                .cloned()
                .collect();
            let runs_it = !items.is_empty()
                || entry
                    .snapshot
                    .executing_requests
                    .iter()
                    .any(|request| request.request_id == request_id);
            runs_it.then_some(SampledProgress {
                received_at_ms: index.received_at_ms,
                items,
            })
        })
    }
}
