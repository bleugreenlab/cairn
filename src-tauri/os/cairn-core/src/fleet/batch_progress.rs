use cairn_fleet::batch_progress::SampledProgress;

impl super::Fleet {
    pub fn reported_progress_requests(&self) -> Vec<String> {
        let connections = self.lock_connections();
        let mut requests: Vec<String> = connections
            .values()
            .flat_map(|entry| entry.batch_progress.request_ids())
            .map(str::to_owned)
            .collect();
        requests.sort();
        requests.dedup();
        requests
    }

    pub fn batch_progress(&self, request_id: &str) -> Option<SampledProgress> {
        let connections = self.lock_connections();
        connections.values().find_map(|entry| {
            entry.batch_progress.sample(request_id, || {
                entry
                    .snapshot
                    .executing_requests
                    .iter()
                    .any(|request| request.request_id == request_id)
            })
        })
    }
}
