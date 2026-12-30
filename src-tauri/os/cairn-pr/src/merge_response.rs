use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::merge_requests::resolution::with_merge_response_run;

struct MergeResponseGuard<'a> {
    orch: &'a Orchestrator,
    run: Option<&'a str>,
}

impl Drop for MergeResponseGuard<'_> {
    fn drop(&mut self) {
        if let Some(run) = self.run {
            let mut responses = self.orch.resolution_responses().lock().unwrap();
            // WHY: Keep a terminal caller protected until provider handoff or EOF; this write must
            // not tear down the transport for its own reply.
            if responses.get(run) == Some(&None) {
                responses.remove(run);
            }
        }
    }
}

pub async fn preserve_merge_response<T>(
    orch: &Orchestrator,
    response_run_id: Option<&str>,
    operation: impl std::future::Future<Output = T>,
) -> T {
    let _guard = MergeResponseGuard {
        orch,
        run: response_run_id,
    };
    if let Some(run) = response_run_id {
        orch.resolution_responses()
            .lock()
            .unwrap()
            .entry(run.to_owned())
            .or_insert(None);
    }
    with_merge_response_run(response_run_id.map(str::to_owned), operation).await
}
