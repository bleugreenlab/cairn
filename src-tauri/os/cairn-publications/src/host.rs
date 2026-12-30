use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::publication_port::{PublicationPort, StartRequest};
use cairn_db::storage::publications::Started;
use futures_util::future::BoxFuture;

pub struct PublicationsHost;

impl PublicationPort for PublicationsHost {
    fn boot<'a>(&'a self, orch: &'a Orchestrator) -> BoxFuture<'a, ()> {
        Box::pin(crate::boot(orch))
    }

    fn note_base_advance(&self, orch: &Orchestrator, project_id: &str) {
        crate::note_base_advance(orch, project_id);
    }

    fn start<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_id: &'a str,
        request: StartRequest,
    ) -> BoxFuture<'a, Result<Started, String>> {
        Box::pin(crate::start(orch, project_id, request))
    }

    fn started_by<'a>(
        &'a self,
        orch: &'a Orchestrator,
        start_key: &'a str,
    ) -> BoxFuture<'a, Result<Option<Started>, String>> {
        Box::pin(crate::started_by(orch, start_key))
    }
}
