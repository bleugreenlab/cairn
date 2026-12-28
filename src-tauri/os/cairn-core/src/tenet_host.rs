use std::collections::HashSet;
use std::sync::Arc;

use cairn_attention::runtime::RecipientHost;
use cairn_core_base::services::EventEmitter;
use cairn_core_base::storage::LocalDb;
use cairn_embeddings::{Corpus, Embed, EmbedFailure, Embedded, Lane, Purpose, VectorKey};
use cairn_platform::stack::BoxFuture;
use cairn_tenets::evidence::digest::MergeDigest;
use cairn_tenets::evidence::worker::EvidenceDeps;
use cairn_tenets::TenetHost;

use crate::attention_host::CoreRecipients;
use crate::models::decision::{Decision, DecisionFailure, DecisionNode};
use crate::models::DeliveryUrgency;
use crate::orchestrator::Orchestrator;

impl TenetHost for Orchestrator {
    fn now(&self) -> i64 {
        self.services.clock.now()
    }

    fn emitter(&self) -> &dyn EventEmitter {
        self.services.emitter.as_ref()
    }

    fn recipients(&self) -> Arc<dyn RecipientHost> {
        Arc::new(CoreRecipients)
    }

    fn nudge(&self, job_id: &str) -> Result<(), String> {
        crate::messages::delivery::nudge_job_for_urgency(self, job_id, DeliveryUrgency::Steer)
            .map(|_| ())
    }
}

pub struct EvidenceHost {
    orch: Orchestrator,
    embedder: Arc<dyn Embed>,
    device: String,
}

impl EvidenceHost {
    pub async fn new(orch: Orchestrator) -> Result<Self, String> {
        let anon = orch.anon_device_manager.clone();
        let device = tokio::task::spawn_blocking(move || anon.device_id())
            .await
            .map_err(|error| format!("could not resolve this machine's id: {error}"))?;
        let embedder = orch.embedder();
        Ok(Self {
            orch,
            embedder,
            device,
        })
    }
}

impl TenetHost for EvidenceHost {
    fn now(&self) -> i64 {
        self.orch.now()
    }

    fn emitter(&self) -> &dyn EventEmitter {
        self.orch.emitter()
    }

    fn recipients(&self) -> Arc<dyn RecipientHost> {
        self.orch.recipients()
    }

    fn nudge(&self, job_id: &str) -> Result<(), String> {
        self.orch.nudge(job_id)
    }
}

impl EvidenceDeps for EvidenceHost {
    fn this_device(&self) -> String {
        self.device.clone()
    }

    fn dbs<'a>(&'a self) -> BoxFuture<'a, Vec<Arc<LocalDb>>> {
        Box::pin(async move { self.orch.db.all_dbs().await })
    }

    fn embed<'a>(
        &'a self,
        purpose: Purpose,
        texts: Vec<String>,
    ) -> BoxFuture<'a, Result<Embedded, EmbedFailure>> {
        Box::pin(async move {
            self.embedder
                .embed(Lane::Background, Corpus::Resources, purpose, texts)
                .await
        })
    }

    fn embed_at<'a>(
        &'a self,
        generation: u64,
        purpose: Purpose,
        texts: Vec<String>,
    ) -> BoxFuture<'a, Result<Embedded, EmbedFailure>> {
        Box::pin(async move {
            self.embedder
                .embed_at(
                    generation,
                    Lane::Background,
                    Corpus::Resources,
                    purpose,
                    texts,
                )
                .await
        })
    }

    fn embedding_generation(&self) -> u64 {
        self.embedder.generation()
    }

    fn guard_embeddings<'a>(
        &'a self,
        generation: u64,
    ) -> BoxFuture<'a, Result<Option<tokio::sync::OwnedMutexGuard<()>>, EmbedFailure>> {
        Box::pin(async move { self.embedder.guard_generation(generation).await })
    }

    fn vector_key(&self) -> Option<VectorKey> {
        self.embedder.active(Corpus::Resources)
    }

    fn judge<'a>(
        &'a self,
        project_id: &'a str,
        decision: &'a DecisionNode,
        input: &'a str,
    ) -> BoxFuture<'a, Result<Decision, DecisionFailure>> {
        Box::pin(async move {
            self.orch
                .decide(Some(project_id), decision, input.to_string())
                .await
        })
    }

    fn decision_inputs<'a>(&'a self, project_id: &'a str) -> BoxFuture<'a, Result<String, String>> {
        Box::pin(async move {
            let orch = self.orch.clone();
            let project_id = project_id.to_string();
            tokio::task::spawn_blocking(move || orch.decision_inputs(Some(&project_id)))
                .await
                .map_err(|error| format!("the decision inputs read failed: {error}"))?
        })
    }

    fn merge_digest<'a>(
        &'a self,
        project_id: &'a str,
        commit: &'a str,
        anchors: &'a HashSet<String>,
    ) -> BoxFuture<'a, Result<Option<MergeDigest>, String>> {
        Box::pin(async move {
            let store =
                crate::runs::branch::resolve_for_project_read(&self.orch, project_id, "main")
                    .await?;
            let objects = store.object_repository_path;
            let commit = commit.to_string();
            let anchors = anchors.clone();
            tokio::task::spawn_blocking(move || {
                cairn_tenets::evidence::digest::digest_at(&objects, &commit, &anchors)
            })
            .await
            .map_err(|error| format!("the merge digest read failed: {error}"))?
            .map(Some)
        })
    }
}

pub(crate) fn spawn_evidence_worker(orch: Orchestrator) {
    let hint = orch.tenet_evidence_hint();
    cairn_common::task::spawn(async move {
        match EvidenceHost::new(orch).await {
            Ok(host) => cairn_tenets::evidence::run(&host, hint).await,
            Err(error) => log::warn!("tenet evidence worker {error}"),
        }
    });
}
