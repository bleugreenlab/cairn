use cairn_common::executor_protocol::{CellRequest, ObjectTransferCoordinate};
use cairn_core_base::object_plane::{PendingObjectRoute, REPLICATION_REQUEST_PREFIX};

pub(crate) mod grant_signer;

pub(super) struct ObjectRouteIssuer<'a> {
    pub fleet: &'a crate::fleet::Fleet,
    pub plane: &'a cairn_core_base::object_plane::ObjectPlaneState,
    pub signer: &'a grant_signer::GrantSigner,
    pub principal: &'a dyn Fn() -> cairn_common::identity::PrincipalRef,
    pub replicate: &'a dyn Fn(&cairn_common::executor_protocol::RepositoryIdentity, &str),
}

pub(super) fn mint_object_routes(
    issuer: ObjectRouteIssuer<'_>,
    request: &CellRequest,
    executor_id: &str,
    generation: u64,
    routes: &mut Vec<cairn_common::executor_protocol::ObjectMirrorRoute>,
) -> Option<PendingObjectRoute> {
    use cairn_common::executor_protocol::{ObjectMirrorRoute, RepositoryLocator};
    use cairn_common::object_grant::{ObjectGrantScope, UnsignedObjectGrant, GRANT_TTL_SECS};

    if !matches!(request.repository, RepositoryLocator::ManagedObjects { .. }) {
        return None;
    }
    let repository = request.repository.identity();
    let Some(target) =
        issuer
            .fleet
            .route_for(&repository, &request.base_commit, executor_id, generation)
    else {
        (issuer.replicate)(&repository, &request.base_commit);
        return None;
    };
    let slot = issuer.plane.grant_events.reserve_issued()?;
    let issued_at = grant_signer::now();
    let claims = UnsignedObjectGrant {
        grant_id: uuid::Uuid::new_v4().to_string(),
        issuer: (issuer.principal)(),
        audience: target.audience.clone(),
        principal: target.principal,
        jkt: target.jkt,
        scope: ObjectGrantScope::FetchCommit {
            repository,
            want_commit: request.base_commit.clone(),
        },
        request_id: request.request_id.clone(),
        attempt_id: request.attempt_id.clone(),
        issued_at,
        expires_at: issued_at + GRANT_TTL_SECS,
    };
    let grant = issuer.signer.mint(&target.kid, claims.clone())?;
    routes.push(ObjectMirrorRoute {
        mirror: target.audience,
        endpoints: target.serving.endpoints,
        spki_sha256: target.serving.spki_sha256,
        grant,
    });
    Some(PendingObjectRoute::new(slot, claims))
}

impl super::Orchestrator {
    #[cfg(any(test, feature = "test-utils"))]
    pub fn mint_delivered_object_route(
        &self,
        request: &CellRequest,
        executor_id: &str,
        generation: u64,
    ) -> Option<cairn_common::executor_protocol::ObjectMirrorRoute> {
        let mut routes = Vec::new();
        cairn_fleet::host::ResidencyHost::issue_object_route(
            self.residency_ports().as_ref(),
            request,
            executor_id,
            generation,
            &mut routes,
        )?
        .delivered(&self.object_plane);
        routes.pop()
    }

    pub async fn authorizes_object_delta_upload(
        &self,
        coordinate: &ObjectTransferCoordinate,
        base_commit: &str,
    ) -> Result<(), String> {
        if coordinate
            .request_id
            .starts_with(REPLICATION_REQUEST_PREFIX)
        {
            return Err("a replication transfer only fetches; it uploads no delta".into());
        }
        self.authorize_batch_object_transfer(coordinate, base_commit, true)
            .await
    }

    pub async fn authorizes_object_fetch(
        &self,
        coordinate: &ObjectTransferCoordinate,
        want_commit: &str,
    ) -> Result<(), String> {
        self.authorize_batch_object_transfer(coordinate, want_commit, false)
            .await
    }

    async fn authorize_batch_object_transfer(
        &self,
        coordinate: &ObjectTransferCoordinate,
        base_commit: &str,
        uploading: bool,
    ) -> Result<(), String> {
        if self.authorizes_object_transfer(coordinate, base_commit) {
            return Ok(());
        }
        // WHY: This runner retires its own attempts in memory, sometimes before their rows settle,
        // so a row may authorize only a batch an earlier runner placed.
        if coordinate
            .request_id
            .starts_with(REPLICATION_REQUEST_PREFIX)
            || crate::runs::batches::detached::placed_here(&coordinate.request_id)
        {
            return Err(if uploading {
                self.object_plane.request_refusal_reason(coordinate)
            } else {
                "no active grant on this link matches the requested repository and commit".into()
            });
        }
        crate::runs::batches::adopted::authorize_transfer_from_grant(
            self,
            coordinate,
            base_commit,
            uploading,
        )
        .await
    }

    pub fn authorizes_object_transfer(
        &self,
        coordinate: &ObjectTransferCoordinate,
        base_commit: &str,
    ) -> bool {
        if self.object_plane.authorizes(coordinate, base_commit) {
            return true;
        }
        let claimed_here = self
            .fleet
            .claim_binding(&coordinate.request_id, &coordinate.attempt_id)
            .is_some_and(|(executor_id, generation)| {
                executor_id == coordinate.executor_id
                    && generation == coordinate.connection_generation
            });
        claimed_here
            && self.object_plane.carry_request(coordinate)
            && self.object_plane.authorizes(coordinate, base_commit)
    }
}
