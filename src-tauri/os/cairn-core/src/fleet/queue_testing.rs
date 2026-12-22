use cairn_fleet::queue::*;

/// Test seams on the fleet that drive this queue's own transitions. Kept here,
/// off the executor wire path, because they change nothing a peer receives.
#[cfg(any(test, feature = "test-utils"))]
impl super::Fleet {
    /// Put one command batch for `job_id` in the queue exactly as a real
    /// dispatch leaves it: offered to the colocated executor attached at
    /// `generation`, then claimed by it. For tests outside this crate that
    /// need a running batch a job-level cancel must reach.
    pub fn claim_job_command_for_test(
        &self,
        request_id: &str,
        job_id: &str,
        generation: u64,
    ) -> tokio::sync::oneshot::Receiver<super::CellOutcome> {
        // An agent's run batch, as `mcp::handlers::run` submits one.
        self.claim_job_work_for_test(
            request_id,
            job_id,
            generation,
            super::CellPriority::AgentInteractive,
        )
    }

    /// [`Self::claim_job_command_for_test`] at `priority`: a check lane of the
    /// job at `ReviewCheck` or `WriteCheck`.
    pub fn claim_job_work_for_test(
        &self,
        request_id: &str,
        job_id: &str,
        generation: u64,
        priority: super::CellPriority,
    ) -> tokio::sync::oneshot::Receiver<super::CellOutcome> {
        let now = cairn_fleet::unix_time_ms();
        let request = super::CellRequest {
            request_id: request_id.into(),
            attempt_id: format!("{request_id}-attempt"),
            project_id: "p".into(),
            repository: super::RepositoryLocator::ColocatedPath {
                project_id: "p".into(),
                repository_id: "p".into(),
                absolute_path: "/repo".into(),
            },
            base_commit: "base".into(),
            command: "cargo test --workspace".into(),
            command_class: cairn_common::executor_protocol::CellCommandClass::CargoTest,
            placement_work_class: super::PlacementWorkClass::AgentSessions,
            owner: None,
            cwd: String::new(),
            env: Vec::new(),
            priority,
            wait_horizon_unix_ms: now + 60_000,
            waiting_since_unix_ms: 0,
            timeout_ms: 60_000,
            mutation_policy: super::MutationPolicy::PureVerdict,
            requesting_job_id: Some(job_id.into()),
            affinity_key: None,
            executor: None,
            pinned_executor_id: None,
            placement_mobility: Default::default(),
            verdict_platforms: Vec::new(),
            avoided_executor_ids: Vec::new(),
            project_requirements: Default::default(),
            sealed_workspace_check: None,
            command_resource_identity: None,
            resource_reservation: Default::default(),
            learned_estimate: None,
            scratch_sync: None,
            pin_basis: None,
            explicit_executor_name: None,
            resident_executor_id: None,
            home_affinity: None,
            publication: None,
            project_caches: None,
            required_peer_features: Vec::new(),
            fenced_spawn: false,
        };
        let (entry_id, receiver) = self
            .queue
            .enqueue(
                NewEntry {
                    request,
                    admission_kind: super::CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: cairn_fleet::seat::Seat::Ordinary,
                },
                now,
            )
            .expect("a fresh request identity enqueues");
        assert!(self.queue.offer(
            &entry_id,
            super::COLOCATED_EXECUTOR_ID,
            super::COLOCATED_EXECUTOR_ID,
            generation,
            now
        ));
        assert_eq!(
            self.queue
                .claim(&entry_id, super::COLOCATED_EXECUTOR_ID, generation, now),
            ClaimVerdict::Granted
        );
        receiver
    }

    /// Put one command batch in the queue as a request the colocated machine
    /// refused for its project's provisioning hold, `holder` having taken it:
    /// queued, claimed by nobody.
    pub fn decline_for_provisioning_for_test(
        &self,
        request_id: &str,
        holder: &str,
        generation: u64,
    ) -> tokio::sync::oneshot::Receiver<super::CellOutcome> {
        let now = cairn_fleet::unix_time_ms();
        let (entry_id, receiver) = self
            .queue
            .enqueue(
                NewEntry {
                    request: super::CellRequest {
                        request_id: request_id.into(),
                        attempt_id: format!("{request_id}-attempt"),
                        project_id: "p".into(),
                        repository: super::RepositoryLocator::ColocatedPath {
                            project_id: "p".into(),
                            repository_id: "p".into(),
                            absolute_path: "/repo".into(),
                        },
                        base_commit: "base".into(),
                        command: "bun run codex:pin status".into(),
                        command_class: cairn_common::executor_protocol::CellCommandClass::Other,
                        placement_work_class: super::PlacementWorkClass::AgentSessions,
                        owner: None,
                        cwd: String::new(),
                        env: Vec::new(),
                        priority: super::CellPriority::AgentInteractive,
                        wait_horizon_unix_ms: now + 60_000,
                        waiting_since_unix_ms: 0,
                        timeout_ms: 60_000,
                        mutation_policy: super::MutationPolicy::PureVerdict,
                        requesting_job_id: None,
                        affinity_key: None,
                        executor: None,
                        pinned_executor_id: None,
                        placement_mobility: Default::default(),
                        verdict_platforms: Vec::new(),
                        avoided_executor_ids: Vec::new(),
                        project_requirements: Default::default(),
                        sealed_workspace_check: None,
                        command_resource_identity: None,
                        resource_reservation: Default::default(),
                        learned_estimate: None,
                        scratch_sync: None,
                        pin_basis: None,
                        explicit_executor_name: None,
                        resident_executor_id: None,
                        home_affinity: None,
                        publication: None,
                        project_caches: None,
                        required_peer_features: Vec::new(),
                        fenced_spawn: false,
                    },
                    admission_kind: super::CellAdmissionKind::Command,
                    interactive: true,
                    execution_residency: None,
                    hosted_work: None,
                    seat: cairn_fleet::seat::Seat::Ordinary,
                },
                now,
            )
            .expect("a fresh request identity enqueues");
        assert!(self.queue.offer(
            &entry_id,
            super::COLOCATED_EXECUTOR_ID,
            super::COLOCATED_EXECUTOR_ID,
            generation,
            now
        ));
        let recorded = self.queue.decline(&entry_id, super::COLOCATED_EXECUTOR_ID, generation, super::DeclineReason::ProjectProvisioning, Some(format!(
                "project p is provisioning for request {holder}; a project provisions one cell at a time"
            )), None, now);
        assert!(matches!(recorded, DeclineRecord::Recorded { .. }));
        receiver
    }
}
