use super::*;
use crate::backends::start_attempt::StartAttempt;
use cairn_core_base::services::host_network::LOCAL_HOST;
use cairn_core_base::storage::PreparedOrdinaryLaunch;

pub(super) const HOST_OFFLINE_EXIT_REASON: &str = "host_offline";

pub(super) fn attributable_outage(orch: &Orchestrator, attempt: &StartAttempt) -> Option<String> {
    let since = attempt.replayable_handshake_since()?;
    let failed_at = chrono::Utc::now().timestamp();
    let db = orch.db.local.clone();
    let episode = run_db(async move {
        cairn_core_base::storage::host_network::host_network_episode_overlapping(
            &db, LOCAL_HOST, since, failed_at,
        )
        .await
        .map_err(|error| error.to_string())
    });
    match episode {
        Ok(episode) => episode.map(|episode| episode.id),
        Err(error) => {
            log::warn!(
                "could not read this machine's network episodes for a failed start: {error}"
            );
            None
        }
    }
}

#[doc(hidden)]
pub fn owe_successor(
    orch: &Orchestrator,
    launch: &PreparedOrdinaryLaunch,
    episode_id: &str,
    error: &str,
    attempt: &StartAttempt,
) -> Result<bool, String> {
    let launch_json = serde_json::to_string(launch)
        .map_err(|error| format!("serialize the launch a successor replays: {error}"))?;
    let db = orch.db.local.clone();
    let values = (
        launch.run_id.clone(),
        launch.turn_id.clone(),
        launch.job_id.clone(),
        launch.session_id.clone(),
        episode_id.to_string(),
        error.to_string(),
        launch_json,
    );
    let phase = attempt.phase.as_str();
    let handshake_started_at = attempt.handshake_started_at;
    let owed = run_db(async move {
        db.write(move |conn| {
            let (run_id, turn_id, job_id, session_id, episode_id, error, launch_json) =
                values.clone();
            Box::pin(async move {
                let now = chrono::Utc::now().timestamp();
                let pending = conn
                    .query(
                        "SELECT 1 FROM turns WHERE id=?1 AND run_id=?2 AND state='pending'",
                        (turn_id.as_str(), run_id.as_str()),
                    )
                    .await?
                    .next()
                    .await?
                    .is_some();
                if !pending {
                    return Ok(false);
                }
                let ended = conn
                    .execute(
                        "UPDATE runs SET status='exited',exit_reason=?2,error_message=?3,start_phase=?4,
                         handshake_started_at=?5,exited_at=?6,updated_at=?6
                         WHERE id=?1 AND status IN ('starting','live')
                         AND NOT EXISTS (SELECT 1 FROM turns WHERE run_id=?1 AND id!=?7 AND state IN ('pending','running'))",
                        cairn_db::turso::params![
                            run_id.as_str(),
                            HOST_OFFLINE_EXIT_REASON,
                            error.as_str(),
                            phase,
                            handshake_started_at,
                            now,
                            turn_id.as_str()
                        ],
                    )
                    .await?;
                if ended == 0 {
                    return Ok(false);
                }
                conn.execute(
                    "UPDATE turns SET run_id=NULL,updated_at=?3 WHERE id=?1 AND run_id=?2 AND state='pending'",
                    cairn_db::turso::params![turn_id.as_str(), run_id.as_str(), now],
                )
                .await?;
                let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                    conn,
                    &turn_id,
                    cairn_db::stored_status::jobs::HeadTurn::Running,
                    now,
                )
                .await?;
                let _ = cairn_db::stored_status::notifications::turn_state_written(
                    conn,
                    &turn_id,
                    cairn_db::stored_status::notifications::FailureOwner::Operator,
                )
                .await?;
                conn.execute(
                    "INSERT INTO host_offline_relaunches(predecessor_run_id,job_id,session_id,turn_id,episode_id,launch_json,state,created_at)
                     VALUES(?1,?2,?3,?4,?5,?6,'owed',?7)",
                    cairn_db::turso::params![
                        run_id.as_str(),
                        job_id.as_str(),
                        session_id.as_str(),
                        turn_id.as_str(),
                        episode_id.as_str(),
                        launch_json.as_str(),
                        now
                    ],
                )
                .await?;
                conn.on_commit(cairn_db::admission_hint::evidence_changed);
                Ok(true)
            })
        })
        .await
        .map_err(|error| error.to_string())
    })?;
    if owed {
        log::info!(
            "start of run {} ended host_offline: this machine had no network route during its handshake; its turn {} waits for a successor",
            launch.run_id,
            launch.turn_id
        );
        emit_changes(orch, &launch.run_id, &launch.turn_id);
    }
    Ok(owed)
}

fn emit_changes(orch: &Orchestrator, run_id: &str, turn_id: &str) {
    let db = orch.db.local.clone();
    let run_id = run_id.to_string();
    let turn_id = turn_id.to_string();
    let changes = run_db(async move {
        Ok::<_, String>([
            crate::notify::run_db_change_for_id(&db, &run_id, "update").await,
            crate::notify::turn_db_change_for_id(&db, &turn_id, "update").await,
        ])
    });
    for change in changes.into_iter().flatten() {
        let _ = orch.services.emitter.emit("db-change", change);
    }
}

pub(in crate::execution::jobs) fn launch_owed_successors(orch: &Orchestrator) {
    let db = orch.db.local.clone();
    let owed = run_db(async move {
        db.query_all(
            "SELECT predecessor_run_id FROM host_offline_relaunches WHERE state='owed' ORDER BY created_at",
            (),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())
    });
    match owed {
        Ok(owed) => {
            for predecessor in owed {
                launch_owed_successor(orch, &predecessor);
            }
        }
        Err(error) => log::warn!("could not read the successors cut-off starts are owed: {error}"),
    }
}

#[doc(hidden)]
pub fn launch_owed_successor(orch: &Orchestrator, predecessor_run_id: &str) {
    if let Err(error) = try_launch_owed_successor(orch, predecessor_run_id) {
        log::warn!("the successor owed to run {predecessor_run_id} did not launch: {error}");
    }
}

enum Claim {
    Gone,
    Abandoned,
    Launched { project_id: String },
}

fn try_launch_owed_successor(orch: &Orchestrator, predecessor_run_id: &str) -> Result<(), String> {
    let owed = run_db({
        let db = orch.db.local.clone();
        let predecessor = predecessor_run_id.to_string();
        async move {
            db.query_opt(
                "SELECT job_id, session_id, turn_id, launch_json FROM host_offline_relaunches WHERE predecessor_run_id=?1 AND state='owed'",
                (predecessor,),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?)),
            )
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    let Some((job_id, session_id, turn_id, launch_json)) = owed else {
        return Ok(());
    };
    let restored = serde_json::from_str::<PreparedOrdinaryLaunch>(&launch_json)
        .map_err(|error| format!("the owed launch no longer restores: {error}"))
        .and_then(Restored::of);
    let restored = match restored {
        Ok(restored) => restored,
        Err(error) => {
            fail_unrestorable(
                orch,
                predecessor_run_id,
                &job_id,
                &session_id,
                &turn_id,
                &error,
            );
            return Err(error);
        }
    };
    let launch = &restored.launch;

    let launch_lock = orch.job_launch_lock(&launch.job_id);
    let launch_guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let successor_run_id = cairn_common::ids::mint_child(&launch.job_id);
    let claim = run_db({
        let db = orch.db.local.clone();
        let values = (
            predecessor_run_id.to_string(),
            successor_run_id.clone(),
            launch.job_id.clone(),
            launch.session_id.clone(),
            launch.turn_id.clone(),
        );
        async move {
            db.write(move |conn| {
                let (predecessor, successor, job_id, session_id, turn_id) = values.clone();
                Box::pin(async move {
                    let now = chrono::Utc::now().timestamp();
                    let pending = conn
                        .query(
                            "SELECT 1 FROM turns WHERE id=?1 AND state='pending' AND run_id IS NULL",
                            (turn_id.as_str(),),
                        )
                        .await?
                        .next()
                        .await?
                        .is_some();
                    let (state, successor_id) = if pending {
                        ("launched", Some(successor.as_str()))
                    } else {
                        ("abandoned", None)
                    };
                    let claimed = conn
                        .execute(
                            "UPDATE host_offline_relaunches SET state=?2,successor_run_id=?3,settled_at=?4
                             WHERE predecessor_run_id=?1 AND state='owed'",
                            cairn_db::turso::params![predecessor.as_str(), state, successor_id, now],
                        )
                        .await?;
                    if claimed == 0 {
                        return Ok(Claim::Gone);
                    }
                    if !pending {
                        return Ok(Claim::Abandoned);
                    }
                    let (issue_id, project_id, start_mode) = {
                        let mut rows = conn
                            .query(
                                "SELECT r.issue_id, COALESCE(r.project_id, j.project_id), r.start_mode
                                 FROM runs r JOIN jobs j ON j.id = r.job_id WHERE r.id=?1",
                                (predecessor.as_str(),),
                            )
                            .await?;
                        let row = rows.next().await?.ok_or_else(|| {
                            cairn_core_base::storage::DbError::internal("owed successor's predecessor run is gone")
                        })?;
                        (row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?)
                    };
                    let project_id = project_id.ok_or_else(|| {
                        cairn_core_base::storage::DbError::internal("owed successor's job has no project")
                    })?;
                    super::super::persistence::insert_run_conn(
                        conn,
                        &super::super::persistence::RunInsert {
                            run_id: successor.clone(),
                            issue_id,
                            project_id: Some(project_id.clone()),
                            job_id: Some(job_id),
                            status: "starting".to_string(),
                            session_id: Some(session_id),
                            started_at: None,
                            created_at: now as i32,
                            updated_at: now as i32,
                            start_mode,
                            warn_existing_active: false,
                        },
                    )
                    .await?;
                    conn.execute(
                        "UPDATE turns SET run_id=?1,updated_at=?3 WHERE id=?2 AND state='pending' AND run_id IS NULL",
                        cairn_db::turso::params![successor.as_str(), turn_id.as_str(), now],
                    )
                    .await?;
                    let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                        conn,
                        &turn_id,
                        cairn_db::stored_status::jobs::HeadTurn::Running,
                        now,
                    )
                    .await?;
                    let _ = cairn_db::stored_status::notifications::turn_state_written(
                        conn,
                        &turn_id,
                        cairn_db::stored_status::notifications::FailureOwner::Operator,
                    )
                    .await?;
                    Ok(Claim::Launched { project_id })
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    let project_id = match claim {
        Claim::Gone => return Ok(()),
        Claim::Abandoned => {
            log::info!(
                "the successor owed to run {predecessor_run_id} was abandoned: its turn {} was settled first",
                launch.turn_id
            );
            return Ok(());
        }
        Claim::Launched { project_id } => project_id,
    };
    // WHY: Keep the successor owned for reconciliation between unlocking and durable admission.
    let launch_claim = orch.claim_job_launch(&launch.job_id, &successor_run_id);
    drop(launch_guard);
    emit_changes(orch, &successor_run_id, &launch.turn_id);

    let identity_override = launch.identity_override.clone().map(|metadata| {
        let mut identity = orch
            .resolve_identity_for_project(Some(&project_id), None)
            .unwrap_or_else(|| cairn_core_base::identity::RuntimeIdentity {
                user_id: metadata.user_id.clone(),
                email: metadata.email.clone(),
                name: metadata.name.clone(),
                claude_auth: None,
                codex_auth: None,
                github_token: None,
            });
        apply_prepared_identity_metadata(&mut identity, metadata);
        identity
    });
    let mut prepared = restored.into_successor(successor_run_id, project_id, launch_claim);
    log::info!(
        "launching run {} as the successor of run {predecessor_run_id}, cut off by this machine's outage",
        prepared.run_id
    );
    if let Err(error) = enqueue_or_start(orch, &mut prepared, identity_override) {
        terminalize_failed_start(
            orch,
            &prepared.run_id,
            &prepared.session_id,
            &prepared.job_id,
            &prepared.turn_id,
            &error,
            TurnDelivery::Unknown,
            prepared.launch_claim.take(),
            None,
        );
        return Err(error);
    }
    Ok(())
}

struct Restored {
    launch: PreparedOrdinaryLaunch,
    agent_config: Option<AgentConfig>,
    artifact_schema_info: Option<OutputSchemaInfo>,
}

impl Restored {
    fn of(launch: PreparedOrdinaryLaunch) -> Result<Self, String> {
        let agent_config =
            serde_json::from_value(launch.agent_config.clone()).map_err(|error| {
                format!("the owed launch's agent config no longer restores: {error}")
            })?;
        let artifact_schema_info = launch
            .output_schema
            .clone()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|error| {
                format!("the owed launch's output schema no longer restores: {error}")
            })?;
        Ok(Self {
            launch,
            agent_config,
            artifact_schema_info,
        })
    }

    fn into_successor(
        self,
        run_id: String,
        project_id: String,
        launch_claim: crate::orchestrator::JobLaunchClaim,
    ) -> PreparedJob {
        let launch = self.launch;
        PreparedJob {
            launch_branch: launch.launch_branch,
            resume_json: launch.resume_json,
            initial_input_is_operator: launch.initial_input_is_operator,
            credential_access: prepared_credential_access(launch.credential_prompt_allowed),
            login_account: launch.login_account_id,
            job_id: launch.job_id,
            project_id,
            run_id,
            session_id: launch.session_id,
            session_start: session_start_of(launch.session_start),
            prompt: launch.prompt,
            job_model: (!launch.model.is_empty()).then(|| Model::new(launch.model)),
            agent_config: self.agent_config,
            artifact_schema_info: self.artifact_schema_info,
            execution_id: (!launch.execution_id.is_empty()).then_some(launch.execution_id),
            turn_id: launch.turn_id,
            start_reason: launch.reason,
            origin: launch.origin,
            launch_claim: Some(launch_claim),
        }
    }
}

fn fail_unrestorable(
    orch: &Orchestrator,
    predecessor_run_id: &str,
    job_id: &str,
    session_id: &str,
    turn_id: &str,
    error: &str,
) {
    let settled = run_db({
        let db = orch.db.local.clone();
        let values = (
            predecessor_run_id.to_string(),
            turn_id.to_string(),
            error.to_string(),
        );
        async move {
            db.write(move |conn| {
                let (predecessor, turn_id, error) = values.clone();
                Box::pin(async move {
                    let now = chrono::Utc::now().timestamp();
                    let settled = conn
                        .execute(
                            "UPDATE host_offline_relaunches SET state='failed',failure=?2,settled_at=?3
                             WHERE predecessor_run_id=?1 AND state='owed'",
                            cairn_db::turso::params![predecessor.as_str(), error.as_str(), now],
                        )
                        .await?;
                    if settled == 0 {
                        return Ok(false);
                    }
                    conn.execute(
                        "UPDATE turns SET run_id=?1,updated_at=?3 WHERE id=?2 AND state='pending' AND run_id IS NULL",
                        cairn_db::turso::params![predecessor.as_str(), turn_id.as_str(), now],
                    )
                    .await?;
                    let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                        conn,
                        &turn_id,
                        cairn_db::stored_status::jobs::HeadTurn::Running,
                        now,
                    )
                    .await?;
                    let _ = cairn_db::stored_status::notifications::turn_state_written(
                        conn,
                        &turn_id,
                        cairn_db::stored_status::notifications::FailureOwner::Operator,
                    )
                    .await?;
                    Ok(true)
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    });
    match settled {
        Ok(true) => terminalize_failed_start(
            orch,
            predecessor_run_id,
            session_id,
            job_id,
            turn_id,
            error,
            TurnDelivery::Unknown,
            None,
            None,
        ),
        Ok(false) => {}
        Err(settle_error) => log::warn!(
            "could not settle the unrestorable successor owed to run {predecessor_run_id}: {settle_error}"
        ),
    }
}
