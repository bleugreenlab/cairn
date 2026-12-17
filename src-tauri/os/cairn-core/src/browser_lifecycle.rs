//! Engine wiring for browser cleanup after durable job completion.

use cairn_core_base::browsers::close_browsers_of_ended_jobs;

fn ended_job_sweep_sender(
) -> &'static std::sync::Mutex<Option<tokio::sync::mpsc::UnboundedSender<()>>> {
    static SENDER: std::sync::OnceLock<
        std::sync::Mutex<Option<tokio::sync::mpsc::UnboundedSender<()>>>,
    > = std::sync::OnceLock::new();
    SENDER.get_or_init(|| std::sync::Mutex::new(None))
}

fn notify_job_ended() {
    if let Ok(sender) = ended_job_sweep_sender().lock() {
        if let Some(sender) = sender.as_ref() {
            let _ = sender.send(());
        }
    }
}

/// Start the task that enforces [`close_browsers_of_ended_jobs`] live: one pass
/// after each committed job end (`cairn_db::job_end_hint`), coalesced. Runner
/// start-up installs this first and then runs one pass itself, which reconciles
/// rows whose job ended while no runner was listening.
pub fn spawn_ended_job_browser_sweep(orch: crate::orchestrator::Orchestrator) {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    if let Ok(mut sender) = ended_job_sweep_sender().lock() {
        *sender = Some(tx);
    }
    cairn_db::job_end_hint::install(notify_job_ended);
    cairn_common::task::spawn(async move {
        while rx.recv().await.is_some() {
            while rx.try_recv().is_ok() {}
            match close_browsers_of_ended_jobs(
                &orch.db.local,
                &orch.browser_network,
                orch.browser_command_tx.as_ref(),
                &*orch.services.emitter,
            )
            .await
            {
                Ok(0) => {}
                Ok(count) => log::info!("Closed {count} browser(s) of ended jobs"),
                Err(error) => log::warn!("Failed to close browsers of ended jobs: {error}"),
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use cairn_core_base::browsers::*;
    use cairn_core_base::storage::LocalDb;
    use cairn_db::turso::params;
    use tempfile::tempdir;

    async fn orch_with_jobs() -> (
        crate::orchestrator::Orchestrator,
        tokio::sync::mpsc::UnboundedReceiver<BrowserCommand>,
        tempfile::TempDir,
    ) {
        let dir = tempdir().unwrap();
        let local = LocalDb::open_migrated_for_test(dir.path().join("ended-jobs.db"))
            .await
            .unwrap();
        local
            .execute_script(
                "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
                 INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
                   VALUES('p','w','P','p','',1,1);
                 INSERT INTO jobs(id,project_id,status,created_at,updated_at) VALUES
                   ('j-complete','p','complete',1,1),
                   ('j-failed','p','failed',1,1),
                   ('j-cancelled','p','cancelled',1,1),
                   ('j-idle','p','idle',1,1),
                   ('j-running','p','running',1,1);",
            )
            .await
            .unwrap();
        let search = std::sync::Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(tempdir().unwrap().keep())
                .unwrap(),
        );
        let db = std::sync::Arc::new(cairn_core_base::db::DbState::new(
            std::sync::Arc::new(local),
            search,
        ));
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let orch = crate::orchestrator::OrchestratorBuilder::new(
            db,
            std::sync::Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new().build(),
            ),
            dir.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .browser_command_tx(Some(tx))
        .build();
        (orch, rx, dir)
    }

    /// A job's browsers live as long as the job: the ended ones (complete,
    /// failed, cancelled) are closed and their webviews released; idle and
    /// running jobs and project browsers keep theirs. The same pass is the
    /// start-up reconcile, so it is idempotent, and the closed row keeps its URL
    /// for a resumed job's next write to reopen at.
    #[tokio::test]
    async fn ended_jobs_close_their_browsers_and_live_ones_keep_theirs() {
        let (orch, mut rx, _dir) = orch_with_jobs().await;
        let db = &orch.db.local;
        let mut ids = std::collections::HashMap::new();
        for job in [
            "j-complete",
            "j-failed",
            "j-cancelled",
            "j-idle",
            "j-running",
        ] {
            let (browser, _) = ensure_open_browser(
                db,
                BrowserScope::Job(job.to_string()),
                "default",
                Some(format!("http://localhost/{job}")),
                10,
            )
            .await
            .unwrap();
            ids.insert(job, browser);
        }
        let (pane, _) =
            ensure_open_browser(db, BrowserScope::Project("p".into()), "main", None, 10)
                .await
                .unwrap();

        assert_eq!(
            close_browsers_of_ended_jobs(
                &orch.db.local,
                &orch.browser_network,
                orch.browser_command_tx.as_ref(),
                &*orch.services.emitter
            )
            .await
            .unwrap(),
            3
        );

        let mut closed = Vec::new();
        while let Ok(command) = rx.try_recv() {
            match command {
                BrowserCommand::Close { id, label } => closed.push((id, label)),
                other => panic!("unexpected command {other:?}"),
            }
        }
        closed.sort();
        let mut expected: Vec<_> = ["j-complete", "j-failed", "j-cancelled"]
            .iter()
            .map(|job| (ids[job].id.clone(), ids[job].webview_label.clone()))
            .collect();
        expected.sort();
        assert_eq!(closed, expected);

        for (job, browser) in &ids {
            let row = get_browser(db, &browser.id).await.unwrap().unwrap();
            let live = matches!(*job, "j-idle" | "j-running");
            assert_eq!(row.status == STATUS_OPEN, live, "{job}");
            assert_eq!(
                row.url.as_deref(),
                Some(format!("http://localhost/{job}").as_str())
            );
        }
        assert_eq!(
            get_browser(db, &pane.id).await.unwrap().unwrap().status,
            STATUS_OPEN
        );

        assert_eq!(
            close_browsers_of_ended_jobs(
                &orch.db.local,
                &orch.browser_network,
                orch.browser_command_tx.as_ref(),
                &*orch.services.emitter
            )
            .await
            .unwrap(),
            0
        );
        assert!(rx.try_recv().is_err());

        let (reopened, inserted) = ensure_open_browser(
            db,
            BrowserScope::Job("j-complete".into()),
            "default",
            None,
            20,
        )
        .await
        .unwrap();
        assert!(!inserted);
        assert_eq!(reopened.url.as_deref(), Some("http://localhost/j-complete"));
    }

    /// The live edge: the one call every job-status writer makes hints the
    /// browser sweep after commit when the status ends the job, and only then.
    #[tokio::test(flavor = "current_thread")]
    async fn a_job_status_write_that_ends_the_job_hints_the_browser_sweep() {
        let (orch, _rx, _dir) = orch_with_jobs().await;
        let write = |status: &'static str| {
            orch.db.local.write(move |conn| {
                Box::pin(async move {
                    conn.execute(
                        "UPDATE jobs SET status = ?1 WHERE id = 'j-running'",
                        params![status],
                    )
                    .await?;
                    let _ = cairn_db::stored_status::notifications::job_status_written(
                        conn,
                        "j-running",
                        status,
                    )
                    .await?;
                    Ok(())
                })
            })
        };
        let before = cairn_db::job_end_hint::sent_on_this_thread();
        write("idle").await.unwrap();
        assert_eq!(cairn_db::job_end_hint::sent_on_this_thread(), before);
        write("complete").await.unwrap();
        assert_eq!(cairn_db::job_end_hint::sent_on_this_thread(), before + 1);
    }
}
