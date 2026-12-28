use super::*;
use crate::execution::main_incidents_store::{
    self as store, IncidentDraft, OPEN_INCIDENT_ISSUE_SQL,
};
use crate::issues::status::{live_work_for_issue, update_status, ResolutionActor};
use cairn_core_base::storage::DbResult;

const CLASS: &str = "infrastructure";
const IDENTITY: &str = "cadence-pass";
const SIGNATURE: &str = "pass-before-lanes";

fn fingerprint() -> String {
    incidents::digest(&[CLASS, IDENTITY, SIGNATURE])
}

pub(super) async fn announce(
    orch: &Orchestrator,
    project_id: &str,
    scope: &LaneScope,
    cause: &str,
) {
    let Ok(db) = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id).await else {
        return;
    };
    let Ok(context) = crate::config::project_source_context::ProjectSourceContext::load_in(
        &db,
        &orch.config_dir,
        project_id,
    )
    .await
    else {
        return;
    };
    if context.is_workspace() {
        return;
    }
    let Some(checks) = crate::config::project_settings::load_checks(&context.source()) else {
        return;
    };
    let lanes: Vec<CadenceLane> = cadence_lanes(&checks)
        .into_iter()
        .filter(|lane| scope.includes(lane))
        .collect();
    if lanes.is_empty() {
        return;
    }
    let Ok(project_key) = project_key(&db, project_id).await else {
        return;
    };
    report(
        orch,
        &db,
        project_id,
        &project_key,
        &lanes,
        cause,
        orch.fleet.runner_stopping_since(),
    )
    .await;
}

async fn report(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    lanes: &[CadenceLane],
    cause: &str,
    stopping_since: Option<u64>,
) {
    let verdict = cancelled_by_restart(
        CadenceVerdict::Death {
            row: None,
            cause: format!("the cadence pass failed before any lane could run: {cause}"),
        },
        stopping_since,
    );
    let now = now_ms();
    let filing = match &verdict {
        CadenceVerdict::Death { cause, .. } => {
            file(orch, db, project_id, project_key, lanes, cause, now).await
        }
        _ => Filing::default(),
    };
    let previous_filing_notice = orch
        .main_cadence
        .lock()
        .unwrap()
        .filing_notices
        .get(project_id)
        .copied();
    let filing_news = filing.news && filing_notice_due(orch, project_id, &filing.note, now);

    let mut threads: BTreeMap<&str, Vec<&CadenceLane>> = BTreeMap::new();
    for lane in lanes {
        threads.entry(&lane.notify).or_default().push(lane);
    }
    let mut undelivered = false;
    for (thread, lanes) in threads {
        let heard = settle_lanes(orch, project_id, &lanes, &verdict, now);
        if let Some(content) = render(orch, &heard, &verdict, &filing.note, filing_news, now) {
            if let Err(error) = try_deliver(orch, db, project_id, thread, &content).await {
                log::error!("{error}; undelivered:\n{content}");
                restore_lanes(orch, project_id, heard);
                undelivered = true;
                continue;
            }
        }
        for lane in heard {
            let Some(interruption) = lane.rearmed else {
                continue;
            };
            if acknowledge_interruption(&orch.db.local, project_id, &interruption, true).await {
                restart_streaks::refresh(orch, project_id, &lane.lane.check, &lane.lane.platform)
                    .await;
            }
        }
    }
    if undelivered && filing_news {
        let mut slots = orch.main_cadence.lock().unwrap();
        match previous_filing_notice {
            Some(at) => slots.filing_notices.insert(project_id.to_string(), at),
            None => slots.filing_notices.remove(project_id),
        };
    }
}

struct HeardLane<'a> {
    lane: &'a CadenceLane,
    previous_standing: Option<Standing>,
    rearmed: Option<Interruption>,
    streak: Option<restart_streaks::RestartStreak>,
    wake: Wake,
}

impl HeardLane<'_> {
    fn wake(&self, verdict: &CadenceVerdict) -> Wake {
        let escalated = self
            .streak
            .as_ref()
            .is_some_and(|streak| streak.cancels.len() >= 2);
        match verdict {
            CadenceVerdict::Cancelled { .. } if escalated => Wake::Quiet,
            _ if self.rearmed.is_some() && !escalated => Wake::Announce,
            _ => self.wake,
        }
    }
}

fn settle_lanes<'a>(
    orch: &Orchestrator,
    project_id: &str,
    lanes: &[&'a CadenceLane],
    verdict: &CadenceVerdict,
    now: i64,
) -> Vec<HeardLane<'a>> {
    let mut slots = orch.main_cadence.lock().unwrap();
    lanes
        .iter()
        .map(|&lane| {
            let rearmed = slots.take_interruption(project_id, lane);
            let streak = rearmed
                .as_ref()
                .and_then(|_| slots.restart_streak(project_id, lane).cloned());
            slots.settled(
                project_id,
                LaneOutcome {
                    check: lane.check.clone(),
                    platform: lane.platform.clone(),
                    tip: None,
                    summary: outcome_summary(lane.verdict, verdict),
                    row: None,
                    at_unix_ms: now,
                },
            );
            let previous_standing = slots
                .standing
                .get(&(project_id.to_string(), lane.key()))
                .cloned();
            let observed = observe(
                lane.verdict,
                verdict,
                &Comparison::Baseline,
                None,
                &Attempted::default(),
            );
            let wake = slots.wake(project_id, lane, observed, now);
            HeardLane {
                lane,
                previous_standing,
                rearmed,
                streak,
                wake,
            }
        })
        .collect()
}

fn restore_lanes(orch: &Orchestrator, project_id: &str, heard: Vec<HeardLane<'_>>) {
    let mut slots = orch.main_cadence.lock().unwrap();
    for heard in heard {
        let key = (project_id.to_string(), heard.lane.key());
        match heard.previous_standing {
            Some(standing) => slots.standing.insert(key, standing),
            None => slots.standing.remove(&key),
        };
        if let Some(interruption) = heard.rearmed {
            slots.interrupted(project_id, interruption);
        }
    }
}

fn lane_list<'a>(lanes: impl Iterator<Item = &'a CadenceLane>) -> String {
    lanes
        .map(|lane| format!("{} · {}", lane.check, lane.platform))
        .collect::<Vec<_>>()
        .join(", ")
}

fn render(
    orch: &Orchestrator,
    heard: &[HeardLane<'_>],
    verdict: &CadenceVerdict,
    filing_note: &str,
    filing_news: bool,
    now: i64,
) -> Option<String> {
    let wakes = || heard.iter().map(|lane| lane.wake(verdict));
    let held_since = wakes()
        .filter_map(|wake| match wake {
            Wake::StillHeld { since_ms } => Some(since_ms),
            _ => None,
        })
        .min();
    let announce = filing_news || wakes().any(|wake| wake == Wake::Announce);
    if !announce && held_since.is_none() {
        return None;
    }
    let count = heard.len();
    let lanes = format!("{count} lane{}", plural(count));
    let (mut out, cause) = match verdict {
        CadenceVerdict::Cancelled {
            cause,
            stopped_at_unix_ms,
        } => (
            format!(
                "⏸️ **MAIN CADENCE PASS CANCELLED BY RESTART · whole pass · {lanes}** — the runner began stopping at {} before the pass reached any lane. Main stays unobserved on these lanes until the pass the runner arms at boot completes.\n\n- Cause class: **cancelled by restart** — neither the tree nor a machine was judged, and no row was recorded.\n",
                stamp(*stopped_at_unix_ms)
            ),
            cause,
        ),
        CadenceVerdict::Death { cause, .. } => (
            match held_since.filter(|_| !announce) {
                Some(since) => format!(
                    "🚨 **MAIN CADENCE STILL HELD · whole pass · {lanes}** — still held for {}: the pass failure first announced at {} has not changed, and main is unobserved on these lanes until their next complete rows.\n\n",
                    age(now, since),
                    stamp(since)
                ),
                None => format!(
                    "🚨 **MAIN CADENCE DID NOT COMPLETE · whole pass · {lanes}** — the pass failed before any lane could run, so main is unobserved on these lanes until their next complete rows.\n\n- Cause class: **death** — one failure shared by every lane below; no suite was started or judged.\n"
                ),
            },
            cause,
        ),
        _ => return None,
    };
    out.push_str(&format!(
        "- Cause: {}\n- Affected lanes ({count}): {}\n",
        truncate(cause, MAX_CAUSE_CHARS),
        lane_list(heard.iter().map(|heard| heard.lane))
    ));
    out.push_str(filing_note);
    let names = |executor: &str| orch.fleet.executor_name_for_text(executor);
    for lane in heard {
        if let Some(interruption) = &lane.rearmed {
            out.push_str(&format!(
                "- Re-armed at boot: this pass succeeds {}.\n",
                interruption.describe()
            ));
        }
        if let Some(streak) = &lane.streak {
            out.push_str(&format!(
                "- {}\n",
                restart_streaks::render(streak, now, &names)
            ));
        }
    }
    Some(out)
}

#[derive(Default)]
struct Filing {
    note: String,
    news: bool,
}

async fn file(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    lanes: &[CadenceLane],
    cause: &str,
    now: i64,
) -> Filing {
    match try_file(orch, db, project_id, project_key, lanes, cause, now).await {
        Ok(filing) => filing,
        Err(error) => {
            log::error!("main cadence pass incident filing failed: {error}");
            Filing {
                note: format!(
                    "- **Incident filing failed:** {error}. Any retained evidence intent is retried by the existing cadence.\n"
                ),
                news: true,
            }
        }
    }
}

async fn try_file(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    lanes: &[CadenceLane],
    cause: &str,
    now: i64,
) -> DbResult<Filing> {
    let owner = crate::threads::active_thread_in_project(
        db,
        project_id,
        &cairn_uri::ThreadHome::top("execution"),
    )
    .await?
    .map(|thread| cairn_uri::build_thread_uri(project_key, &thread.canonical_home))
    .or_else(|| {
        lanes
            .first()
            .map(|lane| format!("cairn://p/{project_key}/{}", lane.notify))
    });
    let fingerprint = fingerprint();
    let observed_at = now / 1000;
    let body = format!(
        "Main-cadence incident evidence (fingerprint schema v1).\n\nIdentity: `{IDENTITY}`\n\nThe pass failed before it reached any lane, so no suite ran, no observation was produced, and nothing is charged to the tree or to any one suite.\n\nAffected lanes ({}): {}\n\nRetained diagnostic:\n~~~text\n{cause}\n~~~\n\nCairn closes this issue when a later pass reaches its lanes, unless work on it is live. That says nothing about the lanes themselves: each stays unobserved until its own complete row. No repair execution or merge was launched.\n\nMain incident fingerprint: {fingerprint}\n",
        lanes.len(),
        lane_list(lanes.iter()),
    );
    let authorship = cairn_core_base::issues::authorship::installation_machine_authorship(
        orch.anon_device_manager.device_id(),
        orch.services.clock.now(),
    )?;
    let links = store::ingest(
        db,
        project_id,
        vec![IncidentDraft {
            fingerprint: fingerprint.clone(),
            identity: IDENTITY.into(),
            signature: SIGNATURE.into(),
            class: CLASS.into(),
            title: "Main infrastructure: the cadence pass fails before any lane runs".into(),
            body,
            owner_uri: owner,
            existing_issue_uri: None,
            event_key: format!("pass:{}", uuid::Uuid::new_v4()),
            observation_id: None,
            observed_at: Some(observed_at),
        }],
        authorship,
        observed_at,
    )
    .await?;
    let own = store::linked_issue_uri(db, project_id, &fingerprint, Some(observed_at)).await?;
    let mut note = match &own {
        Some(uri) => format!("- Incident: {uri}\n"),
        None => "- Incident: filing is queued behind the issue creation limit; the existing cadence retries it.\n".into(),
    };
    for link in links
        .iter()
        .filter(|link| link.created && Some(&link.issue_uri) != own.as_ref())
    {
        note.push_str(&format!(
            "- Earlier incident filed with it: {}\n",
            link.issue_uri
        ));
    }
    Ok(Filing {
        note,
        news: links.iter().any(|link| link.created),
    })
}

pub(super) async fn recovered(orch: &Orchestrator, project_id: &str) {
    if let Err(error) = try_recover(orch, project_id).await {
        log::warn!(
            "main cadence for project {project_id}: a pass reached its lanes, but its open pass incident could not be closed; the next pass retries: {error}"
        );
    }
}

async fn try_recover(orch: &Orchestrator, project_id: &str) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let open = db
        .query_all(
            format!(
                "SELECT DISTINCT m.issue_id FROM main_incidents m
                 JOIN issues i ON i.id=m.issue_id AND +i.project_id=m.project_id
                 WHERE m.project_id=?1 AND m.fingerprint=?2 AND {OPEN_INCIDENT_ISSUE_SQL}"
            ),
            (project_id.to_string(), fingerprint()),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?;
    for issue_id in open {
        if !live_work_for_issue(orch, &issue_id).await?.is_empty() {
            log::info!(
                "main cadence for project {project_id}: passes reach their lanes again; pass incident {issue_id} stays open while work on it is live"
            );
            continue;
        }
        update_status(orch, &issue_id, "closed", ResolutionActor::System)
            .await
            .map_err(|error| error.to_string())?;
        cairn_core_base::issues::comments::create(
            &db,
            &*orch.services.clock,
            crate::models::CreateComment {
                issue_id,
                content: "A later main-cadence pass reached its lanes, so the failure this issue records is over. Cairn closed it. Each affected lane stays unobserved until its own complete row.".into(),
                source: crate::models::CommentSource::Agent,
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::{count_rows, notifying_orchestrator};
    use super::*;

    const MESSAGES: &str =
        "SELECT COUNT(*) FROM messages WHERE channel_type='thread' AND sender_name='main cadence'";
    const OPEN_ISSUES: &str = "SELECT COUNT(*) FROM issues WHERE closed_at IS NULL";

    fn lane(check: &str, notify: &str) -> CadenceLane {
        CadenceLane {
            counts: Vec::new(),
            compile_evidence: false,
            check: check.into(),
            platform: "linux".into(),
            notify: notify.into(),
            verdict: LaneVerdict::Exit,
        }
    }

    fn lanes() -> Vec<CadenceLane> {
        vec![
            lane("api", "testing"),
            lane("lint", "testing"),
            lane("site", "web"),
            lane("typecheck", "testing"),
        ]
    }

    async fn fixture(root: &tempfile::TempDir) -> (Orchestrator, Arc<LocalDb>) {
        let (orch, db) = notifying_orchestrator(root).await;
        db.execute_script(
            "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
               VALUES('web','p','web','active','none',1,1);",
        )
        .await
        .unwrap();
        (orch, db)
    }

    async fn fail(orch: &Orchestrator, db: &LocalDb, cause: &str) {
        report(orch, db, "p", "cairn", &lanes(), cause, None).await;
    }

    async fn told(db: &LocalDb, thread: &str) -> Vec<String> {
        db.query_all(
            "SELECT content FROM messages WHERE channel_type='thread' AND channel_id=?1
               AND sender_name='main cadence' ORDER BY rowid",
            (thread.to_string(),),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_failed_pass_is_one_notice_per_thread_and_one_incident() {
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = fixture(&root).await;
        fail(&orch, &db, "config.yaml failed to parse at line 7").await;

        let testing = told(&db, "testing").await;
        let web = told(&db, "web").await;
        assert_eq!((testing.len(), web.len()), (1, 1), "{testing:#?} {web:#?}");
        assert!(
            testing[0].starts_with("🚨 **MAIN CADENCE DID NOT COMPLETE · whole pass · 3 lanes**")
                && testing[0].contains(
                    "- Affected lanes (3): api · linux, lint · linux, typecheck · linux\n"
                ),
            "{}",
            testing[0]
        );
        assert_eq!(testing[0].matches("failed to parse at line 7").count(), 1);
        assert!(
            web[0].contains("- Affected lanes (1): site · linux\n"),
            "{}",
            web[0]
        );
        for notice in [&testing[0], &web[0]] {
            assert!(
                notice.contains("- Incident: cairn://p/cairn/1\n"),
                "{notice}"
            );
        }
        for (table, expected) in [
            ("issues", 1),
            ("main_incidents", 1),
            ("main_incident_evidence", 1),
            ("main_incident_sources", 0),
        ] {
            assert_eq!(
                count_rows(&db, &format!("SELECT COUNT(*) FROM {table}")).await,
                expected,
                "{table}"
            );
        }
        let outcomes = last_outcomes(&orch, "p");
        assert_eq!(outcomes.len(), 4);
        assert!(outcomes.iter().all(|outcome| {
            outcome.summary == "did not complete (death)"
                && outcome.row.is_none()
                && outcome.tip.is_none()
        }));
        assert_eq!(orch.main_cadence.lock().unwrap().standing.len(), 4);

        fail(&orch, &db, "config.yaml failed to parse at line 7").await;
        assert_eq!(
            count_rows(&db, MESSAGES).await,
            2,
            "an unchanged cause is quiet"
        );
        fail(&orch, &db, "default head 'main' is unresolvable").await;
        assert_eq!(
            count_rows(&db, MESSAGES).await,
            4,
            "a changed cause is news"
        );
        assert_eq!(count_rows(&db, "SELECT COUNT(*) FROM issues").await, 1);
        assert_eq!(
            count_rows(&db, "SELECT COUNT(*) FROM main_incidents").await,
            1
        );
        assert_eq!(
            count_rows(&db, "SELECT COUNT(*) FROM main_incident_evidence").await,
            3,
            "every failure is kept as evidence"
        );
    }

    #[tokio::test]
    async fn an_unchanged_failure_reminds_each_thread_once_an_hour() {
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = fixture(&root).await;
        fail(&orch, &db, "broken").await;
        for standing in orch.main_cadence.lock().unwrap().standing.values_mut() {
            standing.woke_ms -= SILENCE_BOUND_MS;
        }
        fail(&orch, &db, "broken").await;
        for thread in ["testing", "web"] {
            let told = told(&db, thread).await;
            assert_eq!(told.len(), 2, "{told:#?}");
            assert!(told[1].contains("MAIN CADENCE STILL HELD · whole pass"));
        }
    }

    #[tokio::test]
    async fn an_undelivered_notice_leaves_its_lanes_owed() {
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = fixture(&root).await;
        db.execute("UPDATE threads SET name='elsewhere' WHERE id='web'", ())
            .await
            .unwrap();
        fail(&orch, &db, "broken").await;
        assert_eq!(told(&db, "testing").await.len(), 1);
        let standing: Vec<String> = orch
            .main_cadence
            .lock()
            .unwrap()
            .standing
            .keys()
            .map(|(_, (check, _))| check.clone())
            .collect();
        assert!(!standing.contains(&"site".to_string()), "{standing:?}");
        assert_eq!(standing.len(), 3);
    }

    #[tokio::test]
    async fn a_pass_cancelled_by_restart_files_nothing_and_tells_each_thread_once() {
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = fixture(&root).await;
        report(
            &orch,
            &db,
            "p",
            "cairn",
            &lanes(),
            "the runner is stopping",
            Some(1),
        )
        .await;
        for thread in ["testing", "web"] {
            let told = told(&db, thread).await;
            assert_eq!(told.len(), 1, "{told:#?}");
            assert!(told[0].contains("CANCELLED BY RESTART"), "{}", told[0]);
        }
        for table in ["issues", "main_incidents", "main_incident_evidence"] {
            assert_eq!(
                count_rows(&db, &format!("SELECT COUNT(*) FROM {table}")).await,
                0,
                "{table}"
            );
        }
    }

    #[tokio::test]
    async fn recovery_closes_the_incident_without_turning_lanes_green() {
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = fixture(&root).await;
        fail(&orch, &db, "broken").await;
        let issue = db
            .query_opt_text("SELECT id FROM issues", ())
            .await
            .unwrap()
            .unwrap();
        db.execute(
            "INSERT INTO jobs(id,project_id,issue_id,node_name,status,created_at,updated_at)
             VALUES('fixer','p',?1,'builder','pending',1,1)",
            (issue.clone(),),
        )
        .await
        .unwrap();
        recovered(&orch, "p").await;
        assert_eq!(
            count_rows(&db, OPEN_ISSUES).await,
            1,
            "live work keeps it open"
        );
        db.execute("UPDATE jobs SET status='complete' WHERE id='fixer'", ())
            .await
            .unwrap();

        recovered(&orch, "p").await;
        assert_eq!(count_rows(&db, OPEN_ISSUES).await, 0);
        assert_eq!(
            count_rows(
                &db,
                "SELECT COUNT(*) FROM comments WHERE content LIKE '%Cairn closed it%'"
            )
            .await,
            1
        );
        assert!(last_outcomes(&orch, "p")
            .iter()
            .all(|outcome| outcome.summary == "did not complete (death)"));
        assert_eq!(
            orch.main_cadence.lock().unwrap().standing.len(),
            4,
            "each lane stays unobserved until its own row"
        );

        db.execute("UPDATE issues SET closed_at=closed_at-60", ())
            .await
            .unwrap();
        fail(&orch, &db, "broken again").await;
        assert_eq!(count_rows(&db, "SELECT COUNT(*) FROM issues").await, 2);
        assert_eq!(count_rows(&db, OPEN_ISSUES).await, 1, "a recurrence is new");
    }

    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_broken_committed_config_is_one_incident_until_a_pass_reaches_its_lanes() {
        let mut fixture = crate::projects::default_branch::testing::fixture().await;
        fixture.orch.jj_binary_path =
            cairn_vcs::jj::testing::resolve_jj().expect("real jj is required");
        let (orch, repo) = (&fixture.orch, &fixture.repo);
        let db = &orch.db.local;
        for name in ["testing", "web"] {
            db.execute(
                "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
                 VALUES(?1,'p',?1,'active','none',1,1)",
                (name,),
            )
            .await
            .unwrap();
        }
        crate::projects::library_trust::trust_for_test(db, "p").await;
        let platform = if std::env::consts::OS == "linux" {
            "macos"
        } else {
            "linux"
        };
        let check = |name: &str, notify: &str| {
            format!("  {name}:\n    command: 'true'\n    verdictPlatforms: [{platform}]\n    mainCadence:\n      platforms: [{platform}]\n      notify: {notify}\n")
        };
        let good = format!(
            "checks:\n{}{}{}",
            check("api", "testing"),
            check("lint", "testing"),
            check("site", "web")
        );
        let config = repo.join(".cairn/config.yaml");
        std::fs::create_dir_all(config.parent().unwrap()).unwrap();
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let land = |text: &str| {
            use crate::projects::default_branch::testing::git;
            std::fs::write(&config, text).unwrap();
            git(&["add", ".cairn/config.yaml"], repo);
            git(&["commit", "-q", "--allow-empty", "-m", "config"], repo);
            std::fs::write(&config, &good).unwrap();
            cairn_core_base::jj::ensure_project_store(&jj, &fixture.store(), repo).unwrap();
        };
        let pass = || {
            attempt_pass(
                orch,
                "p",
                repo.to_str().unwrap(),
                "main",
                Trigger::Merge.into(),
                &LaneScope::All,
            )
        };
        let open = || {
            count_rows(
                db,
                "SELECT COUNT(*) FROM main_incidents m JOIN issues i ON i.id=m.issue_id
                  WHERE m.identity='cadence-pass' AND i.closed_at IS NULL",
            )
        };

        land("checks: [");
        pass().await;
        for (thread, lanes) in [("testing", "(2)"), ("web", "(1)")] {
            let told = told(db, thread).await;
            assert_eq!(told.len(), 1, "{told:#?}");
            assert!(
                told[0].contains("failed to parse")
                    && told[0].contains(&format!("Affected lanes {lanes}")),
                "{}",
                told[0]
            );
        }
        assert_eq!(count_rows(db, "SELECT COUNT(*) FROM issues").await, 1);
        assert_eq!(open().await, 1);

        pass().await;
        assert_eq!(
            open().await,
            1,
            "skipping a tip already known unreadable is not a recovery"
        );
        assert_eq!(count_rows(db, MESSAGES).await, 2);

        land(&good);
        pass().await;
        assert_eq!(open().await, 0, "a pass that reached its lanes closes it");
    }
}
