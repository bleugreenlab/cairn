//! A run batch no machine will take, told to whoever can act on it (tenet
//! 1548 rung 3): first the job that made it, then that job's parent.
//!
//! A stall is the fleet's typed reading ([`crate::fleet::PlacementStall`]): no
//! machine is offering, holding room for, or fitting the request, so nothing
//! now in motion will place it. Waiting on such a batch waits on the fleet's
//! composition changing, which may be never, so the people who can change
//! the batch are told instead. The child hears at [`CHILD_AFTER_MS`], with how
//! long the batch has waited, whether it can ever fit the machines it may use,
//! the account in the words every surface quotes, and its levers. If the
//! batch is still stalled at [`PARENT_AFTER_MS`], the child's parent hears the
//! same, with when the child was told: a task's parent job by a direct
//! message, an issue node's watchers by a `child-unplaced` fact that honours
//! their mutes. A job with neither is not escalated further here.
//!
//! Every telling re-reads the live fleet just before it is delivered, so a
//! batch placed, cancelled or settled since the pass enumerated it is told to
//! nobody. Each recipient is offered only the levers it can pull: a cancel
//! address only where the cancel dispatcher supports one and would authorize
//! that recipient (its owner, a live job on its branch, or a thread), and
//! otherwise who can cancel it.
//!
//! The direct messages are steered, so a child parked on the batch, or a
//! parent parked on the child's task, is set aside through its park's own
//! release path and can act. A `child-unplaced` fact cannot release a park by
//! itself, so a watcher that is self-suspended also gets a short steered
//! direct pointing at it. The batch keeps its handle either way. Each message
//! has an id derived from the batch's request id, and its row is both the
//! dedupe and the record: a later pass, or a restarted runner, writes nothing
//! twice.

use crate::execution::checks::requests::NOT_PLACED_BOUND_MS;
use crate::fleet::PlacementStall;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use std::sync::Arc;

/// How long a batch goes unplaced before the job that made it is told: the
/// one bound a check request's filer and a checks wait are told at.
pub(crate) const CHILD_AFTER_MS: i64 = NOT_PLACED_BOUND_MS;

/// How long a batch goes unplaced before the child's parent is told, when the
/// child was told and the batch is still stalled.
pub(crate) const PARENT_AFTER_MS: i64 = 40 * 60 * 1000;

/// What one pass told.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Escalated {
    pub(crate) children: usize,
    pub(crate) parents: usize,
}

/// The live fleet's reading of one request at the moment of delivery.
pub(crate) type StillStalled<'a> = &'a (dyn Fn(&str) -> Option<PlacementStall> + Send + Sync);

/// One pass over the fleet's stalled requests as they stand now.
pub(crate) async fn tick(orch: &Orchestrator) -> Escalated {
    let stalls = orch.fleet.unplaced_stalls();
    if stalls.is_empty() {
        return Escalated::default();
    }
    let fleet = orch.fleet.clone();
    let still_stalled = move |request_id: &str| fleet.unplaced_stall(request_id);
    escalate(
        orch,
        &stalls,
        chrono::Utc::now().timestamp_millis(),
        &still_stalled,
    )
    .await
}

/// Tell each stalled run batch's child, then its parent, as their bounds
/// pass at `now_ms`. `stalls` is the pass's enumeration; `still_stalled` is
/// asked again right before each delivery, and its answer is what is told. A
/// stalled request with no run-batch row is a check lane, which its own
/// `not_placed` path answers.
pub(crate) async fn escalate(
    orch: &Orchestrator,
    stalls: &[PlacementStall],
    now_ms: i64,
    still_stalled: StillStalled<'_>,
) -> Escalated {
    let mut told = Escalated::default();
    for enumerated in stalls {
        if waited(enumerated, now_ms) < CHILD_AFTER_MS {
            continue;
        }
        let request_id = enumerated.request_id.as_str();
        let Some(batch) = StalledBatch::load(orch, request_id).await else {
            continue;
        };
        let child_message = message_id("child", request_id);
        match told_at(&batch.db, &child_message).await {
            None => {
                let Some(stall) = still_stalled(request_id) else {
                    continue;
                };
                let waited_ms = waited(&stall, now_ms);
                let text = batch.child_text(&stall, waited_ms);
                if deliver(orch, &batch.job_id, &text, &child_message).await {
                    log::info!(
                        "told job {} its run batch {} has gone unplaced for {}",
                        short(&batch.job_id),
                        batch.handle,
                        minutes(waited_ms)
                    );
                    told.children += 1;
                }
            }
            Some(child_told_at) if waited(enumerated, now_ms) >= PARENT_AFTER_MS => {
                if tell_parent(
                    orch,
                    &batch,
                    request_id,
                    now_ms,
                    child_told_at,
                    still_stalled,
                )
                .await
                {
                    told.parents += 1;
                }
            }
            Some(_) => {}
        }
    }
    told
}

fn waited(stall: &PlacementStall, now_ms: i64) -> i64 {
    now_ms - stall.since_unix_ms as i64
}

/// A stalled request's run batch and the job that owns it.
struct StalledBatch {
    db: Arc<LocalDb>,
    job_id: String,
    parent_job_id: Option<String>,
    issue_id: Option<String>,
    /// The owner's home, when it has one.
    home: Option<String>,
    /// The batch's handle as its owner addresses it (`cairn:~/batches/3`).
    own_handle: String,
    /// The same handle, absolute, for anyone else.
    handle: String,
}

impl StalledBatch {
    async fn load(orch: &Orchestrator, request_id: &str) -> Option<Self> {
        for db in orch.db.all_dbs().await {
            let row = db
                .query_opt(
                    "SELECT r.job_id, r.number, j.parent_job_id, j.issue_id
                       FROM run_batch_requests r JOIN jobs j ON j.id = r.job_id
                      WHERE r.request_id = ?1",
                    (request_id.to_string(),),
                    |row| {
                        Ok((
                            row.text(0)?,
                            row.opt_i64(1)?,
                            row.opt_text(2)?,
                            row.opt_text(3)?,
                        ))
                    },
                )
                .await
                .ok()
                .flatten();
            let Some((job_id, number, parent_job_id, issue_id)) = row else {
                continue;
            };
            let home = cairn_core_base::jobs::queries::home_uri_for_job(&db, &job_id)
                .await
                .ok()
                .flatten();
            let own_handle = super::detached::batch_handle(
                home.as_deref(),
                number.and_then(|number| u64::try_from(number).ok()),
                request_id,
            );
            let handle = match (own_handle.strip_prefix("cairn:~"), &home) {
                (Some(rest), Some(home)) => format!("{home}{rest}"),
                _ => own_handle.clone(),
            };
            return Some(Self {
                db,
                job_id,
                parent_job_id,
                issue_id,
                home,
                own_handle,
                handle,
            });
        }
        None
    }

    /// The owner as a reader names it.
    fn owner(&self) -> &str {
        self.home.as_deref().unwrap_or(&self.job_id)
    }

    fn child_text(&self, stall: &PlacementStall, waited_ms: i64) -> String {
        let cancel = if cancel_address(&self.handle) {
            format!(
                "cancel it with `write({{changes:[{{target:\"{}\",mode:\"patch\",payload:{{action:\"cancel\"}}}}]}})`; ",
                self.own_handle
            )
        } else {
            String::new()
        };
        format!(
            "{} To act: {cancel}run it again with another `executor` selector on `run` (read `cairn://executors` for the machines and their room); or narrow the command so it needs less (fewer items, a smaller `admission.memory`).{}",
            facts(stall, &self.own_handle, waited_ms),
            if cancel.is_empty() {
                " It has no cancel address: it ends with the call that made it."
            } else {
                ""
            }
        )
    }

    /// What a recipient other than the owner may do about the batch.
    async fn others_levers(&self, recipient: &str) -> String {
        let cancel = if !cancel_address(&self.handle) {
            "It has no cancel address: it ends with the call that made it.".to_string()
        } else if may_cancel(&self.db, recipient, &self.job_id).await {
            format!(
                "You may cancel it with `write({{changes:[{{target:\"{}\",mode:\"patch\",payload:{{action:\"cancel\"}}}}]}})`.",
                self.handle
            )
        } else {
            format!(
                "You cannot cancel it from here: its owner {}, a live node on its branch, any thread, or the operator can.",
                self.owner()
            )
        };
        format!(
            "{cancel} Message {} to run it again on another machine or narrow it.",
            self.owner()
        )
    }
}

/// Whether `handle` is an address the batch cancel dispatcher takes: a node's
/// or a task's `batches/<n>`. A project request address is not one.
fn cancel_address(handle: &str) -> bool {
    matches!(
        cairn_uri::parse_uri(handle),
        Some(
            cairn_uri::CairnResource::NodeBatch { .. } | cairn_uri::CairnResource::TaskBatch { .. }
        )
    )
}

/// Whether the cancel dispatcher would let `recipient` cancel a batch `owner`
/// runs: the owner itself, a live job on its branch, or a job acting for a
/// thread. A read that fails says no, so no recipient is promised a cancel
/// it would be refused.
async fn may_cancel(db: &LocalDb, recipient: &str, owner: &str) -> bool {
    if recipient == owner {
        return true;
    }
    if crate::orchestrator::base_advance::shares_live_branch(db, recipient, owner)
        .await
        .unwrap_or(false)
    {
        return true;
    }
    db.query_opt_text(
        "SELECT COALESCE(j.thread_id, p.thread_id) FROM jobs j
           LEFT JOIN jobs p ON p.id = j.parent_job_id
          WHERE j.id = ?1",
        (recipient.to_string(),),
    )
    .await
    .ok()
    .flatten()
    .is_some()
}

/// The id of the message telling `whom` about request `request_id`.
fn message_id(whom: &str, request_id: &str) -> String {
    format!("unplaced-{whom}-{request_id}")
}

/// When message `message_id` was written, in milliseconds, if it was.
async fn told_at(db: &LocalDb, message_id: &str) -> Option<i64> {
    db.query_opt(
        "SELECT created_at FROM messages WHERE id = ?1",
        (message_id.to_string(),),
        |row| row.i64(0),
    )
    .await
    .ok()
    .flatten()
    .map(|seconds| seconds * 1000)
}

fn short(job_id: &str) -> &str {
    &job_id[..job_id.len().min(8)]
}

fn minutes(ms: i64) -> String {
    crate::execution::checks_status::human_duration(ms.max(0) as u64)
}

fn clock(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(|| "earlier".to_string())
}

/// Whether the stall can ever clear on the machines the batch may use.
fn standing(stall: &PlacementStall) -> &'static str {
    if stall.structural {
        "It can never fit on the machines it may use while their standing residents remain, so waiting will not place it."
    } else {
        "No machine is offering it, holding room for it, or has room that fits it; it could still be placed if running work ends, but nothing now in motion will place it."
    }
}

/// What is true of the batch, for a reader who holds its handle as `handle`.
fn facts(stall: &PlacementStall, handle: &str, waited_ms: i64) -> String {
    format!(
        "Run batch {handle} has gone {} without a machine taking it. {} Placement: {}. It is still queued and keeps its handle.",
        minutes(waited_ms),
        standing(stall),
        stall.account
    )
}

/// Write one steered direct to `job_id` under `message_id` and rouse it.
async fn deliver(orch: &Orchestrator, job_id: &str, text: &str, message_id: &str) -> bool {
    let mut request = cairn_attention::runtime::DeliveryRequest::new(
        job_id,
        text,
        crate::messages::queued::DeliveryUrgency::Steer,
        crate::execution::jobs::WakeCause::System,
    );
    request.message_id = Some(message_id);
    match crate::orchestrator::parent_wake::deliver_direct(orch, request).await {
        cairn_attention::runtime::DeliveryOutcome::Persisted { .. }
        | cairn_attention::runtime::DeliveryOutcome::Launched { .. } => true,
        outcome => {
            log::warn!(
                "could not tell job {} about an unplaced run batch: {outcome:?}",
                short(job_id)
            );
            false
        }
    }
}

/// Tell the child's parent: a task's parent job directly, an issue node's
/// watchers through the `child-unplaced` fact. Re-reads the stall last, so a
/// batch that left the queue since the pass began is told to nobody.
async fn tell_parent(
    orch: &Orchestrator,
    batch: &StalledBatch,
    request_id: &str,
    now_ms: i64,
    child_told_at: i64,
    still_stalled: StillStalled<'_>,
) -> bool {
    if let Some(parent) = &batch.parent_job_id {
        let parent_message = message_id("parent", request_id);
        if told_at(&batch.db, &parent_message).await.is_some() {
            return false;
        }
        let levers = batch.others_levers(parent).await;
        let Some(stall) = still_stalled(request_id) else {
            return false;
        };
        let waited_ms = waited(&stall, now_ms);
        let text = format!(
            "{}\n\nYour task {} made this batch and was told at {}; it is still unplaced. {levers}",
            facts(&stall, &batch.handle, waited_ms),
            batch.owner(),
            clock(child_told_at)
        );
        let told = deliver(orch, parent, &text, &parent_message).await;
        if told {
            log::info!(
                "told job {} its task's run batch {} has gone unplaced for {}",
                short(parent),
                batch.handle,
                minutes(waited_ms)
            );
        }
        return told;
    }
    let (Some(issue_id), Some(node_uri)) = (&batch.issue_id, &batch.home) else {
        return false;
    };
    let Some(issue_uri) = cairn_uri::parse_uri(node_uri).and_then(|node| {
        Some(cairn_uri::build_issue_uri(
            &cairn_uri::canonical_project(node.project()?),
            node.issue_number()?,
        ))
    }) else {
        return false;
    };
    let Some(stall) = still_stalled(request_id) else {
        return false;
    };
    let waited_ms = waited(&stall, now_ms);
    let key = cairn_uri::canonicalize_uri_identity(&format!(
        "{}:{}",
        cairn_attention::push::CHILD_UNPLACED_PUSH_PREFIX,
        batch.handle
    ));
    let recipients = crate::orchestrator::lifecycle::child_attention::tell_child_watchers(
        &batch.db,
        &crate::orchestrator::lifecycle::child_attention::ChildFact {
            issue_id,
            issue_uri: &issue_uri,
            node_uri: &batch.handle,
            key,
            fingerprint: request_id.to_string(),
            wake: cairn_attention::push::Wake::Wake,
        },
    )
    .await;
    let recipients = match recipients {
        Ok(recipients) if !recipients.is_empty() => recipients,
        Ok(_) => return false,
        Err(error) => {
            log::warn!(
                "could not tell the watchers of {node_uri} about {}: {error}",
                batch.handle
            );
            return false;
        }
    };
    log::info!(
        "told {} watcher(s) of {node_uri} its run batch {} has gone unplaced for {}",
        recipients.len(),
        batch.handle,
        minutes(waited_ms)
    );
    // The fact reaches a watcher at rest; one parked on its own work is not
    // roused by a fact, only by a steered message, which its park's own
    // release path sets aside. It carries no account of its own: the fact it
    // points at is drained with it.
    for recipient in &recipients {
        let parked = crate::messages::delivery::head_turn_for_job_async(orch, recipient)
            .await
            .is_self_suspended();
        if parked {
            let text = format!(
                "Child {node_uri}'s run batch {} has gone {} without a machine taking it. The `child-unplaced` notice delivered with this message has the account and what you can do about it.",
                batch.handle,
                minutes(waited_ms)
            );
            let id = message_id(&format!("watcher-{recipient}"), request_id);
            deliver(orch, recipient, &text, &id).await;
        }
    }
    crate::orchestrator::lifecycle::child_attention::wake_recipients(
        orch,
        &recipients,
        "unplaced-child",
    );
    true
}

/// The body a `child-unplaced:` push renders for `recipient` at delivery,
/// re-derived from the fleet as it is now, so a batch placed or ended since
/// says so.
pub async fn render_unplaced_push_body(
    orch: &Orchestrator,
    recipient: &str,
    handle: &str,
) -> Option<String> {
    let project = cairn_uri::parse_uri(handle)?.project()?.to_string();
    let request_id = match crate::runs::owned_wait::batch_condition(orch, handle, None, &project)
        .await
        .ok()?
    {
        crate::runs::durable_suspend::Condition::Batch { request_id, .. } => request_id,
        _ => return None,
    };
    let Some(stall) = orch.fleet.unplaced_stall(&request_id) else {
        return Some(format!(
            "Run batch {handle} was reported unplaced. It is no longer stalled: a machine took it, one is moving it toward placement, or it ended. Nothing is owed here unless you want to read `{handle}`."
        ));
    };
    let batch = StalledBatch::load(orch, &request_id).await?;
    let waited_ms = chrono::Utc::now().timestamp_millis() - stall.since_unix_ms as i64;
    let told = told_at(&batch.db, &message_id("child", &request_id))
        .await
        .map_or_else(
            || "was told at the earlier bound".to_string(),
            |at| format!("was told at {}", clock(at)),
        );
    Some(format!(
        "{}\n\nThe child {} made this batch and {told}; it is still unplaced. {}",
        facts(&stall, handle, waited_ms),
        batch.owner(),
        batch.others_levers(recipient).await
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runs::durable_suspend::testing::{durable_env, register_warm, run_batch_record};
    use std::collections::HashMap;
    use std::sync::Mutex;

    const MINUTE: i64 = 60 * 1000;
    const SINCE: i64 = 1_000_000_000_000;

    fn at(minutes: i64) -> i64 {
        SINCE + minutes * MINUTE
    }

    fn stall(request_id: &str) -> PlacementStall {
        PlacementStall {
            request_id: request_id.into(),
            since_unix_ms: SINCE as u64,
            structural: true,
            account: "waiting to be placed since then; `local` declined it".into(),
        }
    }

    /// The fleet as each delivery reads it: the requests still stalled.
    struct Live(Mutex<HashMap<String, PlacementStall>>);

    impl Live {
        fn of(stalls: &[PlacementStall]) -> Self {
            Self(Mutex::new(
                stalls
                    .iter()
                    .map(|stall| (stall.request_id.clone(), stall.clone()))
                    .collect(),
            ))
        }
        fn place(&self, request_id: &str) {
            self.0.lock().unwrap().remove(request_id);
        }
        fn read(&self) -> impl Fn(&str) -> Option<PlacementStall> + Send + Sync + '_ {
            |request_id| self.0.lock().unwrap().get(request_id).cloned()
        }
    }

    async fn content(orch: &Orchestrator, id: &str) -> Option<String> {
        orch.db
            .local
            .query_opt_text(
                "SELECT content FROM messages WHERE id = ?1",
                (id.to_string(),),
            )
            .await
            .unwrap()
    }

    async fn told(orch: &Orchestrator) -> Vec<(String, String)> {
        orch.db
            .local
            .query_all(
                "SELECT m.id, r.recipient_job_id FROM messages m JOIN message_recipients r ON r.message_id = m.id WHERE m.id LIKE 'unplaced-%' ORDER BY m.id",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap()
    }

    /// `job-1` is a task of `parent-1`, both with a run, and owns batch 3.
    async fn task_with_a_batch() -> (Orchestrator, crate::runs::durable_suspend::Record) {
        let (orch, base, _) = durable_env().await;
        for sql in [
            "INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES ('parent-1','e','i','p','Planner','running',1,1,'planner')",
            "INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at) VALUES ('session-p','parent-1','open','handle-p',1,1)",
            "INSERT INTO runs (id,issue_id,project_id,job_id,status,session_id,created_at,updated_at) VALUES ('run-p','i','p','parent-1','live','session-p',1,1)",
            "UPDATE jobs SET parent_job_id='parent-1' WHERE id='job-1'",
            "INSERT INTO run_batch_requests (request_id,job_id,run_id,project_id,received_ms,number) VALUES ('req-1','job-1','run-1','p',1,3)",
        ] {
            orch.db.local.execute(sql, ()).await.unwrap();
        }
        (orch, base)
    }

    /// The child hears once past its bound, and the steer sets aside its park
    /// on the batch; the parent hears once past its own bound, offered only
    /// what it can do. No later pass writes anything again.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_child_then_the_parent_hear_once_each() {
        let (orch, base) = task_with_a_batch().await;
        let parked = run_batch_record(&base, false);
        crate::runs::durable_suspend::insert(&orch.db.local, &parked)
            .await
            .unwrap();
        register_warm(&orch);
        let stalls = [stall("req-1"), stall("a-check-lane")];
        let live = Live::of(&stalls);
        let read = live.read();

        assert_eq!(
            escalate(&orch, &stalls, at(19), &read).await,
            Escalated::default()
        );
        assert!(told(&orch).await.is_empty());

        assert_eq!(
            escalate(&orch, &stalls, at(21), &read).await,
            Escalated {
                children: 1,
                parents: 0
            }
        );
        assert_eq!(
            escalate(&orch, &stalls, at(22), &read).await,
            Escalated::default()
        );
        let body = content(&orch, "unplaced-child-req-1").await.unwrap();
        assert!(body.contains("cairn:~/batches/3"), "{body}");
        assert!(body.contains("can never fit"), "{body}");
        assert!(body.contains("`local` declined it"), "{body}");
        let mut released = false;
        for _ in 0..200 {
            let state = orch
                .db
                .local
                .query_opt_text(
                    "SELECT state FROM agent_waits WHERE id = ?1",
                    (parked.id.clone(),),
                )
                .await
                .unwrap();
            if state.as_deref() != Some("pending") {
                released = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        assert!(
            released,
            "the steer sets aside the child's park on its batch"
        );

        assert_eq!(
            escalate(&orch, &stalls, at(41), &read).await,
            Escalated {
                children: 0,
                parents: 1
            }
        );
        assert_eq!(
            escalate(&orch, &stalls, at(45), &read).await,
            Escalated::default()
        );
        assert_eq!(
            told(&orch).await,
            vec![
                ("unplaced-child-req-1".to_string(), "job-1".to_string()),
                ("unplaced-parent-req-1".to_string(), "parent-1".to_string()),
            ]
        );
        let body = content(&orch, "unplaced-parent-req-1").await.unwrap();
        assert!(
            !body.contains("cairn:~/"),
            "the parent gets an absolute handle: {body}"
        );
        assert!(body.contains("/batches/3"), "{body}");
        assert!(body.contains("was told at"), "{body}");
        assert!(
            body.contains("You cannot cancel it from here"),
            "a parent off its task's branch is not offered a cancel it would be refused: {body}"
        );
    }

    /// A batch placed after the pass enumerated it, but before its telling,
    /// is told to nobody, at either bound.
    #[tokio::test]
    async fn a_batch_that_leaves_the_queue_after_enumeration_is_told_to_nobody() {
        let (orch, _) = task_with_a_batch().await;
        let stalls = [stall("req-1")];
        let live = Live::of(&stalls);
        let read = live.read();
        live.place("req-1");
        assert_eq!(
            escalate(&orch, &stalls, at(21), &read).await,
            Escalated::default()
        );
        assert!(told(&orch).await.is_empty());

        let live = Live::of(&stalls);
        let read = live.read();
        escalate(&orch, &stalls, at(21), &read).await;
        live.place("req-1");
        assert_eq!(
            escalate(&orch, &stalls, at(41), &read).await,
            Escalated::default()
        );
        assert_eq!(told(&orch).await.len(), 1, "only the child was told");
    }

    /// An issue node's batch reaches the parent issue's coordinator as one
    /// `child-unplaced` fact, and a coordinator parked on its own work also
    /// gets the steered message that can release that park.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_issue_nodes_watchers_hear_through_the_child_unplaced_fact() {
        use crate::orchestrator::lifecycle::handoff_followup_tests::fixture;
        let orch = fixture("unplaced-issue.db").await;
        orch.db
            .local
            .execute_script(
                "INSERT INTO run_batch_requests (request_id,job_id,run_id,project_id,received_ms,number)
                   VALUES ('req-n','j-builder','run-b','p',1,4);
                 INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,start_mode,created_at,updated_at)
                   VALUES('parent-run','parent-job','parent','p','parent-session','live','fresh',3,3);
                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,yield_reason,start_reason,created_at,started_at,updated_at)
                   VALUES('parent-turn','parent-session','parent-run','parent-job',1,'yielded','wait','initial',3,3,3);
                 UPDATE jobs SET current_turn_id='parent-turn' WHERE id='parent-job';",
            )
            .await
            .unwrap();
        let stalls = [stall("req-n")];
        let live = Live::of(&stalls);
        let read = live.read();

        escalate(&orch, &stalls, at(21), &read).await;
        assert_eq!(
            escalate(&orch, &stalls, at(41), &read).await,
            Escalated {
                children: 0,
                parents: 1
            }
        );
        assert_eq!(
            escalate(&orch, &stalls, at(45), &read).await,
            Escalated::default(),
            "the fact is fingerprinted on the request"
        );
        let pushes = orch
            .db
            .local
            .query_all(
                "SELECT recipient || ' ' || key FROM attention_pushes WHERE key LIKE 'child-unplaced:%'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            pushes,
            vec!["parent-job child-unplaced:cairn://p/prj/2/1/builder/batches/4".to_string()]
        );
        let steer = content(&orch, "unplaced-watcher-parent-job-req-n")
            .await
            .expect("the parked coordinator gets a steered message");
        assert!(steer.contains("child-unplaced"), "{steer}");
    }
}
