//! Durable, sliced pairwise ordering. Only queue authority installs a permutation.
use super::{
    context::hash,
    projection::Owner,
    scorer::{Comparison, ComparisonEvidence, PairwiseScorer},
    store::{self, Lease},
};
use crate::deadline::Deadline;
use crate::execution::queue::{self, PlacementSnapshot};
use crate::orchestrator::{DecisionAccounting, Orchestrator};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use serde::{Deserialize, Serialize};
use std::{
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

const SLICE: Duration = Duration::from_secs(5);
pub(super) const MAX_COMPARISONS: usize = 32;
/// The retry delay, in seconds, after a provider could not answer, and after
/// `SLICE_EXPIRY_LIMIT` slices in a row lost to their own deadline.
const BACKOFF_SECS: i64 = 60;
/// Slices in a row a job may lose to its own deadline mid-comparison, landing
/// no answer, before it backs off: a comparison that always outlives the slice
/// would otherwise retry at every sweep.
pub(super) const SLICE_EXPIRY_LIMIT: i64 = 3;
/// The job record's `backoff_reason` for that backoff, so it never reads as
/// provider trouble.
pub(super) const SLOW_COMPARISONS: &str = "its comparisons take longer than the placement slice";

/// How a slice that ended without finishing its job is retried.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retry {
    /// At the next sweep: the slice used its comparison allowance, landed an
    /// answer before its deadline, or the job released itself.
    Prompt,
    /// After `BACKOFF_SECS`: the provider could not answer.
    ProviderBackoff,
    /// The job's own deadline cut a comparison off before the slice landed
    /// any answer. Retried at the next sweep until `SLICE_EXPIRY_LIMIT`.
    SliceExpired,
}
pub(super) fn permits() -> &'static Arc<tokio::sync::Semaphore> {
    static PERMITS: OnceLock<Arc<tokio::sync::Semaphore>> = OnceLock::new();
    PERMITS.get_or_init(|| Arc::new(tokio::sync::Semaphore::new(2)))
}
#[derive(Default, Serialize, Deserialize)]
struct Progress {
    key: String,
    sorted: Vec<String>,
    remaining: Vec<String>,
    subject: Option<String>,
    lo: usize,
    hi: usize,
    #[serde(default)]
    compared: bool,
    /// An owner-wide rescore's fact tier per entry. `sorted` stays grouped by
    /// tier, highest first, and each entry is searched for only within its
    /// own band, so every band is value-ranked and none is compared across.
    /// Empty for an insertion, which ranks within its subject's band only.
    #[serde(default)]
    tiers: std::collections::BTreeMap<String, super::projection::FactTier>,
}
impl Progress {
    fn start(
        key: String,
        ids: Vec<String>,
        insertion: Option<&str>,
        tiers: std::collections::BTreeMap<String, super::projection::FactTier>,
    ) -> Self {
        if let Some(subject) = insertion {
            let sorted: Vec<_> = ids.into_iter().filter(|v| v != subject).collect();
            let hi = sorted.len();
            Self {
                key,
                sorted,
                subject: Some(subject.into()),
                hi,
                ..Self::default()
            }
        } else {
            Self {
                key,
                remaining: ids,
                tiers,
                ..Self::default()
            }
        }
    }
    fn restore(
        json: &str,
        key: String,
        ids: Vec<String>,
        insertion: Option<&str>,
        tiers: std::collections::BTreeMap<String, super::projection::FactTier>,
    ) -> Self {
        match serde_json::from_str::<Self>(json) {
            Ok(progress) if progress.key == key => progress,
            _ => Self::start(key, ids, insertion, tiers),
        }
    }
    fn tier(&self, id: &str) -> super::projection::FactTier {
        self.tiers.get(id).cloned().unwrap_or_default()
    }
    fn next(&mut self) -> Option<(String, String)> {
        loop {
            if self.subject.is_none() {
                if self.remaining.is_empty() {
                    return None;
                }
                let subject = self.remaining.remove(0);
                let tier = self.tier(&subject);
                self.lo = self.sorted.iter().filter(|id| self.tier(id) > tier).count();
                self.hi = self.lo
                    + self
                        .sorted
                        .iter()
                        .filter(|id| self.tier(id) == tier)
                        .count();
                self.subject = Some(subject);
            }
            if self.lo == self.hi {
                self.sorted.insert(self.lo, self.subject.take().unwrap());
                continue;
            }
            let mid = self.lo + (self.hi - self.lo) / 2;
            return Some((self.subject.clone().unwrap(), self.sorted[mid].clone()));
        }
    }
    fn accept(&mut self, outcome: Comparison) {
        let mid = self.lo + (self.hi - self.lo) / 2;
        self.compared |= outcome.answered();
        match outcome {
            Comparison::Before => self.hi = mid,
            Comparison::After | Comparison::Tie => self.lo = mid + 1,
            Comparison::Unavailable | Comparison::SliceExpired => {}
        }
    }
}
fn snapshot_key(snapshot: &PlacementSnapshot) -> String {
    let mut texts: Vec<_> = snapshot
        .texts
        .iter()
        .map(|(id, t)| (id, &t.text_hash))
        .collect();
    texts.sort();
    hash(
        &serde_json::to_string(&(
            &snapshot.projection,
            &snapshot.context.version,
            &snapshot.queue_version,
            texts,
        ))
        .unwrap(),
    )
}
pub async fn enrich(
    orch: &Orchestrator,
    execution_id: &str,
    deadline: impl Into<Deadline>,
) -> Result<(), String> {
    let deadline = deadline.into();
    let row = orch
        .db
        .local
        .query_opt(
            "SELECT owner_key,membership_id FROM run_queue WHERE execution_id=?1",
            params![execution_id],
            |r| Ok((r.text(0)?, r.text(1)?)),
        )
        .await
        .map_err(|e| e.to_string())?;
    let Some((_, membership)) = row else {
        return Ok(());
    };
    let permit = deadline.timeout(permits().clone().acquire_owned()).await;
    let Ok(Ok(permit)) = permit else {
        return Ok(());
    };
    // A filing that stops waiting must not cut the job's own writes off.
    let (orch, id) = (
        orch.clone(),
        format!("insertion:{execution_id}:{membership}"),
    );
    cairn_common::task::to_completion(async move {
        let _permit = permit;
        run_job(&orch, &id, deadline).await
    })
    .await
}
/// How a slice of a job's work ends: with its outcome, or with a placement to
/// apply, which [`apply_outside_slice`] runs.
pub(super) enum Step {
    Done((bool, String, Retry)),
    Apply {
        snapshot: Box<PlacementSnapshot>,
        ordered: Vec<String>,
        reason: &'static str,
        /// The progress the job records when the placement applies.
        progress: String,
    },
}
pub(super) async fn run_job(
    orch: &Orchestrator,
    id: &str,
    deadline: Deadline,
) -> Result<(), String> {
    if deadline.expired() {
        return Ok(());
    }
    let now = orch.services.clock.now();
    let Some(lease) = store::claim(&orch.db.local, id, now, 30)
        .await
        .map_err(|e| e.to_string())?
    else {
        return Ok(());
    };
    let slice_deadline = deadline.earlier(Instant::now() + SLICE);
    let work = async {
        match lease.kind.as_str() {
            "insertion" | "rescore" => work(orch, &lease, slice_deadline.clone()).await,
            "overlap" => super::overlap::skip(orch, &lease, "filing_overlap_retired")
                .await
                .map(Step::Done),
            "premise" => super::overlap::work(orch, &lease, slice_deadline.clone())
                .await
                .map(Step::Done),
            other => Err(format!("Unknown queue placement job kind: {other}")),
        }
    };
    let result = match slice_deadline.timeout(work).await {
        Ok(Ok(Step::Done(outcome))) => Ok(outcome),
        Ok(Ok(Step::Apply {
            snapshot,
            ordered,
            reason,
            progress,
        })) => {
            apply_outside_slice(
                orch,
                &lease,
                &slice_deadline,
                snapshot,
                ordered,
                reason,
                progress,
            )
            .await
        }
        Ok(Err(error)) => Err(error),
        Err(_) => slice_ran_out(orch, &lease).await,
    };
    match result {
        Ok((complete, progress, retry)) => {
            let delay = settle_slice(&orch.db.local, &lease, retry).await?;
            if !complete {
                store::release(
                    &orch.db.local,
                    &lease,
                    orch.services.clock.now(),
                    delay,
                    &progress,
                )
                .await
                .map_err(|e| e.to_string())?;
            }
            Ok(())
        }
        Err(e) => {
            store::release(
                &orch.db.local,
                &lease,
                orch.services.clock.now(),
                BACKOFF_SECS,
                &lease.progress,
            )
            .await
            .map_err(|e| e.to_string())?;
            Err(e)
        }
    }
}
/// Applies the placement a slice settled on, outside the slice. An expired
/// slice does not begin one. Once begun it runs on its own task to its end, so
/// neither the slice nor a caller that stops waiting can cut its write off
/// between `BEGIN` and `COMMIT`, and the job records what it did. The whole
/// apply is the task, queue lock included: awaiting a spawned write while
/// holding the lock can starve it. A late apply that lost its lease is a no-op:
/// its write rechecks the lease and generation inside the transaction.
async fn apply_outside_slice(
    orch: &Orchestrator,
    lease: &Lease,
    deadline: &Deadline,
    snapshot: Box<PlacementSnapshot>,
    ordered: Vec<String>,
    reason: &'static str,
    progress: String,
) -> Result<(bool, String, Retry), String> {
    let snapshot = *snapshot;
    if deadline.expired() {
        // Not a comparison cut off, so it does not count toward the backoff.
        let progress = current_progress(orch, lease).await?;
        return Ok((false, progress, Retry::Prompt));
    }
    let (owned, held) = (orch.clone(), lease.clone());
    let applied = cairn_common::task::to_completion(async move {
        queue::apply_placement(&owned, &snapshot, &held, &ordered, reason).await
    })
    .await?;
    Ok((
        applied,
        if applied { progress } else { "{}".into() },
        Retry::Prompt,
    ))
}

/// The progress this holder last checkpointed, or the lease's own when it
/// checkpointed none.
async fn current_progress(orch: &Orchestrator, lease: &Lease) -> Result<String, String> {
    Ok(orch.db.local.query_opt(
        "SELECT progress FROM queue_placement_jobs WHERE id=?1 AND lease_owner=?2 AND lease_generation=?3",
        params![lease.id.as_str(),lease.holder.as_str(),lease.lease_generation],|r|r.text(0)
    ).await.map_err(|e|e.to_string())?.unwrap_or_else(||lease.progress.clone()))
}

/// The slice ran out while the job worked, most often while a spawned
/// comparison was settling; that comparison records its own outcome. A
/// ranking that checkpointed an answer this slice advanced. An overlap check
/// decides all its candidates at once, so its slice running out means one
/// outlived it.
async fn slice_ran_out(
    orch: &Orchestrator,
    lease: &Lease,
) -> Result<(bool, String, Retry), String> {
    let progress = current_progress(orch, lease).await?;
    let overlap = lease.kind == "premise";
    if overlap {
        let (db, held) = (orch.db.local.clone(), lease.clone());
        cairn_common::task::to_completion(async move {
            db.execute(
                "UPDATE queue_placement_jobs SET payload=json_set(payload,'$.incomplete_reason','deadline')
                 WHERE id=?1 AND lease_owner=?2 AND lease_generation=?3 AND generation=?4",
                params![held.id.as_str(),held.holder.as_str(),held.lease_generation,held.generation],
            ).await
        })
        .await
        .map_err(|e| e.to_string())?;
    }
    let retry = if !overlap && progress != lease.progress {
        Retry::Prompt
    } else {
        Retry::SliceExpired
    };
    Ok((false, progress, retry))
}

/// Counts a slice lost to its own deadline mid-comparison and returns the
/// retry delay; any other slice ending breaks the run and clears the count.
async fn settle_slice(db: &LocalDb, lease: &Lease, retry: Retry) -> Result<i64, String> {
    let lease = lease.clone();
    db.write(move |conn| {
        let lease = lease.clone();
        Box::pin(async move {
            if retry != Retry::SliceExpired {
                conn.execute(
                    "UPDATE queue_placement_jobs SET payload=json_remove(payload,'$.slice_expiries','$.backoff_reason')
                     WHERE id=?1 AND generation=?2 AND json_extract(payload,'$.slice_expiries') IS NOT NULL",
                    params![lease.id.as_str(), lease.generation],
                )
                .await?;
                return Ok(if retry == Retry::ProviderBackoff { BACKOFF_SECS } else { 1 });
            }
            let mut rows = conn
                .query(
                    "UPDATE queue_placement_jobs
                     SET payload=json_set(payload,'$.slice_expiries',COALESCE(json_extract(payload,'$.slice_expiries'),0)+1)
                     WHERE id=?1 AND lease_owner=?2 AND lease_generation=?3 AND generation=?4
                     RETURNING json_extract(payload,'$.slice_expiries')",
                    params![lease.id.as_str(), lease.holder.as_str(), lease.lease_generation, lease.generation],
                )
                .await?;
            // A fenced-out holder's release is fenced out too.
            let Some(row) = rows.next().await? else {
                return Ok(1);
            };
            let expiries = row.i64(0)?;
            drop(rows);
            if expiries < SLICE_EXPIRY_LIMIT {
                return Ok(1);
            }
            conn.execute(
                "UPDATE queue_placement_jobs SET payload=json_set(payload,'$.backoff_reason',?2) WHERE id=?1 AND generation=?3",
                params![lease.id.as_str(), SLOW_COMPARISONS, lease.generation],
            )
            .await?;
            Ok(BACKOFF_SECS)
        })
    })
    .await
    .map_err(|e| e.to_string())
}
const CACHED_COMPARISON_SQL: &str =
    "SELECT payload FROM queue_comparisons WHERE issue_a=?1 AND issue_b=?2 AND context_version=?3 AND text_hash_a=?4 AND text_hash_b=?5 AND scorer='pairwise' AND scorer_version=1 AND json_extract(payload,'$.outcome') IN ('before','after','tie') ORDER BY id DESC LIMIT 1";

async fn work(orch: &Orchestrator, lease: &Lease, deadline: Deadline) -> Result<Step, String> {
    let owner: Owner = serde_json::from_str(&lease.owner_key).map_err(|e| e.to_string())?;
    // The snapshot cancels a rescore whose owner left the queue: a write the
    // deadline may stop waiting for but must not cut off.
    let (owned, held, of) = (orch.clone(), lease.clone(), owner.clone());
    let snapshot = match deadline
        .timeout(cairn_common::task::to_completion(async move {
            queue::placement_job_snapshot(&owned, &of, &held).await
        }))
        .await
    {
        Ok(result) => match result? {
            Some(snapshot) => snapshot,
            None => return Ok(Step::Done((true, "{}".into(), Retry::Prompt))),
        },
        Err(_) => return Ok(Step::Done((false, lease.progress.clone(), Retry::Prompt))),
    };
    let key = snapshot_key(&snapshot);
    // An insertion ranks within its subject's fact tier; an owner-wide
    // rescore ranks every tier, each band on its own.
    let rescore = lease.kind == "rescore";
    let positions = if rescore {
        snapshot.projection.movable_positions_in_every_tier(&owner)
    } else {
        snapshot.projection.movable_positions(
            &owner,
            snapshot
                .projection
                .lease_tier(lease.execution_id.as_deref()),
        )
    };
    let entry = |i: usize| &snapshot.projection.entries[i];
    let ids: Vec<_> = positions
        .iter()
        .map(|&i| entry(i).execution_id.clone())
        .collect();
    let tiers = if rescore {
        positions
            .iter()
            .map(|&i| (entry(i).execution_id.clone(), entry(i).tier.clone()))
            .collect()
    } else {
        Default::default()
    };
    // A subject outside the movable set cannot be automatically moved.
    if lease.kind == "insertion" && !ids.iter().any(|id| Some(id) == lease.execution_id.as_ref()) {
        return Ok(Step::Apply {
            snapshot: Box::new(snapshot),
            ordered: ids,
            reason: "",
            progress: "{}".into(),
        });
    }
    let mut progress = Progress::restore(
        &lease.progress,
        key,
        ids,
        if lease.kind == "insertion" {
            lease.execution_id.as_deref()
        } else {
            None
        },
        tiers,
    );

    let mut retry = Retry::Prompt;
    let mut landed = false;
    let mut count = 0;
    while !deadline.expired() && count < MAX_COMPARISONS {
        let Some((a, b)) = progress.next() else {
            let reason = if progress.compared {
                "Ranked by pairwise v1"
            } else {
                ""
            };
            return Ok(Step::Apply {
                ordered: progress.sorted.clone(),
                progress: serde_json::to_string(&progress).unwrap(),
                snapshot: Box::new(snapshot),
                reason,
            });
        };
        let mut evidence_lease = lease.clone();
        if let Some(entry) = snapshot
            .projection
            .entries
            .iter()
            .find(|e| e.execution_id == a)
        {
            evidence_lease.execution_id = Some(entry.execution_id.clone());
            evidence_lease.membership_id = Some(entry.membership_id.clone());
        }
        let a = snapshot
            .texts
            .get(&a)
            .ok_or("Missing issue text in placement snapshot")?;
        let b = snapshot
            .texts
            .get(&b)
            .ok_or("Missing issue text in placement snapshot")?;
        let cached = orch
            .db
            .local
            .query_opt(
                CACHED_COMPARISON_SQL,
                params![
                    a.issue_id.as_str(),
                    b.issue_id.as_str(),
                    snapshot.context.version.as_str(),
                    a.text_hash.as_str(),
                    b.text_hash.as_str()
                ],
                |r| r.text(0),
            )
            .await
            .map_err(|e| e.to_string())?;
        let cached = cached
            .and_then(|v| serde_json::from_str::<ComparisonEvidence>(&v).ok())
            .filter(|e| e.outcome.answered());
        let evidence = if let Some(e) = cached {
            e
        } else {
            let (orch, lease, context, a, b) = (
                orch.clone(),
                evidence_lease.clone(),
                snapshot.context.clone(),
                a.clone(),
                b.clone(),
            );
            // The evidence task owns only provider work and recording, never
            // application authority. Dropping a scheduling slice cannot lose
            // accounting for a request already sent.
            let deadline = deadline.clone();
            cairn_common::task::spawn(async move {
                let evidence_lease = lease.clone();
                let scorer = PairwiseScorer::new(orch.clone(), lease.project_id.clone());
                let accounting = DecisionAccounting::default();
                let evidence = scorer
                    .compare(&context, &a, &b, deadline, accounting.clone())
                    .await;
                let comparison_id = uuid::Uuid::new_v4().to_string();
                persist_evidence(
                    &orch.db.local,
                    &evidence_lease,
                    &comparison_id,
                    &evidence,
                    orch.services.clock.now(),
                )
                .await?;
                // Read before the snapshot: a call settling during the write
                // below is then followed up instead of lost between a stale
                // snapshot and a fresh settled check.
                let settled = accounting.is_settled();
                persist_accounting(&orch.db.local, &lease, &comparison_id, &accounting).await?;
                if !settled {
                    let orch = orch.clone();
                    let lease = lease.clone();
                    cairn_common::task::spawn(async move {
                        accounting.wait_settled().await;
                        if let Err(e) =
                            persist_accounting(&orch.db.local, &lease, &comparison_id, &accounting)
                                .await
                        {
                            log::error!("queue placement late accounting: {e}");
                        }
                    });
                }
                Ok::<_, String>(evidence)
            })
            .await
            .map_err(|e| e.to_string())??
        };
        count += 1;
        match evidence.outcome {
            Comparison::Unavailable => {
                retry = Retry::ProviderBackoff;
                break;
            }
            Comparison::SliceExpired => {
                if !landed {
                    retry = Retry::SliceExpired;
                }
                break;
            }
            Comparison::Before | Comparison::After | Comparison::Tie => {}
        }
        // Evidence that arrives after the slice deadline is retained, but only
        // a later lease may reuse it after revalidating the full snapshot.
        if deadline.expired() {
            break;
        }
        progress.accept(evidence.outcome);
        landed = true;
        let (checkpoint, l, db) = (
            serde_json::to_string(&progress).unwrap(),
            lease.clone(),
            orch.db.local.clone(),
        );
        cairn_common::task::to_completion(async move {
            db.write(move |conn| {
                let (checkpoint,l)=(checkpoint.clone(),l.clone());
                Box::pin(async move {
                    conn.execute("UPDATE queue_placement_jobs SET progress=?4 WHERE id=?1 AND state='leased' AND lease_owner=?2 AND lease_generation=?3 AND generation=?5",
                        params![l.id,l.holder,l.lease_generation,checkpoint,l.generation]).await?;
                    Ok(())
                })
            }).await
        }).await.map_err(|e|e.to_string())?;
    }
    Ok(Step::Done((
        false,
        serde_json::to_string(&progress).unwrap(),
        retry,
    )))
}
async fn persist_evidence(
    db: &LocalDb,
    lease: &Lease,
    id: &str,
    evidence: &ComparisonEvidence,
    now: i64,
) -> Result<(), String> {
    let (lease, evidence, id) = (lease.clone(), evidence.clone(), id.to_owned());
    db.write(move |conn| {
        let (l,e,id)=(lease.clone(),evidence.clone(),id.clone());
        Box::pin(async move {
            let payload=serde_json::to_string(&e).unwrap();
            conn.execute("INSERT INTO queue_comparisons(id,project_id,owner_key,job_id,generation,execution_id,membership_id,issue_a,issue_b,text_hash_a,text_hash_b,context_version,scorer,scorer_version,created_at,payload) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16)",
                params![id,l.project_id,l.owner_key,l.id,l.generation,l.execution_id.unwrap_or_default(),l.membership_id.unwrap_or_default(),e.a,e.b,e.a_text_hash,e.b_text_hash,e.context_version,e.scorer,e.version as i64,now,payload]).await?;
            Ok(())
        })
    }).await.map_err(|e|e.to_string())
}

pub(super) async fn persist_accounting(
    db: &LocalDb,
    lease: &Lease,
    id: &str,
    accounting: &DecisionAccounting,
) -> Result<(), String> {
    let records = accounting.snapshot();
    let calls = records.len() as i64;
    let input: i64 = records.iter().filter_map(|r| r.input_tokens).sum();
    let output: i64 = records.iter().filter_map(|r| r.output_tokens).sum();
    let encoded = serde_json::to_value(&records).map_err(|e| e.to_string())?;
    let costs: Vec<_> = encoded
        .as_array()
        .into_iter()
        .flatten()
        .map(|record| record.get("cost_usd").and_then(serde_json::Value::as_f64))
        .collect();
    let cost_known_usd: f64 = costs.iter().flatten().sum();
    let cost_unknown_calls = costs.iter().filter(|cost| cost.is_none()).count() as i64;
    let payload = encoded.to_string();
    let (job, id) = (lease.id.clone(), id.to_owned());
    db.write(move |conn| {
        let (job,id,payload)=(job.clone(),id.clone(),payload.clone());
        Box::pin(async move {
            let mut rows=conn.query("SELECT COALESCE(json_extract(payload,'$.accounted_calls'),0), COALESCE(json_extract(payload,'$.accounted_input'),0), COALESCE(json_extract(payload,'$.accounted_output'),0) FROM queue_comparisons WHERE id=?1",params![id.as_str()]).await?;
            let Some(row)=rows.next().await? else {return Ok(())};
            let previous=(row.i64(0)?,row.i64(1)?,row.i64(2)?);
            drop(rows);
            conn.execute("UPDATE queue_placement_jobs SET decide_calls=decide_calls+?2,input_tokens=input_tokens+?3,output_tokens=output_tokens+?4 WHERE id=?1",
                params![job.as_str(),calls-previous.0,input-previous.1,output-previous.2]).await?;
            conn.execute("UPDATE queue_placement_jobs SET payload=json_set(payload,
                '$.cost_known_usd',COALESCE(json_extract(payload,'$.cost_known_usd'),0)+?2-COALESCE((SELECT json_extract(payload,'$.accounted_cost_known_usd') FROM queue_comparisons WHERE id=?4),0),
                '$.cost_unknown_calls',COALESCE(json_extract(payload,'$.cost_unknown_calls'),0)+?3-COALESCE((SELECT json_extract(payload,'$.accounted_cost_unknown_calls') FROM queue_comparisons WHERE id=?4),0)) WHERE id=?1",
                params![job.as_str(),cost_known_usd,cost_unknown_calls,id.as_str()]).await?;
            conn.execute("UPDATE queue_placements SET payload=json_set(payload,'$.cost_known_usd',(SELECT json_extract(payload,'$.cost_known_usd') FROM queue_placement_jobs WHERE id=?1),'$.cost_unknown_calls',(SELECT json_extract(payload,'$.cost_unknown_calls') FROM queue_placement_jobs WHERE id=?1)) WHERE job_id=?1",
                params![job.as_str()]).await?;
            conn.execute("UPDATE queue_placements SET payload=json_set(payload,'$.decide_calls',(SELECT decide_calls FROM queue_placement_jobs WHERE id=?1),'$.input_tokens',(SELECT input_tokens FROM queue_placement_jobs WHERE id=?1),'$.output_tokens',(SELECT output_tokens FROM queue_placement_jobs WHERE id=?1)) WHERE job_id=?1",
                params![job.as_str()]).await?;
            conn.execute("UPDATE queue_comparisons SET payload=json_set(payload,'$.accounting',json(?2),'$.accounted_calls',?3,'$.accounted_input',?4,'$.accounted_output',?5,'$.accounted_cost_known_usd',?6,'$.accounted_cost_unknown_calls',?7) WHERE id=?1",
                params![id,payload,calls,input,output,cost_known_usd,cost_unknown_calls]).await?;
            Ok(())
        })
    }).await.map_err(|e|e.to_string())
}

const APPLIED_RESCORE_CONTEXT_SQL: &str =
    "SELECT context_version FROM queue_placements WHERE job_id=?1 AND status='applied' ORDER BY sequence DESC LIMIT 1";

#[cfg(test)]
async fn applied_rescore_context(db: &LocalDb, key: &str) -> Result<Option<String>, String> {
    db.query_opt(
        APPLIED_RESCORE_CONTEXT_SQL,
        params![format!("rescore:{key}")],
        |r| r.text(0),
    )
    .await
    .map_err(|e| e.to_string())
}

/// Baseline initialization and the applied-context read share one private
/// transaction. Summary-only carriers retain every receipt and throttle field.
async fn ranked_or_baseline_context(
    db: &LocalDb,
    owner: &Owner,
    current: &str,
    now: i64,
) -> Result<String, String> {
    let (owner, current) = (owner.clone(), current.to_owned());
    db.write(move |conn| {
        let (owner, current) = (owner.clone(), current.clone());
        Box::pin(async move {
            let id = format!("rescore:{}", owner.key());
            let mut applied = conn
                .query(APPLIED_RESCORE_CONTEXT_SQL, params![id.as_str()])
                .await?;
            if let Some(row) = applied.next().await? {
                return row.text(0);
            }
            drop(applied);
            conn.execute(
                "INSERT INTO queue_placement_jobs
                 (id,project_id,owner_key,kind,state,baseline_context_version,created_at,updated_at)
                 VALUES(?1,?2,?3,'rescore','completed',?4,?5,?5)
                 ON CONFLICT(id) DO UPDATE SET baseline_context_version=?4
                 WHERE baseline_context_version IS NULL",
                params![
                    id.as_str(),
                    owner.project_id.as_str(),
                    owner.key(),
                    current,
                    now
                ],
            )
            .await?;
            let mut baseline = conn
                .query(
                    "SELECT baseline_context_version FROM queue_placement_jobs WHERE id=?1",
                    params![id],
                )
                .await?;
            baseline
                .next()
                .await?
                .expect("baseline carrier exists")
                .text(0)
        })
    })
    .await
    .map_err(|e| e.to_string())
}

/// Compare canonical sources with completed full rankings before dispatch.
/// Scheduling observations never stand in for the applied context version.
pub(super) async fn reconcile_contexts(orch: &Orchestrator) -> Result<(), String> {
    for (owner, db) in queue::placement_context_owners(orch).await? {
        let context = async {
            let project_key = db
                .query_opt(
                    "SELECT key FROM projects WHERE id=?1",
                    params![owner.project_id.as_str()],
                    |r| r.text(0),
                )
                .await
                .map_err(|e| e.to_string())?
                .ok_or_else(|| format!("Placement project {} is unavailable", owner.project_id))?;
            super::context::ContextSnapshot::load(
                &db,
                &owner.project_id,
                &project_key,
                owner.thread_id.as_deref(),
            )
            .await
        }
        .await;
        let context = match context {
            Ok(context) => context,
            Err(e) => {
                log::warn!("queue placement context unavailable: {e}");
                continue;
            }
        };
        let previous = ranked_or_baseline_context(
            &orch.db.local,
            &owner,
            &context.version,
            orch.services.clock.now(),
        )
        .await?;
        if previous != context.version {
            store::request_rescore(
                &orch.db.local,
                &owner,
                &context.version,
                orch.services.clock.now(),
            )
            .await
            .map_err(|e| e.to_string())?;
        } else {
            store::cancel_rescore(
                &orch.db.local,
                &owner,
                &context.version,
                orch.services.clock.now(),
            )
            .await
            .map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}

/// The gate loop invokes this after settle, at startup and every cadence.
pub async fn sweep(orch: &Orchestrator) -> Result<(), String> {
    sweep_within(orch, || (Instant::now() + SLICE).into())
        .await
        .map(drop)
}

/// The sweep, with each dispatched job's slice deadline taken from `slice`.
/// Returns the dispatched workers; production detaches them, while a test
/// awaits them under a deadline it controls instead of the wall clock.
pub(super) async fn sweep_within(
    orch: &Orchestrator,
    slice: impl Fn() -> Deadline,
) -> Result<Vec<tokio::task::JoinHandle<()>>, String> {
    if let Err(error) = super::overlap::catch_up_premises(orch).await {
        log::warn!("merge premise catch-up deferred: {error}");
    }
    super::passive::publish_pending_summaries(orch).await?;
    reconcile_contexts(orch).await?;
    let mut workers = Vec::new();
    for id in store::due(&orch.db.local, orch.services.clock.now(), 8)
        .await
        .map_err(|e| e.to_string())?
    {
        let Ok(permit) = permits().clone().try_acquire_owned() else {
            break;
        };
        let (orch, deadline) = (orch.clone(), slice());
        workers.push(cairn_common::task::spawn(async move {
            let _permit = permit;
            if let Err(e) = run_job(&orch, &id, deadline).await {
                log::warn!("queue placement worker: {e}")
            }
        }));
    }
    Ok(workers)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn rescore_throttle_coalesces_and_expired_holders_cannot_reset_progress() {
        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        let db = &orch.db.local;
        let owner = Owner {
            project_id: "p".into(),
            thread_id: None,
        };
        let id = format!("rescore:{}", owner.key());
        db.execute("INSERT INTO queue_placement_jobs(id,owner_key,kind,state,context_version) VALUES(?1,?2,'rescore','completed','v1')",
            params![id.as_str(),owner.key()]).await.unwrap();
        db.execute(r#"UPDATE queue_placement_jobs SET summary_generation=4,summary_delivered_generation=3,payload='{"queue_summary":"kept"}' WHERE id=?1"#,
            params![id.as_str()]).await.unwrap();
        assert_eq!(
            ranked_or_baseline_context(db, &owner, "v0", 90)
                .await
                .unwrap(),
            "v0"
        );
        assert_eq!(
            ranked_or_baseline_context(db, &owner, "changed", 91)
                .await
                .unwrap(),
            "v0"
        );
        let other = Owner {
            project_id: "q".into(),
            thread_id: None,
        };
        assert_eq!(
            ranked_or_baseline_context(db, &other, "first", 90)
                .await
                .unwrap(),
            "first"
        );
        assert_eq!(
            ranked_or_baseline_context(db, &other, "later", 91)
                .await
                .unwrap(),
            "first"
        );
        assert!(store::due(db, 99, 8).await.unwrap().is_empty());
        let carrier = db.query_opt(
            "SELECT state,summary_generation,summary_delivered_generation,payload FROM queue_placement_jobs WHERE id=?1",
            params![id.as_str()], |r| Ok((r.text(0)?,r.i64(1)?,r.i64(2)?,r.text(3)?)),
        ).await.unwrap().unwrap();
        assert_eq!(
            carrier,
            (
                "completed".into(),
                4,
                3,
                r#"{"queue_summary":"kept"}"#.into()
            )
        );
        store::request_rescore(db, &owner, "v1", 100).await.unwrap();
        let first = store::claim(db, &id, 100, 10).await.unwrap().unwrap();
        assert!(store::claim(db, &id, 101, 10).await.unwrap().is_none());
        store::request_rescore(db, &owner, "v1", 102).await.unwrap();
        store::release(db, &first, 103, 0, "saved").await.unwrap();
        let second = store::claim(db, &id, 103, 10).await.unwrap().unwrap();
        assert_eq!(second.progress, "saved");
        store::release(db, &first, 104, 0, "stale").await.unwrap();
        store::release(db, &second, 104, 0, "newer").await.unwrap();
        store::request_rescore(db, &owner, "v2", 105).await.unwrap();
        store::request_rescore(db, &owner, "v3", 106).await.unwrap();
        assert!(store::claim(db, &id, 1899, 10).await.unwrap().is_none());
        let newest = store::claim(db, &id, 1900, 10).await.unwrap().unwrap();
        assert_eq!(newest.generation, 3);
        assert_eq!(newest.progress, "{}");
        db.execute("INSERT INTO queue_placements(id,owner_key,job_id,status,context_version,applied_at) VALUES('full',?1,?2,'applied','v1',100)",
            params![owner.key(),id.as_str()]).await.unwrap();
        db.execute_script(
            "INSERT INTO queue_placement_jobs(id,kind) VALUES('insert','insertion');",
        )
        .await
        .unwrap();
        db.execute("INSERT INTO queue_placements(id,owner_key,job_id,status,context_version,applied_at) VALUES('new-filing',?1,'insert','applied','v3',200)",
            params![owner.key()]).await.unwrap();
        assert_eq!(
            applied_rescore_context(db, &owner.key())
                .await
                .unwrap()
                .as_deref(),
            Some("v1")
        );
        db.execute("INSERT INTO queue_placements(id,owner_key,job_id,status,context_version,applied_at) VALUES('full-new',?1,?2,'applied','v2',100)",
            params![owner.key(),id.as_str()]).await.unwrap();
        assert_eq!(
            applied_rescore_context(db, &owner.key())
                .await
                .unwrap()
                .as_deref(),
            Some("v2")
        );
        assert_eq!(
            ranked_or_baseline_context(db, &owner, "ignored", 1901)
                .await
                .unwrap(),
            "v2"
        );
        let plan = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {APPLIED_RESCORE_CONTEXT_SQL}"),
                params![id],
                |r| r.text(3),
            )
            .await
            .unwrap()
            .join("\n");
        store::cancel_rescore(db, &owner, "v2", 1901).await.unwrap();
        store::release(db, &newest, 1902, 0, "stale").await.unwrap();
        assert!(store::claim(db, &newest.id, 4000, 10)
            .await
            .unwrap()
            .is_none());
        let cancelled = db.query_opt(
            "SELECT state,progress,last_rescore_started_at,generation FROM queue_placement_jobs WHERE id=?1",
            params![newest.id.as_str()],
            |r| Ok((r.text(0)?,r.text(1)?,r.i64(2)?,r.i64(3)?)),
        ).await.unwrap().unwrap();
        assert_eq!(
            cancelled,
            ("cancelled".into(), "{}".into(), 1900, newest.generation + 1)
        );
        store::request_rescore(db, &owner, "v4", 1903)
            .await
            .unwrap();
        assert!(store::claim(db, &newest.id, 3699, 10)
            .await
            .unwrap()
            .is_none());
        assert!(store::claim(db, &newest.id, 3700, 10)
            .await
            .unwrap()
            .is_some());
        let owner_plan = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {}", queue::PLACEMENT_CONTEXT_OWNERS_SQL),
                (),
                |r| r.text(3),
            )
            .await
            .unwrap()
            .join("\n");
        assert!(
            owner_plan.contains("COVERING INDEX idx_run_queue_owner"),
            "{owner_plan}"
        );
        assert!(
            owner_plan.contains("sqlite_autoindex_queue_position_locks_1"),
            "{owner_plan}"
        );
        assert!(
            !owner_plan.contains("SCAN ") && !cairn_core_base::storage::plan_has_sort(&owner_plan),
            "{owner_plan}"
        );
        db.execute("INSERT INTO run_queue(execution_id,issue_id,rank,added_at,owner_key) VALUES('ghost','ghost',1,1,?1)",
            params![owner.key()]).await.unwrap();
        let active = store::claim(db, &newest.id, 3731, 10)
            .await
            .unwrap()
            .unwrap();
        // An unknown stored member is offline, not absent: retain retryability.
        assert!(queue::placement_job_snapshot(&orch, &owner, &active)
            .await
            .is_err());
        store::release(db, &active, 3732, 60, "{}").await.unwrap();
        assert!(store::claim(db, &newest.id, 3791, 10)
            .await
            .unwrap()
            .is_none());
        db.execute("DELETE FROM run_queue WHERE execution_id='ghost'", ())
            .await
            .unwrap();
        let orphan = store::claim(db, &newest.id, 3792, 10)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            work(&orch, &orphan, (Instant::now() + SLICE).into())
                .await
                .unwrap(),
            Step::Done((true, _, _))
        ));
        store::release(db, &orphan, 3793, 0, "late").await.unwrap();
        let terminal = db.query_opt(
            "SELECT state,generation,last_rescore_started_at,progress FROM queue_placement_jobs WHERE id=?1",
            params![newest.id.as_str()], |r| Ok((r.text(0)?,r.i64(1)?,r.i64(2)?,r.text(3)?)),
        ).await.unwrap().unwrap();
        assert_eq!(
            terminal,
            ("cancelled".into(), orphan.generation + 1, 3700, "{}".into())
        );
        let seek = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {}", queue::PLACEMENT_OWNER_EXISTS_SQL),
                params![owner.key()],
                |r| r.text(3),
            )
            .await
            .unwrap()
            .join("\n");
        eprintln!("owner existence plan: {seek}");
        assert!(
            seek.contains("COVERING INDEX idx_run_queue_owner"),
            "{seek}"
        );
        assert!(
            !seek.contains("SCAN ") && !cairn_core_base::storage::plan_has_sort(&seek),
            "{seek}"
        );
        // Returning membership can request the same unapplied version again,
        // but cancellation must not reset the last actual start's throttle.
        store::request_rescore(db, &owner, "v4", 3794)
            .await
            .unwrap();
        assert!(store::claim(db, &newest.id, 5499, 10)
            .await
            .unwrap()
            .is_none());
        assert!(store::claim(db, &newest.id, 5500, 10)
            .await
            .unwrap()
            .is_some());
        // UUID ordering deliberately places unavailable evidence first.
        db.execute_script(
            r#"INSERT INTO queue_comparisons(id,payload) VALUES
            ('000-valid','{"outcome":"before"}'),
            ('zzz-unavailable','{"outcome":"unavailable"}');"#,
        )
        .await
        .unwrap();
        let cached = db
            .query_opt(CACHED_COMPARISON_SQL, params!["", "", "", "", ""], |r| {
                r.text(0)
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cached, r#"{"outcome":"before"}"#);
        let cache_plan = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {CACHED_COMPARISON_SQL}"),
                params!["", "", "", "", ""],
                |r| r.text(3),
            )
            .await
            .unwrap()
            .join("\n");
        eprintln!("comparison cache plan: {cache_plan}");
        assert!(
            cache_plan.contains("idx_queue_comparisons_context"),
            "{cache_plan}"
        );
        assert!(
            !cache_plan.contains("SCAN ") && !cairn_core_base::storage::plan_has_sort(&cache_plan),
            "{cache_plan}"
        );
        assert!(plan.contains("idx_queue_placements_job"), "{plan}");
        assert!(
            !plan.contains("SCAN ") && !cairn_core_base::storage::plan_has_sort(&plan),
            "{plan}"
        );
    }
    #[test]
    fn reinsertion_is_resumable_and_ties_follow_the_compared_entry() {
        let mut p = Progress::start(
            "key".into(),
            vec!["a".into(), "b".into(), "c".into()],
            None,
            Default::default(),
        );
        assert_eq!(p.next(), Some(("b".into(), "a".into())));
        p.accept(Comparison::Before);
        let json = serde_json::to_string(&p).unwrap();
        let mut p: Progress = serde_json::from_str(&json).unwrap();
        assert_eq!(p.next(), Some(("c".into(), "a".into())));
        p.accept(Comparison::Tie);
        assert_eq!(p.next(), None);
        assert_eq!(p.sorted, ["b", "a", "c"]);
    }
    #[test]
    fn unavailable_does_not_advance_binary_search() {
        let mut p = Progress::start(
            "key".into(),
            vec!["a".into(), "b".into(), "new".into()],
            Some("new"),
            Default::default(),
        );
        let pair = p.next();
        p.accept(Comparison::Unavailable);
        assert_eq!(p.next(), pair);
        p.accept(Comparison::Before);
        p.accept(Comparison::Before);
        assert_eq!(p.next(), None);
        assert_eq!(p.sorted, ["new", "a", "b"]);
    }
    /// A rescore searches each entry only within its own band, so the first
    /// entry of a band is placed without a comparison and bands stay grouped,
    /// highest tier first.
    #[test]
    fn a_rescore_compares_only_within_a_band() {
        let tiers = [("lo1", 0), ("hi1", 1), ("lo2", 0), ("hi2", 1)]
            .into_iter()
            .map(|(id, t)| {
                (
                    id.to_string(),
                    crate::execution::placement::projection::FactTier {
                        head: false,
                        demand: t,
                        support: Default::default(),
                    },
                )
            })
            .collect();
        let mut p = Progress::start(
            "key".into(),
            vec!["lo1".into(), "hi1".into(), "lo2".into(), "hi2".into()],
            None,
            tiers,
        );
        assert_eq!(p.next(), Some(("lo2".into(), "lo1".into())));
        p.accept(Comparison::Before);
        assert_eq!(p.next(), Some(("hi2".into(), "hi1".into())));
        p.accept(Comparison::Before);
        assert_eq!(p.next(), None);
        assert_eq!(p.sorted, ["hi2", "hi1", "lo2", "lo1"]);
    }
    #[test]
    fn integer_tiers_restart_even_when_the_snapshot_key_matches() {
        let legacy = r#"{"key":"same","sorted":["old"],"remaining":[],"subject":null,"lo":0,"hi":0,"tiers":{"old":1}}"#;
        let mut progress = Progress::restore(
            legacy,
            "same".into(),
            vec!["a".into(), "b".into()],
            None,
            Default::default(),
        );
        assert_eq!(progress.next(), Some(("b".into(), "a".into())));
        let tier = crate::execution::placement::projection::FactTier {
            head: false,
            demand: 1,
            support: "1/3".parse().unwrap(),
        };
        progress.tiers.insert("a".into(), tier);
        let json = serde_json::to_string(&progress).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&json).unwrap()["tiers"]["a"],
            serde_json::json!({"demand":1,"support":"1/3"})
        );
        let restored = Progress::restore(&json, "same".into(), vec![], None, Default::default());
        assert_eq!(restored.sorted, progress.sorted);
        assert_eq!(restored.subject, progress.subject);
    }
}
