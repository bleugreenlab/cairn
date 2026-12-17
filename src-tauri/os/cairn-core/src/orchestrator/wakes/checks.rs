//! The elective turn-end face of the checks-settlement condition.
//!
//! `run.waitFor {kind:"checks"}` is for a turn that is blocked on a node's
//! lanes right now. This is for the orchestrator whose turn is otherwise
//! complete: subscribe, end the turn, and be resumed when the child's lanes stop
//! moving. A thread merging a child's PR is the canonical consumer, and it lives
//! at turn boundaries rather than mid-turn.
//!
//! Both surfaces ask [`crate::execution::checks_settlement`] the same question,
//! so a node cannot be settled for one and moving for the other.

use crate::execution::checks_settlement::{node_checks_settlement, ChecksSnapshot};
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;

use super::routing::route_wake;
use super::types::*;

/// The resume message a subscriber sees: the node, the one-word verdict, the
/// lane tally, the lanes as [`ChecksSnapshot::lane_account`] orders and groups
/// them, and the URI to read for the output.
pub(crate) fn format_checks_settled_message(
    label: &str,
    uri: &str,
    snapshot: &ChecksSnapshot,
) -> String {
    if snapshot.verdict() == "held" {
        let mut out = format!(
            "[Checks held] `{label}` has nothing to review yet ({}). Read {uri} for details.",
            snapshot.tally()
        );
        push_settlement_body(&mut out, snapshot);
        return out;
    }
    let headline = match snapshot.outcome().as_str() {
        "settled" => "Checks settled".to_string(),
        outcome => format!("Checks {}", outcome.replace('_', " ")),
    };
    let mut out = format!(
        "[{headline}] `{label}` \u{2014} {} ({}). Read {uri} for the lanes' own output.",
        snapshot.verdict(),
        snapshot.tally()
    );
    push_settlement_body(&mut out, snapshot);
    out
}

/// What follows a settlement's headline: the lanes, a retired node's note, the
/// lanes that produced no verdict, and how the wave ended when it did not answer.
///
/// A reason every lane shares is said once. When the lanes rolled up into one
/// line all carry the wave's own terminal reason, the body leads with how the
/// wave ended and the line names only the lanes; when that line already names
/// every verdictless lane, they are not listed a second time.
fn push_settlement_body(out: &mut String, snapshot: &ChecksSnapshot) {
    let verdictless = match &snapshot.settlement {
        crate::execution::checks_settlement::Settlement::Settled { verdictless }
            if !verdictless.is_empty() =>
        {
            Some(verdictless)
        }
        _ => None,
    };
    let wave = snapshot.wave_ending();
    // The one sentence saying why the lanes stopped, and the reason it carries.
    // A retired node's note already says why nothing will run them.
    let (ending, reason) = match (&wave, verdictless) {
        (Some(wave), _) => (
            Some(wave.clone()),
            snapshot
                .terminal_reason
                .as_deref()
                .filter(|reason| wave.contains(reason)),
        ),
        (None, Some(_)) if snapshot.retired.is_none() => {
            let reason = snapshot.terminal_reason.as_deref().unwrap_or(
                "legacy check state has no durable attempt reason; the restart-protection dwell elapsed",
            );
            (Some(format!("Terminal reason: {reason}.")), Some(reason))
        }
        _ => (None, None),
    };
    let account = snapshot.lane_account(reason);
    let mut ending = ending;
    if account.reason_folded {
        if let Some(ending) = ending.take() {
            out.push_str("\n\n");
            out.push_str(&ending);
        }
    }
    if !account.lines.is_empty() {
        out.push_str("\n\n");
        out.push_str(&account.lines.join("\n"));
    }
    // With no lanes on record the headline's tally already says why.
    let lanes_on_record = snapshot
        .retired
        .as_ref()
        .is_none_or(|retired| retired.head.is_some());
    if let Some(note) = snapshot.retirement_note().filter(|_| lanes_on_record) {
        out.push_str("\n\n");
        out.push_str(&note);
    }
    let mut tail: Vec<String> = Vec::new();
    if let Some(verdictless) = verdictless.filter(|_| !account.verdictless_grouped) {
        tail.push(format!(
            "These lanes had no verdict: {}.",
            verdictless.join(", ")
        ));
    }
    tail.extend(ending);
    if !tail.is_empty() {
        out.push_str("\n\n");
        out.push_str(&tail.join(" "));
    }
}

/// The receipt key of one settlement of the lanes at `uri`.
pub(crate) fn checks_settled_fact_key(uri: &str, snapshot: &ChecksSnapshot) -> String {
    format!("condition:{uri}:{}", snapshot.settlement_identity())
}

/// Route a settled-checks wake to every job watching this node's lanes.
///
/// Three callers can route one settlement: the edge, the subscribe-time
/// immediate fire and the verdictless confirm. The broadcast is keyed by the
/// settlement's identity, so each watcher receives one message for it however
/// many of them do (the cairn/4820 five-copy specimen), while a new actionable
/// verdict is a new settlement and a new message.
pub(crate) async fn route_checks_settled(
    orch: &Orchestrator,
    label: &str,
    uri: &str,
    snapshot: &ChecksSnapshot,
) -> Result<WakeRouteAction, String> {
    route_wake(
        orch,
        WakeEvent {
            source: WakeSource::Condition {
                reference: uri.to_string(),
            },
            fact_kind: FACT_KIND_CHECKS_SETTLED.to_string(),
            detail_uri: Some(uri.to_string()),
            delivery: WakeDelivery::Broadcast {
                message: format_checks_settled_message(label, uri, snapshot),
            },
            urgency: DeliveryUrgency::Queue,
            muted: MutedDelivery::Drop,
            fact_key: Some(checks_settled_fact_key(uri, snapshot)),
        },
    )
    .await
}

/// The settled-checks edge: called at the moments a node's lanes can newly
/// stop moving, and a no-op at every other.
///
/// Those moments are a turn end, a wave's release (whatever state it ended
/// in: completed, cancelled, withdrawn, skipped or failed), and the node's
/// issue resolving while no wave of its was in flight
/// ([`route_checks_settled_edges_for_issue`]). A wave cancelled because a newer
/// commit replaced it arms its successor before this runs, so it reads as
/// moving and fires nothing; the successor's release does.
///
/// Ordering is what makes this correct without a dwell. The turn-end caller runs
/// AFTER `spawn_turn_end_checks`, so a wave that is going to run has already
/// claimed its single-flight slot by the time settlement is asked; the
/// wave-completion caller runs after that slot is released and every verdict is
/// written. Neither can observe the gap between a turn ending and its wave
/// arming, which is the one reading a poller has to wait out.
///
/// The subscriber gate comes first because settlement is a repository-backed
/// read and every turn end of every node reaches here. Almost none are watched.
///
/// An error is a read or a routing that failed, so the edge may not have
/// reached a subscriber; nothing to route (no subscriber, no settlement yet,
/// no coordinates) is `Ok`.
pub(crate) async fn route_checks_settled_edge(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| format!("{job_id}: no database ({error})"))?;
    let coords = match crate::execution::checks_turn_end::resolve_job_coords(&db, job_id).await {
        Ok(Some(coords)) => coords,
        Ok(None) => return Ok(()),
        Err(error) => return Err(format!("{job_id}: coordinates unread ({error})")),
    };
    let uri = crate::execution::checks_turn_end::checks_uri_for_job(&coords);
    match super::store::any_active_subscriber(&orch.db.local, SOURCE_KIND_CONDITION, &uri).await {
        Ok(false) => return Ok(()),
        Ok(true) => {}
        Err(error) => {
            log::warn!("checks-settled edge for {uri}: subscriber gate failed ({error})");
            return Err(format!("{uri}: subscriber gate failed ({error})"));
        }
    }
    let snapshot = match node_checks_settlement(orch, job_id, None).await {
        Ok(snapshot) => snapshot,
        Err(error) => {
            log::debug!("checks-settled edge for {uri}: no settlement snapshot ({error})");
            return Ok(());
        }
    };
    if !snapshot.settlement.is_settled() {
        return Ok(());
    }
    route_checks_settled(orch, &coords.node_segment, &uri, &snapshot)
        .await
        .map_err(|error| {
            log::warn!("checks-settled edge for {uri}: routing failed ({error})");
            format!("{uri}: routing failed ({error})")
        })
        .map(|_| ())
}

/// Route the settled edge for every node of an issue that has just resolved.
///
/// A resolution retires the issue's nodes, which settles their lanes for good,
/// and is a settling moment no wave announces when none was in flight: the
/// node had finished its turn and its wave long before the merge, or was
/// mid-turn when it was stopped. A node whose wave IS in flight is left to that
/// wave, which the resolution cancels and whose release routes the edge with
/// the cancellation in its words.
///
/// Every node is attempted; an error names each whose edge may not have been
/// routed, or the census that failed.
pub(crate) async fn route_checks_settled_edges_for_issue(
    orch: &Orchestrator,
    issue_id: &str,
) -> Result<(), String> {
    let db = match cairn_core_base::issues::queries::owning_db_for_issue(&orch.db, issue_id).await {
        Ok(db) => db,
        Err(error) => {
            log::warn!("checks-settled edges for resolved issue {issue_id}: no database ({error})");
            return Err(format!("checks-settled edges: no database ({error})"));
        }
    };
    let jobs = db
        .query_all(
            "SELECT id FROM jobs WHERE issue_id = ?1",
            (issue_id.to_string(),),
            |row| {
                use cairn_core_base::storage::RowExt;
                row.text(0)
            },
        )
        .await;
    let jobs = match jobs {
        Ok(jobs) => jobs,
        Err(error) => {
            log::warn!("checks-settled edges for resolved issue {issue_id}: jobs unread ({error})");
            return Err(format!("checks-settled edges: jobs unread ({error})"));
        }
    };
    let mut failed = Vec::new();
    for job_id in jobs {
        if orch.turn_end_checks_in_flight(&job_id) {
            continue;
        }
        if let Err(error) = route_checks_settled_edge(orch, &job_id).await {
            failed.push(error);
        }
    }
    if failed.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "checks-settled edges not routed: {}",
            failed.join("; ")
        ))
    }
}

/// The fact kind a handed-off head's settled wave reaches its reviewers under.
/// It is `review` because the verdict is part of the review the artifact asked
/// for: whoever watches the issue's reviews (its coordinator through the derived
/// parent edge, or an explicit `review` subscriber) is whoever gates its merge.
const FACT_KIND_REVIEW: &str = "review";

/// The handed-off head whose review wave a reviewer is told about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HandoffWave {
    /// The child issue the artifact awaits review on (`cairn://p/KEY/N`).
    pub(crate) issue_uri: String,
    /// The producing node's `/checks`.
    pub(crate) checks_uri: String,
    /// The commit the wave checked.
    pub(crate) head: String,
    /// Each base carry that advanced the branch while the wave ran and kept its
    /// patch, as the carry describes itself. The verdicts remain about `head`:
    /// lane keys include the base, so they do not answer the carried head.
    pub(crate) kept_across: Vec<String>,
    /// The live base, as `branch@commit`, the wave declined to carry `head`
    /// onto because its own patch replays onto it unchanged: `head` is behind
    /// its base, and the merge carries it.
    pub(crate) declined_onto: Option<String>,
    /// The base conflict the wave met instead of checking `head`, which is then
    /// the branch head that could not take its base. No lane ran.
    pub(crate) conflict: Option<crate::execution::checks_turn_end::WaveConflict>,
}

/// Whether a settlement reading is one a reviewer is owed: settled, with lanes
/// on record, on a node still live. A head replaced before its wave settled
/// never reads this way, because the replacing wave is armed before the reading
/// is taken and holds it moving; and a retired node's last word is its
/// resolution, which reaches the reviewer on its own.
pub(crate) fn handoff_wave_due(snapshot: &ChecksSnapshot) -> bool {
    snapshot.settlement.is_settled() && snapshot.retired.is_none() && !snapshot.statuses.is_empty()
}

/// The reviewer's message: the issue, the node, the head, the verdict and
/// tally, then every lane with its verdict, so a merge gate is answered
/// without reading the checks page it links.
pub(crate) fn format_handoff_checks_message(
    wave: &HandoffWave,
    snapshot: &ChecksSnapshot,
) -> String {
    let issue = wave
        .issue_uri
        .strip_prefix("cairn://p/")
        .unwrap_or(&wave.issue_uri);
    let node = wave
        .checks_uri
        .strip_suffix("/checks")
        .unwrap_or(&wave.checks_uri);
    let head = &wave.head[..wave.head.len().min(12)];
    let mut out = match &wave.conflict {
        Some(conflict) => format!(
            "[Handoff checks did not run] `{issue}` ({node}) at head `{head}` cannot take its \
             base `{}@{}` cleanly, so no lane ran and there is no verdict ({}). Read {} for the \
             lanes.",
            conflict.base_branch,
            &conflict.base[..conflict.base.len().min(12)],
            snapshot.tally(),
            wave.checks_uri
        ),
        None => format!(
            "[Handoff checks settled] `{issue}` ({node}) at head `{head}` \u{2014} {} ({}). Read \
             {} for the lanes' own output.",
            snapshot.verdict(),
            snapshot.tally(),
            wave.checks_uri
        ),
    };
    push_settlement_body(&mut out, snapshot);
    if !wave.kept_across.is_empty() {
        out.push_str(&format!(
            "\n\nThe branch was carried onto a new base while this wave ran, and the carry kept \
             its patch ({}). These verdicts are for the head above; lanes key on the base, so \
             the carried head is judged by its own.",
            wave.kept_across.join("; ")
        ));
    }
    if let Some(onto) = &wave.declined_onto {
        out.push_str(&format!(
            "\n\nThis head is behind its base `{onto}`. Its own patch replays onto that base \
             unchanged, so the wave judged the head as handed off rather than carrying it; a \
             commit, a check request or the merge carries it."
        ));
    }
    out
}

/// The receipt key of one handed-off head's settlement: once per recipient for
/// each head, and again only for a new verdict on it. A conflict is keyed by
/// what it is (head, base and paths), not by its wording, so the same conflict
/// met by another wave is not told again while a new base is.
pub(crate) fn handoff_checks_fact_key(wave: &HandoffWave, snapshot: &ChecksSnapshot) -> String {
    if let Some(conflict) = &wave.conflict {
        return format!(
            "handoff-checks:{}@{}:conflict:{}:{}",
            wave.checks_uri,
            wave.head,
            conflict.base,
            conflict.paths.join(",")
        );
    }
    // Behind-base is keyed by head, never by the base it is behind: the first
    // declined carry tells a reviewer that the merge will carry this head, and
    // later advances of the base tell nothing new.
    let behind = if wave.declined_onto.is_some() {
        ":behind-base"
    } else {
        ""
    };
    format!(
        "handoff-checks:{}@{}:{}{behind}",
        wave.checks_uri,
        wave.head,
        snapshot.settlement_identity()
    )
}

/// Tell the reviewers of a handed-off node what the review wave on its head
/// settled to, green or red.
///
/// Issue-sourced, so the resolver finds the issue's coordinator through the
/// derived parent edge without anyone subscribing, and an explicit row on the
/// issue governs it as it governs the artifact's own review wake: a reviewer
/// who muted the issue has it ride along with their next run rather than waking
/// them (CAIRN-1900). Keyed by head and settlement, so the wave's release and a
/// later review edge routing the same reading deliver it once.
pub(crate) async fn route_handoff_checks(
    orch: &Orchestrator,
    wave: &HandoffWave,
    snapshot: &ChecksSnapshot,
) -> Result<WakeRouteAction, String> {
    route_wake(
        orch,
        WakeEvent {
            source: WakeSource::Issue {
                reference: wave.issue_uri.clone(),
            },
            fact_kind: FACT_KIND_REVIEW.to_string(),
            detail_uri: Some(wave.checks_uri.clone()),
            delivery: WakeDelivery::Broadcast {
                message: format_handoff_checks_message(wave, snapshot),
            },
            urgency: DeliveryUrgency::Queue,
            muted: MutedDelivery::RideAlong,
            fact_key: Some(handoff_checks_fact_key(wave, snapshot)),
        },
    )
    .await
}

/// The handed-off half of a review evaluation: once `job_id` owns its issue's
/// reviewable output and the issue is quiescent (the caller's gate), tell the
/// reviewers what the review wave on its head settled to, or that it could not
/// run because the branch conflicts with its base.
///
/// The review evaluation runs both when a wave releases its slot and when a
/// handoff is made, so this answers both orders: the wave settling after the
/// artifact wake, and a head whose wave settled before the handoff named it.
/// A wave released by a newer head arms that head's wave first, so the reading
/// here is moving and nothing is sent for the replaced head.
///
/// A conflict also wakes the node itself through the branch's conflict
/// episode. A node that takes that turn is not quiescent, so its reviewers hear
/// nothing until it ends: with a resolved head (whose own wave they hear), or
/// with the same conflict still standing, which a later evaluation tells them.
pub(crate) async fn route_handoff_checks_edge(
    orch: &Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
    issue_uri: &str,
) {
    // The attempt row first: it is one indexed read, and a node that never ran
    // a review wave (a plan, a report) has nothing to tell.
    let (head, kept_across, declined_onto, conflict) =
        match crate::execution::checks_turn_end::settled_wave_head(db, job_id).await {
            Ok(Some(settled)) => (
                settled.head,
                settled.kept_across,
                settled.declined_onto,
                None,
            ),
            Ok(None) => {
                match crate::execution::checks_turn_end::conflicted_wave(db, job_id).await {
                    Ok(Some(conflict)) => (conflict.head.clone(), Vec::new(), None, Some(conflict)),
                    Ok(None) => return,
                    Err(error) => {
                        log::warn!(
                            "handoff checks for job {job_id}: wave conflict unread ({error})"
                        );
                        return;
                    }
                }
            }
            Err(error) => {
                log::warn!("handoff checks for job {job_id}: wave head unread ({error})");
                return;
            }
        };
    let Ok(Some(coords)) = crate::execution::checks_turn_end::resolve_job_coords(db, job_id).await
    else {
        return;
    };
    let checks_uri = crate::execution::checks_turn_end::checks_uri_for_job(&coords);
    let snapshot = match node_checks_settlement(orch, job_id, None).await {
        Ok(snapshot) => snapshot,
        Err(error) => {
            log::debug!("handoff checks for {checks_uri}: no settlement snapshot ({error})");
            return;
        }
    };
    if !handoff_wave_due(&snapshot) {
        return;
    }
    let wave = HandoffWave {
        issue_uri: issue_uri.to_string(),
        checks_uri,
        head,
        kept_across,
        declined_onto,
        conflict,
    };
    if let Err(error) = route_handoff_checks(orch, &wave, &snapshot).await {
        log::warn!(
            "handoff checks for {}: routing failed ({error})",
            wave.checks_uri
        );
    }
}

/// Who a settle wake Cairn armed on its own was created by: the one a checks
/// wait that resolved `not_placed` leaves its waiter, and the one filing a
/// check request leaves its requester. Taking one back takes back only these.
/// `wake_subscriptions.created_by` admits only `agent`, `user` and `system`;
/// subscriptions an agent or the operator files are `agent` or `user`, so a
/// one-shot `system` subscription on a condition source is only ever this one.
pub(crate) const NOT_PLACED_SETTLE_WAKE_BY: &str = "system";

/// Subscribe `job_id`, once, to the checks at `uri` settling: a node's
/// `/checks`, or one check request reaching a terminal state.
pub(crate) async fn subscribe_settle_wake(
    orch: &Orchestrator,
    job_id: &str,
    uri: &str,
    created_by: &str,
) -> Result<(), String> {
    super::store::subscribe_one_shot(
        &orch.db.local,
        job_id,
        SOURCE_KIND_CONDITION,
        Some(uri),
        Some(&[FACT_KIND_CHECKS_SETTLED.to_string()]),
        created_by,
    )
    .await
    .map(|_| ())
}

/// Leave `job_id` a one-shot wake for the moment the checks at `uri` (a node's
/// `/checks`, or one check request) settle. A checks wait that resolves
/// `not_placed` hands its delivery over to this, so the verdict that wait
/// stopped waiting for still reaches the agent, and filing a check request
/// arms it for the requester.
pub(crate) async fn hand_settle_wake_to(
    orch: &Orchestrator,
    job_id: &str,
    uri: &str,
) -> Result<(), String> {
    subscribe_settle_wake(orch, job_id, uri, NOT_PLACED_SETTLE_WAKE_BY).await
}

/// Take back a settle wake [`hand_settle_wake_to`] left `job_id` on `uri`: a
/// checks wait on the same target delivers that settlement itself, and the
/// agent is told it once. A subscription the agent made itself stays.
pub(crate) async fn take_settle_wake_back(orch: &Orchestrator, job_id: &str, uri: &str) {
    if let Err(error) = super::store::release_one_shot_created_by(
        &orch.db.local,
        job_id,
        SOURCE_KIND_CONDITION,
        uri,
        NOT_PLACED_SETTLE_WAKE_BY,
    )
    .await
    {
        log::warn!("checks wait on {uri}: settle wake not taken back ({error})");
    }
}

/// Whether any job is subscribed to the settlement of the check request at
/// `uri`. Asked before a notice is composed: the gate is one indexed read,
/// and a notice reads the request's recorded observation.
pub(crate) async fn check_request_watched(orch: &Orchestrator, uri: &str) -> bool {
    match super::store::any_active_subscriber(&orch.db.local, SOURCE_KIND_CONDITION, uri).await {
        Ok(watched) => watched,
        Err(error) => {
            log::warn!("check request {uri} settled: subscriber gate failed ({error})");
            false
        }
    }
}

/// Route a check request's settlement notice to every job watching its URI:
/// its requester (unless a wait it is parked in answers it), and anyone who
/// subscribed. Keyed by the request, so each recipient is told once however
/// many times the settlement is routed.
pub(crate) async fn route_check_request_settled(orch: &Orchestrator, uri: &str, notice: String) {
    let routed = route_wake(
        orch,
        WakeEvent {
            source: WakeSource::Condition {
                reference: uri.to_string(),
            },
            fact_kind: FACT_KIND_CHECKS_SETTLED.to_string(),
            detail_uri: Some(uri.to_string()),
            delivery: WakeDelivery::Broadcast { message: notice },
            urgency: DeliveryUrgency::Queue,
            muted: MutedDelivery::Drop,
            fact_key: Some(format!("condition:{uri}:settled")),
        },
    )
    .await;
    if let Err(error) = routed {
        log::warn!("check request {uri} settled: routing failed ({error})");
    }
}

/// The fact kind of a notice about a check request that is still open: a
/// verdict recorded elsewhere, or no machine taking it. Kept apart from
/// [`FACT_KIND_CHECKS_SETTLED`] so routing one never spends the requester's
/// one-shot settle wake, which the settlement still owes it.
pub(crate) const FACT_KIND_CHECK_REQUEST_NOTICE: &str = "check_request_notice";

/// Tell `job_id` something about its open check request at `uri`, once per
/// `fact` (`condition:<uri>:<fact>`), waking it if idle. The standing row it
/// routes through is retired with the request's settlement
/// ([`retire_check_request_notices`]).
pub(crate) async fn route_check_request_notice(
    orch: &Orchestrator,
    job_id: &str,
    uri: &str,
    fact: &str,
    notice: String,
) {
    let kinds = [FACT_KIND_CHECK_REQUEST_NOTICE.to_string()];
    if let Err(error) = super::store::subscribe(
        &orch.db.local,
        job_id,
        SOURCE_KIND_CONDITION,
        Some(uri),
        Some(&kinds),
        NOT_PLACED_SETTLE_WAKE_BY,
    )
    .await
    {
        log::warn!(
            "check request {uri}: {fact} notice not routed, no row to route it by ({error})"
        );
        return;
    }
    let routed = route_wake(
        orch,
        WakeEvent {
            source: WakeSource::Condition {
                reference: uri.to_string(),
            },
            fact_kind: FACT_KIND_CHECK_REQUEST_NOTICE.to_string(),
            detail_uri: Some(uri.to_string()),
            delivery: WakeDelivery::Broadcast { message: notice },
            urgency: DeliveryUrgency::Queue,
            muted: MutedDelivery::Drop,
            fact_key: Some(format!("condition:{uri}:{fact}")),
        },
    )
    .await;
    if let Err(error) = routed {
        log::warn!("check request {uri}: {fact} notice routing failed ({error})");
    }
}

/// Drop the rows [`route_check_request_notice`] routes through for `uri`:
/// a settled request, or one whose requester ended, has no more to say.
pub(crate) async fn retire_check_request_notices(orch: &Orchestrator, uri: &str) {
    let kinds = fact_kinds_json(Some(&[FACT_KIND_CHECK_REQUEST_NOTICE.to_string()]));
    if let Err(error) = orch
        .db
        .local
        .execute(
            "DELETE FROM wake_subscriptions
              WHERE source_kind=?1 AND source_ref=?2 AND fact_kinds_json=?3 AND one_shot=0",
            cairn_db::turso::params![
                SOURCE_KIND_CONDITION,
                cairn_uri::canonicalize_uri_identity(uri),
                kinds
            ],
        )
        .await
    {
        log::warn!("check request {uri}: notice rows not retired ({error})");
    }
}

/// What subscribing did, so the caller can say it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChecksSubscribeOutcome {
    /// The lanes already held real verdicts; the resume is queued for turn end.
    AlreadySettled,
    /// The lanes read as settled but produced no verdicts, which is also what
    /// the instant before a wave arms looks like. Confirming before waking.
    ConfirmingVerdictless,
    /// Armed; a routing edge will fire it.
    Subscribed,
}

/// Whether an immediate post-subscribe snapshot may be acted on at once.
///
/// The subscribe-time read is the one settlement question asked with NEITHER of
/// this design's two protections: it is not ordered after `spawn_turn_end_checks`
/// the way the routing edges are, and it has no dwell the way the polling wait
/// does. So it is the one place the completion-to-arming window can be observed
/// raw. A subscription landing inside another node's window would read every
/// lane about to run as verdictless, consume its own one-shot row waking the
/// orchestrator, and leave the correctly-ordered edge with nothing to repair.
///
/// A snapshot carrying real verdicts is not ambiguous and fires at once. A
/// verdictless one is deferred to a confirming re-read rather than refused,
/// because a genuinely dead wave produces that reading forever and refusing it
/// would strand the subscriber — which is what the immediate fire exists to
/// prevent.
pub(super) fn immediate_fire(settlement: &crate::execution::checks_settlement::Settlement) -> bool {
    matches!(
        settlement,
        crate::execution::checks_settlement::Settlement::Settled { verdictless }
            if verdictless.is_empty()
    )
}

/// Subscribe a job to another node's checks settling, firing at once when they
/// already have.
///
/// One-shot, like the terminal subscriptions: settlement is a moment, and a
/// subscriber woken twice for it would have to work out which one it was.
pub async fn subscribe_checks_settled_once(
    orch: &Orchestrator,
    subscriber_job_id: &str,
    target_job_id: &str,
    label: &str,
    uri: &str,
    created_by: &str,
) -> Result<ChecksSubscribeOutcome, String> {
    let fact_kinds = vec![FACT_KIND_CHECKS_SETTLED.to_string()];
    super::store::subscribe_one_shot(
        &orch.db.local,
        subscriber_job_id,
        SOURCE_KIND_CONDITION,
        Some(uri),
        Some(&fact_kinds),
        created_by,
    )
    .await?;
    // Asked AFTER the row lands, so a node that settles between the caller's
    // decision to subscribe and this persist is still caught: the wave-side edge
    // would have found no subscriber, and this read is the recovery. A read that
    // fails refuses the subscription, so the row it would have left armed goes
    // with it: the caller is told nothing was subscribed.
    let snapshot = async {
        let snapshot = node_checks_settlement(orch, target_job_id, None).await?;
        // Subscribing is the moment a dormant node's verdict starts to matter;
        // see `arm_wave_for_waiter`. Re-read after arming so the decision below
        // sees the wave rather than the verdictless reading that prompted it.
        if crate::execution::checks_settlement::arm_wave_for_waiter(orch, target_job_id, &snapshot)
        {
            return node_checks_settlement(orch, target_job_id, None).await;
        }
        Ok(snapshot)
    }
    .await;
    let snapshot = match snapshot {
        Ok(snapshot) => snapshot,
        Err(error) => {
            if let Err(release) = super::store::release_one_shot_created_by(
                &orch.db.local,
                subscriber_job_id,
                SOURCE_KIND_CONDITION,
                uri,
                created_by,
            )
            .await
            {
                log::warn!("checks wake on {uri}: refused row not released ({release})");
            }
            return Err(error);
        }
    };
    match fire_on_reading(orch, target_job_id, label, uri, &snapshot).await? {
        Reading::Fired => Ok(ChecksSubscribeOutcome::AlreadySettled),
        Reading::Confirming => Ok(ChecksSubscribeOutcome::ConfirmingVerdictless),
        Reading::Moving => Ok(ChecksSubscribeOutcome::Subscribed),
    }
}

/// What one out-of-edge settlement reading did with the watchers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reading {
    /// Real verdicts, or a retired node: routed now.
    Fired,
    /// Verdictless on a live node: handed to the confirming re-read.
    Confirming,
    /// Still moving: the routing edges will fire it.
    Moving,
}

/// Act on a settlement reading taken outside the ordered routing edges (at
/// subscribe time, or by the startup sweep), with the protections that
/// reading lacks.
///
/// A retired node's settled reading is final, verdictless or not: no wave can
/// arm on a branch that is gone, so there is no window to confirm past.
async fn fire_on_reading(
    orch: &Orchestrator,
    target_job_id: &str,
    label: &str,
    uri: &str,
    snapshot: &ChecksSnapshot,
) -> Result<Reading, String> {
    let retired_and_settled = snapshot.retired.is_some() && snapshot.settlement.is_settled();
    if immediate_fire(&snapshot.settlement) || retired_and_settled {
        route_checks_settled(orch, label, uri, snapshot).await?;
        return Ok(Reading::Fired);
    }
    if snapshot.settlement.is_settled() {
        spawn_verdictless_confirm(orch, target_job_id, label, uri);
        return Ok(Reading::Confirming);
    }
    Ok(Reading::Moving)
}

/// What [`sweep_checks_settled_subscriptions`] found across the watched nodes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ChecksWakeSweep {
    /// Distinct node `/checks` URIs with an active watcher.
    pub targets: usize,
    /// Settled with real verdicts or retired: routed.
    pub fired: usize,
    /// Verdictless on a live node: handed to the confirming re-read.
    pub confirming: usize,
    /// A review wave was owed and has been armed; its release fires them.
    pub armed: usize,
    /// Genuinely in flight: left to the routing edges.
    pub moving: usize,
    /// The target or its settlement did not resolve; left armed.
    pub unresolved: usize,
}

/// Re-ask every watched node's settlement once, at startup.
///
/// The routing edges are in-memory moments, and a restart loses the ones that
/// would have fired: a wave the reconciliation failed for its dead process
/// routes nothing, and the verdictless confirm is a timer. Each watched target
/// is read again here, after the startup re-arm has put back every wave a
/// restart owes, and either left to a wave genuinely in flight, given the wave
/// it is owed, or fired once with what its lanes now say. Running it twice
/// fires nothing twice: a routed one-shot is consumed, and the broadcast is
/// keyed by the settlement's identity.
pub async fn sweep_checks_settled_subscriptions(orch: &Orchestrator) -> ChecksWakeSweep {
    let mut sweep = ChecksWakeSweep::default();
    let refs = orch
        .db
        .local
        .query_all(
            "SELECT DISTINCT source_ref FROM wake_subscriptions
              WHERE source_kind = ?1 AND state = 'active' AND source_ref LIKE '%/checks'
                AND fact_kinds_json LIKE ?2
              ORDER BY source_ref",
            (
                SOURCE_KIND_CONDITION.to_string(),
                format!("%\"{FACT_KIND_CHECKS_SETTLED}\"%"),
            ),
            |row| {
                use cairn_core_base::storage::RowExt;
                row.text(0)
            },
        )
        .await;
    let refs = match refs {
        Ok(refs) => refs,
        Err(error) => {
            log::warn!("checks-settled startup sweep: watched targets unread ({error})");
            return sweep;
        }
    };
    sweep.targets = refs.len();
    for reference in refs {
        let target = match crate::execution::checks_settlement::resolve_checks_target(
            orch, &reference, None,
        )
        .await
        {
            Ok(target) => target,
            Err(error) => {
                log::info!("checks-settled startup sweep: {reference} unresolved ({error})");
                sweep.unresolved += 1;
                continue;
            }
        };
        let snapshot = match node_checks_settlement(orch, &target.job_id, None).await {
            Ok(snapshot) => snapshot,
            Err(error) => {
                log::info!("checks-settled startup sweep: {reference} has no settlement ({error})");
                sweep.unresolved += 1;
                continue;
            }
        };
        if crate::execution::checks_settlement::arm_wave_for_waiter(orch, &target.job_id, &snapshot)
        {
            sweep.armed += 1;
            continue;
        }
        match fire_on_reading(orch, &target.job_id, &target.label, &target.uri, &snapshot).await {
            Ok(Reading::Fired) => sweep.fired += 1,
            Ok(Reading::Confirming) => sweep.confirming += 1,
            Ok(Reading::Moving) => sweep.moving += 1,
            Err(error) => {
                log::warn!("checks-settled startup sweep: {reference} not routed ({error})");
                sweep.unresolved += 1;
            }
        }
    }
    sweep
}

/// Re-ask a verdictless subscribe-time reading once the window it could have
/// been has passed, and wake only if it still holds.
///
/// The dwell is the same one the polling wait pays, for the same reason and out
/// of the same constant. If a wave armed in the meantime, this returns and hands
/// the subscription to the routing edges, which are ordered correctly and will
/// fire it when the wave completes. If nothing armed, the reading was true: the
/// lanes really are never going to run, and the subscriber is woken rather than
/// left asleep on them.
///
/// Routing to an already-consumed one-shot row is a no-op, so a subscription
/// that fired some other way in the meantime is not disturbed.
fn spawn_verdictless_confirm(orch: &Orchestrator, target_job_id: &str, label: &str, uri: &str) {
    let (confirming, target_job_id, label, uri) = (
        orch.clone(),
        target_job_id.to_string(),
        label.to_string(),
        uri.to_string(),
    );
    orch.spawn_detached({
        let orch = confirming;
        async move {
            tokio::time::sleep(std::time::Duration::from_millis(
                crate::execution::checks_settlement::VERDICTLESS_DWELL_MS as u64,
            ))
            .await;
            let snapshot = match node_checks_settlement(&orch, &target_job_id, None).await {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    log::debug!("checks-settled confirm for {uri}: no snapshot ({error})");
                    return;
                }
            };
            if !snapshot.settlement.is_settled() {
                log::debug!(
                    "checks-settled confirm for {uri}: a wave armed after all; leaving it to the routing edges"
                );
                return;
            }
            if let Err(error) = route_checks_settled(&orch, &label, &uri, &snapshot).await {
                log::warn!("checks-settled confirm for {uri}: routing failed ({error})");
            }
        }
    });
}
