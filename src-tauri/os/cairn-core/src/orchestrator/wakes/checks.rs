use crate::execution::checks_settlement::{node_checks_settlement, node_checks_settlement_at_head};
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use cairn_checks::status::settlement::ChecksSnapshot;
use cairn_db::storage::RowExt;

use super::routing::route_wake;
use super::types::*;

#[doc(hidden)]
pub fn format_checks_settled_message(label: &str, uri: &str, snapshot: &ChecksSnapshot) -> String {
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

fn push_settlement_body(out: &mut String, snapshot: &ChecksSnapshot) {
    let verdictless = match &snapshot.settlement {
        cairn_checks::status::settlement::Settlement::Settled { verdictless }
            if !verdictless.is_empty() =>
        {
            Some(verdictless)
        }
        _ => None,
    };
    let wave = snapshot.wave_ending();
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

pub(crate) fn checks_settled_fact_key(uri: &str, snapshot: &ChecksSnapshot) -> String {
    format!("condition:{uri}:{}", snapshot.settlement_identity())
}

#[doc(hidden)]
pub async fn route_checks_settled(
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

#[doc(hidden)]
pub async fn route_checks_settled_edges_for_issue(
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

const FACT_KIND_REVIEW: &str = "review";

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct HandoffWave {
    #[doc(hidden)]
    pub issue_uri: String,
    #[doc(hidden)]
    pub checks_uri: String,
    #[doc(hidden)]
    pub head: String,
    #[doc(hidden)]
    pub kept_across: Vec<String>,
    #[doc(hidden)]
    pub declined_onto: Option<String>,
    #[doc(hidden)]
    pub conflict: Option<crate::execution::checks_turn_end::WaveConflict>,
}

#[doc(hidden)]
pub fn handoff_wave_due(snapshot: &ChecksSnapshot) -> bool {
    snapshot.settlement.is_settled() && snapshot.retired.is_none() && !snapshot.statuses.is_empty()
}

// WHY: kept on the attempt at first routing because the live lanes change under a rebuild
// (build-scoped reuse) and a carried head; re-read, they would re-word and re-key a told notice.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[doc(hidden)]
pub struct HandoffSettlement {
    #[doc(hidden)]
    pub identity: String,
    pub(crate) verdict: String,
    pub(crate) tally: String,
    #[doc(hidden)]
    pub body: String,
}

impl HandoffSettlement {
    #[doc(hidden)]
    pub fn of(snapshot: &ChecksSnapshot) -> Self {
        let mut lanes = snapshot.clone();
        for status in &mut lanes.statuses {
            status.notice = status
                .notice
                .take()
                .and_then(|notice| cairn_checks::status::lane::without_earlier_build_note(&notice));
        }
        let mut body = String::new();
        push_settlement_body(&mut body, &lanes);
        Self {
            identity: snapshot.settlement_identity(),
            verdict: snapshot.verdict().to_string(),
            tally: snapshot.tally(),
            body,
        }
    }
}

#[doc(hidden)]
pub fn format_handoff_checks_message(wave: &HandoffWave, settlement: &HandoffSettlement) -> String {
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
            settlement.tally,
            wave.checks_uri
        ),
        None => format!(
            "[Handoff checks settled] `{issue}` ({node}) at head `{head}` \u{2014} {} ({}). Read \
             {} for the lanes' own output.",
            settlement.verdict, settlement.tally, wave.checks_uri
        ),
    };
    out.push_str(&settlement.body);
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
            "\n\nThe wave found this head behind its base `{onto}`. Its own patch replayed onto \
             that base unchanged, so the wave judged the head as handed off rather than \
             carrying it; a commit, a check request or the merge carries it."
        ));
    }
    out
}

const BEHIND_BASE_MARK: &str = ":behind-base";
const CONFLICT_MARK: &str = "conflict:";

fn handoff_checks_key_prefix(wave: &HandoffWave) -> String {
    format!("handoff-checks:{}@{}:", wave.checks_uri, wave.head)
}

pub(crate) fn handoff_checks_fact_key(
    wave: &HandoffWave,
    settlement: &HandoffSettlement,
) -> String {
    let prefix = handoff_checks_key_prefix(wave);
    if let Some(conflict) = &wave.conflict {
        return format!(
            "{prefix}{CONFLICT_MARK}{}:{}",
            conflict.base,
            conflict.paths.join(",")
        );
    }
    let behind = if wave.declined_onto.is_some() {
        BEHIND_BASE_MARK
    } else {
        ""
    };
    format!("{prefix}{}{behind}", settlement.identity)
}

// WHY: bounds rather than LIKE, so the (fact_key, recipient) unique index serves the range.
#[doc(hidden)]
pub const ANNOUNCED_HANDOFF_KEYS_SQL: &str = "SELECT fact_key FROM delivery_receipts
  WHERE fact_key >= ?1 AND fact_key < ?2 AND created_at >= ?3
  ORDER BY created_at DESC";

// WHY: a wave told before attempts kept their settlement is routed under the identity it was
// told with, so the receipt ledger suppresses reviewers who hold it and reaches any who do not.
pub(crate) async fn announced_handoff_identity(
    db: &cairn_core_base::storage::LocalDb,
    wave: &HandoffWave,
    since_ms: i64,
) -> Result<Option<String>, String> {
    let prefix = handoff_checks_key_prefix(wave);
    let keys = db
        .query_all(
            ANNOUNCED_HANDOFF_KEYS_SQL,
            (prefix.clone(), format!("{prefix}\u{10FFFF}"), since_ms),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(keys.into_iter().find_map(|key| {
        let identity = key.strip_prefix(&prefix)?;
        if identity.starts_with(CONFLICT_MARK) {
            return None;
        }
        Some(
            identity
                .strip_suffix(BEHIND_BASE_MARK)
                .unwrap_or(identity)
                .to_string(),
        )
    }))
}

#[doc(hidden)]
pub async fn handoff_settlement<F, Fut>(
    orch: &Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
    attempt_id: &str,
    wave: &HandoffWave,
    read: F,
) -> Result<Option<HandoffSettlement>, String>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Option<ChecksSnapshot>>,
{
    let parse = |json: &str| {
        serde_json::from_str::<HandoffSettlement>(json)
            .map_err(|error| format!("kept handoff settlement unreadable: {error}"))
    };
    let Some(attempt) = crate::execution::checks_turn_end::handoff_attempt(db, attempt_id).await?
    else {
        return Ok(None);
    };
    if let Some(json) = &attempt.handoff_notice_json {
        return parse(json).map(Some);
    }
    let Some(snapshot) = read().await else {
        return Ok(None);
    };
    if !handoff_wave_due(&snapshot) {
        return Ok(None);
    }
    let mut settlement = HandoffSettlement::of(&snapshot);
    if wave.conflict.is_none() {
        if let Some(identity) =
            announced_handoff_identity(&orch.db.local, wave, attempt.created_at_ms).await?
        {
            log::debug!(
                "handoff checks for {}: wave at {} was announced before its settlement was kept",
                wave.checks_uri,
                wave.head
            );
            settlement.identity = identity;
        }
    }
    let json = serde_json::to_string(&settlement).map_err(|error| error.to_string())?;
    match crate::execution::checks_turn_end::record_handoff_notice(db, attempt_id, &json).await? {
        Some(kept) => parse(&kept).map(Some),
        None => Err(format!(
            "attempt {attempt_id} vanished before its settlement was kept"
        )),
    }
}

#[doc(hidden)]
pub async fn route_handoff_checks(
    orch: &Orchestrator,
    wave: &HandoffWave,
    settlement: &HandoffSettlement,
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
                message: format_handoff_checks_message(wave, settlement),
            },
            urgency: DeliveryUrgency::Queue,
            muted: MutedDelivery::RideAlong,
            fact_key: Some(handoff_checks_fact_key(wave, settlement)),
        },
    )
    .await
}

pub(crate) async fn route_handoff_checks_edge(
    orch: &Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
    issue_uri: &str,
) {
    let (attempt_id, head, kept_across, declined_onto, conflict) =
        match crate::execution::checks_turn_end::settled_wave_head(db, job_id).await {
            Ok(Some(settled)) => (
                settled.attempt_id,
                settled.head,
                settled.kept_across,
                settled.declined_onto,
                None,
            ),
            Ok(None) => {
                match crate::execution::checks_turn_end::conflicted_wave(db, job_id).await {
                    Ok(Some((attempt_id, conflict))) => (
                        attempt_id,
                        conflict.head.clone(),
                        Vec::new(),
                        None,
                        Some(conflict),
                    ),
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
    let wave = HandoffWave {
        issue_uri: issue_uri.to_string(),
        checks_uri,
        head,
        kept_across,
        declined_onto,
        conflict,
    };
    let at = &wave;
    let read = move || async move {
        let snapshot = if at.conflict.is_some() {
            node_checks_settlement(orch, job_id, None).await
        } else {
            node_checks_settlement_at_head(orch, job_id, &at.head).await
        };
        snapshot
            .map_err(|error| {
                log::debug!(
                    "handoff checks for {}: no settlement snapshot ({error})",
                    at.checks_uri
                );
            })
            .ok()
    };
    let settlement = match handoff_settlement(orch, db, &attempt_id, &wave, read).await {
        Ok(Some(settlement)) => settlement,
        Ok(None) => return,
        Err(error) => {
            log::warn!(
                "handoff checks for {} at {}: settlement not kept ({error})",
                wave.checks_uri,
                wave.head
            );
            return;
        }
    };
    if let Err(error) = route_handoff_checks(orch, &wave, &settlement).await {
        log::warn!(
            "handoff checks for {}: routing failed ({error})",
            wave.checks_uri
        );
    }
}

#[doc(hidden)]
pub const NOT_PLACED_SETTLE_WAKE_BY: &str = "system";

#[doc(hidden)]
pub async fn subscribe_settle_wake(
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

#[doc(hidden)]
pub async fn hand_settle_wake_to(
    orch: &Orchestrator,
    job_id: &str,
    uri: &str,
) -> Result<(), String> {
    subscribe_settle_wake(orch, job_id, uri, NOT_PLACED_SETTLE_WAKE_BY).await
}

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

pub(crate) async fn check_request_watched(orch: &Orchestrator, uri: &str) -> bool {
    match super::store::any_active_subscriber(&orch.db.local, SOURCE_KIND_CONDITION, uri).await {
        Ok(watched) => watched,
        Err(error) => {
            log::warn!("check request {uri} settled: subscriber gate failed ({error})");
            false
        }
    }
}

#[doc(hidden)]
pub async fn route_check_request_settled(orch: &Orchestrator, uri: &str, notice: String) {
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

pub(crate) const FACT_KIND_CHECK_REQUEST_NOTICE: &str = "check_request_notice";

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChecksSubscribeOutcome {
    AlreadySettled,
    ConfirmingVerdictless,
    Subscribed,
}

#[doc(hidden)]
pub fn immediate_fire(settlement: &cairn_checks::status::settlement::Settlement) -> bool {
    matches!(
        settlement,
        cairn_checks::status::settlement::Settlement::Settled { verdictless }
            if verdictless.is_empty()
    )
}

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
    // WHY: The post-insert read catches settlement edges that saw no subscriber.
    let snapshot = async {
        let snapshot = node_checks_settlement(orch, target_job_id, None).await?;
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reading {
    Fired,
    Confirming,
    Moving,
}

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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ChecksWakeSweep {
    pub targets: usize,
    pub fired: usize,
    pub confirming: usize,
    pub armed: usize,
    pub moving: usize,
    pub unresolved: usize,
}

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
                cairn_checks::status::settlement::VERDICTLESS_DWELL_MS as u64,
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
