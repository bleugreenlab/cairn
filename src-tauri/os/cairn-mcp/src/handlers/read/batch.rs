//! Batch read assembler and the `read_batch` dispatch entry.
//!
//! The CLI resolves the `paths` array and forwards it as one `read_batch`
//! callback. Here we classify each target, run its producer to a
//! [`ReadSegment`], window/truncate each under one shared budget via the view
//! layer, append shared
//! affordances once after truncation, and return a [`ReadBatchEnvelope`].

use cairn_common::query::{encode_query_params, split_target_query, QueryParam};
use cairn_common::read::{NaturalUnit, ReadBatchEnvelope, ReadSegment, SegmentKind, SegmentMeta};
use cairn_core::internal::callback::read_policy::{
    is_cairn_resource_target, is_run_less_readable, RUN_LESS_HOST_READ_REFUSAL,
};
use cairn_uri::{parse_uri, CairnResource};
use serde::Deserialize;

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;

use super::{error_segment, view, FenceAsk, Produced};

#[derive(Debug, Deserialize)]
struct ReadBatchPayload {
    #[serde(default)]
    paths: Vec<String>,
    /// Opt in to final per-segment bodies alongside the composed batch text.
    #[serde(default)]
    include_bodies: bool,
}

/// Handle a `read_batch` callback: classify, produce, and assemble under
/// [`read_budget_for`].
pub async fn handle_read_batch(orch: &Orchestrator, request: &McpCallbackRequest) -> String {
    read_batch(orch, request, read_budget_for(orch, request)).await
}

/// The budget a `read_batch` callback composes under. The read budget is the
/// calling run's client delivery limit
/// ([`cairn_core::internal::backends::tool_result_delivery_bytes_for_run`]); [`compose_read`]
/// frames it for the reminders it claims beside the composed segments, so the
/// final text, reminders included, stays under it. Only a call a model-facing
/// edge stamped (the MCP tools, the HTTP-loop backend) reads under it. Every
/// other caller hands the body to code that parses it: the standalone `cairn`
/// CLI, an `@cairn/sdk` script or a service's `ctx.cairn`, the database
/// browser. Those read every target whole, without an implicit byte ceiling.
/// An agent that runs one of
/// them inside a `run` batch still sees only what the batch result's own output
/// cap lets through.
pub fn read_budget_for(orch: &Orchestrator, request: &McpCallbackRequest) -> view::ReadBudget {
    if request.is_model_facing() {
        view::ReadBudget::Context {
            byte_ceiling: cairn_core::internal::backends::tool_result_delivery_bytes_for_run(
                orch,
                request.run_id.as_deref(),
            ),
        }
    } else {
        view::ReadBudget::Whole
    }
}

/// A `read_batch` composed under `budget`, which the caller chooses for who the
/// read is for. It is never read from the payload: a read's audience is a fact
/// about the caller, not a request a caller may make.
pub async fn read_batch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    budget: view::ReadBudget,
) -> String {
    let payload: ReadBatchPayload = match crate::handlers::parse_payload(request) {
        Ok(payload) => payload,
        Err(error) => return error,
    };
    if payload.paths.is_empty() {
        return "read_batch requires a non-empty `paths` array.".to_string();
    }

    let options = ReadOptions {
        budget,
        include_bodies: payload.include_bodies,
        fence_ask: FenceAsk::Ask,
    };
    match compose_read(orch, request, &payload.paths, options).await {
        Composed::Envelope(envelope) => serde_json::to_string(&envelope)
            .unwrap_or_else(|error| format!("Failed to serialize read batch: {error}")),
        Composed::Suspended(message)
        | Composed::Declined {
            reason: message, ..
        } => message,
    }
}

/// How one read composition is carried out.
#[derive(Debug, Clone, Copy)]
pub struct ReadOptions {
    pub(crate) budget: view::ReadBudget,
    /// Keep each segment's final post-budget body in the envelope.
    pub(crate) include_bodies: bool,
    pub(crate) fence_ask: FenceAsk,
}

/// What a read composition produced.
#[allow(clippy::large_enum_variant)]
pub enum Composed {
    Envelope(ReadBatchEnvelope),
    /// A fence crossing suspended the read pending permission.
    Suspended(String),
    /// Under [`FenceAsk::Decline`], `target` would have needed a permission
    /// prompt. Nothing was recorded for any target.
    Declined {
        target: String,
        reason: String,
    },
}

/// Compose `paths` into one envelope: produce every segment, apply the
/// affordance collapse, promote images, and assemble under `options.budget`.
/// `read` serializes the envelope; a `run` item served as a read renders it
/// item by item, so both are the same read.
pub async fn compose_read(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    paths: &[String],
    options: ReadOptions,
) -> Composed {
    // Produce every segment first. A fence suspension aborts the whole batch
    // before affordance bookkeeping, so a permission re-dispatch still gets
    // the full reference blocks. A decline aborts it the same way.
    let mut segments: Vec<ReadSegment> = Vec::with_capacity(paths.len());
    let mut aborted: Option<Composed> = None;
    produce_targets(
        orch,
        request,
        paths,
        options.fence_ask,
        |index, produced| match produced {
            Produced::Segment(segment) => {
                segments.push(segment);
                Next::Continue
            }
            Produced::Suspended(message) => {
                aborted = Some(Composed::Suspended(message));
                Next::Stop
            }
            Produced::Declined(reason) | Produced::Effectful(reason) => {
                aborted = Some(Composed::Declined {
                    target: paths[index].clone(),
                    reason,
                });
                Next::Stop
            }
        },
    )
    .await;
    if let Some(aborted) = aborted {
        return aborted;
    }

    if let Some(run_id) = request.run_id.as_deref() {
        for segment in &segments {
            if segment.meta.kind == SegmentKind::Error {
                log::info!("read_error: run={} target={}", run_id, segment.meta.uri);
            }
        }
        cairn_core::search::opened::mark_opened_results(orch, request, run_id, &segments).await;
    }

    // Every block reads in its short form, rendered from its spec for this
    // reader, unless the reader asked for it whole.
    let caller = read_caller(orch, request, &segments).await;
    shorten_affordances(&mut segments, &caller);

    // Only model-facing reads collapse affordances. Code under the same run
    // gets its blocks without affecting the model's later read.
    let model_run = request
        .run_id
        .as_deref()
        .filter(|_| request.is_model_facing());

    // Session-scoped affordance collapse (CAIRN-2592): a block renders once
    // per run. A later read whose displayed block was already shown collapses
    // to a one-line pointer at its `full_ref`. Keyed by the displayed block's
    // hash, so schema-distinct artifact blocks, or one short form whose
    // refused actions differ, never collapse into one another. A block the
    // reader asked for whole is never collapsed.
    let mut first_shown: Vec<u64> = Vec::new();
    if let Some(run_id) = model_run {
        // Distinct affordance blocks still present. Deciding per distinct hash
        // (not per segment) keeps a kind uniformly full-or-pointer within one
        // batch, so `assemble`'s batch-local `(kind, block)` dedup never emits a
        // full block and a pointer for the same kind in the same call.
        let mut hashes: Vec<u64> = Vec::new();
        for segment in &segments {
            if let Some(affordance) = segment
                .affordance
                .as_ref()
                .filter(|affordance| !affordance.full_requested)
            {
                let hash = crate::dispatch::hash_content(&affordance.block);
                if !hashes.contains(&hash) {
                    hashes.push(hash);
                }
            }
        }
        if !hashes.is_empty() {
            let already_seen = orch.process_state.mark_affordances_seen(run_id, &hashes);
            first_shown = hashes
                .iter()
                .copied()
                .filter(|hash| !already_seen.contains(hash))
                .collect();
            for segment in &mut segments {
                if let Some(affordance) = &mut segment.affordance {
                    let hash = crate::dispatch::hash_content(&affordance.block);
                    if already_seen.contains(&hash) {
                        if let Some(pointer) =
                            cairn_core::internal::resource_support::affordance::pointer_affordance_block(
                                affordance,
                            )
                        {
                            affordance.block = pointer;
                        }
                    }
                }
            }
        }
    }

    // Promote every image a producer emitted into the owning project's content
    // store and record its durable URI on the block, so the composed text carries
    // a reference the transcript keeps and the frontend can resolve. Runs after
    // affordance collapse, which leaves every segment's body and images intact.
    cairn_core_base::durable_content::images::promote_read_images(&orch.db, request, &mut segments)
        .await;

    let meter = request
        .run_id
        .as_deref()
        .map(|run_id| cairn_core::token_meters::meter_for_process(&orch.process_state, run_id))
        .unwrap_or(&cairn_core::token_meters::CLAUDE_TOKEN_METER);
    // The final text is ordered mandatory structure, then reminders, then
    // water-filled content: with every segment produced, the call's reminders
    // are claimed beside what these segments cannot carry less than, and the
    // segments compose under what both leave.
    let context = match options.budget {
        view::ReadBudget::Context { byte_ceiling } => Some((byte_ceiling, 0)),
        view::ReadBudget::FramedContext {
            byte_ceiling,
            frame_bytes,
        } => Some((byte_ceiling, frame_bytes)),
        view::ReadBudget::Whole => None,
    };
    let budget = match context {
        None => options.budget,
        Some((byte_ceiling, frame_bytes)) => {
            let structure = view::context_structure_bytes(&segments, meter);
            let framing = cairn_core::internal::callback::reminders::claim_final_reminders(
                orch,
                structure + frame_bytes,
            )
            .await;
            view::ReadBudget::FramedContext {
                byte_ceiling,
                frame_bytes: frame_bytes + framing,
            }
        }
    };
    // Content outranks affordances: a block that went out as its pointer was
    // not shown, so it leaves the session's seen-set for a roomier read.
    let shed = shed_affordances_before_content(&mut segments, budget, meter);
    if let Some(run_id) = model_run {
        let unshown: Vec<u64> = shed
            .into_iter()
            .filter(|hash| first_shown.contains(hash))
            .collect();
        if !unshown.is_empty() {
            orch.process_state.forget_affordances_seen(run_id, &unshown);
        }
    }
    let compose = |segments: Vec<ReadSegment>| {
        if options.include_bodies {
            view::assemble_with_bodies(segments, budget, meter)
        } else {
            view::assemble(segments, budget, meter)
        }
    };
    // A page the budget cut whose records cannot be counted apart is shown
    // empty, naming the same start under a smaller `limit`. Read that smaller
    // page here instead of handing the round trip to the agent: each pass
    // strictly lowers the page's `limit`, so the loop ends on a page that
    // fits, and the bound only guards a producer that ignores `limit`.
    let mut envelope = compose(segments.clone());
    for _ in 0..UNCOUNTED_REREAD_PASSES {
        let rereads: Vec<(usize, String)> = envelope
            .segments
            .iter()
            .enumerate()
            .filter(|(_, meta)| meta.reread_smaller)
            .filter_map(|(index, meta)| Some((index, meta.continuation.clone()?)))
            .collect();
        if rereads.is_empty() {
            break;
        }
        for (index, target) in rereads {
            let Produced::Segment(mut smaller) =
                produce_segment(orch, request, &target, options.fence_ask).await
            else {
                return Composed::Envelope(envelope);
            };
            // The page's affordance was already collapsed or kept for this
            // session; the smaller page of the same resource carries the same.
            smaller.affordance = segments[index].affordance.clone();
            segments[index] = smaller;
        }
        envelope = compose(segments.clone());
    }
    Composed::Envelope(envelope)
}

/// Whether [`produce_targets`] goes on to the next target.
pub(super) enum Next {
    Continue,
    Stop,
}

/// Produce `paths` in input order, handing each target's [`Produced`] with
/// its index to `sink` as soon as it exists, so a caller can drop what it
/// will not keep before the next target is produced. When `sink` answers
/// [`Next::Stop`], no later target is produced: nothing after a pending
/// permission, or past a caller's own limit, runs. Status projections are
/// read together up front, as one store query, before any target.
pub(super) async fn produce_targets(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    paths: &[String],
    fence_ask: FenceAsk,
    mut sink: impl FnMut(usize, Produced) -> Next,
) {
    let mut projections = Vec::with_capacity(paths.len());
    for path in paths {
        let projection = cairn_common::query::status_projection(path);
        projections.push(match projection {
            Ok(Some(identity)) => {
                let routed = cairn_uri::legacy::translate(identity);
                let target = routed.as_ref().map_or(identity, |r| r.uri.as_str());
                match read_admission_refusal(orch, request, target).await {
                    Some(refusal) => Err(refusal),
                    None => Ok(Some(identity)),
                }
            }
            other => other,
        });
    }
    let identities: Vec<_> = projections
        .iter()
        .filter_map(|projection| projection.as_ref().ok().copied().flatten())
        .collect();
    const MAX_STATUS_INPUTS: usize = 128;
    let mut statuses = if identities.len() > MAX_STATUS_INPUTS {
        vec![
            Err(format!(
                "A read accepts at most {MAX_STATUS_INPUTS} status targets."
            ));
            identities.len()
        ]
    } else if identities.is_empty() {
        Vec::new()
    } else {
        let started = std::time::Instant::now();
        let statuses = orch
            .resources()
            .read_statuses(orch, request, &identities)
            .await;
        cairn_core::internal::callback::answer_timeline::record_phase(
            "status_batch",
            started.elapsed(),
        );
        statuses
    }
    .into_iter();
    for (index, (path, projection)) in paths.iter().zip(projections).enumerate() {
        // Each target's production time goes on the callback's answered log
        // line, in input order, named by family.
        let started = std::time::Instant::now();
        let produced = match projection {
            Ok(Some(_)) => Produced::Segment(status_segment(
                path,
                statuses.next().expect("one status result per status input"),
            )),
            Err(error) => Produced::Segment(error_segment(path, error)),
            Ok(None) => {
                cairn_platform::stack::off_frame(|| produce_segment(orch, request, path, fence_ask))
                    .await
            }
        };
        cairn_core::internal::callback::answer_timeline::record_phase(
            target_family(path),
            started.elapsed(),
        );
        if let Next::Stop = sink(index, produced) {
            break;
        }
    }
}

/// The most times one read re-reads an uncounted page at a smaller `limit`.
const UNCOUNTED_REREAD_PASSES: usize = 8;

/// When `segments` would not deliver every target's content whole beside their
/// affordance blocks within `budget`, put each block's one-line pointer at its
/// `full_ref` in its place, so content is cut only if the batch still does
/// not fit. The pointer reads back as the exact full block, so nothing is
/// withheld. A block the reader asked for whole, or one with no fuller form
/// (a web page's), stays. Returns the hashes of the blocks replaced.
fn shed_affordances_before_content(
    segments: &mut [ReadSegment],
    budget: view::ReadBudget,
    meter: &dyn cairn_common::token_meter::TokenMeter,
) -> Vec<u64> {
    if view::composes_whole(segments, budget, meter) {
        return Vec::new();
    }
    let mut shed = Vec::new();
    for affordance in segments
        .iter_mut()
        .filter_map(|segment| segment.affordance.as_mut())
    {
        if let Some(pointer) =
            cairn_core::internal::resource_support::affordance::pointer_affordance_block(affordance)
        {
            let hash = crate::dispatch::hash_content(&affordance.block);
            if !shed.contains(&hash) {
                shed.push(hash);
            }
            affordance.block = pointer;
        }
    }
    shed
}

/// Classify one resolved target and run its producer.
async fn produce_segment(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    target: &str,
    fence_ask: FenceAsk,
) -> Produced {
    if let Some(redirect) = cairn_uri::legacy::translate(target) {
        let mut reply = cairn_core::search::with_redirect(
            orch,
            request,
            redirect.from,
            produce_translated_segment(orch, request, &redirect.uri, fence_ask),
        )
        .await;
        if let Produced::Segment(segment) = &mut reply {
            segment
                .meta
                .adjustments
                .insert(0, redirect.from.notice().into());
        }
        return reply;
    }
    produce_translated_segment(orch, request, target, fence_ask).await
}

async fn read_admission_refusal(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    target: &str,
) -> Option<String> {
    if let Some(origin) = request.api_client() {
        if let Some(refusal) =
            cairn_core::internal::callback::api_client::read_target_refusal(request, target)
        {
            cairn_core::internal::callback::api_client::journal_refusal(
                orch,
                origin,
                &cairn_core::internal::orchestrator::served_api::clients::read_scope(),
                &format!(
                    "client {} ({}): read {}",
                    origin.label,
                    cairn_core::internal::callback::api_client::uri(origin),
                    if target.starts_with("cairn://search/web?") {
                        "cairn://search/web"
                    } else {
                        target
                    }
                ),
                false,
            )
            .await;
            return Some(refusal);
        }
    }
    if request.speaks_for_no_run() && !is_run_less_readable(target) {
        return Some(RUN_LESS_HOST_READ_REFUSAL.to_string());
    }
    None
}

async fn produce_translated_segment(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    target: &str,
    fence_ask: FenceAsk,
) -> Produced {
    if let Some(refusal) = read_admission_refusal(orch, request, target).await {
        return Produced::Segment(error_segment(target, refusal));
    }
    if is_web_target(target) {
        return Produced::Segment(produce_web_segment(orch, request, target).await);
    }
    // A read mutates nothing and shows what it returned, so a request with
    // one meaning is read in that form and the header names each change.
    let requested_target = target;
    // Modifier applicability belongs to the resolved resource's contract.
    let resolved = if cairn_core::internal::resource_support::home::is_home_relative_target(target)
    {
        match cairn_core::internal::resource_support::home::resolve_home_relative_resource_uri(
            &orch.db, request, target,
        )
        .await
        {
            Ok(resolved) => resolved,
            Err(error) => return Produced::Segment(error_segment(target, error)),
        }
    } else {
        target.to_string()
    };
    // Mapped before normalization so the file read's own aliases apply to it.
    let bare = bare_path_file_target(&resolved);
    let resolved = match &bare {
        Some((file_target, _)) => file_target.clone(),
        None => resolved,
    };
    let (normalized, mut adjustments) = match cairn_common::query::normalize_read_target(&resolved)
    {
        Ok(normalized) => normalized,
        Err(error) => return Produced::Segment(error_segment(target, error)),
    };
    if let Some((_, adjustment)) = bare {
        adjustments.insert(0, adjustment);
    }
    let target = normalized.as_str();
    if is_cairn_resource_target(target) {
        let (target, full_affordance) = match take_affordance_form(target) {
            Ok(taken) => taken,
            Err(error) => return Produced::Segment(error_segment(target, error)),
        };
        let target = target.as_str();
        if fence_ask == FenceAsk::DeclineEffects {
            if let Some(effect) = program_read_effect(target) {
                return Produced::Effectful(effect.to_string());
            }
        }
        let mut segment = produce_resource_segment(orch, request, target).await;
        if let Some(affordance) = segment.affordance.as_mut() {
            affordance.full_requested = full_affordance;
        }
        if cairn_core::internal::resource_support::home::is_home_relative_target(requested_target) {
            let identity = requested_target
                .split('?')
                .next()
                .unwrap_or(requested_target);
            segment.meta.uri = match target.split_once('?') {
                Some((_, query)) => format!("{identity}?{query}"),
                None => identity.to_string(),
            };
        }
        return with_adjustments(Produced::Segment(segment), &adjustments);
    }
    if target.starts_with("file:") {
        let (mut target, dropped) = drop_unread_file_keys(target);
        adjustments.extend(dropped);
        if adjustments
            .first()
            .is_some_and(|adjustment| adjustment.reason == BARE_PATH)
        {
            // The path is looked up with the read's revision and nothing else:
            // a projection can succeed over a path that is not there (a glob
            // under a missing directory matches nothing), and a typo must not
            // read as an empty answer.
            let lookup = branch_only(&target);
            let found = produce_file_target(orch, request, &lookup, fence_ask).await;
            let Produced::Segment(segment) = &found else {
                return found;
            };
            if is_missing_path(segment) {
                match unique_suffix_resolution(&found, &target) {
                    Some((resolved, adjustment)) => {
                        adjustments.push(adjustment);
                        target = resolved;
                    }
                    None => {
                        return Produced::Segment(error_segment(
                            requested_target,
                            missing_bare_path_refusal(requested_target, &segment.body),
                        ))
                    }
                }
            } else if lookup == target {
                return with_adjustments(found, &adjustments);
            }
        }
        let produced = produce_file_target(orch, request, &target, fence_ask).await;
        let produced = match unique_suffix_resolution(&produced, &target) {
            Some((resolved, adjustment)) => {
                adjustments.push(adjustment);
                produce_file_target(orch, request, &resolved, fence_ask).await
            }
            None => produced,
        };
        return with_adjustments(produced, &adjustments);
    }
    Produced::Segment(error_segment(
        target,
        format!("Invalid target: expected cairn://…, file:…, or an http(s) URL, got '{target}'"),
    ))
}

async fn produce_file_target(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    target: &str,
    fence_ask: FenceAsk,
) -> Produced {
    let file_payload = cairn_core::internal::callback::types::ReadFilePayload {
        path: target.to_string(),
        offset: None,
        limit: None,
        issue_history: None,
    };
    super::produce_file_segment_with(orch, request, &file_payload, fence_ask).await
}

const BARE_PATH: &str =
    "a target with no scheme that names a project path reads as that `file:` path";

/// A relative target with no scheme, as the `file:` target it can only mean,
/// and the adjustment that names the mapping. A leading `./` is dropped. An
/// absolute path is not mapped: `file:/abs` is the explicit way to the host
/// filesystem. Nor is anything with a scheme of its own.
fn bare_path_file_target(target: &str) -> Option<(String, cairn_common::adjustment::Adjustment)> {
    let (identity, query) = match target.split_once('?') {
        Some((identity, query)) => (identity, Some(query)),
        None => (target, None),
    };
    let schemed = identity.split_once(':').is_some_and(|(scheme, _)| {
        scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    });
    let path = identity.trim_start_matches("./");
    if schemed
        || path.is_empty()
        || path.starts_with(['/', '\\', '~'])
        || std::path::Path::new(path).is_absolute()
    {
        return None;
    }
    let file_identity = format!("file:{path}");
    let adjustment = cairn_common::adjustment::Adjustment::new(
        "address",
        format!("`{identity}`"),
        format!("`{file_identity}`"),
        BARE_PATH,
    );
    let file_target = match query {
        Some(query) => format!("{file_identity}?{query}"),
        None => file_identity,
    };
    Some((file_target, adjustment))
}

/// `target` with every query key but `branch` removed: the same path at the
/// same revision, read plainly.
fn branch_only(target: &str) -> String {
    let Ok(split) = split_target_query(target) else {
        return target.to_string();
    };
    let others: Vec<&str> = split
        .params
        .iter()
        .map(|param| param.key.as_str())
        .filter(|key| *key != "branch")
        .collect();
    strip_query_keys(target, &others)
}

/// Whether a `file:` read failed because its path is not in the tree it read.
fn is_missing_path(segment: &ReadSegment) -> bool {
    segment.meta.kind == SegmentKind::Error
        && segment
            .body
            .contains(cairn_core_base::git::file_targets::MISSING_PATH)
}

/// The refusal of a bare target whose path is not in the project: the path
/// it looked for, the explicit forms, and the file read's own diagnosis (with
/// its near matches).
fn missing_bare_path_refusal(requested: &str, diagnosis: &str) -> String {
    let identity = requested.split('?').next().unwrap_or(requested);
    let path = identity.trim_start_matches("./");
    format!(
        "Invalid target: '{identity}' has no scheme, and no file or directory in the project is \
         at '{path}'. Name a project path as `file:{path}`, a resource as `cairn://…`, or a web \
         page by its http(s) URL.\n{diagnosis}"
    )
}

/// The segment's adjustments, led by the read's own.
fn with_adjustments(
    produced: Produced,
    adjustments: &[cairn_common::adjustment::Adjustment],
) -> Produced {
    match produced {
        Produced::Segment(mut segment) if !adjustments.is_empty() => {
            let mut lines: Vec<String> = adjustments.iter().map(ToString::to_string).collect();
            lines.append(&mut segment.meta.adjustments);
            segment.meta.adjustments = lines;
            Produced::Segment(segment)
        }
        other => other,
    }
}

/// A `file:` target without the query keys its read does not take, each
/// named; a read changes nothing, so a key it cannot use is set aside rather
/// than refusing the read.
fn drop_unread_file_keys(target: &str) -> (String, Vec<cairn_common::adjustment::Adjustment>) {
    let Ok(split) = split_target_query(target) else {
        return (target.to_string(), Vec::new());
    };
    let accepted = super::file::file_read_accepted_keys(&split.params);
    let unread: Vec<&str> = split
        .params
        .iter()
        .map(|param| param.key.as_str())
        .filter(|key| !accepted.contains(key))
        .collect();
    if unread.is_empty() {
        return (target.to_string(), Vec::new());
    }
    let adjustments = unread
        .iter()
        .map(|key| {
            cairn_common::adjustment::Adjustment::new(
                format!("?{key}"),
                format!("`{key}`"),
                format!("ignored (this file read takes {})", accepted.join(", ")),
                "a file read does not read that key",
            )
        })
        .collect();
    (strip_query_keys(target, &unread), adjustments)
}

/// A missing `file:` path that exactly one file's path ends in: that file's
/// target, carrying the same query, and the adjustment that names it.
fn unique_suffix_resolution(
    produced: &Produced,
    target: &str,
) -> Option<(String, cairn_common::adjustment::Adjustment)> {
    let Produced::Segment(segment) = produced else {
        return None;
    };
    if segment.meta.kind != SegmentKind::Error {
        return None;
    }
    let marker = cairn_core_base::git::file_targets::UNIQUE_SUFFIX_LINE;
    let at = segment.body.find(marker)?;
    let path = segment.body[at + marker.len()..].lines().next()?.trim();
    if path.is_empty() {
        return None;
    }
    let (identity, query) = match target.split_once('?') {
        Some((identity, query)) => (identity, format!("?{query}")),
        None => (target, String::new()),
    };
    Some((
        format!("file:{path}{query}"),
        cairn_common::adjustment::Adjustment::new(
            "path",
            format!("`{identity}`"),
            format!("`file:{path}`"),
            "the path does not exist, and exactly one file's path ends in it",
        ),
    ))
}

/// The query key a resource reader refused as one it does not read, when the
/// refusal names a key the target carries.
fn refused_query_key(content: &str, target: &str) -> Option<String> {
    let first = content.trim_start().lines().next()?;
    if !first.starts_with("Unsupported query parameter") {
        return None;
    }
    let split = split_target_query(target).ok()?;
    split
        .params
        .iter()
        .map(|param| param.key.clone())
        .find(|key| {
            first.contains(&format!("'{key}'"))
                || first.contains(&format!("`{key}`"))
                || first.contains(&format!(": {key}"))
        })
}

/// An `http(s)://` URL. A local PDF is not a web target: it is a `file:` read,
/// so it meets the same protected-path, deny-read and logical-root checks as
/// every other file before its bytes are read.
fn is_web_target(target: &str) -> bool {
    target.starts_with("http://") || target.starts_with("https://")
}

/// The family one read target belongs to, as its answered log line names its
/// production time: `web`, `file`, `mcp`, `db`, `terminal`,
/// `browser`, `vcs`, `search`, any other resource as `cairn`, and anything
/// unreadable as `other`. A resource is classified by the route it parses to,
/// so a project, thread or artifact that happens to be named `search` stays
/// `cairn`.
fn target_family(target: &str) -> &'static str {
    use cairn_uri::ResourceKind as Kind;
    if is_web_target(target) {
        return "web";
    }
    if target.starts_with("file:") || bare_path_file_target(target).is_some() {
        return "file";
    }
    if !is_cairn_resource_target(target) {
        return "other";
    }
    // A home-relative target names the same route under any home, so a
    // stand-in home classifies it without the run's home lookup.
    let canonical = if cairn_core::internal::resource_support::home::is_home_relative_target(target)
    {
        cairn_core::internal::resource_support::home::resolve_home_relative_against(
            "cairn://p/family/1/1/node",
            target,
        )
    } else {
        Some(target.to_string())
    };
    let Some((resource, _)) = canonical.as_deref().and_then(classify_resource) else {
        return "cairn";
    };
    match resource.kind() {
        Kind::ProjectTerminal | Kind::NodeTerminal | Kind::TaskTerminal => "terminal",
        Kind::ProjectBrowser
        | Kind::ProjectBrowserNetworkRequest
        | Kind::NodeBrowser
        | Kind::NodeBrowserNetworkRequest
        | Kind::TaskBrowser
        | Kind::TaskBrowserNetworkRequest => "browser",
        Kind::ProjectVcsDiff
        | Kind::ProjectVcsAncestry
        | Kind::ProjectVcsLog
        | Kind::ProjectVcsBlame => "vcs",
        Kind::SearchWeb
        | Kind::ProjectSearch
        | Kind::WorkspaceSearch
        | Kind::JobSearch
        | Kind::StoredSearch
        | Kind::Searches
        | Kind::NodeSearches => "search",
        Kind::Db | Kind::DbTable | Kind::DbRow => "db",
        Kind::Mcp => "mcp",
        _ => "cairn",
    }
}

/// Why a program may not read `target` itself, when reading it would do more
/// than read: connecting to or starting an MCP server, creating or driving a
/// browser session, or advancing a terminal's shared `new` cursor. Decided
/// from the route alone, before anything is produced; the top-level `read`
/// of the same target is unchanged.
pub(super) fn program_read_effect(target: &str) -> Option<&'static str> {
    use cairn_uri::ResourceKind as Kind;
    let routed = cairn_uri::legacy::translate(target);
    let target = routed.as_ref().map_or(target, |r| r.uri.as_str());
    if !is_cairn_resource_target(target) {
        return None;
    }
    let canonical = if cairn_core::internal::resource_support::home::is_home_relative_target(target)
    {
        cairn_core::internal::resource_support::home::resolve_home_relative_against(
            "cairn://p/family/1/1/node",
            target,
        )
    } else {
        Some(target.to_string())
    };
    let (resource, params) = canonical.as_deref().and_then(classify_resource)?;
    match resource.kind() {
        Kind::Mcp => Some("reading an MCP server connects to it and may start its process"),
        Kind::ProjectBrowser
        | Kind::ProjectBrowserNetworkRequest
        | Kind::NodeBrowser
        | Kind::NodeBrowserNetworkRequest
        | Kind::TaskBrowser
        | Kind::TaskBrowserNetworkRequest => {
            Some("reading a browser opens or drives its live session")
        }
        Kind::ProjectTerminal | Kind::NodeTerminal | Kind::TaskTerminal
            if params
                .iter()
                .any(|param| param.key == "new" && param.value != "false") =>
        {
            Some("`new` advances the terminal's shared read cursor")
        }
        _ => None,
    }
}

/// The resource a canonical target names, normalized the way the dispatchers
/// normalize it, so a thread home's descendants classify as the node-family
/// resources they stand for.
fn classify_resource(target: &str) -> Option<(CairnResource, Vec<QueryParam>)> {
    let split = split_target_query(target).ok()?;
    let resource = cairn_uri::delegate_thread_descendant(parse_uri(&split.identity)?).ok()?;
    Some((resource, split.params))
}

/// Grep-family params peeled off a materialized body (web URL, terminal buffer)
/// before the body is fetched/forwarded — the grep runs client-side over the
/// rendered text. `offset`/`limit` are stripped by `split_line_scope`; the rest
/// are stripped here.
const GREP_STRIP_KEYS: &[&str] = &[
    "grep",
    "-i",
    "-n",
    "-A",
    "-B",
    "-C",
    "context",
    "head_limit",
    "head_offset",
    "multiline",
    "only_matching",
    "output_mode",
];

/// Drop `keys` from a target's query, rebuilding the URL without them. Left
/// byte-for-byte when there is nothing to strip, so plain URLs are untouched.
fn strip_query_keys(target: &str, keys: &[&str]) -> String {
    let split = match split_target_query(target) {
        Ok(split) => split,
        Err(_) => return target.to_string(),
    };
    if !split.params.iter().any(|p| keys.contains(&p.key.as_str())) {
        return target.to_string();
    }
    let remaining: Vec<QueryParam> = split
        .params
        .into_iter()
        .filter(|param| !keys.contains(&param.key.as_str()))
        .collect();
    if remaining.is_empty() {
        split.identity
    } else {
        format!("{}?{}", split.identity, encode_query_params(&remaining))
    }
}

/// A resource target's `affordance=full|short`, the reader's choice of
/// affordance form: peeled off before the resource reads it, so no producer
/// sees or refuses it.
fn take_affordance_form(target: &str) -> Result<(String, bool), String> {
    let Ok(split) = split_target_query(target) else {
        return Ok((target.to_string(), false));
    };
    let Some(param) = split.params.iter().rev().find(|p| p.key == "affordance") else {
        return Ok((target.to_string(), false));
    };
    let full = match param.value.as_str() {
        "full" => true,
        "short" => false,
        other => {
            return Err(format!(
                "`affordance` takes `full` (the whole contract: every key's meaning and an example) or `short` (the default), not `{other}`"
            ))
        }
    };
    Ok((strip_query_keys(target, &["affordance"]), full))
}

/// Who is reading, for judging which actions are theirs. Looked up only when
/// some block holds an action an agent could be refused.
async fn read_caller(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    segments: &[ReadSegment],
) -> cairn_common::read::ReadCaller {
    use cairn_common::read::ActionAuthority;
    let judged = segments
        .iter()
        .filter_map(|segment| segment.affordance.as_ref()?.spec.as_ref())
        .flat_map(|spec| &spec.actions)
        .any(|action| {
            matches!(
                action.authority,
                ActionAuthority::OperatorOnly | ActionAuthority::ProposingThread
            )
        });
    if !judged || request.run_id.is_none() {
        return Default::default();
    }
    match cairn_core_base::run_context::authenticated_agent(&orch.db, request).await {
        Ok(agent) => cairn_common::read::ReadCaller {
            is_agent: true,
            acting_thread: cairn_core_base::run_context::acting_thread_id(&orch.db, &agent).await,
        },
        Err(_) => Default::default(),
    }
}

/// Each block in the short form for `caller`, except one the reader asked
/// for whole.
fn shorten_affordances(segments: &mut [ReadSegment], caller: &cairn_common::read::ReadCaller) {
    for affordance in segments
        .iter_mut()
        .filter_map(|segment| segment.affordance.as_mut())
        .filter(|affordance| !affordance.full_requested)
    {
        if let Some(spec) = &affordance.spec {
            affordance.block =
                cairn_core::internal::resource_support::affordance::render_affordance_short(
                    spec,
                    caller,
                    &affordance.full_ref,
                );
        }
    }
}

/// A web target's bare `?full` flag: the reader's, never the site's. It is
/// peeled off the URL before the fetch, and only in its bare form, so a site's
/// own `full=...` parameter still reaches the site.
fn take_full_flag(target: &str) -> (String, bool) {
    let flagged = split_target_query(target).is_ok_and(|split| {
        split
            .params
            .iter()
            .any(|param| param.key == "full" && param.value.is_empty())
    });
    if flagged {
        (strip_query_keys(target, &["full"]), true)
    } else {
        (target.to_string(), false)
    }
}

/// The affordance a web read carries: web targets are no `cairn://` resource
/// kind, so their read flags are listed here rather than in a contract.
const WEB_AFFORDANCE: &str = "## Web page\n- `full` (no value) — the whole page; an HTML page otherwise reads as its main content (navigation, sidebars and footers dropped) under its title and URL\n";

/// A web/PDF segment: fetch markdown through the active web-fetch or PDF
/// provider, then either grep the markdown (universal grep over the
/// materialized body) or window it client-side, wrapped as a `Grep`/`Web`
/// segment. A failed fetch becomes an inline `Error` segment.
async fn produce_web_segment(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    target: &str,
) -> ReadSegment {
    // Parse grep from the raw target query (web URLs carry no `glob` pushdown).
    let grep_payload = match split_target_query(target) {
        Ok(split) => match crate::handlers::search::body_grep_payload(&split.params, false) {
            Ok(payload) => payload.map(|payload| payload.for_reader(request)),
            Err(error) => return error_segment(target, error),
        },
        Err(_) => None,
    };

    let (clean, offset, limit) = split_line_scope(target, true);
    // Peel grep-family params and read flags off the URL so they never reach
    // the provider.
    let clean = strip_query_keys(&clean, GREP_STRIP_KEYS);
    let (clean, full) = take_full_flag(&clean);
    let web_request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: request.cwd.clone(),
        run_id: request.run_id.clone(),
        tool: "read_web".to_string(),
        payload: serde_json::json!({ "target": clean, "full": full }),
        tool_use_id: request.tool_use_id.clone(),
        origin: None,
        callback_id: request.callback_id.clone(),
    };
    let affordance = cairn_common::read::Affordance::text(SegmentKind::Web, WEB_AFFORDANCE);
    match crate::handlers::web::read_web_markdown(orch, &web_request).await {
        Ok(markdown) => {
            if let Some(payload) = grep_payload {
                let window =
                    match crate::handlers::search::grep_materialized_body(&markdown, &payload) {
                        Ok(result) => result,
                        Err(error) => return error_segment(target, error),
                    };
                let meta = window.segment_meta(target, false);
                return ReadSegment {
                    affordance: Some(affordance),
                    ..ReadSegment::text(window.body, meta)
                };
            }
            let window = view::window_text_lines(&markdown, offset, limit);
            let mut meta = SegmentMeta::new(
                target,
                SegmentKind::Web,
                NaturalUnit::Line,
                cairn_common::read::BodyFormat::Markdown,
            );
            meta.total_units = Some(window.total);
            meta.shown_units = window.shown;
            meta.offset = window.offset;
            meta.limit = limit;
            ReadSegment {
                affordance: Some(affordance),
                ..ReadSegment::text(window.body, meta)
            }
        }
        Err(message) => error_segment(target, message),
    }
}

/// A cairn:// resource segment built from the structured resource producer:
/// content and affordance arrive separated, with natural-unit metadata. A
/// `Line` resource is windowed by the shared view layer (offset/limit count
/// lines); a `Record` collection (`/issues`, `/messages`) is already
/// item-windowed by the producer (SQL/cursor pushdown) and must not be
/// re-windowed by lines. Terminals keep their JSON-extraction path.
/// A resource target read at its thread's current address when it names a
/// former one (tenet 1517): the segment's header is the current address, and
/// its first line says which address was asked for.
async fn produce_resource_segment(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    target: &str,
) -> ReadSegment {
    let absolute = if cairn_core::internal::resource_support::home::is_home_relative_target(target)
    {
        match cairn_core::internal::resource_support::home::resolve_home_relative_resource_uri(
            &orch.db, request, target,
        )
        .await
        {
            Ok(resolved) => resolved,
            Err(error) => return error_segment(target, error),
        }
    } else {
        target.to_string()
    };
    let Some((canonical, adjustment)) =
        cairn_core::threads::aliases::canonical_target(&orch.db, &absolute).await
    else {
        return produce_resource_segment_at(orch, request, target).await;
    };
    let mut segment = produce_resource_segment_at(orch, request, &canonical).await;
    segment.meta.adjustments.insert(0, adjustment.to_string());
    segment
}

async fn produce_resource_segment_at(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    target: &str,
) -> ReadSegment {
    // Resolve a deictic (`cairn:~` / `cairn:@`) target before classifying it:
    // only the canonical form parses, and a terminal must be recognized here
    // because it reads through the live-buffer/cursor adapter rather than the
    // ordinary resource renderer. Segment headers keep the target as typed.
    let resolved_target =
        if cairn_core::internal::resource_support::home::is_home_relative_target(target) {
            match cairn_core::internal::resource_support::home::resolve_home_relative_resource_uri(
                &orch.db, request, target,
            )
            .await
            {
                Ok(resolved) => resolved,
                Err(error) => return error_segment(target, error),
            }
        } else {
            target.to_string()
        };
    let identity = split_target_query(&resolved_target)
        .map(|split| split.identity)
        .unwrap_or_else(|_| resolved_target.clone());
    // Classify against the NORMALIZED resource, so a thread's terminal — at
    // either the session or the task level — is recognized as a terminal by the
    // same map the dispatchers use. Matching a raw `Thread` path here meant this
    // router carried its own copy of the thread-path vocabulary, and it knew
    // only the session-level shape.
    let terminal_resource =
        cairn_core::internal::execution::terminal_refs::terminal_resource(&identity).is_some();
    // grep beside offset searched a line window wherever the body is not a
    // page of records its renderer owns; the reply names it there.
    let window_note = split_target_query(&resolved_target)
        .ok()
        .and_then(|split| cairn_common::query::windowed_grep_adjustment_for(&split.params))
        .filter(|_| {
            terminal_resource
                || classify_resource(&resolved_target).is_some_and(|(resource, _)| {
                    cairn_core::internal::resource_support::paging::grep_offset_is_line_window(
                        resource.kind(),
                    )
                })
        })
        .map(|note| note.to_string());
    if terminal_resource {
        let mut segment = produce_terminal_segment(orch, request, target, &resolved_target).await;
        segment.meta.adjustments.extend(window_note);
        return segment;
    }

    // Name a malformed task-terminal shape instead of failing with a generic
    // unknown-resource error.
    if parse_uri(&identity).is_none() {
        if let Some(hint) = crate::handlers::resources::task_terminal_hint(&identity) {
            return error_segment(target, hint);
        }
    }

    // A key the resource does not read is set aside and the read made again,
    // naming it: the reader's own refusal is what says it does not read it,
    // so no key it does read is ever dropped.
    let mut resolved_target = resolved_target;
    let mut ignored: Vec<String> = Vec::new();
    let mut rendered = loop {
        let rendered = orch
            .resources()
            .produce_resource(orch, request, &resolved_target)
            .await;
        match refused_query_key(&rendered.content, &resolved_target) {
            Some(key) if ignored.len() < 8 => {
                resolved_target = strip_query_keys(&resolved_target, &[key.as_str()]);
                ignored.push(key);
            }
            _ => break rendered,
        }
    };
    let reads = classify_resource(&resolved_target)
        .and_then(|(resource, _)| cairn_common::contract::contract_for(resource.kind()))
        .map(|contract| {
            contract
                .read_projections
                .iter()
                .map(|projection| projection.key)
                .collect::<Vec<_>>()
                .join(", ")
        })
        .filter(|keys| !keys.is_empty());
    // The producer's own adjustments first, then each key it did not read.
    let adjustment_lines: Vec<String> = std::mem::take(&mut rendered.adjustments)
        .into_iter()
        .chain(ignored.iter().map(|key| {
            cairn_common::adjustment::Adjustment::new(
                format!("?{key}"),
                format!("`{key}`"),
                match &reads {
                    Some(keys) => format!("ignored (this resource reads {keys})"),
                    None => "ignored".to_string(),
                },
                "this resource does not read that key",
            )
            .to_string()
        }))
        .collect();
    let elapsed_ms = rendered
        .elapsed
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX));
    let notes = std::mem::take(&mut rendered.notes);
    if rendered.failed {
        let mut segment = error_segment(target, rendered.content);
        segment.meta.adjustments = adjustment_lines;
        segment.affordance = rendered.affordance;
        return segment;
    }
    let affordance = rendered.affordance;
    // Image blocks (e.g. a browser screenshot) ride alongside the text body into
    // the segment; `assemble` lifts them into the envelope and cairn-cmd emits
    // each as an MCP image content block.
    let images = rendered.images;

    let format = rendered.body_format;
    let mut segment = match rendered.natural_unit {
        NaturalUnit::Match => {
            // Universal grep already paginated the body by head_limit, so the
            // view must not re-window it. Emit a Grep segment; the view renders
            // the `[N matches]` header and the grep continue footer. A single
            // rendered body has no file dimension, so file_count stays None.
            let mut meta = SegmentMeta::new(target, SegmentKind::Grep, NaturalUnit::Match, format);
            meta.match_count = rendered.match_count;
            meta.file_count = None;
            // What the window elided, so a capped grep over a resource body is
            // as self-evidently partial as one over a file.
            meta.total_units = rendered.total_units;
            meta.unit_noun = rendered.unit_noun.map(str::to_string);
            meta.grep_shown = rendered.grep_shown;
            meta.unit_ends = rendered.unit_ends;
            ReadSegment {
                body: rendered.content,
                affordance,
                images,
                history: None,
                meta,
            }
        }
        NaturalUnit::Record => {
            // Body is already item-windowed by the producer; report item counts
            // and an item offset, and let the view render the header/footer
            // without re-windowing.
            let mut meta =
                SegmentMeta::new(target, SegmentKind::Resource, NaturalUnit::Record, format);
            meta.total_units = rendered.total_units;
            meta.shown_units = rendered
                .shown_units
                .unwrap_or_else(|| rendered.content.lines().count());
            meta.unit_noun = rendered.unit_noun.map(str::to_string);
            meta.record_prelude_lines = rendered.record_prelude_lines;
            meta.more_records = rendered.more_records;
            meta.continue_at = rendered.continue_at;
            meta.unit_ends = rendered.unit_ends;
            meta.offset = rendered.offset.unwrap_or(0).max(0) as usize;
            meta.limit = rendered.limit;
            ReadSegment {
                body: rendered.content,
                affordance,
                images,
                history: None,
                meta,
            }
        }
        NaturalUnit::Turn => {
            let mut meta =
                SegmentMeta::new(target, SegmentKind::Resource, NaturalUnit::Turn, format);
            meta.total_units = rendered.total_units;
            meta.shown_units = rendered
                .shown_units
                .unwrap_or_else(|| rendered.content.matches("\n## Turn ").count());
            meta.unit_noun = rendered.unit_noun.map(str::to_string);
            meta.record_prelude_lines = rendered.record_prelude_lines;
            meta.unit_ends = rendered.unit_ends;
            meta.offset = rendered.offset.unwrap_or(0).max(0) as usize;
            meta.limit = rendered.limit;
            ReadSegment {
                body: rendered.content,
                affordance,
                images,
                history: None,
                meta,
            }
        }
        _ => {
            let window =
                view::window_text_lines(&rendered.content, rendered.offset, rendered.limit);
            let mut meta =
                SegmentMeta::new(target, SegmentKind::Resource, NaturalUnit::Line, format);
            meta.total_units = Some(window.total);
            meta.shown_units = window.shown;
            meta.offset = window.offset;
            meta.limit = rendered.limit;
            ReadSegment {
                body: window.body,
                affordance,
                images,
                history: None,
                meta,
            }
        }
    };
    segment.meta.adjustments = adjustment_lines;
    if segment.meta.kind == SegmentKind::Grep {
        segment.meta.adjustments.extend(window_note);
    }
    segment.meta.elapsed_ms = elapsed_ms;
    segment.meta.notes = notes;
    segment
}

fn status_segment(target: &str, result: Result<String, String>) -> ReadSegment {
    let body = match result {
        Ok(body) => body,
        Err(error) => return error_segment(target, error),
    };
    let mut meta = SegmentMeta::new(
        target,
        SegmentKind::Resource,
        NaturalUnit::Line,
        cairn_common::read::BodyFormat::Markdown,
    );
    let (_, offset, limit) = split_line_scope(target, true);
    let window = view::window_text_lines(&body, offset, limit);
    let skip_chars = split_target_query(target)
        .ok()
        .and_then(|split| {
            split
                .params
                .iter()
                .find(|param| param.key == "char_offset")?
                .value
                .parse::<usize>()
                .ok()
        })
        .unwrap_or(0);
    let start = window
        .body
        .char_indices()
        .nth(skip_chars)
        .map_or(window.body.len(), |(index, _)| index);
    meta.shown_units = window.shown;
    meta.total_units = Some(window.total);
    meta.offset = window.offset;
    meta.limit = limit;
    ReadSegment {
        body: window.body[start..].to_string(),
        affordance: None,
        images: Vec::new(),
        history: None,
        meta,
    }
}

/// A terminal resource segment. The terminal handler returns a structured
/// `TerminalReadResult` whose `output` is a one-line status banner, a blank
/// line, then the rendered buffer. The banner is peeled off and the universal
/// read grammar applies over the buffer alone — exactly like web/resource
/// segments: `grep` greps the rendered text, otherwise the body is line-windowed
/// by `offset`/`limit` (negative offset tails) — then the banner is re-prepended
/// to the surviving slice so every read leads with live status. The
/// terminal-specific params are forwarded to the handler. A page or grep uses
/// the retained transcript when available, unless `new` selects the live cursor.
async fn produce_terminal_segment(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    target: &str,
    resolved_target: &str,
) -> ReadSegment {
    // Universal grep over the rendered buffer (a single body has no glob pushdown).
    let grep_payload = match split_target_query(target) {
        Ok(split) => match crate::handlers::search::body_grep_payload(&split.params, false) {
            Ok(payload) => payload.map(|payload| payload.for_reader(request)),
            Err(error) => return error_segment(target, error),
        },
        Err(_) => None,
    };

    let (_, offset, limit) = split_line_scope(target, true);
    let (clean, _, _) = split_line_scope(resolved_target, true);
    let clean = strip_query_keys(&clean, GREP_STRIP_KEYS);

    let resource_request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: request.cwd.clone(),
        run_id: request.run_id.clone(),
        tool: "read_resource".to_string(),
        payload: serde_json::json!({ "uri": clean }),
        tool_use_id: request.tool_use_id.clone(),
        origin: None,
        callback_id: request.callback_id.clone(),
    };
    let read_transcript = offset.is_some() || limit.is_some() || grep_payload.is_some();
    let raw = crate::handlers::resources::read_terminal_resource(
        orch,
        &resource_request,
        read_transcript,
    )
    .await;

    // The handler returns a structured result: surface its errors as error
    // segments, otherwise window/grep the `output` text.
    let value = serde_json::from_str::<serde_json::Value>(&raw).ok();
    if value
        .as_ref()
        .and_then(|v| v.get("status").and_then(|s| s.as_str()))
        == Some("error")
    {
        let message = value
            .as_ref()
            .and_then(|v| v.get("output").and_then(|o| o.as_str()))
            .unwrap_or(&raw);
        return error_segment(target, message.to_string());
    }
    let rendered = value
        .as_ref()
        .and_then(|v| v.get("output").and_then(|o| o.as_str()).map(str::to_string))
        .unwrap_or(raw);

    // Peel the one-line status banner (`[terminal <slug>: …]` + blank line) off
    // the front so the universal grammar applies to the buffer alone, then
    // re-prepend it to whatever slice survives. This keeps live status on every
    // read — including `grep` (which would never match it) and tail windows
    // (which start past line 1) — without it counting as a content line for
    // offset/limit or as a grep match. The buffer-byte accounting that `?new=true`
    // relies on lives in the resource handler and is untouched here.
    let (banner, rendered) = peel_terminal_banner(rendered);

    if let Some(payload) = grep_payload {
        let window = match crate::handlers::search::grep_materialized_body(&rendered, &payload) {
            Ok(result) => result,
            Err(error) => return error_segment(target, error),
        };
        let content = prepend_terminal_banner(banner.as_deref(), window.body.clone());
        let meta = window.segment_meta(target, false);
        return ReadSegment::text(content, meta);
    }

    let window = view::window_text_lines(&rendered, offset, limit);
    let body = prepend_terminal_banner(banner.as_deref(), window.body);
    let mut meta = SegmentMeta::new(
        target,
        SegmentKind::Resource,
        NaturalUnit::Line,
        cairn_common::read::BodyFormat::Text,
    );
    meta.total_units = Some(window.total);
    meta.offset = window.offset;
    meta.limit = limit;
    ReadSegment::text(body, meta)
}

/// Split the leading status banner (`[terminal …]` followed by a blank line) off
/// a rendered terminal body. Returns `(Some(banner), buffer)` when the prefix is
/// present, else `(None, body)` unchanged. The banner is a single line, so the
/// first `\n\n` is always the separator the resource handler inserted.
fn peel_terminal_banner(rendered: String) -> (Option<String>, String) {
    if rendered.starts_with("[terminal ") {
        if let Some((banner, rest)) = rendered.split_once("\n\n") {
            return (Some(banner.to_string()), rest.to_string());
        }
    }
    (None, rendered)
}

/// Re-attach a peeled status banner above a windowed/grepped buffer slice, so
/// every terminal read leads with live status regardless of filter. Presentation
/// only: the banner is never grep-matched and never counted in offset/limit.
fn prepend_terminal_banner(banner: Option<&str>, body: String) -> String {
    match banner {
        Some(banner) if body.is_empty() => banner.to_string(),
        Some(banner) => format!("{banner}\n\n{body}"),
        None => body,
    }
}

/// Strip the client-side line-window params (`offset`, and `limit` when
/// `include_limit`) out of a target's query, returning the target rebuilt
/// without them plus the parsed values. The target is left byte-for-byte when
/// there is nothing to strip, so web URLs and projection queries are preserved.
fn split_line_scope(target: &str, include_limit: bool) -> (String, Option<i64>, Option<usize>) {
    let split = match split_target_query(target) {
        Ok(split) => split,
        Err(_) => return (target.to_string(), None, None),
    };
    let offset = split
        .params
        .iter()
        .rev()
        .find(|param| param.key == "offset")
        .and_then(|param| param.value.parse::<i64>().ok());
    let limit = if include_limit {
        split
            .params
            .iter()
            .rev()
            .find(|param| param.key == "limit")
            .and_then(|param| param.value.parse::<usize>().ok())
    } else {
        None
    };
    if offset.is_none() && limit.is_none() {
        return (target.to_string(), None, None);
    }
    let remaining: Vec<QueryParam> = split
        .params
        .into_iter()
        .filter(|param| param.key != "offset" && (!include_limit || param.key != "limit"))
        .collect();
    let clean = if remaining.is_empty() {
        split.identity
    } else {
        format!("{}?{}", split.identity, encode_query_params(&remaining))
    };
    (clean, offset, limit)
}

/// Fixtures this module's tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
#[cfg_attr(not(test), allow(unused_imports, dead_code))]
pub mod testing {
    use super::*;
    use cairn_common::read::ReadBatchEnvelope;

    pub async fn seeded_orch() -> Orchestrator {
        orch_in(tempfile::tempdir().unwrap().keep()).await
    }

    /// An orchestrator whose config directory, where project stores live, is
    /// `config_dir`.
    pub async fn orch_in(config_dir: std::path::PathBuf) -> Orchestrator {
        use cairn_core::internal::orchestrator::OrchestratorBuilder;
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::{LocalDb, SearchIndex};
        use std::sync::Arc;

        let local =
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
                .await
                .unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db = Arc::new(DbState::new(Arc::new(local), search));
        OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            config_dir,
            cairn_core::surface_testing::surface_ports(),
        )
        .build()
    }

    pub async fn exec(orch: &Orchestrator, sql: impl Into<String>) {
        let sql: String = sql.into();
        orch.db
            .local
            .write(move |conn| {
                let sql = sql.clone();
                Box::pin(async move {
                    conn.execute(&sql, ()).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    pub async fn read_batch_text(orch: &Orchestrator, paths: serde_json::Value) -> String {
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: tempfile::tempdir().unwrap().keep().display().to_string(),
            run_id: None,
            tool: "read_batch".to_string(),
            payload: serde_json::json!({ "paths": paths }),
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };
        let result = handle_read_batch(orch, &request).await;
        let envelope: ReadBatchEnvelope = serde_json::from_str(&result).unwrap();
        envelope.text
    }

    pub async fn seed_project(orch: &Orchestrator) {
        seed_project_at(orch, "/tmp/repo").await;
    }

    pub async fn seed_project_at(orch: &Orchestrator, repo_path: &str) {
        exec(
            orch,
            format!(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('proj-rb', 'default', 'RB', 'rb', '{repo_path}', 1, 1)"
            ),
        )
        .await;
    }

    pub async fn seed_home_run(orch: &Orchestrator) {
        seed_home_run_at(orch, "/tmp/repo").await;
    }

    /// A live run of job `job-rb`, working on `agent/builder` in a project
    /// whose repository is `repo_path`.
    pub async fn seed_home_run_at(orch: &Orchestrator, repo_path: &str) {
        seed_project_at(orch, repo_path).await;
        exec(
            orch,
            "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
             VALUES ('issue-rb-1', 'proj-rb', 1, 'First', 'active', 1, 1)",
        )
        .await;
        exec(
            orch,
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-rb', 'recipe', 'issue-rb-1', 'proj-rb', 'running', 1, 1)",
        )
        .await;
        exec(
            orch,
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment, branch)
             VALUES ('job-rb', 'exec-rb', 'issue-rb-1', 'proj-rb', 'Builder', 'running', 1, 1, 'builder', 'agent/builder')",
        )
        .await;
        exec(
            orch,
            "INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at, start_mode)
             VALUES ('run-rb', 'proj-rb', 'issue-rb-1', 'job-rb', 'live', 1, 1, 'resume')",
        )
        .await;
    }

    pub async fn read_batch_envelope(
        orch: &Orchestrator,
        paths: serde_json::Value,
    ) -> ReadBatchEnvelope {
        read_batch_envelope_for_run(orch, paths, None).await
    }

    /// A read as the agent's own `read` tool sends it.
    pub async fn read_batch_envelope_for_run(
        orch: &Orchestrator,
        paths: serde_json::Value,
        run_id: Option<&str>,
    ) -> ReadBatchEnvelope {
        let origin = Some(cairn_common::protocol::MODEL_FACING_ORIGIN);
        read_batch_envelope_for_origin(orch, paths, run_id, origin).await
    }

    /// A read stamped with `origin`. `None` is how `@cairn/sdk` sends one.
    pub async fn read_batch_envelope_for_origin(
        orch: &Orchestrator,
        paths: serde_json::Value,
        run_id: Option<&str>,
        origin: Option<&str>,
    ) -> ReadBatchEnvelope {
        let mut payload = serde_json::json!({ "paths": paths });
        if let Some(origin) = origin {
            cairn_common::protocol::stamp_callback_origin(&mut payload, origin);
        }
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: tempfile::tempdir().unwrap().keep().display().to_string(),
            run_id: run_id.map(str::to_string),
            tool: "read_batch".to_string(),
            payload,
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };
        let result = handle_read_batch(orch, &request).await;
        serde_json::from_str(&result).unwrap()
    }
}

#[cfg(test)]
mod tests {
    pub use super::testing::*;
    use super::*;
    use cairn_common::read::{Affordance, NaturalUnit, ReadBatchEnvelope, SegmentKind};

    /// Tenet 1517: a target at a renamed thread's former address, or anything
    /// beneath it, is carried to the current address with one Adjusted line
    /// naming both, its path and query kept. A current address is left alone.
    /// (The rendered read is proven in cairn-resources' read_batch tests.)
    #[tokio::test]
    async fn a_target_at_a_former_thread_address_is_carried_to_the_current_one() {
        let orch = seeded_orch().await;
        seed_project(&orch).await;
        let thread = cairn_core::threads::crud::create(
            &orch.db.local,
            cairn_core::models::CreateThread {
                project_id: "proj-rb".into(),
                name: Some("alpha".into()),
                jurisdiction: None,
                definition: None,
                model: None,
                parent_thread_id: None,
            },
        )
        .await
        .unwrap();
        cairn_core::threads::crud::update(
            &orch.db.local,
            cairn_core::models::UpdateThread {
                id: thread.id,
                name: Some("beta".into()),
                jurisdiction: None,
                definition: None,
                status: None,
                model: None,
            },
        )
        .await
        .unwrap();

        let (canonical, adjustment) = cairn_core::threads::aliases::canonical_target(
            &orch.db,
            "cairn://p/rb/alpha/db/journal?limit=2",
        )
        .await
        .unwrap();
        assert_eq!(canonical, "cairn://p/rb/beta/db/journal?limit=2");
        let line = adjustment.to_string();
        assert!(
            line.starts_with(
                "Adjusted: `target` `cairn://p/rb/alpha` \u{2192} `cairn://p/rb/beta`, its address since "
            ) && line.contains("the thread was renamed"),
            "{line}"
        );
        assert!(
            cairn_core::threads::aliases::canonical_target(&orch.db, "cairn://p/rb/beta/chat")
                .await
                .is_none()
        );
    }
    fn file_segment(uri: &str, lines: usize) -> ReadSegment {
        let body: String = (1..=lines)
            .map(|i| format!("{:>6}\tline {i}", i))
            .collect::<Vec<_>>()
            .join("\n");
        let mut meta = SegmentMeta::new(
            uri,
            SegmentKind::File,
            NaturalUnit::Line,
            cairn_common::read::BodyFormat::Text,
        );
        meta.total_units = Some(lines);
        ReadSegment::text(body, meta)
    }
    #[test]
    fn assemble_dedupes_affordances_after_content() {
        let affordance = Affordance {
            full_ref: String::new(),
            full_requested: false,
            kind: SegmentKind::Resource,
            block: "--- actions ---".to_string(),
            spec: None,
        };
        let mut a = file_segment("cairn://p/X/1", 2);
        a.meta.kind = SegmentKind::Resource;
        a.affordance = Some(affordance.clone());
        let mut b = file_segment("cairn://p/X/2", 2);
        b.meta.kind = SegmentKind::Resource;
        b.affordance = Some(affordance.clone());
        let envelope = view::assemble(
            vec![a, b],
            view::ReadBudget::Context {
                byte_ceiling: cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES,
            },
            &cairn_core::token_meters::O200K_TOKEN_METER,
        );
        // The identical affordance appears exactly once, at the very end.
        assert_eq!(envelope.text.matches("--- actions ---").count(), 1);
        assert!(envelope.text.trim_end().ends_with("--- actions ---"));
        assert_eq!(envelope.affordances.len(), 2);
        assert_eq!(envelope.affordances[0], affordance);
        assert_eq!(envelope.affordances[1], affordance);
    }
    /// Content outranks affordances. Under agy's 10 KB delivery budget, a batch
    /// whose full blocks would cut a target carries the blocks as their help
    /// pointers and the target whole. The control composes the same batch
    /// without the shedding and cuts the target.
    #[test]
    fn affordances_go_out_as_pointers_before_content_is_cut() {
        let budget = view::ReadBudget::Context {
            byte_ceiling: cairn_common::delivery::AGY_TOOL_RESULT_DELIVERY_BYTES,
        };
        let meter = &cairn_core::token_meters::O200K_TOKEN_METER;
        let mut segments: Vec<ReadSegment> = [
            ("cairn://p/X/1", cairn_uri::ResourceKind::Issue),
            ("cairn://p/X/topic", cairn_uri::ResourceKind::Thread),
        ]
        .into_iter()
        .map(|(uri, kind)| {
            let mut segment = file_segment(uri, 220);
            segment.meta.kind = SegmentKind::Resource;
            segment.affordance = Some(full_affordance(kind, uri));
            segment
        })
        .collect();
        let blocks: usize = segments
            .iter()
            .map(|segment| segment.affordance.as_ref().unwrap().block.len())
            .sum();
        let content: usize = segments.iter().map(|segment| segment.body.len()).sum();
        assert!(
            content < cairn_common::delivery::AGY_TOOL_RESULT_DELIVERY_BYTES
                && content + blocks > cairn_common::delivery::AGY_TOOL_RESULT_DELIVERY_BYTES,
            "the content fits alone but not beside the full blocks: {content} + {blocks}"
        );

        let control = view::assemble(segments.clone(), budget, meter);
        assert!(
            control.segments.iter().any(|segment| segment.truncated),
            "{}",
            control.text
        );
        assert!(control.text.contains("## Issue"), "{}", control.text);

        let shed = shed_affordances_before_content(&mut segments, budget, meter);
        assert_eq!(shed.len(), 2);
        let envelope = view::assemble(segments, budget, meter);
        for segment in &envelope.segments {
            assert!(!segment.truncated, "{}", envelope.text);
        }
        assert!(envelope.text.contains("line 220"), "{}", envelope.text);
        assert!(!envelope.text.contains("## Issue"), "{}", envelope.text);
        for slug in ["issue", "thread"] {
            assert!(
                envelope
                    .text
                    .contains(&format!("\u{2014} ref: cairn://help?kind={slug}")),
                "{}",
                envelope.text
            );
        }

        // A batch that fits whole keeps its full blocks.
        let mut small = vec![file_segment("cairn://p/X/2", 2)];
        small[0].affordance = Some(full_affordance(
            cairn_uri::ResourceKind::Issue,
            "cairn://p/X/2",
        ));
        assert!(shed_affordances_before_content(&mut small, budget, meter).is_empty());

        // A block the reader asked for whole is never shed.
        let mut asked = vec![file_segment("cairn://p/X/1", 220)];
        asked[0].meta.kind = SegmentKind::Resource;
        let mut affordance = full_affordance(cairn_uri::ResourceKind::Issue, "cairn://p/X/1");
        affordance.full_requested = true;
        asked[0].affordance = Some(affordance);
        let tiny = view::ReadBudget::Context {
            byte_ceiling: 2_000,
        };
        assert!(shed_affordances_before_content(&mut asked, tiny, meter).is_empty());
    }

    /// A resource read's affordance as its producer builds it: the full block
    /// and where it reads back.
    fn full_affordance(kind: cairn_uri::ResourceKind, uri: &str) -> Affordance {
        cairn_core::internal::resource_support::affordance::affordance_from_spec(
            cairn_core::internal::resource_support::affordance::affordance_spec_for_kind(
                kind, None,
            )
            .expect("a contract"),
            uri,
        )
    }

    /// `affordance=` is the reader's key: peeled off before any producer sees
    /// it, `full` keeps the whole block, and a bad value is refused naming
    /// both forms. Every other block reads in its short form.
    #[test]
    fn the_affordance_key_chooses_the_form_and_never_reaches_the_resource() {
        assert_eq!(
            take_affordance_form("cairn://p/X/1?limit=4&affordance=full").unwrap(),
            ("cairn://p/X/1?limit=4".to_string(), true)
        );
        assert_eq!(
            take_affordance_form("cairn://p/X/1?affordance=short").unwrap(),
            ("cairn://p/X/1".to_string(), false)
        );
        assert_eq!(
            take_affordance_form("cairn://p/X/1").unwrap(),
            ("cairn://p/X/1".to_string(), false)
        );
        let refusal = take_affordance_form("cairn://p/X/1?affordance=all").unwrap_err();
        assert!(
            refusal.contains("`full`") && refusal.contains("`short`"),
            "{refusal}"
        );

        let kind = cairn_uri::ResourceKind::Issue;
        let mut segments = vec![
            file_segment("cairn://p/X/1", 1),
            file_segment("cairn://p/X/2", 1),
        ];
        segments[0].affordance = Some(full_affordance(kind, "cairn://p/X/1"));
        let mut asked = full_affordance(kind, "cairn://p/X/2");
        asked.full_requested = true;
        segments[1].affordance = Some(asked);
        shorten_affordances(&mut segments, &Default::default());
        let short = &segments[0].affordance.as_ref().unwrap().block;
        assert!(
            short.starts_with(
                "## Issue details \u{b7} every key and example: cairn://help?kind=issue\n"
            ),
            "{short}"
        );
        assert_eq!(
            segments[1].affordance.as_ref().unwrap().block,
            cairn_core::internal::resource_support::affordance::affordance_for_kind(kind)
        );
    }
    #[tokio::test]
    async fn read_batch_composes_real_file_targets() {
        use cairn_core::internal::orchestrator::OrchestratorBuilder;
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::{LocalDb, SearchIndex};
        use std::sync::Arc;

        let worktree = tempfile::tempdir().unwrap();
        let big: String = (1..=40)
            .map(|i| format!("line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(worktree.path().join("big.rs"), &big).unwrap();
        std::fs::write(worktree.path().join("small.rs"), "hello\nworld").unwrap();

        let local =
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
                .await
                .unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db = Arc::new(DbState::new(Arc::new(local), search));
        let orch = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();

        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: worktree.path().display().to_string(),
            run_id: None,
            tool: "read_batch".to_string(),
            payload: serde_json::json!({
                "paths": ["file:big.rs?offset=2&limit=3", "file:small.rs"]
            }),
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };
        let result = handle_read_batch(&orch, &request).await;
        let envelope: ReadBatchEnvelope = serde_json::from_str(&result).unwrap();

        // Both targets are represented, in order.
        let big_at = envelope
            .text
            .find("=== file:big.rs?offset=2&limit=3")
            .unwrap();
        let small_at = envelope.text.find("=== file:small.rs").unwrap();
        assert!(big_at < small_at);
        // The windowed file carries the enriched line suffix and a valid continue
        // footer; the small file renders whole.
        assert!(envelope.text.contains("continue: file:big.rs?offset=5"));
        assert!(envelope.text.contains("hello"));
        // Metadata rides the envelope losslessly.
        assert_eq!(envelope.segments.len(), 2);
        assert_eq!(envelope.segments[0].total_units, Some(40));
        assert_eq!(envelope.segments[0].offset, 2);
        assert_eq!(envelope.segments[0].shown_units, 3);
    }
    #[tokio::test]
    async fn read_batch_include_bodies_surfaces_order_errors_and_truncation() {
        let orch = seeded_orch().await;
        let worktree = tempfile::tempdir().unwrap();
        std::fs::write(worktree.path().join("small.rs"), "hello\nworld").unwrap();
        let huge = format!("single huge line: {}", "x".repeat(100_000));
        std::fs::write(worktree.path().join("huge.rs"), huge).unwrap();
        let paths = serde_json::json!(["file:small.rs", "file:huge.rs", "file:missing.rs"]);

        let structured_request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: worktree.path().display().to_string(),
            run_id: None,
            tool: "read_batch".to_string(),
            payload: model_facing(serde_json::json!({
                "paths": paths,
                "include_bodies": true
            })),
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };
        let structured_raw = handle_read_batch(&orch, &structured_request).await;
        let structured: ReadBatchEnvelope = serde_json::from_str(&structured_raw).unwrap();
        let bodies = structured.bodies.as_ref().expect("opt-in bodies");

        assert_eq!(structured.segments.len(), 3);
        assert_eq!(bodies.len(), 3);
        assert_eq!(structured.segments[0].uri, "file:small.rs");
        assert!(bodies[0].contains("hello"));
        assert_eq!(structured.segments[1].uri, "file:huge.rs");
        assert!(structured.segments[1].truncated);
        assert!(structured.segments[1].char_continuation);
        assert!(bodies[1].contains("continue: file:huge.rs?"));
        assert!(bodies[1].contains("char_offset="));
        assert_eq!(structured.segments[2].kind, SegmentKind::Error);
        assert_eq!(structured.segments[2].uri, "file:missing.rs");
        for body in bodies {
            assert!(structured.text.contains(body));
        }

        let plain_request = McpCallbackRequest {
            payload: model_facing(serde_json::json!({
                "paths": ["file:small.rs", "file:huge.rs", "file:missing.rs"]
            })),
            ..structured_request
        };
        let plain_raw = handle_read_batch(&orch, &plain_request).await;
        let plain_json: serde_json::Value = serde_json::from_str(&plain_raw).unwrap();
        assert!(plain_json.get("bodies").is_none());
        let plain: ReadBatchEnvelope = serde_json::from_str(&plain_raw).unwrap();
        assert!(plain.bodies.is_none());
    }
    /// The read budget is the calling session's client delivery limit, which
    /// for Claude is a share of its model's window: a model-facing read in a
    /// Claude session on a 200k window composes under 50,000 bytes, and the
    /// same read on a 1M window under 100,000 and carries more of the target;
    /// both cut reads end on a `continue:` footer that resumes exactly where
    /// the shown text stops. The same read from code (the CLI's `cli` stamp,
    /// or an `@cairn/sdk` script, a service, or the database browser, which
    /// stamp nothing) carries the target whole.
    #[tokio::test]
    async fn only_a_model_facing_read_is_cut_to_its_backends_delivery_limit() {
        use cairn_common::protocol::{stamp_callback_origin, MODEL_FACING_ORIGIN};
        use cairn_models::interface::session::SessionFacts;

        let orch = seeded_orch().await;
        // Claude's windows come from its model table: a bare `haiku` runs on
        // 200k tokens, `opus` on 1M.
        let provider = "claude";
        for (run_id, model) in [("run-claude-200k", "haiku"), ("run-claude-1m", "opus")] {
            let mut handle = cairn_core::internal::agent_process::process::RunHandle::test_handle(
                Some(run_id),
                Some("job"),
            );
            handle.facts = Some(SessionFacts {
                provider: provider.to_string(),
                backend_session_id: None,
                account_id: None,
                host: cairn_models::interface::LOCAL_HOST.to_string(),
                model: Some(model.to_string()),
            });
            orch.process_state
                .processes
                .lock()
                .unwrap()
                .register(run_id.to_string(), handle);
        }

        for model in [None, Some("not-in-the-catalog".to_string())] {
            let run_id = "run-codex";
            let mut handle = cairn_core::internal::agent_process::process::RunHandle::test_handle(
                Some(run_id),
                Some("job"),
            );
            handle.facts = Some(SessionFacts {
                provider: "codex".to_string(),
                backend_session_id: None,
                account_id: None,
                host: cairn_models::interface::LOCAL_HOST.to_string(),
                model,
            });
            orch.process_state
                .processes
                .lock()
                .unwrap()
                .register(run_id.to_string(), handle);
            assert_eq!(
                cairn_core::internal::backends::tool_result_delivery_bytes_for_run(
                    &orch,
                    Some(run_id)
                ),
                100_000
            );
            orch.process_state
                .set_reported_context_window(run_id, 272_000);
            assert_eq!(
                cairn_core::internal::backends::tool_result_delivery_bytes_for_run(
                    &orch,
                    Some(run_id)
                ),
                68_000
            );
        }

        let worktree = tempfile::tempdir().unwrap();
        // One 300 KB line of numbered words, so any 64 bytes of it say where
        // in the target they come from.
        let huge: String = (0..30_000).map(|i| format!("{i:09} ")).collect();
        std::fs::write(worktree.path().join("huge.rs"), &huge).unwrap();
        let read = |origin: Option<&str>, run_id: Option<&str>| {
            let mut payload =
                serde_json::json!({"paths": ["file:huge.rs"], "include_bodies": true});
            if let Some(origin) = origin {
                stamp_callback_origin(&mut payload, origin);
            }
            McpCallbackRequest {
                cwd: worktree.path().display().to_string(),
                run_id: run_id.map(str::to_string),
                tool: "read_batch".to_string(),
                payload,
                ..Default::default()
            }
        };

        // How far into the target a cut read's footer resumes, checked to be
        // exactly where the shown text stops.
        let mut resumes = Vec::new();
        for (run_id, limit) in [("run-claude-200k", 50_000), ("run-claude-1m", 100_000)] {
            assert_eq!(
                cairn_core::internal::backends::tool_result_delivery_bytes_for_run(
                    &orch,
                    Some(run_id)
                ),
                limit,
                "{run_id}"
            );
            let request = read(Some(MODEL_FACING_ORIGIN), Some(run_id));
            let raw = handle_read_batch(&orch, &request).await;
            let envelope: ReadBatchEnvelope = serde_json::from_str(&raw).unwrap();
            assert!(envelope.segments[0].truncated, "{run_id}");
            assert!(
                envelope.text.len() <= limit,
                "{run_id}: {}",
                envelope.text.len()
            );
            let body = &envelope.bodies.as_ref().unwrap()[0];
            let footer = body
                .find("continue: file:huge.rs?")
                .unwrap_or_else(|| panic!("{run_id}: no continue footer"));
            let offset: usize = body[footer..]
                .split("char_offset=")
                .nth(1)
                .unwrap_or_else(|| panic!("{run_id}: no char_offset in the footer"))
                .chars()
                .take_while(char::is_ascii_digit)
                .collect::<String>()
                .parse()
                .unwrap();
            assert!(offset > 0 && offset < huge.len(), "{run_id}: {offset}");
            let shown_end = &huge[offset.saturating_sub(64)..offset];
            assert!(
                body[..footer].contains(shown_end),
                "{run_id}: the footer resumes where the shown text stops"
            );
            assert!(
                !body[..footer].contains(&huge[offset..offset + 64]),
                "{run_id}"
            );
            resumes.push(offset);
        }
        assert!(
            resumes[1] > resumes[0],
            "the 1M-window session reads further into the target: {resumes:?}"
        );

        for origin in [Some("cli"), None] {
            let raw = handle_read_batch(&orch, &read(origin, None)).await;
            let envelope: ReadBatchEnvelope = serde_json::from_str(&raw).unwrap();
            assert!(!envelope.segments[0].truncated, "{origin:?}");
            assert!(
                envelope.bodies.as_ref().unwrap()[0].contains(&huge),
                "{origin:?}"
            );
        }
    }
    /// `?full` is the reader's flag and never reaches the site. Without it an
    /// HTML page reads as its main content under its title and URL, a header
    /// line names the cut, and the read lists the flag in its affordance;
    /// with it, the whole page and no cut line.
    #[tokio::test]
    async fn web_reads_take_full_as_a_read_flag_and_default_to_main_content() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let paragraph = "Ownership is a set of rules that govern how a program manages \
                         memory, checked by the compiler before the program runs. ";
        let page = format!(
            "<html><head><title>Ownership</title></head><body>\
             <nav class=\"sidebar\"><a href=\"/pricing\">Pricing sentinel</a></nav>\
             <article><h1>Ownership</h1><p>{}</p><p>{}</p></article></body></html>",
            paragraph.repeat(4),
            paragraph.repeat(4)
        );
        // A script-only page: a client-rendered shell.
        let shell = "<html><head><title>App</title><script src=\"/app.js\"></script></head>\
                     <body><div id=\"root\"></div></body></html>";
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = cairn_common::task::spawn(async move {
            let mut request_lines = Vec::new();
            for _ in 0..3 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0u8; 4096];
                let read = socket.read(&mut request).await.unwrap();
                let request = String::from_utf8_lossy(&request[..read]).to_string();
                let line = request.lines().next().unwrap_or_default().to_string();
                let page = if line.starts_with("GET /app ") {
                    shell.to_string()
                } else {
                    page.clone()
                };
                request_lines.push(line);
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    page.len()
                );
                socket.write_all(head.as_bytes()).await.unwrap();
                socket.write_all(page.as_bytes()).await.unwrap();
            }
            request_lines
        });

        let orch = seeded_orch().await;
        let url = format!("http://{address}/book?ch=4");
        let main = read_batch_text(&orch, serde_json::json!([url])).await;
        let full = read_batch_text(&orch, serde_json::json!([format!("{url}&full")])).await;
        let app =
            read_batch_text(&orch, serde_json::json!([format!("http://{address}/app")])).await;

        assert_eq!(
            server.await.unwrap(),
            [
                "GET /book?ch=4 HTTP/1.1",
                "GET /book?ch=4 HTTP/1.1",
                "GET /app HTTP/1.1"
            ]
        );
        // A page that held its content does not say how it was fetched.
        assert!(!main.contains("Fetched:"), "{main}");
        // A shell on loopback is exactly what rendering refuses: its scripts
        // would run with the operator's network reach. The read is the static
        // page, saying so.
        assert!(
            app.contains(
                "Fetched: static; the page looks client-rendered (0 characters of text) but \
                 rendering was refused: 127.0.0.1 is not a public https destination"
            ),
            "{app}"
        );
        assert!(
            main.contains(&format!("# Ownership\n\nURL: {url}\nMain content (kept ~")),
            "{main}"
        );
        assert!(
            main.contains("% of page text); add ?full for the whole page."),
            "{main}"
        );
        assert!(!full.contains("Main content (kept"), "{full}");
        assert!(main.contains("memory, checked by the compiler"), "{main}");
        assert!(!main.contains("Pricing sentinel"), "{main}");
        assert!(main.contains("`full` (no value)"), "{main}");
        assert!(full.contains("Pricing sentinel"), "{full}");
    }
    async fn read_batch_envelope_in(
        orch: &Orchestrator,
        cwd: &std::path::Path,
        paths: serde_json::Value,
    ) -> ReadBatchEnvelope {
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: cwd.display().to_string(),
            run_id: None,
            tool: "read_batch".to_string(),
            payload: serde_json::json!({ "paths": paths }),
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };
        serde_json::from_str(&handle_read_batch(orch, &request).await).unwrap()
    }
    #[tokio::test]
    async fn glob_header_counts_matched_files_not_rendered_lines() {
        let orch = seeded_orch().await;
        let cwd = tempfile::tempdir().unwrap();
        let storage = cwd.path().join("storage");
        std::fs::create_dir_all(&storage).unwrap();
        std::fs::write(storage.join("mod.rs"), "pub mod db;\n").unwrap();
        std::fs::write(storage.join("render.rs"), "pub fn render() {}\n").unwrap();

        let hit = read_batch_envelope_in(
            &orch,
            cwd.path(),
            serde_json::json!(["file:storage?glob=*.rs"]),
        )
        .await;
        assert_eq!(hit.segments[0].kind, SegmentKind::Glob);
        assert_eq!(hit.segments[0].file_count, Some(2), "{}", hit.text);

        // The one-line "No files matched" body is prose, not a matched file: the
        // header must report the absence it describes.
        let miss = read_batch_envelope_in(
            &orch,
            cwd.path(),
            serde_json::json!(["file:storage?glob=render*.ts"]),
        )
        .await;
        assert_eq!(miss.segments[0].kind, SegmentKind::Glob);
        assert_eq!(miss.segments[0].file_count, Some(0), "{}", miss.text);
    }
    /// `payload` as the agent's own `read` tool sends it.
    fn model_facing(mut payload: serde_json::Value) -> serde_json::Value {
        cairn_common::protocol::stamp_callback_origin(
            &mut payload,
            cairn_common::protocol::MODEL_FACING_ORIGIN,
        );
        payload
    }
    /// A file read in the shapes agents reach for is carried out on the first
    /// call: grep within a window, `lines=`, an unread key, and a path missing
    /// its leading directory.
    #[tokio::test]
    async fn a_file_read_in_the_shapes_agents_reach_for_reads() {
        let orch = seeded_orch().await;
        let worktree = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(worktree.path().join("src/deep")).unwrap();
        let body: String = (1..=60)
            .map(|i| {
                if i % 10 == 0 {
                    format!("foo {i}")
                } else {
                    format!("line {i}")
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(worktree.path().join("src/deep/x.rs"), &body).unwrap();
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: worktree.path().display().to_string(),
            run_id: None,
            tool: "read_batch".to_string(),
            payload: serde_json::json!({ "paths": [
                "file:src/deep/x.rs?grep=foo&offset=10&limit=40",
                "file:src/deep/x.rs?lines=20-22",
                "file:src/deep/x.rs?offset=0&limit=1&sql=x",
                "file:deep/x.rs?offset=0&limit=1"
            ]}),
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };
        let result = handle_read_batch(&orch, &request).await;
        let envelope: ReadBatchEnvelope = serde_json::from_str(&result).unwrap();
        let text = envelope.text;
        assert!(!text.contains("[error]"), "{text}");
        // grep searched lines 11-50: foo 20, 30, 40, 50, not 10 or 60.
        assert!(
            text.contains("20:foo 20") && text.contains("50:foo 50") && !text.contains("foo 60"),
            "{text}"
        );
        assert!(!text.contains("10:foo 10"), "{text}");

        // Over a directory a line window means nothing: every line of every
        // file is searched, `limit` caps matches, and the reply says so
        // rather than claiming a window it did not apply.
        std::fs::write(worktree.path().join("src/deep/y.rs"), &body).unwrap();
        let request = McpCallbackRequest {
            payload: serde_json::json!({ "paths": [
                "file:src?grep=foo&offset=10&limit=2&output_mode=content"
            ]}),
            ..request
        };
        let result = handle_read_batch(&orch, &request).await;
        let envelope: ReadBatchEnvelope = serde_json::from_str(&result).unwrap();
        assert_eq!(
            envelope.segments[0].grep_shown,
            Some(2),
            "{}",
            envelope.text
        );

        std::fs::write(
            worktree.path().join("src/deep/specimens.rs"),
            "before\nchartered\nfn normalize_keys() {}\ntoolSummary\na\nb\nafter\n",
        )
        .unwrap();
        for (spaced, explicit) in [
            (
                "grep=chartered&glob=**/*.rs output_mode=content head_limit=10",
                "grep=chartered&glob=**/*.rs&output_mode=content&head_limit=10",
            ),
            (
                "grep=fn normalize_keys -A=45",
                "grep=fn normalize_keys&-A=45",
            ),
            (
                "grep=toolSummary&glob=**/*.rs output_mode=content head_limit=15",
                "grep=toolSummary&glob=**/*.rs&output_mode=content&head_limit=15",
            ),
            ("grep=a|b -C=12 head_limit=4", "grep=a|b&-C=12&head_limit=4"),
        ] {
            let request = McpCallbackRequest {
                payload: serde_json::json!({
                    "paths": [format!("file:src?{spaced}"), format!("file:src?{explicit}")],
                    "include_bodies": true
                }),
                ..request.clone()
            };
            let result = handle_read_batch(&orch, &request).await;
            let envelope: ReadBatchEnvelope = serde_json::from_str(&result).unwrap();
            assert!(!envelope.text.contains("[error]"), "{}", envelope.text);
            let bodies = envelope.bodies.unwrap();
            let content = |index: usize| {
                let prefix = envelope.segments[index].adjustments.join("\n");
                if prefix.is_empty() {
                    bodies[index].as_str()
                } else {
                    bodies[index].strip_prefix(&format!("{prefix}\n")).unwrap()
                }
            };
            assert_eq!(content(0), content(1), "{spaced}");
            assert!(envelope.segments[0].match_count.unwrap() > 0, "{spaced}");
            assert!(!envelope.segments[0].adjustments.is_empty(), "{spaced}");
            assert!(envelope.text.contains("Adjusted:"), "{}", envelope.text);
        }
        let request = McpCallbackRequest {
            payload: serde_json::json!({ "paths": [
                "file:src?grep=chartered head_limit=4&head_limit=5",
                "file:src?grep=chartered"
            ]}),
            ..request
        };
        let result = handle_read_batch(&orch, &request).await;
        let envelope: ReadBatchEnvelope = serde_json::from_str(&result).unwrap();
        assert_eq!(envelope.segments[0].kind, SegmentKind::Error);
        assert_ne!(envelope.segments[1].kind, SegmentKind::Error);
    }

    /// A target with no scheme that names a project path reads exactly as its
    /// `file:` target, query and revision included, and says so. The path is
    /// resolved where a `file:` read resolves it: the project's store, at the
    /// run's branch or the one named. The request's cwd is an empty directory,
    /// so nothing here is a stat of the process cwd.
    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn a_bare_project_path_reads_as_its_file_target() {
        use cairn_core_base::jj::tests::{git, init_project, jj_bin};
        let Some(bin) = jj_bin() else {
            return;
        };
        let home = tempfile::tempdir().unwrap();
        let repo_dir = tempfile::tempdir().unwrap();
        let repo = repo_dir.path();
        init_project(repo);
        std::fs::create_dir_all(repo.join("docs")).unwrap();
        std::fs::create_dir_all(repo.join("src/deep")).unwrap();
        let guide: String = (1..=12)
            .map(|i| match i % 4 {
                0 => format!("needle {i}\n"),
                _ => format!("line {i}\n"),
            })
            .collect();
        std::fs::write(repo.join("docs/guide.md"), guide).unwrap();
        std::fs::write(repo.join("src/deep/x.rs"), "fn needle() {}\n").unwrap();
        git(repo, &["add", "-A"]);
        git(repo, &["commit", "-q", "-m", "fixture"]);
        git(repo, &["branch", "agent/builder"]);
        git(repo, &["checkout", "-q", "-b", "agent/other"]);
        std::fs::write(repo.join("docs/guide.md"), "the other revision\n").unwrap();
        git(repo, &["commit", "-q", "-am", "other"]);
        git(repo, &["checkout", "-q", "main"]);
        let jj = cairn_core_base::jj::environment_with_binary(bin, home.path());
        cairn_core_base::jj::coordinate_repository(&jj, home.path(), repo).unwrap();

        let orch = orch_in(home.path().to_path_buf()).await;
        seed_home_run_at(&orch, &repo.display().to_string()).await;
        let read = |paths: Vec<&str>| McpCallbackRequest {
            cwd: tempfile::tempdir().unwrap().keep().display().to_string(),
            run_id: Some("run-rb".to_string()),
            tool: "read_batch".to_string(),
            payload: serde_json::json!({ "paths": paths, "include_bodies": true }),
            ..Default::default()
        };

        for (bare, explicit, shows) in [
            ("docs/guide.md", "file:docs/guide.md", "needle 12"),
            (
                "./docs/guide.md?offset=2&limit=3",
                "file:docs/guide.md?offset=2&limit=3",
                "needle 4",
            ),
            (
                "src?grep=needle&glob=**/*.rs",
                "file:src?grep=needle&glob=**/*.rs",
                "deep/x.rs",
            ),
            ("docs", "file:docs", "guide.md"),
            (
                "docs/guide.md?branch=agent/other",
                "file:docs/guide.md?branch=agent/other",
                "the other revision",
            ),
        ] {
            let raw = handle_read_batch(&orch, &read(vec![bare, explicit])).await;
            let envelope: ReadBatchEnvelope = serde_json::from_str(&raw).unwrap();
            assert!(!envelope.text.contains("[error]"), "{}", envelope.text);
            let bodies = envelope.bodies.as_ref().unwrap();
            let path = explicit.split('?').next().unwrap();
            let mapping = format!(
                "Adjusted: `address` `{}` \u{2192} `{path}`",
                bare.split('?').next().unwrap()
            );
            let adjustments = &envelope.segments[0].adjustments;
            assert!(adjustments[0].starts_with(&mapping), "{adjustments:?}");
            assert!(envelope.segments[1].adjustments.is_empty(), "{explicit}");
            let content = bodies[0]
                .strip_prefix(&format!("{}\n", adjustments.join("\n")))
                .unwrap();
            assert_eq!(content, bodies[1], "{bare}");
            assert_eq!(envelope.segments[0].uri, envelope.segments[1].uri);
            assert!(content.contains(shows), "{bare}: {content}");
        }

        // A path missing only its leading directory, which exactly one file
        // ends in, reads that file and names both changes.
        let raw = handle_read_batch(&orch, &read(vec!["deep/x.rs"])).await;
        let envelope: ReadBatchEnvelope = serde_json::from_str(&raw).unwrap();
        assert!(envelope.text.contains("fn needle"), "{}", envelope.text);
        assert_eq!(
            envelope.segments[0].adjustments.len(),
            2,
            "{}",
            envelope.text
        );

        // A path that is not there is refused with the path it looked for and
        // the explicit form, even where the projection alone would have
        // answered with an empty match. An absolute path is not mapped.
        let raw = handle_read_batch(
            &orch,
            &read(vec![
                "docs/missing.md",
                "nowhere?glob=**/*.rs",
                "/etc/hosts",
            ]),
        )
        .await;
        let envelope: ReadBatchEnvelope = serde_json::from_str(&raw).unwrap();
        let bodies = envelope.bodies.as_ref().unwrap();
        for (index, path) in [(0, "docs/missing.md"), (1, "nowhere")] {
            assert_eq!(envelope.segments[index].kind, SegmentKind::Error);
            assert!(
                bodies[index].contains(&format!(
                    "no file or directory in the project is at '{path}'"
                )) && bodies[index].contains(&format!("`file:{path}`")),
                "{}",
                bodies[index]
            );
        }
        assert_eq!(envelope.segments[2].kind, SegmentKind::Error);
        assert!(
            bodies[2].contains("Invalid target: expected"),
            "{}",
            bodies[2]
        );

        // A write keeps requiring the explicit form.
        let refused = cairn_common::change_validation::validate_change_value(&serde_json::json!({
            "changes": [{"target": "docs/guide.md", "mode": "create", "payload": {"content": "x"}}],
            "commit_msg": "m"
        }));
        assert!(
            refused
                .iter()
                .any(|error| error.index == Some(0) && error.field == "target"),
            "{refused:?}"
        );
    }

    async fn seed_project_terminal(orch: &Orchestrator) {
        seed_project(orch).await;
        exec(
            orch,
            "INSERT INTO job_terminals
               (id, job_id, project_id, run_id, session_id, command, status, created_at, slug)
             VALUES ('term-rb', NULL, 'proj-rb', NULL, 'sess-rb', 'sleep 1', 'running', 1, 'ci')",
        )
        .await;
    }
    #[tokio::test]
    async fn live_terminal_ring_gap_and_transcript_views() {
        use cairn_core_base::execution_outputs::announce_in_terminal;
        use cairn_core_base::execution_outputs::{self, ExpiryBasis, NewCapture, TerminalLog};
        use cairn_core_base::services::testing::transcript_session_for_test;

        const URI: &str = "cairn://p/rb/terminal/ci";
        const HEAD: &str = "first-line\nsecond-line\nthird-line\nfourth-line\nfifth-line";
        let orch = seeded_orch().await;
        seed_project_terminal(&orch).await;
        transcript_session_for_test(&orch.pty_state, "sess-rb");
        let id = execution_outputs::attach(
            &orch.db.local,
            "term-rb",
            &NewCapture {
                owner: cairn_uri::OutputOwner::ProjectTerminal {
                    project: "rb".into(),
                    slug: "ci".into(),
                },
                slug: "ci".to_string(),
                job_id: None,
                project_id: "proj-rb".to_string(),
                basis: ExpiryBasis::Exit,
            },
        )
        .await
        .unwrap();
        let session = orch.pty_state.sessions.lock().unwrap()["sess-rb"].clone();
        *session
            .lock()
            .unwrap()
            .output_log
            .as_ref()
            .unwrap()
            .lock()
            .unwrap() = Some(TerminalLog::open(&id));

        assert!(announce_in_terminal(
            &orch.pty_state,
            &*orch.services.emitter,
            "sess-rb",
            &format!("{HEAD}\n")
        ));
        let small = read_batch_text(&orch, serde_json::json!([URI])).await;
        assert!(small.contains(&format!("]\n\n{HEAD}")), "{small}");
        assert!(!small.contains("not in the live buffer"), "{small}");

        let burst = "later-line\n".repeat(7_000);
        assert!(announce_in_terminal(
            &orch.pty_state,
            &*orch.services.emitter,
            "sess-rb",
            &burst
        ));
        let dropped = HEAD.len() + 1 + burst.len() - cairn_core_base::services::MAX_BUFFER_SIZE;
        for target in [URI.to_string(), format!("{URI}?new=true")] {
            let result = read_batch_text(&orch, serde_json::json!([target])).await;
            let banner = result
                .lines()
                .find(|line| line.starts_with("[terminal ci:"))
                .expect("terminal status banner");
            let gap = format!("{dropped} bytes of earlier output are not in the live buffer");
            assert!(banner.contains(&gap), "{banner}");
            assert!(banner.contains("?offset=0&limit=50"), "{banner}");
            assert!(!result.contains("first-line"), "{:.300}", result);
        }

        let first_page = read_batch_text(
            &orch,
            serde_json::json!([format!("{URI}?offset=0&limit=5")]),
        )
        .await;
        assert!(first_page.contains(HEAD), "{first_page}");
        assert!(!first_page.contains("later-line"), "{first_page}");
        let grep =
            read_batch_envelope(&orch, serde_json::json!([format!("{URI}?grep=first-line")])).await;
        assert_eq!(grep.segments[0].match_count, Some(1), "{}", grep.text);
    }

    // An exited terminal with a known multi-line retained buffer, so tail windows
    // and grep actually exercise the banner-peel boundary (a one-line running
    // terminal is too small for a tail to ever drop line 1).
    async fn seed_project_terminal_with_buffer(orch: &Orchestrator) {
        seed_project(orch).await;
        exec(
            orch,
            "INSERT INTO job_terminals
               (id, job_id, project_id, run_id, session_id, command, status, exit_code, created_at, exited_at, slug, output_tail)
             VALUES ('term-rb-buf', NULL, 'proj-rb', NULL, 'sess-rb-buf', 'print logs', 'exited', 0, 1, 9, 'logs',
               'alpha-1
beta-2
gamma-3
delta-4
epsilon-5
zeta-6
eta-7
theta-8
iota-9
kappa-10
lambda-11
mu-12
nu-13
xi-14
omicron-15
pi-16
rho-17
sigma-18
tau-19
upsilon-20
phi-21
chi-22
psi-23
omega-24')",
        )
        .await;
    }
    // The status banner survives grep and tail slices that would otherwise drop
    // line 1, and the banner itself is never counted as a grep match.
    #[tokio::test]
    async fn terminal_banner_survives_grep_and_tail() {
        let orch = seeded_orch().await;
        seed_project_terminal_with_buffer(&orch).await;

        // Tail window starts well past line 1, yet still leads with the banner
        // and shows the true tail (last line present, first line gone).
        let tail = read_batch_text(
            &orch,
            serde_json::json!(["cairn://p/RB/terminal/logs?offset=-5"]),
        )
        .await;
        assert!(tail.contains("omega-24"), "{tail}");
        assert!(!tail.contains("alpha-1"), "tail leaked the head: {tail}");

        // Grep that matches a buffer line still carries the banner.
        let grep = read_batch_text(
            &orch,
            serde_json::json!(["cairn://p/rb/terminal/logs?grep=sigma"]),
        )
        .await;
        assert!(grep.contains("sigma-18"), "{grep}");

        // The banner is not grep-matchable: a word that lives only in the banner
        // (`exited`) yields zero buffer matches, yet the banner is still shown.
        let envelope = read_batch_envelope(
            &orch,
            serde_json::json!(["cairn://p/rb/terminal/logs?grep=exited"]),
        )
        .await;
        assert_eq!(
            envelope.segments[0].match_count,
            Some(0),
            "{}",
            envelope.text
        );
    }
    #[tokio::test]
    async fn terminal_missing_slug_errors_with_existing_slugs() {
        let orch = seeded_orch().await;
        seed_project_terminal(&orch).await;
        let text = read_batch_text(&orch, serde_json::json!(["cairn://p/RB/terminal/nope"])).await;
        assert!(text.contains("ci"), "{text}");
    }
    #[tokio::test]
    async fn home_relative_node_terminal_read_routes_through_terminal_adapter() {
        let orch = seeded_orch().await;
        seed_home_run(&orch).await;
        exec(
            &orch,
            "INSERT INTO job_terminals
               (id, job_id, project_id, run_id, session_id, command, status, exit_code, created_at, exited_at, slug, output_tail)
             VALUES ('term-home-rb', 'job-rb', 'proj-rb', 'run-rb', 'sess-home-rb', 'printf ready', 'exited', 0, 1, 2, 'ci', 'ready')",
        )
        .await;

        let envelope = read_batch_envelope_for_run(
            &orch,
            serde_json::json!(["cairn:~/terminal/ci"]),
            Some("run-rb"),
        )
        .await;
        let text = &envelope.text;

        assert!(text.contains("ready"), "{text}");
    }
    async fn orch_with_config(config: &std::path::Path) -> Orchestrator {
        use cairn_core::internal::orchestrator::OrchestratorBuilder;
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::{LocalDb, SearchIndex};
        use std::sync::Arc;

        let local =
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
                .await
                .unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db = Arc::new(DbState::new(Arc::new(local), search));
        OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            config.to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build()
    }
    #[test]
    fn target_family_names_each_read_target_kind() {
        for (target, family) in [
            ("https://example.com/a.pdf", "web"),
            ("file:src/lib.rs?grep=x", "file"),
            ("src/lib.rs", "file"),
            ("cairn://search/web?q=a b", "search"),
            ("cairn://db?sql=select 1", "db"),
            ("cairn://mcp/axon/click", "mcp"),
            ("cairn:~/terminal/dev?new=true", "terminal"),
            ("cairn://p/cairn/1/1/builder/terminal/dev", "terminal"),
            ("cairn:~/browser?screenshot", "browser"),
            ("cairn:@/vcs/diff?commit=abc", "vcs"),
            ("cairn://search?q=x", "search"),
            ("cairn:@/search?q=x", "search"),
            ("cairn://p/cairn/8924", "cairn"),
            ("cairn:~/feed", "cairn"),
            ("ftp://example.com", "other"),
            // Names that collide with a family word classify by route.
            ("cairn://p/search/123", "cairn"),
            ("cairn://p/terminal/7", "cairn"),
            ("cairn://p/vcs/1/1/browser", "cairn"),
        ] {
            assert_eq!(target_family(target), family, "{target}");
        }
    }

    /// A read records one phase per target, in input order, named by family;
    /// outside an answer scope it records nothing.
    #[tokio::test]
    async fn compose_read_records_one_phase_per_target_in_order() {
        let orch = seeded_orch().await;
        // A request that speaks for no run is refused each of these targets
        // before any I/O, which still produces one segment per target.
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/".to_string(),
            run_id: None,
            tool: "read_batch".to_string(),
            payload: serde_json::json!({}),
            tool_use_id: None,
            origin: Some(cairn_common::protocol::DispatchOrigin::UnverifiedLocal),
            callback_id: None,
        };
        let options = ReadOptions {
            budget: view::ReadBudget::Whole,
            include_bodies: false,
            fence_ask: FenceAsk::Ask,
        };
        let paths = [
            "file:a.txt".to_string(),
            "https://example.com".to_string(),
            "ftp://x".to_string(),
        ];
        let (composed, timeline) = cairn_core::internal::callback::answer_timeline::scope(
            compose_read(&orch, &request, &paths, options),
        )
        .await;
        assert!(matches!(composed, Composed::Envelope(_)));
        let names: Vec<&str> = timeline.phases.iter().map(|(name, _)| *name).collect();
        assert_eq!(names, ["file", "web", "other"]);

        // Outside an answer scope, recording is a no-op.
        let unscoped = compose_read(&orch, &request, &paths, options).await;
        assert!(matches!(unscoped, Composed::Envelope(_)));
    }

    /// One target composed exactly as an agent's `read` composes it, returning
    /// its single segment's kind and final body.
    async fn compose_one(
        orch: &Orchestrator,
        worktree: &std::path::Path,
        run_id: Option<&str>,
        target: &str,
    ) -> (SegmentKind, String) {
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: worktree.display().to_string(),
            run_id: run_id.map(str::to_string),
            tool: "read_batch".to_string(),
            payload: serde_json::json!({}),
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };
        let options = ReadOptions {
            budget: view::ReadBudget::Context {
                byte_ceiling: cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES,
            },
            include_bodies: true,
            fence_ask: FenceAsk::Ask,
        };
        match compose_read(orch, &request, &[target.to_string()], options).await {
            Composed::Envelope(envelope) => (
                envelope.segments[0].kind,
                envelope.bodies.expect("bodies requested")[0].clone(),
            ),
            Composed::Suspended(message) => panic!("{target}: suspended: {message}"),
            Composed::Declined { reason, .. } => panic!("{target}: declined: {reason}"),
        }
    }
    /// A PDF in a deny-listed directory meets the same deny-read crossing a
    /// text file there does. The run here has no resolvable permission context,
    /// so the crossing reports that rather than prompting; what matters is that
    /// both reads stop at the same gate with the same answer, and neither
    /// returns the file's contents.
    #[tokio::test]
    async fn pdf_in_a_deny_listed_directory_meets_the_same_crossing_as_a_text_file() {
        let config = tempfile::tempdir().unwrap();
        let denied = tempfile::tempdir().unwrap();
        std::fs::write(
            config.path().join("settings.yaml"),
            format!("sandboxDenyRead:\n  - {}\n", denied.path().display()),
        )
        .unwrap();
        std::fs::write(denied.path().join("secret.txt"), "txt-secret\n").unwrap();
        std::fs::write(
            denied.path().join("secret.pdf"),
            crate::handlers::pdf::text_pdf("pdf-secret"),
        )
        .unwrap();
        let orch = orch_with_config(config.path()).await;
        let worktree = tempfile::tempdir().unwrap();

        let target = |name: &str| format!("file:{}", denied.path().join(name).display());
        let (txt_kind, txt_body) = compose_one(
            &orch,
            worktree.path(),
            Some("unknown-run"),
            &target("secret.txt"),
        )
        .await;
        let (pdf_kind, pdf_body) = compose_one(
            &orch,
            worktree.path(),
            Some("unknown-run"),
            &target("secret.pdf"),
        )
        .await;

        assert_eq!(txt_kind, SegmentKind::Error, "{txt_body}");
        assert_eq!(pdf_kind, SegmentKind::Error, "{pdf_body}");
        assert_eq!(
            pdf_body.replace("secret.pdf", "secret.X"),
            txt_body.replace("secret.txt", "secret.X"),
            "a PDF must meet the same crossing as a text file"
        );
        assert!(!pdf_body.contains("pdf-secret"), "{pdf_body}");
    }
    /// A worktree `x.pdf` that is a symlink to the operator credential is
    /// judged by the path it resolves to and refused, whether named logically
    /// or absolutely. The credential here is a real PDF, so a read that got as
    /// far as the bytes would have returned its text.
    #[cfg(unix)]
    #[tokio::test]
    async fn pdf_symlink_to_the_operator_credential_is_refused() {
        let config = tempfile::tempdir().unwrap();
        let credential =
            cairn_core::internal::authorization::protected::operator_credential_path(config.path());
        std::fs::write(
            &credential,
            crate::handlers::pdf::text_pdf("credential-bytes"),
        )
        .unwrap();
        let worktree = tempfile::tempdir().unwrap();
        let link = worktree.path().join("x.pdf");
        std::os::unix::fs::symlink(&credential, &link).unwrap();
        let orch = orch_with_config(config.path()).await;

        for target in ["file:x.pdf".to_string(), format!("file:{}", link.display())] {
            let (kind, body) = compose_one(&orch, worktree.path(), None, &target).await;
            assert_eq!(kind, SegmentKind::Error, "{target}: {body}");
            assert!(!body.contains("credential-bytes"), "{target}: {body}");
        }
    }
    /// An ordinary PDF in the worktree still reads as text, and greps over
    /// that text rather than the raw PDF bytes.
    #[tokio::test]
    async fn worktree_pdf_still_reads_and_greps_as_text() {
        let config = tempfile::tempdir().unwrap();
        let worktree = tempfile::tempdir().unwrap();
        std::fs::write(
            worktree.path().join("design.pdf"),
            crate::handlers::pdf::text_pdf("needle-design"),
        )
        .unwrap();
        let orch = orch_with_config(config.path()).await;

        let (kind, body) = compose_one(&orch, worktree.path(), None, "file:design.pdf").await;
        assert_eq!(kind, SegmentKind::File, "{body}");
        assert!(body.contains("needle-design"), "{body}");

        let (kind, body) = compose_one(
            &orch,
            worktree.path(),
            None,
            "file:design.pdf?grep=needle-design",
        )
        .await;
        assert_eq!(kind, SegmentKind::Grep, "{body}");
        assert!(body.contains(":needle-design"), "{body}");
    }
}
