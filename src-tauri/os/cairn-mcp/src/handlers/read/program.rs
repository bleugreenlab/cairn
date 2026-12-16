//! Reads composed for a program rather than a model.
//!
//! A JavaScript cell's `read`/`readMany` lands in code that parses it, so it
//! takes the same targets through the same production as `read`
//! ([`super::batch::produce_targets`]): the same admission, URI resolution,
//! status projections, producer pagination and fence. What it does not take is
//! anything that exists to protect or account for a model's context: no
//! delivery-budget water-filling, no affordance blocks or session collapse,
//! no reminders, no opened-search bookkeeping and no per-target log line.
//!
//! In their place are explicit byte ceilings. A target whose content exceeds
//! [`ProgramReadLimits::target_bytes`], or that would carry the call past
//! [`ProgramReadLimits::total_bytes`], is a per-target error with no body: a
//! program is never handed part of a target as though it were the whole. The
//! producer's own page (`offset`/`limit`, a record page, a `grep` window) is
//! still a complete answer to what was asked, and its next page is
//! [`ProgramReadResult::continuation`].
//!
//! A program read never asks for permission. A target only a fence prompt
//! could open is refused before anything is recorded, naming the top-level
//! `read` as the way to ask; a suspension is never turned into content.

use cairn_common::read::{NaturalUnit, ReadSegment, SegmentKind, SegmentMeta};
use serde::Serialize;

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;

use super::{view, FenceAsk, Produced};

/// Bounds on what one program read may carry back into a program.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProgramReadLimits {
    /// Targets one call may name.
    pub max_targets: usize,
    /// Bytes one target's body may carry.
    pub target_bytes: usize,
    /// Bytes every body and error of the call may carry together.
    pub total_bytes: usize,
}

impl ProgramReadLimits {
    pub const DEFAULT: Self = Self {
        max_targets: 64,
        target_bytes: 1 << 20,
        total_bytes: 4 << 20,
    };
}

impl Default for ProgramReadLimits {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// One target's result, in the position its target had in the call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProgramReadResult {
    /// The target as the program named it.
    pub target: String,
    /// The address that was read, after home-relative resolution and any
    /// rename or alias carried it elsewhere.
    pub uri: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ProgramReadError>,
    /// The target that reads the next page, when the producer's page is not
    /// the last.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub continuation: Option<String>,
    pub unit: NaturalUnit,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_units: Option<usize>,
    pub shown_units: usize,
    pub offset: usize,
    /// What the read changed in the request to carry it out.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub adjustments: Vec<String>,
    /// What the producer says about how it reached the answer.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
    /// Stored image references the target produced, in order. Only an image
    /// Cairn stored is listed; its bytes never enter the program.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProgramReadError {
    pub code: ProgramReadErrorCode,
    pub message: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ProgramReadErrorCode {
    /// The target's own failure: missing, refused, malformed.
    Target,
    /// The target's body exceeds the per-target ceiling.
    TargetCeiling,
    /// The call's earlier results already spent the aggregate ceiling.
    AggregateCeiling,
    /// Only a fence permission could open the target, and a program read
    /// cannot ask for one. Nothing was recorded.
    PermissionRequired,
    /// Reading the target would start or change something (an MCP server, a
    /// browser session, a terminal cursor). It was not read.
    TopLevelOnly,
}

/// Why a program read answered nothing at all.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProgramReadRefusal {
    NoTargets,
    TooManyTargets {
        count: usize,
        max: usize,
    },
    /// A producer suspended on a permission despite the read never asking.
    /// Nothing after it was produced and nothing is returned as content.
    Suspended,
}

impl std::fmt::Display for ProgramReadRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoTargets => f.write_str("A program read names at least one target."),
            Self::TooManyTargets { count, max } => write!(
                f,
                "A program read names at most {max} targets; this one named {count}. Split it \
                 across calls."
            ),
            Self::Suspended => f.write_str(
                "A target in this program read is waiting on a permission, which a program \
                 cannot answer. Read it with the top-level `read` tool, which can ask.",
            ),
        }
    }
}

/// The longest error message one result carries. A producer's refusal can
/// echo its input; the program gets the start and end of it, marked.
const ERROR_MESSAGE_BYTES: usize = 8 * 1024;

/// Read `paths` for a program, in order, one result per target.
///
/// `request` is an already admitted request carrying the calling run's
/// identity: every target is authorized and resolved as that caller's own
/// `read` of it would be.
pub async fn compose_program_read(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    paths: &[String],
    limits: ProgramReadLimits,
) -> Result<Vec<ProgramReadResult>, ProgramReadRefusal> {
    if paths.is_empty() {
        return Err(ProgramReadRefusal::NoTargets);
    }
    if paths.len() > limits.max_targets {
        return Err(ProgramReadRefusal::TooManyTargets {
            count: paths.len(),
            max: limits.max_targets,
        });
    }
    let mut accountant = Accountant::new(paths, limits);
    super::batch::produce_targets(
        orch,
        request,
        paths,
        FenceAsk::DeclineEffects,
        |index, produced| accountant.take(index, produced),
    )
    .await;
    let (mut results, mut held) = accountant.finish()?;

    // Promotion stores each image in the project's content store, so only a
    // target whose content was accepted has its images stored.
    let mut segments: Vec<ReadSegment> = held
        .iter_mut()
        .map(|(_, images)| images_only(images))
        .collect();
    cairn_core::internal::durable_content::images::promote_read_images(
        orch,
        request,
        &mut segments,
    )
    .await;
    for ((index, _), segment) in held.into_iter().zip(segments) {
        results[index].images = segment
            .images
            .into_iter()
            .filter_map(|image| image.uri)
            .collect();
    }
    Ok(results)
}

fn images_only(images: &mut Vec<cairn_common::read::ImageBlock>) -> ReadSegment {
    ReadSegment {
        images: std::mem::take(images),
        ..ReadSegment::text(
            String::new(),
            SegmentMeta::new(
                "",
                SegmentKind::Image,
                NaturalUnit::Line,
                cairn_common::read::BodyFormat::Image,
            ),
        )
    }
}

/// Charges each target against the ceilings as it is produced, in input
/// order, so a refused target's content is dropped before the next one is
/// produced. What the call holds at any moment is what it has accepted (at
/// most [`ProgramReadLimits::total_bytes`]) plus the one target in hand.
struct Accountant<'a> {
    paths: &'a [String],
    limits: ProgramReadLimits,
    /// One slot per target; a slot still empty at the end was never produced.
    results: Vec<Option<ProgramReadResult>>,
    /// Each accepted target's images, held for promotion, by result index.
    held: Vec<(usize, Vec<cairn_common::read::ImageBlock>)>,
    spent: usize,
    /// The target that passed the aggregate ceiling; nothing after it is
    /// produced.
    exhausted_at: Option<usize>,
    suspended: bool,
}

impl<'a> Accountant<'a> {
    fn new(paths: &'a [String], limits: ProgramReadLimits) -> Self {
        Self {
            paths,
            limits,
            results: vec![None; paths.len()],
            held: Vec::new(),
            spent: 0,
            exhausted_at: None,
            suspended: false,
        }
    }

    fn refuse_effect(&mut self, index: usize, effect: &str) {
        let path = &self.paths[index];
        let message = format!(
            "Not read: {effect}, which a program read does not do. Read {path} with the \
             top-level `read` tool."
        );
        let error = self.charge(ProgramReadErrorCode::TopLevelOnly, message);
        self.results[index] = Some(errored(path, path, error));
    }

    fn take(&mut self, index: usize, produced: Produced) -> super::batch::Next {
        use super::batch::Next;
        let path = &self.paths[index];
        let mut segment = match produced {
            Produced::Segment(segment) => segment,
            Produced::Declined(reason) => {
                let message = format!(
                    "{reason}, which a program read cannot ask for. Nothing was requested; \
                     read this target with the top-level `read` tool, which can ask."
                );
                let error = self.charge(ProgramReadErrorCode::PermissionRequired, message);
                self.results[index] = Some(errored(path, path, error));
                return Next::Continue;
            }
            Produced::Effectful(effect) => {
                self.refuse_effect(index, &effect);
                return Next::Continue;
            }
            Produced::Suspended(_) => {
                self.suspended = true;
                return Next::Stop;
            }
        };
        if segment.meta.kind == SegmentKind::Error {
            let message = std::mem::take(&mut segment.body);
            let error = self.charge(ProgramReadErrorCode::Target, message);
            let mut result = errored(path, &segment.meta.uri, error);
            result.adjustments = segment.meta.adjustments;
            self.results[index] = Some(result);
            return Next::Continue;
        }
        // Image bytes never reach the program, but the call holds them until
        // promotion, so they count against the same ceilings.
        let bytes = segment.body.len()
            + segment.history.as_deref().map_or(0, str::len)
            + segment
                .images
                .iter()
                .map(|image| image.data.len())
                .sum::<usize>();
        let limits = self.limits;
        let refusal = if bytes > limits.target_bytes {
            Some((
                ProgramReadErrorCode::TargetCeiling,
                format!(
                    "{} carries {bytes} bytes, over a program read's {}-byte ceiling for one \
                     target. Read part of it: a page with `offset`/`limit`, or a `grep`.",
                    segment.meta.uri, limits.target_bytes
                ),
            ))
        } else if bytes > limits.total_bytes.saturating_sub(self.spent) {
            self.exhausted_at = Some(index);
            Some((
                ProgramReadErrorCode::AggregateCeiling,
                format!(
                    "{} carries {bytes} bytes, which with the {} bytes before it passes this \
                     call's {}-byte ceiling. Read this target and the ones after it in another \
                     call.",
                    segment.meta.uri, self.spent, limits.total_bytes
                ),
            ))
        } else {
            None
        };
        if let Some((code, message)) = refusal {
            let error = self.charge(code, message);
            let mut result = errored(path, &segment.meta.uri, error);
            fill_from_meta(&mut result, &segment.meta);
            self.results[index] = Some(result);
            return if self.exhausted_at.is_some() {
                Next::Stop
            } else {
                Next::Continue
            };
        }
        self.spent += bytes;
        // The whole-read renderer cuts nothing; it is asked only for the page
        // metadata (the continuation above all) a reader's read would carry,
        // from the segment with its body intact and without its image bytes.
        let meta = view::assemble(
            vec![ReadSegment {
                body: segment.body.clone(),
                affordance: None,
                images: Vec::new(),
                history: segment.history.clone(),
                meta: segment.meta.clone(),
            }],
            view::ReadBudget::Whole,
            &cairn_core::token_meters::CLAUDE_TOKEN_METER,
        )
        .segments
        .pop()
        .unwrap_or_else(|| segment.meta.clone());
        let mut body = std::mem::take(&mut segment.body);
        if let Some(history) = segment.history.take().filter(|h| !h.is_empty()) {
            body.push_str("\n\n");
            body.push_str(&history);
        }
        let mut result = errored(path, &meta.uri, None);
        fill_from_meta(&mut result, &meta);
        result.body = Some(body);
        self.results[index] = Some(result);
        if !segment.images.is_empty() {
            self.held.push((index, segment.images));
        }
        Next::Continue
    }

    /// One result per target, the targets after an exhausted ceiling refused
    /// unread. A suspension anywhere answers nothing.
    #[allow(clippy::type_complexity)]
    fn finish(
        mut self,
    ) -> Result<
        (
            Vec<ProgramReadResult>,
            Vec<(usize, Vec<cairn_common::read::ImageBlock>)>,
        ),
        ProgramReadRefusal,
    > {
        if self.suspended {
            return Err(ProgramReadRefusal::Suspended);
        }
        let first = self.exhausted_at.map_or(0, |at| at + 1);
        let paths = self.paths;
        let mut results = Vec::with_capacity(paths.len());
        for (index, slot) in std::mem::take(&mut self.results).into_iter().enumerate() {
            let result = match slot {
                Some(result) => result,
                None => {
                    let message = format!(
                        "Not read: target {first} passed this call's {}-byte ceiling. Read \
                         this target and the ones after it in another call.",
                        self.limits.total_bytes
                    );
                    let error = self.charge(ProgramReadErrorCode::AggregateCeiling, message);
                    errored(&paths[index], &paths[index], error)
                }
            };
            results.push(result);
        }
        Ok((results, self.held))
    }

    fn charge(&mut self, code: ProgramReadErrorCode, message: String) -> Option<ProgramReadError> {
        charge(&mut self.spent, code, message)
    }
}

/// An error charged against the aggregate ceiling, cut to
/// [`ERROR_MESSAGE_BYTES`] with a visible marker. Errors are short and always
/// delivered, so the aggregate may run past its ceiling by error text alone,
/// never by content.
fn charge(
    spent: &mut usize,
    code: ProgramReadErrorCode,
    message: String,
) -> Option<ProgramReadError> {
    let message = cairn_common::read::elide_tail_biased(&message, ERROR_MESSAGE_BYTES);
    *spent += message.len();
    Some(ProgramReadError { code, message })
}

fn errored(target: &str, uri: &str, error: Option<ProgramReadError>) -> ProgramReadResult {
    ProgramReadResult {
        target: target.to_string(),
        uri: uri.to_string(),
        body: None,
        error,
        continuation: None,
        unit: NaturalUnit::Line,
        total_units: None,
        shown_units: 0,
        offset: 0,
        adjustments: Vec::new(),
        notes: Vec::new(),
        images: Vec::new(),
    }
}

fn fill_from_meta(result: &mut ProgramReadResult, meta: &SegmentMeta) {
    result.uri = meta.uri.clone();
    result.unit = meta.natural_unit;
    result.total_units = meta.total_units;
    result.shown_units = meta.shown_units;
    result.offset = meta.offset;
    result.adjustments = meta.adjustments.clone();
    result.notes = meta.notes.clone();
    if result.error.is_none() {
        result.continuation = meta.continuation.clone();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::read::batch::testing::seeded_orch;

    fn request(cwd: &std::path::Path) -> McpCallbackRequest {
        McpCallbackRequest {
            cwd: cwd.display().to_string(),
            tool: "read_batch".to_string(),
            payload: serde_json::json!({}),
            ..Default::default()
        }
    }

    fn paths(targets: &[&str]) -> Vec<String> {
        targets.iter().map(|target| (*target).to_string()).collect()
    }

    /// A program gets every target in order, a body past any model delivery
    /// limit whole, per-target errors in place, and the producer's own
    /// pagination as a continuation.
    #[tokio::test]
    async fn results_are_ordered_whole_and_keep_producer_pagination() {
        let orch = seeded_orch().await;
        let worktree = tempfile::tempdir().unwrap();
        let long = format!("{}SENTINEL-END", "x".repeat(300_000));
        std::fs::write(worktree.path().join("long.log"), &long).unwrap();
        let lines: String = (1..=40).map(|i| format!("line {i}\n")).collect();
        std::fs::write(worktree.path().join("lines.rs"), lines).unwrap();

        let results = compose_program_read(
            &orch,
            &request(worktree.path()),
            &paths(&[
                "file:long.log",
                "file:missing.rs",
                "file:lines.rs?offset=2&limit=3",
            ]),
            ProgramReadLimits::DEFAULT,
        )
        .await
        .unwrap();

        assert_eq!(results.len(), 3);
        let long = &results[0];
        assert_eq!(long.target, "file:long.log");
        assert!(long.error.is_none(), "{long:?}");
        assert!(long.body.as_deref().unwrap().contains("SENTINEL-END"));
        assert_eq!(long.continuation, None);

        let missing = &results[1];
        assert!(missing.body.is_none());
        assert_eq!(
            missing.error.as_ref().unwrap().code,
            ProgramReadErrorCode::Target
        );

        let page = &results[2];
        assert!(page.error.is_none(), "{page:?}");
        assert!(page.body.as_deref().unwrap().contains("line 3"));
        assert!(!page.body.as_deref().unwrap().contains("line 6"));
        assert_eq!(page.total_units, Some(40));
        assert_eq!((page.offset, page.shown_units), (2, 3));
        assert!(
            page.continuation
                .as_deref()
                .is_some_and(|next| next.starts_with("file:lines.rs?") && next.contains("offset=5")),
            "{page:?}"
        );

        // The serialized form is what a program receives.
        let json = serde_json::to_value(&results[1]).unwrap();
        assert_eq!(json["error"]["code"], "target");
        assert!(json.get("body").is_none());
    }

    /// A target over the per-target ceiling, and every target from the one
    /// that would pass the aggregate ceiling, is an error with no body.
    #[tokio::test]
    async fn ceilings_are_visible_errors_never_partial_bodies() {
        let orch = seeded_orch().await;
        let worktree = tempfile::tempdir().unwrap();
        for (name, size) in [
            ("a", 300),
            ("big", 5_000),
            ("b", 300),
            ("c", 300),
            ("d", 10),
        ] {
            std::fs::write(worktree.path().join(name), "y".repeat(size)).unwrap();
        }
        let limits = ProgramReadLimits {
            max_targets: 8,
            target_bytes: 1_000,
            // `a`, the refusal of `big`, and `b` fit; `c` would pass it.
            total_bytes: 900,
        };
        let results = compose_program_read(
            &orch,
            &request(worktree.path()),
            &paths(&["file:a", "file:big", "file:b", "file:c", "file:d"]),
            limits,
        )
        .await
        .unwrap();
        let codes: Vec<_> = results
            .iter()
            .map(|result| result.error.as_ref().map(|error| error.code))
            .collect();
        assert_eq!(
            codes,
            [
                None,
                Some(ProgramReadErrorCode::TargetCeiling),
                None,
                Some(ProgramReadErrorCode::AggregateCeiling),
                // A later target that would fit is still not read: the call
                // stops delivering at the first target past the ceiling.
                Some(ProgramReadErrorCode::AggregateCeiling),
            ]
        );
        for result in &results[1..] {
            if result.error.is_some() {
                assert!(result.body.is_none(), "{result:?}");
                assert!(result.continuation.is_none(), "{result:?}");
            }
        }
        assert!(results[1]
            .error
            .as_ref()
            .unwrap()
            .message
            .contains("offset"));
    }

    /// Reads that would start or change something are refused in place,
    /// before production, and everything around them is still read.
    #[tokio::test]
    async fn effectful_targets_are_refused_before_production() {
        for target in [
            "cairn://mcp",
            "cairn://mcp/axon",
            "cairn:~/browser?screenshot",
            "cairn://p/rb/browser/default",
            "cairn:~/terminal/dev?new=true",
        ] {
            assert!(
                super::super::batch::program_read_effect(target).is_some(),
                "{target}"
            );
        }
        for target in ["cairn:~/terminal/dev", "cairn://p/rb/1", "file:a.rs"] {
            assert!(
                super::super::batch::program_read_effect(target).is_none(),
                "{target}"
            );
        }

        let orch = seeded_orch().await;
        let worktree = tempfile::tempdir().unwrap();
        std::fs::write(worktree.path().join("a"), "alpha").unwrap();
        let results = compose_program_read(
            &orch,
            &request(worktree.path()),
            &paths(&["cairn://mcp/axon", "file:a"]),
            ProgramReadLimits::DEFAULT,
        )
        .await
        .unwrap();
        let error = results[0].error.as_ref().unwrap();
        assert_eq!(error.code, ProgramReadErrorCode::TopLevelOnly);
        assert!(error.message.contains("top-level `read`"), "{error:?}");
        assert!(results[1].body.as_deref().unwrap().contains("alpha"));
    }

    #[tokio::test]
    async fn an_empty_or_oversized_call_is_refused_whole() {
        let orch = seeded_orch().await;
        let worktree = tempfile::tempdir().unwrap();
        let request = request(worktree.path());
        assert_eq!(
            compose_program_read(&orch, &request, &[], ProgramReadLimits::DEFAULT).await,
            Err(ProgramReadRefusal::NoTargets)
        );
        let many = vec!["file:a".to_string(); 3];
        let limits = ProgramReadLimits {
            max_targets: 2,
            ..ProgramReadLimits::DEFAULT
        };
        assert_eq!(
            compose_program_read(&orch, &request, &many, limits).await,
            Err(ProgramReadRefusal::TooManyTargets { count: 3, max: 2 })
        );
    }

    /// A target only a prompt could open is refused in place, naming the
    /// top-level read; a suspension anywhere refuses the whole call so no
    /// pending permission reads as an answer.
    #[test]
    fn a_permission_is_refused_in_place_and_a_suspension_answers_nothing() {
        let file = |uri: &str| {
            Produced::Segment(ReadSegment::text(
                "ok",
                SegmentMeta::new(
                    uri,
                    SegmentKind::File,
                    NaturalUnit::Line,
                    cairn_common::read::BodyFormat::Text,
                ),
            ))
        };
        let targets = paths(&["file:/denied", "file:ok"]);
        let mut accountant = Accountant::new(&targets, ProgramReadLimits::DEFAULT);
        let declined = Produced::Declined("reading /denied would need a fence permission".into());
        assert!(matches!(
            accountant.take(0, declined),
            super::super::batch::Next::Continue
        ));
        accountant.take(1, file("file:ok"));
        let (results, _) = accountant.finish().unwrap();
        let error = results[0].error.as_ref().unwrap();
        assert_eq!(error.code, ProgramReadErrorCode::PermissionRequired);
        assert!(error.message.contains("top-level `read`"), "{error:?}");
        assert!(results[0].body.is_none());
        assert_eq!(results[1].body.as_deref(), Some("ok"));

        // A suspension stops production and answers nothing.
        let mut accountant = Accountant::new(&targets, ProgramReadLimits::DEFAULT);
        accountant.take(0, file("file:ok"));
        assert!(matches!(
            accountant.take(1, Produced::Suspended("pending".into())),
            super::super::batch::Next::Stop
        ));
        assert_eq!(
            accountant.finish().err(),
            Some(ProgramReadRefusal::Suspended)
        );
    }
}
