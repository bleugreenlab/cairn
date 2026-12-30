use cairn_common::read::{NaturalUnit, ReadSegment, SegmentKind, SegmentMeta};
use serde::Serialize;

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;

use super::{view, FenceAsk, Produced};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProgramReadLimits {
    pub max_targets: usize,
    pub target_bytes: usize,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProgramReadResult {
    pub target: String,
    pub uri: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ProgramReadError>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub continuation: Option<String>,
    pub unit: NaturalUnit,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_units: Option<usize>,
    pub shown_units: usize,
    pub offset: usize,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub adjustments: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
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
    Target,
    TargetCeiling,
    AggregateCeiling,
    PermissionRequired,
    TopLevelOnly,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProgramReadRefusal {
    NoTargets,
    TooManyTargets { count: usize, max: usize },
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

const ERROR_MESSAGE_BYTES: usize = 8 * 1024;

pub async fn compose_program_read(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    paths: &[String],
    limits: ProgramReadLimits,
) -> Result<Vec<ProgramReadResult>, ProgramReadRefusal> {
    compose_program_read_capturing(orch, request, paths, limits, None).await
}

pub(crate) async fn compose_program_read_view(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    path: String,
    limits: ProgramReadLimits,
    capture: bool,
) -> Result<(Option<ProgramReadResult>, Option<(String, String)>), ProgramReadRefusal> {
    let mut raw = super::file::RawFileCapture {
        max_bytes: limits.target_bytes.min(limits.total_bytes),
        file: None,
    };
    let record =
        compose_program_read_capturing(orch, request, &[path], limits, capture.then_some(&mut raw))
            .await?
            .pop();
    Ok((record, raw.file))
}

async fn compose_program_read_capturing(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    paths: &[String],
    limits: ProgramReadLimits,
    raw: Option<&mut super::file::RawFileCapture>,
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
        raw,
        |index, produced| accountant.take(index, produced),
    )
    .await;
    let (mut results, mut held) = accountant.finish()?;

    let mut segments: Vec<ReadSegment> = held
        .iter_mut()
        .map(|(_, images)| images_only(images))
        .collect();
    cairn_core_base::durable_content::images::promote_read_images(&orch.db, request, &mut segments)
        .await;
    for ((index, _), segment) in held.into_iter().zip(segments) {
        let region = crate::image_delivery::region_of(&paths[index]);
        results[index].images = segment
            .images
            .into_iter()
            .filter_map(|image| image.uri)
            .map(|uri| match region {
                Some(region) => crate::image_delivery::region_address(&uri, region),
                None => uri,
            })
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

struct Accountant<'a> {
    paths: &'a [String],
    limits: ProgramReadLimits,
    results: Vec<Option<ProgramReadResult>>,
    held: Vec<(usize, Vec<cairn_common::read::ImageBlock>)>,
    spent: usize,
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

        let json = serde_json::to_value(&results[1]).unwrap();
        assert_eq!(json["error"]["code"], "target");
        assert!(json.get("body").is_none());
    }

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
