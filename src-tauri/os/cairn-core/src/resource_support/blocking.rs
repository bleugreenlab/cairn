//! Blocking appends: the change items whose call waits on what they start.

use crate::callback::types::{ChangeItem, ChangeMode};
use crate::models::question::QuestionAnswer;
use crate::resource_support::values::QuestionsOutcome;
use cairn_common::protocol::CallbackResponse;
use serde::{Deserialize, Serialize};

pub use cairn_common::blocking_append::BlockingKind;

/// Classify a change item as a blocking append, if it is one: the one
/// classifier senders and the answer bound use too
/// ([`cairn_common::blocking_append`]), so which appends block has a single
/// answer.
pub fn blocking_append_kind(item: &ChangeItem) -> Option<BlockingKind> {
    cairn_common::blocking_append::blocking_append_kind(
        &item.target,
        item.mode == ChangeMode::Append,
        item.payload.as_ref(),
    )
}

/// Validate the blocking-append group within a single change call.
///
/// At most one blocking group is allowed: any number of task appends (run as a
/// batch) OR a single question append. Mixing the two, or multiple question
/// appends, is rejected so the suspend/resume contract stays unambiguous.
pub fn validate_blocking_group(
    changes: &[ChangeItem],
    indices: &[usize],
) -> Result<Option<BlockingKind>, String> {
    if indices.is_empty() {
        return Ok(None);
    }
    let mut tasks = 0usize;
    let mut calls = 0usize;
    let mut questions = 0usize;
    let mut requests = 0usize;
    for &i in indices {
        match blocking_append_kind(&changes[i]) {
            Some(BlockingKind::Tasks) => tasks += 1,
            Some(BlockingKind::Calls) => calls += 1,
            Some(BlockingKind::Questions) => questions += 1,
            Some(BlockingKind::Requests) => requests += 1,
            None => {}
        }
    }
    let categories =
        (tasks > 0) as u8 + (calls > 0) as u8 + (questions > 0) as u8 + (requests > 0) as u8;
    if categories > 1 {
        return Err(
            "Cannot mix task, call, question, and waiting request appends in a single change call: one call waits on one kind. Send each kind as its own write. Nothing was applied."
                .to_string(),
        );
    }
    if questions > 1 {
        return Err("Only one questions append is supported per change call: put every question in one append's `questions` array, or send each append as its own write. Nothing was applied.".to_string());
    }
    if requests > 1 {
        return Err(
            "Only one waiting request filing is supported per change call; file the others with wait:false"
                .to_string(),
        );
    }
    Ok(Some(if tasks > 0 {
        BlockingKind::Tasks
    } else if calls > 0 {
        BlockingKind::Calls
    } else if requests > 0 {
        BlockingKind::Requests
    } else {
        BlockingKind::Questions
    }))
}

/// The host-owned marker for output that is not an ordinary resource mutation.
/// Keep the body opaque: task output can itself contain change-report JSON.
#[derive(Debug, Serialize, Deserialize)]
pub struct BlockingResult {
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_uri: Option<String>,
    /// A question's answers keyed by question index, beside the rendered
    /// `text`, so a caller reads each answer without parsing the rendering.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answers: Option<Vec<QuestionAnswer>>,
}

impl From<String> for BlockingResult {
    fn from(text: String) -> Self {
        Self {
            text,
            artifact_uri: None,
            answers: None,
        }
    }
}

impl From<CallbackResponse> for BlockingResult {
    fn from(response: CallbackResponse) -> Self {
        Self {
            text: response.result,
            artifact_uri: response.artifact_uri,
            answers: None,
        }
    }
}

impl From<QuestionsOutcome> for BlockingResult {
    fn from(outcome: QuestionsOutcome) -> Self {
        Self {
            text: outcome.text,
            artifact_uri: outcome.uri,
            answers: outcome.answers,
        }
    }
}

/// A blocking append that created something the write report should list.
#[derive(Debug)]
pub struct BlockingApplied {
    pub index: usize,
    pub summary: String,
    pub data: serde_json::Value,
}

/// What a blocking group did, per change index.
///
/// The blocking text stays opaque payload. A task append that created a child
/// is an applied change and one that created nothing is a failure, so neither
/// has to be read out of that text.
#[derive(Debug, Default)]
pub struct BlockingGroupOutcome {
    pub blocking: Option<BlockingResult>,
    pub applied: Vec<BlockingApplied>,
    pub failures: Vec<(usize, String)>,
}

impl BlockingGroupOutcome {
    pub fn refuse_all(indices: &[usize], error: impl Into<String>) -> Self {
        let error = error.into();
        Self {
            failures: indices
                .iter()
                .map(|&index| (index, error.clone()))
                .collect(),
            ..Default::default()
        }
    }
}

impl From<BlockingResult> for BlockingGroupOutcome {
    fn from(blocking: BlockingResult) -> Self {
        Self {
            blocking: Some(blocking),
            ..Default::default()
        }
    }
}

impl From<String> for BlockingGroupOutcome {
    fn from(text: String) -> Self {
        BlockingResult::from(text).into()
    }
}

impl From<CallbackResponse> for BlockingGroupOutcome {
    fn from(response: CallbackResponse) -> Self {
        BlockingResult::from(response).into()
    }
}
