use std::path::PathBuf;

use cairn_models::interface::session::SessionError;
use cairn_models::session::one_shot::OneShotError;

use super::{CompletionError, CompletionRequest};

const CLI_ONE_SHOT_MIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

#[doc(hidden)]
pub fn one_shot_timeout(request: &CompletionRequest) -> std::time::Duration {
    request.timeout.max(CLI_ONE_SHOT_MIN_TIMEOUT)
}

const TOOL_FREE_INSTRUCTIONS: &str =
    "Answer the user's message directly and completely. You have no tools.";

// WHY: The CLI needs a working directory but must not inherit repository context.
#[doc(hidden)]
pub struct ScratchGuard(PathBuf);

impl ScratchGuard {
    #[doc(hidden)]
    pub fn path(&self) -> String {
        self.0.to_string_lossy().into_owned()
    }
}

impl Drop for ScratchGuard {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            log::debug!("response scratch {} not removed: {error}", self.0.display());
        }
    }
}

#[doc(hidden)]
pub fn response_scratch_dir() -> Result<ScratchGuard, CompletionError> {
    let dir = cairn_common::scratch::scratch_root()
        .join(crate::scratch::RESPONSE_SCRATCH_DIR)
        .join(uuid::Uuid::new_v4().to_string());
    std::fs::create_dir_all(&dir).map_err(|error| {
        CompletionError::Upstream(format!(
            "could not create a response working directory: {error}"
        ))
    })?;
    Ok(ScratchGuard(dir))
}

pub(crate) fn instructions(request: &CompletionRequest) -> String {
    request
        .system
        .clone()
        .filter(|system| !system.trim().is_empty())
        .unwrap_or_else(|| TOOL_FREE_INSTRUCTIONS.to_string())
}

pub(crate) fn map_open_error(error: SessionError) -> CompletionError {
    CompletionError::Upstream(error.to_string())
}

pub(crate) fn map_one_shot_error(error: OneShotError) -> CompletionError {
    match error {
        OneShotError::Timeout => CompletionError::Timeout,
        OneShotError::Failed(text) => CompletionError::Upstream(text),
        OneShotError::Protocol(text) => CompletionError::InvalidResponse(text),
    }
}
