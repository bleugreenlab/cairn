use std::path::PathBuf;

use cairn_models::interface::session::SessionError;
use cairn_models::session::one_shot::OneShotError;

use super::{CompletionError, CompletionRequest};

const CLI_ONE_SHOT_MIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

pub(crate) fn one_shot_timeout(request: &CompletionRequest) -> std::time::Duration {
    request.timeout.max(CLI_ONE_SHOT_MIN_TIMEOUT)
}

const TOOL_FREE_INSTRUCTIONS: &str =
    "Answer the user's message directly and completely. You have no tools.";

// WHY: The CLI needs a working directory but must not inherit repository context.
pub(crate) struct ScratchGuard(PathBuf);

impl ScratchGuard {
    pub(crate) fn path(&self) -> String {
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

pub(crate) fn response_scratch_dir() -> Result<ScratchGuard, CompletionError> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cli_one_shot_gets_at_least_the_floor() {
        use std::time::Duration;
        let request = |secs| CompletionRequest {
            system: None,
            messages: Vec::new(),
            model: "m".into(),
            project_id: None,
            options: Default::default(),
            output_schema: None,
            timeout: Duration::from_secs(secs),
            requirements: Default::default(),
            segments: Vec::new(),
            segment_codec: None,
            segment_frame: None,
        };
        assert_eq!(one_shot_timeout(&request(90)), Duration::from_secs(90));
    }

    #[test]
    fn a_scratch_directory_is_removed_when_dropped() {
        let guard = response_scratch_dir().unwrap();
        let path = PathBuf::from(guard.path());
        assert!(path.is_dir());
        drop(guard);
        assert!(!path.exists());
    }
}
