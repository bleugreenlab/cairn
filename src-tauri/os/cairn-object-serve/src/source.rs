use std::path::{Path, PathBuf};

use cairn_codec::transfer::{
    BoundedPackError, BoundedPackSummary, CancelToken, PackLimits, ValidatedPackFile,
};

pub trait PackSource: Send + Sync {
    fn known_commits(&self, candidates: &[String]) -> Result<Vec<String>, String>;

    fn parents(&self, want: &str) -> Result<Vec<String>, String>;

    fn shallow_boundary(&self, want: &str) -> Result<Vec<String>, String>;

    fn build_bounded_packs(
        &self,
        want: &str,
        haves: &[String],
        limits: PackLimits,
        spool: &Path,
        cancel: &CancelToken,
        emit: &mut dyn FnMut(ValidatedPackFile) -> Result<(), String>,
    ) -> Result<BoundedPackSummary, BoundedPackError>;
}

pub struct GitDirPackSource {
    pub repository: PathBuf,
}

impl GitDirPackSource {
    pub fn new(repository: impl Into<PathBuf>) -> Self {
        Self {
            repository: repository.into(),
        }
    }
}

impl PackSource for GitDirPackSource {
    fn known_commits(&self, candidates: &[String]) -> Result<Vec<String>, String> {
        cairn_codec::transfer::known_commits(&self.repository, candidates)
    }

    fn parents(&self, want: &str) -> Result<Vec<String>, String> {
        cairn_codec::transfer::commit_parents(&self.repository, want)
    }

    fn shallow_boundary(&self, want: &str) -> Result<Vec<String>, String> {
        cairn_codec::transfer::shallow_boundary(&self.repository, want)
    }

    fn build_bounded_packs(
        &self,
        want: &str,
        haves: &[String],
        limits: PackLimits,
        spool: &Path,
        cancel: &CancelToken,
        emit: &mut dyn FnMut(ValidatedPackFile) -> Result<(), String>,
    ) -> Result<BoundedPackSummary, BoundedPackError> {
        cairn_codec::transfer::build_bounded_packs(
            &self.repository,
            &[want.to_owned()],
            haves,
            limits,
            spool,
            cancel,
            emit,
        )
    }
}
