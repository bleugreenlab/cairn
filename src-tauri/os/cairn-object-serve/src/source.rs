use std::path::{Path, PathBuf};

use cairn_codec::transfer::{
    BoundedPackError, BoundedPackSummary, CancelToken, PackLimits, ValidatedPackFile,
};

/// What a closure is built from. Every call is blocking and is made off the
/// async workers.
pub trait PackSource: Send + Sync {
    /// Those of `candidates` this source holds as commits; the rest are
    /// dropped, never an error.
    fn known_commits(&self, candidates: &[String]) -> Result<Vec<String>, String>;

    /// `want`'s direct parents as this source sees them: none for a root
    /// commit or one on the source's shallow boundary.
    fn parents(&self, want: &str) -> Result<Vec<String>, String>;

    /// The source's shallow commits `want`'s history reaches.
    fn shallow_boundary(&self, want: &str) -> Result<Vec<String>, String>;

    /// Build `want`'s closure less what `haves` reach as bounded packs,
    /// spooling under `spool`, handing each validated pack to `emit`, and
    /// stopping (reaping whatever it spawned) once `cancel` is set.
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

/// A Git repository directory, read with `git` and without any lock: the
/// runner's project stores and the mirror's own store.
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
