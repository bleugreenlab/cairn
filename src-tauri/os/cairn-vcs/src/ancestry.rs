//! The one door to jj's index ancestry queries.
//!
//! jj-lib's default index unwraps each commit's position, so
//! `Index::is_ancestor` and `Index::common_ancestors` panic when handed a commit
//! id the index does not hold rather than returning an error. Such an id is
//! ordinary, not corrupt: a commit present in the backing Git repository is
//! readable through `Store::get_commit` (jj records its metadata on the spot and
//! logs "unimported Git commit found") well before any import adds it to the
//! index. Every ancestry query in this crate goes through [`CheckedAncestry`],
//! which checks each id first and answers [`AncestryError::NotIndexed`] for one
//! the index lacks. The crate's `clippy.toml` refuses the unchecked methods, so
//! a new call site cannot skip the check.

use std::fmt;

use jj_lib::backend::CommitId;
use jj_lib::index::{Index, IndexError};
use jj_lib::object_id::ObjectId as _;

#[derive(Debug)]
pub(crate) enum AncestryError {
    /// The index does not hold this commit (yet): it has not been imported
    /// into the repository view the question was asked of. Nothing about its
    /// ancestry is known; a later import makes the question answerable.
    NotIndexed(CommitId),
    Index(IndexError),
}

impl fmt::Display for AncestryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotIndexed(id) => write!(
                f,
                "commit {} is not in the store's index; it has not been imported yet",
                id.hex()
            ),
            Self::Index(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for AncestryError {
    /// An index error renders as itself, so its own cause comes next.
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::NotIndexed(_) => None,
            Self::Index(error) => error.source(),
        }
    }
}

/// Ancestry queries that check every id against the index before asking it.
pub(crate) trait CheckedAncestry {
    /// Whether `ancestor` is `descendant` or one of its ancestors. The
    /// descendant is checked first, so when neither is indexed the error names
    /// the descendant.
    fn checked_is_ancestor(
        &self,
        ancestor: &CommitId,
        descendant: &CommitId,
    ) -> Result<bool, AncestryError>;

    /// The heads of the commits that are ancestors of both sets.
    fn checked_common_ancestors(
        &self,
        set1: &[CommitId],
        set2: &[CommitId],
    ) -> Result<Vec<CommitId>, AncestryError>;
}

impl<I: Index + ?Sized> CheckedAncestry for I {
    #[allow(clippy::disallowed_methods)]
    fn checked_is_ancestor(
        &self,
        ancestor: &CommitId,
        descendant: &CommitId,
    ) -> Result<bool, AncestryError> {
        require_indexed(self, [descendant, ancestor])?;
        self.is_ancestor(ancestor, descendant)
            .map_err(AncestryError::Index)
    }

    #[allow(clippy::disallowed_methods)]
    fn checked_common_ancestors(
        &self,
        set1: &[CommitId],
        set2: &[CommitId],
    ) -> Result<Vec<CommitId>, AncestryError> {
        require_indexed(self, set1.iter().chain(set2))?;
        self.common_ancestors(set1, set2)
            .map_err(AncestryError::Index)
    }
}

fn require_indexed<'a, I: Index + ?Sized>(
    index: &I,
    ids: impl IntoIterator<Item = &'a CommitId>,
) -> Result<(), AncestryError> {
    for id in ids {
        if !index.has_id(id).map_err(AncestryError::Index)? {
            return Err(AncestryError::NotIndexed(id.clone()));
        }
    }
    Ok(())
}
