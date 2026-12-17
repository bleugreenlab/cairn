use std::fmt;

use jj_lib::backend::CommitId;
use jj_lib::index::{Index, IndexError};
use jj_lib::object_id::ObjectId as _;

#[derive(Debug)]
pub(crate) enum AncestryError {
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
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::NotIndexed(_) => None,
            Self::Index(error) => error.source(),
        }
    }
}

pub(crate) trait CheckedAncestry {
    fn checked_is_ancestor(
        &self,
        ancestor: &CommitId,
        descendant: &CommitId,
    ) -> Result<bool, AncestryError>;

    fn checked_common_ancestors(
        &self,
        set1: &[CommitId],
        set2: &[CommitId],
    ) -> Result<Vec<CommitId>, AncestryError>;
}

impl<I: Index + ?Sized> CheckedAncestry for I {
    #[allow(
        clippy::disallowed_methods,
        reason = "ids checked against the index by require_indexed first"
    )]
    fn checked_is_ancestor(
        &self,
        ancestor: &CommitId,
        descendant: &CommitId,
    ) -> Result<bool, AncestryError> {
        require_indexed(self, [descendant, ancestor])?;
        self.is_ancestor(ancestor, descendant)
            .map_err(AncestryError::Index)
    }

    #[allow(
        clippy::disallowed_methods,
        reason = "ids checked against the index by require_indexed first"
    )]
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
