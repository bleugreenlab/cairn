//! InTree commit adapters retain the object store chosen by each caller.
//! Workspace resolution uses an already pinned snapshot and never calls these.
use std::path::{Path, PathBuf};

use cairn_config::project_source::TreeReader;

pub struct ObjectRepoTree {
    pub repo: PathBuf,
}

impl TreeReader for ObjectRepoTree {
    fn file_at(&self, commit: &str, rel_path: &str) -> Result<Option<Vec<u8>>, String> {
        cairn_core_base::git::file_at_commit(self.repo.clone(), commit.to_string(), rel_path)
    }
}

pub struct JjStoreTree<'a> {
    pub jj: &'a cairn_core_base::jj::JjEnv,
    pub store: &'a Path,
}

impl TreeReader for JjStoreTree<'_> {
    fn file_at(&self, commit: &str, rel_path: &str) -> Result<Option<Vec<u8>>, String> {
        cairn_core_base::jj::text_at_revision(self.jj, self.store, commit, rel_path)
            .map(|text| text.map(String::into_bytes))
    }
}
