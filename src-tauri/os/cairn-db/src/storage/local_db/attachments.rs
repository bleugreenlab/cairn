use std::sync::atomic::Ordering;
use std::sync::Arc;

use tokio::sync::{watch, OwnedRwLockReadGuard, OwnedRwLockWriteGuard};

use crate::storage::content_store::ContentStore;
use crate::storage::DbResult;

use super::LocalDb;

impl LocalDb {
    pub fn archived_file_renderer(
        &self,
    ) -> Option<&'static dyn crate::storage::render::ArchivedFileRenderer> {
        self.archived_file_renderer.get().copied()
    }

    pub fn set_archived_file_renderer(
        &self,
        renderer: &'static dyn crate::storage::render::ArchivedFileRenderer,
    ) {
        assert!(
            self.archived_file_renderer.set(renderer).is_ok(),
            "database already has an archived-file renderer"
        );
    }

    pub fn announcements(&self) -> &crate::stored_status::AnnouncementRoute {
        &self.announcements
    }

    pub fn content_store(&self) -> Option<&Arc<dyn ContentStore>> {
        self.private_content_store.get()
    }

    pub fn set_private_content_store(
        &self,
        store: Arc<dyn ContentStore>,
    ) -> Result<(), Arc<dyn ContentStore>> {
        self.private_content_store.set(store)
    }

    pub fn attachment_store(
        &self,
    ) -> Option<&Arc<dyn crate::storage::content_store::AttachmentStore>> {
        self.attachment_store.get()
    }

    pub fn set_attachment_store(
        &self,
        store: Arc<dyn crate::storage::content_store::AttachmentStore>,
    ) -> Result<(), Arc<dyn crate::storage::content_store::AttachmentStore>> {
        self.attachment_store.set(store)
    }

    pub fn has_evicted_history(&self) -> bool {
        self.history_evicted.load(Ordering::Acquire)
    }

    pub(crate) fn has_history_catalog(&self) -> bool {
        self.history_catalog_present.load(Ordering::Acquire)
    }

    // WHY: may stay true after a failed eviction commit; it is a conservative fact, not a lock.
    pub fn mark_history_evicted(&self) {
        self.history_evicted.store(true, Ordering::Release);
    }

    pub(crate) async fn initialize_history_capability(&self) -> DbResult<()> {
        if self.has_history_catalog() {
            return Ok(());
        }
        let present = self.query_one(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'history_tier')",
            (),
            |row| Ok(row.get::<i64>(0)? != 0),
        ).await?;
        if present {
            let evicted = self
                .query_one(
                    "SELECT EXISTS(SELECT 1 FROM history_tier WHERE evicted_at IS NOT NULL)",
                    (),
                    |row| Ok(row.get::<i64>(0)? != 0),
                )
                .await?;
            if evicted {
                self.mark_history_evicted();
            }
            self.history_catalog_present.store(true, Ordering::Release);
        }
        Ok(())
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_history_source_override(
        &self,
        source: Option<crate::storage::events::history::HistorySource>,
    ) {
        *self
            .history_source_override
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = source;
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn history_source_override(
        &self,
    ) -> Option<crate::storage::events::history::HistorySource> {
        *self
            .history_source_override
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn subscribe_remote_client_changes(&self) -> watch::Receiver<u64> {
        self.remote_client_changes.subscribe()
    }

    pub fn remote_client_changed(&self) {
        self.remote_client_changes
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }

    // WHY: a login is stored outside this database, so no transaction can order it against a device's
    // removal. The sign-in holds this from its check of the device until the login is stored, and a
    // removal takes it alone. Taken before any transaction, and never twice by one holder.
    pub async fn hold_remote_client_access(&self) -> OwnedRwLockReadGuard<()> {
        self.remote_client_access.clone().read_owned().await
    }

    pub async fn end_remote_client_access(&self) -> OwnedRwLockWriteGuard<()> {
        self.remote_client_access.clone().write_owned().await
    }

    pub fn subscribe_provider_admission_changes(&self) -> watch::Receiver<u64> {
        self.provider_admission_changes.subscribe()
    }

    // WHY: lease heartbeats must not call this; only commits that change admission do.
    pub fn provider_admission_changed(&self) {
        self.provider_admission_changes
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }
}
