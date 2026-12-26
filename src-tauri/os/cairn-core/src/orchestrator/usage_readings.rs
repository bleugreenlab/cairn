use std::sync::Arc;

use cairn_analytics::drain_inputs::{drain_inputs, drain_watermark};
use cairn_analytics::task_sizes::task_sizes;
use cairn_db::storage::usage_readings::{record_usage_readings, UsageReadingInput};
use cairn_db::storage::LocalDb;
use cairn_models::supply::SupplyModel;
use cairn_models::types::drain::{DrainFit, Watermark};
use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageSnapshot};
use cairn_models::usage::drain::DrainBook;

use super::Orchestrator;

#[doc(hidden)]
pub fn readings_of(
    account_id: Option<&str>,
    stored: &ProviderUsageSnapshot,
) -> Option<Vec<UsageReadingInput>> {
    account_id?;
    if stored.error.is_some() || stored.windows.is_empty() {
        return None;
    }
    Some(
        stored
            .windows
            .iter()
            .map(|window| UsageReadingInput {
                window_id: window.id.clone(),
                window_name: window.family_name(),
                scope: scope_name(window.scope).to_string(),
                scope_target: window.scope_target.clone(),
                remaining_percent: window.remaining_percent,
                window_duration_mins: window.window_duration_mins.map(i64::from),
                resets_at: window.resets_at,
            })
            .collect(),
    )
}

fn scope_name(scope: ProviderUsageScope) -> &'static str {
    match scope {
        ProviderUsageScope::Session => "session",
        ProviderUsageScope::Weekly => "weekly",
        ProviderUsageScope::RollingWindow => "rolling_window",
        ProviderUsageScope::Custom => "custom",
    }
}

async fn fit_now(
    db: &LocalDb,
    now: i64,
    watermark: Watermark,
) -> Result<(SupplyModel, Watermark), String> {
    let inputs = drain_inputs(db, now)
        .await
        .map_err(|error| error.to_string())?;
    let fit = tokio::task::spawn_blocking(move || cairn_models::types::drain::fit(&inputs))
        .await
        .map_err(|error| error.to_string())?;
    let sizes = task_sizes(db, now)
        .await
        .map_err(|error| error.to_string())?;
    Ok((
        SupplyModel {
            drain: Arc::new(fit),
            sizes,
        },
        watermark,
    ))
}

#[doc(hidden)]
pub async fn refit_drain(
    db: &LocalDb,
    book: &Arc<DrainBook>,
    now: i64,
) -> Result<Option<Arc<DrainFit>>, String> {
    if !book.due(now) {
        return Ok(None);
    }
    let Some(_slot) = book.claim() else {
        return Ok(None);
    };
    refit_claimed(db, book, now).await
}

async fn refit_claimed(
    db: &LocalDb,
    book: &DrainBook,
    now: i64,
) -> Result<Option<Arc<DrainFit>>, String> {
    if !book.due(now) {
        return Ok(None);
    }
    let watermark = drain_watermark(db)
        .await
        .map_err(|error| error.to_string())?;
    if book.watermark() == Some(watermark)
        && book
            .model()
            .is_some_and(|model| model.drain.fitted_at.div_euclid(3600) == now.div_euclid(3600))
    {
        book.unchanged(now);
        return Ok(None);
    }
    let (model, watermark) = fit_now(db, now, watermark).await?;
    Ok(Some(book.store(model, watermark, now).drain.clone()))
}

impl Orchestrator {
    pub async fn drain_fit(&self) -> Result<Arc<DrainFit>, String> {
        self.supply_model().await.map(|model| model.drain.clone())
    }

    pub(crate) async fn supply_model(&self) -> Result<Arc<SupplyModel>, String> {
        let now = chrono::Utc::now().timestamp();
        if let Some(model) = self.drain_book.model() {
            if self.drain_book.due(now) {
                let db = self.db.local.clone();
                let book = self.drain_book.clone();
                self.spawn_detached(async move {
                    if let Err(error) = refit_drain(&db, &book, now).await {
                        log::warn!("Failed to refit supply model: {error}");
                    }
                });
            }
            return Ok(model);
        }
        let _slot = self.drain_book.wait_for_refit().await;
        if let Some(model) = self.drain_book.model() {
            return Ok(model);
        }
        refit_claimed(&self.db.local, &self.drain_book, now).await?;
        self.drain_book
            .model()
            .ok_or_else(|| "Supply fit was not published".to_string())
    }

    // WHY: the store path runs synchronously on backend event threads, so this never
    // blocks it.
    pub(super) fn record_usage_readings(
        &self,
        account_id: Option<&str>,
        stored: &ProviderUsageSnapshot,
    ) {
        let Some(windows) = readings_of(account_id, stored) else {
            return;
        };
        let Some(account_id) = account_id.map(str::to_string) else {
            return;
        };
        let db = self.db.local.clone();
        let provider = stored.backend.clone();
        let source = stored.source.clone();
        let captured_at = stored.captured_at;
        let book = self.drain_book.clone();
        self.spawn_detached(async move {
            match record_usage_readings(&db, &provider, &account_id, &source, captured_at, windows)
                .await
            {
                Err(error) => {
                    log::warn!(
                        "Failed to record {provider} usage readings for {account_id}: {error}"
                    );
                }
                Ok(_) => {
                    let now = chrono::Utc::now().timestamp();
                    if let Err(error) = refit_drain(&db, &book, now).await {
                        log::warn!("Failed to refit window drain: {error}");
                    }
                }
            }
        });
    }
}
