use std::sync::Arc;

use cairn_analytics::drain_inputs::{drain_inputs, drain_watermark};
use cairn_db::storage::usage_readings::{record_usage_readings, UsageReadingInput};
use cairn_db::storage::LocalDb;
use cairn_models::types::drain::DrainFit;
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
) -> Result<(DrainFit, cairn_models::types::drain::Watermark), String> {
    let watermark = drain_watermark(db)
        .await
        .map_err(|error| error.to_string())?;
    let inputs = drain_inputs(db, now)
        .await
        .map_err(|error| error.to_string())?;
    let fit = tokio::task::spawn_blocking(move || cairn_models::types::drain::fit(&inputs))
        .await
        .map_err(|error| error.to_string())?;
    Ok((fit, watermark))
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
    let watermark = drain_watermark(db)
        .await
        .map_err(|error| error.to_string())?;
    if book.watermark() == Some(watermark) {
        book.unchanged(now);
        return Ok(None);
    }
    let (fit, watermark) = fit_now(db, now).await?;
    Ok(Some(book.store(fit, watermark, now)))
}

impl Orchestrator {
    pub async fn drain_fit(&self) -> Result<Arc<DrainFit>, String> {
        if let Some(fit) = self.drain_book.fit() {
            return Ok(fit);
        }
        let now = chrono::Utc::now().timestamp();
        let (fit, watermark) = fit_now(&self.db.local, now).await?;
        Ok(self.drain_book.store(fit, watermark, now))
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
