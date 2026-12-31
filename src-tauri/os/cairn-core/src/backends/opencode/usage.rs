use super::{opencode_api_key, OPENCODE_BACKEND_KEY};
use crate::credentials::CredentialAccess;
use crate::orchestrator::Orchestrator;
use cairn_analytics::{self as analytics, types::Scope, types::TimeRange};
use cairn_models::types::usage::{ProviderModelUsageRow, ProviderUsageSnapshot};
use cairn_models::usage::opencode::fetch_usage_windows;

const OPENCODE_USAGE_SOURCE: &str = "opencode_go_usage";

pub async fn collect_opencode_usage_snapshot(
    orch: &Orchestrator,
    access: CredentialAccess,
) -> ProviderUsageSnapshot {
    let api_key = match opencode_api_key(orch, access) {
        Ok(Some(api_key)) => api_key,
        Ok(None) => {
            return ProviderUsageSnapshot::unsupported(
                OPENCODE_BACKEND_KEY,
                OPENCODE_USAGE_SOURCE,
                "Connect an OpenCode account to see usage.",
            );
        }
        Err(error) => {
            return ProviderUsageSnapshot::error(
                OPENCODE_BACKEND_KEY,
                OPENCODE_USAGE_SOURCE,
                error,
                None,
            );
        }
    };

    let fetched = tokio::task::spawn_blocking(move || fetch_usage_windows(api_key.expose())).await;
    let windows = match fetched {
        Ok(Ok(windows)) => windows,
        Ok(Err(error)) => {
            log::warn!("OpenCode Go live usage unavailable: {error}");
            Vec::new()
        }
        Err(error) => {
            log::warn!("OpenCode Go usage fetch panicked: {error}");
            Vec::new()
        }
    };

    let rows = match analytics::provider_model_costs(
        &orch.db.local,
        OPENCODE_BACKEND_KEY,
        &Scope::new(None),
        &TimeRange::default(),
    )
    .await
    {
        Ok(rows) => rows,
        Err(err) => {
            return ProviderUsageSnapshot {
                backend: OPENCODE_BACKEND_KEY.to_string(),
                source: OPENCODE_USAGE_SOURCE.to_string(),
                captured_at: chrono::Utc::now().timestamp(),
                windows,
                error: Some(format!("Failed to load OpenCode Go usage: {err}")),
                ..Default::default()
            };
        }
    };

    let model_breakdown: Vec<ProviderModelUsageRow> = rows
        .into_iter()
        .map(|row| ProviderModelUsageRow {
            model: row.model,
            cost_usd: row.cost_usd,
            tokens: Some(row.billable_tokens),
            runs: Some(row.runs),
        })
        .collect();

    ProviderUsageSnapshot {
        backend: OPENCODE_BACKEND_KEY.to_string(),
        source: OPENCODE_USAGE_SOURCE.to_string(),
        captured_at: chrono::Utc::now().timestamp(),
        windows,
        credits: None,
        reset_credits: None,
        error: None,
        error_kind: None,
        unsupported_reason: None,
        raw: None,
        model_breakdown: Some(model_breakdown),
    }
}
