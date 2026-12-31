use super::{openrouter_api_key, OPENROUTER_BACKEND_KEY};
use crate::credentials::CredentialAccess;
use crate::orchestrator::Orchestrator;
use cairn_analytics::{self as analytics, types::Scope, types::TimeRange};
use cairn_models::types::usage::{ProviderModelUsageRow, ProviderUsageSnapshot};
use cairn_models::usage::openrouter::fetch_openrouter_credits;

const OPENROUTER_USAGE_SOURCE: &str = "openrouter_generation";

pub async fn collect_openrouter_usage_snapshot(
    orch: &Orchestrator,
    access: CredentialAccess,
) -> ProviderUsageSnapshot {
    let api_key = match openrouter_api_key(orch, access) {
        Ok(Some(api_key)) => api_key,
        Ok(None) => {
            return ProviderUsageSnapshot::unsupported(
                OPENROUTER_BACKEND_KEY,
                OPENROUTER_USAGE_SOURCE,
                "Connect an OpenRouter account to see usage.",
            );
        }
        Err(error) => {
            return ProviderUsageSnapshot::error(
                OPENROUTER_BACKEND_KEY,
                OPENROUTER_USAGE_SOURCE,
                error,
                None,
            );
        }
    };

    let rows = match analytics::provider_model_costs(
        &orch.db.local,
        OPENROUTER_BACKEND_KEY,
        &Scope::new(None),
        &TimeRange::default(),
    )
    .await
    {
        Ok(rows) => rows,
        Err(err) => {
            return ProviderUsageSnapshot::error(
                OPENROUTER_BACKEND_KEY,
                OPENROUTER_USAGE_SOURCE,
                format!("Failed to load OpenRouter usage: {err}"),
                None,
            );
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

    let (credits, raw) = fetch_openrouter_credits(api_key.expose()).await;

    ProviderUsageSnapshot {
        backend: OPENROUTER_BACKEND_KEY.to_string(),
        source: OPENROUTER_USAGE_SOURCE.to_string(),
        captured_at: chrono::Utc::now().timestamp(),
        windows: Vec::new(),
        credits,
        reset_credits: None,
        error: None,
        error_kind: None,
        unsupported_reason: None,
        raw,
        model_breakdown: Some(model_breakdown),
    }
}
