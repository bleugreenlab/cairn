use std::time::Duration;

use serde_json::Value;

use cairn_models_types::usage::ProviderCreditsSnapshot;

const OPENROUTER_CREDITS_URL: &str = "https://openrouter.ai/api/v1/credits";

const CREDITS_TIMEOUT: Duration = Duration::from_secs(8);

pub async fn fetch_openrouter_credits(
    api_key: &str,
) -> (Option<ProviderCreditsSnapshot>, Option<Value>) {
    let response = match cairn_tls::client()
        .get(OPENROUTER_CREDITS_URL)
        .timeout(CREDITS_TIMEOUT)
        .bearer_auth(api_key)
        .header("HTTP-Referer", "https://cairn.computer")
        .header("X-OpenRouter-Title", "Cairn")
        .send()
        .await
    {
        Ok(response) => response,
        Err(_) => return (None, None),
    };
    if !response.status().is_success() {
        return (None, None);
    }
    let body: Value = match response.json().await {
        Ok(body) => body,
        Err(_) => return (None, None),
    };
    let data = body.get("data").unwrap_or(&body);
    let total_granted = data.get("total_credits").and_then(Value::as_f64);
    let total_used = data.get("total_usage").and_then(Value::as_f64);
    if total_granted.is_none() && total_used.is_none() {
        return (None, Some(body));
    }
    let balance = match (total_granted, total_used) {
        (Some(granted), Some(used)) => Some(granted - used),
        _ => None,
    };
    (
        Some(ProviderCreditsSnapshot {
            balance,
            total_granted,
            total_used,
            currency: Some("USD".to_string()),
        }),
        Some(body),
    )
}
