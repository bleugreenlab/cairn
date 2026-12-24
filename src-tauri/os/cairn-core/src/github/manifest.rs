use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize)]
pub struct AppManifest {
    name: String,
    url: String,
    hook_attributes: HookAttributes,
    redirect_url: String,
    callback_urls: Vec<String>,
    public: bool,
    default_permissions: Permissions,
    default_events: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct HookAttributes {
    url: String,
    active: bool,
}

#[derive(Debug, Serialize)]
pub struct Permissions {
    pull_requests: String,
    checks: String,
    contents: String,
    metadata: String,
    actions: String,
    issues: String,
}

#[derive(Debug, Deserialize)]
pub struct ManifestResponse {
    pub id: i64,
    pub slug: String,
    pub name: String,
    pub webhook_secret: String,
    pub pem: String,
}

pub fn create_manifest(
    webhook_url: &str,
    redirect_url: &str,
    name_hint: Option<&str>,
) -> AppManifest {
    let name = match name_hint.filter(|s| !s.is_empty()) {
        Some(hint) => format!("Cairn - {hint}"),
        None => {
            let channel_suffix = webhook_url
                .rsplit('/')
                .next()
                .map(|s| &s[s.len().saturating_sub(8)..])
                .unwrap_or("dev");
            format!("Cairn {channel_suffix}")
        }
    };

    AppManifest {
        name,
        url: "https://github.com/bleugreen/cairn".to_string(),
        hook_attributes: HookAttributes {
            url: webhook_url.to_string(),
            active: true,
        },
        redirect_url: redirect_url.to_string(),
        callback_urls: vec![redirect_url.to_string()],
        public: true,
        default_permissions: Permissions {
            pull_requests: "write".to_string(),
            checks: "read".to_string(),
            contents: "write".to_string(),
            metadata: "read".to_string(),
            actions: "read".to_string(),
            // WHY: GitHub requires Issues permission for an issue_comment subscription.
            issues: "read".to_string(),
        },
        default_events: vec![
            "pull_request".to_string(),
            "pull_request_review".to_string(),
            "check_run".to_string(),
            "check_suite".to_string(),
            "push".to_string(),
            "issue_comment".to_string(),
        ],
    }
}

pub async fn complete_manifest_flow(code: &str) -> Result<ManifestResponse, String> {
    log::info!("Completing GitHub App manifest flow...");

    let resp = cairn_tls::client()
        .post(format!(
            "https://api.github.com/app-manifests/{code}/conversions"
        ))
        .header("Accept", "application/vnd.github+json")
        .send()
        .await
        .map_err(|error| format!("Failed to complete manifest flow: {}", error.without_url()))?;

    if !resp.status().is_success() {
        let status = resp.status();
        return Err(format!("GitHub could not authorize the App ({status})"));
    }

    resp.json::<ManifestResponse>()
        .await
        .map_err(|e| format!("Failed to parse manifest response: {e}"))
}

pub async fn start_github_connect(
    orch: &crate::internal::orchestrator::Orchestrator,
) -> Result<String, String> {
    let relay_url = crate::ingress::relay_url();
    let channel = crate::ingress::channel::ensure(&orch.db.local, &orch.relay, &relay_url).await?;
    let channel_id = channel
        .channel_id
        .ok_or("the relay channel has no id after registration")?;
    // WHY: GitHub needs the manifest webhook URL before it reveals the verification secret.
    let webhook_url = format!("{}/hook/{channel_id}", relay_url.trim_end_matches('/'));
    let mut setup_url = url::Url::parse(&format!(
        "http://127.0.0.1:{}/github/setup",
        orch.mcp_callback_port
    ))
    .map_err(|error| error.to_string())?;
    setup_url
        .query_pairs_mut()
        .append_pair("webhook_url", &webhook_url);
    if let Some(identity) = orch.list_git_identities().first() {
        if !identity.name.is_empty() {
            setup_url
                .query_pairs_mut()
                .append_pair("name_hint", &identity.name);
        }
    }
    Ok(setup_url.into())
}

pub async fn complete_github_connect(
    orch: &crate::internal::orchestrator::Orchestrator,
    code: &str,
) -> Result<(), String> {
    store_manifest_credentials(orch, complete_manifest_flow(code).await?).await
}

pub(crate) async fn store_manifest_credentials(
    orch: &crate::internal::orchestrator::Orchestrator,
    credentials: ManifestResponse,
) -> Result<(), String> {
    super::credentials::update_github_credentials(&orch.db.local, |stored| {
        stored.app_id = Some(credentials.id);
        stored.app_name = Some(credentials.name);
        stored.app_slug = Some(credentials.slug);
        stored.private_key = Some(credentials.pem);
        stored.webhook_secret = Some(credentials.webhook_secret);
    })
    .await?;
    orch.relay.notify_github_app_changed();
    if let Err(error) =
        crate::operator_requests::settings_change::close_stale_github_drafts(orch).await
    {
        tracing::warn!(%error, "Could not close stale GitHub drafts after authorization");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_channel_id_uses_whole_segment() {
        let m = create_manifest("https://example.com/hooks/abc", "http://redir", None);
        assert_eq!(m.name, "Cairn abc");
    }

    fn required_permission(event: &str) -> Option<&'static str> {
        match event {
            "pull_request" | "pull_request_review" => Some("pull_requests"),
            "check_run" | "check_suite" => Some("checks"),
            "push" => Some("contents"),
            "issue_comment" => Some("issues"),
            _ => None,
        }
    }

    #[test]
    fn every_default_event_has_its_required_permission() {
        let m = create_manifest("https://example.com/hooks/ch123", "http://redir", None);
        let json = serde_json::to_value(&m).unwrap();
        let permissions = json["default_permissions"].as_object().unwrap();
        for event in json["default_events"].as_array().unwrap() {
            let event = event.as_str().unwrap();
            let permission = required_permission(event).unwrap_or_else(|| {
                panic!("default event `{event}` has no known required permission; add it to required_permission")
            });
            let level = permissions.get(permission).and_then(|v| v.as_str());
            assert!(
                matches!(level, Some("read" | "write")),
                "default event `{event}` requires the `{permission}` permission, manifest has {level:?}"
            );
        }
    }

    #[test]
    fn manifest_fields_are_correct() {
        let m = create_manifest(
            "https://example.com/hooks/ch123",
            "http://redir",
            Some("Bob"),
        );
        assert_eq!(m.hook_attributes.url, "https://example.com/hooks/ch123");
        assert_eq!(m.redirect_url, "http://redir");
    }
}
