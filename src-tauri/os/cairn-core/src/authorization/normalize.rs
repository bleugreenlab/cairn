use cairn_common::authorization::{
    ActDigest, AuthorityAction, AuthorityMutation, AuthorityPlace, AuthorityRequest,
    AuthorityScope, McpConfigFingerprint, ToolKind,
};
use serde_json::Value;

use cairn_common::contract::ChangeItem;

pub use cairn_common::shell_words::normalize_command;
pub use cairn_core_base::labels::crud::DEFAULT_WORKSPACE_ID as WORKSPACE_ID;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnnameableTarget(pub String);

fn canonical_section(section: &str) -> Result<String, UnnameableTarget> {
    let trimmed = section.trim();
    if trimmed.is_empty() {
        return Err(UnnameableTarget(
            "a settings section with no name cannot be authorized".to_string(),
        ));
    }
    Ok(trimmed.to_string())
}

// WHY: the registry is keyed by the exact trimmed name; lowercasing or slugifying
// would name a place that matches no real entry.
fn canonical_server(server: &str) -> Result<String, UnnameableTarget> {
    let trimmed = server.trim();
    if trimmed.is_empty() {
        return Err(UnnameableTarget(
            "an MCP server with no name cannot be authorized".to_string(),
        ));
    }
    Ok(trimmed.to_string())
}

pub fn workspace_settings_write(
    workspace_id: &str,
    section: &str,
) -> Result<AuthorityRequest, UnnameableTarget> {
    let section = canonical_section(section)?;
    let scope = AuthorityScope::new(
        AuthorityPlace::WorkspaceSettings {
            workspace_id: workspace_id.to_string(),
            section: section.clone(),
        },
        AuthorityAction::Write,
    );
    let summary = format!("change workspace settings section '{section}'");
    Ok(AuthorityRequest::new(
        scope,
        AuthorityMutation::Update,
        summary,
    ))
}

pub fn workspace_settings_section_write(
    workspace_id: &str,
    section: &str,
    value: &Value,
) -> Result<AuthorityRequest, UnnameableTarget> {
    let request = workspace_settings_write(workspace_id, section)?;
    let act = ActDigest::of("settings.section", |encoder| {
        encoder.field("workspace", workspace_id);
        encoder.field("section", section.trim());
        encoder.json("value", value);
    });
    Ok(request.with_act(act))
}

pub fn change_item_act(kind: &str, item: &ChangeItem) -> ActDigest {
    ActDigest::of(kind, |encoder| {
        encoder.field("target", item.target.trim());
        encoder.json(
            "mode",
            &serde_json::to_value(item.mode).unwrap_or(Value::Null),
        );
        encoder.json("payload", item.payload.as_ref().unwrap_or(&Value::Null));
    })
}

pub fn stored_content_removal(
    attachment_uri: &str,
    reason: &str,
    include_shared: bool,
) -> AuthorityRequest {
    let summary = if include_shared {
        format!(
            "remove {attachment_uri} and every other reference to the same bytes, deleting \
             the stored bytes (reason: {reason})"
        )
    } else {
        format!("remove {attachment_uri}, deleting its stored bytes (reason: {reason})")
    };
    AuthorityRequest::new(
        AuthorityScope::new(
            AuthorityPlace::Resource {
                canonical_uri: attachment_uri.to_string(),
            },
            AuthorityAction::Write,
        ),
        AuthorityMutation::Delete,
        summary,
    )
    .with_act(ActDigest::of("attachments.remove", |encoder| {
        encoder.field("uri", attachment_uri);
        encoder.field("reason", reason);
        encoder.field(
            "include_shared",
            if include_shared { "true" } else { "false" },
        );
    }))
}

pub fn inference_records_write(workspace_id: &str, item: &ChangeItem) -> AuthorityRequest {
    let scope = AuthorityScope::new(
        AuthorityPlace::WorkspaceSettings {
            workspace_id: workspace_id.to_string(),
            section: "inference".to_string(),
        },
        AuthorityAction::Write,
    );
    AuthorityRequest::new(
        scope,
        AuthorityMutation::Update,
        "write the inference records, whose start and stop commands run on their head machines"
            .to_string(),
    )
    .with_act(change_item_act("inference.records", item))
}

pub fn workspace_mcp_write(
    workspace_id: &str,
    server: &str,
    mutation: AuthorityMutation,
    fingerprint: McpConfigFingerprint,
) -> Result<AuthorityRequest, UnnameableTarget> {
    let server = canonical_server(server)?;
    let scope = AuthorityScope::new(
        AuthorityPlace::Tool {
            workspace_id: workspace_id.to_string(),
            kind: ToolKind::McpServer,
            canonical_name: server.clone(),
        },
        AuthorityAction::Write,
    );
    let summary = match mutation {
        AuthorityMutation::Create => format!("install workspace MCP server '{server}'"),
        AuthorityMutation::Update => format!("reconfigure workspace MCP server '{server}'"),
        AuthorityMutation::Delete => format!("remove workspace MCP server '{server}'"),
    };
    let act = ActDigest::of("mcp.write", |encoder| {
        encoder.field("workspace", workspace_id);
        encoder.field("server", &server);
        encoder.field("mutation", mutation.as_str());
        encoder.field("config.algorithm", &fingerprint.algorithm);
        encoder.field(
            "config.encoding_version",
            &fingerprint.encoding_version.to_string(),
        );
        encoder.field("config.digest", &fingerprint.digest);
    });
    Ok(AuthorityRequest::new(scope, mutation, summary)
        .with_mcp_config(fingerprint)
        .with_act(act))
}

pub fn provider_sign_in(
    workspace_id: &str,
    provider: cairn_models::accounts::RoutedProvider,
    account_id: Option<&str>,
) -> AuthorityRequest {
    let scope = AuthorityScope::new(
        AuthorityPlace::WorkspaceSettings {
            workspace_id: workspace_id.to_string(),
            section: "accounts".to_string(),
        },
        AuthorityAction::Write,
    );
    let provider_name = provider_name(provider);
    let act = ActDigest::of("accounts.sign_in", |encoder| {
        encoder.field("workspace", workspace_id);
        encoder.field("provider", provider.backend());
        match account_id {
            None => encoder.field("account", "new"),
            Some(account_id) => {
                encoder.field("account", "existing");
                encoder.field("account.id", account_id);
            }
        }
    });
    match account_id {
        None => AuthorityRequest::new(
            scope,
            AuthorityMutation::Create,
            format!("sign in to a {provider_name} subscription as a new workspace account"),
        ),
        Some(account_id) => AuthorityRequest::new(
            scope,
            AuthorityMutation::Update,
            format!("re-authenticate workspace account {account_id} ({provider_name})"),
        ),
    }
    .with_act(act)
}

fn provider_name(provider: cairn_models::accounts::RoutedProvider) -> &'static str {
    match provider {
        cairn_models::accounts::RoutedProvider::Claude => "Claude",
        cairn_models::accounts::RoutedProvider::Codex => "Codex (ChatGPT)",
        cairn_models::accounts::RoutedProvider::Agy => "Antigravity",
    }
}

pub fn usage_reset_spend(
    provider: cairn_models::accounts::RoutedProvider,
    account_id: &str,
) -> AuthorityRequest {
    let scope = AuthorityScope::new(
        AuthorityPlace::ExternalAccount {
            provider: provider.backend().to_string(),
            account_id: account_id.to_string(),
        },
        AuthorityAction::Write,
    );
    AuthorityRequest::new(
        scope,
        AuthorityMutation::Update,
        format!(
            "spend one of {} account {account_id}'s usage-reset credits; a spent credit cannot be refunded",
            provider_name(provider)
        ),
    )
    .with_act(ActDigest::of("accounts.use_reset", |encoder| {
        encoder.field("provider", provider.backend());
        encoder.field("account", account_id);
    }))
}

pub fn branch_catch_up_request(
    project_id: &str,
    bookmark: &str,
    mode: &str,
    review_paths: &[String],
    reviewed_through: Option<&str>,
) -> AuthorityRequest {
    let summary = if mode == "merge" {
        format!(
            "let `{bookmark}` catch up with its base by one merge commit instead of a replay, with \
             landing refused while the base has changed {} since the owner's review mark {}",
            if review_paths.is_empty() {
                "no declared path (none declared)".to_string()
            } else {
                format!("any of {}", join_and(review_paths))
            },
            reviewed_through.unwrap_or("(the current merge base)")
        )
    } else {
        format!("return `{bookmark}` to catching up by replay, ending its merge catch-up mode")
    };
    AuthorityRequest::new(
        AuthorityScope::new(
            AuthorityPlace::BranchCatchUp {
                project_id: project_id.to_string(),
                bookmark: bookmark.to_string(),
            },
            AuthorityAction::Write,
        ),
        AuthorityMutation::Update,
        summary,
    )
    .with_act(ActDigest::of("branch.catch_up_mode", |encoder| {
        encoder.field("mode", mode);
        encoder.field("review_paths", &review_paths.join("\n"));
        encoder.field("reviewed_through", reviewed_through.unwrap_or(""));
    }))
}

pub fn join_and(items: &[String]) -> String {
    match items {
        [] => String::new(),
        [one] => one.clone(),
        [head @ .., last] => format!("{} and {last}", head.join(", ")),
    }
}
