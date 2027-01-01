use cairn_common::query::QueryParam;
use cairn_common::security::sanitize::{RedactionPolicy, Sanitizer};

use super::resource::{Scope, FILTER_KEYS};
use cairn_core::config::settings::load_settings_file;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::project_source_context::ProjectSourceContext;
use cairn_core_base::run_context::lookup_run_routed;

macro_rules! refusals {
    ($($variant:ident => $name:literal,)+) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(super) enum Refusal {
            $($variant,)+
        }

        impl Refusal {
            #[cfg(test)]
            pub(super) const ALL: &'static [Self] = &[$(Self::$variant,)+];

            pub(super) fn name(self) -> &'static str {
                match self {
                    $(Self::$variant => $name,)+
                }
            }
        }
    };
}

refusals! {
    Principal => "principal",
    Setting => "setting",
    ProjectConfigUnavailable => "project_config_unavailable",
    Scope => "scope",
    Filter => "filter",
    LocalFlag => "local_flag",
    Scrubber => "scrubber",
    Address => "address",
    Path => "path",
    Id => "id",
    Hash => "hash",
    IssueRef => "issue_ref",
    Email => "email",
    Identifier => "identifier",
}

impl Refusal {
    pub(super) fn hint(self) -> Option<&'static str> {
        Some(match self {
            Self::Principal | Self::Setting | Self::Scope | Self::Filter | Self::LocalFlag => {
                return None
            }
            Self::ProjectConfigUnavailable => "the project configuration could not be read",
            Self::Scrubber => "the query may contain a secret",
            Self::Address => "the query looks like an address",
            Self::Path => "the query looks like a path",
            Self::Id => "the query looks like an ID",
            Self::Hash => "the query looks like a hash",
            Self::IssueRef => "the query looks like an issue reference",
            Self::Email => "the query looks like an email address",
            Self::Identifier => "the query looks like a code identifier",
        })
    }
}

pub(super) async fn check(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    scope: &Scope,
    params: &[QueryParam],
    query: &str,
) -> Result<(), Refusal> {
    if request.run_id.is_none() || request.speaks_for_no_run() {
        return Err(Refusal::Principal);
    }
    let (caller, db) = lookup_run_routed(&orch.db, request)
        .await
        .map_err(|_| Refusal::Principal)?;
    cairn_core::internal::authorization::fence::refuse_relay_only_web(
        orch,
        request.run_id.as_deref(),
        "A web search",
    )
    .await
    .map_err(|_| Refusal::Setting)?;
    let workspace = load_settings_file(&orch.config_dir).map_err(|_| Refusal::Setting)?;
    if !workspace.search.unwrap_or_default().allows_web() {
        return Err(Refusal::Setting);
    }
    let project = ProjectSourceContext::load_in(&db, &orch.config_dir, &caller.project_id)
        .await
        .map_err(|_| Refusal::Setting)?;
    let settings = project
        .live_config(&orch.config_dir)
        .map_err(|_| Refusal::ProjectConfigUnavailable)?
        .settings()
        .map_err(|_| Refusal::ProjectConfigUnavailable)?;
    if !settings.search.unwrap_or_default().allows_web() {
        return Err(Refusal::Setting);
    }
    if scope.thread_id.is_some() || scope.issue.is_some() {
        return Err(Refusal::Scope);
    }
    if params
        .iter()
        .any(|param| FILTER_KEYS.contains(&param.key.as_str()) || param.key == "sql")
    {
        return Err(Refusal::Filter);
    }
    if params.iter().any(|param| param.key == "local") {
        return Err(Refusal::LocalFlag);
    }
    check_query(query)
}

fn check_query(query: &str) -> Result<(), Refusal> {
    let policy = RedactionPolicy::default();
    let mut sanitizer = Sanitizer::structural(&policy);
    if sanitizer.text(query) != query || !sanitizer.detections().is_empty() {
        return Err(Refusal::Scrubber);
    }
    for token in query.split_whitespace() {
        if let Some(reason) = token_refusal(token) {
            return Err(reason);
        }
    }
    Ok(())
}

fn token_refusal(token: &str) -> Option<Refusal> {
    let token = token.trim_matches(|c: char| {
        matches!(
            c,
            '"' | '\''
                | '('
                | ')'
                | '['
                | ']'
                | '{'
                | '}'
                | '<'
                | '>'
                | ','
                | ';'
                | '!'
                | '?'
                | '\x60'
        )
    });
    let token = token.trim_end_matches('.');
    let numeric = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if token.strip_prefix('#').is_some_and(numeric)
        || token
            .split_once('/')
            .is_some_and(|(key, number)| !key.is_empty() && numeric(number))
    {
        return Some(Refusal::IssueRef);
    }
    if token
        .split_once('@')
        .is_some_and(|(user, host)| !user.is_empty() && !host.is_empty())
    {
        return Some(Refusal::Email);
    }
    if token.contains("::") || token.bytes().filter(|&b| b == b'_').count() >= 2 {
        return Some(Refusal::Identifier);
    }
    if token.split_once(':').is_some_and(|(scheme, _)| {
        scheme
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic())
            && scheme
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
    }) {
        return Some(Refusal::Address);
    }
    if token.contains(['/', '\\'])
        || token.starts_with(['~', '.'])
        || token
            .rsplit_once('.')
            .is_some_and(|(stem, ext)| !stem.is_empty() && !ext.is_empty())
    {
        return Some(Refusal::Path);
    }
    if uuid::Uuid::parse_str(token).is_ok()
        || (token.len() == 26
            && token.as_bytes()[0].is_ascii_digit()
            && token
                .bytes()
                .all(|b| b"0123456789ABCDEFGHJKMNPQRSTVWXYZ".contains(&b.to_ascii_uppercase())))
    {
        return Some(Refusal::Id);
    }
    if token.split(|c: char| !c.is_ascii_hexdigit()).any(|run| {
        run.len() >= 7
            && run.bytes().any(|b| b.is_ascii_digit())
            && run.bytes().any(|b| b.is_ascii_alphabetic())
    }) {
        return Some(Refusal::Hash);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outbound_check_refuses_both_registered_values_and_secret_shapes() {
        use cairn_common::security::registry::registry;
        use cairn_common::security::secret::{SecretCategory, SecretId, SecretMaterial};

        let query = "woodland lantern delta";
        assert_eq!(check_query(query), Ok(()));
        let _guard = registry()
            .register(
                SecretId::new("web-search-outbound-test"),
                SecretCategory::CallbackCredential,
                "unit test",
                SecretMaterial::from_string(query.to_string()),
            )
            .expect("registered values are checked even without a credential shape");
        assert_eq!(check_query(query), Err(Refusal::Scrubber));
        assert_eq!(
            check_query("Authorization: Bearer abcdefghijklmnop"),
            Err(Refusal::Scrubber)
        );
    }

    #[test]
    fn shape_filter_names_categories_not_the_private_token() {
        for (query, expected) in [
            ("newacct.sh", Some(Refusal::Path)),
            ("./relative", Some(Refusal::Path)),
            ("cairn:~/search", Some(Refusal::Address)),
            ("cairn/9048", Some(Refusal::IssueRef)),
            ("(#9048)", Some(Refusal::IssueRef)),
            ("private@example.org", Some(Refusal::Email)),
            ("workspace_complete_row", Some(Refusal::Identifier)),
            ("crate::symbol", Some(Refusal::Identifier)),
            ("550e8400-e29b-41d4-a716-446655440000", Some(Refusal::Id)),
            ("01ARZ3NDEKTSV4RRFFQ69G5FAV", Some(Refusal::Id)),
            ("deadbee1", Some(Refusal::Hash)),
            ("STM32H573RIT6", None),
        ] {
            assert_eq!(token_refusal(query), expected, "{query}");
        }
        assert_eq!(check_query(&"woodland lantern ".repeat(20)), Ok(()));
        assert_eq!(
            check_query(&format!("{}newacct.sh", "woodland ".repeat(30))),
            Err(Refusal::Path)
        );
    }
}
