use cairn_core::web_providers::oauth::{granted_scopes, issuer_of};

#[test]
fn an_absent_token_scope_means_everything_requested() {
    let requested = vec!["a.read".to_string(), "b.write".to_string()];
    assert_eq!(granted_scopes(None, &requested), requested);
    assert_eq!(granted_scopes(Some("  "), &requested), requested);
    assert_eq!(granted_scopes(Some("a.read"), &requested), vec!["a.read"]);
}

#[test]
fn the_issuer_is_the_authorize_origin() {
    assert_eq!(
        issuer_of("https://dash.example.test/oauth2/auth").as_deref(),
        Some("https://dash.example.test")
    );
}
