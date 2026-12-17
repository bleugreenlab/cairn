//! Web fetch behind `read http(s)://`.
//!
//! The `web-fetch` slot's contract lives here: the built-in **Regular** fetch
//! (the zero-config default), guidance when the selected provider cannot run,
//! the one failure text every provider shares, and the content-type-aware
//! markdown conversion. Which provider answers, and how its request and
//! response look, is a pack declaration resolved by [`cairn_core::web_providers`]:
//! an HTTP adapter run by [`cairn_packs::provider::http`], or an MCP-tool
//! binding called through the readiness-gated MCP layer. There is no
//! per-provider code here.
//!
//! A provider failure (non-2xx, `success: false`, a refused tool call) is an
//! `Err`, so the read renders as `[error]`. A configuration gap (not
//! installed, no key, not authorized, needs setup, MCP server not connected)
//! is `Ok` guidance naming the Library.
//!
//! The pipeline itself (the Regular fetch, content-type gating, main-content
//! extraction, HTML to markdown) is [`cairn_web`]; this module only chooses
//! who answers, and whether a Regular page that turned out client-rendered is
//! worth rendering in the desktop's private webview. Pack providers never
//! escalate: the operator chose them, and the ones that render do so on their
//! own side. PDF targets are handled by [`super::pdf`], not here.
//!
//! A GitHub pull request, issue, listing or release address is answered by
//! [`cairn_web::github`] before any provider: a provider is the operator's
//! choice of scraper, and the reader does not scrape, it reads GitHub's own
//! data. `?full` skips it. When the API cannot answer, the read takes the
//! ordinary path with a line saying why above it; a private or missing
//! repository is an `Err` naming the `gh` command a run request can use.

// The engine sends web requests with its reqwest (0.12), so its responses
// are read with that version.
use cairn_packs::provider::http::{self, HttpAdapter, Inputs, MarkdownFailure, ResponseMapping};
use cairn_packs::provider::{Adapter, CredentialKind, Slot};
use reqwest_oauth as reqwest;

use cairn_web::PageKind;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::web_providers::choices::{self, Gap};
use cairn_core::web_providers::{self, McpOutcome, Resolved, LIBRARY_LOCATION};
use cairn_core_base::browsers::{self, RenderFor};

/// Convert an `http(s)://` target to markdown via the active fetch provider.
/// `mode` reaches every path that converts HTML itself; a provider that
/// returns its own markdown decides its own extraction.
pub(crate) async fn read_fetch_markdown(
    orch: &Orchestrator,
    target: &str,
    mode: cairn_web::Mode,
) -> Result<String, String> {
    let Some(address) = github_address(target, mode) else {
        return provider_fetch(orch, target, mode).await;
    };
    let unavailable = match cairn_web::github::read(&address, cairn_web::github::API_BASE).await {
        Ok(text) => return Ok(text),
        Err(cairn_web::github::Failure::NotFound(guidance)) => return Err(guidance),
        Err(cairn_web::github::Failure::Unavailable(line)) => line,
    };
    match provider_fetch(orch, target, mode).await {
        Ok(page) => Ok(format!("{unavailable}\n\n{page}")),
        Err(error) => Err(format!("{unavailable}\n{error}")),
    }
}

/// The GitHub reader's address for `target`, unless the read asked for the
/// whole page.
fn github_address(target: &str, mode: cairn_web::Mode) -> Option<cairn_web::github::Address> {
    match mode {
        cairn_web::Mode::Main => cairn_web::github::Address::parse(target),
        cairn_web::Mode::Full => None,
    }
}

/// The page path: the selected provider, or the built-in fetch.
async fn provider_fetch(
    orch: &Orchestrator,
    target: &str,
    mode: cairn_web::Mode,
) -> Result<String, String> {
    match web_providers::resolve(&orch.config_dir, Slot::WebFetch) {
        Resolved::Unconfigured => regular_fetch(orch, target, mode).await,
        Resolved::NotInstalled { name } => Ok(not_installed_message(&name)),
        Resolved::Invalid { name, error } => Err(format!(
            "The web-fetch provider `{name}` is installed, but its declaration does not \
             load: {error}. Update or reinstall it from {LIBRARY_LOCATION}."
        )),
        Resolved::Provider(mut active) => pack_fetch(orch, &mut active, target, mode).await,
    }
}

/// The built-in Regular fetch. A page that holds its content reads exactly as
/// a static fetch always has. A client-rendered shell or a bot check is
/// rendered in the desktop's private webview when the target is a public https
/// destination, and the output's `Fetched:` line says what happened: rendered,
/// or the static page with the reason rendering was refused or unavailable.
async fn regular_fetch(
    orch: &Orchestrator,
    target: &str,
    mode: cairn_web::Mode,
) -> Result<String, String> {
    let fetched = cairn_web::fetch(target).await?;
    let url = fetched.url.as_str();
    let page = cairn_web::convert(&fetched.content_type, &fetched.bytes, url, mode)?;
    let static_kind = match page.kind {
        PageKind::Content => return Ok(page.render(url, None)),
        PageKind::Shell(reason) => format!("a client-rendered shell ({reason})"),
        PageKind::Challenge(vendor) => format!("a {vendor} bot check"),
    };
    // A bot check's script runs quietly for seconds before it navigates to
    // the page, so the render holds while the document is still the check,
    // and gets the longer cap.
    let reason = match page.kind {
        PageKind::Challenge(_) => RenderFor::Challenge {
            title: page.title.as_deref(),
        },
        _ => RenderFor::Shell,
    };
    let attempt = match render_target_allowed(url).await {
        Err(refusal) => Err(format!("refused: {refusal}")),
        Ok(()) => browsers::render_page(
            orch.browser_command_tx.as_ref(),
            &orch.browser_bridge_responses,
            url,
            reason,
        )
        .await
        .map_err(|cause| format!("unavailable: {cause}")),
    };
    let rendered = match attempt {
        Ok(rendered) => rendered,
        Err(why) => {
            return match page.kind {
                PageKind::Challenge(vendor) => Err(format!(
                "Blocked: {url} served a {vendor} bot check (HTTP {}), and rendering was {why}.",
                fetched.status
            )),
                PageKind::Shell(reason) => Ok(page.render(
                    url,
                    Some(&format!(
                        "static; the page looks client-rendered ({reason}) but rendering was {why}"
                    )),
                )),
                PageKind::Content => unreachable!("content returned above"),
            }
        }
    };
    // The rendered document arrives whole: judged with its scripts, then
    // converted without them.
    let final_url = rendered.url.as_str();
    let verdict = cairn_web::page_kind(&rendered.html);
    let html = cairn_web::without_noise(&rendered.html);
    let page = cairn_web::convert("text/html", html.as_bytes(), final_url, mode)?;
    if let PageKind::Challenge(vendor) = verdict {
        return Err(format!(
            "Blocked: {url} served a {vendor} bot check even after rendering in WebKit; its \
             content is not available to a fetch."
        ));
    }
    let cold = if rendered.cold { ", cold" } else { "" };
    let partial = if rendered.settled {
        String::new()
    } else {
        format!(
            "; still loading at the {} s cap, may be partial",
            reason.cap().as_secs()
        )
    };
    Ok(page.render(
        final_url,
        Some(&format!(
            "rendered with WebKit (private desktop webview, {} ms{cold}{partial}); static fetch \
             was {static_kind}",
            rendered.elapsed_ms
        )),
    ))
}

/// Whether a page may be rendered: its JavaScript runs on the operator's
/// machine, so the target must be https, a public name, and resolve only to
/// public addresses. An address literal is refused too, since the renderer's
/// isolation rules block every one. A static fetch has no such limit: it runs
/// no page code, and agents use it on their own local servers.
async fn render_target_allowed(url: &str) -> Result<(), String> {
    let parsed = url::Url::parse(url).map_err(|error| format!("`{url}` is not a URL ({error})"))?;
    let host = parsed.host_str().unwrap_or_default().to_string();
    let refusal = || format!("{host} is not a public https destination");
    let name = match parsed.host() {
        Some(url::Host::Domain(name))
            if parsed.scheme() == "https"
                && cairn_common::net::is_public_host(&url::Host::Domain(name)) =>
        {
            name.to_string()
        }
        _ => return Err(refusal()),
    };
    let port = parsed.port_or_known_default().unwrap_or(443);
    let addresses: Vec<_> = tokio::net::lookup_host((name.as_str(), port))
        .await
        .map_err(|error| format!("{host} did not resolve ({error})"))?
        .collect();
    // Every address, not just the first: a name with one private address
    // among public ones would let the renderer reach it.
    if addresses.is_empty()
        || !addresses
            .iter()
            .all(|address| cairn_common::net::is_public_ip(address.ip()))
    {
        return Err(refusal());
    }
    Ok(())
}

fn not_installed_message(name: &str) -> String {
    format!(
        "The web-fetch provider `{name}` is selected but not installed. Install it from \
         {LIBRARY_LOCATION}, or select Regular there."
    )
}

fn no_key_message(label: &str) -> String {
    format!("No API key set for {label} web fetch. Add it in {LIBRARY_LOCATION}.")
}

fn not_authorized_message(label: &str) -> String {
    format!("{label} web fetch is not authorized. Connect it in {LIBRARY_LOCATION}.")
}

fn no_credential_message(label: &str, kind: &CredentialKind) -> String {
    match kind {
        CredentialKind::Secret { .. } => no_key_message(label),
        CredentialKind::OAuth { .. } => not_authorized_message(label),
    }
}

fn needs_option_message(label: &str, option: &str) -> String {
    format!("{label} web fetch needs its {option}. Set it in {LIBRARY_LOCATION}.")
}

fn not_connected_message(label: &str, server: &str) -> String {
    format!(
        "{label} web fetch needs its MCP server `{server}` connected. Connect it in \
         {LIBRARY_LOCATION}."
    )
}

/// A pack's web-fetch provider: a required choice the credential can fill is
/// filled, any other required option left blank is guidance, then the adapter
/// runs.
async fn pack_fetch(
    orch: &Orchestrator,
    active: &mut web_providers::Active,
    target: &str,
    mode: cairn_web::Mode,
) -> Result<String, String> {
    let label = active.provider.provider.label.clone();
    match choices::fill_required(&orch.config_dir, active).await {
        Gap::Ready => {}
        Gap::Blank(option) => return Ok(needs_option_message(&label, &option)),
        Gap::Credential(kind) => return Ok(no_credential_message(&label, &kind)),
        gap => {
            return choices::choice_guidance(&label, "web fetch", &gap)
                .expect("every other gap is a choice gap")
        }
    }
    let active = &*active;
    let provider = &active.provider;
    let label = label.as_str();
    match &provider.provider.adapter {
        Adapter::Http(adapter) => http_fetch(active, adapter, target, mode).await,
        Adapter::Mcp(binding) => {
            let inputs = Inputs {
                query: None,
                target: Some(target),
                credential: "",
                options: &active.options,
            };
            match web_providers::mcp_call(orch, provider, binding, &inputs).await? {
                McpOutcome::Text(text) => Ok(text),
                McpOutcome::NotConnected => Ok(not_connected_message(label, &binding.server)),
            }
        }
    }
}

/// An HTTP provider: its declared request, the credential sent only to the
/// hosts it lists, and the response read by the slot's contract.
async fn http_fetch(
    active: &web_providers::Active,
    adapter: &HttpAdapter,
    target: &str,
    mode: cairn_web::Mode,
) -> Result<String, String> {
    let provider = &active.provider;
    let label = provider.provider.label.as_str();
    let Some(credential) = &provider.credential else {
        return Err(format!(
            "The {label} web-fetch provider names no credential"
        ));
    };
    let Some(token) =
        web_providers::credential_value(&provider.pack, credential, "web fetch request").await?
    else {
        return Ok(no_credential_message(label, &credential.kind));
    };
    let prepared = http::prepare(
        &provider.provider,
        adapter,
        &Inputs {
            query: None,
            target: Some(target),
            credential: token.expose(),
            options: &active.options,
        },
    );
    let resp = web_providers::send(
        &provider.pack,
        credential,
        &prepared,
        std::time::Duration::from_secs(30),
    )
    .await
    .map_err(|e| format!("Failed to fetch `{target}` via {label}: {e}"))?;
    let status = resp.status().as_u16();
    let retry_after = header(&resp, reqwest::header::RETRY_AFTER);
    let content_type = header(&resp, reqwest::header::CONTENT_TYPE).unwrap_or_default();
    let body = resp
        .bytes()
        .await
        .map_err(|e| format!("Failed to read the {label} response for `{target}`: {e}"))?;
    provider_response(
        label,
        &adapter.response,
        target,
        &Response {
            status,
            retry_after: retry_after.as_deref(),
            content_type: &content_type,
            body: &body,
        },
        mode,
    )
}

fn header(resp: &reqwest::Response, name: reqwest::header::HeaderName) -> Option<String> {
    resp.headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

/// A provider's HTTP response, separated from the network so the slot's
/// contract is testable.
struct Response<'a> {
    status: u16,
    retry_after: Option<&'a str>,
    content_type: &'a str,
    body: &'a [u8],
}

/// The slot's contract for a provider response. Non-2xx is one failure text
/// for every provider, carrying the declared error detail (else the start of
/// the body) and, on a 429, the `Retry-After` the provider sent.
fn provider_response(
    label: &str,
    mapping: &ResponseMapping,
    target: &str,
    response: &Response<'_>,
    mode: cairn_web::Mode,
) -> Result<String, String> {
    let text = String::from_utf8_lossy(response.body);
    if !(200..300).contains(&response.status) {
        let detail = match mapping {
            ResponseMapping::MarkdownJson(mapping) => http::error_detail(mapping, &text),
            _ => None,
        }
        .or_else(|| {
            let snippet: String = text.chars().take(200).collect();
            let snippet = snippet.trim();
            (!snippet.is_empty()).then(|| snippet.to_string())
        })
        .map(|detail| format!(" — {detail}"))
        .unwrap_or_default();
        let retry = match response.retry_after {
            Some(value) if response.status == 429 => format!(" Retry-After: {value}."),
            _ => String::new(),
        };
        return Err(format!(
            "{label} fetch of `{target}` failed: HTTP {}{detail}.{retry}",
            response.status
        ));
    }
    match mapping {
        ResponseMapping::MarkdownBody => {
            cairn_web::body_to_markdown(response.content_type, response.body, target, mode)
        }
        ResponseMapping::MarkdownJson(mapping) => {
            http::map_markdown(mapping, &text).map_err(|failure| match failure {
                MarkdownFailure::Unsuccessful(detail) => format!(
                    "{label} fetch of `{target}` failed: {}",
                    detail.as_deref().unwrap_or("the request was unsuccessful")
                ),
                MarkdownFailure::Missing => {
                    format!("{label} returned no markdown for `{target}`.")
                }
                MarkdownFailure::Shape(error) => {
                    format!("{label} returned an unexpected response for `{target}`: {error}")
                }
            })
        }
        ResponseMapping::Search(_) => Err(format!(
            "The {label} web-fetch provider maps search results, not markdown"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_packs::provider::{load_pack_provider, PackProvider};
    use serde_json::Value;
    use std::path::Path;

    fn bundled(pack: &str) -> PackProvider {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../packs")
            .join(pack);
        load_pack_provider(&root, pack, Slot::WebFetch)
            .unwrap()
            .unwrap()
    }

    fn goldens() -> Value {
        serde_json::from_str(include_str!(
            "../../../cairn-packs/src/provider/testdata/fetch_goldens.json"
        ))
        .unwrap()
    }

    fn now(case: &Value) -> Value {
        let mut case = case.clone();
        if let Some(Value::Object(changed)) = case.get("now").cloned() {
            for (key, value) in changed {
                case[key.as_str()] = value;
            }
        }
        case
    }

    /// `?full` means the page, so it is the way past the GitHub reader.
    #[test]
    fn a_full_read_of_a_github_address_takes_the_page_path() {
        let pull = "https://github.com/jundot/omlx/pull/5777";
        assert!(github_address(pull, cairn_web::Mode::Main).is_some());
        assert!(github_address(pull, cairn_web::Mode::Full).is_none());
        assert!(github_address("https://example.com/pull/1", cairn_web::Mode::Main).is_none());
    }

    /// What an agent read from each captured response before the port is what
    /// it reads after it, except where a case records a deliberate change.
    #[test]
    fn every_captured_response_reads_as_recorded() {
        let goldens = goldens();
        let target = goldens["target"].as_str().unwrap();
        for case in goldens["responses"].as_array().unwrap() {
            let case = now(case);
            let pack = case["provider"].as_str().unwrap();
            let provider = bundled(pack);
            let got = provider_response(
                &provider.provider.label,
                &provider.provider.http().unwrap().response,
                target,
                &Response {
                    status: case["status"].as_u64().unwrap() as u16,
                    retry_after: case["retryAfter"].as_str(),
                    content_type: case["contentType"].as_str().unwrap_or("application/json"),
                    body: case["body"].as_str().unwrap().as_bytes(),
                },
                cairn_web::Mode::Main,
            );
            match (case.get("ok").and_then(Value::as_str), got) {
                (Some(ok), Ok(text)) => assert_eq!(text, ok, "{pack}: {}", case["body"]),
                (None, Err(error)) => assert_eq!(
                    error,
                    case["err"].as_str().unwrap(),
                    "{pack}: {}",
                    case["body"]
                ),
                (want, got) => panic!("{pack}: wanted {want:?}, got {got:?}"),
            }
        }
    }
}
