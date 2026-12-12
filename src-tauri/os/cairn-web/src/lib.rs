//! Cairn's one page-to-markdown pipeline.
//!
//! Everything that turns a fetched page into text an agent reads goes through
//! here: the built-in plain HTTP fetch, content-type gating with binary
//! refusal, PDF text extraction, main-content extraction, and HTML to
//! markdown. Its consumers are the `read https://...` web fetch, the shared
//! browser's read (which hands over its live DOM), and any future rendered
//! fetch. Provider choice, credentials and pack adapters are not here: they
//! depend on configuration and live in cairn-core.
//!
//! [`Mode`] is the one switch between the whole page and its main content;
//! each consumer picks its own default.
//!
//! Site readers live here too: [`github`] answers GitHub's pull request,
//! issue, listing and release pages from the site's public API, because the
//! same content scraped as HTML is mostly site chrome.

mod classify;
mod extract;
pub mod github;

pub use classify::{page_kind, PageKind, ShellReason, NOSCRIPT_MAX_CHARS, SHELL_MAX_CHARS};
pub use extract::{html_to_markdown, without_noise, Page};

/// How much of an HTML page a conversion keeps. Bodies that are not HTML are
/// never extracted from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// The page's main content (Readability), falling back to the whole page
    /// when extraction finds no article or keeps too little of it.
    Main,
    /// The whole page.
    Full,
}

/// What the built-in fetch asks for: a page first. Some sites route on
/// `Accept` alone (crates.io serves its page for `text/html` and answers `*/*`
/// as an API call, a bodiless 404), so the default `*/*` is not enough.
const ACCEPT: &str =
    "text/html,application/xhtml+xml,text/markdown;q=0.9,text/plain;q=0.8,*/*;q=0.5";

/// A page as the built-in fetch received it.
#[derive(Debug, Clone)]
pub struct Fetched {
    /// The page's own address after redirects: the base its relative links
    /// resolve against, and the URL the output names.
    pub url: String,
    pub status: u16,
    pub content_type: String,
    pub bytes: Vec<u8>,
}

/// The built-in plain-HTTP fetch: a GET on the shared client (which supplies
/// Cairn's User-Agent). A non-2xx answer is an `Err` carrying the start of its
/// body, except a bot-check page: bot checks answer 403 or 503, and the caller
/// may still get past one by rendering it, so it comes back with its status.
pub async fn fetch(target: &str) -> Result<Fetched, String> {
    let resp = cairn_tls::client()
        .get(target)
        .header(reqwest::header::ACCEPT, ACCEPT)
        .send()
        .await
        .map_err(|e| format!("Failed to fetch `{target}`: {e}"))?;
    let status = resp.status();
    let url = resp.url().to_string();
    let content_type = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| format!("Failed to read response from `{target}`: {e}"))?;
    let fetched = Fetched {
        url,
        status: status.as_u16(),
        content_type,
        bytes: bytes.to_vec(),
    };
    if !status.is_success() {
        let challenged = convert(
            &fetched.content_type,
            &fetched.bytes,
            &fetched.url,
            Mode::Full,
        )
        .is_ok_and(|page| matches!(page.kind, PageKind::Challenge(_)));
        if challenged {
            return Ok(fetched);
        }
        let snippet: String = String::from_utf8_lossy(&bytes).chars().take(200).collect();
        let tail = if snippet.trim().is_empty() {
            String::new()
        } else {
            format!(" — {}", snippet.trim())
        };
        return Err(format!(
            "Fetch of `{target}` failed: HTTP {}{tail}",
            status.as_u16()
        ));
    }
    Ok(fetched)
}

/// Download a PDF and extract its text, whatever content type it is served
/// with: the caller has already decided the target is a PDF.
pub async fn fetch_pdf_text(url: &str) -> Result<String, String> {
    let resp = cairn_tls::client()
        .get(url)
        .send()
        .await
        .map_err(|e| format!("Failed to download `{url}`: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!(
            "Download of `{url}` failed: HTTP {}",
            resp.status().as_u16()
        ));
    }
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| format!("Failed to read `{url}`: {e}"))?;
    pdf_text(&bytes).map_err(|e| format!("Failed to extract text from `{url}`: {e}"))
}

/// Extract the text of PDF bytes. `Err` is the extractor's own message, for
/// the caller to frame.
pub fn pdf_text(bytes: &[u8]) -> Result<String, String> {
    pdf_extract::extract_text_from_mem(bytes).map_err(|error| error.to_string())
}

/// A converted body, with what the page turned out to be.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Converted {
    /// An HTML page's title, when it has one.
    pub title: Option<String>,
    /// The markdown, or a body that is not HTML as it came.
    pub markdown: String,
    /// See [`Page::kept_percent`].
    pub kept_percent: Option<u8>,
    /// [`PageKind::Content`] for every body that is not HTML.
    pub kind: PageKind,
    /// Whether the body was HTML, and so is rendered under a header.
    html: bool,
}

impl Converted {
    /// The text an agent reads. An HTML page is headed with its title and URL;
    /// `fetched`, when given, adds a `Fetched:` line saying how the page was
    /// obtained. An ordinary static fetch passes `None` and reads exactly as it
    /// always has. A body that is not HTML is returned untouched.
    pub fn render(&self, url: &str, fetched: Option<&str>) -> String {
        if !self.html {
            return self.markdown.clone();
        }
        let fetched = fetched
            .map(|how| format!("\nFetched: {how}"))
            .unwrap_or_default();
        // Main content is a default the reader did not choose, so a read that
        // cut the page says so in the body itself, where it survives the
        // affordance block collapsing on repeat reads. A fallback cut nothing.
        let cut = self
            .kept_percent
            .map(|kept| {
                format!(
                    "\nMain content (kept ~{kept}% of page text); add ?full for the whole page."
                )
            })
            .unwrap_or_default();
        let markdown = &self.markdown;
        match self.title.as_deref() {
            Some(title) => format!("# {title}\n\nURL: {url}{fetched}{cut}\n\n{markdown}"),
            None => format!("URL: {url}{fetched}{cut}\n\n{markdown}"),
        }
    }
}

/// Turn a fetched body into markdown, refusing anything that is not text.
/// `url` is the page's address: the base for its links and the URL an HTML
/// page's output is headed with.
pub fn body_to_markdown(
    content_type: &str,
    bytes: &[u8],
    url: &str,
    mode: Mode,
) -> Result<String, String> {
    convert(content_type, bytes, url, mode).map(|page| page.render(url, None))
}

/// Convert a fetched body, refusing anything that is not text, and say what
/// kind of page it was.
///
/// A tool result is conversation: whatever this returns is persisted into the
/// agent's transcript and replayed on every later turn. Decoded binary was
/// observed corrupting a stored conversation outright — a PDF fetched here (a
/// PDF URL whose path carries no `.pdf` suffix routes to web fetch, not to the
/// PDF service) was passed through as bytes and broke the harness's transcript
/// across thirteen lines, destroying a tool result. So a PDF is extracted like
/// any other PDF, and a body that is not text at all becomes guidance instead of
/// noise.
pub fn convert(
    content_type: &str,
    bytes: &[u8],
    url: &str,
    mode: Mode,
) -> Result<Converted, String> {
    let plain = |text: String| Converted {
        title: None,
        markdown: text,
        kept_percent: None,
        kind: PageKind::Content,
        html: false,
    };
    let kind = content_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_lowercase();

    if kind == "application/pdf" || kind == "application/x-pdf" {
        return pdf_text(bytes)
            .map(plain)
            .map_err(|e| format!("Failed to extract text from the PDF at `{url}`: {e}"));
    }
    if !kind.is_empty() && !is_textual_type(&kind) {
        return Err(format!(
            "`{url}` returned {kind} ({} bytes), which is not text. Fetch a textual representation, or download it with `run` and read the file.",
            bytes.len()
        ));
    }
    // An absent or lying content type is common, so the bytes get the final say.
    let body = std::str::from_utf8(bytes).map_err(|_| {
        format!(
            "`{url}` returned {} bytes that are not valid UTF-8 text. Fetch a textual representation, or download it with `run` and read the file.",
            bytes.len()
        )
    })?;
    if body.contains('\0') {
        return Err(format!(
            "`{url}` returned binary content ({} bytes). Fetch a textual representation, or download it with `run` and read the file.",
            bytes.len()
        ));
    }
    if !kind.contains("html") {
        return Ok(plain(body.to_string()));
    }
    let page = html_to_markdown(body, Some(url), mode);
    Ok(Converted {
        title: page.title,
        markdown: page.markdown.trim().to_string(),
        kept_percent: page.kept_percent,
        kind: page.kind,
        html: true,
    })
}

/// Whether a content type carries text an agent can read. Everything outside
/// this set is refused rather than decoded.
fn is_textual_type(kind: &str) -> bool {
    kind.starts_with("text/")
        || [
            "json",
            "xml",
            "html",
            "javascript",
            "ecmascript",
            "markdown",
            "yaml",
            "csv",
            "x-www-form-urlencoded",
        ]
        .iter()
        .any(|textual| kind.contains(textual))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Paragraphs long enough for Readability to take as an article.
    fn prose(topic: &str) -> String {
        format!(
            "<p>{}</p>",
            format!("{topic} is described in enough detail here to read as prose. ").repeat(6)
        )
    }

    /// What a body becomes is decided by its content type and, for HTML, by
    /// the mode: binary is refused, text passes through untouched, and HTML
    /// converts under its title and URL, as main content or whole.
    #[test]
    fn bodies_convert_by_content_type_and_html_by_mode() {
        // Binary is refused rather than decoded into the conversation.
        body_to_markdown("image/png", b"\x89PNG\r\n\x1a\n", "https://x/y", Mode::Main).unwrap_err();
        // No content type at all: the bytes decide.
        body_to_markdown("", b"\xff\xfe\x00\x01", "https://x/y", Mode::Main).unwrap_err();
        // Decodable but NUL-bearing: still binary, still refused.
        body_to_markdown("text/plain", b"head\0tail", "https://x/y", Mode::Main).unwrap_err();
        // A PDF that does not parse is an extraction error, never its bytes.
        body_to_markdown("application/pdf", b"not a pdf", "https://x/y", Mode::Main).unwrap_err();

        // Neither mode touches a body that is not HTML.
        for mode in [Mode::Main, Mode::Full] {
            let json = body_to_markdown("application/json", b"{\"a\":1}", "u", mode).unwrap();
            assert_eq!(json, "{\"a\":1}");
            let unknown = body_to_markdown("", b"plain words", "u", mode).unwrap();
            assert_eq!(unknown, "plain words");
        }

        // An article: navigation and footer go, and every section heading
        // stays, including a self-anchored one (mdBook, MDN) and one in a
        // wrapper with an edit link (Wikipedia).
        let page = format!(
            "<html><head><title>Ownership</title></head><body>\
             <nav class=\"sidebar\"><a href=\"/pricing\">Pricing sentinel</a></nav>\
             <main><h1>Ownership</h1>{}\
             <h2 id=\"rules\"><a class=\"header\" href=\"#rules\">Ownership Rules</a></h2>{}\
             <div class=\"mw-heading mw-heading2\"><h2 id=\"scope\">Variable Scope</h2>\
             <span class=\"mw-editsection\"><a href=\"/edit\">edit</a></span></div>{}</main>\
             <footer class=\"footer\">Footer sentinel</footer></body></html>",
            prose("Memory"),
            prose("Each value"),
            prose("A scope")
        );
        let url = "https://x/book/ch4.html";
        let main = body_to_markdown("text/html", page.as_bytes(), url, Mode::Main).unwrap();
        assert!(
            main.starts_with(&format!("# Ownership\n\nURL: {url}\nMain content (kept ~")),
            "{main}"
        );
        assert!(main.contains("\n## Ownership Rules\n"), "{main}");
        assert!(main.contains("\n## Variable Scope\n"), "{main}");
        assert!(main.contains("A scope is described"), "{main}");
        assert!(!main.contains("Pricing sentinel"), "{main}");
        assert!(!main.contains("Footer sentinel"), "{main}");
        let full = body_to_markdown("text/html", page.as_bytes(), url, Mode::Full).unwrap();
        assert!(full.contains("Pricing sentinel") && full.contains("Footer sentinel"));

        assert!(!full.contains("Main content (kept"), "{full}");

        // A page with no article falls back to the whole page, never to less,
        // and its header claims no cut.
        let form = "<html><head><title>Sign in</title></head><body><form>\
                    <label>Email</label><input name=\"email\"><button>Sign in</button></form>\
                    <a href=\"/forgot\">Forgot password</a></body></html>";
        let main = body_to_markdown("text/html", form.as_bytes(), url, Mode::Main).unwrap();
        let full = body_to_markdown("text/html", form.as_bytes(), url, Mode::Full).unwrap();
        assert_eq!(main, full);
        assert!(main.starts_with("# Sign in\n\nURL: ") && main.contains("Forgot password"));

        // Each page says what it is: the article is content, a script-only
        // page with an empty mount node is a shell, and Cloudflare's
        // interstitial is a bot check.
        let kind = |html: &str| convert("text/html", html.as_bytes(), url, Mode::Main).unwrap();
        assert_eq!(kind(&page).kind, PageKind::Content);
        assert_eq!(kind(form).kind, PageKind::Content);
        let shell = kind(
            "<html><head><title>App</title><script src=\"/app.js\"></script></head>\
             <body><div id=\"root\"></div></body></html>",
        );
        assert!(matches!(shell.kind, PageKind::Shell(_)), "{shell:?}");
        let challenge = kind(
            "<html><head><title>Just a moment...</title></head><body>\
             <noscript>Enable JavaScript and cookies to continue</noscript>\
             <script>window._cf_chl_opt={}</script></body></html>",
        );
        assert_eq!(challenge.kind, PageKind::Challenge("cloudflare"));
        // A rendered document is judged whole, then converted without its
        // noise: DataDome may name itself only inside a script, which
        // stripping removes along with the evidence.
        let datadome = "<html><head><title>example.com</title></head><body>\
                        <p>Please enable JS and disable any ad blocker</p>\
                        <script>var dd={'host':'geo.captcha-delivery.com'}</script></body></html>";
        assert_eq!(page_kind(datadome), PageKind::Challenge("datadome"));
        let stripped = without_noise(datadome);
        assert!(!stripped.contains("captcha-delivery"), "{stripped}");
        assert!(stripped.contains("Please enable JS"), "{stripped}");
        assert_ne!(page_kind(&stripped), PageKind::Challenge("datadome"));
        let json = convert("application/json", b"{}", url, Mode::Main).unwrap();
        assert_eq!(json.kind, PageKind::Content);

        // Only a page that was rendered, or wanted rendering, says how it was
        // fetched; an ordinary read is unchanged.
        assert_eq!(kind(form).render(url, None), main);
        let rendered = kind(form).render(url, Some("rendered with WebKit"));
        assert!(
            rendered.starts_with(&format!(
                "# Sign in\n\nURL: {url}\nFetched: rendered with WebKit\n\n"
            )),
            "{rendered}"
        );
        assert_eq!(json.render(url, Some("rendered")), "{}");
    }

    /// A small, well-formed PDF whose only object is `depth` nested arrays. The
    /// xref offsets are exact so the parser reaches the object body rather than
    /// bailing on a broken cross-reference table.
    fn deeply_nested_array_pdf(depth: usize) -> Vec<u8> {
        let mut pdf = b"%PDF-1.7\n".to_vec();
        let object_offset = pdf.len();
        pdf.extend_from_slice(b"1 0 obj\n");
        pdf.extend(std::iter::repeat_n(b'[', depth));
        pdf.extend(std::iter::repeat_n(b']', depth));
        pdf.extend_from_slice(b"\nendobj\n");
        let xref_offset = pdf.len();
        pdf.extend_from_slice(
            format!(
                "xref\n0 2\n0000000000 65535 f \n{object_offset:010} 00000 n \n\
                 trailer\n<< /Size 2 /Root 1 0 R >>\nstartxref\n{xref_offset}\n%%EOF\n"
            )
            .as_bytes(),
        );
        pdf
    }

    /// GHSA-6fj4-rcr3-r7rr / RUSTSEC-2026-0187: lopdf <= 0.41 recursed without
    /// bound on nested arrays, so a ~40 KB input like this one overflowed the
    /// stack and aborted the whole process (uncatchable by `catch_unwind`).
    /// Extraction runs in the orchestrator process, so reaching the assertion at
    /// all — with either verdict — is the property under test.
    #[test]
    fn deeply_nested_pdf_returns_instead_of_overflowing_the_stack() {
        let bytes = deeply_nested_array_pdf(20_000);
        // A PDF with no page tree may be rejected or read as empty; either is
        // fine, but it must not yield text.
        if let Ok(text) = pdf_text(&bytes) {
            assert!(text.trim().is_empty(), "unexpected text: {text:?}");
        }
    }
}
