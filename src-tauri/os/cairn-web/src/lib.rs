mod classify;
mod extract;
pub mod github;

pub use classify::{page_kind, PageKind, ShellReason, NOSCRIPT_MAX_CHARS, SHELL_MAX_CHARS};
pub use extract::{html_to_markdown, without_noise, Page};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Main,
    Full,
}

// WHY: some sites route on Accept alone; crates.io answers */* as an API call, a bodiless 404.
const ACCEPT: &str =
    "text/html,application/xhtml+xml,text/markdown;q=0.9,text/plain;q=0.8,*/*;q=0.5";

#[derive(Debug, Clone)]
pub struct Fetched {
    pub url: String,
    pub status: u16,
    pub content_type: String,
    pub bytes: Vec<u8>,
}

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

pub fn pdf_text(bytes: &[u8]) -> Result<String, String> {
    pdf_extract::extract_text_from_mem(bytes).map_err(|error| error.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Converted {
    pub title: Option<String>,
    pub markdown: String,
    pub kept_percent: Option<u8>,
    pub kind: PageKind,
    html: bool,
}

impl Converted {
    pub fn render(&self, url: &str, fetched: Option<&str>) -> String {
        if !self.html {
            return self.markdown.clone();
        }
        let fetched = fetched
            .map(|how| format!("\nFetched: {how}"))
            .unwrap_or_default();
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

pub fn body_to_markdown(
    content_type: &str,
    bytes: &[u8],
    url: &str,
    mode: Mode,
) -> Result<String, String> {
    convert(content_type, bytes, url, mode).map(|page| page.render(url, None))
}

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

    fn prose(topic: &str) -> String {
        format!(
            "<p>{}</p>",
            format!("{topic} is described in enough detail here to read as prose. ").repeat(6)
        )
    }

    #[test]
    fn bodies_convert_by_content_type_and_html_by_mode() {
        body_to_markdown("image/png", b"\x89PNG\r\n\x1a\n", "https://x/y", Mode::Main).unwrap_err();
        body_to_markdown("", b"\xff\xfe\x00\x01", "https://x/y", Mode::Main).unwrap_err();
        body_to_markdown("text/plain", b"head\0tail", "https://x/y", Mode::Main).unwrap_err();
        body_to_markdown("application/pdf", b"not a pdf", "https://x/y", Mode::Main).unwrap_err();

        for mode in [Mode::Main, Mode::Full] {
            let json = body_to_markdown("application/json", b"{\"a\":1}", "u", mode).unwrap();
            assert_eq!(json, "{\"a\":1}");
            let unknown = body_to_markdown("", b"plain words", "u", mode).unwrap();
            assert_eq!(unknown, "plain words");
        }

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

        let form = "<html><head><title>Sign in</title></head><body><form>\
                    <label>Email</label><input name=\"email\"><button>Sign in</button></form>\
                    <a href=\"/forgot\">Forgot password</a></body></html>";
        let main = body_to_markdown("text/html", form.as_bytes(), url, Mode::Main).unwrap();
        let full = body_to_markdown("text/html", form.as_bytes(), url, Mode::Full).unwrap();
        assert_eq!(main, full);
        assert!(main.starts_with("# Sign in\n\nURL: ") && main.contains("Forgot password"));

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

    // WHY: regression test for GHSA-6fj4-rcr3-r7rr, a stack overflow in lopdf <= 0.41.
    #[test]
    fn deeply_nested_pdf_returns_instead_of_overflowing_the_stack() {
        let bytes = deeply_nested_array_pdf(20_000);
        if let Ok(text) = pdf_text(&bytes) {
            assert!(text.trim().is_empty(), "unexpected text: {text:?}");
        }
    }
}
