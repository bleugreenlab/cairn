use std::borrow::Cow;
use std::path::Path;

use cairn_packs::provider::http::Inputs;
use cairn_packs::provider::{Adapter, Slot};

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::web_providers::{self, McpOutcome, Resolved, LIBRARY_LOCATION};

pub(crate) fn is_pdf_url(url: &str) -> bool {
    url.split('?')
        .next()
        .unwrap_or(url)
        .to_lowercase()
        .ends_with(".pdf")
}

pub(crate) fn is_pdf_path(path: &Path) -> bool {
    path.extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| extension.eq_ignore_ascii_case("pdf"))
}

pub(crate) fn file_text_bytes<'a>(path: &Path, bytes: &'a [u8]) -> Result<Cow<'a, [u8]>, String> {
    if !is_pdf_path(path) {
        return Ok(Cow::Borrowed(bytes));
    }
    cairn_web::pdf_text(bytes)
        .map(|text| Cow::Owned(text.into_bytes()))
        .map_err(|error| format!("Failed to extract text from PDF: {error}"))
}

pub(crate) async fn read_pdf_url_markdown(
    orch: &Orchestrator,
    url: &str,
) -> Result<String, String> {
    match web_providers::resolve(&orch.config_dir, Slot::Pdf) {
        Resolved::Unconfigured => cairn_web::fetch_pdf_text(url).await,
        Resolved::NotInstalled { name } => Ok(format!(
            "The PDF provider `{name}` is selected but not installed. Install it from \
             {LIBRARY_LOCATION}, or select Local there."
        )),
        Resolved::Invalid { name, error } => Err(format!(
            "The PDF provider `{name}` is installed, but its declaration does not load: \
             {error}. Update or reinstall it from {LIBRARY_LOCATION}."
        )),
        Resolved::Provider(active) => pack_pdf(orch, &active, url).await,
    }
}

async fn pack_pdf(
    orch: &Orchestrator,
    active: &web_providers::Active,
    url: &str,
) -> Result<String, String> {
    let provider = &active.provider;
    let label = provider.provider.label.as_str();
    if let Some(option) =
        cairn_packs::provider_options::missing_required(&provider.provider.options, &active.options)
    {
        return Ok(format!(
            "{label} PDF extraction needs its {}. Set it in {LIBRARY_LOCATION}.",
            option.label
        ));
    }
    let Adapter::Mcp(binding) = &provider.provider.adapter else {
        return Err(format!(
            "The {label} PDF provider is not an MCP binding, which is the only form the PDF slot runs"
        ));
    };
    let inputs = Inputs {
        query: None,
        target: Some(url),
        credential: "",
        options: &active.options,
    };
    match web_providers::mcp_call(orch, provider, binding, &inputs).await? {
        McpOutcome::Text(text) => Ok(text),
        McpOutcome::NotConnected => Ok(format!(
            "{label} PDF extraction needs its MCP server `{}` connected. Connect it in \
             {LIBRARY_LOCATION}.",
            binding.server
        )),
    }
}

#[cfg(test)]
pub(crate) fn text_pdf(text: &str) -> Vec<u8> {
    let content = format!("BT /F1 12 Tf 72 712 Td ({text}) Tj ET");
    let objects = [
        "<< /Type /Catalog /Pages 2 0 R >>".to_string(),
        "<< /Type /Pages /Kids [3 0 R] /Count 1 >>".to_string(),
        "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] \
         /Resources << /Font << /F1 5 0 R >> >> /Contents 4 0 R >>"
            .to_string(),
        format!(
            "<< /Length {} >>\nstream\n{content}\nendstream",
            content.len()
        ),
        "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>"
            .to_string(),
    ];
    let mut pdf = b"%PDF-1.4\n".to_vec();
    let mut offsets = Vec::with_capacity(objects.len());
    for (index, body) in objects.iter().enumerate() {
        offsets.push(pdf.len());
        pdf.extend_from_slice(format!("{} 0 obj\n{body}\nendobj\n", index + 1).as_bytes());
    }
    let xref_offset = pdf.len();
    let mut xref = format!("xref\n0 {}\n0000000000 65535 f \n", objects.len() + 1);
    for offset in offsets {
        xref.push_str(&format!("{offset:010} 00000 n \n"));
    }
    xref.push_str(&format!(
        "trailer\n<< /Size {} /Root 1 0 R >>\nstartxref\n{xref_offset}\n%%EOF\n",
        objects.len() + 1
    ));
    pdf.extend_from_slice(xref.as_bytes());
    pdf
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_pdf_url_detects_pdf_paths() {
        assert!(is_pdf_url("https://example.com/a.PDF"));
        assert!(is_pdf_url("https://example.com/a.pdf?x=1"));
        assert!(!is_pdf_url("https://example.com/notpdf.html"));
    }

    #[test]
    fn file_text_bytes_extracts_pdfs_and_passes_other_files_through() {
        let pdf = text_pdf("needle-in-pdf");
        let text = file_text_bytes(Path::new("docs/a.PDF"), &pdf).unwrap();
        assert!(
            String::from_utf8_lossy(&text).contains("needle-in-pdf"),
            "{}",
            String::from_utf8_lossy(&text)
        );

        let plain = file_text_bytes(Path::new("notes.txt"), b"plain").unwrap();
        assert!(matches!(plain, Cow::Borrowed(b"plain")));

        file_text_bytes(Path::new("fake.pdf"), b"not a pdf").unwrap_err();
    }
}
