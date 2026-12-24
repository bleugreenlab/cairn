pub const PATH: &str = "/previews/shell";

const SHELL: &str = include_str!("preview_shell/shell.js");
const RUNTIME: &str = include_str!("preview_shell/runtime.js");

// WHY: the shell nests the preview in a `srcdoc` frame, which inherits this policy, so
// `'unsafe-inline'` admits the preview's own scripts and handlers and `frame-src 'none'` refuses
// the preview's navigations before a request leaves. Neither WebKit nor Chromium applies
// `frame-src` to `srcdoc` itself, which is what lets the shell mount the preview and why the
// runtime has to remove the frames a preview nests.
pub const CONTENT_SECURITY_POLICY: &str = "sandbox allow-scripts; default-src 'none'; \
     script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data: blob:; font-src data:; \
     media-src data: blob:; connect-src 'none'; frame-src 'none'; child-src 'none'; \
     worker-src 'none'; object-src 'none'; form-action 'none'; base-uri 'none'";

pub const HEADERS: [(&str, &str); 5] = [
    ("content-type", "text/html; charset=utf-8"),
    ("content-security-policy", CONTENT_SECURITY_POLICY),
    ("x-content-type-options", "nosniff"),
    ("cache-control", "no-store"),
    ("referrer-policy", "no-referrer"),
];

pub fn document() -> String {
    let runtime = serde_json::Value::from(format!("{}\n{RUNTIME}", crate::SANDBOXED_DOCUMENT_JS))
        .to_string()
        .replace("</", "<\\/");
    format!(
        "<!doctype html><html><head><meta charset=\"utf-8\">\
         <style>html,body,iframe{{display:block;width:100%;height:100%;margin:0;border:0}}</style>\
         </head><body><script>const PREVIEW_RUNTIME = {runtime};\n{SHELL}</script></body></html>"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_policy_admits_the_previews_own_script_and_no_network() {
        assert_eq!(
            CONTENT_SECURITY_POLICY
                .split(';')
                .map(str::trim)
                .collect::<Vec<_>>(),
            [
                "sandbox allow-scripts",
                "default-src 'none'",
                "script-src 'unsafe-inline'",
                "style-src 'unsafe-inline'",
                "img-src data: blob:",
                "font-src data:",
                "media-src data: blob:",
                "connect-src 'none'",
                "frame-src 'none'",
                "child-src 'none'",
                "worker-src 'none'",
                "object-src 'none'",
                "form-action 'none'",
                "base-uri 'none'",
            ]
        );
    }

    #[test]
    fn neither_script_can_close_the_element_it_is_inlined_in() {
        for script in [SHELL, RUNTIME, crate::SANDBOXED_DOCUMENT_JS] {
            assert!(!script.to_ascii_lowercase().contains("</script"));
        }
        assert_eq!(document().matches("</script").count(), 1);
    }
}
