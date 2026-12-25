use cairn_common::delivery::{window_share_delivery_bytes, SMALLEST_DECLARED_DELIVERY_BYTES};
use cairn_core::internal::backends::backend_for_name;

#[test]
fn codex_claude_and_http_share_the_window_budget() {
    for (window, expected) in [
        (Some(1_000_000), 100_000),
        (Some(400_000), 100_000),
        (Some(272_000), 68_000),
        (None, SMALLEST_DECLARED_DELIVERY_BYTES),
    ] {
        assert_eq!(window_share_delivery_bytes(window), expected);
        for (key, name) in [
            ("codex", "Codex"),
            ("claude", "Claude"),
            ("openrouter", "OpenRouter"),
        ] {
            let backend = backend_for_name(Some(key));
            assert_eq!(backend.name(), name);
            let expected = if key == "codex" && window.is_none() {
                cairn_common::delivery::WINDOW_SHARE_MAX_DELIVERY_BYTES
            } else {
                expected
            };
            assert_eq!(
                backend.tool_result_delivery_bytes(window),
                expected,
                "{name}: {window:?}"
            );
        }
    }
}
