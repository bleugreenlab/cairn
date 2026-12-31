use super::chat::{chat_digest_options, chat_digest_options_with};
use cairn_common::query::QueryParam;

fn param(key: &str, value: &str) -> QueryParam {
    QueryParam {
        key: key.into(),
        value: value.into(),
    }
}

#[test]
fn chat_takes_since_and_until_in_each_time_form_and_refuses_others() {
    const DAY: i64 = 1_796_169_600;
    for (since, until, expected) in [
        (
            "2026-12-02",
            "2026-12-02",
            (DAY + 28_800, DAY + 28_800 + 86_399),
        ),
        ("1796169600", "1796169601000", (DAY, DAY + 1)),
        (
            "2026-12-01T16:00:00-08:00",
            "2026-12-02T00:00:09Z",
            (DAY, DAY + 9),
        ),
    ] {
        let opts = chat_digest_options_with(
            &cairn_core::internal::clock::HostClock::fixed("America/Los_Angeles"),
            "node chat",
            &[param("since", since), param("until", until)],
        )
        .unwrap();
        assert_eq!(
            (opts.since, opts.until),
            (Some(expected.0), Some(expected.1))
        );
    }

    let refusal = chat_digest_options("node chat", &[param("since", "last tuesday")]).unwrap_err();
    assert_eq!(
        refusal,
        "Invalid since 'last tuesday': give epoch seconds, a YYYY-MM-DD date, or an RFC 3339 time"
    );
}
