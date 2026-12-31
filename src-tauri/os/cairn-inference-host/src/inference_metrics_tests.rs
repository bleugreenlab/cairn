use super::*;

fn sample(prompt: f64) -> EngineSample {
    metrics::parse(&format!("llamacpp:prompt_tokens_total {prompt}\n"))
}

#[test]
fn a_window_keeps_ten_minutes_and_restarts_when_the_endpoint_moves() {
    let mut window = Window::default();
    window.record("http://a/metrics", 0, sample(0.0));
    window.record("http://a/metrics", 300_000, sample(300.0));
    window.record("http://a/metrics", 660_000, sample(660.0));
    let kept: Vec<u64> = window.samples.iter().map(|(at, _)| *at).collect();
    assert_eq!(kept, [300_000, 660_000]);
    assert_eq!(window.summary().prompt_tokens_per_sec, Some(1.0));

    window.record("http://b/metrics", 670_000, sample(5.0));
    assert_eq!(window.samples.len(), 1);
    assert_eq!(window.summary().prompt_tokens_per_sec, None);
}
