#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Cut {
    pub byte_offset: usize,
    pub tokens: u32,
}

// WHY: the Claude estimator's count adds a fixed per-message framing overhead its
// cut deliberately does not charge, so the cut-equals-count contract holds only
// for exact meters.
pub trait TokenMeter: Send + Sync {
    fn count(&self, text: &str) -> u32;
    fn cut(&self, text: &str, budget: u32) -> Cut;
}

#[cfg(any(test, feature = "test-utils"))]
pub fn assert_meter_contract(meter: &dyn TokenMeter, text: &str, budget: u32) {
    let cut = meter.cut(text, budget);
    assert!(
        text.is_char_boundary(cut.byte_offset),
        "cut at {} is not a char boundary of {text:?}",
        cut.byte_offset
    );
    assert!(
        cut.tokens <= budget,
        "cut reports {} tokens, over the budget of {budget}, for {text:?}",
        cut.tokens
    );
    assert_eq!(
        cut.tokens,
        meter.count(&text[..cut.byte_offset]),
        "cut's tokens disagree with count of its prefix (budget {budget}, text {text:?})"
    );
    if meter.count(text) <= budget {
        assert_eq!(
            cut.byte_offset,
            text.len(),
            "a text within budget is cut whole"
        );
    }
}
