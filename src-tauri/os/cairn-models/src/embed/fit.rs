//! Fitting each text to the per-input token limit a deployment serves.
//!
//! The facet does not tokenize, so it bounds tokens by bytes, with two
//! bounds. Before the first send a text is cut to an estimate,
//! [`ESTIMATED_BYTES_PER_TOKEN`] bytes per token, so ordinary prose keeps
//! the model's whole window. Once a server has refused a text as too long,
//! it is cut to a guarantee instead: byte-level BPE and byte-fallback
//! tokenizers spend at least one byte on every token, so a text no longer
//! than the limit in bytes, less the special tokens a server adds, always
//! fits. Dense text (hashes, base64, minified code) runs well under the
//! estimate, which is why the guarantee exists: one measured turn of 16,000
//! bytes was 11,014 tokens.
//!
//! Cutting keeps the head: what a text is about is usually stated first.

/// Tokens held back from the limit for the special tokens a server adds
/// around each input (BOS, EOS, separators).
const RESERVED_TOKENS: u32 = 16;

/// The bytes per token the first cut assumes: under English prose's four,
/// near code's three.
const ESTIMATED_BYTES_PER_TOKEN: usize = 3;

fn usable(limit: u32) -> usize {
    limit.saturating_sub(RESERVED_TOKENS).max(1) as usize
}

/// The bytes a text is cut to before it is first sent.
pub(super) fn estimated_bytes(limit: u32) -> usize {
    usable(limit) * ESTIMATED_BYTES_PER_TOKEN
}

/// The bytes a text is cut to once a server has refused it as too long: a
/// length that cannot exceed `limit` tokens.
pub(super) fn guaranteed_bytes(limit: u32) -> usize {
    usable(limit)
}

/// Cut `text` to its first `max_bytes` bytes, never splitting a character.
/// Whether anything was cut.
pub(super) fn cut(text: &mut String, max_bytes: usize) -> bool {
    if text.len() <= max_bytes {
        return false;
    }
    let mut end = max_bytes;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cut_keeps_the_head_on_a_character_boundary() {
        let mut text = "ab\u{e9}cd".to_string();
        assert!(cut(&mut text, 3), "\u{e9} spans bytes 2 and 3");
        assert_eq!(text, "ab");
        assert!(!cut(&mut text, 2));
        assert_eq!(guaranteed_bytes(8192), 8176);
        assert_eq!(estimated_bytes(8192), 3 * 8176);
        assert_eq!(guaranteed_bytes(4), 1);
    }
}
