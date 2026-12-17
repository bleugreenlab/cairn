const RESERVED_TOKENS: u32 = 16;

const ESTIMATED_BYTES_PER_TOKEN: usize = 3;

fn usable(limit: u32) -> usize {
    limit.saturating_sub(RESERVED_TOKENS).max(1) as usize
}

pub(super) fn estimated_bytes(limit: u32) -> usize {
    usable(limit) * ESTIMATED_BYTES_PER_TOKEN
}

pub(super) fn guaranteed_bytes(limit: u32) -> usize {
    usable(limit)
}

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
