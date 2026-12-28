use sha2::{Digest, Sha256};

const WORDS: &str = include_str!("../vendor/label-words/english.txt");

pub fn box_label(boot_id: &[u8; 16]) -> [&'static str; 2] {
    let hash = Sha256::digest(boot_id);
    let bits = u32::from_be_bytes([hash[0], hash[1], hash[2], 0]) >> 10;
    let word = |index| WORDS.lines().nth(index).expect("pinned 2048-word list");
    [word((bits >> 11) as usize), word((bits & 2047) as usize)]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn words_are_distinct_and_use_the_first_twenty_two_bits() {
        assert_eq!(WORDS.lines().count(), 2048);
        assert_eq!(
            WORDS
                .lines()
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            2048
        );
        assert_eq!(box_label(&[0; 16]), ["dance", "debate"]);
    }
}
