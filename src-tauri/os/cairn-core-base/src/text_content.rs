use std::borrow::Cow;
use std::fmt::Write;

use cairn_common::security::sanitize::strip_terminal_sequences;

use crate::attachments::sniff_binary_media_type;

#[derive(Debug, PartialEq, Eq)]
pub struct ReadableText {
    pub text: String,
    pub note: Option<String>,
}

impl From<String> for ReadableText {
    fn from(text: String) -> Self {
        Self { text, note: None }
    }
}

pub(crate) fn is_text(bytes: &[u8]) -> bool {
    decode(bytes).is_ok()
}

pub fn readable_text(bytes: &[u8]) -> Result<ReadableText, String> {
    let (stored, encoding) = decode(bytes)?;
    let stripped = strip_terminal_sequences(&stored);
    let text = show_controls(&stripped);
    let mut notes = Vec::new();
    if let Some(encoding) = encoding {
        notes.push(format!("Decoded from {encoding}."));
    }
    if text != stored {
        notes.push(
            "Terminal codes are left out and other control characters are shown as \\u{…}."
                .to_string(),
        );
    }
    if !notes.is_empty() {
        notes.push(
            "The stored bytes differ from this view, so an old_string copied from it may not match."
                .to_string(),
        );
    }
    Ok(ReadableText {
        text: text.into_owned(),
        note: (!notes.is_empty()).then(|| notes.join(" ")),
    })
}

fn decode(bytes: &[u8]) -> Result<(Cow<'_, str>, Option<&'static str>), String> {
    if let Some(media_type) = sniff_binary_media_type(bytes) {
        return Err(format!("its bytes are {media_type}"));
    }
    let (text, encoding) = match bytes {
        [0xFF, 0xFE, rest @ ..] => (
            Cow::Owned(decode_utf16(rest, u16::from_le_bytes, "UTF-16LE")?),
            Some("UTF-16LE"),
        ),
        [0xFE, 0xFF, rest @ ..] => (
            Cow::Owned(decode_utf16(rest, u16::from_be_bytes, "UTF-16BE")?),
            Some("UTF-16BE"),
        ),
        _ => {
            let text = std::str::from_utf8(bytes).map_err(|error| {
                format!(
                    "not UTF-8: first invalid byte at offset {}",
                    error.valid_up_to()
                )
            })?;
            (Cow::Borrowed(text), None)
        }
    };
    if text.contains('\0') {
        return Err("it contains a zero byte".to_string());
    }
    Ok((text, encoding))
}

fn decode_utf16(bytes: &[u8], unit: fn([u8; 2]) -> u16, name: &str) -> Result<String, String> {
    let malformed = || format!("it opens with a {name} byte order mark but is not valid {name}");
    let (pairs, []) = bytes.as_chunks::<2>() else {
        return Err(malformed());
    };
    char::decode_utf16(pairs.iter().map(|&pair| unit(pair)))
        .collect::<Result<String, _>>()
        .map_err(|_| malformed())
}

fn show_controls(text: &str) -> Cow<'_, str> {
    let hidden = |c: char| c.is_control() && !matches!(c, '\t' | '\n' | '\r');
    if !text.contains(hidden) {
        return Cow::Borrowed(text);
    }
    let mut shown = String::with_capacity(text.len());
    for c in text.chars() {
        if hidden(c) {
            let _ = write!(shown, "{}", c.escape_unicode());
        } else {
            shown.push(c);
        }
    }
    Cow::Owned(shown)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utf16(text: &str, unit: fn(u16) -> [u8; 2]) -> Vec<u8> {
        std::iter::once(0xFEFF)
            .chain(text.encode_utf16())
            .flat_map(unit)
            .collect()
    }

    #[test]
    fn plain_text_is_returned_unchanged_and_unremarked() {
        for text in ["", "a\tb  \r\n\n\nprogress 1\rprogress 2\n", "žlutý 🐎"] {
            assert_eq!(
                readable_text(text.as_bytes()),
                Ok(ReadableText {
                    text: text.to_string(),
                    note: None
                })
            );
        }
    }

    #[test]
    fn a_coloured_log_keeps_its_lines_and_joins_split_words() {
        let raw =
            b"\x1b[32mpass\x1b[0m one\n\n\x1b[31mFA\x1b[1mIL\x1b[0m two  \nbell\x07 back\x08\n";
        let read = readable_text(raw).unwrap();
        assert_eq!(read.text, "pass one\n\nFAIL two  \nbell\\u{7} back\\u{8}\n");
        assert!(read.note.unwrap().contains("old_string"));
    }

    #[test]
    fn utf16_with_a_byte_order_mark_is_decoded() {
        for (bytes, name) in [
            (
                utf16("\u{1b}[31mčerná\u{1b}[0m 🐎\r\n", u16::to_le_bytes),
                "UTF-16LE",
            ),
            (
                utf16("\u{1b}[31mčerná\u{1b}[0m 🐎\r\n", u16::to_be_bytes),
                "UTF-16BE",
            ),
        ] {
            let read = readable_text(&bytes).unwrap();
            assert_eq!(read.text, "černá 🐎\r\n");
            assert!(read.note.unwrap().contains(name));
        }
    }

    #[test]
    fn bytes_that_are_not_text_say_why() {
        for (bytes, reason) in [
            (&b"log\0line"[..], "zero byte"),
            (b"caf\xe9", "not UTF-8: first invalid byte at offset 3"),
            (b"\xff\xfea", "not valid UTF-16LE"),
            (b"\xff\xfe\x00\xd8", "not valid UTF-16LE"),
            (b"\xff\xfe\0\0a\0\0\0", "zero byte"),
            (b"%PDF-1.7\n", "application/pdf"),
        ] {
            let error = readable_text(bytes).unwrap_err();
            assert!(error.contains(reason), "{bytes:?}: {error}");
            assert!(!is_text(bytes));
        }
    }
}
