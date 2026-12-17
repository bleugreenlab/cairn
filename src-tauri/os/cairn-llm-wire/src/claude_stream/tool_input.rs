use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputDefect {
    InvalidEscape,
    UnicodeEscape,
    ControlCharacter,
    TrailingGarbage,
    UnterminatedString,
    BeyondCapture,
    NotSyntax,
    Structure,
}

impl InputDefect {
    pub fn as_str(self) -> &'static str {
        match self {
            InputDefect::InvalidEscape => "invalid-escape",
            InputDefect::UnicodeEscape => "unicode-escape",
            InputDefect::ControlCharacter => "control-character",
            InputDefect::TrailingGarbage => "trailing-garbage",
            InputDefect::UnterminatedString => "unterminated-string",
            InputDefect::BeyondCapture => "beyond-capture",
            InputDefect::NotSyntax => "not-syntax",
            InputDefect::Structure => "structure",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RejectedToolInput {
    pub len: usize,
    pub captured: usize,
    pub defect: InputDefect,
}

impl RejectedToolInput {
    pub fn detect(input: &Value) -> Option<Self> {
        let marker = input.get("__unparsedToolInput")?;
        let raw = marker
            .get("raw")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let captured = raw.len();
        let len = marker
            .get("len")
            .and_then(Value::as_u64)
            .map_or(captured, |len| len as usize);
        Some(Self {
            len,
            captured,
            defect: classify_input_defect(raw, captured < len),
        })
    }
}

pub(crate) fn classify_input_defect(raw: &str, clipped: bool) -> InputDefect {
    match scan_json_strings(raw) {
        StringScan::Defect(defect) => return defect,
        StringScan::EndedInString if clipped => return InputDefect::BeyondCapture,
        StringScan::EndedInString => return InputDefect::UnterminatedString,
        StringScan::Balanced => {}
    }
    if clipped {
        return InputDefect::BeyondCapture;
    }
    let mut values = serde_json::Deserializer::from_str(raw).into_iter::<Value>();
    match values.next() {
        Some(Ok(_)) if values.byte_offset() >= raw.trim_end().len() => InputDefect::NotSyntax,
        Some(Ok(_)) => InputDefect::TrailingGarbage,
        _ => InputDefect::Structure,
    }
}

enum StringScan {
    Balanced,
    EndedInString,
    Defect(InputDefect),
}

fn scan_json_strings(raw: &str) -> StringScan {
    let mut chars = raw.chars();
    let mut in_string = false;
    while let Some(c) = chars.next() {
        if !in_string {
            in_string = c == '"';
            continue;
        }
        match c {
            '"' => in_string = false,
            '\\' => match chars.next() {
                None => return StringScan::EndedInString,
                Some('u') => {
                    for _ in 0..4 {
                        match chars.next() {
                            Some(hex) if hex.is_ascii_hexdigit() => {}
                            Some(_) => return StringScan::Defect(InputDefect::UnicodeEscape),
                            None => return StringScan::EndedInString,
                        }
                    }
                }
                Some('"' | '\\' | '/' | 'b' | 'f' | 'n' | 'r' | 't') => {}
                Some(_) => return StringScan::Defect(InputDefect::InvalidEscape),
            },
            c if (c as u32) < 0x20 => return StringScan::Defect(InputDefect::ControlCharacter),
            _ => {}
        }
    }
    if in_string {
        StringScan::EndedInString
    } else {
        StringScan::Balanced
    }
}
