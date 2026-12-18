#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Osc133Event {
    CommandStart,
    CommandEnd { exit: i32 },
}

const PREFIX: &[u8] = b"\x1b]133;";

enum MarkerAction {
    Strip(Option<Osc133Event>),
    Passthrough,
}

enum ParseResult {
    Match {
        consumed: usize,
        action: MarkerAction,
    },
    Incomplete,
    NotOsc133,
}

#[derive(Default)]
pub struct Osc133Parser {
    pending: String,
}

impl Osc133Parser {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn feed(&mut self, data: &str) -> (String, Vec<Osc133Event>) {
        let combined = if self.pending.is_empty() {
            data.to_string()
        } else {
            let mut s = std::mem::take(&mut self.pending);
            s.push_str(data);
            s
        };
        let bytes = combined.as_bytes();
        let mut out = String::with_capacity(bytes.len());
        let mut events = Vec::new();
        let mut last = 0;
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] != 0x1b {
                i += 1;
                continue;
            }
            match parse_osc133(&bytes[i..]) {
                ParseResult::Match { consumed, action } => match action {
                    MarkerAction::Strip(event) => {
                        out.push_str(&combined[last..i]);
                        if let Some(ev) = event {
                            events.push(ev);
                        }
                        i += consumed;
                        last = i;
                    }
                    MarkerAction::Passthrough => {
                        i += consumed;
                    }
                },
                ParseResult::Incomplete => {
                    out.push_str(&combined[last..i]);
                    self.pending = combined[i..].to_string();
                    return (out, events);
                }
                ParseResult::NotOsc133 => {
                    i += 1;
                }
            }
        }
        out.push_str(&combined[last..]);
        (out, events)
    }
}

fn parse_osc133(slice: &[u8]) -> ParseResult {
    let n = slice.len().min(PREFIX.len());
    if slice[..n] != PREFIX[..n] {
        return ParseResult::NotOsc133;
    }
    if n < PREFIX.len() {
        return ParseResult::Incomplete;
    }
    let mut j = PREFIX.len();
    while j < slice.len() {
        match slice[j] {
            0x07 => {
                return ParseResult::Match {
                    consumed: j + 1,
                    action: classify(&slice[PREFIX.len()..j]),
                };
            }
            0x1b => {
                // WHY: a read can end between the ESC and backslash of the ST terminator.
                match slice.get(j + 1) {
                    Some(b'\\') => {
                        return ParseResult::Match {
                            consumed: j + 2,
                            action: classify(&slice[PREFIX.len()..j]),
                        };
                    }
                    Some(_) => return ParseResult::NotOsc133,
                    None => return ParseResult::Incomplete,
                }
            }
            _ => j += 1,
        }
    }
    ParseResult::Incomplete
}

fn classify(field: &[u8]) -> MarkerAction {
    match field.first() {
        Some(b'C') => MarkerAction::Strip(Some(Osc133Event::CommandStart)),
        Some(b'D') => MarkerAction::Strip(Some(Osc133Event::CommandEnd {
            exit: parse_exit(field),
        })),
        Some(b'A') => MarkerAction::Passthrough,
        _ => MarkerAction::Strip(None),
    }
}

fn parse_exit(field: &[u8]) -> i32 {
    let digits = match field[1..].split_first() {
        Some((b';', tail)) => tail,
        _ => return 0,
    };
    std::str::from_utf8(digits)
        .ok()
        .and_then(|s| s.trim().parse::<i32>().ok())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn feed_all(parser: &mut Osc133Parser, chunks: &[&str]) -> (String, Vec<Osc133Event>) {
        let mut out = String::new();
        let mut events = Vec::new();
        for chunk in chunks {
            let (clean, evs) = parser.feed(chunk);
            out.push_str(&clean);
            events.extend(evs);
        }
        (out, events)
    }

    #[test]
    fn strips_command_start_marker_and_emits_event() {
        let mut p = Osc133Parser::new();
        let (out, events) = p.feed("\x1b]133;C\x07ls\n");
        assert_eq!(out, "ls\n");
        assert_eq!(events, vec![Osc133Event::CommandStart]);
    }

    #[test]
    fn strips_command_end_marker_with_exit() {
        let mut p = Osc133Parser::new();
        let (out, events) = p.feed("done\n\x1b]133;D;7\x07");
        assert_eq!(out, "done\n");
        assert_eq!(events, vec![Osc133Event::CommandEnd { exit: 7 }]);
    }

    #[test]
    fn command_end_without_exit_defaults_to_zero() {
        let mut p = Osc133Parser::new();
        let (out, events) = p.feed("\x1b]133;D\x07");
        assert_eq!(out, "");
        assert_eq!(events, vec![Osc133Event::CommandEnd { exit: 0 }]);
    }

    #[test]
    fn passes_prompt_start_through_but_strips_prompt_end() {
        let mut p = Osc133Parser::new();
        let (out, events) = p.feed("\x1b]133;A\x07$ \x1b]133;B\x07");
        assert_eq!(out, "\x1b]133;A\x07$ ");
        assert!(events.is_empty());
    }

    #[test]
    fn handles_st_terminator() {
        let mut p = Osc133Parser::new();
        let (out, events) = p.feed("\x1b]133;C\x1b\\echo");
        assert_eq!(out, "echo");
        assert_eq!(events, vec![Osc133Event::CommandStart]);
    }

    #[test]
    fn handles_multiple_markers_in_one_chunk() {
        let mut p = Osc133Parser::new();
        let (out, events) = p.feed("\x1b]133;D;0\x07\x1b]133;A\x07$ \x1b]133;C\x07output");
        assert_eq!(out, "\x1b]133;A\x07$ output");
        assert_eq!(
            events,
            vec![
                Osc133Event::CommandEnd { exit: 0 },
                Osc133Event::CommandStart
            ]
        );
    }

    #[test]
    fn marker_split_across_two_feeds_is_held_back() {
        let mut p = Osc133Parser::new();
        let (out, events) = feed_all(&mut p, &["before\x1b]13", "3;C\x07after"]);
        assert_eq!(out, "beforeafter");
        assert_eq!(events, vec![Osc133Event::CommandStart]);
    }

    #[test]
    fn marker_split_at_terminator_is_held_back() {
        let mut p = Osc133Parser::new();
        let (out, events) = feed_all(&mut p, &["\x1b]133;D;42", "\x07tail"]);
        assert_eq!(out, "tail");
        assert_eq!(events, vec![Osc133Event::CommandEnd { exit: 42 }]);
    }

    #[test]
    fn passes_through_unrelated_osc_sequences() {
        let mut p = Osc133Parser::new();
        let (out, events) = p.feed("\x1b]0;my title\x07hello");
        assert_eq!(out, "\x1b]0;my title\x07hello");
        assert!(events.is_empty());
    }

    #[test]
    fn preserves_multibyte_utf8_around_markers() {
        let mut p = Osc133Parser::new();
        let (out, events) = p.feed("héllo\x1b]133;C\x07wörld");
        assert_eq!(out, "héllowörld");
        assert_eq!(events, vec![Osc133Event::CommandStart]);
    }
}
