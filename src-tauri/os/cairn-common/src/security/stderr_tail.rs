use super::sanitize::{RedactionPolicy, Sanitizer};
use super::StreamingScrubber;

pub const STDERR_BYTES: usize = 8 * 1024;
const STDERR_LINES: usize = 100;

pub struct StderrTail {
    scrubber: StreamingScrubber,
    bytes: Vec<u8>,
    cut: bool,
    max_bytes: usize,
    max_lines: usize,
}

impl Default for StderrTail {
    fn default() -> Self {
        Self::bounded(STDERR_BYTES, STDERR_LINES)
    }
}

impl StderrTail {
    pub fn bounded(max_bytes: usize, max_lines: usize) -> Self {
        Self {
            scrubber: StreamingScrubber::default(),
            bytes: Vec::new(),
            cut: false,
            max_bytes,
            max_lines,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        // WHY: Scrub before trimming the tail so a secret cannot straddle its retained edge.
        let safe = self.scrubber.push(bytes);
        self.retain(&safe);
    }

    fn retain(&mut self, bytes: &[u8]) {
        let skip = bytes.len().saturating_sub(self.max_bytes);
        let bytes = &bytes[skip..];
        let evict = (self.bytes.len() + bytes.len()).saturating_sub(self.max_bytes);
        self.cut |= skip > 0 || evict > 0;
        self.bytes.drain(..evict);
        self.bytes.extend_from_slice(bytes);
    }

    fn finish(mut self) -> (String, bool) {
        let rest = self.scrubber.flush();
        self.retain(&rest);
        let decoded = String::from_utf8_lossy(&self.bytes);
        let safe = sanitize_diagnostic(&decoded);
        let mut start = safe.len().saturating_sub(self.max_bytes);
        while !safe.is_char_boundary(start) {
            start += 1;
        }
        let extra_lines = safe
            .split_inclusive('\n')
            .count()
            .saturating_sub(self.max_lines);
        let line_start = safe
            .split_inclusive('\n')
            .take(extra_lines)
            .map(str::len)
            .sum();
        start = start.max(line_start);
        (safe[start..].trim_end().to_string(), self.cut || start > 0)
    }

    pub fn reason(self, summary: &str) -> String {
        let (tail, cut) = self.finish();
        if tail.is_empty() {
            return summary.to_owned();
        }
        let label = if cut {
            format!("last {} lines of stderr (truncated)", tail.lines().count())
        } else {
            "stderr".to_string()
        };
        format!("{summary}\n\n{label}:\n{tail}")
    }

    pub fn reason_on_one_line(self, summary: &str) -> String {
        let (tail, _) = self.finish();
        let lines: Vec<&str> = tail
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .collect();
        if lines.is_empty() {
            return summary.to_owned();
        }
        format!("{summary} Last stderr: {}", lines.join(" / "))
    }
}

pub fn sanitize_diagnostic(text: &str) -> String {
    let policy = RedactionPolicy::default();
    let mut scrubber = Sanitizer::structural(&policy);
    let safe = scrubber.text(text);
    let mut escaped = String::with_capacity(safe.len());
    for ch in safe.chars() {
        if ch.is_control() && ch != '\n' && ch != '\t' {
            escaped.extend(ch.escape_debug());
        } else {
            escaped.push(ch);
        }
    }
    escaped
}
