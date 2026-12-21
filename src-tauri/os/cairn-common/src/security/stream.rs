use std::sync::Arc;

use super::registry::{registry, Detections, RegistrySnapshot};

pub const MAX_CARRY_BYTES: usize = 8 * 1024;

// WHY: Reserved so a future structural streaming mode does not change the buffering contract.
const STRUCTURAL_LOOKBEHIND: usize = 64;

pub struct StreamingScrubber {
    snapshot: Arc<RegistrySnapshot>,
    carry: Vec<u8>,
    carry_bound: usize,
    found: Detections,
    line_framed: bool,
}

impl Default for StreamingScrubber {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamingScrubber {
    pub fn new() -> Self {
        Self::with_snapshot(registry().snapshot())
    }

    pub fn with_snapshot(snapshot: Arc<RegistrySnapshot>) -> Self {
        let carry_bound = if snapshot.is_empty() {
            0
        } else {
            const _: () = assert!(STRUCTURAL_LOOKBEHIND <= MAX_CARRY_BYTES);
            snapshot
                .max_needle_len()
                .saturating_sub(1)
                .clamp(STRUCTURAL_LOOKBEHIND, MAX_CARRY_BYTES)
        };
        Self {
            snapshot,
            carry: Vec::new(),
            carry_bound,
            found: Detections::new(),
            line_framed: false,
        }
    }

    // WHY: Sound only for a stream in which no registered form can straddle a line break, such as
    // newline-delimited JSON; on arbitrary output a raw value containing a newline would go out in
    // two unmatched halves, so this is a declaration a caller makes, never a default.
    pub fn line_framed(mut self) -> Self {
        self.line_framed = true;
        self
    }

    pub fn detections(&self) -> &Detections {
        &self.found
    }

    pub fn pending(&self) -> usize {
        self.carry.len()
    }

    pub fn push(&mut self, chunk: &[u8]) -> Vec<u8> {
        if self.carry_bound == 0 {
            return chunk.to_vec();
        }
        if !self.line_framed {
            return self.push_settled(chunk);
        }
        let mut out = Vec::new();
        let mut rest = chunk;
        while let Some(end) = memchr::memchr(b'\n', rest) {
            let (line, tail) = rest.split_at(end + 1);
            self.carry.extend_from_slice(line);
            out.extend(self.flush());
            rest = tail;
        }
        out.extend(self.push_settled(rest));
        out
    }

    fn push_settled(&mut self, chunk: &[u8]) -> Vec<u8> {
        self.carry.extend_from_slice(chunk);
        if let Some(scrubbed) = self.snapshot.scrub_bytes(&self.carry, &mut self.found) {
            self.carry = scrubbed;
        }
        let split = utf8_boundary_at_or_before(&self.carry, self.settled_prefix());
        self.carry.drain(..split).collect()
    }

    fn settled_prefix(&self) -> usize {
        let unsettled = self
            .snapshot
            .unsettled_suffix_len(&self.carry, self.carry_bound);
        self.carry.len() - unsettled
    }

    pub fn flush(&mut self) -> Vec<u8> {
        if let Some(scrubbed) = self.snapshot.scrub_bytes(&self.carry, &mut self.found) {
            self.carry = scrubbed;
        }
        std::mem::take(&mut self.carry)
    }
}

// WHY: A partial code point renders as a replacement character in the UI even though the bytes are
// intact. An incomplete trailing sequence is the only error a stream cut at an arbitrary offset
// produces; any other means a PTY carrying binary, and the split is used as-is.
fn utf8_boundary_at_or_before(buf: &[u8], at: usize) -> usize {
    let at = at.min(buf.len());
    match std::str::from_utf8(&buf[..at]) {
        Ok(_) => at,
        Err(error) if error.error_len().is_none() => error.valid_up_to(),
        Err(_) => at,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::security::registry::SecretRegistry;
    use crate::security::secret::{SecretCategory, SecretId, SecretMaterial};

    const SECRET: &str = "sk-live-Qa9Zm2Xp7Lr4";

    fn snapshot_with(values: &[&str]) -> Arc<RegistrySnapshot> {
        let registry = Box::leak(Box::new(SecretRegistry::new()));
        for (index, value) in values.iter().enumerate() {
            registry
                .register(
                    SecretId::new(format!("test-{index}")),
                    SecretCategory::CallbackCredential,
                    "unit test",
                    SecretMaterial::from_string((*value).to_string()),
                )
                .expect("registerable")
                .retain_for_process();
        }
        registry.snapshot()
    }

    fn drive(chunks: &[&[u8]], snapshot: Arc<RegistrySnapshot>) -> String {
        let mut scrubber = StreamingScrubber::with_snapshot(snapshot);
        let mut out = Vec::new();
        for chunk in chunks {
            out.extend(scrubber.push(chunk));
        }
        out.extend(scrubber.flush());
        String::from_utf8(out).expect("utf-8 out")
    }

    #[test]
    fn catches_the_secret_at_every_split_point() {
        let snapshot = snapshot_with(&[SECRET]);
        let full = format!("head {SECRET} tail");
        for split in 0..=full.len() {
            if !full.is_char_boundary(split) {
                continue;
            }
            let (left, right) = full.split_at(split);
            let out = drive(&[left.as_bytes(), right.as_bytes()], snapshot.clone());
            assert_eq!(out, "head [REDACTED] tail", "split {split}");
        }
    }

    #[test]
    fn catches_a_secret_delivered_one_byte_at_a_time() {
        let snapshot = snapshot_with(&[SECRET]);
        let full = format!("a{SECRET}b");
        let chunks: Vec<&[u8]> = full.as_bytes().chunks(1).collect();
        assert_eq!(drive(&chunks, snapshot), "a[REDACTED]b");
    }

    #[test]
    fn two_secrets_split_across_a_chunk_boundary_are_both_caught() {
        let short = "shortAAA12345";
        let long = "muchLongerSecretValue987654";
        let snapshot = snapshot_with(&[short, long]);
        let full = format!("a {short} b {long} c");
        for split in 0..=full.len() {
            if !full.is_char_boundary(split) {
                continue;
            }
            let (left, right) = full.split_at(split);
            let out = drive(&[left.as_bytes(), right.as_bytes()], snapshot.clone());
            assert_eq!(out, "a [REDACTED] b [REDACTED] c", "split {split}");
        }
    }

    #[test]
    fn raw_and_encoded_forms_of_one_secret_are_both_caught_across_splits() {
        use base64::Engine;

        let snapshot = snapshot_with(&[SECRET]);
        let encoded = base64::engine::general_purpose::STANDARD.encode(SECRET);
        let full = format!("raw={SECRET} enc={encoded}");
        for split in 0..=full.len() {
            let (left, right) = full.split_at(split);
            let out = drive(&[left.as_bytes(), right.as_bytes()], snapshot.clone());
            assert!(!out.contains(SECRET), "leaked raw at split {split}: {out}");
            assert!(
                !out.contains(&encoded),
                "leaked encoded at split {split}: {out}"
            );
        }
    }

    #[test]
    fn catches_json_string_escaped_form_at_every_split_point() {
        let secret = "SYNTH-Q7\"m2Zx9\\line\n-RedTeam";
        let snapshot = snapshot_with(&[secret]);
        let encoded = serde_json::to_string(secret).unwrap();
        let escaped = &encoded[1..encoded.len() - 1];
        let full = format!("json={escaped};");
        for split in 0..=full.len() {
            let (left, right) = full.split_at(split);
            let out = drive(&[left.as_bytes(), right.as_bytes()], snapshot.clone());
            assert_eq!(out, "json=[REDACTED];", "split {split}: {out}");
        }
    }

    #[test]
    fn terminal_flush_releases_a_trailing_secret_redacted() {
        let snapshot = snapshot_with(&[SECRET]);
        let mut scrubber = StreamingScrubber::with_snapshot(snapshot);
        let emitted = scrubber.push(format!("tail {SECRET}").as_bytes());
        let flushed = scrubber.flush();
        let out = String::from_utf8([emitted, flushed].concat()).unwrap();
        assert_eq!(out, "tail [REDACTED]");
        assert_eq!(scrubber.pending(), 0);
    }

    #[test]
    fn an_empty_registry_is_a_pass_through() {
        let snapshot = snapshot_with(&[]);
        let mut scrubber = StreamingScrubber::with_snapshot(snapshot);
        assert_eq!(scrubber.push(b"anything at all"), b"anything at all");
        assert_eq!(scrubber.pending(), 0);
    }

    #[test]
    fn raw_random_credentials_do_not_stall_keystroke_echo() {
        let registry = Box::leak(Box::new(SecretRegistry::new()));
        for (index, seed) in [17u8, 211].into_iter().enumerate() {
            let value: Vec<u8> = (0..32u8)
                .map(|step| seed.wrapping_mul(step.wrapping_add(7)).wrapping_add(step))
                .collect();
            registry
                .register(
                    SecretId::new(format!("raw-{index}")),
                    SecretCategory::CallbackCredential,
                    "unit test",
                    SecretMaterial::from_bytes(&value),
                )
                .expect("registerable")
                .retain_for_process();
        }
        let mut scrubber = StreamingScrubber::with_snapshot(registry.snapshot());
        let mut echoed = Vec::new();
        for byte in b"git status" {
            echoed.extend(scrubber.push(&[*byte]));
        }
        assert_eq!(
            String::from_utf8(echoed).unwrap(),
            "git status",
            "a keystroke was withheld, so this terminal looks frozen"
        );
        assert_eq!(scrubber.pending(), 0);
    }

    #[test]
    fn a_trailing_prefix_of_a_registered_form_is_withheld_until_it_settles() {
        let snapshot = snapshot_with(&[SECRET]);
        let mut scrubber = StreamingScrubber::with_snapshot(snapshot);
        let head = &SECRET.as_bytes()[..6];
        assert!(scrubber.push(head).is_empty(), "emitted a partial value");
        assert_eq!(scrubber.pending(), head.len());
        let emitted = scrubber.push(&SECRET.as_bytes()[6..]);
        let out = String::from_utf8([emitted, scrubber.flush()].concat()).unwrap();
        assert_eq!(out, "[REDACTED]");
    }

    #[test]
    fn a_settled_prefix_never_ends_mid_character() {
        let snapshot = snapshot_with(&[SECRET]);
        let text = "日本語".repeat(8);
        let mut scrubber = StreamingScrubber::with_snapshot(snapshot);
        let mut out = Vec::new();
        for chunk in text.as_bytes().chunks(5) {
            let emitted = scrubber.push(chunk);
            assert!(std::str::from_utf8(&emitted).is_ok(), "split a character");
            out.extend(emitted);
        }
        out.extend(scrubber.flush());
        assert_eq!(String::from_utf8(out).unwrap(), text);
    }

    const LEADING_NEWLINE: &str = "\nQ7m2Zx9-RedTeam";
    const FRAME: &[u8] = b"{\"type\":\"success\",\"value\":\"41\"}\n";

    #[test]
    fn a_line_framed_stream_releases_a_whole_frame_at_once() {
        let snapshot = snapshot_with(&[LEADING_NEWLINE]);
        let mut scrubber = StreamingScrubber::with_snapshot(snapshot).line_framed();
        assert_eq!(scrubber.push(FRAME), FRAME);
        assert_eq!(scrubber.pending(), 0);
        let three = FRAME.repeat(3);
        assert_eq!(scrubber.push(&three), three);
        assert_eq!(scrubber.pending(), 0);
    }

    #[test]
    fn a_line_framed_stream_still_redacts_a_value_split_within_a_line() {
        let snapshot = snapshot_with(&[LEADING_NEWLINE, SECRET]);
        let encoded = serde_json::to_string(LEADING_NEWLINE).unwrap();
        let escaped = &encoded[1..encoded.len() - 1];
        let full = format!("{{\"a\":\"{SECRET}\",\"b\":\"{escaped}\"}}\n");
        for split in 0..=full.len() {
            let (left, right) = full.split_at(split);
            let mut scrubber = StreamingScrubber::with_snapshot(snapshot.clone()).line_framed();
            let mut out = scrubber.push(left.as_bytes());
            out.extend(scrubber.push(right.as_bytes()));
            assert_eq!(scrubber.pending(), 0, "split {split}: the line is complete");
            let out = String::from_utf8(out).unwrap();
            assert_eq!(
                out, "{\"a\":\"[REDACTED]\",\"b\":\"[REDACTED]\"}\n",
                "split {split}"
            );
        }
    }

    #[test]
    fn a_line_framed_stream_scrubs_an_unterminated_tail_at_flush() {
        let snapshot = snapshot_with(&[LEADING_NEWLINE, SECRET]);
        let head = &SECRET[..6];
        let mut full = FRAME.to_vec();
        full.extend_from_slice(format!("{{\"v\":\"{SECRET}\",\"w\":\"{head}").as_bytes());
        let mut expected = FRAME.to_vec();
        expected.extend_from_slice(format!("{{\"v\":\"[REDACTED]\",\"w\":\"{head}").as_bytes());
        let full = String::from_utf8(full).unwrap();
        for split in 0..=full.len() {
            if !full.is_char_boundary(split) {
                continue;
            }
            let (left, right) = full.split_at(split);
            let mut scrubber = StreamingScrubber::with_snapshot(snapshot.clone()).line_framed();
            let mut out = scrubber.push(left.as_bytes());
            out.extend(scrubber.push(right.as_bytes()));
            assert_eq!(
                out,
                &expected[..expected.len() - head.len()],
                "split {split}: the unsettled tail is withheld, not lost"
            );
            out.extend(scrubber.flush());
            assert_eq!(scrubber.pending(), 0, "split {split}");
            assert_eq!(out, expected, "split {split}");
        }
    }
}
