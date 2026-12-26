use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use cairn_common::executor_protocol::{
    BatchOutputFrame, BatchOutputPipe, ResidentProcessStream, ResidentStreamFraming,
};
use cairn_uri::OutputOwner;

use crate::callback_sink::CallbackSink;
use crate::host::FleetHost;
use cairn_core_base::execution_outputs::{self, CaptureEnd, CaptureSummary};

use cairn_common::security::stream::StreamingScrubber;

#[derive(Default)]
pub struct RelayedOutput {
    pub capture: Option<SharedBatchCapture>,
    streams: HashMap<String, StreamingScrubber>,
    line_framed_stdout: HashMap<String, Option<u64>>,
}

pub type SharedRelayedOutput = Arc<Mutex<RelayedOutput>>;

pub type SharedBatchCapture = Arc<tokio::sync::Mutex<BatchCapture>>;

pub struct BatchCapture {
    pub request_id: String,
    attempt: String,
    pub granted: bool,
    items: HashMap<String, ItemCapture>,
}

struct ItemCapture {
    owner: OutputOwner,
    index: usize,
    accepted: bool,
    failed: bool,
    expected_invocations: usize,
    legacy: Option<StreamingScrubber>,
    merged: Option<StreamingScrubber>,
    pipes: HashMap<(uuid::Uuid, BatchOutputPipe), PipeCapture>,
}

#[derive(Default)]
struct PipeCapture {
    scrubber: StreamingScrubber,
    sequence: u64,
    eof: Option<bool>,
    gap: bool,
}

impl PipeCapture {
    fn receive(&mut self, frame: &BatchOutputFrame, payload: &str) -> Vec<u8> {
        if self.eof.is_some() || frame.sequence <= self.sequence {
            return Vec::new();
        }
        if frame.sequence != self.sequence + 1 {
            self.gap = true;
        }
        self.sequence = frame.sequence;
        self.eof = frame.eof;
        if self.gap {
            return Vec::new();
        }
        let mut settled = self.scrubber.push(payload.as_bytes());
        if frame.eof.is_some() {
            settled.extend(self.scrubber.flush());
        }
        settled
    }
}

impl BatchCapture {
    pub fn shared(
        request_id: &str,
        attempt: String,
        tool_use_id: &str,
        owners: &[Option<OutputOwner>],
    ) -> Option<SharedBatchCapture> {
        let items: HashMap<_, _> = owners
            .iter()
            .enumerate()
            .filter_map(|(index, owner)| {
                let owner = owner.as_ref()?;
                match owner {
                    OutputOwner::NodeBatchItem { request_id: id, .. }
                    | OutputOwner::TaskBatchItem { request_id: id, .. } => {
                        if id != request_id {
                            return None;
                        }
                    }
                    OutputOwner::NodeCallItem { .. } | OutputOwner::TaskCallItem { .. } => {}
                    OutputOwner::ProjectTerminal { .. }
                    | OutputOwner::NodeTerminal { .. }
                    | OutputOwner::TaskTerminal { .. } => return None,
                }
                Some((
                    cairn_common::run_contract::run_item_stream_id(tool_use_id, index),
                    ItemCapture {
                        owner: owner.clone(),
                        index,
                        accepted: false,
                        failed: false,
                        expected_invocations: 1,
                        legacy: None,
                        merged: None,
                        pipes: HashMap::new(),
                    },
                ))
            })
            .collect();
        (!items.is_empty()).then(|| {
            Arc::new(tokio::sync::Mutex::new(Self {
                request_id: request_id.to_owned(),
                attempt,
                granted: false,
                items,
            }))
        })
    }

    pub async fn prepare_grant(&mut self, host: &dyn FleetHost) {
        for item in self.items.values_mut() {
            item.accepted = match execution_outputs::accept_batch_attempt(
                host.output_access(),
                &item.owner,
                &self.attempt,
            )
            .await
            {
                Ok(accepted) => accepted,
                Err(_) => {
                    log::warn!("Could not register executor batch output writer at grant");
                    false
                }
            };
        }
    }

    pub async fn discard_unsent_grant(&mut self, host: &dyn FleetHost) {
        for item in self.items.values_mut().filter(|item| item.accepted) {
            if execution_outputs::release_batch_attempt(
                host.output_access(),
                &item.owner,
                &self.attempt,
            )
            .await
            .is_err()
            {
                log::warn!("Could not release executor batch output writer for an unsent grant");
            }
            item.accepted = false;
        }
    }

    pub fn expect_rerun(&mut self, stream_id: &str) {
        if self.granted {
            if let Some(item) = self.items.get_mut(stream_id) {
                item.expected_invocations = item.expected_invocations.saturating_add(1);
            }
        }
    }

    pub async fn receive(
        &mut self,
        host: &dyn FleetHost,
        attempt: &str,
        stream_id: &str,
        payload: &str,
        frame: Option<&BatchOutputFrame>,
    ) -> bool {
        if !self.granted || self.attempt != attempt {
            return false;
        }
        let Some(item) = self.items.get_mut(stream_id) else {
            return false;
        };
        let settled = if let Some(frame) = frame {
            item.pipes
                .entry((frame.invocation, frame.pipe))
                .or_default()
                .receive(frame, payload)
        } else {
            let scrubber = item.legacy.get_or_insert_with(StreamingScrubber::default);
            scrubber.push(payload.as_bytes())
        };
        item.append(host, attempt, &settled).await;
        true
    }

    pub async fn drain(
        &mut self,
        host: &dyn FleetHost,
        outcome: &cairn_common::executor_protocol::CellOutcome,
    ) {
        if !std::mem::take(&mut self.granted) {
            return;
        }
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct ItemExit {
            exit_code: Option<i32>,
        }

        let completed = match outcome {
            cairn_common::executor_protocol::CellOutcome::Completed { output, .. } => {
                Some(serde_json::from_str::<Vec<ItemExit>>(output).ok())
            }
            _ => None,
        };
        let framing_observed = self.items.values().any(|item| !item.pipes.is_empty());
        for mut item in std::mem::take(&mut self.items).into_values() {
            let mut pending = Vec::new();
            if let Some(legacy) = item.legacy.as_mut() {
                pending.extend(legacy.flush());
            }
            for state in item.pipes.values_mut() {
                pending.extend(state.scrubber.flush());
            }
            item.append(host, &self.attempt, &pending).await;
            if let Some(mut merged) = item.merged.take() {
                item.commit(host, &self.attempt, &merged.flush()).await;
            }
            if let Some(exits) = completed.as_ref() {
                if !item.accepted {
                    continue;
                }
                let exit = exits.as_ref().and_then(|exits| exits.get(item.index));
                let skipped = exits
                    .as_ref()
                    .is_some_and(|exits| item.index >= exits.len());
                let summary = item.summary(framing_observed, skipped);
                if execution_outputs::finish_batch(
                    host.output_access(),
                    &item.owner,
                    Some(&self.attempt),
                    CaptureEnd {
                        exit_code: exit.and_then(|exit| exit.exit_code),
                        exit_reason: skipped.then(|| "item did not run".into()),
                        summary: Some(summary),
                    },
                )
                .await
                .is_err()
                {
                    log::warn!("Could not finalize executor batch output capture");
                }
            }
        }
    }
}

impl ItemCapture {
    fn summary(&self, framing_observed: bool, skipped: bool) -> CaptureSummary {
        let verified = self.legacy.is_none()
            && self.pipes.len() == self.expected_invocations.saturating_mul(2)
            && self.pipes.iter().all(|((invocation, pipe), state)| {
                let other = match pipe {
                    BatchOutputPipe::Stdout => BatchOutputPipe::Stderr,
                    BatchOutputPipe::Stderr => BatchOutputPipe::Stdout,
                };
                !state.gap
                    && state.eof == Some(true)
                    && self.pipes.contains_key(&(*invocation, other))
            });
        let failure = if self.failed {
            Some("could not commit all executor output".to_owned())
        } else if framing_observed && !skipped && !verified {
            Some("executor output ended without proof of complete pipe output".to_owned())
        } else {
            None
        };
        CaptureSummary {
            unreported: !skipped && !framing_observed && failure.is_none(),
            failure,
            ..CaptureSummary::default()
        }
    }

    async fn append(&mut self, host: &dyn FleetHost, attempt: &str, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        let merged = self
            .merged
            .get_or_insert_with(StreamingScrubber::default)
            .push(bytes);
        self.commit(host, attempt, &merged).await;
    }

    async fn commit(&mut self, host: &dyn FleetHost, attempt: &str, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        if !self.accepted {
            self.failed = true;
            return;
        }
        match execution_outputs::append_batch(host.output_access(), &self.owner, attempt, bytes)
            .await
        {
            Ok(Some((generation, committed_offset))) => {
                host.output_progress(&self.owner, &generation, committed_offset);
            }
            _ => self.failed = true,
        }
    }
}

const KEY_SEPARATOR: char = '\u{1f}';

const RESIDENT_STREAMS: [ResidentProcessStream; 3] = [
    ResidentProcessStream::Stdout,
    ResidentProcessStream::Stderr,
    ResidentProcessStream::Pty,
];

const fn stream_index(stream: ResidentProcessStream) -> usize {
    match stream {
        ResidentProcessStream::Stdout => 0,
        ResidentProcessStream::Stderr => 1,
        ResidentProcessStream::Pty => 2,
    }
}

impl RelayedOutput {
    pub fn shared() -> SharedRelayedOutput {
        Arc::new(Mutex::new(Self::default()))
    }

    fn stream(&mut self, key: &str) -> &mut StreamingScrubber {
        self.streams.entry(key.to_string()).or_default()
    }

    pub fn settle_bytes(&mut self, key: &str, chunk: &[u8]) -> Vec<u8> {
        self.stream(key).push(chunk)
    }

    pub fn declare_stdout_framing(
        &mut self,
        executor_id: &str,
        holder_key: &str,
        process_key: &str,
        framing: ResidentStreamFraming,
    ) {
        let key = resident_process_key(executor_id, holder_key, process_key);
        match framing {
            ResidentStreamFraming::Lines => {
                self.line_framed_stdout.insert(key, None);
            }
            ResidentStreamFraming::Bytes => {
                self.line_framed_stdout.remove(&key);
            }
        }
    }

    pub fn settle_resident_bytes(
        &mut self,
        executor_id: &str,
        holder_key: &str,
        process_key: &str,
        generation: u64,
        stream: ResidentProcessStream,
        chunk: &[u8],
    ) -> Vec<u8> {
        let key = resident_stream_key(executor_id, holder_key, process_key, generation, stream);
        if !self.streams.contains_key(&key)
            && stream == ResidentProcessStream::Stdout
            && self.bind_line_framing(
                &resident_process_key(executor_id, holder_key, process_key),
                generation,
            )
        {
            self.streams
                .insert(key.clone(), StreamingScrubber::default().line_framed());
        }
        self.stream(&key).push(chunk)
    }

    fn bind_line_framing(&mut self, process: &str, generation: u64) -> bool {
        match self.line_framed_stdout.get_mut(process) {
            Some(bound @ None) => {
                *bound = Some(generation);
                true
            }
            Some(Some(bound)) => *bound == generation,
            None => false,
        }
    }

    fn end_line_framing(&mut self, process: &str, generation: u64) {
        if self.line_framed_stdout.get(process) == Some(&Some(generation)) {
            self.line_framed_stdout.remove(process);
        }
    }

    pub fn settle_text(&mut self, key: &str, chunk: &str) -> String {
        let settled = self.settle_bytes(key, chunk.as_bytes());
        String::from_utf8_lossy(&settled).into_owned()
    }

    pub fn finish_bytes(&mut self, key: &str) -> Vec<u8> {
        self.streams
            .remove(key)
            .map(|mut scrubber| scrubber.flush())
            .unwrap_or_default()
    }

    pub fn finish_all_text(&mut self) -> Vec<(String, String)> {
        std::mem::take(&mut self.streams)
            .into_iter()
            .filter_map(|(key, mut scrubber)| {
                let residue = scrubber.flush();
                (!residue.is_empty()).then(|| (key, String::from_utf8_lossy(&residue).into_owned()))
            })
            .collect()
    }

    pub fn forget_executor(&mut self, executor_id: &str) {
        let prefix = format!("{executor_id}{KEY_SEPARATOR}");
        self.streams.retain(|key, _| !key.starts_with(&prefix));
    }
}

fn resident_process_key(executor_id: &str, holder_key: &str, process_key: &str) -> String {
    format!("{executor_id}{KEY_SEPARATOR}{holder_key}{KEY_SEPARATOR}{process_key}")
}

pub fn resident_stream_key(
    executor_id: &str,
    holder_key: &str,
    process_key: &str,
    generation: u64,
    stream: ResidentProcessStream,
) -> String {
    let stream = stream_index(stream);
    format!(
        "{executor_id}{KEY_SEPARATOR}{holder_key}{KEY_SEPARATOR}{process_key}{KEY_SEPARATOR}{generation}{KEY_SEPARATOR}{stream}"
    )
}

pub const RELEASED_TAIL_SEQUENCES: u64 = 16;

pub fn is_released_tail(sequence: u64) -> bool {
    sequence > u64::MAX - RELEASED_TAIL_SEQUENCES
}

pub fn finish_resident_process(
    output: &SharedRelayedOutput,
    executor_id: &str,
    holder_key: &str,
    process_key: &str,
    generation: u64,
) -> Vec<(ResidentProcessStream, Vec<u8>)> {
    let mut guard = output.lock().unwrap();
    guard.end_line_framing(
        &resident_process_key(executor_id, holder_key, process_key),
        generation,
    );
    RESIDENT_STREAMS
        .into_iter()
        .filter_map(|stream| {
            let key = resident_stream_key(executor_id, holder_key, process_key, generation, stream);
            let residue = guard.finish_bytes(&key);
            (!residue.is_empty()).then_some((stream, residue))
        })
        .collect()
}

pub fn flush_batch_output(
    sink: &dyn CallbackSink,
    output: &SharedRelayedOutput,
    run_context: Option<&cairn_core_base::run_context::RunContext>,
) {
    let residue = output.lock().unwrap().finish_all_text();
    let Some(run_context) = run_context else {
        return;
    };
    for (stream_id, chunk) in residue {
        sink.process_output(&run_context.run_id, &stream_id, &chunk);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;
    use cairn_common::security::{
        registry::registry,
        registry::SecretGuard,
        secret::{SecretCategory, SecretId, SecretMaterial},
    };

    #[test]
    fn batch_pipe_deduplicates_frames_and_cannot_prove_end_after_a_gap() {
        let mut pipe = PipeCapture::default();
        let mut frame = BatchOutputFrame {
            pipe: BatchOutputPipe::Stdout,
            invocation: uuid::Uuid::nil(),
            sequence: 1,
            eof: None,
        };
        let mut first = pipe.receive(&frame, "first\n");
        assert!(pipe.receive(&frame, "duplicate\n").is_empty());
        frame.sequence = 3;
        frame.eof = Some(true);
        assert!(pipe.receive(&frame, "untrusted continuation\n").is_empty());
        assert!(pipe.gap);
        first.extend(pipe.scrubber.flush());
        assert_eq!(first, b"first\n");
    }

    const SHORT: &str = "shortAAA12345";
    const LONG: &str = "muchLongerSecretValue987654";

    fn register(id: &str, value: &str) -> SecretGuard<'static> {
        registry()
            .register(
                SecretId::new(id),
                SecretCategory::BatchCapability,
                "unit test",
                SecretMaterial::from_string(value.to_string()),
            )
            .expect("registerable")
    }

    fn relay(full: &str, at: usize) -> String {
        let mut output = RelayedOutput::default();
        let (left, right) = full.split_at(at);
        let mut out = output.settle_text("stream", left);
        out.push_str(&output.settle_text("stream", right));
        for (_, residue) in output.finish_all_text() {
            out.push_str(&residue);
        }
        out
    }

    #[test]
    fn every_registered_value_and_form_survives_every_chunk_split() {
        let _short = register("relay-short", SHORT);
        let _long = register("relay-long", LONG);
        let encoded = base64::engine::general_purpose::STANDARD.encode(SHORT);
        let full = format!("a {SHORT} b {LONG} c {encoded} d");
        for at in 0..=full.len() {
            if !full.is_char_boundary(at) {
                continue;
            }
            let out = relay(&full, at);
            assert!(!out.contains(SHORT), "leaked short at {at}: {out}");
            assert!(!out.contains(LONG), "leaked long at {at}: {out}");
            assert!(!out.contains(&encoded), "leaked encoded at {at}: {out}");
            assert!(
                !out.contains(encoded.trim_end_matches('=')),
                "leaked the unpadded encoding at {at}: {out}"
            );
            let normalized = out.replace("[REDACTED]==", "[REDACTED]");
            assert_eq!(
                normalized, "a [REDACTED] b [REDACTED] c [REDACTED] d",
                "split {at}"
            );
        }
    }

    #[test]
    fn a_finalize_path_that_skips_the_flush_truncates_the_stream() {
        let _guard = register("relay-tail", LONG);
        let partial = &LONG[..10];
        let mut output = RelayedOutput::default();
        let emitted = output.settle_text("stream", &format!("tail {partial}"));
        assert_eq!(emitted, "tail ", "an unsettled tail must not go out early");
        assert_eq!(
            output.finish_all_text(),
            vec![("stream".to_string(), partial.to_string())],
            "the flush owes the caller the bytes it withheld"
        );
    }

    #[test]
    fn the_flush_scrubs_what_it_releases() {
        let _guard = register("relay-flush", LONG);
        let mut output = RelayedOutput::default();
        let mut out = String::new();
        for chunk in ["tail ", &LONG[..9], &LONG[9..]] {
            out.push_str(&output.settle_text("stream", chunk));
        }
        for (_, residue) in output.finish_all_text() {
            out.push_str(&residue);
        }
        assert_eq!(out, "tail [REDACTED]");
    }

    #[test]
    fn streams_are_scrubbed_independently_and_flushed_once() {
        let mut output = RelayedOutput::default();
        assert_eq!(output.settle_text("a", "first "), "first ");
        assert_eq!(output.settle_text("b", "second "), "second ");
        assert!(output.finish_all_text().is_empty(), "nothing was withheld");
        assert!(output.finish_all_text().is_empty());
    }

    #[test]
    fn each_stream_carries_its_own_scrubber() {
        let _guard = register("relay-split-streams", LONG);
        let mut output = RelayedOutput::default();
        let (head, tail) = LONG.split_at(8);
        let mut emitted = vec![
            ("stdout".to_string(), output.settle_text("stdout", head)),
            ("stderr".to_string(), output.settle_text("stderr", tail)),
        ];
        for (stream, residue) in output.finish_all_text() {
            let slot = emitted
                .iter_mut()
                .find(|(name, _)| *name == stream)
                .expect("a stream it was fed");
            slot.1.push_str(&residue);
        }
        emitted.sort();
        assert_eq!(
            emitted,
            vec![
                ("stderr".to_string(), tail.to_string()),
                ("stdout".to_string(), head.to_string()),
            ],
            "each stream owes back exactly its own bytes"
        );
    }

    fn register_leading_newline(id: &str) -> SecretGuard<'static> {
        registry()
            .register(
                SecretId::new(id),
                SecretCategory::BatchCapability,
                "unit test",
                SecretMaterial::from_bytes(b"\nQ7m2Zx9-RedTeam-relay"),
            )
            .expect("registerable")
    }

    const FRAME: &[u8] = b"{\"type\":\"success\"}\n";

    fn settle(output: &mut RelayedOutput, stream: ResidentProcessStream) -> Vec<u8> {
        output.settle_resident_bytes("exec", "job:1", "repl:a", 1, stream, FRAME)
    }

    #[test]
    fn undeclared_stdout_and_stderr_stay_byte_streams() {
        let _guard = register_leading_newline("relay-lines-undeclared");
        let held = &FRAME[..FRAME.len() - 1];

        let mut output = RelayedOutput::default();
        assert_eq!(settle(&mut output, ResidentProcessStream::Stdout), held);

        let mut output = RelayedOutput::default();
        output.declare_stdout_framing("exec", "job:1", "repl:a", ResidentStreamFraming::Lines);
        assert_eq!(settle(&mut output, ResidentProcessStream::Stderr), held);

        let mut output = RelayedOutput::default();
        output.declare_stdout_framing("exec", "job:1", "repl:a", ResidentStreamFraming::Lines);
        output.declare_stdout_framing("exec", "job:1", "repl:a", ResidentStreamFraming::Bytes);
        assert_eq!(settle(&mut output, ResidentProcessStream::Stdout), held);
    }

    #[test]
    fn a_declaration_binds_to_the_first_generation_that_speaks() {
        let _guard = register_leading_newline("relay-lines-generation");
        let mut output = RelayedOutput::default();
        output.declare_stdout_framing("exec", "job:1", "repl:a", ResidentStreamFraming::Lines);
        assert_eq!(settle(&mut output, ResidentProcessStream::Stdout), FRAME);
        let next = output.settle_resident_bytes(
            "exec",
            "job:1",
            "repl:a",
            2,
            ResidentProcessStream::Stdout,
            FRAME,
        );
        assert_eq!(next, &FRAME[..FRAME.len() - 1]);
    }

    #[test]
    fn line_framing_survives_a_lost_link() {
        let _guard = register_leading_newline("relay-lines-reconnect");
        let mut output = RelayedOutput::default();
        output.declare_stdout_framing("exec", "job:1", "repl:a", ResidentStreamFraming::Lines);
        assert_eq!(settle(&mut output, ResidentProcessStream::Stdout), FRAME);
        output.forget_executor("exec");
        assert!(
            output.streams.is_empty(),
            "the link's scrubbers are dropped"
        );
        assert_eq!(
            settle(&mut output, ResidentProcessStream::Stdout),
            FRAME,
            "the same generation, rebuilt after the reconnect, is still line-framed"
        );
    }

    #[test]
    fn only_the_bound_generations_exit_ends_its_declaration() {
        let _guard = register_leading_newline("relay-lines-exit");
        let shared = RelayedOutput::shared();
        let process = resident_process_key("exec", "job:1", "repl:a");
        shared.lock().unwrap().declare_stdout_framing(
            "exec",
            "job:1",
            "repl:a",
            ResidentStreamFraming::Lines,
        );
        assert_eq!(
            settle(&mut shared.lock().unwrap(), ResidentProcessStream::Stdout),
            FRAME
        );

        shared.lock().unwrap().declare_stdout_framing(
            "exec",
            "job:1",
            "repl:a",
            ResidentStreamFraming::Lines,
        );
        finish_resident_process(&shared, "exec", "job:1", "repl:a", 1);
        assert_eq!(
            shared.lock().unwrap().line_framed_stdout.get(&process),
            Some(&None)
        );
        let second = shared.lock().unwrap().settle_resident_bytes(
            "exec",
            "job:1",
            "repl:a",
            2,
            ResidentProcessStream::Stdout,
            FRAME,
        );
        assert_eq!(second, FRAME);

        finish_resident_process(&shared, "exec", "job:1", "repl:a", 2);
        assert!(shared.lock().unwrap().line_framed_stdout.is_empty());
    }

    #[test]
    fn a_line_framed_stdout_tail_is_scrubbed_and_released_at_exit() {
        let _newline = register_leading_newline("relay-lines-tail-newline");
        let _guard = register("relay-lines-tail", LONG);
        let shared = RelayedOutput::shared();
        shared.lock().unwrap().declare_stdout_framing(
            "exec",
            "job:1",
            "repl:a",
            ResidentStreamFraming::Lines,
        );
        assert_eq!(
            settle(&mut shared.lock().unwrap(), ResidentProcessStream::Stdout),
            FRAME,
            "the stream is line-framed"
        );

        let prefix = &LONG[..10];
        let settled = shared.lock().unwrap().settle_resident_bytes(
            "exec",
            "job:1",
            "repl:a",
            1,
            ResidentProcessStream::Stdout,
            format!("{{\"v\":\"{LONG}\",\"w\":\"{prefix}").as_bytes(),
        );
        assert_eq!(
            settled, b"{\"v\":\"[REDACTED]\",\"w\":\"",
            "an unsettled tail must not go out early"
        );

        let residue = finish_resident_process(&shared, "exec", "job:1", "repl:a", 1);
        assert_eq!(
            residue,
            vec![(ResidentProcessStream::Stdout, prefix.as_bytes().to_vec())],
            "the exit owes the caller the bytes the line-framed stream withheld"
        );
        assert!(shared.lock().unwrap().line_framed_stdout.is_empty());
    }

    #[test]
    fn a_lost_link_forgets_only_its_own_streams() {
        let mut output = RelayedOutput::default();
        let mine = resident_stream_key("gone", "job:1", "main", 1, ResidentProcessStream::Stdout);
        let theirs = resident_stream_key("live", "job:1", "main", 1, ResidentProcessStream::Stdout);
        output.settle_text(&mine, "x");
        output.settle_text(&theirs, "y");
        output.forget_executor("gone");
        assert!(!output.streams.contains_key(&mine));
        assert!(output.streams.contains_key(&theirs));
    }
}
