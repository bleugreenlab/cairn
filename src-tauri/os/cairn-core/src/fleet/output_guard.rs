//! The runner's own pass over output that came back from an executor.
//!
//! An executor already scrubs what it emits, so this is a second pass over the
//! same bytes — but it is not a redundant one, because the two registries hold
//! deliberately different sets. The executor registers the per-batch relay
//! capability it injects and nothing else; a remote machine is never told the
//! runner's own credentials, which is the CAIRN-3385 property. Meanwhile the
//! runner mints a per-process relay capability for each terminal, REPL,
//! workflow, and dev instance, and registers it here. On unix the executor
//! keeps that capability out of the process's environment and attaches it to
//! calls on the lineage socket; only on Windows does the process carry it in
//! `CAIRN_MCP_SECRET`. Neither way does the executor register it for
//! scrubbing, so the credential most likely to appear in a resident process's
//! output is precisely the one the executor cannot recognize. Each end scrubs
//! for what it knows.
//!
//! Relayed output arrives in chunks whose boundaries fall wherever the
//! executor's coalescer put them, so this pass is streaming rather than
//! per-chunk: a value split across two frames is only contiguous if one carry
//! sees both halves. That makes an explicit end-of-stream flush mandatory. A
//! stream that is dropped without one loses whatever the scrubber was still
//! withholding, and that failure reads as a rendering glitch rather than a bug,
//! which is why every caller here drains at its terminal outcome.
//!
//! A resident process whose stdout is a newline-delimited protocol declares
//! `Lines` framing in its spec, and that stdout stream is scrubbed line-framed
//! here too ([`StreamingScrubber::line_framed`]). The runner registers its MCP
//! secret as raw random bytes, so on one install in 256 that secret begins with
//! a newline, and a byte-stream pass would hold back the terminator of every
//! frame the process writes.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use cairn_common::executor_protocol::{
    BatchOutputFrame, BatchOutputPipe, ResidentProcessStream, ResidentStreamFraming,
};
use cairn_uri::OutputOwner;

use crate::orchestrator::Orchestrator;
use cairn_core_base::execution_outputs::{self, CaptureEnd, CaptureSummary};

use crate::security::StreamingScrubber;

/// Streaming scrubbers for relayed output, one per live stream.
#[derive(Default)]
pub(crate) struct RelayedOutput {
    pub(super) capture: Option<SharedBatchCapture>,
    streams: HashMap<String, StreamingScrubber>,
    /// Resident processes whose start declared line-framed stdout, keyed by
    /// [`resident_process_key`], with the generation that start became once its
    /// stdout first speaks.
    ///
    /// Recorded before the start goes out, so its first chunk already sees it,
    /// and held for the life of that process rather than of one scrubber: a
    /// resident process outlives its executor link, and the scrubbers a lost
    /// link drops are rebuilt from this when the process speaks again. It ends
    /// with the generation it is bound to, or when the next start declares.
    line_framed_stdout: HashMap<String, Option<u64>>,
}

/// A guard shared between the callback that feeds it and the batch that drains
/// it. The batch holds its own handle, so a context revoked early — by a lost
/// link, or by the result arriving before the submitting future returns — still
/// gets flushed by the code that knows the batch is over.
pub(crate) type SharedRelayedOutput = Arc<Mutex<RelayedOutput>>;

pub(super) type SharedBatchCapture = Arc<tokio::sync::Mutex<BatchCapture>>;

pub(super) struct BatchCapture {
    pub(super) request_id: String,
    attempt: String,
    pub(super) granted: bool,
    items: HashMap<String, ItemCapture>,
}

struct ItemCapture {
    owner: OutputOwner,
    index: usize,
    accepted: bool,
    failed: bool,
    expected_invocations: usize,
    legacy: Option<StreamingScrubber>,
    /// The persisted file interleaves the individually scrubbed pipes. Scrub
    /// that joined byte sequence too, including words split across pipes.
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
            // A later frame cannot restore the missing input to the scrubber.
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
    pub(super) fn shared(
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
                    | OutputOwner::TaskBatchItem { request_id: id, .. }
                        if id == request_id => {}
                    _ => return None,
                }
                Some((
                    crate::runs::batches::checks::run_item_stream_id(tool_use_id, index),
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

    /// Bind even quiet items before sending the grant. The caller holds this
    /// capture gate until it knows whether the send succeeded.
    pub(super) async fn prepare_grant(&mut self, orch: &Orchestrator) {
        for item in self.items.values_mut() {
            item.accepted = match execution_outputs::accept_batch_attempt(
                orch.output_access(),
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

    pub(super) async fn discard_unsent_grant(&mut self, orch: &Orchestrator) {
        for item in self.items.values_mut().filter(|item| item.accepted) {
            if execution_outputs::release_batch_attempt(
                orch.output_access(),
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

    /// An allowed in-place rerun may lose its entire relay. The earlier
    /// invocation's two EOFs cannot prove that later invocation's output.
    pub(super) fn expect_rerun(&mut self, stream_id: &str) {
        if self.granted {
            if let Some(item) = self.items.get_mut(stream_id) {
                item.expected_invocations = item.expected_invocations.saturating_add(1);
            }
        }
    }

    /// Returns whether this frame belongs to a registered item in the grant.
    pub(super) async fn receive(
        &mut self,
        orch: &Orchestrator,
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
        item.append(orch, attempt, &settled).await;
        true
    }

    /// Close the in-memory relay before the batch settles. Only a real batch
    /// result can seal every item here; other outcomes may be retried or adopted.
    pub(super) async fn drain(
        &mut self,
        orch: &Orchestrator,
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
            item.append(orch, &self.attempt, &pending).await;
            if let Some(mut merged) = item.merged.take() {
                item.commit(orch, &self.attempt, &merged.flush()).await;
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
                    orch.output_access(),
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

    async fn append(&mut self, orch: &Orchestrator, attempt: &str, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        let merged = self
            .merged
            .get_or_insert_with(StreamingScrubber::default)
            .push(bytes);
        self.commit(orch, attempt, &merged).await;
    }

    async fn commit(&mut self, orch: &Orchestrator, attempt: &str, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        if !self.accepted {
            self.failed = true;
            return;
        }
        match execution_outputs::append_batch(orch.output_access(), &self.owner, attempt, bytes)
            .await
        {
            Ok(Some((generation, committed_offset))) => {
                let _ = orch.services.emitter.emit(
                    "execution-output-progress",
                    serde_json::json!({
                        "uri": self.owner.uri(),
                        "generation": generation,
                        "committedOffset": committed_offset,
                    }),
                );
            }
            _ => self.failed = true,
        }
    }
}

/// Separator for composite stream keys. A unit separator cannot occur in an
/// executor id, a process key, or a stream name, so no two streams can collide
/// by spelling.
const KEY_SEPARATOR: char = '\u{1f}';

/// Every stream a resident process can produce.
///
/// The exit flush walks this list to drain a process whose streams it cannot
/// enumerate from the exit event itself, which carries no stream of its own. A
/// stream missing from it is never flushed, and an unflushed stream truncates
/// silently rather than failing — so the list is held closed by the compiler
/// through [`stream_index`], not by this comment.
const RESIDENT_STREAMS: [ResidentProcessStream; 3] = [
    ResidentProcessStream::Stdout,
    ResidentProcessStream::Stderr,
    ResidentProcessStream::Pty,
];

/// Where a stream sits in [`RESIDENT_STREAMS`], and how it is named in a key.
///
/// Exhaustive by construction: adding a variant to `ResidentProcessStream`
/// stops this compiling, which is the point. Whoever adds it is then forced to
/// place it in the flush list rather than discovering later that one stream's
/// tail quietly disappears.
///
/// It also keeps stream identity out of the `Debug` derive. Spelling the stream
/// into a key via `{stream:?}` would make two scrubbers distinct because of how
/// a derive happens to render — a rename would silently repartition live
/// streams, splicing one process's carry onto another's.
const fn stream_index(stream: ResidentProcessStream) -> usize {
    match stream {
        ResidentProcessStream::Stdout => 0,
        ResidentProcessStream::Stderr => 1,
        ResidentProcessStream::Pty => 2,
    }
}

impl RelayedOutput {
    pub(crate) fn shared() -> SharedRelayedOutput {
        Arc::new(Mutex::new(Self::default()))
    }

    fn stream(&mut self, key: &str) -> &mut StreamingScrubber {
        self.streams.entry(key.to_string()).or_default()
    }

    /// Scrub a chunk, returning the part that cannot still be part of a value
    /// arriving in the next one.
    pub(crate) fn settle_bytes(&mut self, key: &str, chunk: &[u8]) -> Vec<u8> {
        self.stream(key).push(chunk)
    }

    /// Record how the next start of one resident process frames its stdout.
    ///
    /// Every start declares, so a process restarted as a byte stream drops a
    /// line-framed declaration its previous start left unclaimed.
    pub(crate) fn declare_stdout_framing(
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

    /// Scrub a chunk of one resident process's stream.
    ///
    /// Only a stdout stream whose start declared `Lines` is scrubbed
    /// line-framed; stderr, a PTY, and an undeclared stdout stay byte streams.
    pub(crate) fn settle_resident_bytes(
        &mut self,
        executor_id: &str,
        holder_key: &str,
        process_key: &str,
        generation: u64,
        stream: ResidentProcessStream,
        chunk: &[u8],
    ) -> Vec<u8> {
        let key = resident_stream_key(executor_id, holder_key, process_key, generation, stream);
        // Built into the registry like every stream here, and drained by
        // `finish_bytes` at the process's exit or `finish_all_text` at the
        // batch's end.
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

    /// Whether this generation's stdout is line-framed, binding an unclaimed
    /// declaration to the first generation that speaks.
    ///
    /// A declaration bound to another generation belongs to that start, so a
    /// stream of an older generation still draining after a restart stays a
    /// byte stream.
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

    /// Forget a line-framed declaration once the generation it is bound to
    /// exits. An unbound declaration is a start still to speak, so an older
    /// generation's exit leaves it alone.
    fn end_line_framing(&mut self, process: &str, generation: u64) {
        if self.line_framed_stdout.get(process) == Some(&Some(generation)) {
            self.line_framed_stdout.remove(process);
        }
    }

    /// Text form of [`Self::settle_bytes`].
    ///
    /// The scrubber releases only on character boundaries, so the conversion is
    /// exact for a UTF-8 stream and lossy only for output that was never text.
    pub(crate) fn settle_text(&mut self, key: &str, chunk: &str) -> String {
        let settled = self.settle_bytes(key, chunk.as_bytes());
        String::from_utf8_lossy(&settled).into_owned()
    }

    /// Release one stream's withheld tail and forget the stream.
    pub(crate) fn finish_bytes(&mut self, key: &str) -> Vec<u8> {
        self.streams
            .remove(key)
            .map(|mut scrubber| scrubber.flush())
            .unwrap_or_default()
    }

    /// Release every stream's withheld tail, keyed as the caller keyed it.
    ///
    /// Empty tails are dropped rather than reported, so a caller can publish
    /// everything this returns without filtering.
    pub(crate) fn finish_all_text(&mut self) -> Vec<(String, String)> {
        std::mem::take(&mut self.streams)
            .into_iter()
            .filter_map(|(key, mut scrubber)| {
                let residue = scrubber.flush();
                (!residue.is_empty()).then(|| (key, String::from_utf8_lossy(&residue).into_owned()))
            })
            .collect()
    }

    /// Drop every stream belonging to one executor link.
    ///
    /// A link that dies mid-stream never delivers the exits that would have
    /// drained its processes, so without this the map keeps a scrubber per
    /// process that will never speak again.
    ///
    /// Framing declarations are kept. The processes themselves outlive the
    /// link, and a stream rebuilt after a reconnect must be framed as its start
    /// declared; a byte-stream rebuild would bring back the stall line framing
    /// exists to prevent.
    pub(crate) fn forget_executor(&mut self, executor_id: &str) {
        let prefix = format!("{executor_id}{KEY_SEPARATOR}");
        self.streams.retain(|key, _| !key.starts_with(&prefix));
    }
}

/// Identity of one resident process across its starts: the stream key without
/// a generation or a stream, because a framing declaration is made before the
/// executor names the generation.
fn resident_process_key(executor_id: &str, holder_key: &str, process_key: &str) -> String {
    format!("{executor_id}{KEY_SEPARATOR}{holder_key}{KEY_SEPARATOR}{process_key}")
}

/// Identity of one resident process's stream, stable across its lifetime.
///
/// The generation is part of it because a process key is reused: a terminal that
/// exits and respawns under the same key is a different stream, and carrying the
/// old scrubber's withheld bytes into it would splice one process's output onto
/// another's.
pub(crate) fn resident_stream_key(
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

/// How many sequence numbers below `u64::MAX` are set aside for the tails
/// [`finish_resident_process`] releases at exit, one per stream. An executor
/// numbers its own chunks upward from 1 and never reaches them.
pub(crate) const RELEASED_TAIL_SEQUENCES: u64 = 16;

/// Whether an `Output` sequence names a tail the runner released at exit
/// rather than a chunk the executor sent.
pub fn is_released_tail(sequence: u64) -> bool {
    sequence > u64::MAX - RELEASED_TAIL_SEQUENCES
}

/// Drain every stream of one resident process, in the order they are declared.
///
/// Called when the process exits, before the exit reaches its subscribers, so
/// the last bytes land in the scrollback the exit is about to seal.
pub(crate) fn finish_resident_process(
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

/// Release what a finished batch's output scrubbers are still withholding.
///
/// The last bytes of a stream are exactly the ones a scrubber holds back, so a
/// batch that ends without draining loses its own tail. Every submission path
/// calls this at its terminal outcome, whatever that outcome was — completion,
/// failure, cancellation, a lost executor all end the same await — and the run
/// identity is passed in rather than looked up, because by this point the batch's
/// callback context has usually already been revoked.
pub(crate) fn flush_batch_output(
    orch: &crate::orchestrator::Orchestrator,
    output: &SharedRelayedOutput,
    run_context: Option<&cairn_core_base::run_context::RunContext>,
) {
    let residue = output.lock().unwrap().finish_all_text();
    let Some(run_context) = run_context else {
        return;
    };
    for (stream_id, chunk) in residue {
        let _ = orch.services.emitter.emit(
            "run-output",
            serde_json::json!({
                "runId": run_context.run_id,
                "toolUseId": stream_id,
                "chunk": chunk,
                "stream": "stdout",
            }),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::security::{registry, SecretCategory, SecretGuard, SecretId, SecretMaterial};
    use base64::Engine;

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

    /// Two credentials with the SHORTER one earlier in the stream. This is the
    /// shape that defeats a scan which takes whichever needle matches first:
    /// such a scan copies everything before its hit verbatim, so the shorter
    /// value sitting earlier goes out in the clear.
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

    /// Drive one stream through the guard, splitting it at `at`.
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

    /// The property, not the path: two registered values at different offsets
    /// and one of them in two forms, split at EVERY boundary. A single
    /// credential appearing once cannot fail on a scan loop no matter how the
    /// loop is written, which is how the first version of this shipped broken.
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
            // Deliberately not one exact string. Unpadded base64 is a proper
            // prefix of the padded form, so a split landing inside the token
            // lets the unpadded needle match before the padding arrives, leaving
            // `==` behind the marker. What survives is padding, never credential
            // bytes — the assertions above hold at every split — so the property
            // is what gets pinned here and the cosmetic residue is recorded in
            // docs/secret-redaction.md rather than contorted away.
            let normalized = out.replace("[REDACTED]==", "[REDACTED]");
            assert_eq!(
                normalized, "a [REDACTED] b [REDACTED] c [REDACTED] d",
                "split {at}"
            );
        }
    }

    /// What the flush is actually for.
    ///
    /// A stream that ends on a run of alphabet bytes leaves the scrubber holding
    /// them: at that moment they are indistinguishable from the first half of a
    /// credential whose second half has not arrived, and only end of stream
    /// resolves it. A finalize path that skips the flush therefore does not leak
    /// — it TRUNCATES, silently, which is why the failure reads as a rendering
    /// glitch rather than as a bug, and why it earns a test of its own.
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

    /// And the flush still scrubs what it releases: a credential arriving as the
    /// very last bytes of a stream is redacted by the flush, not handed over raw.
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
        // Draining forgets the streams, so a second drain is a no-op rather than
        // a replay.
        assert!(output.finish_all_text().is_empty());
    }

    /// Each stream carries its own scrubber.
    ///
    /// Halves of a value that land on two different streams are two ordinary
    /// strings, and each stream must return its own bytes rather than borrow the
    /// other's carry. Sharing one scrubber across streams would splice output
    /// that was never adjacent, which corrupts interleaved stdout and stderr for
    /// the sake of a match that was never really there.
    #[test]
    fn each_stream_carries_its_own_scrubber() {
        let _guard = register("relay-split-streams", LONG);
        let mut output = RelayedOutput::default();
        let (head, tail) = LONG.split_at(8);
        // `head` begins the credential, so it waits; `tail` does not begin it,
        // so it settles at once. That asymmetry is the point: if the two streams
        // shared one carry, `tail` would complete `head` into a match that was
        // never contiguous in either stream.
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

    /// A value beginning with a newline, as one raw random secret in 256 does.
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

    /// Without a declaration, and on stderr even with one, the stream keeps the
    /// byte-stream rule and withholds a terminator that begins the value.
    #[test]
    fn undeclared_stdout_and_stderr_stay_byte_streams() {
        let _guard = register_leading_newline("relay-lines-undeclared");
        let held = &FRAME[..FRAME.len() - 1];

        let mut output = RelayedOutput::default();
        assert_eq!(settle(&mut output, ResidentProcessStream::Stdout), held);

        let mut output = RelayedOutput::default();
        output.declare_stdout_framing("exec", "job:1", "repl:a", ResidentStreamFraming::Lines);
        assert_eq!(settle(&mut output, ResidentProcessStream::Stderr), held);

        // A restart declared as bytes replaces the line-framed declaration.
        let mut output = RelayedOutput::default();
        output.declare_stdout_framing("exec", "job:1", "repl:a", ResidentStreamFraming::Lines);
        output.declare_stdout_framing("exec", "job:1", "repl:a", ResidentStreamFraming::Bytes);
        assert_eq!(settle(&mut output, ResidentProcessStream::Stdout), held);
    }

    /// A declaration belongs to the start that made it: the first stdout
    /// stream claims it, and the next generation is framed only if its own
    /// start declares again.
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

    /// A resident process outlives its executor link. The scrubbers a lost
    /// link drops are rebuilt when the process speaks again, and the rebuilt
    /// stdout must still be line-framed, or the stall comes back on every
    /// reconnect.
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

    /// A declaration ends with the generation it is bound to, but an older
    /// generation's exit arriving after a restart has declared does not take
    /// the new start's declaration with it.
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

        // Restart: generation 2 declares before generation 1's exit arrives.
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

    /// A line-framed stdout that ends without a newline, as a process that
    /// dies mid-frame leaves it: the unterminated line waits like any byte
    /// stream's tail, and the exit drains it scrubbed rather than dropping it.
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
