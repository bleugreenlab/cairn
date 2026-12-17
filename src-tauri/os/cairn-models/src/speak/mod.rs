pub mod elevenlabs;
mod http;
mod native;
pub mod openai;
pub mod segment;
mod segmented;
mod usage;

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

pub use http::HttpSpeech;

use crate::interface::speak::{
    admit, InputStreaming, SpeakError, Speech, SpeechCall, SpeechTransport, SpeechWireError,
};

pub fn speak(transport: Arc<dyn SpeechTransport>, call: SpeechCall) -> Result<Speech, SpeakError> {
    let format = admit(call.route.wire(), &call.capabilities, &call.request)?;
    let cancel = Arc::new(AtomicBool::new(false));
    let (events, events_out) = crossbeam_channel::unbounded();
    let started = match call.capabilities.input {
        InputStreaming::Native => native::start(transport, call, format, cancel.clone(), events),
        InputStreaming::Segmented => {
            segmented::start(transport, call, format, cancel.clone(), events)
        }
    };
    started.map_err(|error| {
        SpeakError::Wire(SpeechWireError::Transport(format!(
            "could not start the speech worker: {error}"
        )))
    })?;
    Ok(Speech::new(events_out, cancel, format))
}

#[cfg(test)]
mod tests;
