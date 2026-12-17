pub mod wire;
pub mod ws;

pub use wire::{Alignment, ElevenLabsExtras, ServerEvent, TextNormalization, VoiceSettings};
pub use ws::{ElevenLabsEndpoint, ElevenLabsOpen, ElevenLabsSocket, DEFAULT_BASE};

#[cfg(test)]
mod tests;
