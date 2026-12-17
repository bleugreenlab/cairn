pub mod http;
pub mod wire;

pub use http::{post_clip, ClipStream, OpenAiSpeechEndpoint};
pub use wire::{build_body, SpeechBody, SpeechUsage, StreamFormat, TYPED_FIELDS};

#[cfg(test)]
mod tests;
