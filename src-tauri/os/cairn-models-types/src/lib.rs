//! The cairn-models facet's vocabulary.
//!
//! Which providers exist ([`provider_id`], [`catalog`]), how their usage is
//! reported ([`usage`]), how per-account measurements pool into one
//! provider's capacity ([`pool`]), and what an image offer ([`image`]), a
//! speech offer ([`speech`]) and an embedding offer ([`embedding`]) can do,
//! and what a subscription account's plan costs ([`subscription`]). How a
//! decision offer's answers are measured is [`decision`].
//! Which model a provider's offer or a leaderboard's name is, across
//! providers, is [`identity`]; where licensed public benchmarks place a
//! model on the capability ladder is [`benchmarks`].
//! Pure values and pure functions only; this crate depends on no other
//! workspace crate, so anything that only needs to name a provider or render
//! a usage window can depend on it alone.
pub mod benchmarks;
pub mod catalog;
pub mod decision;
pub mod drain;
pub mod embedding;
pub mod identity;
pub mod image;
pub mod pool;
pub mod provider_id;
pub mod speech;
pub mod subscription;
pub mod supply;
pub mod tokenizers;
pub mod usage;

pub use provider_id::ApiProvider;
