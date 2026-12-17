use std::path::Path;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::{write_json_atomically, PinFetch, PinOrigin, PinSource};

pub const CACHED_PIN: &str = "pin.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct CachedPin<P> {
    pub(super) etag: Option<String>,
    pub(super) pin: P,
}

pub struct Follow<'a, P> {
    pub name: &'a str,
    pub source: &'a dyn PinSource,
    pub cache_dir: &'a Path,
    pub embedded: &'a P,
    pub prefer_embedded: bool,
}

impl<P: Clone + Serialize + DeserializeOwned> Follow<'_, P> {
    pub fn effective(
        &self,
        accept: impl Fn(&str) -> Result<P, String>,
        still_valid: impl Fn(&P) -> bool,
    ) -> (P, PinOrigin) {
        if self.prefer_embedded {
            return (self.embedded.clone(), PinOrigin::Embedded);
        }
        let name = self.name;
        let cached = std::fs::read(self.cache_dir.join(CACHED_PIN))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<CachedPin<P>>(&bytes).ok())
            .filter(|cached| still_valid(&cached.pin));
        let fallback = |cached: Option<CachedPin<P>>| match cached {
            Some(cached) => (cached.pin, PinOrigin::Cached),
            None => (self.embedded.clone(), PinOrigin::Embedded),
        };
        match self
            .source
            .fetch(cached.as_ref().and_then(|cached| cached.etag.as_deref()))
        {
            Ok(PinFetch::NotModified) => match cached {
                Some(cached) => (cached.pin, PinOrigin::Published),
                None => fallback(None),
            },
            Ok(PinFetch::Body { text, etag }) => match accept(&text) {
                Ok(pin) => {
                    let record = CachedPin {
                        etag,
                        pin: pin.clone(),
                    };
                    if let Err(error) = write_json_atomically(self.cache_dir, CACHED_PIN, &record) {
                        log::warn!("{name}: could not cache the published pin: {error}");
                    }
                    (pin, PinOrigin::Published)
                }
                Err(error) => {
                    log::warn!("{name}: ignoring the published pin: {error}");
                    fallback(cached)
                }
            },
            Err(error) => {
                log::info!("{name}: the published pin is unreachable: {error}");
                fallback(cached)
            }
        }
    }
}
