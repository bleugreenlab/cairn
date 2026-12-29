use std::collections::HashMap;
use std::sync::Mutex;

use tokio::sync::Semaphore;

pub const MAX_CONCURRENT_RENDERS: usize = 2;

pub struct RenderSlots {
    pub permits: Semaphore,
    pub readers: Mutex<HashMap<String, usize>>,
}

impl Default for RenderSlots {
    fn default() -> Self {
        Self {
            permits: Semaphore::new(MAX_CONCURRENT_RENDERS),
            readers: Mutex::default(),
        }
    }
}
