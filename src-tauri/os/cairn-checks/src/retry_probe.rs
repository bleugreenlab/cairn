use std::collections::HashMap;

type RetryListeners = HashMap<String, tokio::sync::mpsc::UnboundedSender<String>>;
static RECORDING_RETRIES: std::sync::LazyLock<std::sync::Mutex<RetryListeners>> =
    std::sync::LazyLock::new(Default::default);

pub fn notify_adoption_retry(id: &str, error: &str) {
    if let Some(listener) = RECORDING_RETRIES.lock().unwrap().get(id) {
        let _ = listener.send(error.to_string());
    }
}

#[doc(hidden)]
pub struct RetryListener(String);

impl Drop for RetryListener {
    fn drop(&mut self) {
        RECORDING_RETRIES.lock().unwrap().remove(&self.0);
    }
}

#[doc(hidden)]
pub fn observe_retry(id: String) -> (RetryListener, tokio::sync::mpsc::UnboundedReceiver<String>) {
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    assert!(RECORDING_RETRIES
        .lock()
        .unwrap()
        .insert(id.clone(), sender)
        .is_none());
    (RetryListener(id), receiver)
}
