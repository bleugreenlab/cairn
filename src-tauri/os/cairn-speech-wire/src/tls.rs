use std::sync::Arc;

use rustls::ClientConfig;

use crate::SpeechWireError;

pub(crate) fn client_config() -> Result<Arc<ClientConfig>, SpeechWireError> {
    if cairn_tls::root_store().is_empty() {
        return Err(SpeechWireError::Transport(
            "no native root certificates were found, so a TLS connection cannot be verified"
                .to_string(),
        ));
    }
    Ok(cairn_tls::websocket_config())
}
