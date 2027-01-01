use super::{
    DictationMode, ModelPurpose, VoiceError, VoiceModel, VoiceResult, VoiceServiceHandle,
    MAX_AUDIO_CHUNK_BYTES,
};
use base64::Engine;
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;

pub const COMMANDS: &[&str] = &[
    "voice_status",
    "voice_enable",
    "voice_download_model",
    "voice_set_preferred_model",
    "voice_disable",
    "voice_remove",
    "voice_stream_start",
    "voice_stream_feed",
    "voice_stream_finish",
    "voice_stream_cancel",
    "voice_set_dictation_mode",
    "voice_set_input_device",
];

fn argument<T: DeserializeOwned>(args: &Value, name: &str) -> VoiceResult<T> {
    serde_json::from_value(args.get(name).cloned().unwrap_or(Value::Null))
        .map_err(|error| VoiceError::InvalidInput(format!("Invalid arg '{name}': {error}")))
}

fn reply(value: impl Serialize) -> VoiceResult<Value> {
    serde_json::to_value(value).map_err(|error| VoiceError::Transport(error.to_string()))
}

pub(crate) async fn dispatch(
    voice: &VoiceServiceHandle,
    command: &str,
    args: &Value,
) -> VoiceResult<Value> {
    match command {
        "voice_status" => reply(voice.status().await?),
        "voice_enable" => reply(voice.enable().await?),
        "voice_disable" => reply(voice.disable().await?),
        "voice_remove" => reply(voice.remove().await?),
        "voice_download_model" => {
            let model: VoiceModel = argument(args, "model")?;
            reply(voice.download_model(model).await?)
        }
        "voice_set_preferred_model" => {
            let model: VoiceModel = argument(args, "model")?;
            let purpose: Option<ModelPurpose> = argument(args, "purpose")?;
            reply(
                voice
                    .set_preferred_model(purpose.unwrap_or_default(), model)
                    .await?,
            )
        }
        "voice_set_dictation_mode" => {
            let mode: DictationMode = argument(args, "mode")?;
            reply(voice.set_dictation_mode(mode).await?)
        }
        "voice_set_input_device" => {
            let device_id: Option<String> = argument(args, "deviceId")?;
            reply(voice.set_input_device(device_id).await?)
        }
        "voice_stream_start" => {
            reply(serde_json::json!({ "streamId": voice.stream_start().await? }))
        }
        "voice_stream_feed" => {
            let stream_id: String = argument(args, "streamId")?;
            let data: String = argument(args, "data")?;
            validate_audio_chunk(&data)?;
            reply(voice.stream_feed(stream_id, data).await?)
        }
        "voice_stream_finish" => {
            let stream_id: String = argument(args, "streamId")?;
            reply(voice.stream_finish(stream_id).await?)
        }
        "voice_stream_cancel" => {
            let stream_id: String = argument(args, "streamId")?;
            reply(voice.stream_cancel(stream_id).await?)
        }
        _ => Err(VoiceError::InvalidInput(format!(
            "{command} is not a voice command"
        ))),
    }
}

fn validate_audio_chunk(data: &str) -> VoiceResult<()> {
    let refused = |reason: &str| Err(VoiceError::InvalidInput(reason.into()));
    let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(data) else {
        return refused("voice audio chunk is not valid base64");
    };
    if bytes.is_empty() || bytes.len() > MAX_AUDIO_CHUNK_BYTES || bytes.len() % 4 != 0 {
        return refused("voice audio chunk has an invalid f32le length");
    }
    if bytes
        .as_chunks::<4>()
        .0
        .iter()
        .any(|chunk| !f32::from_le_bytes(*chunk).is_finite())
    {
        return refused("voice audio chunk contains a non-finite sample");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audio_that_the_engine_could_not_read_is_refused() {
        let encode = |bytes: &[u8]| base64::engine::general_purpose::STANDARD.encode(bytes);
        assert!(validate_audio_chunk(&encode(&0.5_f32.to_le_bytes())).is_ok());
        assert!(validate_audio_chunk(&encode(&vec![0; MAX_AUDIO_CHUNK_BYTES])).is_ok());
        for refused in [
            "not base64".to_owned(),
            String::new(),
            encode(&[0; 3]),
            encode(&f32::NAN.to_le_bytes()),
            encode(&vec![0; MAX_AUDIO_CHUNK_BYTES + 4]),
        ] {
            assert!(validate_audio_chunk(&refused).is_err());
        }
    }
}
