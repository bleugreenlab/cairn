pub use cairn_core::internal::orchestrator::speak::testing::*;
use cairn_core::internal::orchestrator::speak::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_models::interface::speak::AudioEncoding;
use cairn_models::interface::speak::AudioFormat;
use cairn_models::interface::speak::SpeechRequest;
use std::time::Instant;

use cairn_core::models::UpdateSettings;

use std::time::Duration;
fn mp3() -> SpeechRequest {
    SpeechRequest {
        formats: vec![AudioFormat::any(AudioEncoding::Mp3)],
        ..SpeechRequest::new("alloy")
    }
}
async fn speak(
    orch: &Orchestrator,
    model: Option<&str>,
    request: SpeechRequest,
    text: &str,
    within: Duration,
    max_bytes: usize,
) -> Result<Spoken, String> {
    let orch = orch.clone();
    let model = model.map(str::to_string);
    let text = text.to_string();
    tokio::task::spawn_blocking(move || {
        orch.speak_blocking(
            None,
            model.as_deref(),
            None,
            request,
            &text,
            ClipLimits {
                deadline: Instant::now() + within,
                max_bytes,
            },
        )
    })
    .await
    .unwrap()
}
const SECOND: Duration = Duration::from_secs(1);
#[tokio::test(flavor = "multi_thread")]
async fn a_named_model_speaks_one_finished_clip_in_the_format_asked() {
    let (orch, voicebox, key) = workspace(Voicebox::new(&[b"ID3a", b"bc"])).await;
    let spoken = speak(
        &orch,
        Some("tts-1"),
        mp3(),
        "Hello there.",
        5 * SECOND,
        1 << 20,
    )
    .await
    .unwrap();
    assert_eq!(spoken.audio, b"ID3abc");
    assert_eq!(spoken.format.encoding, AudioEncoding::Mp3);
    assert_eq!(spoken.file_type(), ("mp3", "audio/mpeg"));
    assert_eq!(spoken.offer.provider, key);
    let asked = voicebox.asked.lock().unwrap();
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].0, "tts-1");
    assert_eq!(asked[0].1.trim(), "Hello there.");
    assert_eq!(asked[0].2, "mp3");
}
#[tokio::test(flavor = "multi_thread")]
async fn the_offer_default_pcm_comes_back_as_a_wav_file() {
    let (orch, _, _) = workspace(Voicebox::new(&[b"\x01\x00\x02\x00"])).await;
    let spoken = speak(
        &orch,
        Some("tts-1"),
        SpeechRequest::new("alloy"),
        "Hi.",
        5 * SECOND,
        1 << 20,
    )
    .await
    .unwrap();
    assert_eq!(spoken.format, AudioFormat::pcm(24_000));
    assert_eq!(spoken.file_type(), ("wav", "audio/wav"));
    assert_eq!(&spoken.audio[0..4], b"RIFF");
    assert_eq!(spoken.audio.len(), 44 + 4);
}
#[tokio::test(flavor = "multi_thread")]
async fn what_cannot_be_spoken_is_refused_before_any_call() {
    let (orch, voicebox, _) = workspace(Voicebox::new(&[b"x"])).await;
    let refused = speak(&orch, None, mp3(), "Hi.", SECOND, 1 << 20)
        .await
        .unwrap_err();
    assert!(refused.contains("`speechModel`"), "{refused}");
    let refused = speak(
        &orch,
        Some("tts-1"),
        SpeechRequest::new(" "),
        "Hi.",
        SECOND,
        1 << 20,
    )
    .await
    .unwrap_err();
    assert!(refused.contains("name a voice"), "{refused}");
    let refused = speak(&orch, Some("tts-1"), mp3(), "  ", SECOND, 1 << 20)
        .await
        .unwrap_err();
    assert!(refused.contains("no text"), "{refused}");
    assert!(voicebox.asked.lock().unwrap().is_empty());

    orch.update_settings(UpdateSettings {
        speech_model: Some(Some("tts-1".into())),
        ..Default::default()
    })
    .unwrap();
    assert!(speak(&orch, None, mp3(), "Hi.", 5 * SECOND, 1 << 20)
        .await
        .is_ok());
}
#[tokio::test(flavor = "multi_thread")]
async fn a_clip_that_outruns_its_deadline_is_dropped_and_its_call_cancelled() {
    let (voicebox, entry, cancellation) = Voicebox::cancellation_probe();
    let (orch, _, _) = workspace(voicebox).await;
    let refused = tokio::task::spawn_blocking(move || {
        orch.speak_with_deadline(None, Some("tts-1"), None, mp3(), "Hi.", || {
            entry
                .recv_timeout(10 * SECOND)
                .expect("the upstream iterator entered before arming the deadline");
            ClipLimits {
                deadline: Instant::now() + Duration::from_millis(10),
                max_bytes: 1 << 20,
            }
        })
    })
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(
        refused,
        "the speech did not finish before the item's timeout"
    );
    tokio::time::timeout(10 * SECOND, cancellation)
        .await
        .expect("the upstream clip acknowledged cancellation in time")
        .expect("the upstream clip observed cancellation");
}
#[tokio::test(flavor = "multi_thread")]
async fn a_clip_past_the_attachment_ceiling_is_refused() {
    let (orch, _, _) = workspace(Voicebox::new(&[b"0123456789"])).await;
    let refused = speak(&orch, Some("tts-1"), mp3(), "Hi.", 5 * SECOND, 4)
        .await
        .unwrap_err();
    assert!(refused.contains("a stored clip may hold"), "{refused}");
}
#[test]
fn pcm_is_wrapped_as_a_playable_wav() {
    let pcm = [1u8, 0, 2, 0, 3, 0];
    let file = wav(&pcm, 24_000);
    assert_eq!(&file[0..4], b"RIFF");
    assert_eq!(u32::from_le_bytes(file[4..8].try_into().unwrap()), 36 + 6);
    assert_eq!(&file[8..16], b"WAVEfmt ");
    assert_eq!(
        u16::from_le_bytes(file[22..24].try_into().unwrap()),
        1,
        "mono"
    );
    assert_eq!(u32::from_le_bytes(file[24..28].try_into().unwrap()), 24_000);
    assert_eq!(
        u32::from_le_bytes(file[28..32].try_into().unwrap()),
        48_000,
        "byte rate"
    );
    assert_eq!(&file[36..40], b"data");
    assert_eq!(u32::from_le_bytes(file[40..44].try_into().unwrap()), 6);
    assert_eq!(&file[44..], &pcm);
}
