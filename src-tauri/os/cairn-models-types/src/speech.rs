use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AudioEncoding {
    // WHY: raw PCM has no header, so it always carries its rate, and PCM and MP3
    // chunks concatenate byte-wise.
    PcmS16le,
    Mp3,
    // WHY: each request returns a complete Ogg stream, so multi-request output is
    // chained Ogg.
    Opus,
}

impl AudioEncoding {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PcmS16le => "pcm",
            Self::Mp3 => "mp3",
            Self::Opus => "opus",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AudioFormat {
    pub encoding: AudioEncoding,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_rate: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bitrate_kbps: Option<u32>,
}

impl AudioFormat {
    pub const fn pcm(sample_rate: u32) -> Self {
        Self {
            encoding: AudioEncoding::PcmS16le,
            sample_rate: Some(sample_rate),
            bitrate_kbps: None,
        }
    }

    pub const fn any(encoding: AudioEncoding) -> Self {
        Self {
            encoding,
            sample_rate: None,
            bitrate_kbps: None,
        }
    }

    pub const fn fixed(encoding: AudioEncoding, sample_rate: u32, bitrate_kbps: u32) -> Self {
        Self {
            encoding,
            sample_rate: Some(sample_rate),
            bitrate_kbps: Some(bitrate_kbps),
        }
    }

    pub fn serves(&self, requested: &AudioFormat) -> bool {
        let agrees = |offered: Option<u32>, asked: Option<u32>| {
            asked.is_none_or(|asked| offered == Some(asked))
        };
        self.encoding == requested.encoding
            && agrees(self.sample_rate, requested.sample_rate)
            && agrees(self.bitrate_kbps, requested.bitrate_kbps)
    }
}

// WHY: this is ElevenLabs' `output_format` spelling, which its wire sends as is.
impl fmt::Display for AudioFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.encoding.as_str())?;
        if let Some(rate) = self.sample_rate {
            write!(f, "_{rate}")?;
            if let Some(kbps) = self.bitrate_kbps {
                write!(f, "_{kbps}")?;
            }
        }
        Ok(())
    }
}

impl FromStr for AudioFormat {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let mut parts = value.trim().split('_');
        let encoding = match parts.next().unwrap_or_default() {
            "pcm" => AudioEncoding::PcmS16le,
            "mp3" => AudioEncoding::Mp3,
            "opus" => AudioEncoding::Opus,
            other => {
                return Err(format!(
                    "unknown audio encoding '{other}' in '{value}'; expected pcm, mp3 or opus"
                ))
            }
        };
        let mut number = |what: &str| -> Result<Option<u32>, String> {
            parts
                .next()
                .map(|part| {
                    part.parse::<u32>()
                        .map_err(|_| format!("'{part}' in '{value}' is not a {what}"))
                })
                .transpose()
        };
        let sample_rate = number("sample rate")?;
        let bitrate_kbps = number("bitrate")?;
        if parts.next().is_some() {
            return Err(format!(
                "'{value}' has too many parts; expected codec[_rate[_kbps]]"
            ));
        }
        Ok(Self {
            encoding,
            sample_rate,
            bitrate_kbps,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InputStreaming {
    Native,
    Segmented,
}

impl InputStreaming {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Segmented => "segmented",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StyleControl {
    None,
    Instructions,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpeedRange {
    pub min_percent: u16,
    pub max_percent: u16,
}

impl SpeedRange {
    pub fn admits(&self, speed: f32) -> bool {
        let percent = speed * 100.0;
        speed.is_finite()
            && percent >= f32::from(self.min_percent) - 1e-3
            && percent <= f32::from(self.max_percent) + 1e-3
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpeechCapabilities {
    pub input: InputStreaming,
    pub formats: Vec<AudioFormat>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speed: Option<SpeedRange>,
    pub style: StyleControl,
}

impl fmt::Display for SpeechCapabilities {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let formats: Vec<String> = self.formats.iter().map(ToString::to_string).collect();
        write!(f, "{} · {}", self.input.as_str(), formats.join("|"))?;
        if let Some(speed) = self.speed {
            write!(f, " · speed {}–{}%", speed.min_percent, speed.max_percent)?;
        }
        if self.style == StyleControl::Instructions {
            f.write_str(" · instructions")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_format_string_round_trips() {
        for text in ["pcm_24000", "mp3_44100_128", "opus_48000_64", "mp3", "opus"] {
            let format: AudioFormat = text.parse().unwrap();
            assert_eq!(format.to_string(), text);
        }
        assert_eq!(
            "pcm_16000".parse::<AudioFormat>().unwrap(),
            AudioFormat::pcm(16_000)
        );
        assert!("wav_44100"
            .parse::<AudioFormat>()
            .unwrap_err()
            .contains("unknown audio encoding"));
        assert!("mp3_x"
            .parse::<AudioFormat>()
            .unwrap_err()
            .contains("sample rate"));
        assert!("mp3_1_2_3"
            .parse::<AudioFormat>()
            .unwrap_err()
            .contains("too many"));
    }

    #[test]
    fn an_unset_request_field_is_served_by_any_value() {
        let offered = AudioFormat::fixed(AudioEncoding::Mp3, 44_100, 128);
        assert!(offered.serves(&AudioFormat::any(AudioEncoding::Mp3)));
        assert!(offered.serves(&"mp3_44100".parse().unwrap()));
        assert!(!offered.serves(&"mp3_44100_192".parse().unwrap()));
        assert!(!offered.serves(&AudioFormat::any(AudioEncoding::Opus)));
        assert!(!AudioFormat::any(AudioEncoding::Mp3).serves(&"mp3_44100".parse().unwrap()));
    }

    #[test]
    fn speed_is_admitted_inclusively_by_percent() {
        let range = SpeedRange {
            min_percent: 70,
            max_percent: 120,
        };
        assert!(range.admits(0.7) && range.admits(1.2) && range.admits(1.0));
        assert!(!range.admits(0.69) && !range.admits(1.21) && !range.admits(f32::NAN));
    }

    #[test]
    fn capabilities_render_as_one_compact_line() {
        let capabilities = SpeechCapabilities {
            input: InputStreaming::Segmented,
            formats: vec![
                AudioFormat::pcm(24_000),
                AudioFormat::any(AudioEncoding::Mp3),
                AudioFormat::any(AudioEncoding::Opus),
            ],
            speed: Some(SpeedRange {
                min_percent: 25,
                max_percent: 400,
            }),
            style: StyleControl::Instructions,
        };
        let json = serde_json::to_value(&capabilities).unwrap();
        assert_eq!(
            json["formats"][0],
            serde_json::json!({"encoding": "pcm-s16le", "sampleRate": 24000})
        );
        assert_eq!(
            serde_json::from_value::<SpeechCapabilities>(json).unwrap(),
            capabilities
        );
    }
}
