use serde::{Deserialize, Serialize};

pub const CAIRN_GATEWAY_EMBED_MODEL: &str = "cohere-embed-v4";

pub const CAIRN_GATEWAY_KEY: &str = "cairn";

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum EmbeddingWidths {
    #[default]
    NativeOnly,
    Choices(Vec<u32>),
    UpTo {
        min: u32,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PurposeHandling {
    Native,
    Prefix { document: String, query: String },
    Ignored,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchLimits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_texts: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_chars: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_input_tokens: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EmbeddingCapabilities {
    #[serde(default)]
    pub native_dims: Option<u32>,
    #[serde(default)]
    pub widths: EmbeddingWidths,
    pub purpose: PurposeHandling,
    #[serde(default)]
    pub limits: BatchLimits,
}

impl EmbeddingCapabilities {
    // WHY: the gateway ignores `dims` and always embeds at 1536, and clients store
    // the width returned, so widths stay native-only. 96 is Cohere's per-request cap.
    pub fn cairn_gateway() -> Self {
        Self {
            native_dims: Some(1536),
            widths: EmbeddingWidths::NativeOnly,
            purpose: PurposeHandling::Native,
            limits: BatchLimits {
                max_texts: Some(96),
                max_chars: Some(48_000),
                max_input_tokens: None,
            },
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.native_dims == Some(0) {
            return Err("an embedding width must be greater than zero".to_string());
        }
        match (&self.widths, self.native_dims) {
            (EmbeddingWidths::NativeOnly, _) => Ok(()),
            (_, None) => Err(
                "an embedding model whose native width is unknown can only be native-only"
                    .to_string(),
            ),
            (EmbeddingWidths::UpTo { min }, Some(native)) if *min == 0 || *min > native => {
                Err(format!(
                    "a Matryoshka floor of {min} must be between 1 and the native width {native}"
                ))
            }
            (EmbeddingWidths::Choices(widths), Some(_)) if widths.is_empty() => {
                Err("a width choice list must name at least one width".to_string())
            }
            (EmbeddingWidths::Choices(widths), Some(_)) if widths.contains(&0) => {
                Err("an embedding width must be greater than zero".to_string())
            }
            _ => Ok(()),
        }
    }

    pub fn summary(&self) -> String {
        let mut parts: Vec<String> = Vec::new();
        parts.push(match self.native_dims {
            Some(native) => native.to_string(),
            None => "width unknown".to_string(),
        });
        parts.push(match &self.widths {
            EmbeddingWidths::NativeOnly => "native width only".to_string(),
            EmbeddingWidths::Choices(widths) => format!(
                "widths {}",
                widths
                    .iter()
                    .map(u32::to_string)
                    .collect::<Vec<_>>()
                    .join("/")
            ),
            EmbeddingWidths::UpTo { min } => format!("any width {min}–native"),
        });
        parts.push(
            match &self.purpose {
                PurposeHandling::Native => "native purpose",
                PurposeHandling::Prefix { document, query } => {
                    match (document.is_empty(), query.is_empty()) {
                        (true, false) => "query prefix",
                        (false, true) => "document prefix",
                        _ => "purpose prefixes",
                    }
                }
                PurposeHandling::Ignored => "no purpose",
            }
            .to_string(),
        );
        if let Some(texts) = self.limits.max_texts {
            parts.push(format!("≤{texts} texts"));
        }
        if let Some(chars) = self.limits.max_chars {
            parts.push(format!("≤{chars} chars"));
        }
        parts.join(" · ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn round_trip(capabilities: &EmbeddingCapabilities) -> serde_json::Value {
        let value = serde_json::to_value(capabilities).unwrap();
        assert_eq!(
            &serde_json::from_value::<EmbeddingCapabilities>(value.clone()).unwrap(),
            capabilities
        );
        value
    }

    #[test]
    fn every_width_and_purpose_shape_round_trips() {
        assert_eq!(
            round_trip(&EmbeddingCapabilities::cairn_gateway()),
            json!({
                "nativeDims": 1536,
                "widths": "nativeOnly",
                "purpose": "native",
                "limits": {"maxTexts": 96, "maxChars": 48000}
            })
        );
        let matryoshka = EmbeddingCapabilities {
            native_dims: Some(768),
            widths: EmbeddingWidths::UpTo { min: 64 },
            purpose: PurposeHandling::Prefix {
                document: "search_document: ".into(),
                query: "search_query: ".into(),
            },
            limits: BatchLimits {
                max_texts: Some(32),
                max_chars: Some(32_000),
                max_input_tokens: Some(2048),
            },
        };
        assert_eq!(
            round_trip(&matryoshka),
            json!({
                "nativeDims": 768,
                "widths": {"upTo": {"min": 64}},
                "purpose": {"prefix": {"document": "search_document: ", "query": "search_query: "}},
                "limits": {"maxTexts": 32, "maxChars": 32000, "maxInputTokens": 2048}
            })
        );
        let choices = EmbeddingCapabilities {
            native_dims: Some(1536),
            widths: EmbeddingWidths::Choices(vec![256, 512, 1024]),
            purpose: PurposeHandling::Ignored,
            limits: BatchLimits::default(),
        };
        assert_eq!(
            round_trip(&choices),
            json!({
                "nativeDims": 1536,
                "widths": {"choices": [256, 512, 1024]},
                "purpose": "ignored",
                "limits": {}
            })
        );
    }

    #[test]
    fn an_unknown_native_width_admits_only_native_only() {
        let mut capabilities = EmbeddingCapabilities {
            native_dims: None,
            widths: EmbeddingWidths::NativeOnly,
            purpose: PurposeHandling::Ignored,
            limits: BatchLimits::default(),
        };
        assert_eq!(capabilities.validate(), Ok(()));
        capabilities.widths = EmbeddingWidths::UpTo { min: 32 };
        assert!(capabilities.validate().is_err());
        capabilities.native_dims = Some(16);
        assert!(capabilities.validate().unwrap_err().contains("floor of 32"));
        capabilities.native_dims = Some(2560);
        assert_eq!(capabilities.validate(), Ok(()));
        capabilities.widths = EmbeddingWidths::Choices(vec![]);
        assert!(capabilities.validate().is_err());
        assert_eq!(EmbeddingCapabilities::cairn_gateway().validate(), Ok(()));
    }
}
