use std::collections::BTreeSet;

use cairn_models_types::catalog::{Modalities, VerbKind};
use serde::{Deserialize, Serialize};

use crate::record::RecordSource;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Model {
    pub name: String,
    #[serde(default)]
    pub source: RecordSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    #[serde(default)]
    pub facts: ModelFacts,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_at: Option<i64>,
}

impl Model {
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            source: RecordSource::Cairn,
            revision: None,
            facts: ModelFacts::default(),
            read_at: None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelFacts {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub architecture: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parameters: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dtype: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantization: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modalities: Option<Modalities>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verbs: Option<BTreeSet<VerbKind>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub layers: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kv_layers: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_layers: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sliding_window: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attention_heads: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kv_heads: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_dim: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kv_lora_rank: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rope_head_dim: Option<u32>,
}

impl ModelFacts {
    pub fn kv_elements_per_token(&self) -> Option<u64> {
        let layers = u64::from(self.kv_layers.or(self.layers)?);
        if let (Some(rank), Some(rope)) = (self.kv_lora_rank, self.rope_head_dim) {
            return Some(layers * u64::from(rank + rope));
        }
        let kv_heads = u64::from(self.kv_heads.or(self.attention_heads)?);
        Some(layers * kv_heads * u64::from(self.head_dim?) * 2)
    }

    pub fn window_elements(&self) -> Option<u64> {
        let layers = u64::from(self.window_layers?);
        let kv_heads = u64::from(self.kv_heads.or(self.attention_heads)?);
        Some(
            layers
                .saturating_mul(kv_heads)
                .saturating_mul(u64::from(self.head_dim?))
                .saturating_mul(u64::from(self.sliding_window?))
                .saturating_mul(2),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kv_geometry_is_latent_or_grouped_or_unknown() {
        let mla = ModelFacts {
            layers: Some(43),
            kv_lora_rank: Some(512),
            rope_head_dim: Some(64),
            ..ModelFacts::default()
        };
        assert_eq!(mla.kv_elements_per_token(), Some(43 * 576));

        assert_eq!(ModelFacts::default().kv_elements_per_token(), None);
    }
}
