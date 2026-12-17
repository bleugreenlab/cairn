use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::{http, ImageWireError};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ImageModels {
    #[serde(default)]
    pub data: Vec<ImageModel>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ImageModel {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub created: Option<i64>,
    #[serde(default)]
    pub architecture: Option<Architecture>,
    #[serde(default)]
    pub supported_parameters: BTreeMap<String, Descriptor>,
    #[serde(default)]
    pub supports_streaming: Option<bool>,
    #[serde(default)]
    pub endpoints: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Architecture {
    #[serde(default)]
    pub input_modalities: Vec<String>,
    #[serde(default)]
    pub output_modalities: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum Descriptor {
    Enum {
        #[serde(default)]
        values: Vec<String>,
    },
    Range {
        #[serde(default)]
        min: Option<f64>,
        #[serde(default)]
        max: Option<f64>,
    },
    Boolean,
    #[serde(other)]
    Other,
}

impl Descriptor {
    pub fn max(&self) -> Option<u32> {
        match self {
            Self::Range { max: Some(max), .. } if *max >= 0.0 => Some(*max as u32),
            _ => None,
        }
    }

    pub fn values(&self) -> &[String] {
        match self {
            Self::Enum { values } => values,
            _ => &[],
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelEndpoints {
    pub id: String,
    #[serde(default)]
    pub endpoints: Vec<EndpointRecord>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EndpointRecord {
    #[serde(default)]
    pub provider_name: Option<String>,
    pub provider_slug: String,
    #[serde(default)]
    pub provider_tag: Option<String>,
    #[serde(default)]
    pub supported_parameters: BTreeMap<String, Descriptor>,
    #[serde(default)]
    pub allowed_passthrough_parameters: Vec<String>,
    #[serde(default)]
    pub supports_streaming: Option<bool>,
    #[serde(default)]
    pub pricing: Vec<PricingLine>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PricingLine {
    pub billable: String,
    pub unit: String,
    pub cost_usd: f64,
    #[serde(default)]
    pub variant: Option<String>,
}

impl PricingLine {
    // WHY: f64's Display prints plain decimal text (`8e-06` becomes `0.000008`)
    // that reads back as the same stored f64.
    pub fn usd_text(&self) -> String {
        self.cost_usd.to_string()
    }
}

pub fn list_image_models(base_url: &str, timeout: Duration) -> Result<ImageModels, ImageWireError> {
    let url = format!("{}/images/models", base_url.trim_end_matches('/'));
    let text = http::send(http::client(timeout)?.get(url), "OpenRouter")?;
    read_image_models(&text)
}

pub fn model_endpoints(
    base_url: &str,
    model: &str,
    timeout: Duration,
) -> Result<ModelEndpoints, ImageWireError> {
    let url = format!(
        "{}/images/models/{model}/endpoints",
        base_url.trim_end_matches('/')
    );
    let text = http::send(http::client(timeout)?.get(url), "OpenRouter")?;
    read_model_endpoints(&text)
}

pub fn read_image_models(text: &str) -> Result<ImageModels, ImageWireError> {
    http::read(text, "OpenRouter image model listing")
}

pub fn read_model_endpoints(text: &str) -> Result<ModelEndpoints, ImageWireError> {
    http::read(text, "OpenRouter image endpoints record")
}
