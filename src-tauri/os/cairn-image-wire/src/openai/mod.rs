pub mod wire;

#[cfg(test)]
mod tests;

use std::time::Duration;

use reqwest::blocking::multipart::{Form, Part};
use serde_json::{json, Map, Value};

use crate::{http, merge_extras, sniff, ImageWireError, ImagesEndpoint};
use wire::ImagesResponse;

pub const CORE_KEYS: &[&str] = &["model", "prompt", "n", "size", "image", "image[]", "mask"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Generation<'a> {
    pub model: &'a str,
    pub prompt: &'a str,
    pub n: u32,
    pub size: Option<String>,
}

impl Generation<'_> {
    fn core(&self) -> Map<String, Value> {
        let mut core = Map::new();
        core.insert("model".into(), json!(self.model));
        core.insert("prompt".into(), json!(self.prompt));
        if self.n > 1 {
            core.insert("n".into(), json!(self.n));
        }
        if let Some(size) = &self.size {
            core.insert("size".into(), json!(size));
        }
        core
    }
}

pub fn generations_body(
    generation: &Generation<'_>,
    extras: &Map<String, Value>,
) -> Result<Value, ImageWireError> {
    merge_extras(generation.core(), extras, CORE_KEYS).map(Value::Object)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImagePart {
    pub bytes: Vec<u8>,
    pub media_type: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EditsForm {
    pub fields: Vec<(String, String)>,
    pub images: Vec<ImagePart>,
    pub mask: Option<ImagePart>,
}

pub fn edits_form(
    generation: &Generation<'_>,
    images: Vec<ImagePart>,
    mask: Option<ImagePart>,
    extras: &Map<String, Value>,
) -> Result<EditsForm, ImageWireError> {
    if images.is_empty() {
        return Err(ImageWireError::InvalidRequest(
            "an edit needs at least one image".into(),
        ));
    }
    let merged = merge_extras(generation.core(), extras, CORE_KEYS)?;
    let fields = merged
        .into_iter()
        .map(|(key, value)| {
            let text = match value {
                Value::String(text) => text,
                other => other.to_string(),
            };
            (key, text)
        })
        .collect();
    Ok(EditsForm {
        fields,
        images,
        mask,
    })
}

impl EditsForm {
    pub fn into_multipart(self) -> Result<Form, ImageWireError> {
        let mut form = Form::new();
        for (key, value) in self.fields {
            form = form.text(key, value);
        }
        let name = if self.images.len() == 1 {
            "image"
        } else {
            "image[]"
        };
        for (index, image) in self.images.into_iter().enumerate() {
            let filename = format!(
                "image-{}.{}",
                index + 1,
                sniff::extension(&image.media_type)
            );
            form = form.part(name, part(image, filename)?);
        }
        if let Some(mask) = self.mask {
            form = form.part("mask", part(mask, "mask.png".to_string())?);
        }
        Ok(form)
    }
}

fn part(image: ImagePart, filename: String) -> Result<Part, ImageWireError> {
    Part::bytes(image.bytes)
        .file_name(filename)
        .mime_str(&image.media_type)
        .map_err(|error| {
            ImageWireError::InvalidRequest(format!(
                "'{}' is not a media type: {error}",
                image.media_type
            ))
        })
}

pub fn post_generations(
    endpoint: &ImagesEndpoint,
    body: &Value,
    timeout: Duration,
) -> Result<ImagesResponse, ImageWireError> {
    let request = http::client(timeout)?
        .post(endpoint.url("images/generations"))
        .headers(http::header_map(endpoint)?)
        .json(body);
    read(&http::send(request, &endpoint.provider_name)?)
}

pub fn post_edits(
    endpoint: &ImagesEndpoint,
    form: EditsForm,
    timeout: Duration,
) -> Result<ImagesResponse, ImageWireError> {
    let request = http::client(timeout)?
        .post(endpoint.url("images/edits"))
        .headers(http::header_map(endpoint)?)
        .multipart(form.into_multipart()?);
    read(&http::send(request, &endpoint.provider_name)?)
}

pub fn read(text: &str) -> Result<ImagesResponse, ImageWireError> {
    http::read(text, "Images API reply")
}
