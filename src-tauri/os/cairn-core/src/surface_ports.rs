use std::sync::Arc;

use crate::callback::port::CallbackPort;
use crate::inference_port::InferencePort;
use crate::merge_requests::port::PrPort;
use crate::publication_port::PublicationPort;
use crate::resource_support::port::ResourcePort;
use crate::search_port::SearchPort;
use crate::upstream::UpstreamPort;

#[derive(Clone)]
pub struct SurfacePorts {
    pub resources: Arc<dyn ResourcePort>,
    pub callbacks: Arc<dyn CallbackPort>,
    pub inference: Arc<dyn InferencePort>,
    pub pr: Arc<dyn PrPort>,
    pub publications: Arc<dyn PublicationPort>,
    pub search: Arc<dyn SearchPort>,
    pub upstream: Arc<dyn UpstreamPort>,
}
