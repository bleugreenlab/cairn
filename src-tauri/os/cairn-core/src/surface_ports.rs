use std::sync::Arc;

use crate::callback::port::CallbackPort;
use crate::merge_requests::port::PrPort;
use crate::resource_support::port::ResourcePort;
use crate::search_port::SearchPort;

#[derive(Clone)]
pub struct SurfacePorts {
    pub resources: Arc<dyn ResourcePort>,
    pub callbacks: Arc<dyn CallbackPort>,
    pub pr: Arc<dyn PrPort>,
    pub search: Arc<dyn SearchPort>,
}
