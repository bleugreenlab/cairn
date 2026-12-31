use std::sync::Arc;

use cairn_core::internal::SurfacePorts;
use cairn_core::surface_testing::{install_surface_ports, tripwires};

ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
        install_surface_ports(SurfacePorts {
            inference: Arc::new(cairn_inference_host::InferenceHost),
            ..tripwires()
        });
    }
}

mod inference_catalog;
mod inference_control;
mod inference_generate;
mod inference_import;
mod inference_models;
mod inference_options;
mod inference_overview;
mod inference_run;
mod inference_verify;
mod inference_wording;
mod playground;
mod served_api;
mod settlement_notice;
mod weight_peers;
