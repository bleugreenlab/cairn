#[cfg(test)]
ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
        cairn_core::surface_testing::install_surface_ports(cairn_core::internal::SurfacePorts {
            inference: std::sync::Arc::new(InferenceHost),
            ..cairn_core::surface_testing::tripwires()
        });
    }
}

mod host;
pub mod inference_control;
pub mod inference_generate;
pub mod inference_import;
pub mod inference_metrics;
pub mod inference_models;
pub mod inference_options;
pub mod inference_overview;
pub mod inference_reverify;
pub mod inference_run;
pub mod inference_verify;
pub mod inference_view;
pub mod inference_wording;
pub mod playground;
pub mod served_api;
pub mod weight_peers;

pub use host::InferenceHost;
