pub mod control;
pub mod deployment;
pub mod engine_pins;
pub mod fit;
pub mod hf;
pub mod import;
pub mod inventory;
pub mod machine;
pub mod metrics;
pub mod model;
pub mod profile;
pub mod record;
pub mod render;
pub mod served;
pub mod verify;

#[cfg(test)]
pub(crate) mod fixture;

pub use deployment::{Deployment, DeploymentId};
pub use inventory::{
    ChangeReport, Inventory, KindReport, UpdatedRecord, ValidationError, YamlError,
};
pub use machine::{
    unknown_address, Address, AddressSource, Addresses, MachineName, MachineRecord, Network,
};
pub use model::{Model, ModelFacts};
pub use profile::{
    Accelerator, AcceleratorFamily, AcceleratorRuntime, Artifact, CitedSource, ConfigFile,
    Container, DflashVerifyMode, DraftModel, Engine, HostOptions, InferenceProfile,
    InferenceProfileId, Interconnect, MemoryPerMachine, ModelRef, Mount, MountSource, Native,
    OperatorAnswer, Packaging, ProfileOrigin, Requirements, Server, SourcePin, SystemRamBytes,
    VramBytes, WeightFile,
};
pub use record::RecordSource;
pub use served::{
    deployments_serving, resolve_capabilities, served_models, EngineMeasure, ServedDeployment,
    ServedModel,
};

macro_rules! string_id {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(
            Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Self {
                Self(value.into())
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self(value.to_string())
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self(value)
            }
        }
    };
}
pub(crate) use string_id;
