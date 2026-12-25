use crate::deployment::Deployment;
use crate::inventory::Inventory;
use crate::machine::{MachineName, MachineRecord};
use crate::model::Model;
use crate::profile::{Engine, InferenceProfile, ModelRef, ProfileOrigin, Requirements};
use crate::record::RecordSource;

pub(crate) fn command_profile(id: &str, machines: u32) -> InferenceProfile {
    InferenceProfile {
        decide_wire: None,
        decide_measured_by: None,
        decide_supports_segments: None,
        decide_supports_images: None,
        decide_supports_post_context_adapters: None,
        decide_segment_codecs: vec![],
        decide_segment_frames: vec![],
        segment_packers: vec![],
        id: id.into(),
        source: RecordSource::Cairn,
        model: ModelRef {
            name: id.into(),
            weights: Vec::new(),
            config_files: Vec::new(),
            draft: None,
        },
        served_name: id.into(),
        upstream_id: None,
        verbs: None,
        modalities: None,
        quantization: None,
        origin: ProfileOrigin::Authored,
        engine: Engine::Command {
            start: "./start.sh".into(),
            stop: Some("./stop.sh".into()),
            description: None,
        },
        requirements: Requirements {
            machines,
            accelerator: None,
            interconnect: None,
            memory: None,
        },
        notes: None,
    }
}

pub(crate) fn deployment(id: &str, machines: &[&str]) -> Deployment {
    Deployment {
        id: id.into(),
        source: RecordSource::Cairn,
        profile: id.into(),
        machines: machines.iter().map(|m| MachineName::from(*m)).collect(),
        head: machines[0].into(),
        api_port: 8000,
        api_path: "/v1".into(),
        health_path: "/v1/models".into(),
        standby: false,
    }
}

pub(crate) fn machine(name: &str, address: &str) -> MachineRecord {
    MachineRecord {
        name: name.into(),
        source: RecordSource::Cairn,
        address: address.into(),
    }
}

pub(crate) fn insert_command_profile(inventory: &mut Inventory, id: &str, machines: u32) {
    inventory.insert_model(Model::named(id));
    inventory.insert_profile(command_profile(id, machines));
}

pub(crate) fn test_inventory() -> Inventory {
    let mut inventory = Inventory::default();
    for (id, nodes) in [
        ("dsv4f-tp2", &["sp1", "sp2"][..]),
        ("qwen36-fast", &["sp1"][..]),
        ("qwen3-embed-4b", &["halo"][..]),
    ] {
        insert_command_profile(&mut inventory, id, nodes.len() as u32);
        inventory.insert_deployment(deployment(id, nodes));
    }
    inventory
        .deployments
        .get_mut(&"qwen36-fast".into())
        .expect("inserted above")
        .api_port = 8001;
    inventory.insert_machine(machine("sp1", "10.20.20.40"));
    inventory.insert_machine(machine("halo", "10.20.20.43"));
    inventory
}
