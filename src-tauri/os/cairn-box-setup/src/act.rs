use cairn_common::operator_act::{
    self, Audience, CairnosBox, CairnosDisk, CairnosDiskUse, CairnosInstall, CairnosJoin,
    CairnosPairing, CairnosRole, CairnosRoute, Challenge, EncodedAct, EncodingError,
};
use serde::{Deserialize, Serialize};

use crate::wire::Hardware;
use crate::Fingerprint;

macro_rules! wire_enum {
    ($name:ident as $act:ident { $($variant:ident),+ }) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        pub enum $name { $($variant),+ }

        impl From<$name> for $act {
            fn from(value: $name) -> Self {
                match value { $($name::$variant => Self::$variant),+ }
            }
        }
    };
}

wire_enum!(Role as CairnosRole { Worker, OrchestratorLayout });
wire_enum!(Route as CairnosRoute { Tested, UntestedUntilFirstBoot });
wire_enum!(DiskUse as CairnosDiskUse { System, Builds });

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Disk {
    pub disk_use: DiskUse,
    pub model: String,
    pub serial: String,
    pub size_bytes: u64,
    pub wwn: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Target {
    pub setup_id: String,
    pub box_name: String,
    pub role: Role,
    pub box_pin: Fingerprint,
    pub box_challenge: [u8; 32],
    pub route: Route,
    pub replaces: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SetupAct {
    Install {
        target: Target,
        image_channel: String,
        image_version: String,
        image_architecture: String,
        image_sequence: u64,
        image_digest: [u8; 32],
        erase: Vec<Disk>,
    },
    Join {
        target: Target,
        reported_image_version: String,
        reported_image_digest: [u8; 32],
        reported_system_disk: String,
    },
}

impl SetupAct {
    pub fn target(&self) -> &Target {
        match self {
            Self::Install { target, .. } | Self::Join { target, .. } => target,
        }
    }

    pub fn is_install(&self) -> bool {
        matches!(self, Self::Install { .. })
    }

    pub fn encode(
        &self,
        audience: Audience<'_>,
        challenge: Challenge<'_>,
    ) -> Result<EncodedAct, EncodingError> {
        let target = self.target();
        let target = CairnosBox {
            setup_id: &target.setup_id,
            box_name: &target.box_name,
            role: target.role.into(),
            box_key_fingerprint: &target.box_pin,
            paired_by: CairnosPairing::SetupStick,
            box_challenge: &target.box_challenge,
            route: target.route.into(),
            replaces: target.replaces.as_deref(),
        };
        match self {
            Self::Install {
                image_channel,
                image_version,
                image_architecture,
                image_sequence,
                image_digest,
                erase,
                ..
            } => {
                let disks: Vec<_> = erase
                    .iter()
                    .map(|disk| CairnosDisk {
                        use_: disk.disk_use.into(),
                        model: &disk.model,
                        serial: &disk.serial,
                        size_bytes: disk.size_bytes,
                        wwn: disk.wwn.as_deref(),
                    })
                    .collect();
                let serials: Vec<_> = disks.iter().map(|disk| disk.serial).collect();
                operator_act::encode_cairnos_install(
                    &CairnosInstall {
                        target,
                        image_channel,
                        image_version,
                        image_architecture,
                        image_sequence: *image_sequence,
                        image_digest,
                        erase: &disks,
                    },
                    audience,
                    challenge,
                    &serials,
                )
            }
            Self::Join {
                reported_image_version,
                reported_image_digest,
                reported_system_disk,
                ..
            } => operator_act::encode_cairnos_join(
                &CairnosJoin {
                    target,
                    reported_image_version,
                    reported_image_digest,
                    reported_system_disk,
                },
                audience,
                challenge,
            ),
        }
    }
}

// WHY: a proposal names disks only by serial. Every other fact in an act comes from the box's own report and the setup record, so whoever writes a proposal cannot misdescribe a disk or approve anything.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Proposal {
    pub box_name: String,
    pub role: Role,
    pub erase: Vec<ProposedDisk>,
    pub replaces: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProposedDisk {
    pub disk_use: DiskUse,
    pub serial: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ProposalRefused {
    #[error("The box reports no disk with that serial")]
    UnknownDisk,
    #[error("The box reports more than one disk with that serial")]
    SharedSerial,
}

impl Proposal {
    pub fn disks(&self, hardware: &Hardware) -> Result<Vec<Disk>, ProposalRefused> {
        self.erase
            .iter()
            .map(|proposed| {
                let mut matching = hardware.disks.iter().filter(|disk| {
                    disk.serial.as_ref().map(|serial| serial.unverified())
                        == Some(proposed.serial.as_str())
                });
                let disk = matching.next().ok_or(ProposalRefused::UnknownDisk)?;
                if matching.next().is_some() {
                    return Err(ProposalRefused::SharedSerial);
                }
                Ok(Disk {
                    disk_use: proposed.disk_use,
                    model: disk.model.unverified().to_owned(),
                    serial: proposed.serial.clone(),
                    size_bytes: disk.size_bytes,
                    wwn: disk.wwn.as_ref().map(|wwn| wwn.unverified().to_owned()),
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{Reported, ReportedDisk};

    fn disk(serial: Option<&str>) -> ReportedDisk {
        ReportedDisk {
            model: Reported::new("Disk A").unwrap(),
            serial: serial.map(|serial| Reported::new(serial).unwrap()),
            size_bytes: 1000,
            wwn: None,
            partitions: Vec::new(),
        }
    }

    #[test]
    fn a_proposal_only_picks_disks_the_box_reported() {
        let hardware = Hardware {
            model: Reported::new("box").unwrap(),
            cores: 8,
            memory_bytes: 1,
            architecture: Reported::new("amd64").unwrap(),
            disks: vec![
                disk(Some("a")),
                disk(Some("b")),
                disk(Some("b")),
                disk(None),
            ],
            route_tested: true,
        };
        let propose = |serial: &str| Proposal {
            box_name: "halo2".into(),
            role: Role::Worker,
            erase: vec![ProposedDisk {
                disk_use: DiskUse::System,
                serial: serial.into(),
            }],
            replaces: None,
        };
        let picked = propose("a").disks(&hardware).unwrap();
        assert_eq!(
            (picked[0].model.as_str(), picked[0].size_bytes),
            ("Disk A", 1000)
        );
        for (serial, why) in [
            ("b", ProposalRefused::SharedSerial),
            ("c", ProposalRefused::UnknownDisk),
            ("", ProposalRefused::UnknownDisk),
        ] {
            assert_eq!(propose(serial).disks(&hardware), Err(why));
        }
        let extra =
            r#"{"box_name":"b","role":"worker","erase":[],"replaces":null,"approved":true}"#;
        assert!(serde_json::from_str::<Proposal>(extra).is_err());
    }
}
