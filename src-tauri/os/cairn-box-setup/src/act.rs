pub use cairn_common::cairnos_act::{Disk, DiskUse, Role, Route, SetupAct, Target};
use serde::{Deserialize, Serialize};

use crate::wire::Hardware;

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
