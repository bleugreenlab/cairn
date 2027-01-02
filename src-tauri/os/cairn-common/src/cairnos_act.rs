use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::operator_act::{
    self, Audience, CairnosBox, CairnosDisk, CairnosDiskUse, CairnosInstall, CairnosJoin,
    CairnosPairing, CairnosRole, CairnosRoute, Challenge, EncodedAct, EncodingError,
    OperatorActType,
};
use crate::wire_vocabulary::BoxSetupAttestation;

pub const RESUME_IDLE: Duration = Duration::from_secs(2 * 60 * 60);
pub const PAIRED_LIFETIME: Duration = Duration::from_secs(24 * 60 * 60);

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
    pub box_pin: [u8; 32],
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

    // WHY: the signature covers the setup id and not an executor id, so the id is derived and nobody can supply another.
    pub fn executor_id(&self) -> String {
        self.target().setup_id.replacen("bxs_", "box-", 1)
    }

    pub fn is_install(&self) -> bool {
        matches!(self, Self::Install { .. })
    }

    pub fn act_type(&self) -> OperatorActType {
        if self.is_install() {
            OperatorActType::CairnosInstall
        } else {
            OperatorActType::CairnosJoin
        }
    }

    // WHY: an encoded install always names exactly one system disk, so None means the act was never signed.
    pub fn approved(&self) -> Option<BoxSetupAttestation> {
        let (digest, serial) = match self {
            Self::Install {
                image_digest,
                erase,
                ..
            } => (
                image_digest,
                &erase
                    .iter()
                    .find(|disk| disk.disk_use == DiskUse::System)?
                    .serial,
            ),
            Self::Join {
                reported_image_digest,
                reported_system_disk,
                ..
            } => (reported_image_digest, reported_system_disk),
        };
        let digest: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
        Some(BoxSetupAttestation {
            setup_id: self.target().setup_id.clone(),
            measured_digest: format!("sha256:{digest}"),
            system_disk_serial: serial.clone(),
            role: self.target().role.into(),
        })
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
