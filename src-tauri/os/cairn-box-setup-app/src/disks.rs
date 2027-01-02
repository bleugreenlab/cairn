use std::collections::HashMap;

use cairn_box_setup::seed::VOLUME_LABEL;
use plist::{Dictionary, Value};
use serde::Serialize;

// WHY: `attachment` is the kernel's id for this one plugging-in, so a stick that was swapped for an identical one is still noticed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Drive {
    pub device: String,
    pub name: String,
    pub size_bytes: u64,
    #[serde(skip)]
    pub attachment: u64,
    // WHY: only the volume's label, which says nothing about whose stick it is or whether its token still works. `setups::erase_finished` finds that out.
    pub setup_stick: bool,
}

fn dictionary(bytes: &[u8]) -> Option<Dictionary> {
    Value::from_reader(std::io::Cursor::new(bytes))
        .ok()?
        .into_dictionary()
}

fn text<'a>(facts: &'a Dictionary, key: &str) -> Option<&'a str> {
    facts.get(key).and_then(Value::as_string)
}

fn is(facts: &Dictionary, key: &str) -> Option<bool> {
    facts.get(key).and_then(Value::as_boolean)
}

fn is_disk_name(name: &str) -> bool {
    name.strip_prefix("disk").is_some_and(|number| {
        !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit())
    })
}

fn whole_disks(listing: &[u8]) -> Vec<(String, bool)> {
    let Some(disks) = dictionary(listing)
        .and_then(|mut listing| listing.remove("AllDisksAndPartitions"))
        .and_then(Value::into_array)
    else {
        return Vec::new();
    };
    disks
        .iter()
        .filter_map(Value::as_dictionary)
        .filter_map(|disk| {
            let name = text(disk, "DeviceIdentifier").filter(|name| is_disk_name(name))?;
            let setup_stick = disk
                .get("Partitions")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_dictionary)
                .any(|partition| text(partition, "VolumeName") == Some(VOLUME_LABEL));
            Some((name.to_owned(), setup_stick))
        })
        .collect()
}

fn attachments(registry: &[u8]) -> HashMap<String, u64> {
    Value::from_reader(std::io::Cursor::new(registry))
        .ok()
        .and_then(Value::into_array)
        .unwrap_or_default()
        .iter()
        .filter_map(Value::as_dictionary)
        .filter_map(|media| {
            Some((
                text(media, "BSD Name")?.to_owned(),
                media
                    .get("IORegistryEntryID")
                    .and_then(Value::as_unsigned_integer)?,
            ))
        })
        .collect()
}

fn drive(name: &str, setup_stick: bool, facts: &[u8], attachment: u64) -> Option<Drive> {
    let facts = dictionary(facts)?;
    let erasable = text(&facts, "DeviceIdentifier") == Some(name)
        && is(&facts, "WholeDisk") == Some(true)
        && is(&facts, "Internal") == Some(false)
        && is(&facts, "RemovableMedia") == Some(true)
        && is(&facts, "SystemImage") == Some(false)
        && is(&facts, "WritableMedia") == Some(true)
        && text(&facts, "VirtualOrPhysical") == Some("Physical")
        && text(&facts, "BusProtocol") == Some("USB");
    if !erasable {
        return None;
    }
    Some(Drive {
        device: name.to_owned(),
        name: text(&facts, "MediaName")
            .filter(|name| !name.trim().is_empty())
            .unwrap_or("USB drive")
            .to_owned(),
        size_bytes: facts
            .get("TotalSize")
            .and_then(Value::as_unsigned_integer)
            .filter(|size| *size > 0)?,
        attachment,
        setup_stick,
    })
}

pub trait DiskFacts {
    fn external_disks(&self) -> Result<Vec<u8>, String>;
    fn disk(&self, name: &str) -> Result<Vec<u8>, String>;
    fn registry(&self) -> Result<Vec<u8>, String>;
    fn boot_disks(&self) -> Result<Vec<String>, String>;
}

pub fn drives(facts: &impl DiskFacts) -> Result<Vec<Drive>, String> {
    let attached = attachments(&facts.registry()?);
    let boot = facts.boot_disks()?;
    Ok(whole_disks(&facts.external_disks()?)
        .into_iter()
        .filter(|(name, _)| !boot.contains(name))
        .filter_map(|(name, setup_stick)| {
            let attachment = *attached.get(&name)?;
            drive(&name, setup_stick, &facts.disk(&name).ok()?, attachment)
        })
        .collect())
}

pub fn still_there(facts: &impl DiskFacts, chosen: &Drive) -> Result<(), String> {
    let same = drives(facts)?.iter().any(|drive| {
        drive.device == chosen.device
            && drive.attachment == chosen.attachment
            && drive.size_bytes == chosen.size_bytes
            && drive.name == chosen.name
    });
    if same {
        Ok(())
    } else {
        Err("That USB drive was unplugged or changed. Nothing was erased".into())
    }
}

#[cfg(target_os = "macos")]
pub struct Mac;

#[cfg(target_os = "macos")]
impl Mac {
    fn output(program: &str, args: &[&str]) -> Result<Vec<u8>, String> {
        let output = cairn_common::spawn::command(program)
            .args(args)
            .stdin(std::process::Stdio::null())
            .output()
            .map_err(|error| format!("macOS could not list its disks: {error}"))?;
        if output.status.success() {
            Ok(output.stdout)
        } else {
            Err("macOS could not list its disks".into())
        }
    }
}

#[cfg(target_os = "macos")]
impl DiskFacts for Mac {
    fn external_disks(&self) -> Result<Vec<u8>, String> {
        Self::output(
            "/usr/sbin/diskutil",
            &["list", "-plist", "external", "physical"],
        )
    }

    fn disk(&self, name: &str) -> Result<Vec<u8>, String> {
        Self::output("/usr/sbin/diskutil", &["info", "-plist", name])
    }

    fn registry(&self) -> Result<Vec<u8>, String> {
        Self::output("/usr/sbin/ioreg", &["-a", "-r", "-d", "1", "-c", "IOMedia"])
    }

    fn boot_disks(&self) -> Result<Vec<String>, String> {
        boot_disks(&self.disk("/")?)
    }
}

#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
fn boot_disks(root: &[u8]) -> Result<Vec<String>, String> {
    let facts = dictionary(root).ok_or("macOS did not say which disk it started from")?;
    let stores = facts
        .get("APFSPhysicalStores")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_dictionary)
        .filter_map(|store| text(store, "APFSPhysicalStore"));
    let disks: Vec<_> = text(&facts, "ParentWholeDisk")
        .into_iter()
        .chain(stores)
        .filter_map(|name| {
            let number = name.strip_prefix("disk")?.split('s').next()?;
            Some(format!("disk{number}"))
        })
        .collect();
    if disks.is_empty() {
        return Err("macOS did not say which disk it started from".into());
    }
    Ok(disks)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plist(body: &str) -> Vec<u8> {
        format!("<?xml version=\"1.0\"?><plist version=\"1.0\">{body}</plist>").into_bytes()
    }

    #[derive(Clone)]
    struct Fake {
        disks: Vec<(&'static str, String)>,
        attachment: u64,
        boot: &'static str,
    }

    fn facts(name: &str, change: (&str, &str)) -> String {
        [
            ("DeviceIdentifier", format!("<string>{name}</string>")),
            ("WholeDisk", "<true/>".into()),
            ("Internal", "<false/>".into()),
            ("RemovableMedia", "<true/>".into()),
            ("SystemImage", "<false/>".into()),
            ("WritableMedia", "<true/>".into()),
            ("VirtualOrPhysical", "<string>Physical</string>".into()),
            ("BusProtocol", "<string>USB</string>".into()),
            ("MediaName", "<string>Ultra Fit</string>".into()),
            ("TotalSize", "<integer>64000000000</integer>".into()),
        ]
        .into_iter()
        .map(|(key, value)| {
            let value = if key == change.0 {
                change.1.to_owned()
            } else {
                value
            };
            format!("<key>{key}</key>{value}")
        })
        .collect()
    }

    impl DiskFacts for Fake {
        fn external_disks(&self) -> Result<Vec<u8>, String> {
            let disks: String = self
                .disks
                .iter()
                .map(|(name, _)| {
                    format!(
                        "<dict><key>DeviceIdentifier</key><string>{name}</string><key>Partitions</key><array><dict><key>VolumeName</key><string>CAIRN-SEED</string></dict></array></dict>"
                    )
                })
                .collect();
            Ok(plist(&format!(
                "<dict><key>AllDisksAndPartitions</key><array>{disks}</array></dict>"
            )))
        }

        fn disk(&self, name: &str) -> Result<Vec<u8>, String> {
            let (_, facts) = self
                .disks
                .iter()
                .find(|(disk, _)| *disk == name)
                .ok_or("no such disk")?;
            Ok(plist(&format!("<dict>{facts}</dict>")))
        }

        fn registry(&self) -> Result<Vec<u8>, String> {
            let media: String = self
                .disks
                .iter()
                .map(|(name, _)| {
                    format!(
                        "<dict><key>BSD Name</key><string>{name}</string><key>IORegistryEntryID</key><integer>{}</integer></dict>",
                        self.attachment
                    )
                })
                .collect();
            Ok(plist(&format!("<array>{media}</array>")))
        }

        fn boot_disks(&self) -> Result<Vec<String>, String> {
            Ok(vec![self.boot.into()])
        }
    }

    fn one(change: (&str, &str)) -> Fake {
        Fake {
            disks: vec![("disk4", facts("disk4", change))],
            attachment: 7,
            boot: "disk0",
        }
    }

    #[test]
    fn only_removable_usb_drives_are_offered() {
        let found = drives(&one(("", ""))).unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].name, "Ultra Fit");
        assert!(found[0].setup_stick);
        for change in [
            ("Internal", "<true/>"),
            ("Internal", "<string>no</string>"),
            ("RemovableMedia", "<false/>"),
            ("SystemImage", "<true/>"),
            ("WritableMedia", "<false/>"),
            ("WholeDisk", "<false/>"),
            ("VirtualOrPhysical", "<string>Virtual</string>"),
            ("BusProtocol", "<string>Apple Fabric</string>"),
            ("DeviceIdentifier", "<string>disk0</string>"),
            ("TotalSize", "<integer>0</integer>"),
        ] {
            assert!(drives(&one(change)).unwrap().is_empty(), "{change:?}");
        }
        let boot = Fake {
            boot: "disk4",
            ..one(("", ""))
        };
        assert!(drives(&boot).unwrap().is_empty());
    }

    #[test]
    fn a_stick_swapped_after_it_was_chosen_is_not_erased() {
        let before = one(("", ""));
        let chosen = drives(&before).unwrap().remove(0);
        assert!(still_there(&before, &chosen).is_ok());
        let swapped = Fake {
            attachment: 8,
            ..before.clone()
        };
        assert!(still_there(&swapped, &chosen).is_err());
        let larger = one(("TotalSize", "<integer>128000000000</integer>"));
        assert!(still_there(&larger, &chosen).is_err());
        let gone = Fake {
            disks: Vec::new(),
            ..before
        };
        assert!(still_there(&gone, &chosen).is_err());
    }

    #[test]
    fn the_physical_disk_behind_the_running_system_is_known() {
        let root = plist("<dict><key>ParentWholeDisk</key><string>disk3</string><key>APFSPhysicalStores</key><array><dict><key>APFSPhysicalStore</key><string>disk0s2</string></dict></array></dict>");
        assert_eq!(boot_disks(&root).unwrap(), ["disk3", "disk0"]);
        assert!(boot_disks(&plist("<dict/>")).is_err());
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn this_macs_own_answers_are_understood() {
        let boot = Mac.boot_disks().unwrap();
        let attached = attachments(&Mac.registry().unwrap());
        assert!(boot.iter().any(|disk| attached.contains_key(disk)));
        for drive in drives(&Mac).unwrap() {
            assert!(!boot.contains(&drive.device));
        }
    }
}
