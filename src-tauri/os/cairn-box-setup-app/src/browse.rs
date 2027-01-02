use std::net::IpAddr;

use cairn_box_setup::announce::{Announcement, SERVICE, SETUP_PORT};
use mdns_sd::{ResolvedService, ServiceDaemon, ServiceEvent};

use crate::nearby::{Hint, Source};

pub enum Heard {
    Box(Hint),
    Gone(String),
}

// WHY: dropping it stops the network traffic, so discovery runs only while something holds one.
pub struct Browser {
    daemon: ServiceDaemon,
}

impl Browser {
    pub fn start(heard: impl Fn(Heard) + Send + 'static) -> Result<Self, String> {
        let daemon = ServiceDaemon::new().map_err(|error| error.to_string())?;
        let events = match daemon.browse(SERVICE) {
            Ok(events) => events,
            Err(error) => {
                let _ = daemon.shutdown();
                return Err(error.to_string());
            }
        };
        cairn_common::task::spawn(async move {
            while let Ok(event) = events.recv_async().await {
                match event {
                    ServiceEvent::ServiceResolved(found) => {
                        if let Some(hint) = hint(&found) {
                            heard(Heard::Box(hint));
                        }
                    }
                    ServiceEvent::ServiceRemoved(_, name) => heard(Heard::Gone(name)),
                    _ => {}
                }
            }
        });
        Ok(Self { daemon })
    }
}

impl Drop for Browser {
    fn drop(&mut self) {
        let _ = self.daemon.shutdown();
    }
}

fn hint(found: &ResolvedService) -> Option<Hint> {
    if found.port != SETUP_PORT {
        return None;
    }
    let announcement = Announcement::from_properties(
        found
            .txt_properties
            .iter()
            .map(|property| (property.key(), property.val().unwrap_or_default())),
    )?;
    let addresses: Vec<IpAddr> = found
        .addresses
        .iter()
        .map(|address| address.to_ip_addr())
        .collect();
    (!addresses.is_empty()).then(|| Hint {
        source: Source::Mac,
        name: found.fullname.clone(),
        announcement,
        addresses,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_box_setup::announce::Mode;
    use mdns_sd::ServiceInfo;

    fn found(port: u16, properties: &[(&str, &str)]) -> ResolvedService {
        ServiceInfo::new(
            SERVICE,
            "box",
            "box.local.",
            "192.168.1.74",
            port,
            properties,
        )
        .unwrap()
        .as_resolved_service()
    }

    #[test]
    fn an_announcement_is_read_through_the_library_and_a_bad_one_is_ignored() {
        let announcement = Announcement {
            boot_id: [4; 16],
            mode: Mode::Join,
            stick_id: None,
            model: "Box".into(),
            cores: 4,
            memory_gib: 8,
        };
        let sent = announcement.to_properties();
        let mut properties: Vec<_> = sent
            .iter()
            .map(|(name, text)| (*name, text.as_str()))
            .collect();
        let heard = hint(&found(SETUP_PORT, &properties)).unwrap();
        assert_eq!(heard.announcement, announcement);
        assert_eq!(heard.addresses, ["192.168.1.74".parse::<IpAddr>().unwrap()]);
        assert_eq!(hint(&found(22, &properties)), None);
        properties.retain(|(name, _)| *name != "boot");
        assert_eq!(hint(&found(SETUP_PORT, &properties)), None);
    }
}
