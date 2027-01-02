use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use cairn_box_setup::announce::SETUP_PORT;

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AddressRefused {
    #[error("Enter the address shown on the box's screen")]
    NotAnAddress,
    #[error("That address can't belong to a new box")]
    NotABox,
    #[error("Boxes are set up only on port {SETUP_PORT}")]
    WrongPort,
    #[error("That address is this Mac")]
    ThisMachine,
    #[error("That address is a machine already in your fleet")]
    Executor,
}

#[derive(Clone, Debug, Default)]
pub struct OwnNetwork {
    addresses: Vec<IpAddr>,
    broadcasts: Vec<Ipv4Addr>,
}

impl OwnNetwork {
    pub fn read() -> std::io::Result<Self> {
        let mut own = Self::default();
        for interface in if_addrs::get_if_addrs()? {
            own.addresses.push(interface.ip().to_canonical());
            if let if_addrs::IfAddr::V4(address) = interface.addr {
                own.broadcasts.extend(address.broadcast);
            }
        }
        Ok(own)
    }
}

// WHY: the field is private and `check` is the only way to make one, so nothing can be dialed or relayed to without these checks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BoxAddress(SocketAddr);

impl BoxAddress {
    pub fn check(
        address: SocketAddr,
        own: &OwnNetwork,
        executors: &[IpAddr],
    ) -> Result<Self, AddressRefused> {
        let ip = address.ip().to_canonical();
        let broadcast = matches!(ip, IpAddr::V4(ip) if ip.is_broadcast() || ip.octets()[0] == 0 || own.broadcasts.contains(&ip));
        if ip.is_unspecified() || ip.is_multicast() || broadcast {
            return Err(AddressRefused::NotABox);
        }
        if ip.is_loopback() || own.addresses.contains(&ip) {
            return Err(AddressRefused::ThisMachine);
        }
        if executors
            .iter()
            .any(|executor| executor.to_canonical() == ip)
        {
            return Err(AddressRefused::Executor);
        }
        if address.port() != SETUP_PORT {
            return Err(AddressRefused::WrongPort);
        }
        Ok(Self(address))
    }

    pub fn socket(&self) -> SocketAddr {
        self.0
    }

    #[cfg(test)]
    pub(crate) fn unchecked(address: SocketAddr) -> Self {
        Self(address)
    }
}

pub fn parse(text: &str) -> Result<SocketAddr, AddressRefused> {
    let text = text.trim();
    if let Ok(ip) = text.parse::<IpAddr>() {
        return Ok(SocketAddr::new(ip, SETUP_PORT));
    }
    text.parse().map_err(|_| AddressRefused::NotAnAddress)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn own() -> OwnNetwork {
        OwnNetwork {
            addresses: vec!["192.168.1.5".parse().unwrap(), "fe80::5".parse().unwrap()],
            broadcasts: vec!["192.168.1.255".parse().unwrap()],
        }
    }

    fn check(text: &str) -> Result<BoxAddress, AddressRefused> {
        BoxAddress::check(
            parse(text)?,
            &own(),
            &[
                "192.168.1.9".parse().unwrap(),
                "::ffff:192.168.1.10".parse().unwrap(),
            ],
        )
    }

    #[test]
    fn only_another_machine_on_the_setup_port_is_accepted() {
        for text in [
            "192.168.1.74",
            " 192.168.1.74:3852 ",
            "fe80::74",
            "[fe80::74]:3852",
        ] {
            assert!(check(text).is_ok(), "{text}");
        }
        for (text, why) in [
            ("", AddressRefused::NotAnAddress),
            ("box.local", AddressRefused::NotAnAddress),
            ("192.168.1.74/24", AddressRefused::NotAnAddress),
            ("192.168.1.74:22", AddressRefused::WrongPort),
            ("0.0.0.0", AddressRefused::NotABox),
            ("0.0.0.1", AddressRefused::NotABox),
            ("::", AddressRefused::NotABox),
            ("224.0.0.251", AddressRefused::NotABox),
            ("ff02::fb", AddressRefused::NotABox),
            ("255.255.255.255", AddressRefused::NotABox),
            ("192.168.1.255", AddressRefused::NotABox),
            ("127.0.0.1", AddressRefused::ThisMachine),
            ("127.9.9.9", AddressRefused::ThisMachine),
            ("::1", AddressRefused::ThisMachine),
            ("::ffff:127.0.0.1", AddressRefused::ThisMachine),
            ("192.168.1.5", AddressRefused::ThisMachine),
            ("::ffff:192.168.1.5", AddressRefused::ThisMachine),
            ("fe80::5", AddressRefused::ThisMachine),
            ("192.168.1.9", AddressRefused::Executor),
            ("192.168.1.10", AddressRefused::Executor),
            ("::ffff:192.168.1.9", AddressRefused::Executor),
        ] {
            assert_eq!(check(text), Err(why), "{text}");
        }
    }

    #[test]
    fn this_machines_own_addresses_are_read_and_refused() {
        let own = OwnNetwork::read().unwrap();
        assert!(!own.addresses.is_empty());
        for ip in &own.addresses {
            let address = SocketAddr::new(*ip, SETUP_PORT);
            assert!(BoxAddress::check(address, &own, &[]).is_err(), "{ip}");
        }
    }
}
