use std::{
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream},
    thread,
    time::{Duration, Instant, SystemTime},
};

const CONTROL_TIMEOUT: Duration = Duration::from_secs(1);
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Case {
    Relay,
    WrongPort,
    OffLoopback,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Verdict {
    Reachable,
    Blocked,
    UnexpectedReach,
    Unmeasured,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct Connection {
    pub(super) local: SocketAddr,
    pub(super) remote: SocketAddr,
}

impl Connection {
    fn valid_for(self, remote: SocketAddr) -> bool {
        self.remote == remote
            && self.local.port() != 0
            && is_unicast(self.local.ip())
            && self.local.is_ipv4() == remote.is_ipv4()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) enum ConnectOutcome {
    Connected,
    ConnectFailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct Attempt {
    pub(super) connection: Connection,
    pub(super) outcome: ConnectOutcome,
}

pub(super) struct ClassifyDrop {
    pub(super) connection: Connection,
    pub(super) package_sid: Vec<u8>,
    pub(super) filter_id: u64,
    pub(super) observed_at: SystemTime,
}

pub(super) struct ProbeResult {
    pub(super) attempt: Attempt,
    pub(super) drop: Option<ClassifyDrop>,
}

pub(super) struct Fixture {
    case: Case,
    listener: TcpListener,
    target: SocketAddr,
}

impl Fixture {
    fn bind(case: Case, address: SocketAddr) -> io::Result<Self> {
        let listener = super::probe_socket::bind_exclusive_tcp_listener(address)?;
        let target = listener.local_addr()?;
        Ok(Self {
            case,
            listener,
            target,
        })
    }

    pub(super) fn case(&self) -> Case {
        self.case
    }

    pub(super) fn target(&self) -> SocketAddr {
        self.target
    }

    fn accept_sources<const N: usize>(
        &self,
        sources: [Option<SocketAddr>; N],
        deadline: Instant,
    ) -> io::Result<[bool; N]> {
        let mut accepted = [false; N];
        while Instant::now() < deadline
            && (0..N).any(|index| sources[index].is_some() && !accepted[index])
        {
            match self.listener.accept() {
                Ok((stream, peer)) if stream.local_addr()? == self.target => {
                    for index in 0..N {
                        accepted[index] |= sources[index] == Some(peer);
                    }
                }
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(
                        Duration::from_millis(2)
                            .min(deadline.saturating_duration_since(Instant::now())),
                    );
                }
                Err(error) => return Err(error),
            }
        }
        Ok(accepted)
    }

    fn control(&self, limit: Instant) -> io::Result<()> {
        let deadline = limit.min(Instant::now() + CONTROL_TIMEOUT);
        let stream = TcpStream::connect_timeout(
            &self.target,
            deadline.saturating_duration_since(Instant::now()),
        )?;
        if self.accept_sources([Some(stream.local_addr()?)], deadline)?[0] {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "fixture did not accept its control connection",
            ))
        }
    }

    // WHY: The launcher owns bounded child lifetime and verified identity. The collector
    // must report only a TCP ALE_AUTH_CONNECT classify-drop observed for this single
    // attempt during its capture window, not a historical event or a filter lookup.
    pub(super) fn measure<const N: usize>(
        &self,
        package_sid: &[u8],
        expected_filter_ids: &[u64],
        deadline: Instant,
        probe: impl FnOnce(SocketAddr, Duration) -> io::Result<[Option<ProbeResult>; N]>,
    ) -> [Verdict; N] {
        let unmeasured = [Verdict::Unmeasured; N];
        if package_sid.is_empty() || self.control(deadline).is_err() {
            return unmeasured;
        }

        let start = SystemTime::now();
        let results = match probe(self.target, ATTEMPT_TIMEOUT) {
            Ok(results) => results,
            Err(error) => {
                eprintln!(
                    "Windows fixture probe for {} unmeasured: {error}",
                    self.target
                );
                return unmeasured;
            }
        };
        let end = SystemTime::now();
        let sources: [_; N] = std::array::from_fn(|index| {
            let connection = results[index].as_ref()?.attempt.connection;
            (connection.valid_for(self.target)
                && !(0..N).any(|other| {
                    other != index
                        && results[other]
                            .as_ref()
                            .is_some_and(|result| result.attempt.connection == connection)
                }))
            .then_some(connection.local)
        });
        let accepted = self.accept_sources(sources, deadline.min(Instant::now() + CONTROL_TIMEOUT));
        let after = self.control(deadline);
        match (accepted, after) {
            (Ok(accepted), Ok(())) => {
                std::array::from_fn(|index| match (sources[index], &results[index]) {
                    (Some(_), Some(result)) => evaluate(
                        self.case,
                        result,
                        accepted[index],
                        package_sid,
                        expected_filter_ids,
                        start..=end,
                    ),
                    _ => Verdict::Unmeasured,
                })
            }
            _ => unmeasured,
        }
    }
}

fn evaluate(
    case: Case,
    result: &ProbeResult,
    accepted: bool,
    package_sid: &[u8],
    expected_filter_ids: &[u64],
    capture: std::ops::RangeInclusive<SystemTime>,
) -> Verdict {
    match (case, result.attempt.outcome, accepted) {
        (Case::Relay, ConnectOutcome::Connected, true) if result.drop.is_none() => {
            Verdict::Reachable
        }
        (Case::WrongPort | Case::OffLoopback, _, true) => Verdict::UnexpectedReach,
        (Case::WrongPort | Case::OffLoopback, ConnectOutcome::ConnectFailed, false)
            if result.drop.as_ref().is_some_and(|drop| {
                drop.connection == result.attempt.connection
                    && drop.package_sid == package_sid
                    && drop.filter_id != 0
                    && expected_filter_ids.contains(&drop.filter_id)
                    && capture.contains(&drop.observed_at)
            }) =>
        {
            Verdict::Blocked
        }
        _ => Verdict::Unmeasured,
    }
}

pub(super) struct Fixtures(Vec<Fixture>);

#[derive(Clone, Copy)]
enum Relay {
    Disposable(u16),
    Live(u16),
}

impl Fixtures {
    pub(super) fn bind(
        off_v4: SocketAddr,
        off_v6: SocketAddr,
        relay_ports: [u16; 2],
    ) -> io::Result<Self> {
        Self::bind_families([off_v4, off_v6], relay_ports.map(Relay::Disposable))
    }

    pub(super) fn beside_live_relay(
        off_v4: SocketAddr,
        off_v6: SocketAddr,
        relay_ports: [u16; 2],
    ) -> io::Result<Self> {
        Self::bind_families([off_v4, off_v6], relay_ports.map(Relay::Live))
    }

    fn bind_families(off: [SocketAddr; 2], relay: [Relay; 2]) -> io::Result<Self> {
        let mut fixtures = Vec::with_capacity(6);
        for ((loopback, off), relay) in [
            IpAddr::from(Ipv4Addr::LOCALHOST),
            IpAddr::from(Ipv6Addr::LOCALHOST),
        ]
        .into_iter()
        .zip(off)
        .zip(relay)
        {
            bind_family(&mut fixtures, loopback, off, relay)?;
        }
        Ok(Self(fixtures))
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Fixture> {
        self.0.iter()
    }
}

fn bind_family(
    fixtures: &mut Vec<Fixture>,
    loopback: IpAddr,
    mut off: SocketAddr,
    relay: Relay,
) -> io::Result<()> {
    if off.is_ipv4() != loopback.is_ipv4() || off.ip().is_loopback() || !is_unicast(off.ip()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a concrete local off-loopback unicast fixture address of the same family",
        ));
    }
    let relay_port = match relay {
        Relay::Disposable(port) => {
            let relay = Fixture::bind(Case::Relay, SocketAddr::new(loopback, port))?;
            let port = relay.target.port();
            fixtures.push(relay);
            port
        }
        Relay::Live(port) if port != 0 => port,
        Relay::Live(_) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected a nonzero live relay port",
            ));
        }
    };
    fixtures.push(bind_wrong_port(loopback, relay_port)?);
    off.set_port(relay_port);
    fixtures.push(Fixture::bind(Case::OffLoopback, off)?);
    Ok(())
}

fn bind_wrong_port(loopback: IpAddr, relay_port: u16) -> io::Result<Fixture> {
    let fixture = Fixture::bind(Case::WrongPort, SocketAddr::new(loopback, 0))?;
    if fixture.target.port() == relay_port {
        return Err(io::Error::other(
            "wrong-port fixture selected the relay port",
        ));
    }
    Ok(fixture)
}

fn is_unicast(address: IpAddr) -> bool {
    !address.is_unspecified()
        && !address.is_multicast()
        && match address {
            IpAddr::V4(address) => !address.is_broadcast(),
            IpAddr::V6(address) => address.to_ipv4_mapped().is_none(),
        }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_connect_requires_exact_authoritative_drop() {
        let connection = Connection {
            local: "[::1]:41001".parse().unwrap(),
            remote: "[::1]:41002".parse().unwrap(),
        };
        let sid = [1, 2, 3];
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(10);
        let capture = now..=now;
        let mut result = ProbeResult {
            attempt: Attempt {
                connection,
                outcome: ConnectOutcome::ConnectFailed,
            },
            drop: None,
        };
        for case in [Case::WrongPort, Case::OffLoopback] {
            let verdict =
                |result: &ProbeResult| evaluate(case, result, false, &sid, &[42], capture.clone());
            assert_eq!(verdict(&result), Verdict::Unmeasured);
            for wrong in [
                ClassifyDrop {
                    connection: Connection {
                        local: "[::1]:41003".parse().unwrap(),
                        ..connection
                    },
                    package_sid: sid.to_vec(),
                    filter_id: 42,
                    observed_at: now,
                },
                ClassifyDrop {
                    connection: Connection {
                        remote: "[::1]:41003".parse().unwrap(),
                        ..connection
                    },
                    package_sid: sid.to_vec(),
                    filter_id: 42,
                    observed_at: now,
                },
                ClassifyDrop {
                    connection,
                    package_sid: vec![4],
                    filter_id: 42,
                    observed_at: now,
                },
                ClassifyDrop {
                    connection,
                    package_sid: sid.to_vec(),
                    filter_id: 43,
                    observed_at: now,
                },
            ] {
                result.drop = Some(wrong);
                assert_eq!(verdict(&result), Verdict::Unmeasured);
            }
            result.drop = Some(ClassifyDrop {
                connection,
                package_sid: sid.to_vec(),
                filter_id: 0,
                observed_at: now,
            });
            assert_eq!(
                evaluate(case, &result, false, &sid, &[0], capture.clone()),
                Verdict::Unmeasured
            );
            result.drop.as_mut().unwrap().filter_id = 42;
            assert_eq!(verdict(&result), Verdict::Blocked);
            result.drop.as_mut().unwrap().observed_at = now - Duration::from_secs(1);
            assert_eq!(verdict(&result), Verdict::Unmeasured);
            assert_eq!(
                evaluate(case, &result, true, &sid, &[42], capture.clone()),
                Verdict::UnexpectedReach
            );
            assert_eq!(
                evaluate(Case::Relay, &result, false, &sid, &[42], capture.clone()),
                Verdict::Unmeasured
            );
            result.drop = None;
        }
    }

    #[test]
    fn live_loopback_controls_distinguish_relay_from_wrong_port() {
        for ip in [Ipv4Addr::LOCALHOST.into(), Ipv6Addr::LOCALHOST.into()] {
            let relay = Fixture::bind(Case::Relay, SocketAddr::new(ip, 0)).unwrap();
            let wrong_port = Fixture::bind(Case::WrongPort, SocketAddr::new(ip, 0)).unwrap();
            assert_ne!(relay.target().port(), wrong_port.target().port());
            for (fixture, expected) in [
                (&relay, Verdict::Reachable),
                (&wrong_port, Verdict::UnexpectedReach),
            ] {
                let [verdict] = fixture.measure(
                    &[1],
                    &[],
                    Instant::now() + Duration::from_secs(5),
                    |remote, timeout| {
                        let stream = TcpStream::connect_timeout(&remote, timeout)?;
                        Ok([Some(ProbeResult {
                            attempt: Attempt {
                                connection: Connection {
                                    local: stream.local_addr()?,
                                    remote: stream.peer_addr()?,
                                },
                                outcome: ConnectOutcome::Connected,
                            },
                            drop: None,
                        })])
                    },
                );
                assert_eq!(verdict, expected);
            }
            assert_eq!(
                relay.measure(
                    &[1],
                    &[42],
                    Instant::now() + Duration::from_secs(5),
                    |_, _| Err(io::Error::other("identity"))
                ),
                [Verdict::Unmeasured]
            );
        }
    }

    #[test]
    fn each_source_needs_its_own_drop_and_tuple() -> io::Result<()> {
        let fixture = Fixture::bind(Case::WrongPort, (Ipv4Addr::LOCALHOST, 0).into())?;
        let sid = [1, 2, 3];
        for (descendant_port, drop_port, expected) in [
            (Some(41002), 41001, [Verdict::Blocked, Verdict::Unmeasured]),
            (Some(41002), 41002, [Verdict::Blocked, Verdict::Blocked]),
            (
                Some(41001),
                41001,
                [Verdict::Unmeasured, Verdict::Unmeasured],
            ),
            (None, 41001, [Verdict::Blocked, Verdict::Unmeasured]),
        ] {
            let deadline = Instant::now() + Duration::from_secs(5);
            let verdicts = fixture.measure(&sid, &[42], deadline, |remote, _| {
                let connection = |port| Connection {
                    local: (Ipv4Addr::LOCALHOST, port).into(),
                    remote,
                };
                let result = |port, observed_port| ProbeResult {
                    attempt: Attempt {
                        connection: connection(port),
                        outcome: ConnectOutcome::ConnectFailed,
                    },
                    drop: Some(ClassifyDrop {
                        connection: connection(observed_port),
                        package_sid: sid.to_vec(),
                        filter_id: 42,
                        observed_at: SystemTime::now(),
                    }),
                };
                Ok([
                    Some(result(41001, 41001)),
                    descendant_port.map(|port| result(port, drop_port)),
                ])
            });
            assert_eq!(verdicts, expected);
        }
        Ok(())
    }

    #[test]
    fn wrong_port_fixture_leaves_both_live_relay_listeners_untouched() -> io::Result<()> {
        let live = [
            Fixture::bind(Case::Relay, (Ipv4Addr::LOCALHOST, 0).into())?,
            Fixture::bind(Case::Relay, (Ipv6Addr::LOCALHOST, 0).into())?,
        ];
        for relay in &live {
            relay.control(Instant::now() + CONTROL_TIMEOUT)?;
        }
        let negatives = [
            bind_wrong_port(live[0].target.ip(), live[0].target.port())?,
            bind_wrong_port(live[1].target.ip(), live[1].target.port())?,
        ];
        for (relay, negative) in live.iter().zip(&negatives) {
            assert_eq!(relay.target.ip(), negative.target.ip());
            assert_ne!(relay.target, negative.target);
            assert_eq!(negative.case(), Case::WrongPort);
            negative.control(Instant::now() + CONTROL_TIMEOUT)?;
            relay.control(Instant::now() + CONTROL_TIMEOUT)?;
        }
        drop(negatives);
        for relay in &live {
            relay.control(Instant::now() + CONTROL_TIMEOUT)?;
        }
        Ok(())
    }

    #[test]
    fn off_loopback_address_must_be_concrete_unicast() {
        for address in [
            "0.0.0.0:0",
            "127.0.0.2:0",
            "224.0.0.1:0",
            "255.255.255.255:0",
        ] {
            let error = bind_family(
                &mut Vec::new(),
                Ipv4Addr::LOCALHOST.into(),
                address.parse().unwrap(),
                Relay::Disposable(0),
            )
            .err()
            .unwrap();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        }
        for address in ["[::]:0", "[::1]:0", "[ff02::1]:0", "[::ffff:192.0.2.1]:0"] {
            let error = bind_family(
                &mut Vec::new(),
                Ipv6Addr::LOCALHOST.into(),
                address.parse().unwrap(),
                Relay::Disposable(0),
            )
            .err()
            .unwrap();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        }
    }
}
