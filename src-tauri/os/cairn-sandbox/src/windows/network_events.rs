use std::{
    ffi::c_void,
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    ops::RangeInclusive,
    ptr::{null, null_mut},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use windows_sys::Win32::{
    Foundation::{FILETIME, HANDLE},
    NetworkManagement::WindowsFilteringPlatform::{
        FwpmEngineClose0, FwpmEngineGetOption0, FwpmEngineOpen0, FwpmFreeMemory0,
        FwpmLayerGetByKey0, FwpmNetEventCreateEnumHandle0, FwpmNetEventDestroyEnumHandle0,
        FwpmNetEventEnum2, FWPM_ENGINE_COLLECT_NET_EVENTS, FWPM_LAYER_ALE_AUTH_CONNECT_V4,
        FWPM_LAYER_ALE_AUTH_CONNECT_V6, FWPM_NET_EVENT2, FWPM_NET_EVENT_ENUM_TEMPLATE0,
        FWPM_NET_EVENT_FLAG_IP_PROTOCOL_SET, FWPM_NET_EVENT_FLAG_IP_VERSION_SET,
        FWPM_NET_EVENT_FLAG_LOCAL_ADDR_SET, FWPM_NET_EVENT_FLAG_LOCAL_PORT_SET,
        FWPM_NET_EVENT_FLAG_PACKAGE_ID_SET, FWPM_NET_EVENT_FLAG_REAUTH_REASON_SET,
        FWPM_NET_EVENT_FLAG_REMOTE_ADDR_SET, FWPM_NET_EVENT_FLAG_REMOTE_PORT_SET,
        FWPM_NET_EVENT_FLAG_SCOPE_ID_SET, FWPM_NET_EVENT_TYPE_CLASSIFY_DROP, FWP_IP_VERSION_V4,
        FWP_IP_VERSION_V6, FWP_UINT32, FWP_VALUE0,
    },
    Security::{EqualSid, IsValidSid, PSID},
    System::Rpc::RPC_C_AUTHN_WINNT,
};

use super::{
    network_probe::{ClassifyDrop, Connection},
    profile::PackageSid,
};

const REQUIRED_FLAGS: u32 = FWPM_NET_EVENT_FLAG_IP_PROTOCOL_SET
    | FWPM_NET_EVENT_FLAG_IP_VERSION_SET
    | FWPM_NET_EVENT_FLAG_LOCAL_ADDR_SET
    | FWPM_NET_EVENT_FLAG_REMOTE_ADDR_SET
    | FWPM_NET_EVENT_FLAG_LOCAL_PORT_SET
    | FWPM_NET_EVENT_FLAG_REMOTE_PORT_SET
    | FWPM_NET_EVENT_FLAG_PACKAGE_ID_SET;
const TCP_PROTOCOL: u8 = 6;
const TICKS_PER_SECOND: u64 = 10_000_000;
const UNIX_OFFSET: u64 = 11_644_473_600;
const PAGE_SIZE: u32 = 128;
const MAX_PAGES: usize = 64;

fn unmeasured(detail: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!(
        "Windows relay denial is unmeasured: {detail}. Verify that the executor identity can read existing WFP network events and that this host supplies package-scoped ALE_AUTH_CONNECT drops; rerun controlled relay qualification before enabling the fence"
    ))
}

fn check(operation: &str, status: u32) -> io::Result<()> {
    if status == 0 {
        Ok(())
    } else {
        Err(unmeasured(format_args!(
            "{operation} failed with WFP status 0x{status:08x}"
        )))
    }
}

fn filetime(time: SystemTime) -> io::Result<FILETIME> {
    let elapsed = time
        .duration_since(UNIX_EPOCH)
        .map_err(|_| unmeasured("invalid measurement timestamp"))?;
    let ticks = elapsed
        .as_secs()
        .checked_add(UNIX_OFFSET)
        .and_then(|seconds| seconds.checked_mul(TICKS_PER_SECOND))
        .and_then(|ticks| ticks.checked_add(u64::from(elapsed.subsec_nanos() / 100)))
        .ok_or_else(|| unmeasured("measurement timestamp overflows FILETIME"))?;
    Ok(FILETIME {
        dwLowDateTime: ticks as u32,
        dwHighDateTime: (ticks >> 32) as u32,
    })
}

fn system_time(time: FILETIME) -> Option<SystemTime> {
    let ticks = (u64::from(time.dwHighDateTime) << 32) | u64::from(time.dwLowDateTime);
    let seconds = (ticks / TICKS_PER_SECOND).checked_sub(UNIX_OFFSET)?;
    UNIX_EPOCH.checked_add(Duration::new(
        seconds,
        ((ticks % TICKS_PER_SECOND) * 100) as u32,
    ))
}

struct Engine(HANDLE);

impl Engine {
    fn open() -> io::Result<Self> {
        let mut handle = null_mut();
        check("open WFP engine", unsafe {
            FwpmEngineOpen0(null(), RPC_C_AUTHN_WINNT, null(), null(), &mut handle)
        })?;
        Ok(Self(handle))
    }

    fn enumerate(&self, template: &FWPM_NET_EVENT_ENUM_TEMPLATE0) -> io::Result<Enumeration<'_>> {
        let mut handle = null_mut();
        check("open WFP net-event enumeration", unsafe {
            FwpmNetEventCreateEnumHandle0(self.0, template, &mut handle)
        })?;
        Ok(Enumeration(self, handle))
    }

    fn collection_enabled(&self) -> io::Result<bool> {
        let mut value = Allocation(null_mut());
        check("read WFP network event collection option", unsafe {
            FwpmEngineGetOption0(self.0, FWPM_ENGINE_COLLECT_NET_EVENTS, &mut value.0)
        })?;
        collection_value(unsafe { value.0.as_ref() })
    }
}

fn collection_value(value: Option<&FWP_VALUE0>) -> io::Result<bool> {
    let value = value
        .filter(|value| value.r#type == FWP_UINT32)
        .ok_or_else(|| unmeasured("missing or non-UInt32 WFP network event collection option"))?;
    match unsafe { value.Anonymous.uint32 } {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(unmeasured("invalid WFP network event collection option")),
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        unsafe { FwpmEngineClose0(self.0) };
    }
}

struct Enumeration<'a>(&'a Engine, HANDLE);

impl Drop for Enumeration<'_> {
    fn drop(&mut self) {
        unsafe { FwpmNetEventDestroyEnumHandle0((self.0).0, self.1) };
    }
}

struct Allocation<T>(*mut T);

impl<T> Drop for Allocation<T> {
    fn drop(&mut self) {
        if !self.0.is_null() {
            let mut memory = self.0.cast::<c_void>();
            unsafe { FwpmFreeMemory0(&mut memory) };
        }
    }
}

struct Measurement<'a> {
    connection: Connection,
    package_sid: &'a PackageSid,
    expected_filter_ids: &'a [u64],
    interval: RangeInclusive<SystemTime>,
    layer_id: u16,
}

impl Measurement<'_> {
    fn observe(&self, event: &FWPM_NET_EVENT2) -> io::Result<Option<ClassifyDrop>> {
        if event.r#type != FWPM_NET_EVENT_TYPE_CLASSIFY_DROP {
            return Ok(None);
        }
        let header = &event.header;
        let Some(observed_at) = system_time(header.timeStamp) else {
            return Err(unmeasured("invalid classify-drop timestamp"));
        };
        if !self.interval.contains(&observed_at) {
            return Ok(None);
        }
        let drop = unsafe { event.Anonymous.classifyDrop.as_ref() }
            .ok_or_else(|| unmeasured("missing classify-drop payload"))?;
        if drop.layerId != self.layer_id || !self.expected_filter_ids.contains(&drop.filterId) {
            return Ok(None);
        }
        if header.flags & REQUIRED_FLAGS != REQUIRED_FLAGS {
            return Err(unmeasured(
                "expected filter emitted a drop with missing identity or tuple flags",
            ));
        }
        if header.ipProtocol != TCP_PROTOCOL
            || header.flags & FWPM_NET_EVENT_FLAG_REAUTH_REASON_SET != 0
        {
            return Ok(None);
        }

        // WHY: WFP stores IPv4 scalars and ports in host order, but IPv6 as network-order bytes.
        let (local, remote): (IpAddr, IpAddr) = unsafe {
            match header.ipVersion {
                FWP_IP_VERSION_V4 => (
                    Ipv4Addr::from(header.Anonymous1.localAddrV4).into(),
                    Ipv4Addr::from(header.Anonymous2.remoteAddrV4).into(),
                ),
                FWP_IP_VERSION_V6
                    if header.flags & FWPM_NET_EVENT_FLAG_SCOPE_ID_SET == 0
                        || header.scopeId == 0 =>
                {
                    (
                        Ipv6Addr::from(header.Anonymous1.localAddrV6.byteArray16).into(),
                        Ipv6Addr::from(header.Anonymous2.remoteAddrV6.byteArray16).into(),
                    )
                }
                _ => return Ok(None),
            }
        };
        let connection = Connection {
            local: SocketAddr::new(local, header.localPort),
            remote: SocketAddr::new(remote, header.remotePort),
        };
        if connection != self.connection {
            return Ok(None);
        }
        let sid: PSID = header.packageSid.cast();
        if sid.is_null() || unsafe { IsValidSid(sid) } == 0 {
            return Err(unmeasured("invalid classify-drop package SID"));
        }
        if unsafe { EqualSid(sid, self.package_sid.as_ptr()) } == 0 {
            return Ok(None);
        }
        Ok(Some(ClassifyDrop {
            connection,
            package_sid: self.package_sid.as_bytes().to_vec(),
            filter_id: drop.filterId,
            observed_at,
        }))
    }
}

fn record(found: &mut Option<ClassifyDrop>, event: Option<ClassifyDrop>) -> io::Result<()> {
    match event {
        Some(_) if found.is_some() => Err(unmeasured("multiple matching classify-drop events")),
        Some(event) => {
            *found = Some(event);
            Ok(())
        }
        None => Ok(()),
    }
}

pub(super) fn verify_enumeration_access() -> io::Result<()> {
    Engine::open()?.verify_enumeration_access()
}

pub(super) fn preflight() -> io::Result<()> {
    let engine = Engine::open()?;
    let collection = engine.collection_enabled();
    let enumeration = engine.verify_enumeration_access();
    match (collection, enumeration) {
        (Ok(true), Ok(())) => Ok(()),
        (collection, enumeration) => Err(unmeasured(format!(
            "WFP preflight: collection enabled = {collection:?}; enumeration access = {enumeration:?}"
        ))),
    }
}

impl Engine {
    fn verify_enumeration_access(&self) -> io::Result<()> {
        let instant = filetime(SystemTime::now())?;
        let template = FWPM_NET_EVENT_ENUM_TEMPLATE0 {
            startTime: instant,
            endTime: instant,
            numFilterConditions: 0,
            filterCondition: null_mut(),
        };
        self.enumerate(&template).map(drop)
    }
}

pub(super) fn collect(
    connection: Connection,
    package_sid: &PackageSid,
    expected_filter_ids: &[u64],
    interval: RangeInclusive<SystemTime>,
) -> io::Result<ClassifyDrop> {
    if interval.is_empty()
        || *interval.end() > SystemTime::now()
        || expected_filter_ids.is_empty()
        || expected_filter_ids.contains(&0)
        || connection.local.is_ipv4() != connection.remote.is_ipv4()
        || [connection.local, connection.remote].into_iter().any(|address| {
            address.port() == 0
                || address.ip().is_unspecified()
                || matches!(address, SocketAddr::V6(v6) if v6.scope_id() != 0 || v6.flowinfo() != 0)
        })
    {
        return Err(unmeasured("invalid attempt tuple, runtime filter IDs, or measurement interval"));
    }
    let template = FWPM_NET_EVENT_ENUM_TEMPLATE0 {
        startTime: filetime(*interval.start())?,
        endTime: filetime(*interval.end())?,
        numFilterConditions: 0,
        filterCondition: null_mut(),
    };
    let engine = Engine::open()?;

    let layer_key = if connection.remote.is_ipv4() {
        &FWPM_LAYER_ALE_AUTH_CONNECT_V4
    } else {
        &FWPM_LAYER_ALE_AUTH_CONNECT_V6
    };
    let mut layer = Allocation(null_mut());
    check("read WFP ALE_AUTH_CONNECT layer", unsafe {
        FwpmLayerGetByKey0(engine.0, layer_key, &mut layer.0)
    })?;
    let layer_id = unsafe { layer.0.as_ref() }
        .ok_or_else(|| unmeasured("missing WFP ALE_AUTH_CONNECT layer"))?
        .layerId;
    let measurement = Measurement {
        connection,
        package_sid,
        expected_filter_ids,
        interval,
        layer_id,
    };

    let enumeration = engine.enumerate(&template)?;
    let mut found = None;
    for _ in 0..MAX_PAGES {
        let mut entries = Allocation(null_mut());
        let mut count = 0;
        check("read WFP net events", unsafe {
            FwpmNetEventEnum2(
                engine.0,
                enumeration.1,
                PAGE_SIZE,
                &mut entries.0,
                &mut count,
            )
        })?;
        if count > PAGE_SIZE || (count > 0 && entries.0.is_null()) {
            return Err(unmeasured("invalid WFP net-event page"));
        }
        for index in 0..count as usize {
            let event = unsafe { (*entries.0.add(index)).as_ref() }
                .ok_or_else(|| unmeasured("missing WFP net-event entry"))?;
            record(&mut found, measurement.observe(event)?)?;
        }
        if count < PAGE_SIZE {
            return found.ok_or_else(|| match engine.collection_enabled() {
                Ok(false) => unmeasured("WFP network event collection is disabled"),
                Ok(true) => unmeasured("no exact classify-drop match in the WFP snapshot"),
                Err(error) => unmeasured(format!(
                    "no exact classify-drop match in the WFP snapshot; collection status could not be read: {error}"
                )),
            });
        }
    }
    Err(unmeasured("WFP snapshot exceeded the bounded event scan"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use windows_sys::Win32::NetworkManagement::WindowsFilteringPlatform::{
        FWPM_NET_EVENT_CLASSIFY_DROP2, FWPM_NET_EVENT_TYPE_CLASSIFY_ALLOW, FWP_BYTE_ARRAY16,
    };

    #[test]
    fn collection_status_never_infers_enabled_from_an_unknown_value() {
        use windows_sys::Win32::NetworkManagement::WindowsFilteringPlatform::{
            FWP_EMPTY, FWP_VALUE0_0,
        };
        let mut value = FWP_VALUE0 {
            r#type: FWP_UINT32,
            Anonymous: FWP_VALUE0_0 { uint32: 0 },
        };
        assert!(!collection_value(Some(&value)).unwrap());
        value.Anonymous.uint32 = 1;
        assert!(collection_value(Some(&value)).unwrap());
        value.Anonymous.uint32 = 2;
        assert!(collection_value(Some(&value)).is_err());
        value.r#type = FWP_EMPTY;
        assert!(collection_value(Some(&value)).is_err());
        assert!(collection_value(None).is_err());
    }

    #[test]
    fn only_one_exact_tcp_ale_connect_event_is_accepted() -> io::Result<()> {
        let sid = PackageSid::derive("cairn-event-test")?;
        let other = PackageSid::derive("cairn-event-test-other")?;
        let start = UNIX_EPOCH + Duration::from_secs(17);
        let at = start + Duration::from_millis(25);
        let connection = Connection {
            local: "192.0.2.2:34893".parse().unwrap(),
            remote: "192.0.2.19:434".parse().unwrap(),
        };
        let measurement = Measurement {
            connection,
            package_sid: &sid,
            expected_filter_ids: &[91, 92],
            interval: start..=at,
            layer_id: 48,
        };
        let mut drop: FWPM_NET_EVENT_CLASSIFY_DROP2 = unsafe { std::mem::zeroed() };
        drop.filterId = 91;
        drop.layerId = 48;
        let mut event: FWPM_NET_EVENT2 = unsafe { std::mem::zeroed() };
        event.r#type = FWPM_NET_EVENT_TYPE_CLASSIFY_DROP;
        event.Anonymous.classifyDrop = &mut drop;
        event.header.timeStamp = filetime(at)?;
        event.header.flags = REQUIRED_FLAGS;
        event.header.ipProtocol = TCP_PROTOCOL;
        event.header.ipVersion = FWP_IP_VERSION_V4;
        event.header.Anonymous1.localAddrV4 = 0xc000_0202;
        event.header.Anonymous2.remoteAddrV4 = 0xc000_0213;
        event.header.localPort = 34893;
        event.header.remotePort = 434;
        event.header.packageSid = sid.as_ptr().cast();
        let mut found = None;
        record(&mut found, measurement.observe(&event)?)?;
        let exact = found.as_ref().unwrap();
        assert_eq!(exact.connection, connection);
        assert_eq!(exact.package_sid, sid.as_bytes());
        assert_eq!(exact.filter_id, 91);
        assert_eq!(exact.observed_at, at);
        assert!(record(&mut found, measurement.observe(&event)?).is_err());

        for bit in 0..u32::BITS {
            if REQUIRED_FLAGS & (1 << bit) != 0 {
                let mut incomplete = event;
                incomplete.header.flags &= !(1 << bit);
                assert!(
                    measurement.observe(&incomplete).is_err(),
                    "missing flag {bit}"
                );
            }
        }
        let mut wrong = event;
        wrong.header.localPort += 1;
        assert!(measurement.observe(&wrong)?.is_none());
        wrong = event;
        wrong.header.remotePort += 1;
        assert!(measurement.observe(&wrong)?.is_none());
        wrong = event;
        wrong.header.Anonymous1.localAddrV4 = 0xc000_0203;
        assert!(measurement.observe(&wrong)?.is_none());
        wrong = event;
        wrong.header.Anonymous2.remoteAddrV4 = 0xc000_0214;
        assert!(measurement.observe(&wrong)?.is_none());
        wrong = event;
        wrong.header.packageSid = other.as_ptr().cast();
        assert!(measurement.observe(&wrong)?.is_none());
        wrong.header.packageSid = null_mut();
        assert!(measurement.observe(&wrong).is_err());
        wrong = event;
        wrong.header.ipProtocol = 17;
        assert!(measurement.observe(&wrong)?.is_none());
        wrong = event;
        wrong.header.timeStamp = filetime(at + Duration::from_nanos(100))?;
        assert!(measurement.observe(&wrong)?.is_none());
        wrong.header.timeStamp = filetime(start - Duration::from_nanos(100))?;
        assert!(measurement.observe(&wrong)?.is_none());
        wrong = event;
        wrong.r#type = FWPM_NET_EVENT_TYPE_CLASSIFY_ALLOW;
        assert!(measurement.observe(&wrong)?.is_none());
        wrong = event;
        let mut wrong_drop = drop;
        wrong_drop.filterId = 93;
        wrong.Anonymous.classifyDrop = &mut wrong_drop;
        assert!(measurement.observe(&wrong)?.is_none());
        wrong_drop.filterId = 91;
        wrong_drop.layerId = 49;
        wrong.Anonymous.classifyDrop = &mut wrong_drop;
        assert!(measurement.observe(&wrong)?.is_none());
        wrong.Anonymous.classifyDrop = null_mut();
        assert!(measurement.observe(&wrong).is_err());

        let v6 = Measurement {
            connection: Connection {
                local: "[::1]:34893".parse().unwrap(),
                remote: "[2001:db8::13]:434".parse().unwrap(),
            },
            ..measurement
        };
        event.header.ipVersion = FWP_IP_VERSION_V6;
        let IpAddr::V6(local) = v6.connection.local.ip() else {
            unreachable!()
        };
        let IpAddr::V6(remote) = v6.connection.remote.ip() else {
            unreachable!()
        };
        event.header.Anonymous1.localAddrV6 = FWP_BYTE_ARRAY16 {
            byteArray16: local.octets(),
        };
        event.header.Anonymous2.remoteAddrV6 = FWP_BYTE_ARRAY16 {
            byteArray16: remote.octets(),
        };
        assert_eq!(v6.observe(&event)?.unwrap().connection, v6.connection);
        event.header.flags |= FWPM_NET_EVENT_FLAG_SCOPE_ID_SET;
        event.header.scopeId = 7;
        assert!(v6.observe(&event)?.is_none());
        Ok(())
    }

    #[test]
    fn filetime_round_trip_uses_windows_epoch_and_hundred_nanosecond_ticks() -> io::Result<()> {
        let epoch = filetime(UNIX_EPOCH)?;
        assert_eq!(epoch.dwLowDateTime, 0xd53e8000);
        assert_eq!(epoch.dwHighDateTime, 0x019db1de);
        let aligned = UNIX_EPOCH + Duration::new(17, 304_100);
        assert_eq!(system_time(filetime(aligned)?), Some(aligned));
        assert_eq!(
            system_time(filetime(aligned + Duration::from_nanos(99))?),
            Some(aligned)
        );
        Ok(())
    }
}
