use super::lease::{IdleLease, Lease};
use super::profile::PackageSid;
use sha2::{Digest, Sha256};
use std::io;
use std::mem::zeroed;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::ptr::{null, null_mut};
use windows_sys::core::GUID;
use windows_sys::Win32::Foundation::{FWP_E_FILTER_NOT_FOUND, FWP_E_SUBLAYER_NOT_FOUND, HANDLE};
use windows_sys::Win32::NetworkManagement::WindowsFilteringPlatform::*;
use windows_sys::Win32::Security::{EqualSid, SID};
use windows_sys::Win32::System::Rpc::RPC_C_AUTHN_WINNT;

pub(super) const POLICY_GENERATION: u32 = 1;

const TCP: u8 = 6;
const V4: u32 = u32::from_be_bytes(Ipv4Addr::LOCALHOST.octets());
const V6: [u8; 16] = Ipv6Addr::LOCALHOST.octets();
const SUBLAYER_WEIGHT: u16 = u16::MAX;
const RULE_COUNT: usize = 6;

#[derive(Clone, Copy)]
enum Storage {
    Persistent,
    Dynamic,
}

impl Storage {
    fn sublayer_flags(self) -> u32 {
        match self {
            Self::Persistent => FWPM_SUBLAYER_FLAG_PERSISTENT,
            Self::Dynamic => 0,
        }
    }

    fn filter_flags(self) -> u32 {
        FWPM_FILTER_FLAG_CLEAR_ACTION_RIGHT
            | match self {
                Self::Persistent => FWPM_FILTER_FLAG_PERSISTENT,
                Self::Dynamic => 0,
            }
    }
}

#[derive(Clone)]
pub struct Policy {
    sid: PackageSid,
    ports: [u16; 2],
}

pub(super) struct VerifiedPolicy<'a> {
    policy: Policy,
    ids: [u64; RULE_COUNT],
    lease: &'a Lease,
}

pub(super) struct QualificationFilters<'a> {
    engine: Engine,
    policy: &'a Policy,
    ids: [u64; RULE_COUNT],
}

impl QualificationFilters<'_> {
    pub(super) fn verify(&self) -> io::Result<()> {
        let current = Engine::open()?.transaction(FWPM_TXN_READ_ONLY, |engine| {
            self.policy.inspect_storage(engine, Storage::Dynamic)
        })?;
        if current != Some(self.ids) {
            return Err(drift("temporary package filters changed"));
        }
        Ok(())
    }

    pub(super) fn close(self) -> io::Result<()> {
        let Self { engine, policy, .. } = self;
        let closed = engine.close();
        let absent = Engine::open().and_then(|observer| {
            observer.transaction(FWPM_TXN_READ_ONLY, |observer| {
                policy.require_absent(observer)
            })
        });
        match (closed, absent) {
            (Err(close), Err(absence)) => Err(io::Error::other(format!(
                "{close}; temporary filter cleanup unproven: {absence}"
            ))),
            (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
            (Ok(()), Ok(())) => Ok(()),
        }
    }
}

impl VerifiedPolicy<'_> {
    pub(super) fn lease(&self) -> &Lease {
        self.lease
    }

    pub(super) fn revalidate(&self, package_sid: &[u8]) -> io::Result<()> {
        if package_sid != self.policy.sid.as_bytes() || self.policy.live_ids()? != self.ids {
            return Err(drift(
                "package or live filter identity changed during launch",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum Mismatch {
    Protocol,
    V4Address,
    V6Address,
    Port(u16),
}

#[derive(Clone, Copy)]
struct Rule {
    layer: GUID,
    mismatch: Mismatch,
}

impl Policy {
    pub(super) fn new(package_sid: &[u8], v4_port: u16, v6_port: u16) -> io::Result<Self> {
        let sid = PackageSid::from_bytes(package_sid)?;
        if v4_port == 0 || v6_port == 0 {
            return Err(invalid("relay ports must be nonzero"));
        }
        Ok(Self {
            sid,
            ports: [v4_port, v6_port],
        })
    }

    pub(super) fn install(&self, _idle: &IdleLease) -> io::Result<bool> {
        Engine::open()?.transaction(0, |engine| {
            if self.inspect(engine)?.is_some() {
                return Ok(false);
            }
            self.add_block_set(engine, Storage::Persistent)?;
            self.inspect(engine)?
                .ok_or_else(|| drift("new filters were not visible inside their transaction"))?;
            Ok(true)
        })
    }

    pub(super) fn install_qualification(&self) -> io::Result<QualificationFilters<'_>> {
        super::setup::require_local_admin()?;
        let engine = Engine::open_session(FWPM_SESSION_FLAG_DYNAMIC)?;
        let ids = engine.transaction(0, |engine| {
            self.require_absent(engine)?;
            self.add_block_set(engine, Storage::Dynamic)?;
            self.inspect_storage(engine, Storage::Dynamic)?
                .ok_or_else(|| drift("temporary package filters are missing"))
        })?;
        let owner = QualificationFilters {
            engine,
            policy: self,
            ids,
        };
        if let Err(error) = owner.verify() {
            return match owner.close() {
                Ok(()) => Err(error),
                Err(cleanup) => Err(io::Error::other(format!("{error}; {cleanup}"))),
            };
        }
        Ok(owner)
    }

    fn require_absent(&self, engine: &Engine) -> io::Result<()> {
        if engine.sublayer(&self.key(0))?.is_some() {
            return Err(drift("qualification sublayer key is already present"));
        }
        for index in 1..=RULE_COUNT + 2 {
            if engine.filter(&self.key(index as u8))?.is_some() {
                return Err(drift("qualification filter key is already present"));
            }
        }
        Ok(())
    }

    fn add_block_set(&self, engine: &Engine, storage: Storage) -> io::Result<()> {
        let mut name = display_name();
        let mut binding = self.binding();
        let layer = FWPM_SUBLAYER0 {
            subLayerKey: self.key(0),
            displayData: display(&mut name),
            flags: storage.sublayer_flags(),
            providerKey: null_mut(),
            providerData: FWP_BYTE_BLOB {
                size: binding.len() as u32,
                data: binding.as_mut_ptr(),
            },
            weight: SUBLAYER_WEIGHT,
        };
        check("add sublayer", unsafe {
            FwpmSubLayerAdd0(engine.0, &layer, null_mut())
        })?;
        for (index, rule) in self.rules().into_iter().enumerate() {
            let mut v6 = FWP_BYTE_ARRAY16 { byteArray16: V6 };
            let mut conditions = self.conditions(rule, &mut v6);
            let mut filter: FWPM_FILTER0 = unsafe { zeroed() };
            filter.filterKey = self.key((index + 1) as u8);
            filter.displayData = display(&mut name);
            filter.flags = storage.filter_flags();
            filter.layerKey = rule.layer;
            filter.subLayerKey = self.key(0);
            filter.weight.r#type = FWP_EMPTY;
            filter.numFilterConditions = conditions.len() as u32;
            filter.filterCondition = conditions.as_mut_ptr();
            filter.action.r#type = FWP_ACTION_BLOCK;
            check("add block filter", unsafe {
                FwpmFilterAdd0(engine.0, &filter, null_mut(), null_mut())
            })?;
        }
        Ok(())
    }

    pub(super) fn tcp_block_filter_ids(&self, remote: SocketAddr) -> io::Result<Vec<u64>> {
        let ids = self.live_ids()?;
        let (rules, ids) = match remote.ip() {
            IpAddr::V4(_) => (&self.rules()[..3], &ids[..3]),
            IpAddr::V6(_) => (&self.rules()[3..], &ids[3..]),
        };
        Ok(rules
            .iter()
            .zip(ids)
            .filter_map(|(rule, &id)| {
                let mismatch = match (rule.mismatch, remote.ip()) {
                    (Mismatch::V4Address, IpAddr::V4(ip)) => u32::from_be_bytes(ip.octets()) != V4,
                    (Mismatch::V6Address, IpAddr::V6(ip)) => ip.octets() != V6,
                    (Mismatch::Port(port), _) => port != remote.port(),
                    _ => false,
                };
                mismatch.then_some(id)
            })
            .collect())
    }

    pub(super) fn verify(&self) -> io::Result<()> {
        self.live_ids().map(|_| ())
    }

    pub(super) fn verify_for_launch<'a>(&self, lease: &'a Lease) -> io::Result<VerifiedPolicy<'a>> {
        if lease.package() != Some(self.sid.as_bytes()) {
            return Err(drift("package does not own the Windows filesystem lease"));
        }
        Ok(VerifiedPolicy {
            policy: self.clone(),
            ids: self.live_ids()?,
            lease,
        })
    }

    pub(super) fn remove(&self, _idle: &IdleLease) -> io::Result<()> {
        Engine::open()?.transaction(0, |engine| {
            if self.inspect(engine)?.is_none() {
                return Ok(());
            }
            for index in 1..=RULE_COUNT {
                check("delete owned block filter", unsafe {
                    FwpmFilterDeleteByKey0(engine.0, &self.key(index as u8))
                })?;
            }
            check("delete owned sublayer", unsafe {
                FwpmSubLayerDeleteByKey0(engine.0, &self.key(0))
            })
        })
    }

    fn live_ids(&self) -> io::Result<[u64; RULE_COUNT]> {
        Engine::open()?.transaction(FWPM_TXN_READ_ONLY, |engine| {
            self.inspect(engine)?
                .ok_or_else(|| drift("package filters are not installed"))
        })
    }

    fn inspect(&self, engine: &Engine) -> io::Result<Option<[u64; RULE_COUNT]>> {
        self.inspect_storage(engine, Storage::Persistent)
    }

    fn inspect_storage(
        &self,
        engine: &Engine,
        storage: Storage,
    ) -> io::Result<Option<[u64; RULE_COUNT]>> {
        let layer = engine.sublayer(&self.key(0))?;
        if let Some(layer) = &layer {
            let layer = layer.get();
            if layer.flags != storage.sublayer_flags()
                || !layer.providerKey.is_null()
                || layer.weight != SUBLAYER_WEIGHT
                || !blob_eq(&layer.providerData, &self.binding())
            {
                return Err(drift("sublayer identity or bound relay ports differ"));
            }
        }

        let mut ids = [0; RULE_COUNT];
        for (index, rule) in self.rules().into_iter().enumerate() {
            let key = self.key((index + 1) as u8);
            match (layer.is_some(), engine.filter(&key)?) {
                (false, None) => continue,
                (true, Some(filter)) if self.matches(filter.get(), rule, storage) => {
                    ids[index] = filter.get().filterId;
                }
                _ => return Err(drift("owned filter set is incomplete or modified")),
            }
        }
        if layer.is_none() {
            return Ok(None);
        }
        engine.check_sublayer(&self.key(0), &ids)?;
        Ok(Some(ids))
    }

    fn binding(&self) -> Vec<u8> {
        let mut binding = b"Cairn AppContainer relay blocks\0".to_vec();
        binding.extend(POLICY_GENERATION.to_be_bytes());
        binding.extend_from_slice(self.sid.as_bytes());
        for port in self.ports {
            binding.extend(port.to_be_bytes());
        }
        binding
    }

    fn key(&self, slot: u8) -> GUID {
        let digest = Sha256::new()
            .chain_update(b"Cairn WFP package object\0")
            .chain_update(self.sid.as_bytes())
            .chain_update([slot])
            .finalize();
        GUID::from_u128(u128::from_be_bytes(digest[..16].try_into().unwrap()))
    }

    fn rules(&self) -> [Rule; RULE_COUNT] {
        use Mismatch::*;
        let v4 = FWPM_LAYER_ALE_AUTH_CONNECT_V4;
        let v6 = FWPM_LAYER_ALE_AUTH_CONNECT_V6;
        [
            Rule {
                layer: v4,
                mismatch: Protocol,
            },
            Rule {
                layer: v4,
                mismatch: V4Address,
            },
            Rule {
                layer: v4,
                mismatch: Port(self.ports[0]),
            },
            Rule {
                layer: v6,
                mismatch: Protocol,
            },
            Rule {
                layer: v6,
                mismatch: V6Address,
            },
            Rule {
                layer: v6,
                mismatch: Port(self.ports[1]),
            },
        ]
    }

    fn conditions(&self, rule: Rule, v6: &mut FWP_BYTE_ARRAY16) -> [FWPM_FILTER_CONDITION0; 2] {
        let (field, ty, value) = match rule.mismatch {
            Mismatch::Protocol => (
                FWPM_CONDITION_IP_PROTOCOL,
                FWP_UINT8,
                FWP_CONDITION_VALUE0_0 { uint8: TCP },
            ),
            Mismatch::V4Address => (
                FWPM_CONDITION_IP_REMOTE_ADDRESS,
                FWP_UINT32,
                FWP_CONDITION_VALUE0_0 { uint32: V4 },
            ),
            Mismatch::V6Address => (
                FWPM_CONDITION_IP_REMOTE_ADDRESS,
                FWP_BYTE_ARRAY16_TYPE,
                FWP_CONDITION_VALUE0_0 { byteArray16: v6 },
            ),
            Mismatch::Port(port) => (
                FWPM_CONDITION_IP_REMOTE_PORT,
                FWP_UINT16,
                FWP_CONDITION_VALUE0_0 { uint16: port },
            ),
        };
        [
            FWPM_FILTER_CONDITION0 {
                fieldKey: FWPM_CONDITION_ALE_PACKAGE_ID,
                matchType: FWP_MATCH_EQUAL,
                conditionValue: FWP_CONDITION_VALUE0 {
                    r#type: FWP_SID,
                    Anonymous: FWP_CONDITION_VALUE0_0 {
                        sid: self.sid.as_ptr().cast::<SID>(),
                    },
                },
            },
            FWPM_FILTER_CONDITION0 {
                fieldKey: field,
                matchType: FWP_MATCH_NOT_EQUAL,
                conditionValue: FWP_CONDITION_VALUE0 {
                    r#type: ty,
                    Anonymous: value,
                },
            },
        ]
    }

    fn matches(&self, filter: &FWPM_FILTER0, rule: Rule, storage: Storage) -> bool {
        if !guid_eq(&filter.layerKey, &rule.layer)
            || !guid_eq(&filter.subLayerKey, &self.key(0))
            || filter.action.r#type != FWP_ACTION_BLOCK
            || filter.flags != storage.filter_flags()
            || filter.weight.r#type != FWP_EMPTY
            || !filter.providerKey.is_null()
            || filter.providerData.size != 0
            || filter.numFilterConditions != 2
            || filter.filterCondition.is_null()
            || filter.filterId == 0
            || unsafe { filter.Anonymous.rawContext } != 0
        {
            return false;
        }
        let mut v6 = FWP_BYTE_ARRAY16 { byteArray16: V6 };
        let expected = self.conditions(rule, &mut v6);
        let actual = unsafe { std::slice::from_raw_parts(filter.filterCondition, 2) };
        expected
            .iter()
            .all(|want| actual.iter().any(|got| condition_eq(got, want)))
    }
}

fn condition_eq(left: &FWPM_FILTER_CONDITION0, right: &FWPM_FILTER_CONDITION0) -> bool {
    let a = &left.conditionValue;
    let b = &right.conditionValue;
    if !guid_eq(&left.fieldKey, &right.fieldKey)
        || left.matchType != right.matchType
        || a.r#type != b.r#type
    {
        return false;
    }
    unsafe {
        match a.r#type {
            FWP_SID => {
                !a.Anonymous.sid.is_null()
                    && EqualSid(a.Anonymous.sid.cast(), b.Anonymous.sid.cast()) != 0
            }
            FWP_UINT8 => a.Anonymous.uint8 == b.Anonymous.uint8,
            FWP_UINT16 => a.Anonymous.uint16 == b.Anonymous.uint16,
            FWP_UINT32 => a.Anonymous.uint32 == b.Anonymous.uint32,
            FWP_BYTE_ARRAY16_TYPE => {
                !a.Anonymous.byteArray16.is_null()
                    && (*a.Anonymous.byteArray16).byteArray16
                        == (*b.Anonymous.byteArray16).byteArray16
            }
            _ => false,
        }
    }
}

fn guid_eq(a: &GUID, b: &GUID) -> bool {
    (a.data1, a.data2, a.data3, a.data4) == (b.data1, b.data2, b.data3, b.data4)
}

fn blob_eq(blob: &FWP_BYTE_BLOB, expected: &[u8]) -> bool {
    blob.size as usize == expected.len()
        && !blob.data.is_null()
        && unsafe { std::slice::from_raw_parts(blob.data, expected.len()) } == expected
}

fn display_name() -> Vec<u16> {
    "Cairn AppContainer relay boundary\0"
        .encode_utf16()
        .collect()
}

fn display(name: &mut [u16]) -> FWPM_DISPLAY_DATA0 {
    FWPM_DISPLAY_DATA0 {
        name: name.as_mut_ptr(),
        description: null_mut(),
    }
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn drift(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("WFP: {message}"))
}

fn check(operation: &str, code: u32) -> io::Result<()> {
    if code == 0 {
        Ok(())
    } else {
        let source = io::Error::from_raw_os_error(code as i32);
        Err(io::Error::new(
            source.kind(),
            format!("WFP {operation}: {source} (0x{code:08x})"),
        ))
    }
}

struct Engine(HANDLE);

impl Engine {
    fn open() -> io::Result<Self> {
        Self::open_session(0)
    }

    fn close(mut self) -> io::Result<()> {
        let result = check("close engine", unsafe { FwpmEngineClose0(self.0) });
        if result.is_ok() {
            self.0 = null_mut();
        }
        result
    }

    fn open_session(flags: u32) -> io::Result<Self> {
        let mut handle = null_mut();
        let mut session: FWPM_SESSION0 = unsafe { zeroed() };
        session.flags = flags;
        session.txnWaitTimeoutInMSec = 1_000;
        check("open engine", unsafe {
            FwpmEngineOpen0(null(), RPC_C_AUTHN_WINNT, null(), &session, &mut handle)
        })?;
        Ok(Self(handle))
    }

    fn transaction<T>(&self, flags: u32, f: impl FnOnce(&Self) -> io::Result<T>) -> io::Result<T> {
        check("begin transaction", unsafe {
            FwpmTransactionBegin0(self.0, flags)
        })?;
        let mut transaction = Transaction(self, false);
        let result = f(self)?;
        check("commit transaction", unsafe {
            FwpmTransactionCommit0(self.0)
        })?;
        transaction.1 = true;
        Ok(result)
    }

    fn sublayer(&self, key: &GUID) -> io::Result<Option<Allocation<FWPM_SUBLAYER0>>> {
        let mut value = Allocation(null_mut());
        let code = unsafe { FwpmSubLayerGetByKey0(self.0, key, &mut value.0) };
        lookup("get sublayer", FWP_E_SUBLAYER_NOT_FOUND, code, value)
    }

    fn filter(&self, key: &GUID) -> io::Result<Option<Allocation<FWPM_FILTER0>>> {
        let mut value = Allocation(null_mut());
        let code = unsafe { FwpmFilterGetByKey0(self.0, key, &mut value.0) };
        lookup("get filter", FWP_E_FILTER_NOT_FOUND, code, value)
    }

    fn check_sublayer(&self, layer: &GUID, ids: &[u64; RULE_COUNT]) -> io::Result<()> {
        let mut handle = null_mut();
        check("open filter enumeration", unsafe {
            FwpmFilterCreateEnumHandle0(self.0, null(), &mut handle)
        })?;
        let enumeration = FilterEnum(self, handle);
        let mut found = vec![false; ids.len()];
        loop {
            let mut entries = Allocation(null_mut());
            let mut count = 0;
            check("enumerate filters", unsafe {
                FwpmFilterEnum0(self.0, enumeration.1, 128, &mut entries.0, &mut count)
            })?;
            if count == 0 {
                break;
            }
            if entries.0.is_null() || count > 128 {
                return Err(drift("invalid filter enumeration"));
            }
            for &entry in unsafe { std::slice::from_raw_parts(entries.0, count as usize) } {
                let entry =
                    unsafe { entry.as_ref() }.ok_or_else(|| drift("missing filter entry"))?;
                if guid_eq(&entry.subLayerKey, layer) {
                    let index = ids
                        .iter()
                        .position(|id| *id == entry.filterId)
                        .ok_or_else(|| drift("unexpected filter in owned sublayer"))?;
                    found[index] = true;
                }
            }
        }
        if !found.into_iter().all(|present| present) {
            return Err(drift("owned filter missing from enumeration"));
        }
        Ok(())
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { FwpmEngineClose0(self.0) };
        }
    }
}

struct Transaction<'a>(&'a Engine, bool);

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if !self.1 {
            unsafe { FwpmTransactionAbort0(self.0 .0) };
        }
    }
}

struct FilterEnum<'a>(&'a Engine, HANDLE);

impl Drop for FilterEnum<'_> {
    fn drop(&mut self) {
        unsafe { FwpmFilterDestroyEnumHandle0(self.0 .0, self.1) };
    }
}

struct Allocation<T>(*mut T);

impl<T> Allocation<T> {
    fn get(&self) -> &T {
        unsafe { &*self.0 }
    }
}

impl<T> Drop for Allocation<T> {
    fn drop(&mut self) {
        if !self.0.is_null() {
            let mut buffer = self.0.cast();
            unsafe { FwpmFreeMemory0(&mut buffer) };
        }
    }
}

fn lookup<T>(
    operation: &str,
    missing: windows_sys::core::HRESULT,
    code: u32,
    value: Allocation<T>,
) -> io::Result<Option<Allocation<T>>> {
    if code == missing as u32 {
        return Ok(None);
    }
    check(operation, code)?;
    if value.0.is_null() {
        return Err(drift("successful lookup returned no object"));
    }
    Ok(Some(value))
}

#[cfg(test)]
mod tests {
    use super::*;
    const SID_SIZE: usize = 40;

    fn policy() -> Policy {
        let mut sid = [42; SID_SIZE];
        sid[..12].copy_from_slice(&[1, 8, 0, 0, 0, 0, 0, 15, 2, 0, 0, 0]);
        Policy::new(&sid, 12101, 12102).unwrap()
    }

    fn blocks(policy: &Policy, package: &[u8], ip: IpAddr, port: u16, protocol: u8) -> bool {
        let layer = if ip.is_ipv4() {
            FWPM_LAYER_ALE_AUTH_CONNECT_V4
        } else {
            FWPM_LAYER_ALE_AUTH_CONNECT_V6
        };
        policy.rules().into_iter().any(|rule| {
            if !guid_eq(&layer, &rule.layer) {
                return false;
            }
            let mut v6 = FWP_BYTE_ARRAY16 { byteArray16: V6 };
            let [scope, mismatch] = policy.conditions(rule, &mut v6);
            assert!(guid_eq(&scope.fieldKey, &FWPM_CONDITION_ALE_PACKAGE_ID));
            assert_eq!(scope.matchType, FWP_MATCH_EQUAL);
            assert_eq!(scope.conditionValue.r#type, FWP_SID);
            assert_eq!(mismatch.matchType, FWP_MATCH_NOT_EQUAL);
            let value = mismatch.conditionValue;
            unsafe {
                if std::slice::from_raw_parts(
                    scope.conditionValue.Anonymous.sid.cast::<u8>(),
                    SID_SIZE,
                ) != package
                {
                    return false;
                }
                match value.r#type {
                    FWP_UINT8 => {
                        assert!(guid_eq(&mismatch.fieldKey, &FWPM_CONDITION_IP_PROTOCOL));
                        value.Anonymous.uint8 != protocol
                    }
                    FWP_UINT16 => {
                        assert!(guid_eq(&mismatch.fieldKey, &FWPM_CONDITION_IP_REMOTE_PORT));
                        value.Anonymous.uint16 != port
                    }
                    FWP_UINT32 => {
                        assert!(guid_eq(
                            &mismatch.fieldKey,
                            &FWPM_CONDITION_IP_REMOTE_ADDRESS
                        ));
                        let IpAddr::V4(ip) = ip else { unreachable!() };
                        value.Anonymous.uint32 != u32::from_be_bytes(ip.octets())
                    }
                    FWP_BYTE_ARRAY16_TYPE => {
                        assert!(guid_eq(
                            &mismatch.fieldKey,
                            &FWPM_CONDITION_IP_REMOTE_ADDRESS
                        ));
                        let IpAddr::V6(ip) = ip else { unreachable!() };
                        (*value.Anonymous.byteArray16).byteArray16 != ip.octets()
                    }
                    _ => panic!("unexpected WFP value type"),
                }
            }
        })
    }

    #[test]
    fn qualification_rules_drop_only_storage_persistence() {
        assert_eq!(Storage::Dynamic.sublayer_flags(), 0);
        assert_eq!(
            Storage::Persistent.sublayer_flags(),
            FWPM_SUBLAYER_FLAG_PERSISTENT
        );
        assert_eq!(
            Storage::Dynamic.filter_flags(),
            FWPM_FILTER_FLAG_CLEAR_ACTION_RIGHT
        );
        assert_eq!(
            Storage::Persistent.filter_flags() & !FWPM_FILTER_FLAG_PERSISTENT,
            Storage::Dynamic.filter_flags()
        );
    }

    #[test]
    fn generated_conditions_block_the_exact_tuple_complement_only_for_the_package() {
        let policy = policy();
        let mut unrelated = policy.sid.as_bytes().to_vec();
        unrelated[39] ^= 1;
        for (address, expected_port) in [
            ("127.0.0.1", Some(12101)),
            ("127.0.0.2", None),
            ("192.0.2.1", None),
            ("::1", Some(12102)),
            ("::", None),
            ("::ffff:127.0.0.1", None),
            ("2001:db8::1", None),
        ] {
            let address = address.parse().unwrap();
            for protocol in [1, 6, 17, 58] {
                for port in [0, 12100, 12101, 12102, 12103, u16::MAX] {
                    assert_eq!(
                        blocks(&policy, policy.sid.as_bytes(), address, port, protocol),
                        protocol != 6 || expected_port != Some(port),
                        "{address}:{port} proto {protocol}",
                    );
                    assert!(!blocks(&policy, &unrelated, address, port, protocol));
                }
            }
        }
    }

    #[test]
    fn policy_binding_detects_relay_drift_without_creating_parallel_objects() {
        let current = policy();
        let drifted = Policy::new(current.sid.as_bytes(), 12201, 12202).unwrap();
        assert_ne!(current.binding(), drifted.binding());
        for slot in 0..=RULE_COUNT as u8 {
            assert!(guid_eq(&current.key(slot), &drifted.key(slot)));
            for other in 0..slot {
                assert!(!guid_eq(&current.key(slot), &current.key(other)));
            }
        }
    }

    #[test]
    fn rejects_non_package_sids_and_zero_ports() {
        let mut sid = policy().sid.as_bytes().to_vec();
        assert!(Policy::new(&sid, 0, 1).is_err());
        assert!(Policy::new(&sid, 1, 0).is_err());
        assert!(Policy::new(&sid[..39], 1, 1).is_err());
        sid[8] = 3;
        assert!(Policy::new(&sid, 1, 1).is_err());
    }
}
