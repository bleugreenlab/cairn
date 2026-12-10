//! Byte attribution of the MVCC logical log (`cairn.db-log`): which tables,
//! which rows, which columns and which transaction shapes wrote it.
//!
//! This is a pure decoder of the sidecar's on-disk format, with no Turso
//! dependency and no database access. It reads bytes, validates them exactly
//! as the engine's recovery does (header CRC, chained frame CRC, strict op
//! shape), and tallies each op's serialized length against the object id it
//! names. Names come later, from a `sqlite_schema` snapshot ([`SchemaMap`]).
//! `examples/log_census.rs` drives it and `scripts/db-log-census.ts` wraps
//! that; docs/database.md "Which tables write the log" is the procedure.
//!
//! # The format, as the pinned engine writes it
//!
//! Mirrors `core/mvcc/persistent_storage/logical_log.rs` at the Turso pin in
//! `Cargo.toml`. Cairn opens its database with a bare `Builder::new_local`
//! (no encryption, no `conn_raw_api`, no portable changes), so the log is plain
//! LML2. The engine stamps a fresh header version 3 and keeps appending to a
//! version 2 log until its next truncation; without portable changes both carry
//! the same frames. Anything else (another version, extension frames, encrypted
//! payloads, the portable-extension op flag) is refused with the offset that
//! showed it, never skipped: a pin bump that changes the format must fail
//! loudly here.
//!
//! ```text
//! header (56)  magic "LML2" | version 2|3 | flags | hdr_len 56 | salt u64 | 36 zero | crc32c
//! frame        "MVTX" | payload_size u64 | op_count u32 | commit_ts u64      (24)
//!              op_count ops                                                   (payload_size)
//!              crc32c u32 | "MVTE"                                            (8)
//! op           tag u8 | flags u8 | table_id i32 | payload_len varint | payload
//! ```
//!
//! A frame's CRC is `crc32c_append(prev, header || payload)`, chained from
//! `crc32c(salt.to_le_bytes())`. A table upsert's payload is `rowid varint ||
//! SQLite record`; the record header's serial types give each column's width
//! without decoding a value.
//!
//! # Reading while the writer runs
//!
//! Between folds the file is append-only. A fold either truncates it to zero
//! or rewrites a fresh 56-byte header, and both regenerate the salt, so a
//! follower sees a fold as a shorter file or a new salt ([`LogFollower`]).
//! A tail still being written fails its CRC and is simply not consumed yet.
//! One trap: a commit writes its frame before the commit is final, and an
//! aborted commit's frame is overwritten in place by the next one. Only the
//! newest frame can be overwritten (the writer's offset never advanced past
//! it), so [`LogDecoder`] re-verifies the newest frame on every feed and
//! retracts its tally if its bytes changed.

use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Seek, SeekFrom};

use serde::{Deserialize, Serialize};

/// Size of the log header that starts every non-empty sidecar.
pub const LOG_HEADER_SIZE: u64 = 56;
/// Bytes of framing around each transaction's ops: the 24-byte frame header
/// and the 8-byte trailer.
pub const FRAME_OVERHEAD: u64 = (TX_HEADER_SIZE + TX_TRAILER_SIZE) as u64;
/// Distinct rowids tracked per table; writes past it go to an overflow count.
pub const ROWID_CAP: usize = 100_000;
/// Distinct transaction shapes tracked; frames past it go to an overflow bucket.
pub const SHAPE_CAP: usize = 10_000;

const LOG_MAGIC: u32 = 0x4C4D_4C32; // "LML2"
const LOG_VERSION_V2: u8 = 2;
const LOG_VERSION: u8 = 3;
const LOG_HDR_SALT_START: usize = 8;
const LOG_HDR_RESERVED_START: usize = 16;
const LOG_HDR_CRC_START: usize = 52;
const FRAME_MAGIC: u32 = 0x5854_564D; // "MVTX"
const EXT_FRAME_MAGIC: u32 = 0x5845_564D; // "MVEX", version 3 only
const END_MAGIC: u32 = 0x4554_564D; // "MVTE"
const TX_HEADER_SIZE: usize = 24;
const TX_TRAILER_SIZE: usize = 8;
const OP_UPSERT_TABLE: u8 = 0;
const OP_DELETE_TABLE: u8 = 1;
const OP_UPSERT_INDEX: u8 = 2;
const OP_DELETE_INDEX: u8 = 3;
const OP_UPDATE_HEADER: u8 = 4;
/// The row existed in the B-tree before MVCC tracked it. Recovery keeps the
/// bit; it does not change the op's shape, so it is accepted.
const OP_FLAG_BTREE_RESIDENT: u8 = 1;
/// Larger than any frame the engine writes; a header claiming more is garbage
/// (a stale tail), not a frame still arriving.
const MAX_PLAUSIBLE_PAYLOAD: u64 = 1 << 34;
/// The engine's id for `sqlite_schema` itself (`SQLITE_SCHEMA_MVCC_TABLE_ID`).
const SQLITE_SCHEMA_ID: i32 = -1;
/// The id an `UPDATE_HEADER` op carries: it rewrites the database header.
const DATABASE_HEADER_ID: i32 = 0;

/// A byte sequence that is not the format this decoder knows. Always names
/// the offset; the decoder never skips past one.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum DecodeError {
    #[error("logical log header: {0}")]
    Header(String),
    #[error("logical log frame at offset {offset}: {reason}")]
    Frame { offset: u64, reason: String },
    #[error("fed bytes at offset {given}, but the decoder resumes at {expected}")]
    Misfed { given: u64, expected: u64 },
}

// ---------------------------------------------------------------------------
// Byte-level parsing
// ---------------------------------------------------------------------------

fn le_u32(b: &[u8]) -> u32 {
    u32::from_le_bytes([b[0], b[1], b[2], b[3]])
}

fn le_u64(b: &[u8]) -> u64 {
    let mut a = [0u8; 8];
    a.copy_from_slice(&b[..8]);
    u64::from_le_bytes(a)
}

/// A SQLite varint: big-endian 7-bit groups, the ninth byte carrying 8 bits.
/// `None` when `buf` ends first.
fn read_varint(buf: &[u8]) -> Option<(u64, usize)> {
    let mut value: u64 = 0;
    for i in 0..8 {
        let byte = *buf.get(i)?;
        value = (value << 7) | u64::from(byte & 0x7f);
        if byte & 0x80 == 0 {
            return Some((value, i + 1));
        }
    }
    let byte = *buf.get(8)?;
    Some(((value << 8) | u64::from(byte), 9))
}

/// Body bytes of a record column with this serial type; `None` for the two
/// reserved types, which no valid record holds.
fn serial_body_len(serial: u64) -> Option<u64> {
    Some(match serial {
        0 | 8 | 9 => 0,
        1 => 1,
        2 => 2,
        3 => 3,
        4 => 4,
        5 => 6,
        6 | 7 => 8,
        10 | 11 => return None,
        n if n % 2 == 0 => (n - 12) / 2,
        n => (n - 13) / 2,
    })
}

/// Each column's body bytes, by ordinal, from a record's header. `None` when
/// the header does not describe exactly the bytes present.
fn record_columns(record: &[u8]) -> Option<Vec<u64>> {
    let (header_len, n) = read_varint(record)?;
    let header_len = usize::try_from(header_len).ok()?;
    if header_len < n || header_len > record.len() {
        return None;
    }
    let mut pos = n;
    let mut columns = Vec::new();
    while pos < header_len {
        let (serial, k) = read_varint(&record[pos..header_len])?;
        pos += k;
        columns.push(serial_body_len(serial)?);
    }
    let body: u64 = columns.iter().sum();
    (header_len as u64 + body == record.len() as u64).then_some(columns)
}

/// The 56-byte log header's fields this decoder needs, validated the way the
/// engine validates them. A wrong magic or version is a format change and is
/// refused; a CRC failure on an otherwise plausible header is reported as
/// such so a follower can retry a header caught mid-write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogHeader {
    pub salt: u64,
}

impl LogHeader {
    pub fn parse(buf: &[u8]) -> Result<Self, DecodeError> {
        let err = |m: String| DecodeError::Header(m);
        if buf.len() < LOG_HEADER_SIZE as usize {
            return Err(err(format!("{} bytes, need 56", buf.len())));
        }
        let magic = le_u32(&buf[0..4]);
        if magic != LOG_MAGIC {
            return Err(err(format!("magic {magic:#010x}, expected LML2")));
        }
        let version = buf[4];
        if version != LOG_VERSION_V2 && version != LOG_VERSION {
            return Err(err(format!(
                "version {version}; only LML2 versions 2 and 3 are decoded"
            )));
        }
        let flags = buf[5];
        if flags & 0b1111_1110 != 0 {
            return Err(err(format!("header flags {flags:#04x}")));
        }
        let hdr_len = u16::from_le_bytes([buf[6], buf[7]]);
        if u64::from(hdr_len) != LOG_HEADER_SIZE {
            return Err(err(format!("header length {hdr_len}")));
        }
        if buf[LOG_HDR_RESERVED_START..LOG_HDR_CRC_START]
            .iter()
            .any(|b| *b != 0)
        {
            return Err(err("reserved header bytes are not zero".into()));
        }
        let mut zeroed = [0u8; LOG_HEADER_SIZE as usize];
        zeroed.copy_from_slice(&buf[..LOG_HEADER_SIZE as usize]);
        zeroed[LOG_HDR_CRC_START..].fill(0);
        let stored = le_u32(&buf[LOG_HDR_CRC_START..]);
        if crc32c::crc32c(&zeroed) != stored {
            return Err(err("header checksum mismatch".into()));
        }
        Ok(Self {
            salt: le_u64(&buf[LOG_HDR_SALT_START..]),
        })
    }

    /// The CRC the first frame chains from.
    fn seed(&self) -> u32 {
        crc32c::crc32c(&self.salt.to_le_bytes())
    }
}

/// What a run of bytes at a frame boundary holds.
enum FrameScan {
    /// The frame is not all there yet; it ends at this many bytes from its
    /// start when that is known (the header was readable), else at least this.
    Short { need: u64 },
    /// Not a frame that chains here: a torn or stale tail, or corruption.
    Invalid { reason: String },
    /// A whole frame whose CRC chains from the seed.
    Valid { len: u64, crc: u32, op_count: u32 },
}

/// Scan one frame at the start of `buf`, chaining its CRC from `seed`.
fn scan_frame(buf: &[u8], seed: u32) -> Result<FrameScan, String> {
    let min = (TX_HEADER_SIZE + TX_TRAILER_SIZE) as u64;
    if buf.len() < TX_HEADER_SIZE {
        return Ok(FrameScan::Short { need: min });
    }
    let magic = le_u32(&buf[0..4]);
    if magic == EXT_FRAME_MAGIC {
        return Err(
            "extension frame (MVEX); only plain LML2 frames are decoded, so the log format \
             has changed under this decoder"
                .into(),
        );
    }
    if magic != FRAME_MAGIC {
        return Ok(FrameScan::Invalid {
            reason: format!("frame magic {magic:#010x}"),
        });
    }
    let payload_size = le_u64(&buf[4..12]);
    if payload_size > MAX_PLAUSIBLE_PAYLOAD {
        return Ok(FrameScan::Invalid {
            reason: format!("implausible payload size {payload_size}"),
        });
    }
    let op_count = le_u32(&buf[12..16]);
    let len = min + payload_size;
    if (buf.len() as u64) < len {
        return Ok(FrameScan::Short { need: len });
    }
    let body_end = TX_HEADER_SIZE + payload_size as usize;
    let stored = le_u32(&buf[body_end..body_end + 4]);
    let end_magic = le_u32(&buf[body_end + 4..body_end + 8]);
    if end_magic != END_MAGIC {
        return Ok(FrameScan::Invalid {
            reason: format!("end magic {end_magic:#010x}"),
        });
    }
    let crc = crc32c::crc32c_append(seed, &buf[..body_end]);
    if crc != stored {
        return Ok(FrameScan::Invalid {
            reason: "frame checksum does not chain".into(),
        });
    }
    Ok(FrameScan::Valid { len, crc, op_count })
}

/// Whether an op writes or removes its row or key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OpClass {
    Upsert,
    Delete,
}

/// One parsed op, reduced to what the tally needs.
#[derive(Debug, Clone)]
struct Op {
    id: i32,
    class: OpClass,
    /// Whether the op is on an index (its own id) rather than a table.
    index: bool,
    /// The op's whole serialized length: prefix, length varint and payload.
    bytes: u64,
    rowid: Option<i64>,
    /// Body bytes per column ordinal, for a table upsert whose record parsed.
    columns: Option<Vec<u64>>,
    /// A table upsert whose record header did not describe its bytes.
    unparsed_record: bool,
}

fn parse_ops(payload: &[u8], op_count: u32) -> Result<Vec<Op>, String> {
    let mut ops = Vec::with_capacity((op_count as usize).min(4096));
    let mut pos = 0usize;
    for n in 0..op_count {
        let buf = &payload[pos..];
        if buf.len() < 6 {
            return Err(format!("op {n} of {op_count} is cut off"));
        }
        let tag = buf[0];
        let flags = buf[1];
        let id = i32::from_le_bytes([buf[2], buf[3], buf[4], buf[5]]);
        match tag {
            OP_UPSERT_TABLE | OP_DELETE_TABLE | OP_UPSERT_INDEX | OP_DELETE_INDEX => {
                if flags & !OP_FLAG_BTREE_RESIDENT != 0 {
                    return Err(format!(
                        "op {n} flags {flags:#04x}: the portable-extension or an unknown flag"
                    ));
                }
                if id >= 0 {
                    return Err(format!("op {n} has non-negative table id {id}"));
                }
            }
            OP_UPDATE_HEADER => {
                if flags != 0 || id != DATABASE_HEADER_ID {
                    return Err(format!("op {n} UPDATE_HEADER with flags {flags} id {id}"));
                }
            }
            other => return Err(format!("op {n} has unknown tag {other}")),
        }
        let (len, vlen) =
            read_varint(&buf[6..]).ok_or_else(|| format!("op {n} length varint is cut off"))?;
        let start = 6 + vlen;
        let end = usize::try_from(len)
            .ok()
            .and_then(|l| start.checked_add(l))
            .filter(|end| *end <= buf.len())
            .ok_or_else(|| format!("op {n} payload of {len} bytes overruns the frame"))?;
        let body = &buf[start..end];
        let (rowid, columns, unparsed_record) = match tag {
            OP_UPSERT_TABLE | OP_DELETE_TABLE => {
                let (rowid, rlen) =
                    read_varint(body).ok_or_else(|| format!("op {n} rowid varint is cut off"))?;
                if tag == OP_UPSERT_TABLE {
                    let columns = record_columns(&body[rlen..]);
                    let unparsed = columns.is_none();
                    (Some(rowid as i64), columns, unparsed)
                } else {
                    (Some(rowid as i64), None, false)
                }
            }
            _ => (None, None, false),
        };
        ops.push(Op {
            id,
            class: if matches!(tag, OP_DELETE_TABLE | OP_DELETE_INDEX) {
                OpClass::Delete
            } else {
                OpClass::Upsert
            },
            index: matches!(tag, OP_UPSERT_INDEX | OP_DELETE_INDEX),
            bytes: end as u64,
            rowid,
            columns,
            unparsed_record,
        });
        pos += end;
    }
    if pos != payload.len() {
        return Err(format!(
            "{} bytes follow the last of {op_count} ops",
            payload.len() - pos
        ));
    }
    Ok(ops)
}

// ---------------------------------------------------------------------------
// Tally
// ---------------------------------------------------------------------------

/// Adds or retracts: a retracted frame is subtracted exactly as it was added.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Sign {
    Add,
    Sub,
}

fn bump(slot: &mut u64, by: u64, sign: Sign) {
    match sign {
        Sign::Add => *slot += by,
        Sign::Sub => *slot -= by,
    }
}

/// Writes and bytes for one rowid.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowTally {
    pub writes: u64,
    pub bytes: u64,
}

/// Frames and bytes for one transaction shape.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShapeTally {
    pub frames: u64,
    pub bytes: u64,
}

/// What one object id (a table, an index, or the database header) wrote.
#[derive(Debug, Clone, Default)]
pub struct ObjectTally {
    pub index: bool,
    pub upserts: u64,
    pub deletes: u64,
    pub upsert_bytes: u64,
    pub delete_bytes: u64,
    /// Body bytes per column ordinal, over table upserts whose record parsed.
    pub column_bytes: Vec<u64>,
    /// Table upserts whose record header did not describe their bytes; their
    /// bytes count toward the object but toward no column.
    pub unparsed_records: u64,
    pub rows: HashMap<i64, RowTally>,
    /// Writes (and their bytes) to rowids past [`ROWID_CAP`].
    pub rows_overflow: RowTally,
}

impl ObjectTally {
    pub fn bytes(&self) -> u64 {
        self.upsert_bytes + self.delete_bytes
    }

    /// Bytes not in any column: op prefix, rowid, record header, deletes.
    pub fn row_overhead_bytes(&self) -> u64 {
        self.bytes() - self.column_bytes.iter().sum::<u64>()
    }

    fn apply_row(&mut self, rowid: i64, row: RowTally, sign: Sign) {
        let room = self.rows.len() < ROWID_CAP;
        match (self.rows.get_mut(&rowid), sign) {
            (Some(slot), _) => {
                bump(&mut slot.writes, row.writes, sign);
                bump(&mut slot.bytes, row.bytes, sign);
                if slot.writes == 0 {
                    self.rows.remove(&rowid);
                }
            }
            (None, Sign::Add) if room => {
                self.rows.insert(rowid, row);
            }
            (None, _) => {
                bump(&mut self.rows_overflow.writes, row.writes, sign);
                bump(&mut self.rows_overflow.bytes, row.bytes, sign);
            }
        }
    }

    fn apply(&mut self, op: &Op, sign: Sign) {
        self.index = op.index;
        match op.class {
            OpClass::Upsert => {
                bump(&mut self.upserts, 1, sign);
                bump(&mut self.upsert_bytes, op.bytes, sign);
            }
            OpClass::Delete => {
                bump(&mut self.deletes, 1, sign);
                bump(&mut self.delete_bytes, op.bytes, sign);
            }
        }
        if let Some(columns) = &op.columns {
            if self.column_bytes.len() < columns.len() {
                self.column_bytes.resize(columns.len(), 0);
            }
            for (slot, bytes) in self.column_bytes.iter_mut().zip(columns) {
                bump(slot, *bytes, sign);
            }
        }
        if op.unparsed_record {
            bump(&mut self.unparsed_records, 1, sign);
        }
        if let Some(rowid) = op.rowid {
            let row = RowTally {
                writes: 1,
                bytes: op.bytes,
            };
            self.apply_row(rowid, row, sign);
        }
    }

    fn merge(&mut self, other: &ObjectTally) {
        self.index = other.index;
        self.upserts += other.upserts;
        self.deletes += other.deletes;
        self.upsert_bytes += other.upsert_bytes;
        self.delete_bytes += other.delete_bytes;
        if self.column_bytes.len() < other.column_bytes.len() {
            self.column_bytes.resize(other.column_bytes.len(), 0);
        }
        for (slot, bytes) in self.column_bytes.iter_mut().zip(&other.column_bytes) {
            *slot += bytes;
        }
        self.unparsed_records += other.unparsed_records;
        for (rowid, row) in &other.rows {
            self.apply_row(*rowid, *row, Sign::Add);
        }
        self.rows_overflow.writes += other.rows_overflow.writes;
        self.rows_overflow.bytes += other.rows_overflow.bytes;
    }
}

/// A transaction's shape: the sorted set of (object id, op class) it touched,
/// without counts. Index ids map to their owning table at attribution.
pub type ShapeKey = Vec<(i32, OpClass)>;

/// Everything decoded from one or more logs. Its parts sum exactly to the
/// bytes decoded: header + frame overhead + every object's bytes.
#[derive(Debug, Clone, Default)]
pub struct LogTally {
    pub header_bytes: u64,
    pub frames: u64,
    pub frame_overhead_bytes: u64,
    pub objects: BTreeMap<i32, ObjectTally>,
    pub shapes: HashMap<ShapeKey, ShapeTally>,
    /// Frames whose shape arrived after [`SHAPE_CAP`] shapes were tracked.
    pub shapes_overflow: ShapeTally,
    /// Newest frames counted and then found overwritten in place (an aborted
    /// commit's frame), and so subtracted again.
    pub retracted_frames: u64,
}

impl LogTally {
    pub fn object_bytes(&self) -> u64 {
        self.objects.values().map(ObjectTally::bytes).sum()
    }

    pub fn bytes_decoded(&self) -> u64 {
        self.header_bytes + self.frame_overhead_bytes + self.object_bytes()
    }

    fn apply_frame(&mut self, frame: &DecodedFrame, sign: Sign) {
        bump(&mut self.frames, 1, sign);
        bump(&mut self.frame_overhead_bytes, FRAME_OVERHEAD, sign);
        let mut shape: ShapeKey = Vec::new();
        for op in &frame.ops {
            self.objects.entry(op.id).or_default().apply(op, sign);
            shape.push((op.id, op.class));
        }
        shape.sort_unstable();
        shape.dedup();
        let slot = match (self.shapes.contains_key(&shape), sign) {
            (true, _) => self.shapes.get_mut(&shape),
            (false, Sign::Add) if self.shapes.len() < SHAPE_CAP => {
                Some(self.shapes.entry(shape.clone()).or_default())
            }
            _ => None,
        };
        let slot = slot.unwrap_or(&mut self.shapes_overflow);
        bump(&mut slot.frames, 1, sign);
        bump(&mut slot.bytes, frame.len, sign);
        if sign == Sign::Sub && slot.frames == 0 {
            self.shapes.remove(&shape);
        }
    }

    /// Fold `other` into this tally, respecting both caps.
    pub fn merge(&mut self, other: &LogTally) {
        self.header_bytes += other.header_bytes;
        self.frames += other.frames;
        self.frame_overhead_bytes += other.frame_overhead_bytes;
        self.retracted_frames += other.retracted_frames;
        for (id, object) in &other.objects {
            self.objects.entry(*id).or_default().merge(object);
        }
        for (shape, tally) in &other.shapes {
            let slot = if self.shapes.contains_key(shape) || self.shapes.len() < SHAPE_CAP {
                self.shapes.entry(shape.clone()).or_default()
            } else {
                &mut self.shapes_overflow
            };
            slot.frames += tally.frames;
            slot.bytes += tally.bytes;
        }
        self.shapes_overflow.frames += other.shapes_overflow.frames;
        self.shapes_overflow.bytes += other.shapes_overflow.bytes;
    }
}

// ---------------------------------------------------------------------------
// Decoder
// ---------------------------------------------------------------------------

struct DecodedFrame {
    len: u64,
    ops: Vec<Op>,
}

/// The newest consumed frame, kept so a later feed can tell whether it was
/// overwritten in place and retract it if so.
struct Newest {
    start: u64,
    seed: u32,
    crc: u32,
    frame: DecodedFrame,
}

/// Why a feed stopped short of the bytes it was given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Pending {
    /// Every byte fed was consumed.
    None,
    /// The next frame (or the header) is not all there; it ends at or beyond
    /// this absolute offset.
    Short { need_end: u64 },
    /// The bytes at `at` do not chain: a torn or stale tail while the writer
    /// runs, corruption if it persists.
    Invalid { at: u64, reason: String },
}

/// Incremental decoder of one log (one salt). Feed it the file's bytes from
/// [`Self::resume_offset`] onward, as much as is there; it consumes whole
/// frames whose chained CRC validates and leaves the rest for the next feed.
#[derive(Default)]
pub struct LogDecoder {
    header: Option<LogHeader>,
    consumed_end: u64,
    running_crc: u32,
    newest: Option<Newest>,
    tally: LogTally,
}

impl LogDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn header(&self) -> Option<LogHeader> {
        self.header
    }

    /// The offset just past the last consumed frame.
    pub fn consumed_end(&self) -> u64 {
        self.consumed_end
    }

    /// Where the next feed must start: the newest frame, so its bytes are
    /// re-verified, or the start of the file before the header is read.
    pub fn resume_offset(&self) -> u64 {
        self.newest
            .as_ref()
            .map_or(self.consumed_end, |newest| newest.start)
    }

    pub fn tally(&self) -> &LogTally {
        &self.tally
    }

    pub fn into_tally(self) -> LogTally {
        self.tally
    }

    /// Consume what `bytes` (the file's bytes from `at`) completes.
    pub fn feed(&mut self, bytes: &[u8], at: u64) -> Result<Pending, DecodeError> {
        let expected = self.resume_offset();
        if at != expected {
            return Err(DecodeError::Misfed {
                given: at,
                expected,
            });
        }
        let mut pos = 0usize;
        if self.header.is_none() {
            if (bytes.len() as u64) < LOG_HEADER_SIZE {
                return Ok(Pending::Short {
                    need_end: LOG_HEADER_SIZE,
                });
            }
            let header = LogHeader::parse(bytes)?;
            self.running_crc = header.seed();
            self.header = Some(header);
            self.consumed_end = LOG_HEADER_SIZE;
            self.tally.header_bytes = LOG_HEADER_SIZE;
            pos = LOG_HEADER_SIZE as usize;
        }
        if let Some(newest) = &self.newest {
            let len = newest.frame.len as usize;
            if bytes.len() < len {
                // Re-verifying the newest frame needs all of it.
                return Ok(Pending::Short {
                    need_end: newest.start + newest.frame.len,
                });
            }
            let intact = matches!(
                scan_frame(bytes, newest.seed),
                Ok(FrameScan::Valid { len: l, crc, .. }) if l == newest.frame.len && crc == newest.crc
            );
            if intact {
                pos = len;
            } else {
                let newest = self.newest.take().expect("checked above");
                self.tally.apply_frame(&newest.frame, Sign::Sub);
                self.tally.retracted_frames += 1;
                self.consumed_end = newest.start;
                self.running_crc = newest.seed;
            }
        }
        loop {
            let offset = at + pos as u64;
            if pos == bytes.len() {
                return Ok(Pending::None);
            }
            let rest = &bytes[pos..];
            let scan = scan_frame(rest, self.running_crc)
                .map_err(|reason| DecodeError::Frame { offset, reason })?;
            let (len, crc, op_count) = match scan {
                FrameScan::Short { need } => {
                    return Ok(Pending::Short {
                        need_end: offset + need,
                    })
                }
                FrameScan::Invalid { reason } => {
                    self.refuse_corrupt_middle(rest, offset)?;
                    return Ok(Pending::Invalid { at: offset, reason });
                }
                FrameScan::Valid { len, crc, op_count } => (len, crc, op_count),
            };
            let payload = &rest[TX_HEADER_SIZE..len as usize - TX_TRAILER_SIZE];
            let ops = parse_ops(payload, op_count)
                .map_err(|reason| DecodeError::Frame { offset, reason })?;
            let frame = DecodedFrame { len, ops };
            self.tally.apply_frame(&frame, Sign::Add);
            self.newest = Some(Newest {
                start: offset,
                seed: self.running_crc,
                crc,
                frame,
            });
            self.running_crc = crc;
            self.consumed_end = offset + len;
            pos += len as usize;
        }
    }

    /// A frame that fails its CRC is a tail, unless the frame after it chains
    /// from the CRC it stores: then the bytes past it were written after it
    /// in one chain, and it is a corrupt frame in the middle of the log.
    fn refuse_corrupt_middle(&self, rest: &[u8], offset: u64) -> Result<(), DecodeError> {
        if rest.len() < TX_HEADER_SIZE || le_u32(&rest[0..4]) != FRAME_MAGIC {
            return Ok(());
        }
        let len = FRAME_OVERHEAD + le_u64(&rest[4..12]);
        if len > rest.len() as u64 {
            return Ok(());
        }
        let len = len as usize;
        let stored = le_u32(&rest[len - TX_TRAILER_SIZE..]);
        if let Ok(FrameScan::Valid { .. }) = scan_frame(&rest[len..], stored) {
            return Err(DecodeError::Frame {
                offset,
                reason: "fails its checksum, but the frame after it chains from it: a corrupt \
                         frame in the middle of the log"
                    .into(),
            });
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Following a live file across folds
// ---------------------------------------------------------------------------

/// A log file read as plain bytes. Nothing here opens the database.
pub trait LogSource {
    fn byte_len(&mut self) -> std::io::Result<u64>;
    /// Fill `buf` from `offset`, returning how many bytes were read (fewer at
    /// end of file).
    fn read_at(&mut self, offset: u64, buf: &mut [u8]) -> std::io::Result<usize>;
}

impl LogSource for std::fs::File {
    fn byte_len(&mut self) -> std::io::Result<u64> {
        Ok(self.metadata()?.len())
    }

    fn read_at(&mut self, offset: u64, buf: &mut [u8]) -> std::io::Result<usize> {
        self.seek(SeekFrom::Start(offset))?;
        let mut filled = 0;
        while filled < buf.len() {
            match self.read(&mut buf[filled..])? {
                0 => break,
                n => filled += n,
            }
        }
        Ok(filled)
    }
}

impl LogSource for Vec<u8> {
    fn byte_len(&mut self) -> std::io::Result<u64> {
        Ok(self.as_slice().len() as u64)
    }

    fn read_at(&mut self, offset: u64, buf: &mut [u8]) -> std::io::Result<usize> {
        let start = (offset as usize).min(self.as_slice().len());
        let n = buf.len().min(self.as_slice().len() - start);
        buf[..n].copy_from_slice(&self[start..start + n]);
        Ok(n)
    }
}

/// Bytes read per chunk. A fold can let the log reach a gigabyte, so the
/// follower never reads more than this (or one frame, if larger) at once.
const READ_CHUNK: u64 = 8 * 1024 * 1024;
/// Polls an invalid position must persist through, with the file growing
/// past it and the salt unchanged, before it is called corruption.
const STUCK_POLLS: u32 = 8;
/// Consecutive polls a header may fail to parse before that is an error.
const HEADER_RETRIES: u32 = 8;

/// One log between two folds, as the follower saw it.
#[derive(Debug, Clone, Serialize)]
pub struct Interval {
    /// The log's salt, hex; `None` if no header was ever read.
    pub salt: Option<String>,
    /// False for the interval already running when the follower started: it
    /// holds bytes written before the window opened.
    pub opened_in_window: bool,
    /// True when a fold ended it; false for the interval still open at the end.
    pub closed_by_fold: bool,
    pub opened_ms: u64,
    pub closed_ms: u64,
    pub bytes_decoded: u64,
    /// The largest file length observed. Bytes past it, appended after the
    /// last poll and before the fold, were never seen.
    pub last_len_seen: u64,
    pub frames: u64,
    pub retracted_frames: u64,
    /// Bytes per object id in this interval.
    pub object_bytes: BTreeMap<i32, u64>,
}

struct Open {
    opened_in_window: bool,
    opened_ms: u64,
    last_len_seen: u64,
}

/// Follows a log file across folds, closing an [`Interval`] at each.
pub struct LogFollower {
    decoder: LogDecoder,
    open: Open,
    intervals: Vec<Interval>,
    total: LogTally,
    stuck: Option<(u64, u32, u64)>,
    header_failures: u32,
    header_retries: u32,
    pending: Pending,
    started: bool,
}

/// What a follow produced: each interval, and the merge of all of them.
pub struct FollowResult {
    pub intervals: Vec<Interval>,
    pub total: LogTally,
    /// Bytes past the last consumed frame of the final interval, and why.
    pub tail_bytes: u64,
    pub tail: Pending,
}

impl LogFollower {
    pub fn new(now_ms: u64) -> Self {
        Self {
            decoder: LogDecoder::new(),
            open: Open {
                opened_in_window: false,
                opened_ms: now_ms,
                last_len_seen: 0,
            },
            intervals: Vec::new(),
            total: LogTally::default(),
            stuck: None,
            header_failures: 0,
            header_retries: HEADER_RETRIES,
            pending: Pending::None,
            started: false,
        }
    }

    /// Decode a saved copy once. Nothing is still being written to a copy,
    /// so an unreadable header is an error at once rather than a retry.
    pub fn decode_copy(src: &mut impl LogSource, now_ms: u64) -> Result<FollowResult, DecodeError> {
        let mut follower = Self::new(now_ms);
        follower.header_retries = 0;
        follower.poll(src, now_ms)?;
        Ok(follower.finish(now_ms))
    }

    pub fn intervals(&self) -> &[Interval] {
        &self.intervals
    }

    fn read_salt(src: &mut impl LogSource) -> std::io::Result<Option<u64>> {
        let mut buf = [0u8; LOG_HEADER_SIZE as usize];
        let n = src.read_at(0, &mut buf)?;
        Ok(LogHeader::parse(&buf[..n]).ok().map(|h| h.salt))
    }

    fn close(&mut self, now_ms: u64, by_fold: bool) {
        let salt = self.decoder.header().map(|h| format!("{:016x}", h.salt));
        let decoder = std::mem::take(&mut self.decoder);
        let tally = decoder.into_tally();
        self.intervals.push(Interval {
            salt,
            opened_in_window: self.open.opened_in_window,
            closed_by_fold: by_fold,
            opened_ms: self.open.opened_ms,
            closed_ms: now_ms,
            bytes_decoded: tally.bytes_decoded(),
            last_len_seen: self.open.last_len_seen,
            frames: tally.frames,
            retracted_frames: tally.retracted_frames,
            object_bytes: tally
                .objects
                .iter()
                .filter(|(_, o)| o.bytes() > 0)
                .map(|(id, o)| (*id, o.bytes()))
                .collect(),
        });
        self.total.merge(&tally);
        self.open = Open {
            opened_in_window: true,
            opened_ms: now_ms,
            last_len_seen: 0,
        };
        self.stuck = None;
        self.pending = Pending::None;
    }

    /// Read whatever the file holds past the decoded offset, after closing
    /// the interval if the file was folded since the last poll.
    pub fn poll(&mut self, src: &mut impl LogSource, now_ms: u64) -> Result<(), DecodeError> {
        let io = |e: std::io::Error| DecodeError::Header(format!("reading the log: {e}"));
        let len = src.byte_len().map_err(io)?;
        if !self.started {
            self.started = true;
            // A log no longer than its header holds nothing from before.
            self.open.opened_in_window = len <= LOG_HEADER_SIZE;
        }
        if let Some(header) = self.decoder.header() {
            let folded = if len < self.decoder.consumed_end() {
                true
            } else {
                match Self::read_salt(src).map_err(io)? {
                    Some(salt) => salt != header.salt,
                    // A header caught mid-rewrite: decide next poll.
                    None => return Ok(()),
                }
            };
            if folded {
                self.close(now_ms, true);
            }
        }
        self.open.last_len_seen = self.open.last_len_seen.max(len);
        let mut need_end = 0u64;
        loop {
            let pos = self.decoder.resume_offset();
            if pos >= len {
                break;
            }
            let want = (need_end.saturating_sub(pos))
                .max(READ_CHUNK)
                .min(len - pos);
            let mut buf = vec![0u8; want as usize];
            let n = src.read_at(pos, &mut buf).map_err(io)?;
            buf.truncate(n);
            let before = self.decoder.consumed_end();
            let pending = match self.decoder.feed(&buf, pos) {
                Ok(pending) => {
                    self.header_failures = 0;
                    pending
                }
                Err(DecodeError::Header(reason)) if self.header_failures < self.header_retries => {
                    self.header_failures += 1;
                    self.pending = Pending::Invalid { at: 0, reason };
                    return Ok(());
                }
                // The salt was checked before this read, but a fold can land
                // between the two, and a new log's frames then look like a
                // corrupt middle frame of the old one. Only the same salt now
                // makes the error real.
                Err(e @ DecodeError::Frame { .. }) => {
                    return match Self::read_salt(src).map_err(io)? {
                        Some(salt) if Some(salt) == self.decoder.header().map(|h| h.salt) => Err(e),
                        Some(_) => {
                            self.close(now_ms, true);
                            Ok(())
                        }
                        // A header caught mid-rewrite is a fold in progress.
                        None => Ok(()),
                    };
                }
                Err(e) => return Err(e),
            };
            let progressed = self.decoder.consumed_end() != before;
            self.pending = pending.clone();
            match pending {
                Pending::None => {
                    let end = self.decoder.consumed_end();
                    if n as u64 != want || end >= len {
                        break;
                    }
                    // Every read restarts at the newest frame. When that frame
                    // filled the whole read (one larger than READ_CHUNK), the
                    // next read must reach past it or it would repeat forever.
                    need_end = need_end.max(end + 1);
                }
                Pending::Short { need_end: end } => {
                    if end > len || (!progressed && end <= need_end) {
                        break;
                    }
                    need_end = end;
                }
                Pending::Invalid { at, reason } => {
                    self.check_stuck(src, at, &reason, len, now_ms)?;
                    return Ok(());
                }
            }
        }
        self.stuck = None;
        Ok(())
    }

    /// An invalid position is a tail while the writer runs. It is corruption
    /// only if it outlasts [`STUCK_POLLS`] polls while the file grows past it
    /// and the header still carries the same salt (a fold followed by regrowth
    /// past the decoded offset between two polls looks the same until then).
    fn check_stuck(
        &mut self,
        src: &mut impl LogSource,
        at: u64,
        reason: &str,
        len: u64,
        now_ms: u64,
    ) -> Result<(), DecodeError> {
        let (polls, first_len) = match self.stuck {
            Some((p, polls, first_len)) if p == at => (polls + 1, first_len),
            _ => (1, len),
        };
        self.stuck = Some((at, polls, first_len));
        if polls < STUCK_POLLS || len <= first_len {
            return Ok(());
        }
        let salt = Self::read_salt(src)
            .map_err(|e| DecodeError::Header(format!("reading the log: {e}")))?;
        if salt != self.decoder.header().map(|h| h.salt) {
            self.close(now_ms, true);
            return Ok(());
        }
        Err(DecodeError::Frame {
            offset: at,
            reason: format!(
                "{reason}, and stayed so for {polls} polls while the file grew from {first_len} \
                 to {len} bytes under the same salt"
            ),
        })
    }

    /// Close the open interval and return everything followed.
    pub fn finish(mut self, now_ms: u64) -> FollowResult {
        let tail_bytes = self
            .open
            .last_len_seen
            .saturating_sub(self.decoder.consumed_end());
        let tail = self.pending.clone();
        self.close(now_ms, false);
        FollowResult {
            intervals: self.intervals,
            total: self.total,
            tail_bytes,
            tail,
        }
    }
}

// ---------------------------------------------------------------------------
// Names: resolving ids through sqlite_schema, and the attribution report
// ---------------------------------------------------------------------------

/// One `sqlite_schema` row: `(type, name, tbl_name, rootpage)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaRow(pub String, pub String, pub String, pub i64);

/// What an object id names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ObjectKind {
    Table,
    Index,
    /// The database header (`UPDATE_HEADER` ops).
    Header,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved {
    pub name: String,
    pub kind: ObjectKind,
    /// The table an index belongs to; a table's own name.
    pub owner: String,
}

/// Maps logged object ids to names the way the engine does: the id as a
/// negative root page first (an object not checkpointed yet), then `-(id)` as
/// a positive root page (`canonicalize_table_id` logs a checkpointed object as
/// `-(rootpage)`).
#[derive(Debug, Clone, Default)]
pub struct SchemaMap {
    by_root: HashMap<i64, Resolved>,
}

impl SchemaMap {
    /// Build from snapshots taken in order. A later snapshot wins a positive
    /// root page (pages are reused after a drop); a negative root page from
    /// any snapshot is kept, because those are never reused and an object
    /// created mid-window is logged under it until its first checkpoint.
    pub fn new<I: IntoIterator<Item = Vec<SchemaRow>>>(snapshots: I) -> Self {
        let mut by_root = HashMap::new();
        for rows in snapshots {
            for SchemaRow(kind, name, owner, root) in rows {
                if root == 0 {
                    continue;
                }
                let kind = if kind == "index" {
                    ObjectKind::Index
                } else {
                    ObjectKind::Table
                };
                by_root.insert(root, Resolved { name, kind, owner });
            }
        }
        Self { by_root }
    }

    pub fn resolve(&self, id: i32) -> Option<Resolved> {
        match id {
            SQLITE_SCHEMA_ID => Some(Resolved {
                name: "sqlite_schema".into(),
                kind: ObjectKind::Table,
                owner: "sqlite_schema".into(),
            }),
            DATABASE_HEADER_ID => Some(Resolved {
                name: "(database header)".into(),
                kind: ObjectKind::Header,
                owner: "(database header)".into(),
            }),
            _ => {
                let id = i64::from(id);
                self.by_root
                    .get(&id)
                    .or_else(|| self.by_root.get(&-id))
                    .cloned()
            }
        }
    }

    /// The resolved name, or `unmapped(<id>)`.
    fn label(&self, id: i32) -> Resolved {
        self.resolve(id).unwrap_or_else(|| {
            let name = format!("unmapped({id})");
            Resolved {
                owner: name.clone(),
                name,
                kind: ObjectKind::Table,
            }
        })
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ColumnBytes {
    pub ordinal: usize,
    pub bytes: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct RowBytes {
    pub rowid: i64,
    pub writes: u64,
    pub bytes: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct IndexBytes {
    pub index: String,
    pub ops: u64,
    pub bytes: u64,
}

/// One table with its indexes rolled up under it.
#[derive(Debug, Clone, Serialize)]
pub struct TableBytes {
    pub table: String,
    /// False when no id for it resolved (`unmapped(<id>)`).
    pub named: bool,
    /// Own ops' bytes plus its indexes' bytes.
    pub total_bytes: u64,
    /// Share of all bytes decoded.
    pub share: f64,
    pub bytes: u64,
    pub index_bytes: u64,
    pub upserts: u64,
    pub deletes: u64,
    pub index_ops: u64,
    /// Body bytes by column ordinal, largest first.
    pub columns: Vec<ColumnBytes>,
    pub row_overhead_bytes: u64,
    pub unparsed_records: u64,
    pub distinct_rows: u64,
    pub rows_overflow: RowTally,
    /// The most-written rowids, by bytes.
    pub top_rows: Vec<RowBytes>,
    pub indexes: Vec<IndexBytes>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ShapeBytes {
    /// `table:class` entries, sorted; index ops appear under their table.
    pub shape: Vec<String>,
    pub frames: u64,
    pub bytes: u64,
    pub share: f64,
}

/// The tally with names: what the census prints and writes.
#[derive(Debug, Clone, Serialize)]
pub struct Attribution {
    pub bytes_decoded: u64,
    pub header_bytes: u64,
    pub frame_overhead_bytes: u64,
    pub frames: u64,
    pub retracted_frames: u64,
    /// Bytes of ops on an object the schema names (the measure).
    pub named_bytes: u64,
    pub unmapped_bytes: u64,
    /// `named_bytes / bytes_decoded`.
    pub named_share: f64,
    pub tables: Vec<TableBytes>,
    pub shapes: Vec<ShapeBytes>,
    pub shapes_overflow: ShapeTally,
}

fn share(part: u64, whole: u64) -> f64 {
    if whole == 0 {
        0.0
    } else {
        part as f64 / whole as f64
    }
}

/// Name every object in `tally`, roll indexes up under their tables, and
/// merge shapes that name the same tables. Keeps `top_rows` rowids per table
/// and every shape (at most [`SHAPE_CAP`]).
pub fn attribute(tally: &LogTally, schema: &SchemaMap, top_rows: usize) -> Attribution {
    let total = tally.bytes_decoded();
    let mut named_bytes = 0;
    let mut unmapped_bytes = 0;
    let mut tables: BTreeMap<String, TableBytes> = BTreeMap::new();
    let mut rows: HashMap<String, HashMap<i64, RowTally>> = HashMap::new();
    for (id, object) in &tally.objects {
        let resolved = schema.resolve(*id);
        let named = resolved.is_some();
        let Resolved { name, kind, owner } = resolved.unwrap_or_else(|| schema.label(*id));
        if named {
            named_bytes += object.bytes();
        } else {
            unmapped_bytes += object.bytes();
        }
        let entry = tables.entry(owner.clone()).or_insert_with(|| TableBytes {
            table: owner.clone(),
            named,
            total_bytes: 0,
            share: 0.0,
            bytes: 0,
            index_bytes: 0,
            upserts: 0,
            deletes: 0,
            index_ops: 0,
            columns: Vec::new(),
            row_overhead_bytes: 0,
            unparsed_records: 0,
            distinct_rows: 0,
            rows_overflow: RowTally::default(),
            top_rows: Vec::new(),
            indexes: Vec::new(),
        });
        entry.total_bytes += object.bytes();
        if kind == ObjectKind::Index || object.index {
            entry.index_bytes += object.bytes();
            entry.index_ops += object.upserts + object.deletes;
            entry.indexes.push(IndexBytes {
                index: name,
                ops: object.upserts + object.deletes,
                bytes: object.bytes(),
            });
            continue;
        }
        // A table can be logged under two ids in one window (before and after
        // its first checkpoint), so its parts add up.
        entry.bytes += object.bytes();
        entry.upserts += object.upserts;
        entry.deletes += object.deletes;
        entry.row_overhead_bytes += object.row_overhead_bytes();
        entry.unparsed_records += object.unparsed_records;
        entry.rows_overflow.writes += object.rows_overflow.writes;
        entry.rows_overflow.bytes += object.rows_overflow.bytes;
        if entry.columns.len() < object.column_bytes.len() {
            entry.columns.extend(
                (entry.columns.len()..object.column_bytes.len())
                    .map(|ordinal| ColumnBytes { ordinal, bytes: 0 }),
            );
        }
        for (slot, bytes) in entry.columns.iter_mut().zip(&object.column_bytes) {
            slot.bytes += bytes;
        }
        let table_rows = rows.entry(owner).or_default();
        for (rowid, row) in &object.rows {
            let slot = table_rows.entry(*rowid).or_default();
            slot.writes += row.writes;
            slot.bytes += row.bytes;
        }
    }
    let mut tables: Vec<TableBytes> = tables.into_values().collect();
    for table in &mut tables {
        table.share = share(table.total_bytes, total);
        table.columns.retain(|c| c.bytes > 0);
        table.columns.sort_by_key(|c| std::cmp::Reverse(c.bytes));
        table.indexes.sort_by_key(|i| std::cmp::Reverse(i.bytes));
        if let Some(table_rows) = rows.get(&table.table) {
            table.distinct_rows = table_rows.len() as u64;
            let mut top: Vec<RowBytes> = table_rows
                .iter()
                .map(|(rowid, row)| RowBytes {
                    rowid: *rowid,
                    writes: row.writes,
                    bytes: row.bytes,
                })
                .collect();
            top.sort_by(|a, b| b.bytes.cmp(&a.bytes).then(a.rowid.cmp(&b.rowid)));
            top.truncate(top_rows);
            table.top_rows = top;
        }
    }
    tables.sort_by_key(|t| std::cmp::Reverse(t.total_bytes));

    let mut shapes: HashMap<Vec<String>, ShapeTally> = HashMap::new();
    for (key, tally) in &tally.shapes {
        let mut shape: Vec<String> = key
            .iter()
            .map(|(id, class)| {
                let class = match class {
                    OpClass::Upsert => "upsert",
                    OpClass::Delete => "delete",
                };
                format!("{}:{class}", schema.label(*id).owner)
            })
            .collect();
        shape.sort();
        shape.dedup();
        let slot = shapes.entry(shape).or_default();
        slot.frames += tally.frames;
        slot.bytes += tally.bytes;
    }
    let mut shapes: Vec<ShapeBytes> = shapes
        .into_iter()
        .map(|(shape, t)| ShapeBytes {
            shape,
            frames: t.frames,
            bytes: t.bytes,
            share: share(t.bytes, total),
        })
        .collect();
    shapes.sort_by(|a, b| b.bytes.cmp(&a.bytes).then(a.shape.cmp(&b.shape)));

    Attribution {
        bytes_decoded: total,
        header_bytes: tally.header_bytes,
        frame_overhead_bytes: tally.frame_overhead_bytes,
        frames: tally.frames,
        retracted_frames: tally.retracted_frames,
        named_bytes,
        unmapped_bytes,
        named_share: share(named_bytes, total),
        tables,
        shapes,
        shapes_overflow: tally.shapes_overflow,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // -- A test-only encoder of the format, from the layout in the module docs.

    fn varint(mut v: u64) -> Vec<u8> {
        if v > 0x00ff_ffff_ffff_ffff {
            let mut out = vec![0u8; 9];
            out[8] = v as u8;
            v >>= 8;
            for slot in out[..8].iter_mut().rev() {
                *slot = (v & 0x7f) as u8 | 0x80;
                v >>= 7;
            }
            return out;
        }
        let mut out = Vec::new();
        loop {
            out.push((v & 0x7f) as u8);
            v >>= 7;
            if v == 0 {
                break;
            }
        }
        out.reverse();
        let last = out.len() - 1;
        for byte in &mut out[..last] {
            *byte |= 0x80;
        }
        out
    }

    fn log_header(salt: u64, version: u8) -> Vec<u8> {
        let mut buf = vec![0u8; 56];
        buf[0..4].copy_from_slice(&LOG_MAGIC.to_le_bytes());
        buf[4] = version;
        buf[6..8].copy_from_slice(&56u16.to_le_bytes());
        buf[8..16].copy_from_slice(&salt.to_le_bytes());
        let crc = crc32c::crc32c(&buf);
        buf[52..56].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    /// A record of text columns.
    fn record(columns: &[&str]) -> Vec<u8> {
        let serials: Vec<u8> = columns
            .iter()
            .flat_map(|c| varint(c.len() as u64 * 2 + 13))
            .collect();
        let mut out = varint(serials.len() as u64 + 1);
        assert_eq!(out.len(), 1, "test records keep a one-byte header length");
        out.extend(serials);
        for column in columns {
            out.extend(column.as_bytes());
        }
        out
    }

    fn op(tag: u8, id: i32, payload: &[u8]) -> Vec<u8> {
        let mut out = vec![tag, 0];
        out.extend(id.to_le_bytes());
        out.extend(varint(payload.len() as u64));
        out.extend(payload);
        out
    }

    fn upsert(id: i32, rowid: u64, columns: &[&str]) -> Vec<u8> {
        let mut payload = varint(rowid);
        payload.extend(record(columns));
        op(OP_UPSERT_TABLE, id, &payload)
    }

    struct Log {
        bytes: Vec<u8>,
        crc: u32,
        /// Each frame's start offset.
        starts: Vec<usize>,
    }

    impl Log {
        fn new(salt: u64) -> Self {
            Self {
                bytes: log_header(salt, LOG_VERSION),
                crc: crc32c::crc32c(&salt.to_le_bytes()),
                starts: Vec::new(),
            }
        }

        fn frame_bytes(seed: u32, ops: &[Vec<u8>]) -> (Vec<u8>, u32) {
            let payload: Vec<u8> = ops.concat();
            let mut out = Vec::new();
            out.extend(FRAME_MAGIC.to_le_bytes());
            out.extend((payload.len() as u64).to_le_bytes());
            out.extend((ops.len() as u32).to_le_bytes());
            out.extend(7u64.to_le_bytes());
            out.extend(&payload);
            let crc = crc32c::crc32c_append(seed, &out);
            out.extend(crc.to_le_bytes());
            out.extend(END_MAGIC.to_le_bytes());
            (out, crc)
        }

        fn frame(mut self, ops: &[Vec<u8>]) -> Self {
            let (bytes, crc) = Self::frame_bytes(self.crc, ops);
            self.starts.push(self.bytes.len());
            self.bytes.extend(bytes);
            self.crc = crc;
            self
        }
    }

    fn decode_all(bytes: &[u8]) -> (LogDecoder, Pending) {
        let mut decoder = LogDecoder::new();
        let pending = decoder.feed(bytes, 0).unwrap();
        (decoder, pending)
    }

    #[test]
    fn parts_sum_to_the_bytes_and_columns_come_from_the_record() {
        let log = Log::new(1)
            .frame(&[upsert(-10, 1, &["ab", &"x".repeat(300)])])
            .frame(&[
                upsert(-10, 1, &["ab", &"y".repeat(300)]),
                op(2, -11, b"key"),
            ]);
        let (decoder, pending) = decode_all(&log.bytes);
        assert_eq!(pending, Pending::None);
        let tally = decoder.tally();
        assert_eq!(tally.bytes_decoded(), log.bytes.len() as u64);
        let table = &tally.objects[&-10];
        assert_eq!(table.upserts, 2);
        assert_eq!(table.column_bytes, vec![4, 600]);
        assert_eq!(table.rows[&1].writes, 2);
        assert!(tally.objects[&-11].index);
        assert_eq!(tally.shapes.len(), 2);
    }

    #[test]
    fn a_torn_tail_waits_for_the_rest_of_its_frame() {
        let log = Log::new(2)
            .frame(&[upsert(-10, 1, &["a"])])
            .frame(&[upsert(-10, 2, &["b"])])
            .frame(&[upsert(-10, 3, &["c"])]);
        let cut = log.bytes.len() - 5;
        let (mut decoder, pending) = decode_all(&log.bytes[..cut]);
        assert_eq!(
            pending,
            Pending::Short {
                need_end: log.bytes.len() as u64
            }
        );
        assert_eq!(decoder.tally().frames, 2);
        assert_eq!(decoder.consumed_end(), log.starts[2] as u64);

        let at = decoder.resume_offset();
        let pending = decoder.feed(&log.bytes[at as usize..], at).unwrap();
        assert_eq!(pending, Pending::None);
        assert_eq!(decoder.tally().frames, 3);
        assert_eq!(decoder.tally().retracted_frames, 0);
        assert_eq!(decoder.tally().bytes_decoded(), log.bytes.len() as u64);
    }

    #[test]
    fn an_overwritten_newest_frame_is_retracted_and_replaced() {
        let log = Log::new(3).frame(&[upsert(-10, 1, &["a"])]).frame(&[upsert(
            -20,
            9,
            &[&"aborted".repeat(20)],
        )]);
        let (mut decoder, _) = decode_all(&log.bytes);
        assert_eq!(decoder.tally().objects[&-20].upserts, 1);

        // The aborted commit's frame is overwritten at the same offset by a
        // shorter one, chained from the same seed; its stale end remains.
        let start = log.starts[1];
        let seed = decoder.newest.as_ref().unwrap().seed;
        let (replacement, _) = Log::frame_bytes(seed, &[upsert(-30, 4, &["b"])]);
        let mut bytes = log.bytes.clone();
        bytes[start..start + replacement.len()].copy_from_slice(&replacement);

        let at = decoder.resume_offset();
        assert_eq!(at, start as u64);
        let pending = decoder.feed(&bytes[start..], at).unwrap();
        assert!(matches!(pending, Pending::Invalid { .. }), "{pending:?}");
        let tally = decoder.tally();
        assert_eq!(tally.retracted_frames, 1);
        assert_eq!(tally.frames, 2);
        assert_eq!(tally.objects[&-20].bytes(), 0);
        assert!(tally.objects[&-20].rows.is_empty());
        assert_eq!(tally.objects[&-30].upserts, 1);
        assert_eq!(
            tally.bytes_decoded(),
            (start + replacement.len()) as u64,
            "the retracted frame's bytes leave the total"
        );
        assert_eq!(tally.shapes.len(), 2);
    }

    #[test]
    fn a_corrupt_middle_frame_is_an_error_naming_its_offset() {
        let log = Log::new(4)
            .frame(&[upsert(-10, 1, &["a"])])
            .frame(&[upsert(-10, 2, &["bbbb"])])
            .frame(&[upsert(-10, 3, &["c"])]);
        let mut bytes = log.bytes.clone();
        bytes[log.starts[1] + TX_HEADER_SIZE + 12] ^= 0xff;
        let err = LogDecoder::new().feed(&bytes, 0).unwrap_err();
        assert_eq!(
            err,
            DecodeError::Frame {
                offset: log.starts[1] as u64,
                reason: "fails its checksum, but the frame after it chains from it: a corrupt \
                         frame in the middle of the log"
                    .into()
            }
        );
    }

    #[test]
    fn an_unknown_tag_or_version_is_refused() {
        let log = Log::new(5)
            .frame(&[upsert(-10, 1, &["a"])])
            .frame(&[op(9, -10, b"??")]);
        let err = LogDecoder::new().feed(&log.bytes, 0).unwrap_err();
        assert!(
            matches!(&err, DecodeError::Frame { offset, reason }
                if *offset == log.starts[1] as u64 && reason.contains("unknown tag 9")),
            "{err}"
        );

        let mut v4 = log_header(5, 4);
        v4.extend(&log.bytes[56..]);
        let err = LogDecoder::new().feed(&v4, 0).unwrap_err();
        assert!(
            matches!(&err, DecodeError::Header(m) if m.contains("version 4")),
            "{err}"
        );
    }

    // A log the engine opened before its version 3 upgrade keeps its version 2
    // header until the next truncation, over the same frames.
    #[test]
    fn a_version_2_header_decodes_the_same_frames() {
        let log = Log::new(5).frame(&[upsert(-10, 1, &["a"])]);
        let mut v2 = log_header(5, LOG_VERSION_V2);
        v2.extend(&log.bytes[56..]);
        let (decoder, _) = decode_all(&v2);
        assert_eq!(decoder.tally().bytes_decoded(), v2.len() as u64);
    }

    #[test]
    fn caps_overflow_into_their_counters() {
        let ops: Vec<Vec<u8>> = (0..=ROWID_CAP as u64)
            .map(|rowid| upsert(-10, rowid, &["v"]))
            .collect();
        let mut log = Log::new(6).frame(&ops);
        for n in 0..=SHAPE_CAP as i32 {
            log = log.frame(&[upsert(-100 - n, 1, &["s"])]);
        }
        let (decoder, _) = decode_all(&log.bytes);
        let tally = decoder.tally();
        let table = &tally.objects[&-10];
        assert_eq!(table.rows.len(), ROWID_CAP);
        assert_eq!(table.rows_overflow.writes, 1);
        assert_eq!(tally.shapes.len(), SHAPE_CAP);
        assert_eq!(tally.shapes_overflow.frames, 2);
        assert_eq!(tally.bytes_decoded(), log.bytes.len() as u64);
    }

    #[test]
    fn a_new_salt_or_a_shorter_file_closes_the_interval() {
        let first = Log::new(7)
            .frame(&[upsert(-10, 1, &["a"])])
            .frame(&[upsert(-10, 2, &["b"])]);
        let mut file = first.bytes.clone();
        let mut follower = LogFollower::new(0);
        follower.poll(&mut file, 1).unwrap();

        // Folded and regrown past the decoded offset between two polls: only
        // the salt tells.
        let second = Log::new(8)
            .frame(&[upsert(-20, 1, &[&"z".repeat(200)])])
            .frame(&[upsert(-20, 2, &["c"])]);
        assert!(second.bytes.len() > first.bytes.len());
        file = second.bytes.clone();
        follower.poll(&mut file, 2).unwrap();
        assert_eq!(follower.intervals().len(), 1);

        // Folded to an empty file.
        file.clear();
        follower.poll(&mut file, 3).unwrap();
        let third = Log::new(9).frame(&[upsert(-30, 1, &["d"])]);
        file = third.bytes.clone();
        follower.poll(&mut file, 4).unwrap();

        let result = follower.finish(5);
        let intervals = &result.intervals;
        assert_eq!(intervals.len(), 3);
        assert!(!intervals[0].opened_in_window);
        assert!(intervals[0].closed_by_fold && intervals[1].closed_by_fold);
        assert!(intervals[1].opened_in_window && intervals[2].opened_in_window);
        assert!(!intervals[2].closed_by_fold);
        assert_eq!(intervals[0].salt.as_deref(), Some("0000000000000007"));
        assert_eq!(intervals[0].bytes_decoded, first.bytes.len() as u64);
        assert_eq!(intervals[1].bytes_decoded, second.bytes.len() as u64);
        assert_eq!(intervals[2].bytes_decoded, third.bytes.len() as u64);
        assert_eq!(
            result.total.bytes_decoded(),
            (first.bytes.len() + second.bytes.len() + third.bytes.len()) as u64
        );
        assert_eq!(result.tail_bytes, 0);
    }

    #[test]
    fn a_newest_frame_larger_than_a_read_chunk_does_not_stall_the_follower() {
        let big = "b".repeat(READ_CHUNK as usize + 1024 * 1024);
        let log = Log::new(11).frame(&[upsert(-10, 1, &[&big])]);
        let mut file = log.bytes.clone();
        let mut follower = LogFollower::new(0);
        follower.poll(&mut file, 1).unwrap();

        let more = Log {
            bytes: Vec::new(),
            crc: log.crc,
            starts: Vec::new(),
        }
        .frame(&[upsert(-10, 2, &["small"])]);
        file.extend(&more.bytes);
        follower.poll(&mut file, 2).unwrap();

        let result = follower.finish(3);
        assert_eq!(result.total.frames, 2);
        assert_eq!(result.total.bytes_decoded(), file.len() as u64);
    }

    /// Answers the first `old_reads` reads from `old` and the rest from `new`,
    /// whose (longer) length it reports throughout: a fold and regrowth
    /// landing between a poll's salt check and its data read.
    struct FoldsMidPoll {
        old: Vec<u8>,
        new: Vec<u8>,
        reads: usize,
        old_reads: usize,
    }

    impl LogSource for FoldsMidPoll {
        fn byte_len(&mut self) -> std::io::Result<u64> {
            Ok(self.new.len() as u64)
        }

        fn read_at(&mut self, offset: u64, buf: &mut [u8]) -> std::io::Result<usize> {
            self.reads += 1;
            if self.reads <= self.old_reads {
                self.old.read_at(offset, buf)
            } else {
                self.new.read_at(offset, buf)
            }
        }
    }

    #[test]
    fn a_fold_between_the_salt_check_and_the_read_is_not_corruption() {
        let old = Log::new(12).frame(&[]);
        let new = Log::new(13)
            .frame(&[upsert(-10, 1, &["a"])])
            .frame(&[upsert(-10, 2, &["b"])])
            .frame(&[upsert(-10, 3, &["c"])]);
        // Poll one reads the old log; poll two checks the old salt, then reads
        // the new log's frames where the old ones were.
        let mut src = FoldsMidPoll {
            old: old.bytes.clone(),
            new: new.bytes.clone(),
            reads: 0,
            old_reads: 2,
        };
        let mut follower = LogFollower::new(0);
        follower.poll(&mut src, 1).unwrap();
        follower.poll(&mut src, 2).unwrap();
        assert_eq!(follower.intervals().len(), 1);
        assert!(follower.intervals()[0].closed_by_fold);
        follower.poll(&mut src, 3).unwrap();
        let result = follower.finish(4);
        assert_eq!(result.intervals[1].bytes_decoded, new.bytes.len() as u64);
    }

    #[test]
    fn a_saved_copy_with_an_unknown_version_is_refused() {
        let mut copy = log_header(14, 4);
        copy.extend(&Log::new(14).frame(&[upsert(-10, 1, &["a"])]).bytes[56..]);
        let err = LogFollower::decode_copy(&mut copy, 0).err();
        assert!(
            matches!(&err, Some(DecodeError::Header(m)) if m.contains("version 4")),
            "{err:?}"
        );
    }

    #[test]
    fn an_invalid_position_that_outlasts_growth_is_an_error() {
        let log = Log::new(10).frame(&[upsert(-10, 1, &["a"])]);
        let mut file = log.bytes.clone();
        file.extend([0xEEu8; 64]);
        let at = log.bytes.len() as u64;
        let mut follower = LogFollower::new(0);
        let mut outcome = Ok(());
        for poll in 0..STUCK_POLLS as u64 {
            outcome = follower.poll(&mut file, poll);
            file.extend([0xEEu8; 64]);
        }
        assert!(
            matches!(&outcome, Err(DecodeError::Frame { offset, .. }) if *offset == at),
            "{outcome:?}"
        );
    }

    // -- The acceptance test: a real database's sidecar, decoded and named.

    async fn schema_rows(db: &crate::storage::LocalDb) -> Vec<SchemaRow> {
        let conn = db.connect().await.unwrap();
        let mut rows = conn
            .query(
                "SELECT type, name, tbl_name, rootpage FROM sqlite_schema",
                (),
            )
            .await
            .unwrap();
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            let text = |i| match row.get_value(i).unwrap() {
                turso::Value::Text(t) => t,
                other => panic!("expected text, got {other:?}"),
            };
            let root = match row.get_value(3).unwrap() {
                turso::Value::Integer(i) => i,
                _ => 0,
            };
            out.push(SchemaRow(text(0), text(1), text(2), root));
        }
        out
    }

    #[tokio::test]
    async fn attributes_a_real_sidecar_to_the_tables_that_wrote_it() {
        use crate::storage::DrainBudget;
        use std::time::Duration;

        let db = crate::storage::migrated_test_db("log-census.db").await;
        db.execute(
            "CREATE TABLE census_wide(id INTEGER PRIMARY KEY, counter INTEGER, payload TEXT)",
            (),
        )
        .await
        .unwrap();
        let fold = db
            .checkpoint(
                4,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_secs(5)),
            )
            .await
            .unwrap();
        assert!(fold.succeeded(), "{fold}");
        assert!(db.logical_log_bytes() <= LOG_HEADER_SIZE, "{fold}");

        // Created after the fold: logged under its negative root page.
        db.execute(
            "CREATE TABLE census_narrow(id INTEGER PRIMARY KEY, v TEXT)",
            (),
        )
        .await
        .unwrap();
        db.execute("CREATE INDEX census_narrow_v ON census_narrow(v)", ())
            .await
            .unwrap();
        let schema_writes_end = db.logical_log_bytes();

        const PAYLOAD: u64 = 64 * 1024;
        db.execute(
            "INSERT INTO census_wide(id, counter, payload) VALUES (?1, 0, ?2)",
            (1i64, "w".repeat(PAYLOAD as usize)),
        )
        .await
        .unwrap();
        for _ in 0..50 {
            db.execute("UPDATE census_wide SET counter = counter + 1", ())
                .await
                .unwrap();
        }
        for i in 0..200i64 {
            db.execute(
                "INSERT INTO census_narrow(id, v) VALUES (?1, ?2)",
                (i + 1, format!("{i:0>100}")),
            )
            .await
            .unwrap();
        }

        let bytes = std::fs::read(db.logical_log_path()).unwrap();
        let schema = SchemaMap::new([schema_rows(&db).await]);
        assert!(
            schema_rows(&db)
                .await
                .iter()
                .any(|r| r.1 == "census_narrow" && r.3 < 0),
            "census_narrow should not be checkpointed yet, so its root page is negative"
        );

        let mut decoder = LogDecoder::new();
        assert_eq!(decoder.feed(&bytes, 0).unwrap(), Pending::None);
        let tally = decoder.into_tally();
        assert_eq!(
            tally.bytes_decoded(),
            bytes.len() as u64,
            "nothing is left over"
        );
        let report = attribute(&tally, &schema, 5);
        assert_eq!(
            report.named_bytes + report.frame_overhead_bytes + report.header_bytes,
            bytes.len() as u64
        );
        assert_eq!(report.unmapped_bytes, 0, "{:#?}", report.tables);

        let table = |name: &str| {
            report
                .tables
                .iter()
                .find(|t| t.table == name)
                .unwrap_or_else(|| panic!("{name} missing from {:#?}", report.tables))
        };
        let wide = table("census_wide");
        // 51 whole rows: the insert and each update. A row's encoding adds
        // tens of bytes to its payload, well inside 2%.
        assert!(wide.bytes >= 51 * PAYLOAD, "{wide:#?}");
        assert!(wide.bytes <= 51 * PAYLOAD * 102 / 100, "{wide:#?}");
        // The engine logs an UPDATE as a delete of the old version plus the
        // whole new row, so each update is two writes to the rowid.
        assert_eq!((wide.upserts, wide.deletes), (51, 50), "{wide:#?}");
        assert_eq!(wide.distinct_rows, 1);
        assert_eq!((wide.top_rows[0].rowid, wide.top_rows[0].writes), (1, 101));
        assert_eq!(wide.columns[0].ordinal, 2, "payload is the third column");
        assert!(wide.columns[0].bytes * 100 >= wide.bytes * 99, "{wide:#?}");

        let narrow = table("census_narrow");
        assert_eq!(narrow.upserts, 200);
        assert_eq!(narrow.index_ops, 200);
        assert!(narrow.index_bytes > 200 * 100, "{narrow:#?}");
        assert_eq!(narrow.indexes[0].index, "census_narrow_v");
        assert_eq!(narrow.total_bytes, narrow.bytes + narrow.index_bytes);

        let growth = bytes.len() as u64 - schema_writes_end;
        assert!(
            (wide.total_bytes + narrow.total_bytes) * 100 >= growth * 98,
            "the two tables hold {} of {growth} bytes of growth: {:#?}",
            wide.total_bytes + narrow.total_bytes,
            report.tables
        );

        let shape = |s: &[&str]| {
            report
                .shapes
                .iter()
                .find(|x| x.shape == s)
                .map(|x| x.frames)
        };
        assert_eq!(
            shape(&["census_wide:upsert"]),
            Some(1),
            "{:#?}",
            report.shapes
        );
        assert_eq!(
            shape(&["census_wide:delete", "census_wide:upsert"]),
            Some(50),
            "{:#?}",
            report.shapes
        );
        assert_eq!(
            shape(&["census_narrow:upsert"]),
            Some(200),
            "{:#?}",
            report.shapes
        );
    }
}
