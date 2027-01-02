use std::io::{self, Cursor, Read, Seek, SeekFrom, Write};
use std::ops::Range;

use cairn_box_setup::seed::{Seed, SeedError, FILE_NAME, MAX_SEED_BYTES, VOLUME_LABEL};
use fatfs::{FatType, FileSystem, FormatVolumeOptions, FsOptions};
use zeroize::Zeroizing;

const SECTOR: u64 = 512;
const ALIGNED: u64 = 4096;
const START: u64 = 1024 * 1024;
const VOLUME_BYTES: u64 = 36 * 1024 * 1024;
const LARGEST_VOLUME: u64 = 256 * 1024 * 1024;
const MBR_FAT32: u8 = 0x0c;
const MBR_GPT: u8 = 0xee;

#[derive(Debug, thiserror::Error)]
pub enum VolumeError {
    #[error("There is no {VOLUME_LABEL} partition")]
    Missing,
    #[error("There is more than one {VOLUME_LABEL} partition")]
    Several,
    #[error("The {VOLUME_LABEL} partition isn't empty")]
    NotEmpty,
    #[error("The {VOLUME_LABEL} partition doesn't hold exactly one setup file")]
    Contents,
    #[error(transparent)]
    Seed(#[from] SeedError),
    #[error("The {VOLUME_LABEL} partition can't be read or written: {0}")]
    Io(#[from] io::Error),
}

fn number<const N: usize>(bytes: &[u8], at: usize) -> u64 {
    let mut wide = [0; 8];
    if let Some(found) = bytes.get(at..at + N) {
        wide[..N].copy_from_slice(found);
    }
    u64::from_le_bytes(wide)
}

// WHY: a raw disk accepts only whole blocks at block boundaries.
fn read_at(disk: &mut (impl Read + Seek), at: u64, length: usize) -> io::Result<Vec<u8>> {
    let from = at - at % ALIGNED;
    let skip = (at - from) as usize;
    let mut bytes = vec![0; (skip + length).next_multiple_of(ALIGNED as usize)];
    disk.seek(SeekFrom::Start(from))?;
    disk.read_exact(&mut bytes)?;
    bytes.drain(..skip);
    bytes.truncate(length);
    Ok(bytes)
}

fn partitions(disk: &mut (impl Read + Seek)) -> Result<Vec<Range<u64>>, VolumeError> {
    let first = read_at(disk, 0, 2 * SECTOR as usize)?;
    if first[510..512] != [0x55, 0xaa] {
        return Err(VolumeError::Missing);
    }
    let entries: Vec<_> = (0..4).map(|index| 446 + index * 16).collect();
    let header = &first[SECTOR as usize..];
    let gpt = header.starts_with(b"EFI PART")
        && entries
            .iter()
            .any(|entry| first[entry + 4] == MBR_GPT || first[entry + 4] != 0);
    let range = |first: u64, sectors: u64| {
        let start = first.checked_mul(SECTOR)?;
        let end = start.checked_add(sectors.checked_mul(SECTOR)?)?;
        (start < end).then_some(start..end)
    };
    if gpt {
        let (at, count, size) = (
            number::<8>(header, 72),
            number::<4>(header, 80),
            number::<4>(header, 84),
        );
        if count > 256 || size != 128 {
            return Err(VolumeError::Missing);
        }
        let at = at.checked_mul(SECTOR).ok_or(VolumeError::Missing)?;
        let table = read_at(disk, at, (count * size) as usize)?;
        return Ok(table
            .as_chunks::<128>()
            .0
            .iter()
            .filter(|entry| entry[..16] != [0; 16])
            .filter_map(|entry| {
                let (start, last) = (number::<8>(entry, 32), number::<8>(entry, 40));
                range(start, last.checked_sub(start)?.checked_add(1)?)
            })
            .collect());
    }
    Ok(entries
        .into_iter()
        .filter_map(|entry| {
            range(
                number::<4>(&first, entry + 8),
                number::<4>(&first, entry + 12),
            )
        })
        .collect())
}

pub fn find(disk: &mut (impl Read + Seek), length: u64) -> Result<Range<u64>, VolumeError> {
    let mut label = [b' '; 11];
    label[..VOLUME_LABEL.len()].copy_from_slice(VOLUME_LABEL.as_bytes());
    let mut found = None;
    for range in partitions(disk)? {
        if range.end > length || range.end - range.start > LARGEST_VOLUME {
            continue;
        }
        let boot = read_at(disk, range.start, SECTOR as usize)?;
        if boot[71..82] == label && boot[82..87] == *b"FAT32" {
            if found.is_some() {
                return Err(VolumeError::Several);
            }
            found = Some(range);
        }
    }
    found.ok_or(VolumeError::Missing)
}

fn open(volume: &mut [u8]) -> io::Result<FileSystem<Cursor<&mut [u8]>>> {
    FileSystem::new(Cursor::new(volume), FsOptions::new())
}

pub fn put(volume: &mut [u8], seed: &Seed) -> Result<(), VolumeError> {
    let file = seed.to_file()?;
    {
        let system = open(volume)?;
        let root = system.root_dir();
        if root.iter().next().is_some() {
            return Err(VolumeError::NotEmpty);
        }
        let mut stored = root.create_file(FILE_NAME)?;
        stored.write_all(&file)?;
        stored.flush()?;
    }
    get(volume).map(drop)
}

pub fn get(volume: &mut [u8]) -> Result<Seed, VolumeError> {
    let system = open(volume)?;
    let root = system.root_dir();
    let mut entries = root.iter();
    let entry = entries.next().ok_or(VolumeError::Contents)??;
    if entries.next().is_some()
        || !entry.is_file()
        || entry.short_file_name_as_bytes() != FILE_NAME.as_bytes()
    {
        return Err(VolumeError::Contents);
    }
    if entry.len() > MAX_SEED_BYTES as u64 {
        return Err(SeedError::TooLarge.into());
    }
    let mut file = Zeroizing::new(vec![0; entry.len() as usize]);
    entry.to_file().read_exact(&mut file)?;
    Ok(Seed::from_file(&file)?)
}

// WHY: this is the same FAT32 partition the installer carries, alone on a small disk, so a box reads both the same way.
pub fn blank() -> Result<(Vec<u8>, Range<u64>), VolumeError> {
    let range = START..START + VOLUME_BYTES;
    let mut disk = vec![0; range.end as usize];
    let mut label = [b' '; 11];
    label[..VOLUME_LABEL.len()].copy_from_slice(VOLUME_LABEL.as_bytes());
    fatfs::format_volume(
        Cursor::new(&mut disk[range.start as usize..]),
        FormatVolumeOptions::new()
            .fat_type(FatType::Fat32)
            .bytes_per_cluster(SECTOR as u32)
            .volume_label(label),
    )?;
    let entry = &mut disk[446..462];
    entry[1..4].copy_from_slice(&[0xfe, 0xff, 0xff]);
    entry[4] = MBR_FAT32;
    entry[5..8].copy_from_slice(&[0xfe, 0xff, 0xff]);
    entry[8..12].copy_from_slice(&((START / SECTOR) as u32).to_le_bytes());
    entry[12..16].copy_from_slice(&((VOLUME_BYTES / SECTOR) as u32).to_le_bytes());
    disk[510..512].copy_from_slice(&[0x55, 0xaa]);
    Ok((disk, range))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use cairn_box_setup::StickToken;

    pub(crate) const TOKEN: [u8; 32] = [0x5a; 32];

    pub(crate) fn seed() -> Seed {
        Seed {
            setup_id: "bxs_0123456789abcdef0123456789abcdef".into(),
            stick_id: "stk_1".into(),
            token: StickToken::new(TOKEN),
            installation_id: "installation".into(),
            orchestrator_pins: vec![[1; 32]],
            approval_keys_digest: [3; 32],
            expires_at_ms: 1_800_000_000_000,
        }
    }

    pub(crate) fn installer(volumes: u64) -> (Vec<u8>, Vec<Range<u64>>) {
        let (small, at) = blank().unwrap();
        let volume = &small[at.start as usize..at.end as usize];
        let first = 3 * START;
        let mut disk = vec![0xc3; (first + volumes * VOLUME_BYTES + START) as usize];
        disk[..64 * 1024].fill(0);
        disk[450] = MBR_GPT;
        disk[510..512].copy_from_slice(&[0x55, 0xaa]);
        let header = &mut disk[512..1024];
        header[..8].copy_from_slice(b"EFI PART");
        header[72..80].copy_from_slice(&2u64.to_le_bytes());
        header[80..84].copy_from_slice(&128u32.to_le_bytes());
        header[84..88].copy_from_slice(&128u32.to_le_bytes());
        let mut ranges = Vec::new();
        let mut add = |index: usize, range: Range<u64>| {
            let entry = &mut disk[1024 + index * 128..][..128];
            entry[..16].fill(1);
            entry[32..40].copy_from_slice(&(range.start / SECTOR).to_le_bytes());
            entry[40..48].copy_from_slice(&(range.end / SECTOR - 1).to_le_bytes());
        };
        add(0, START..2 * START);
        for index in 0..volumes {
            let start = first + index * VOLUME_BYTES;
            add(1 + index as usize, start..start + VOLUME_BYTES);
            ranges.push(start..start + VOLUME_BYTES);
        }
        for range in &ranges {
            disk[range.start as usize..range.end as usize].copy_from_slice(volume);
        }
        (disk, ranges)
    }

    fn located(disk: &[u8]) -> Result<Range<u64>, VolumeError> {
        find(&mut Cursor::new(disk), disk.len() as u64)
    }

    #[test]
    fn the_seed_partition_is_found_on_both_kinds_of_media() {
        let (small, at) = blank().unwrap();
        assert_eq!(located(&small).unwrap(), at);
        let (large, ranges) = installer(1);
        assert_eq!(located(&large).unwrap(), ranges[0]);
    }

    #[test]
    fn no_partition_or_more_than_one_is_refused() {
        let (none, _) = installer(0);
        assert!(matches!(located(&none), Err(VolumeError::Missing)));
        let (two, _) = installer(2);
        assert!(matches!(located(&two), Err(VolumeError::Several)));
        assert!(matches!(located(&vec![0; 8192]), Err(VolumeError::Missing)));
        let (mut past, _) = installer(1);
        past.truncate(past.len() - VOLUME_BYTES as usize);
        assert!(located(&past).is_err());
    }

    #[test]
    fn one_seed_is_written_into_an_empty_partition_and_read_back() {
        let (mut disk, at) = blank().unwrap();
        let volume = &mut disk[at.start as usize..at.end as usize];
        assert!(matches!(get(volume), Err(VolumeError::Contents)));
        put(volume, &seed()).unwrap();
        assert!(get(volume).unwrap().token.as_bytes() == &TOKEN);
        assert!(matches!(put(volume, &seed()), Err(VolumeError::NotEmpty)));
        open(volume)
            .unwrap()
            .root_dir()
            .create_file("RUN.SH")
            .unwrap();
        assert!(matches!(get(volume), Err(VolumeError::Contents)));
    }
}
