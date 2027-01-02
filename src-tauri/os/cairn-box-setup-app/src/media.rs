use std::io::{self, Cursor, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};

use cairn_box_setup::seed::Seed;
use zeroize::Zeroizing;

use crate::iso::VerifiedIso;
use crate::volume::{self, VolumeError};

const CHUNK: usize = 4 * 1024 * 1024;
// WHY: a raw disk refuses a write that isn't a whole number of its blocks, and 4096 covers every common size.
const BLOCK: usize = 4096;

#[derive(Debug, thiserror::Error)]
pub enum MediaError {
    #[error(transparent)]
    Volume(#[from] VolumeError),
    #[error("Writing stopped: {0}")]
    Io(#[from] io::Error),
    #[error("What was read back is not what was written")]
    Differs,
    #[error("Cancelled")]
    Cancelled,
}

enum Base {
    Installer(VerifiedIso),
    Blank(Vec<u8>),
}

// WHY: the base is never changed. The seed partition lies over it, so every byte outside that partition can be compared with what was verified.
pub struct Media {
    base: Base,
    at: Range<u64>,
    volume: Zeroizing<Vec<u8>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    Writing,
    Checking,
}

impl Media {
    pub fn installer(iso: VerifiedIso, seed: &Seed) -> Result<Self, MediaError> {
        let length = iso.bytes().len() as u64;
        let at = volume::find(&mut Cursor::new(iso.bytes()), length)?;
        Self::with(Base::Installer(iso), at, seed)
    }

    pub fn seed_only(seed: &Seed) -> Result<Self, MediaError> {
        let (disk, at) = volume::blank()?;
        Self::with(Base::Blank(disk), at, seed)
    }

    fn with(base: Base, at: Range<u64>, seed: &Seed) -> Result<Self, MediaError> {
        let mut media = Self {
            base,
            volume: Zeroizing::new(Vec::new()),
            at,
        };
        let range = media.at.start as usize..media.at.end as usize;
        media.volume = Zeroizing::new(media.base()[range].to_vec());
        volume::put(&mut media.volume, seed)?;
        Ok(media)
    }

    fn base(&self) -> &[u8] {
        match &self.base {
            Base::Installer(iso) => iso.bytes(),
            Base::Blank(disk) => disk,
        }
    }

    pub fn length(&self) -> u64 {
        self.base().len() as u64
    }

    fn fill(&self, from: usize, chunk: &mut [u8]) {
        let base = self.base();
        let end = (from + chunk.len()).min(base.len());
        chunk.fill(0);
        chunk[..end - from].copy_from_slice(&base[from..end]);
        let (start, stop) = (self.at.start as usize, self.at.end as usize);
        let (first, last) = (from.max(start), end.min(stop));
        if first < last {
            chunk[first - from..last - from]
                .copy_from_slice(&self.volume[first - start..last - start]);
        }
    }

    pub fn write(
        &self,
        target: &mut (impl Read + Write + Seek),
        whole_blocks: bool,
        cancelled: &AtomicBool,
        mut progress: impl FnMut(Step, u64, u64),
    ) -> Result<(), MediaError> {
        let length = self.base().len();
        let padded = if whole_blocks {
            length.next_multiple_of(BLOCK)
        } else {
            length
        };
        let mut wanted = Zeroizing::new(vec![0; CHUNK]);
        let mut found = Zeroizing::new(vec![0; CHUNK]);
        for step in [Step::Writing, Step::Checking] {
            target.seek(SeekFrom::Start(0))?;
            let mut from = 0;
            while from < padded {
                if cancelled.load(Ordering::SeqCst) {
                    return Err(MediaError::Cancelled);
                }
                let size = CHUNK.min(padded - from);
                let wanted = &mut wanted[..size];
                self.fill(from.min(length), wanted);
                match step {
                    Step::Writing => target.write_all(wanted)?,
                    Step::Checking => {
                        let found = &mut found[..size];
                        target.read_exact(found)?;
                        if found != wanted {
                            return Err(MediaError::Differs);
                        }
                    }
                }
                from += size;
                progress(step, from.min(length) as u64, length as u64);
            }
            target.flush()?;
        }
        let mut volume = Zeroizing::new(vec![0; self.volume.len()]);
        target.seek(SeekFrom::Start(self.at.start))?;
        target.read_exact(&mut volume)?;
        volume::get(&mut volume)?;
        Ok(())
    }
}

pub fn read_seed(disk: &mut (impl Read + Seek), length: u64) -> Result<Seed, MediaError> {
    let at = volume::find(disk, length)?;
    let mut volume = Zeroizing::new(vec![0; (at.end - at.start) as usize]);
    disk.seek(SeekFrom::Start(at.start))?;
    disk.read_exact(&mut volume)?;
    Ok(volume::get(&mut volume)?)
}

pub fn erase_seed(disk: &mut (impl Read + Write + Seek), length: u64) -> Result<(), MediaError> {
    let at = volume::find(disk, length)?;
    let zeros = vec![0; CHUNK];
    disk.seek(SeekFrom::Start(at.start))?;
    let mut left = (at.end - at.start) as usize;
    while left > 0 {
        let size = left.min(CHUNK);
        disk.write_all(&zeros[..size])?;
        left -= size;
    }
    disk.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::volume::tests::{installer, seed, TOKEN};

    fn token_places(bytes: &[u8]) -> Vec<usize> {
        let token = hex::encode(TOKEN);
        bytes
            .windows(token.len())
            .enumerate()
            .filter(|(_, window)| *window == token.as_bytes())
            .map(|(at, _)| at)
            .collect()
    }

    fn written(media: &Media, whole_blocks: bool) -> Vec<u8> {
        let mut target = Cursor::new(Vec::new());
        media
            .write(
                &mut target,
                whole_blocks,
                &AtomicBool::new(false),
                |_, _, _| {},
            )
            .unwrap();
        target.into_inner()
    }

    #[test]
    fn the_installer_is_unchanged_outside_the_seed_partition() {
        let (base, ranges) = installer(1);
        let media = Media::installer(VerifiedIso::unsigned(base.clone()), &seed()).unwrap();
        let wrote = written(&media, false);
        assert_eq!(wrote.len(), base.len());
        let (start, end) = (ranges[0].start as usize, ranges[0].end as usize);
        assert!(wrote[..start] == base[..start] && wrote[end..] == base[end..]);
        let places = token_places(&wrote);
        assert_eq!(places.len(), 1);
        assert!((start..end).contains(&places[0]));
    }

    #[test]
    fn seed_only_media_carries_the_seed_and_fills_whole_blocks_on_a_disk() {
        let media = Media::seed_only(&seed()).unwrap();
        let wrote = written(&media, true);
        assert_eq!(wrote.len() % BLOCK, 0);
        assert_eq!(token_places(&wrote).len(), 1);
    }

    struct Corrupting {
        disk: Cursor<Vec<u8>>,
        at: usize,
        wrote: usize,
    }

    impl Write for Corrupting {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.wrote += bytes.len();
            self.disk.write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            if let Some(byte) = self.disk.get_mut().get_mut(self.at) {
                *byte ^= 1;
            }
            Ok(())
        }
    }

    impl Read for Corrupting {
        fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
            self.disk.read(bytes)
        }
    }

    impl Seek for Corrupting {
        fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
            self.disk.seek(to)
        }
    }

    #[test]
    fn one_changed_byte_anywhere_fails_the_read_back() {
        let (base, ranges) = installer(1);
        let last = base.len() - 1;
        let media = Media::installer(VerifiedIso::unsigned(base), &seed()).unwrap();
        for at in [0, ranges[0].start as usize + 600, last] {
            let mut target = Corrupting {
                disk: Cursor::new(Vec::new()),
                at,
                wrote: 0,
            };
            let result = media.write(&mut target, false, &AtomicBool::new(false), |_, _, _| {});
            assert!(matches!(result, Err(MediaError::Differs)), "{at}");
        }
    }

    #[test]
    fn cancelling_stops_the_write() {
        let media = Media::seed_only(&seed()).unwrap();
        let cancelled = AtomicBool::new(false);
        let mut target = Corrupting {
            disk: Cursor::new(Vec::new()),
            at: usize::MAX,
            wrote: 0,
        };
        let result = media.write(&mut target, false, &cancelled, |_, _, _| {
            cancelled.store(true, Ordering::SeqCst)
        });
        assert!(matches!(result, Err(MediaError::Cancelled)));
        assert_eq!(target.wrote, CHUNK);
    }

    #[test]
    fn erasing_a_used_stick_leaves_no_token() {
        let media = Media::seed_only(&seed()).unwrap();
        let mut disk = Cursor::new(written(&media, true));
        let length = disk.get_ref().len() as u64;
        erase_seed(&mut disk, length).unwrap();
        assert!(token_places(disk.get_ref()).is_empty());
        assert!(erase_seed(&mut disk, length).is_err());
    }
}
