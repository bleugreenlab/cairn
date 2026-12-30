use std::io::{self, BufRead, Read};

use gix_features::zlib::{stream::inflate, Decompress};
use gix_hash::{Hasher, Kind as HashKind, ObjectId};

const HASH_KIND: HashKind = HashKind::Sha1;
const HASH_LEN: u64 = 20;
const BUFFER: usize = 64 * 1024;

pub fn matches_named_checksum(
    objects_path: &str,
    size: u64,
    reader: &mut impl BufRead,
) -> io::Result<bool> {
    let matches = match objects_path.split_once('/') {
        Some(("pack", file)) => match pack_identity(file) {
            Some((pack, tail)) => matches_pack(&pack, tail, size, reader),
            None => Ok(false),
        },
        Some((fanout, rest)) => match ObjectId::from_hex(format!("{fanout}{rest}").as_bytes()) {
            Ok(name) => inflates_to(&name, reader),
            Err(_) => Ok(false),
        },
        None => Ok(false),
    }?;
    let unchecked = io::copy(reader, &mut io::sink())?;
    Ok(matches && unchecked == 0)
}

fn finish(hasher: Hasher) -> io::Result<ObjectId> {
    hasher.try_finalize().map_err(io::Error::other)
}

// WHY: a trailer proves only that a file is whole. The checksum of the pack it belongs to
// is in its name, and is a pack's trailer or the hash before an index's own trailer. Packs
// from old Git versions are named for their object list instead, so they never match.
fn pack_identity(file: &str) -> Option<(ObjectId, u64)> {
    let (stem, extension) = file.rsplit_once('.')?;
    let (_, name) = stem.rsplit_once('-')?;
    let tail = match extension {
        "pack" => HASH_LEN,
        "idx" | "rev" => 2 * HASH_LEN,
        _ => return None,
    };
    Some((ObjectId::from_hex(name.as_bytes()).ok()?, tail))
}

fn matches_pack(
    pack: &ObjectId,
    tail: u64,
    size: u64,
    reader: &mut impl BufRead,
) -> io::Result<bool> {
    let Some(body) = size.checked_sub(tail) else {
        return Ok(false);
    };
    let mut hasher = gix_hash::hasher(HASH_KIND);
    let mut buffer = vec![0u8; BUFFER];
    let mut body = reader.by_ref().take(body);
    loop {
        let read = body.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    let mut tail = vec![0u8; tail as usize];
    match reader.read_exact(&mut tail) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(false),
        Err(error) => return Err(error),
    }
    let (hashed, trailer) = tail.split_at(tail.len() - HASH_LEN as usize);
    hasher.update(hashed);
    Ok(tail.starts_with(pack.as_bytes()) && finish(hasher)?.as_bytes() == trailer)
}

fn inflates_to(name: &ObjectId, reader: &mut impl BufRead) -> io::Result<bool> {
    let mut hasher = gix_hash::hasher(HASH_KIND);
    let mut state = Decompress::new();
    let mut buffer = vec![0u8; BUFFER];
    loop {
        match inflate::read(reader, &mut state, &mut buffer) {
            Ok(0) => break,
            Ok(read) => hasher.update(&buffer[..read]),
            Err(error) if error.kind() == io::ErrorKind::InvalidInput => return Ok(false),
            Err(error) => return Err(error),
        }
    }
    Ok(finish(hasher)? == *name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::{commit_all, git, init_repo, write_file};

    fn matches(path: &str, bytes: &[u8]) -> bool {
        let mut reader = io::BufReader::with_capacity(512, bytes);
        let matches = matches_named_checksum(path, bytes.len() as u64, &mut reader).unwrap();
        assert!(
            reader.fill_buf().unwrap().is_empty(),
            "{path} was not read to its end"
        );
        matches
    }

    #[test]
    fn git_object_files_hold_the_bytes_their_names_promise() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path();
        init_repo(repo);
        let content: Vec<u8> = (0..60_000u32).flat_map(|n| n.to_le_bytes()).collect();
        write_file(repo, "large", &content);
        commit_all(repo, "one");
        let oid = git(repo, &["rev-parse", "HEAD:large"]).trim().to_owned();
        let loose = format!("{}/{}", &oid[..2], &oid[2..]);
        let objects = repo.join(".git/objects");
        let mut files = vec![(loose.clone(), std::fs::read(objects.join(&loose)).unwrap())];
        let repacked = || {
            git(
                repo,
                &["-c", "pack.writeReverseIndex=true", "repack", "-adq"],
            );
            ["pack", "idx", "rev"].map(|extension| {
                let path = std::fs::read_dir(objects.join("pack"))
                    .unwrap()
                    .map(|entry| entry.unwrap().path())
                    .find(|path| path.extension().is_some_and(|found| found == extension))
                    .unwrap();
                let name = path.file_name().unwrap().to_str().unwrap();
                (format!("pack/{name}"), std::fs::read(&path).unwrap())
            })
        };
        let first = repacked();
        write_file(repo, "second", b"another pack");
        commit_all(repo, "two");
        let second = repacked();
        for ((path, _), (other, bytes)) in first.iter().zip(&second) {
            assert_ne!(path, other);
            assert!(!matches(path, bytes), "{other} passed as {path}");
        }
        files.extend(first);
        files.extend(second);

        for (path, bytes) in files {
            assert!(matches(&path, &bytes), "{path}");
            for at in [bytes.len() / 2, bytes.len() - 1] {
                let mut altered = bytes.clone();
                altered[at] = altered[at].wrapping_add(1);
                assert!(!matches(&path, &altered), "{path} altered at {at}");
            }
            assert!(!matches(&path, &bytes[..bytes.len() / 2]), "{path} cut");
            assert!(!matches(&path, b""), "{path} emptied");
            let extended = [bytes.as_slice(), b"trailing"].concat();
            assert!(!matches(&path, &extended), "{path} extended");
        }
        assert!(!matches("info/alternates", b"/elsewhere\n"));
    }
}
