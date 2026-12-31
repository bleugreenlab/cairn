use super::super::{GitObjectFormat, ObjectFetchFailureCode, RepositoryIdentity};
use super::*;

fn coordinate() -> ObjectTransferCoordinate {
    ObjectTransferCoordinate {
        repository: RepositoryIdentity {
            project_id: "project".into(),
            repository_id: "repository".into(),
            object_format: GitObjectFormat::Sha1,
        },
        request_id: "request".into(),
        attempt_id: "attempt".into(),
        executor_id: "executor".into(),
        connection_generation: 3,
    }
}

fn descriptor(data: &[u8]) -> PackDescriptor {
    PackDescriptor {
        byte_count: data.len() as u64,
        sha256: format!("{:x}", Sha256::digest(data)),
        pack_checksum: "c".repeat(40),
        object_count: 1,
    }
}

fn stream(packs: &[&[u8]]) -> Vec<u8> {
    let mut encoder = StreamEncoder::new();
    let mut bytes = encoder
        .open(&coordinate(), &"f".repeat(40), &["a".repeat(40)])
        .unwrap();
    for data in packs {
        bytes.extend(encoder.pack(descriptor(data)));
        bytes.extend_from_slice(data);
    }
    bytes.extend(encoder.end());
    bytes
}

#[derive(Debug, Default, PartialEq)]
struct Seen {
    begin: Option<StreamBegin>,
    shallow: Vec<String>,
    packs: Vec<Vec<u8>>,
    ended: bool,
    error: Option<ObjectFetchFailure>,
}

fn decode(bytes: &[u8], chunk: usize) -> (Seen, Result<(), String>) {
    let mut decoder = StreamDecoder::new(1024);
    let mut seen = Seen::default();
    let mut on = |event: StreamEvent<'_>| -> Result<(), String> {
        match event {
            StreamEvent::Begin(begin) => seen.begin = Some(begin),
            StreamEvent::Shallow(commits) => seen.shallow = commits,
            StreamEvent::PackStart(_) => seen.packs.push(Vec::new()),
            StreamEvent::PackBytes(data) => seen.packs.last_mut().unwrap().extend_from_slice(data),
            StreamEvent::PackEnd(_) => {}
            StreamEvent::End(_) => seen.ended = true,
            StreamEvent::Error(failure) => seen.error = Some(failure),
        }
        Ok(())
    };
    for piece in bytes.chunks(chunk.max(1)) {
        if let Err(error) = decoder.push(piece, &mut on) {
            let DecodeError::Violation(message) = error else {
                unreachable!("the test sink never refuses")
            };
            return (seen, Err(message));
        }
    }
    let finished = decoder.finish();
    (seen, finished)
}

#[test]
fn a_stream_round_trips_in_any_chunking_including_zero_packs() {
    let bytes = stream(&[b"first pack", b"second"]);
    for chunk in [1, 3, 7, bytes.len()] {
        let (seen, finished) = decode(&bytes, chunk);
        finished.unwrap();
        assert_eq!(seen.begin.as_ref().unwrap().coordinate, coordinate());
        assert_eq!(seen.shallow, vec!["a".repeat(40)]);
        assert_eq!(seen.packs, vec![b"first pack".to_vec(), b"second".to_vec()]);
        assert!(seen.ended);
    }
    let (seen, finished) = decode(&stream(&[]), 2);
    finished.unwrap();
    assert!(seen.packs.is_empty() && seen.ended);
}

#[test]
fn truncation_trailing_data_and_a_missing_end_are_refused() {
    let bytes = stream(&[b"payload"]);
    let end_len = StreamEncoder::new().end().len();
    let (_, finished) = decode(&bytes[..bytes.len() - end_len], 4);
    assert!(finished.unwrap_err().contains("before its End"));
    let (_, finished) = decode(&bytes[..bytes.len() - end_len - 2], 4);
    assert!(finished.unwrap_err().contains("inside pack 0"));
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(decode(&trailing, 5)
        .1
        .unwrap_err()
        .contains("after its terminal"));
    assert!(decode(b"PACK\0\0\0\x02", 8)
        .1
        .unwrap_err()
        .contains("not a Cairn object fetch stream"));
}

#[test]
fn corrupted_reordered_and_oversized_records_fail_closed() {
    let mut corrupt = stream(&[b"payload!"]);
    let at = corrupt.windows(8).position(|w| w == b"payload!").unwrap();
    corrupt[at] ^= 1;
    assert!(decode(&corrupt, 3)
        .1
        .unwrap_err()
        .contains("content hash mismatch"));

    let mut encoder = StreamEncoder::new();
    let mut reordered = encoder.open(&coordinate(), &"f".repeat(40), &[]).unwrap();
    encoder.pack(descriptor(b"skipped"));
    reordered.extend(encoder.pack(descriptor(b"x")));
    reordered.extend_from_slice(b"x");
    assert!(decode(&reordered, 64)
        .1
        .unwrap_err()
        .contains("pack 1 arrived"));

    let mut encoder = StreamEncoder::new();
    let mut oversized = encoder.open(&coordinate(), &"f".repeat(40), &[]).unwrap();
    oversized.extend(encoder.pack(PackDescriptor {
        byte_count: 4096,
        ..descriptor(b"x")
    }));
    assert!(decode(&oversized, 64)
        .1
        .unwrap_err()
        .contains("outside 1..=1024"));

    let mut malicious = MAGIC.to_vec();
    malicious.push(TAG_BEGIN);
    malicious.extend_from_slice(&u32::MAX.to_be_bytes());
    assert!(decode(&malicious, 64)
        .1
        .unwrap_err()
        .contains("metadata bytes"));

    let open = StreamEncoder::new()
        .open(&coordinate(), &"f".repeat(40), &[])
        .unwrap();
    let begin_len =
        open.len() - MAGIC.len() - record(TAG_SHALLOW, &StreamShallow { commits: vec![] }).len();
    let mut twice = open[..MAGIC.len() + begin_len].to_vec();
    twice.extend_from_slice(&open[MAGIC.len()..MAGIC.len() + begin_len]);
    assert!(decode(&twice, 64)
        .1
        .unwrap_err()
        .contains("unexpected object fetch record"));

    let mut tampered = stream(&[b"p"]);
    let at = tampered
        .windows(40)
        .position(|w| w == "a".repeat(40).as_bytes())
        .unwrap();
    tampered[at] = b'b';
    assert!(decode(&tampered, 64)
        .1
        .unwrap_err()
        .contains("End record disagrees"));

    let mut future = MAGIC.to_vec();
    future.extend(record(
        TAG_BEGIN,
        &StreamBegin {
            version: VERSION + 1,
            coordinate: coordinate(),
            want_commit: "f".repeat(40),
        },
    ));
    assert!(decode(&future, 64).1.unwrap_err().contains("unsupported"));
}

#[test]
fn a_producer_error_after_a_prefix_is_terminal_and_typed() {
    let mut encoder = StreamEncoder::new();
    let mut bytes = encoder.open(&coordinate(), &"f".repeat(40), &[]).unwrap();
    bytes.extend(encoder.pack(descriptor(b"first")));
    bytes.extend_from_slice(b"first");
    let failure = ObjectFetchFailure::new(
        ObjectFetchFailureCode::SourceObjectsMissing,
        "the source repository is missing object x",
    );
    bytes.extend(StreamEncoder::error(&failure));
    let (seen, finished) = decode(&bytes, 5);
    finished.unwrap();
    assert_eq!(seen.error, Some(failure));
    assert!(!seen.ended);
    assert_eq!(seen.packs.len(), 1);
}
