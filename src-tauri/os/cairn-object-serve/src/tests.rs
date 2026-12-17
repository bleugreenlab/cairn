use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use cairn_codec::testutil;
use cairn_codec::transfer::{
    BoundedPackError, BoundedPackSummary, CancelToken, PackLimits, ValidatedPackFile,
};
use cairn_common::executor_protocol::{
    object_fetch_stream, GitObjectFormat, ObjectFetchFailure, ObjectFetchFailureClass,
    ObjectFetchFailureCode, ObjectTransferCoordinate, RepositoryIdentity,
};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};

use crate::*;

fn repository_identity() -> RepositoryIdentity {
    RepositoryIdentity {
        project_id: "project".into(),
        repository_id: "repository".into(),
        object_format: GitObjectFormat::Sha1,
    }
}

fn coordinate(request: &str) -> ObjectTransferCoordinate {
    ObjectTransferCoordinate {
        repository: repository_identity(),
        request_id: request.into(),
        attempt_id: "attempt".into(),
        executor_id: "executor".into(),
        connection_generation: 1,
    }
}

fn authorized(want: &str, request: &str) -> AuthorizedFetch {
    AuthorizedFetch::new("repository", want, coordinate(request), None)
}

fn small_packs() -> PackLimits {
    PackLimits::new(8 * 1024, 1_000_000, u64::MAX)
}

/// A [`GitDirPackSource`] that counts its builds and, while `hold` is set,
/// pauses each build after its first pack until released or cancelled.
struct CountingSource {
    inner: GitDirPackSource,
    builds: AtomicUsize,
    running: AtomicUsize,
    hold: AtomicBool,
    cancelled: AtomicBool,
}

impl CountingSource {
    fn new(repository: &Path, hold: bool) -> Arc<Self> {
        Arc::new(Self {
            inner: GitDirPackSource::new(repository),
            builds: AtomicUsize::new(0),
            running: AtomicUsize::new(0),
            hold: AtomicBool::new(hold),
            cancelled: AtomicBool::new(false),
        })
    }

    fn builds(&self) -> usize {
        self.builds.load(Ordering::SeqCst)
    }

    fn release(&self) {
        self.hold.store(false, Ordering::SeqCst);
    }
}

impl PackSource for CountingSource {
    fn known_commits(&self, candidates: &[String]) -> Result<Vec<String>, String> {
        self.inner.known_commits(candidates)
    }

    fn parents(&self, want: &str) -> Result<Vec<String>, String> {
        self.inner.parents(want)
    }

    fn shallow_boundary(&self, want: &str) -> Result<Vec<String>, String> {
        self.inner.shallow_boundary(want)
    }

    fn build_bounded_packs(
        &self,
        want: &str,
        haves: &[String],
        limits: PackLimits,
        spool: &Path,
        cancel: &CancelToken,
        emit: &mut dyn FnMut(ValidatedPackFile) -> Result<(), String>,
    ) -> Result<BoundedPackSummary, BoundedPackError> {
        self.builds.fetch_add(1, Ordering::SeqCst);
        self.running.fetch_add(1, Ordering::SeqCst);
        let mut emitted = 0;
        let result =
            self.inner
                .build_bounded_packs(want, haves, limits, spool, cancel, &mut |pack| {
                    emit(pack)?;
                    emitted += 1;
                    while emitted == 1 && self.hold.load(Ordering::SeqCst) {
                        if cancel.is_cancelled() {
                            return Err("cancelled while held".into());
                        }
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Ok(())
                });
        if result.is_err() && cancel.is_cancelled() {
            self.cancelled.store(true, Ordering::SeqCst);
        }
        self.running.fetch_sub(1, Ordering::SeqCst);
        result
    }
}

/// `len` xorshift bytes from `seed`, which will not compress.
fn incompressible(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

/// A repository of six commits, each adding 4 KiB that will not compress, so
/// the closure needs several packs under [`small_packs`].
fn six_blob_repository(repository: &Path) -> String {
    testutil::init_repo(repository);
    let mut tip = String::new();
    for index in 0..6u8 {
        let bytes = incompressible(0x9e37_79b9_7f4a_7c15u64 ^ u64::from(index + 1), 4096);
        testutil::write_file(repository, &format!("blob-{index}"), &bytes);
        tip = testutil::commit_all(repository, &format!("blob {index}"));
    }
    tip
}

const LARGE_BLOB_BYTES: usize = 4 * crate::FETCH_STREAM_CHUNK_BYTES;

/// One commit holding a single blob of [`LARGE_BLOB_BYTES`] that will not
/// compress, so its one pack spans more stream chunks than the channel holds.
fn one_large_blob_repository(repository: &Path) -> String {
    testutil::init_repo(repository);
    testutil::write_file(
        repository,
        "large",
        &incompressible(0x2545_f491_4f6c_dd1d, LARGE_BLOB_BYTES),
    );
    testutil::commit_all(repository, "large")
}

fn one_large_pack() -> PackLimits {
    PackLimits::new(16 * 1024 * 1024, 1_000_000, u64::MAX)
}

struct Fixture {
    _temp: tempfile::TempDir,
    repository: PathBuf,
    spool: PathBuf,
    cache: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let repository = temp.path().join("repository");
        std::fs::create_dir_all(&repository).unwrap();
        Self {
            spool: temp.path().join("object-fetch-scratch/spools"),
            cache: temp.path().join("object-fetch-scratch/packs"),
            repository,
            _temp: temp,
        }
    }

    fn coalescer(&self, cap_bytes: u64) -> Coalescer {
        Coalescer::new(self.cache.clone(), cap_bytes, DEFAULT_IDLE_TTL)
    }

    fn request(
        &self,
        source: Arc<dyn PackSource>,
        want: &str,
        haves: &[String],
        limits: PackLimits,
    ) -> PackRequest {
        PackRequest {
            source,
            spool: self.spool.clone(),
            repository: repository_identity(),
            want_commit: want.to_owned(),
            have_commits: haves.to_vec(),
            limits,
        }
    }

    fn cache_entries(&self) -> Vec<PathBuf> {
        std::fs::read_dir(&self.cache)
            .map(|entries| entries.flatten().map(|entry| entry.path()).collect())
            .unwrap_or_default()
    }
}

type Outcomes = UnboundedReceiver<StreamOutcome>;

fn outcomes() -> (
    impl Fn() -> Box<dyn FnOnce(StreamOutcome) + Send> + Clone,
    Outcomes,
) {
    let (sender, receiver) = unbounded_channel();
    let sink = move || {
        let sender = sender.clone();
        Box::new(move |outcome| {
            let _ = sender.send(outcome);
        }) as Box<dyn FnOnce(StreamOutcome) + Send>
    };
    (sink, receiver)
}

async fn next_outcome(outcomes: &mut Outcomes) -> StreamOutcome {
    tokio::time::timeout(Duration::from_secs(10), outcomes.recv())
        .await
        .expect("an outcome within ten seconds")
        .expect("the outcome channel is open")
}

#[derive(Debug, Default)]
struct Received {
    /// Each pack's SHA-256, in order.
    packs: Vec<String>,
    objects: Vec<u64>,
    /// Each pack's declared size.
    sizes: Vec<u64>,
    /// Packs whose data arrived whole and matched their SHA-256.
    completed: usize,
    /// Pack data received, across every pack.
    pack_bytes: u64,
    ended: bool,
    failure: Option<ObjectFetchFailure>,
}

impl Received {
    fn record(&mut self, event: object_fetch_stream::StreamEvent<'_>) {
        match event {
            object_fetch_stream::StreamEvent::PackStart(pack) => {
                self.packs.push(pack.sha256);
                self.objects.push(pack.object_count);
                self.sizes.push(pack.byte_count);
            }
            object_fetch_stream::StreamEvent::PackBytes(data) => {
                self.pack_bytes += data.len() as u64
            }
            object_fetch_stream::StreamEvent::PackEnd(_) => self.completed += 1,
            object_fetch_stream::StreamEvent::End(_) => self.ended = true,
            object_fetch_stream::StreamEvent::Error(failure) => self.failure = Some(failure),
            object_fetch_stream::StreamEvent::Begin(_)
            | object_fetch_stream::StreamEvent::Shallow(_) => {}
        }
    }
}

/// A stream decoded as its chunks arrive, so a test can act at a frame
/// boundary it has observed.
struct Receiving {
    decoder: object_fetch_stream::StreamDecoder,
    received: Received,
}

impl Receiving {
    fn new() -> Self {
        Self {
            decoder: object_fetch_stream::StreamDecoder::new(u64::MAX),
            received: Received::default(),
        }
    }

    fn push(&mut self, bytes: &[u8]) {
        let received = &mut self.received;
        self.decoder
            .push(bytes, &mut |event| {
                received.record(event);
                Ok::<(), ()>(())
            })
            .unwrap();
    }

    /// Read until `packs` packs have arrived whole.
    async fn until_packs_complete(&mut self, stream: &mut RunnerFetchStream, packs: usize) {
        while self.received.completed < packs {
            let chunk = tokio::time::timeout(Duration::from_secs(10), stream.chunks.recv())
                .await
                .expect("a stream chunk within ten seconds")
                .unwrap_or_else(|| {
                    panic!(
                        "the stream closed after {} of {packs} packs",
                        self.received.completed
                    )
                });
            self.push(&chunk);
        }
    }

    /// Read the rest of the stream, returning what arrived and whether the
    /// decoder accepts where it ended.
    async fn drain(mut self, mut stream: RunnerFetchStream) -> (Received, Result<(), String>) {
        while let Some(chunk) = tokio::time::timeout(Duration::from_secs(10), stream.chunks.recv())
            .await
            .expect("a stream chunk or its end within ten seconds")
        {
            self.push(&chunk);
        }
        let finished = self.decoder.finish();
        (self.received, finished)
    }
}

async fn receive(stream: RunnerFetchStream) -> Received {
    let body = axum::body::to_bytes(stream.into_response().into_body(), usize::MAX)
        .await
        .unwrap();
    let mut receiving = Receiving::new();
    receiving.push(&body);
    receiving.decoder.finish().unwrap();
    receiving.received
}

/// Poll `condition` for up to `within`.
async fn eventually(within: Duration, condition: impl Fn() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + within;
    while tokio::time::Instant::now() < deadline {
        if condition() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    condition()
}

/// What a fetch served: the packs' object counts, in order.
async fn served(
    repository: &Path,
    tip: &str,
    haves: &[String],
    limits: PackLimits,
) -> Result<Vec<u64>, ObjectFetchFailure> {
    let scratch = tempfile::tempdir().unwrap();
    let coalescer = Coalescer::new(scratch.path().join("packs"), u64::MAX, DEFAULT_IDLE_TTL);
    let spool = scratch.path().join("fetch");
    let stream = coalescer
        .open(
            PackRequest {
                source: Arc::new(GitDirPackSource::new(repository)),
                spool: spool.clone(),
                repository: repository_identity(),
                want_commit: tip.to_owned(),
                have_commits: haves.to_vec(),
                limits,
            },
            authorized(tip, "request"),
            |_| {},
        )
        .await?;
    let received = receive(stream).await;
    assert_eq!(
        std::fs::read_dir(&spool).unwrap().count(),
        0,
        "a served fetch leaves no spool behind"
    );
    // A refusal after the first pack arrives as the stream's Error record,
    // which the executor takes as the fetch's failure.
    if let Some(failure) = received.failure {
        return Err(failure);
    }
    assert!(
        received.ended,
        "the stream ended with neither End nor Error"
    );
    Ok(received.objects)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_closure_past_one_pack_is_served_as_several_and_an_unpackable_object_is_named() {
    let temp = tempfile::tempdir().unwrap();
    let repository = temp.path();
    let tip = six_blob_repository(repository);
    let packs = served(repository, &tip, &[], small_packs()).await.unwrap();
    assert!(packs.len() > 1, "{packs:?}");

    let tiny = PackLimits::new(1024, 1_000_000, u64::MAX);
    let refused = served(repository, &tip, &[], tiny).await.unwrap_err();
    assert_eq!(refused.code, ObjectFetchFailureCode::ObjectExceedsPackLimit);
    assert_eq!(refused.class, ObjectFetchFailureClass::Deterministic);
    let object = refused.object.as_ref().unwrap();
    assert!(object.path.as_deref().unwrap().starts_with("blob-"));
    assert!(refused.detail.contains(&object.oid), "{}", refused.detail);

    let unknown = served(repository, &"2".repeat(40), &[], small_packs())
        .await
        .unwrap_err();
    assert_eq!(unknown.code, ObjectFetchFailureCode::CommitUnresolvable);
}

/// An executor's checkout can stand on a commit it sealed that has not
/// reached the source yet. Offered as a have, that commit narrows nothing
/// rather than failing the fetch, and a have the source does hold still
/// narrows the pack to what the requester lacks.
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_have_does_not_fail_the_fetch_and_a_known_one_narrows_it() {
    const UNKNOWN: &str = "1111111111111111111111111111111111111111";
    let temp = tempfile::tempdir().unwrap();
    let repository = temp.path();
    testutil::init_repo(repository);
    testutil::write_file(repository, "base", b"base\n");
    let parent = testutil::commit_all(repository, "base");
    testutil::write_file(repository, "next", b"next\n");
    let tip = testutil::commit_all(repository, "next");

    let count = |haves: Vec<String>| {
        let tip = tip.clone();
        async move {
            served(repository, &tip, &haves, Default::default())
                .await
                .unwrap()
                .iter()
                .sum::<u64>()
        }
    };
    let full = count(vec![]).await;
    assert_eq!(count(vec![UNKNOWN.to_string()]).await, full);
    let narrowed = count(vec![UNKNOWN.to_string(), parent]).await;
    assert!(
        narrowed < full,
        "{narrowed} objects is not fewer than {full}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn eight_concurrent_identical_requests_share_one_build_and_one_pack_sequence() {
    let fixture = Fixture::new();
    let tip = six_blob_repository(&fixture.repository);
    let source = CountingSource::new(&fixture.repository, true);
    let coalescer = fixture.coalescer(u64::MAX);
    let (sink, mut outcomes) = outcomes();
    let opens = (0..8).map(|index| {
        coalescer.open(
            fixture.request(source.clone(), &tip, &[], small_packs()),
            authorized(&tip, &format!("request-{index}")),
            sink(),
        )
    });
    let streams = futures_util::future::join_all(opens).await;
    source.release();
    let mut sequences = Vec::new();
    for stream in streams {
        let received = receive(stream.unwrap()).await;
        assert!(received.ended && received.failure.is_none());
        sequences.push(received.packs);
    }
    assert_eq!(source.builds(), 1);
    assert!(sequences[0].len() > 1, "{:?}", sequences[0]);
    assert!(sequences.iter().all(|packs| *packs == sequences[0]));
    let mut kinds = Vec::new();
    for _ in 0..8 {
        let outcome = next_outcome(&mut outcomes).await;
        assert_eq!(outcome.result, StreamResult::Served);
        kinds.push(outcome.kind.unwrap());
    }
    assert_eq!(
        kinds
            .iter()
            .filter(|kind| **kind == BuildKind::Built)
            .count(),
        1
    );
    assert_eq!(
        kinds
            .iter()
            .filter(|kind| **kind == BuildKind::Coalesced)
            .count(),
        7
    );
    let counters = coalescer.counters();
    assert_eq!((counters.built, counters.coalesced), (1, 7));
}

#[tokio::test(flavor = "multi_thread")]
async fn requesters_holding_the_wants_parents_share_a_build_whatever_else_they_hold() {
    let fixture = Fixture::new();
    let repository = &fixture.repository;
    testutil::init_repo(repository);
    testutil::write_file(repository, "base", b"base\n");
    testutil::commit_all(repository, "base");
    testutil::git(repository, &["checkout", "-q", "-b", "side-one"]);
    testutil::write_file(repository, "one", b"one\n");
    let side_one = testutil::commit_all(repository, "side one");
    testutil::git(repository, &["checkout", "-q", "main"]);
    testutil::git(repository, &["checkout", "-q", "-b", "side-two"]);
    testutil::write_file(repository, "two", b"two\n");
    let side_two = testutil::commit_all(repository, "side two");
    testutil::git(repository, &["checkout", "-q", "main"]);
    testutil::write_file(repository, "parent", b"parent\n");
    let parent = testutil::commit_all(repository, "parent");
    testutil::write_file(repository, "want", b"want\n");
    let want = testutil::commit_all(repository, "want");

    let source = CountingSource::new(repository, false);
    let coalescer = fixture.coalescer(u64::MAX);
    let (sink, mut outcomes) = outcomes();
    let fetch = |haves: Vec<String>| {
        let coalescer = coalescer.clone();
        let request = fixture.request(source.clone(), &want, &haves, Default::default());
        let fetch = authorized(&want, "request");
        let sink = sink();
        async move {
            let received = receive(coalescer.open(request, fetch, sink).await.unwrap()).await;
            assert!(received.ended);
            received.packs
        }
    };
    let first = fetch(vec![parent.clone(), side_one.clone()]).await;
    let second = fetch(vec![side_two.clone(), parent.clone()]).await;
    assert_eq!(
        source.builds(),
        1,
        "different side branches split the build"
    );
    assert_eq!(first, second);
    let kinds = [
        next_outcome(&mut outcomes).await.kind,
        next_outcome(&mut outcomes).await.kind,
    ];
    assert_eq!(kinds, [Some(BuildKind::Built), Some(BuildKind::Cached)]);

    fetch(vec![side_one.clone()]).await;
    assert_eq!(
        source.builds(),
        2,
        "a requester without the parent shared a build"
    );
    assert_eq!(
        next_outcome(&mut outcomes).await.kind,
        Some(BuildKind::Built)
    );

    fetch(vec![parent]).await;
    assert_eq!(source.builds(), 2);
    assert_eq!(
        next_outcome(&mut outcomes).await.kind,
        Some(BuildKind::Cached)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_authorization_for_another_want_is_refused_and_never_joins() {
    let fixture = Fixture::new();
    let tip = six_blob_repository(&fixture.repository);
    let parent = testutil::git(&fixture.repository, &["rev-parse", "HEAD~1"])
        .trim()
        .to_owned();
    let source = CountingSource::new(&fixture.repository, true);
    let coalescer = fixture.coalescer(u64::MAX);
    let (sink, mut outcomes) = outcomes();
    let running = coalescer
        .open(
            fixture.request(source.clone(), &tip, &[], small_packs()),
            authorized(&tip, "leader"),
            sink(),
        )
        .await
        .unwrap();

    for (asked, authorized_for) in [(&tip, &parent), (&parent, &tip)] {
        let Err(refused) = coalescer
            .open(
                fixture.request(source.clone(), asked, &[], small_packs()),
                authorized(authorized_for, "intruder"),
                sink(),
            )
            .await
        else {
            panic!("an authorization for {authorized_for} served {asked}");
        };
        assert_eq!(refused.code, ObjectFetchFailureCode::StaleAuthorization);
        let outcome = next_outcome(&mut outcomes).await;
        assert_eq!(outcome.kind, None);
        assert_eq!(outcome.result, StreamResult::Refused(refused));
    }
    let other_repository = AuthorizedFetch::new("elsewhere", &tip, coordinate("intruder"), None);
    assert!(coalescer
        .open(
            fixture.request(source.clone(), &tip, &[], small_packs()),
            other_repository,
            sink(),
        )
        .await
        .is_err());
    let counters = coalescer.counters();
    assert_eq!((counters.built, counters.coalesced), (1, 0));

    source.release();
    assert!(receive(running).await.ended);
    assert_eq!(source.builds(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_last_reader_leaving_cancels_the_build_and_removes_its_packs() {
    let fixture = Fixture::new();
    let tip = six_blob_repository(&fixture.repository);
    let source = CountingSource::new(&fixture.repository, true);
    let coalescer = fixture.coalescer(u64::MAX);
    let (sink, mut outcomes) = outcomes();
    let open = |request: &str| {
        coalescer.open(
            fixture.request(source.clone(), &tip, &[], small_packs()),
            authorized(&tip, request),
            sink(),
        )
    };

    // Two readers: one leaving keeps the build alive for the other.
    let leaving = open("leaving").await.unwrap();
    let staying = open("staying").await.unwrap();
    drop(leaving);
    assert_eq!(
        next_outcome(&mut outcomes).await.result,
        StreamResult::Disconnected
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!source.cancelled.load(Ordering::SeqCst));
    assert_eq!(fixture.cache_entries().len(), 1);
    source.release();
    let received = receive(staying).await;
    assert!(received.ended && received.packs.len() > 1);
    assert_eq!(
        next_outcome(&mut outcomes).await.result,
        StreamResult::Served
    );

    // The only reader leaving after its first pack cancels the build.
    let fixture = Fixture::new();
    let tip = six_blob_repository(&fixture.repository);
    let source = CountingSource::new(&fixture.repository, true);
    let coalescer = fixture.coalescer(u64::MAX);
    let only = coalescer
        .open(
            fixture.request(source.clone(), &tip, &[], small_packs()),
            authorized(&tip, "only"),
            |_| {},
        )
        .await
        .unwrap();
    assert_eq!(fixture.cache_entries().len(), 1);
    drop(only);
    assert!(
        eventually(Duration::from_secs(1), || {
            source.cancelled.load(Ordering::SeqCst)
                && source.running.load(Ordering::SeqCst) == 0
                && fixture.cache_entries().is_empty()
        })
        .await,
        "the build was not cancelled and removed within a second"
    );
    // Nothing of it remains to be joined.
    source.release();
    assert!(
        receive(
            coalescer
                .open(
                    fixture.request(source.clone(), &tip, &[], small_packs()),
                    authorized(&tip, "after"),
                    |_| {},
                )
                .await
                .unwrap()
        )
        .await
        .ended
    );
    assert_eq!(source.builds(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_corrupt_cached_pack_is_refused_as_integrity_and_evicted() {
    let fixture = Fixture::new();
    let tip = six_blob_repository(&fixture.repository);
    let source = CountingSource::new(&fixture.repository, false);
    let coalescer = fixture.coalescer(u64::MAX);
    let (sink, mut outcomes) = outcomes();
    let fetch = || {
        coalescer.open(
            fixture.request(source.clone(), &tip, &[], small_packs()),
            authorized(&tip, "request"),
            sink(),
        )
    };
    assert!(receive(fetch().await.unwrap()).await.ended);
    next_outcome(&mut outcomes).await;

    let [entry] = fixture.cache_entries().try_into().unwrap();
    let pack = entry.join("0.pack");
    let mut bytes = std::fs::read(&pack).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0xff;
    std::fs::write(&pack, bytes).unwrap();

    let received = receive(fetch().await.unwrap()).await;
    let failure = received.failure.expect("the corrupt pack was refused");
    assert_eq!(failure.code, ObjectFetchFailureCode::Integrity);
    assert!(received.packs.is_empty(), "the corrupt pack was announced");
    let outcome = next_outcome(&mut outcomes).await;
    assert_eq!(outcome.kind, Some(BuildKind::Cached));
    assert_eq!(outcome.result, StreamResult::Refused(failure));
    assert!(
        eventually(Duration::from_secs(1), || fixture
            .cache_entries()
            .is_empty())
        .await
    );

    assert!(receive(fetch().await.unwrap()).await.ended);
    assert_eq!(source.builds(), 2, "the evicted entry was served again");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_coalescer_wipes_its_cache_and_the_spool_sweep_leaves_the_cache_alone() {
    let fixture = Fixture::new();
    let leftover = fixture.cache.join("abc-1");
    std::fs::create_dir_all(&leftover).unwrap();
    std::fs::write(leftover.join("0.pack"), b"pack").unwrap();
    let _coalescer = fixture.coalescer(u64::MAX);
    assert!(fixture.cache.is_dir());
    assert!(fixture.cache_entries().is_empty());

    let long_ago = std::time::SystemTime::now() - STALE_FETCH_SCRATCH - Duration::from_secs(60);
    let backdate = |path: &Path| {
        std::fs::File::open(path)
            .unwrap()
            .set_modified(long_ago)
            .unwrap();
    };
    let spool = fixture.spool.join(".fetch-spool-killed");
    std::fs::create_dir_all(&spool).unwrap();
    let entry = fixture.cache.join("def-2");
    std::fs::create_dir_all(&entry).unwrap();
    std::fs::write(entry.join("0.pack"), b"pack").unwrap();
    for path in [&spool, &entry, &entry.join("0.pack"), &fixture.cache] {
        backdate(path);
    }
    reclaim_stale_fetch_scratch(&fixture.spool);
    assert!(!spool.exists(), "the stale spool was not reclaimed");
    assert!(
        entry.join("0.pack").is_file(),
        "the spool sweep reached the cache"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_build_is_a_hit_only_once_done_and_an_entry_being_read_is_never_evicted() {
    let fixture = Fixture::new();
    let tip = six_blob_repository(&fixture.repository);
    let source = CountingSource::new(&fixture.repository, true);
    // Any completed build is over this cap.
    let coalescer = fixture.coalescer(1);
    let (sink, mut outcomes) = outcomes();
    let open = |request: &str| {
        coalescer.open(
            fixture.request(source.clone(), &tip, &[], small_packs()),
            authorized(&tip, request),
            sink(),
        )
    };
    let first = open("first").await.unwrap();
    let unread = open("unread").await.unwrap();
    source.release();
    assert!(receive(first).await.ended);
    let first = next_outcome(&mut outcomes).await;
    assert_eq!(first.kind, Some(BuildKind::Built));
    assert_eq!(first.result, StreamResult::Served);
    assert!(first.build_ms.is_some());
    assert_eq!(
        coalescer.counters().coalesced,
        1,
        "a running build was a hit"
    );

    // Over the cap, but a reader still holds it.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(fixture.cache_entries().len(), 1);
    drop(unread);
    assert_eq!(
        next_outcome(&mut outcomes).await.kind,
        Some(BuildKind::Coalesced)
    );
    assert!(
        eventually(Duration::from_secs(1), || fixture
            .cache_entries()
            .is_empty())
        .await
    );
    assert!(receive(open("later").await.unwrap()).await.ended);
    assert_eq!(source.builds(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_all_ends_every_stream_and_build_and_refuses_new_requests() {
    let fixture = Fixture::new();
    let tip = six_blob_repository(&fixture.repository);
    let source = CountingSource::new(&fixture.repository, true);
    let coalescer = fixture.coalescer(u64::MAX);
    let (sink, mut outcomes) = outcomes();
    let mut stream = coalescer
        .open(
            fixture.request(source.clone(), &tip, &[], small_packs()),
            authorized(&tip, "request"),
            sink(),
        )
        .await
        .unwrap();
    // Once pack 0 has arrived whole the stream has no shutdown check left
    // inside it, and the held build never publishes pack 1, so shutdown is
    // met between packs, where it is framed as an Error record.
    let mut receiving = Receiving::new();
    receiving.until_packs_complete(&mut stream, 1).await;
    tokio::time::timeout(Duration::from_secs(5), coalescer.cancel_all())
        .await
        .expect("cancel_all quiesced");
    assert_eq!(source.running.load(Ordering::SeqCst), 0);
    assert!(source.cancelled.load(Ordering::SeqCst));
    assert!(fixture.cache_entries().is_empty());
    assert_eq!(
        next_outcome(&mut outcomes).await.result,
        StreamResult::Aborted
    );
    let (received, finished) = receiving.drain(stream).await;
    finished.unwrap();
    assert_eq!(received.completed, 1);
    assert_eq!(
        received.failure.map(|failure| failure.code),
        Some(ObjectFetchFailureCode::ServiceUnavailable)
    );
    let refused = coalescer
        .open(
            fixture.request(source.clone(), &tip, &[], small_packs()),
            authorized(&tip, "late"),
            |_| {},
        )
        .await;
    assert!(refused.is_err());
}

/// Shutdown met inside a pack cannot be framed: the stream is cut short, and
/// the requester's decoder refuses the partial pack rather than taking it.
#[tokio::test(flavor = "multi_thread")]
async fn cancel_all_mid_pack_cuts_the_stream_and_the_decoder_refuses_it() {
    let fixture = Fixture::new();
    let tip = one_large_blob_repository(&fixture.repository);
    let source = CountingSource::new(&fixture.repository, true);
    let coalescer = fixture.coalescer(u64::MAX);
    let (sink, mut outcomes) = outcomes();
    let stream = coalescer
        .open(
            fixture.request(source.clone(), &tip, &[], one_large_pack()),
            authorized(&tip, "request"),
            sink(),
        )
        .await
        .unwrap();
    // Unread, the channel fills with the Begin record, pack 0's header and
    // its first two data chunks; pack 0 spans at least four chunks, so the
    // stream is parked inside the pack.
    assert!(
        eventually(Duration::from_secs(10), || stream.chunks.len()
            == stream.chunks.max_capacity())
        .await,
        "the stream filled its channel"
    );
    tokio::time::timeout(Duration::from_secs(5), coalescer.cancel_all())
        .await
        .expect("cancel_all quiesced");
    assert_eq!(
        next_outcome(&mut outcomes).await.result,
        StreamResult::Aborted
    );
    assert_eq!(source.running.load(Ordering::SeqCst), 0);
    assert!(source.cancelled.load(Ordering::SeqCst));
    assert!(fixture.cache_entries().is_empty());

    let (received, finished) = Receiving::new().drain(stream).await;
    assert_eq!(received.packs.len(), 1, "{received:?}");
    assert_eq!(received.completed, 0, "no partial pack arrives as whole");
    assert!(received.failure.is_none(), "{:?}", received.failure);
    assert!(
        received.pack_bytes < received.sizes[0],
        "{} of {} bytes",
        received.pack_bytes,
        received.sizes[0]
    );
    assert_eq!(
        finished,
        Err("object fetch stream ended inside pack 0".to_string())
    );
}
