#![cfg(target_os = "macos")]

use cairn_procmem::{
    platform::read_kernel_process, BatchObserver, ProcessTreeSampler, TickBatch, WatchOptions,
    WriteEvidence,
};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

const CHILD_PATH: &str = "CAIRN_DARWIN_WRITE_EVIDENCE_CHILD";
const PAYLOAD: usize = 256 * 1024;
const CADENCE: Duration = Duration::from_millis(100);

struct Probe(mpsc::Sender<(u64, u64, u64)>);

impl BatchObserver for Probe {
    fn tick(&self, batch: &TickBatch<'_>) {
        if batch.watches.len() != 2 {
            return;
        }
        let mut samples = batch.watches.iter().filter_map(|tick| {
            let row = batch.member(tick.leader)?;
            let WriteEvidence::Darwin { disk_bytes_written } = row.write_evidence? else {
                return None;
            };
            Some((tick.id, disk_bytes_written))
        });
        if let (Some(a), Some(b)) = (samples.next(), samples.next()) {
            let (quiet, writer) = if a.0 < b.0 { (a.1, b.1) } else { (b.1, a.1) };
            let _ = self.0.send((batch.clocks.monotonic_ms, quiet, writer));
        }
    }
}

struct TestChild(Child);
impl TestChild {
    fn start(path: &Path) -> Self {
        Self(
            Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "darwin_write_evidence_distinguishes_quiet_and_flushed_children",
                ])
                .env(CHILD_PATH, path)
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        )
    }
}
impl Drop for TestChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct TestFile(PathBuf);
impl Drop for TestFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[test]
fn darwin_write_evidence_distinguishes_quiet_and_flushed_children() {
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let mut input = std::io::stdin().lock();
        let mut command = [0];
        input.read_exact(&mut command).unwrap();
        assert_eq!(command, [1]);
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)
            .unwrap();
        file.write_all(&vec![0xa5; PAYLOAD]).unwrap();
        file.sync_all().unwrap();
        assert_eq!(
            input.read(&mut command).unwrap(),
            0,
            "the writer stays observable until the parent releases stdin"
        );
        return;
    }

    let base = std::env::temp_dir().join(format!(
        "cairn-darwin-write-evidence-{}",
        std::process::id()
    ));
    let quiet_file = TestFile(base.with_extension("quiet"));
    let writer_file = TestFile(base.with_extension("writer"));
    let quiet = TestChild::start(&quiet_file.0);
    let mut writer = TestChild::start(&writer_file.0);
    let (tx, rx) = mpsc::channel();
    let sampler = ProcessTreeSampler::new(CADENCE, Arc::new(Probe(tx)));
    let watch = |child: &TestChild| {
        sampler
            .watch(
                read_kernel_process(child.0.id())
                    .expect("live child identity")
                    .identity(),
                WatchOptions {
                    storage: true,
                    ..WatchOptions::default()
                },
            )
            .unwrap()
    };
    let _quiet_watch = watch(&quiet);
    let _writer_watch = watch(&writer);
    let baseline_start = Instant::now();
    let (baseline_at, quiet_before, writer_before) = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("identity-matched write-only baselines from one census");
    let baseline_elapsed = baseline_start.elapsed();

    let trigger = Instant::now();
    writer.0.stdin.as_mut().unwrap().write_all(&[1]).unwrap();
    let deadline = trigger + Duration::from_secs(5);
    loop {
        assert!(
            Instant::now() < deadline,
            "writer counter never reached the payload size"
        );
        let (at, quiet, writer) = rx
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .expect("writer's disk counter must become observable within five seconds");
        let written = writer
            .checked_sub(writer_before)
            .expect("writer counter reset");
        if written < PAYLOAD as u64 {
            continue;
        }
        let quiet = quiet
            .checked_sub(quiet_before)
            .expect("quiet counter reset");
        assert_eq!(quiet, 0);
        eprintln!(
            "Darwin write evidence: cadence={}ms baseline_wait={}ms trigger_to_observed={}ms census_interval={}ms quiet={}B writer={}B",
            CADENCE.as_millis(), baseline_elapsed.as_millis(), trigger.elapsed().as_millis(), at - baseline_at, quiet, written
        );
        break;
    }
    drop(writer.0.stdin.take());
    assert!(
        writer.0.wait().unwrap().success(),
        "writer did not finish its flush"
    );
}
