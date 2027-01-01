static CAPTURED_TARGETS: std::sync::Mutex<Vec<&'static str>> = std::sync::Mutex::new(Vec::new());
static CAPTURED_LINES: std::sync::Mutex<Vec<(String, String)>> = std::sync::Mutex::new(Vec::new());

static EVERY_TARGET: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

// WHY: `log` admits a single logger per process, so every test that asserts on
// a log line shares this one and reads back only lines it can attribute to itself.
struct CapturedLog;

impl log::Log for CapturedLog {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        EVERY_TARGET.load(std::sync::atomic::Ordering::Relaxed)
            && !metadata.target().starts_with("turso")
            || metadata.level() <= log::Level::Info
                && CAPTURED_TARGETS
                    .lock()
                    .unwrap()
                    .contains(&metadata.target())
    }
    fn log(&self, record: &log::Record) {
        if self.enabled(record.metadata()) {
            CAPTURED_LINES
                .lock()
                .unwrap()
                .push((record.target().to_string(), record.args().to_string()));
        }
    }
    fn flush(&self) {}
}

fn install() {
    static INSTALL: std::sync::Once = std::sync::Once::new();
    INSTALL.call_once(|| {
        log::set_logger(&CapturedLog).expect("the test binary installs no other logger");
        log::set_max_level(log::LevelFilter::Info);
    });
}

pub fn capture_every_log() {
    install();
    log::set_max_level(log::LevelFilter::Debug);
    EVERY_TARGET.store(true, std::sync::atomic::Ordering::Relaxed);
}

pub fn every_captured_log() -> Vec<String> {
    CAPTURED_LINES
        .lock()
        .unwrap()
        .iter()
        .map(|(_, line)| line.clone())
        .collect()
}

pub fn capture_log(target: &'static str) {
    install();
    let mut targets = CAPTURED_TARGETS.lock().unwrap();
    if !targets.contains(&target) {
        targets.push(target);
    }
}

pub fn captured_log(target: &str) -> Vec<String> {
    CAPTURED_LINES
        .lock()
        .unwrap()
        .iter()
        .filter(|(recorded, _)| recorded == target)
        .map(|(_, line)| line.clone())
        .collect()
}
