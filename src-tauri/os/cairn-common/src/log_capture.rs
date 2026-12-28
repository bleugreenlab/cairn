static CAPTURED_TARGETS: std::sync::Mutex<Vec<&'static str>> = std::sync::Mutex::new(Vec::new());
static CAPTURED_LINES: std::sync::Mutex<Vec<(String, String)>> = std::sync::Mutex::new(Vec::new());

// WHY: `log` admits a single logger per process, so every test that asserts on
// a log line shares this one and reads back only lines it can attribute to itself.
struct CapturedLog;

impl log::Log for CapturedLog {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        metadata.level() <= log::Level::Info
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

pub fn capture_log(target: &'static str) {
    static INSTALL: std::sync::Once = std::sync::Once::new();
    INSTALL.call_once(|| {
        log::set_logger(&CapturedLog).expect("the test binary installs no other logger");
        log::set_max_level(log::LevelFilter::Info);
    });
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
