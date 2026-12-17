use std::path::PathBuf;
use std::sync::Arc;

use cairn_core_base::projects::export::export_project;
use cairn_core_base::storage::LocalDb;
use cairn_mcp::handlers::read::archived_file_renderer;

struct Stderr;

impl log::Log for Stderr {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        metadata.level() <= log::Level::Info
    }
    fn log(&self, record: &log::Record) {
        if self.enabled(record.metadata()) {
            eprintln!("{} {}", record.level(), record.args());
        }
    }
    fn flush(&self) {}
}

#[tokio::main]
async fn main() {
    cairn_checkenv::install_checkout_identity(env!("CARGO_MANIFEST_DIR"));
    let _ = log::set_logger(&Stderr).map(|()| log::set_max_level(log::LevelFilter::Info));
    let args: Vec<String> = std::env::args().collect();
    let [_, db_path, project_key, destination] = args.as_slice() else {
        eprintln!(
            "usage: export_project <path-to-cairn.db> <project-key> <absolute-destination-dir>"
        );
        std::process::exit(2);
    };
    // WHY: the app registers the archived renderer at startup; without it every
    // archived read reconstructs to a coordinate stub.
    let db = match LocalDb::open(db_path).await {
        Ok(db) => Arc::new(db),
        Err(error) => {
            eprintln!("cannot open {db_path}: {error}");
            std::process::exit(1);
        }
    };
    db.set_archived_file_renderer(archived_file_renderer());
    match export_project(db, project_key.clone(), PathBuf::from(destination)).await {
        Ok(report) => println!("{}", report.summary(project_key)),
        Err(error) => {
            eprintln!("export failed: {error}");
            std::process::exit(1);
        }
    }
}
