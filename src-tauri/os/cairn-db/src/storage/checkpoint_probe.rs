use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::{CheckpointReport, DrainBudget, LocalDb};

pub const LOG_CEILING_BYTES: u64 = 256 * 1024 * 1024;

pub const OLDEST_HOLDER_LIMIT: Duration = Duration::from_secs(5);

#[derive(Debug)]
pub struct PressureReport {
    pub prefold: Option<CheckpointReport>,
    pub passes: Vec<CheckpointReport>,
    pub max_log_bytes: u64,
    pub work: Duration,
}

impl PressureReport {
    pub fn assert_stayed_out_of_the_way(&self) {
        assert!(
            !self.passes.is_empty(),
            "no checkpoint pass ran during the work"
        );
        for pass in &self.passes {
            assert!(pass.drain.drained, "a pass could not drain: {pass}");
            if let Some(holder) = &pass.drain.oldest {
                assert!(
                    holder.age < OLDEST_HOLDER_LIMIT,
                    "{} held a connection {} ms: {pass}",
                    holder.caller,
                    holder.age.as_millis()
                );
            }
        }
        assert!(
            self.max_log_bytes < LOG_CEILING_BYTES,
            "the log reached {} bytes",
            self.max_log_bytes
        );
    }
}

impl std::fmt::Display for PressureReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let longest_drain = self
            .passes
            .iter()
            .map(|pass| pass.drain.waited)
            .max()
            .unwrap_or_default();
        write!(
            f,
            "work_ms={} passes={} drained={} succeeded={} longest_drain_ms={} max_log_mib={:.1}",
            self.work.as_millis(),
            self.passes.len(),
            self.passes.iter().filter(|pass| pass.drain.drained).count(),
            self.passes.iter().filter(|pass| pass.succeeded()).count(),
            longest_drain.as_millis(),
            self.max_log_bytes as f64 / (1024.0 * 1024.0),
        )?;
        if let Some(prefold) = &self.prefold {
            write!(f, " prefold=[{prefold}]")?;
        }
        Ok(())
    }
}

pub async fn under_checkpoint_pressure<T>(
    db: Arc<LocalDb>,
    work: impl Future<Output = T>,
) -> (T, PressureReport) {
    db.exclusive(|conn| {
        Box::pin(async move {
            conn.execute(
                "CREATE TABLE IF NOT EXISTS checkpoint_probe_writes(
                     id INTEGER PRIMARY KEY, payload TEXT NOT NULL)",
                (),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .expect("creating the probe's write table");
    let prefold = if db.logical_log_bytes() >= LOG_CEILING_BYTES / 16 {
        let fold = db
            .checkpoint(
                3,
                Duration::from_millis(50),
                DrainBudget::fixed(Duration::from_secs(5)),
            )
            .await
            .expect("folding the copy's backlog");
        assert!(
            fold.succeeded(),
            "the copy's backlog would not fold: {fold}"
        );
        Some(fold)
    } else {
        None
    };
    let stop = Arc::new(AtomicBool::new(false));

    let writer = {
        let db = db.clone();
        let stop = stop.clone();
        tokio::spawn(async move {
            let payload = "x".repeat(1024);
            while !stop.load(Ordering::Relaxed) {
                let _ = db
                    .execute(
                        "INSERT INTO checkpoint_probe_writes(payload) VALUES (?1)",
                        (payload.as_str(),),
                    )
                    .await;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
    };
    let checkpointer = {
        let db = db.clone();
        let stop = stop.clone();
        tokio::spawn(async move {
            let mut passes = Vec::new();
            let mut max_log_bytes = db.logical_log_bytes();
            while !stop.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_secs(1)).await;
                max_log_bytes = max_log_bytes.max(db.logical_log_bytes());
                match db
                    .checkpoint(3, Duration::from_millis(50), DrainBudget::PRODUCTION)
                    .await
                {
                    Ok(pass) => passes.push(pass),
                    Err(error) => panic!("a checkpoint pass could not connect: {error}"),
                }
            }
            (passes, max_log_bytes)
        })
    };

    let started = Instant::now();
    let output = work.await;
    let work_elapsed = started.elapsed();
    stop.store(true, Ordering::Relaxed);
    writer.await.expect("the probe writer panicked");
    let (passes, max_log_bytes) = checkpointer.await.expect("the probe checkpointer panicked");
    (
        output,
        PressureReport {
            prefold,
            passes,
            max_log_bytes,
            work: work_elapsed,
        },
    )
}
