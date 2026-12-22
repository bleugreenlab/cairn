use std::any::Any;
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Wake, Waker};
use std::thread::Thread;
use std::time::{Duration, Instant};

use cairn_platform::runtime_regions::hand_off_and_block;
use cairn_platform::stack::off_frame_local;
use futures_util::FutureExt;
use tokio::runtime::{Handle, RuntimeFlavor};

static BRIDGE_RUNTIME: OnceLock<Handle> = OnceLock::new();

const CLOSED_RUNTIME_CHECK: Duration = Duration::from_millis(250);

pub fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<&'static str>() {
        (*message).to_string()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "panic payload was not a string".to_string()
    }
}

pub fn install_bridge_runtime(handle: Handle) {
    if handle.runtime_flavor() != RuntimeFlavor::MultiThread {
        log::error!("Database bridge refused a runtime that is not multi-thread");
        return;
    }
    let _ = BRIDGE_RUNTIME.set(handle);
}

pub fn run_db_blocking<T, F, Fut>(make_future: F) -> Result<T, String>
where
    T: Send,
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = Result<T, String>>,
{
    bridge(BRIDGE_RUNTIME.get(), make_future)
}

fn bridge<T, F, Fut>(installed: Option<&Handle>, make_future: F) -> Result<T, String>
where
    T: Send,
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = Result<T, String>>,
{
    let mut result = None;
    let slot = &mut result;
    drive(
        installed,
        Box::new(move || {
            off_frame_local(move || {
                let future = make_future();
                async move {
                    *slot = Some(future.await);
                }
            })
        }),
    )?;
    result.expect("database future completed without recording its result")
}

type Factory<'a> = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()> + 'a>> + Send + 'a>;

fn drive(installed: Option<&Handle>, make_future: Factory<'_>) -> Result<(), String> {
    match Handle::try_current() {
        Ok(current) if current.runtime_flavor() == RuntimeFlavor::MultiThread => {
            hand_off_and_block(|| on_this_thread(&current, make_future))
        }
        Ok(_) => on_a_scoped_thread(make_future),
        Err(_) => match installed {
            Some(runtime) => on_this_thread(runtime, make_future),
            None => on_a_scoped_thread(make_future),
        },
    }
}

fn refuses_blocking_work(runtime: &Handle) -> bool {
    matches!(
        runtime.spawn_blocking(|| ()).now_or_never(),
        Some(Err(error)) if error.is_cancelled()
    )
}

fn on_this_thread(runtime: &Handle, make_future: Factory<'_>) -> Result<(), String> {
    catch_unwind(AssertUnwindSafe(|| {
        let future = make_future();
        runtime.block_on(async { wait_on_this_thread(runtime, future) })
    }))
    .map_err(|payload| database_task_panicked(&*payload))?
}

struct ThreadWaker {
    thread: Thread,
    woken: AtomicBool,
}

impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::Release);
        self.thread.unpark();
    }
}

// WHY: a runtime that closes its blocking pool before the worker replacing this one has
// started strands this worker's core. Tokio then never shuts its timer driver down, so
// Tokio's own park would sleep forever and hold `Runtime::drop` with it. Only a park this
// thread bounds itself can notice.
fn wait_on_this_thread(
    runtime: &Handle,
    future: Pin<Box<dyn Future<Output = ()> + '_>>,
) -> Result<(), String> {
    // WHY: every poll below happens inside one Tokio poll, whose budget is never refilled.
    let mut future = pin!(tokio::task::unconstrained(future));
    let signal = Arc::new(ThreadWaker {
        thread: std::thread::current(),
        woken: AtomicBool::new(false),
    });
    let waker = Waker::from(signal.clone());
    let mut cx = Context::from_waker(&waker);
    loop {
        if future.as_mut().poll(&mut cx).is_ready() {
            return Ok(());
        }
        let mut parked_at = Instant::now();
        // WHY: a nested bridge can consume this thread's unpark token, so the flag decides.
        while !signal.woken.swap(false, Ordering::Acquire) {
            let waited = parked_at.elapsed();
            if waited < CLOSED_RUNTIME_CHECK {
                std::thread::park_timeout(CLOSED_RUNTIME_CHECK - waited);
            } else if refuses_blocking_work(runtime) {
                return Err("Database runtime is shutting down".to_string());
            } else {
                parked_at = Instant::now();
            }
        }
    }
}

fn on_a_scoped_thread(make_future: Factory<'_>) -> Result<(), String> {
    std::thread::scope(|scope| {
        scope
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| format!("Failed to start database runtime: {e}"))?
                    .block_on(make_future());
                Ok(())
            })
            .join()
            .map_err(|payload| database_task_panicked(&*payload))?
    })
}

fn database_task_panicked(payload: &(dyn Any + Send)) -> String {
    format!("Database task panicked: {}", panic_message(payload))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;
    use std::time::Duration;

    const WORKER: &str = "bridge-test-worker";

    fn runner_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name(WORKER)
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn factory_builds_a_local_future_before_runtime_entry_on_the_selected_thread() {
        let runtime = runner_runtime();
        let input = String::from("borrowed");
        for installed in [None, Some(runtime.handle())] {
            let output = bridge(installed, || {
                assert!(Handle::try_current().is_err());
                let created = thread::current().id();
                let local = std::rc::Rc::new(input.as_str());
                async move {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    assert_eq!(created, thread::current().id());
                    Ok((*local, created))
                }
            })
            .unwrap();
            assert!(std::ptr::eq(output.0, input.as_str()));
            assert_eq!(output.1 == thread::current().id(), installed.is_some());
        }
    }

    #[test]
    fn both_drivers_distinguish_factory_and_poll_panics_from_returned_errors() {
        let runtime = runner_runtime();
        for installed in [None, Some(runtime.handle())] {
            let factory = bridge(installed, || -> std::future::Ready<Result<(), String>> {
                panic!("factory")
            });
            assert_eq!(factory, Err("Database task panicked: factory".into()));
            let poll = bridge::<(), _, _>(installed, || async { panic!("poll") });
            assert_eq!(poll, Err("Database task panicked: poll".into()));
            let error = bridge::<(), _, _>(installed, || async { Err("unchanged".into()) });
            assert_eq!(error, Err("unchanged".into()));
        }
    }

    #[test]
    fn works_outside_any_runtime() {
        let out = run_db_blocking(|| async { Ok::<_, String>(7) });
        assert_eq!(out, Ok(7));
    }

    #[test]
    fn a_plain_thread_with_nothing_installed_takes_a_scoped_thread() {
        let ran_on = bridge(None, || async { Ok(thread::current().id()) }).unwrap();
        assert_ne!(ran_on, thread::current().id());
    }

    #[test]
    fn a_plain_thread_runs_the_future_on_itself_under_the_installed_runtime() {
        let runtime = runner_runtime();
        let caller = thread::current().id();
        for _ in 0..50 {
            let (ran_on, spawned_on) = bridge(Some(runtime.handle()), || async {
                tokio::time::sleep(Duration::from_millis(1)).await;
                let spawned_on =
                    tokio::spawn(async { thread::current().name().map(str::to_owned) })
                        .await
                        .unwrap();
                Ok((thread::current().id(), spawned_on))
            })
            .unwrap();
            assert_eq!(ran_on, caller);
            assert_eq!(spawned_on.as_deref(), Some(WORKER));
        }
    }

    #[test]
    fn a_nested_bridge_stays_on_the_plain_thread() {
        let runtime = runner_runtime();
        let handle = runtime.handle().clone();
        let inner_ran_on = bridge(Some(runtime.handle()), move || async move {
            bridge(Some(&handle), || async {
                tokio::time::sleep(Duration::from_millis(1)).await;
                Ok(thread::current().id())
            })
        })
        .unwrap();
        assert_eq!(inner_ran_on, thread::current().id());
    }

    #[test]
    fn a_panic_under_the_installed_runtime_comes_back_as_an_error() {
        let runtime = runner_runtime();
        let out: Result<(), String> = bridge(Some(runtime.handle()), || async {
            panic!("dirty pages should be empty for read txn");
            #[allow(unreachable_code)]
            Ok(())
        });
        let error = out.unwrap_err();
        assert!(
            error.contains("dirty pages should be empty for read txn"),
            "panic message must survive: {error}"
        );
        let next = bridge(Some(runtime.handle()), || async { Ok::<_, String>(23) });
        assert_eq!(next, Ok(23));
    }

    #[test]
    fn a_current_thread_runtime_is_refused_as_the_bridge_runtime() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        install_bridge_runtime(runtime.handle().clone());
        assert!(BRIDGE_RUNTIME.get().is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_worker_runs_the_future_on_itself_and_its_spawns_outlive_the_call() {
        let (caller, ran_on, spawned) = tokio::spawn(async {
            let caller = thread::current().id();
            let (ran_on, spawned) = run_db_blocking(|| async {
                let spawned = tokio::spawn(async {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    29
                });
                Ok::<_, String>((thread::current().id(), spawned))
            })
            .unwrap();
            (caller, ran_on, spawned)
        })
        .await
        .unwrap();
        assert_eq!(ran_on, caller);
        assert_eq!(spawned.await.unwrap(), 29);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_panic_on_a_worker_comes_back_as_an_error() {
        let out = tokio::spawn(async {
            run_db_blocking(|| async {
                panic!("a panic on the worker path");
                #[allow(unreachable_code)]
                Ok::<_, String>(0)
            })
        })
        .await
        .expect("the panic must not reach the task");
        assert!(out.unwrap_err().contains("a panic on the worker path"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn works_inside_spawn_blocking() {
        let out = tokio::task::spawn_blocking(|| run_db_blocking(|| async { Ok::<_, String>(17) }))
            .await
            .unwrap();
        assert_eq!(out, Ok(17));
    }

    #[test]
    fn panic_message_recovers_both_payload_shapes() {
        let formatted =
            std::panic::catch_unwind(|| panic!("a String payload: {}", 1 + 1)).unwrap_err();
        assert_eq!(panic_message(&*formatted), "a String payload: 2");
    }

    #[test]
    fn a_panicking_future_reports_what_it_panicked_with() {
        let out = run_db_blocking(|| async {
            panic!("dirty pages should be empty for read txn");
            #[allow(unreachable_code)]
            Ok::<_, String>(0)
        });
        let error = out.unwrap_err();
        assert!(
            error.contains("dirty pages should be empty for read txn"),
            "panic message must survive the join: {error}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_call_from_a_worker_leaves_the_runtime_running() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use std::time::Duration;

        let ticks = Arc::new(AtomicUsize::new(0));
        let ticker = tokio::spawn({
            let ticks = ticks.clone();
            async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    ticks.fetch_add(1, Ordering::SeqCst);
                }
            }
        });
        let ticked_during_call = tokio::spawn(async move {
            run_db_blocking(move || async move {
                let before = ticks.load(Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(300)).await;
                Ok::<_, String>(ticks.load(Ordering::SeqCst) - before)
            })
        })
        .await
        .unwrap()
        .unwrap();
        ticker.abort();
        assert!(
            ticked_during_call > 0,
            "the runtime's other tasks must keep running while a worker waits on the bridge"
        );
    }

    #[test]
    fn a_bridge_entered_after_the_runtime_began_dropping_does_not_hold_the_drop() {
        let runtime = runner_runtime();
        let (entered, has_entered) = std::sync::mpsc::channel();
        let (answer, answered) = std::sync::mpsc::channel();
        runtime.spawn(async move {
            let current = Handle::current();
            entered.send(()).unwrap();
            while !refuses_blocking_work(&current) {
                thread::sleep(Duration::from_millis(1));
            }
            let out = run_db_blocking(|| async {
                tokio::time::sleep(Duration::from_millis(1)).await;
                Ok::<_, String>(())
            });
            answer.send(out).unwrap();
        });
        has_entered.recv().unwrap();
        let (dropped, has_dropped) = std::sync::mpsc::channel();
        thread::spawn(move || {
            drop(runtime);
            dropped.send(()).unwrap();
        });
        has_dropped
            .recv_timeout(Duration::from_secs(10))
            .expect("the bridge held the runtime's drop");
        assert_eq!(
            answered.recv().unwrap(),
            Err("Database runtime is shutting down".to_string())
        );
    }

    #[test]
    fn a_bridge_racing_the_runtimes_drop_does_not_hold_it() {
        const ROUNDS: u64 = 200;
        for round in 0..ROUNDS {
            let runtime = runner_runtime();
            runtime
                .block_on(runtime.spawn_blocking(|| ()))
                .expect("an idle blocking thread is warm");
            let (entered, has_entered) = std::sync::mpsc::channel();
            runtime.spawn(async move {
                entered.send(()).unwrap();
                let _ = run_db_blocking(|| async {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    Ok::<_, String>(())
                });
            });
            has_entered.recv().unwrap();
            thread::sleep(Duration::from_micros(round % 10 * 5));
            let (dropped, has_dropped) = std::sync::mpsc::channel();
            thread::spawn(move || {
                drop(runtime);
                dropped.send(()).unwrap();
            });
            has_dropped
                .recv_timeout(Duration::from_secs(10))
                .unwrap_or_else(|_| panic!("the bridge held the runtime's drop in round {round}"));
        }
    }

    #[tokio::test]
    async fn works_on_current_thread_runtime() {
        let out = run_db_blocking(|| async { Ok::<_, String>(13) });
        assert_eq!(out, Ok(13));

        let ran_on = run_db_blocking(|| async { Ok(thread::current().id()) }).unwrap();
        assert_ne!(ran_on, thread::current().id());
    }

    #[tokio::test]
    async fn a_current_thread_runtime_ignores_the_installed_runtime() {
        let runtime = runner_runtime();
        let ran_on = bridge(Some(runtime.handle()), || async {
            tokio::time::sleep(Duration::from_millis(1)).await;
            Ok(thread::current().id())
        })
        .unwrap();
        assert_ne!(ran_on, thread::current().id());
        runtime.shutdown_background();
    }
}
