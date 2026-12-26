#[cfg(not(panic = "unwind"))]
compile_error!("In-process JavaScript cells require an unwind-enabled native build.");

pub mod ask;
mod targets;

pub use targets::read_targets;

pub use djs_embed;

use std::sync::Arc;
use std::time::Duration;

use djs_embed::{Error, HostFn, Image, Source};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError},
    time::{timeout_at, Instant},
};

use cairn_common::js_call::MAX_SOURCE_BYTES as SOURCE_LIMIT;
const ARENA_BYTES: usize = 64 * 1024 * 1024;
const CELL_FUEL: u64 = 50_000_000;
const ENTRY_MODULE: &str = "cell.ts";
const ENTRY_FUNCTION: &str = "cell";
const CELL_TIME: Duration = Duration::from_secs(90);
const LIVE_CELLS: usize = 16;
const LIVE_WAITERS: usize = 16;
const CPU_WORKERS: usize = 4;
const ADMISSION_WAIT: Duration = Duration::from_secs(5);

// WHY: builtin prototype constructors must be writable to be replaced, the
// replacement cannot be undone, and user code runs outside this script's scope.
const BOOTSTRAP: &str = r#"
(() => {
    'use strict';
    const deny = () => { throw new TypeError('Dynamic compilation is disabled'); };
    const descriptor = { value: deny, writable: false, configurable: false };
    for (const proto of [
        Object.getPrototypeOf(function() {}),
        Object.getPrototypeOf(function*() {}),
        Object.getPrototypeOf(async function() {}),
        Object.getPrototypeOf(async function*() {}),
    ]) {
        Object.defineProperty(proto, 'constructor', descriptor);
    }
    for (const name of ['eval', 'Function']) {
        Object.defineProperty(globalThis, name, descriptor);
    }
    const noMutation = () => { throw new TypeError('This binding is only available in run({js}).'); };
    const namespace = Object.create(null);
    for (const name of ['read', 'readMany', 'search', 'db', 'ask', 'write', 'run', 'waitFor']) {
        const internal = '__cairn_' + name;
        const fn = globalThis[internal];
        Object.defineProperty(namespace, name, { value: fn ?? noMutation, enumerable: true });
        delete globalThis[internal];
    }
    Object.defineProperty(globalThis, 'cairn', { value: Object.freeze(namespace) });
    for (const name of ['text', 'image', 'store', 'load', 'exit']) {
        if (typeof globalThis[name] === 'function') {
            Object.defineProperty(globalThis, name, {
                value: globalThis[name], writable: false, configurable: false,
            });
        }
    }
})();
"#;

fn build(body: &str, host_functions: Vec<HostFn>) -> Result<Image, Error> {
    let mut builder = Image::builder()
        .frozen_builtins(false)
        .memory(ARENA_BYTES)
        .fuel(CELL_FUEL)
        .source(Source::script("cairn-bootstrap.js", BOOTSTRAP));
    for binding in host_functions {
        builder = builder.host_fn(binding);
    }
    builder
        .source(Source::typescript_module(
            ENTRY_MODULE,
            format!("export async function {ENTRY_FUNCTION}() {{\n{body}\n}}"),
        ))
        .build()
}

struct CellPool {
    live: Arc<Semaphore>,
    waiters: Semaphore,
    cpu: Arc<Semaphore>,
}

impl CellPool {
    fn new(live: usize, waiters: usize, cpu: usize) -> Self {
        Self {
            live: Arc::new(Semaphore::new(live)),
            waiters: Semaphore::new(waiters),
            cpu: Arc::new(Semaphore::new(cpu)),
        }
    }

    async fn admit(
        &self,
        deadline: Instant,
        wait: Duration,
    ) -> Result<OwnedSemaphorePermit, Error> {
        let now = Instant::now();
        if now >= deadline {
            return Err(Error::Deadline);
        }
        match Arc::clone(&self.live).try_acquire_owned() {
            Ok(permit) => return Ok(permit),
            Err(TryAcquireError::NoPermits) => {}
            Err(TryAcquireError::Closed) => return Err(cell_busy()),
        }
        let _waiter = self.waiters.try_acquire().map_err(|_| cell_busy())?;
        let wait_until = (now + wait).min(deadline);
        let admission = timeout_at(wait_until, Arc::clone(&self.live).acquire_owned()).await;
        if Instant::now() >= deadline {
            return Err(Error::Deadline);
        }
        if Instant::now() >= wait_until {
            return Err(cell_busy());
        }
        admission.map_err(|_| cell_busy())?.map_err(|_| cell_busy())
    }
}

fn cell_busy() -> Error {
    Error::Usage("In-process JavaScript cells are busy; retry after another cell finishes.".into())
}

async fn prepare(
    body: &str,
    deadline: Instant,
    pool: &CellPool,
    host_functions: Vec<HostFn>,
) -> Result<(Image, Arc<OwnedSemaphorePermit>), Error> {
    if body.len() > SOURCE_LIMIT {
        return Err(Error::Usage("JavaScript source exceeds 128 KiB".into()));
    }
    let permit = Arc::new(pool.admit(deadline, ADMISSION_WAIT).await?);
    let body = body.to_owned();
    let image = on_worker(&pool.cpu, deadline, Arc::clone(&permit), move || {
        build(&body, host_functions)
    })
    .await?;
    if Instant::now() >= deadline {
        return Err(Error::Deadline);
    }
    Ok((image, permit))
}

const HOST_CALL_LIMIT: usize = 64;
const HOST_IN_FLIGHT_LIMIT: usize = 8;
const VALUE_BYTES: usize = 1024 * 1024;
const DATA_REPLY_BYTES: usize = 12 * VALUE_BYTES;
const TOTAL_CROSSING_BYTES: usize = 16 * VALUE_BYTES;
const ARGUMENT_LIMIT: usize = 8;
const END_DRAIN: Duration = Duration::from_secs(2);

struct Invocation {
    function: u32,
    args: Vec<djs_embed::Data>,
}

enum HostReply {
    Value(djs_embed::Data),
    Throw(djs_embed::Throw),
    Abort(Error),
    Exit,
}

struct PendingCall {
    id: djs_embed::CallId,
    request: Invocation,
}

type Reply = (djs_embed::CallId, u32, HostReply);

enum Event {
    Yield,
    Done(djs_embed::Data),
    Sync(PendingCall),
    Invoke(Vec<PendingCall>),
}

struct Driver {
    vm: djs_embed::Instance,
    crossings: usize,
    calls: usize,
}

impl Driver {
    fn charge(&mut self, size: usize, value_limit: usize) -> Result<(), Error> {
        if size > value_limit || size > TOTAL_CROSSING_BYTES.saturating_sub(self.crossings) {
            return Err(Error::Data("JavaScript host value budget exceeded".into()));
        }
        self.crossings += size;
        Ok(())
    }

    fn step(&mut self, in_flight: usize, reply: Option<Reply>) -> Result<Event, Error> {
        use djs_embed::{Step, Value};
        if let Some((id, function, reply)) = reply {
            match reply {
                HostReply::Abort(error) => {
                    self.vm.abort();
                    return Err(error);
                }
                HostReply::Exit => {
                    self.vm.abort();
                    return Ok(Event::Done(djs_embed::Data::Undefined));
                }
                HostReply::Throw(reason) => {
                    self.charge(reason.message.len(), VALUE_BYTES)?;
                    self.vm.resolve(id, Err(reason))?;
                }
                HostReply::Value(value) => {
                    let run_handle = match &value {
                        djs_embed::Data::Object(fields) if function == Binding::Run as u32 => {
                            fields.iter().find_map(|(key, value)| {
                                (key == "handle").then(|| value.as_str()).flatten()
                            })
                        }
                        _ => None,
                    };
                    let wire = value.to_wire();
                    let binding = [
                        Binding::Read,
                        Binding::ReadMany,
                        Binding::Search,
                        Binding::Db,
                        Binding::Run,
                    ]
                    .into_iter()
                    .find(|binding| *binding as u32 == function);
                    if let Some(binding) = binding {
                        let (limit, scope) = if wire.len() > DATA_REPLY_BYTES {
                            (DATA_REPLY_BYTES, "encoded reply")
                        } else {
                            (TOTAL_CROSSING_BYTES, "aggregate host crossing")
                        };
                        self.charge(wire.len(), DATA_REPLY_BYTES).map_err(|_| {
                            let recovery = run_handle
                                .map(|handle| format!("; recover the batch at {handle}"))
                                .unwrap_or_default();
                            Error::Data(format!(
                                "cairn.{binding} exceeded the {limit}-byte {scope} ceiling{recovery}"
                            ))
                        })?;
                    } else {
                        self.charge(wire.len(), VALUE_BYTES)?;
                    }
                    self.vm.resolve(id, Ok(Value::Wire(&wire)))?;
                }
            }
        }
        let (ids, sync) = match self.vm.step()? {
            Step::Yield => return Ok(Event::Yield),
            Step::Done => {
                let wire = self.vm.result()?.to_wire()?;
                self.charge(wire.len(), VALUE_BYTES)?;
                return Ok(Event::Done(djs_embed::Data::from_wire(&wire)?));
            }
            Step::HostCall(id) => (vec![id], true),
            Step::Wait(ids) => (ids, false),
        };
        if !sync {
            if ids.len() > HOST_CALL_LIMIT.saturating_sub(self.calls)
                || ids.len() > HOST_IN_FLIGHT_LIMIT.saturating_sub(in_flight)
            {
                return Err(Error::Usage("JavaScript host call limit exceeded".into()));
            }
            self.calls += ids.len();
        }
        let mut requests = Vec::with_capacity(ids.len());
        for id in ids {
            let call = self.vm.host_call(id)?;
            if call.len() > ARGUMENT_LIMIT {
                return Err(Error::Usage("too many JavaScript host arguments".into()));
            }
            let function = call.fn_id();
            let mut args = Vec::with_capacity(call.len());
            // WHY: a wire copy can reach the VM arena size, so the 1 MiB crossing check runs
            // before the Data tree is built.
            for index in 0..call.len() {
                let wire = self.vm.host_call(id)?.arg(index).to_wire()?;
                self.charge(wire.len(), VALUE_BYTES)?;
                args.push(djs_embed::Data::from_wire(&wire)?);
            }
            if !sync && function == Binding::ReadMany as u32 {
                let items = args
                    .first()
                    .and_then(djs_embed::Data::as_array)
                    .map_or(0, <[_]>::len);
                let extra = items.saturating_sub(1);
                if extra > HOST_CALL_LIMIT.saturating_sub(self.calls) {
                    return Err(Error::Usage(
                        "JavaScript host call limit exceeded by readMany targets".into(),
                    ));
                }
                self.calls += extra;
            }
            requests.push(PendingCall {
                id,
                request: Invocation { function, args },
            });
        }
        if sync {
            return requests
                .pop()
                .map(Event::Sync)
                .ok_or_else(|| Error::Usage("missing synchronous host call".into()));
        }
        Ok(Event::Invoke(requests))
    }
}

async fn on_worker<T: Send + 'static>(
    cpu: &Arc<Semaphore>,
    deadline: Instant,
    permit: Arc<OwnedSemaphorePermit>,
    work: impl FnOnce() -> Result<T, Error> + Send + 'static,
) -> Result<T, Error> {
    let cpu = timeout_at(deadline, Arc::clone(cpu).acquire_owned())
        .await
        .map_err(|_| Error::Deadline)?
        .map_err(|_| Error::Panicked("JavaScript worker pool closed".into()))?;
    let worker = tokio::task::spawn_blocking(move || {
        let _cpu = cpu;
        let result = if Instant::now() >= deadline {
            drop(work);
            Err(Error::Deadline)
        } else {
            let result = work();
            if Instant::now() >= deadline {
                Err(Error::Deadline)
            } else {
                result
            }
        };
        // WHY: an abandoned join result can still own the VM after the worker exits.
        (result, permit)
    });
    let (result, _permit) = timeout_at(deadline, worker)
        .await
        .map_err(|_| Error::Deadline)?
        .map_err(|_| Error::Panicked("JavaScript worker failed".into()))?;
    result
}

async fn drive<F>(
    image: Image,
    permit: Arc<OwnedSemaphorePermit>,
    pool: &CellPool,
    deadline: Instant,
    mut host: impl FnMut(Invocation) -> F,
    on_end: impl FnOnce(),
) -> Result<djs_embed::Data, Error>
where
    F: std::future::Future<Output = HostReply>,
{
    use futures_util::{stream::FuturesUnordered, FutureExt, StreamExt};

    let mut driver = on_worker(&pool.cpu, deadline, Arc::clone(&permit), move || {
        let mut vm = image.instantiate(djs_embed::Limits {
            memory: ARENA_BYTES,
            fuel: CELL_FUEL,
            deadline: Some(deadline.saturating_duration_since(Instant::now())),
            ..djs_embed::Limits::default()
        })?;
        vm.start_export(ENTRY_MODULE, ENTRY_FUNCTION, &[])?;
        Ok(Driver {
            vm,
            crossings: 0,
            calls: 0,
        })
    })
    .await?;
    let mut pending = FuturesUnordered::new();
    let result: Result<djs_embed::Data, Error> = async {
        let mut reply = None;
        loop {
            let count = pending.len();
            let (next, event) = on_worker(&pool.cpu, deadline, Arc::clone(&permit), move || {
                let event = driver.step(count, reply)?;
                Ok((driver, event))
            })
            .await?;
            driver = next;
            match event {
                Event::Done(result) => return Ok(result),
                Event::Yield => {
                    reply = pending.next().now_or_never().flatten();
                    tokio::task::yield_now().await;
                }
                Event::Sync(call) => {
                    let function = call.request.function;
                    let value = tokio::time::timeout_at(deadline, host(call.request))
                        .await
                        .map_err(|_| Error::Deadline)?;
                    reply = Some((call.id, function, value));
                }
                Event::Invoke(calls) => {
                    for call in calls {
                        let function = call.request.function;
                        let future = host(call.request);
                        pending.push(async move { (call.id, function, future.await) });
                    }
                    reply = tokio::time::timeout_at(deadline, pending.next())
                        .await
                        .map_err(|_| Error::Deadline)?;
                    if reply.is_none() {
                        return Err(Error::NeverSettles);
                    }
                }
            }
        }
    }
    .await;
    if !pending.is_empty() {
        on_end();
        let _ = tokio::time::timeout(END_DRAIN, async { while pending.next().await.is_some() {} })
            .await;
    }
    result
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Profile {
    ReadOnly,
    Full,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u32)]
pub enum Binding {
    Text = 1,
    Exit,
    Image,
    Store,
    Load,
    Read,
    ReadMany,
    Search,
    Db,
    Write,
    Run,
    WaitFor,
    Ask,
}

impl std::fmt::Display for Binding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Read => "read",
            Self::ReadMany => "readMany",
            Self::Search => "search",
            Self::Db => "db",
            Self::Run => "run",
            _ => return write!(f, "{self:?}"),
        })
    }
}

impl Binding {
    const LOCAL: [(Self, &str); 5] = [
        (Self::Text, "text"),
        (Self::Exit, "exit"),
        (Self::Image, "image"),
        (Self::Store, "store"),
        (Self::Load, "load"),
    ];
    const READ: [(Self, &str); 5] = [
        (Self::Read, "__cairn_read"),
        (Self::ReadMany, "__cairn_readMany"),
        (Self::Search, "__cairn_search"),
        (Self::Db, "__cairn_db"),
        (Self::Ask, "__cairn_ask"),
    ];
    const FULL: [(Self, &str); 3] = [
        (Self::Write, "__cairn_write"),
        (Self::Run, "__cairn_run"),
        (Self::WaitFor, "__cairn_waitFor"),
    ];

    fn allowed(profile: Profile) -> impl Iterator<Item = (Self, &'static str)> {
        let full = if profile == Profile::Full {
            Self::FULL.as_slice()
        } else {
            &[]
        };
        Self::LOCAL
            .into_iter()
            .chain(Self::READ)
            .chain(full.iter().copied())
    }
}

pub enum BindingResult {
    Data(djs_embed::Data),
    Image(cairn_common::read::ImageBlock),
}

pub async fn execute<F>(
    body: &str,
    profile: Profile,
    call: impl FnMut(Binding, Vec<djs_embed::Data>, Instant) -> F,
    on_end: impl FnOnce(),
) -> cairn_common::js_call::CellEnvelope
where
    F: std::future::Future<Output = Result<BindingResult, String>>,
{
    static POOL: std::sync::OnceLock<CellPool> = std::sync::OnceLock::new();
    let pool = POOL.get_or_init(|| CellPool::new(LIVE_CELLS, LIVE_WAITERS, CPU_WORKERS));
    execute_in(pool, body, profile, call, on_end).await
}

async fn execute_in<F>(
    pool: &CellPool,
    body: &str,
    profile: Profile,
    mut call: impl FnMut(Binding, Vec<djs_embed::Data>, Instant) -> F,
    on_end: impl FnOnce(),
) -> cairn_common::js_call::CellEnvelope
where
    F: std::future::Future<Output = Result<BindingResult, String>>,
{
    let deadline = Instant::now() + CELL_TIME;
    let functions = Binding::allowed(profile)
        .map(|(binding, name)| {
            if matches!(
                binding,
                Binding::Text | Binding::Exit | Binding::Image | Binding::Store | Binding::Load
            ) {
                HostFn::sync(binding as u32, name)
            } else {
                HostFn::asynchronous(binding as u32, name)
            }
        })
        .collect();
    let output = std::sync::Mutex::new(Output::default());
    let result = match prepare(body, deadline, pool, functions).await {
        Err(error) => Err(error),
        Ok((image, permit)) => {
            drive(
                image,
                permit,
                pool,
                deadline,
                |request| {
                    let binding = Binding::allowed(profile).find_map(|(binding, _)| {
                        (binding as u32 == request.function).then_some(binding)
                    });
                    let mut args = Some(request.args);
                    let external = match binding {
                        Some(Binding::Text | Binding::Exit) | None => None,
                        Some(binding) => {
                            Some(call(binding, args.take().unwrap_or_default(), deadline))
                        }
                    };
                    let output = &output;
                    async move {
                        let value = match (binding, external) {
                            (Some(Binding::Exit), _) => return HostReply::Exit,
                            (Some(Binding::Text), _) => {
                                let value = args
                                    .unwrap_or_default()
                                    .into_iter()
                                    .next()
                                    .unwrap_or_default();
                                return emission_reply(
                                    output
                                        .lock()
                                        .unwrap_or_else(|error| error.into_inner())
                                        .text(value),
                                );
                            }
                            (_, Some(future)) => match future.await {
                                Ok(BindingResult::Data(data)) => Ok(data),
                                Ok(BindingResult::Image(image)) => {
                                    return emission_reply(
                                        output
                                            .lock()
                                            .unwrap_or_else(|error| error.into_inner())
                                            .image(image),
                                    )
                                }
                                Err(error) => Err(error),
                            },
                            _ => Err("Unknown JavaScript host binding.".into()),
                        };
                        match value {
                            Ok(data) => HostReply::Value(data),
                            Err(error) => HostReply::Throw(djs_embed::Throw::error(error)),
                        }
                    }
                },
                on_end,
            )
            .await
        }
    };
    output
        .into_inner()
        .unwrap_or_else(|error| error.into_inner())
        .finish(result)
}

fn emission_reply(result: Result<(), Error>) -> HostReply {
    match result {
        Ok(()) => HostReply::Value(djs_embed::Data::Undefined),
        Err(error @ Error::Usage(_)) => HostReply::Abort(error),
        Err(error) => HostReply::Throw(djs_embed::Throw::error(error.to_string())),
    }
}

const OUTPUT_TEXT_LIMIT: usize = 64 * 1024;
const OUTPUT_IMAGE_LIMIT: usize = 8;
const OUTPUT_IMAGE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Default)]
struct Output {
    result: cairn_common::js_call::CellEnvelope,
    image_bytes: usize,
}

impl Output {
    pub fn text(&mut self, value: djs_embed::Data) -> Result<(), Error> {
        let text = match value {
            djs_embed::Data::String(text) => text,
            djs_embed::Data::Undefined => "undefined".to_owned(),
            value => serde_json::to_string(&to_json(value)?)
                .map_err(|error| Error::Data(error.to_string()))?,
        };
        let extra = text
            .len()
            .saturating_add(usize::from(!self.result.text.is_empty()));
        if extra > OUTPUT_TEXT_LIMIT.saturating_sub(self.result.text.len()) {
            return Err(Error::Usage("JavaScript text output exceeds 64 KiB".into()));
        }
        if !self.result.text.is_empty() {
            self.result.text.push('\n');
        }
        self.result.text.push_str(&text);
        Ok(())
    }

    pub fn image(&mut self, mut image: cairn_common::read::ImageBlock) -> Result<(), Error> {
        if self.result.images.len() >= OUTPUT_IMAGE_LIMIT
            || image.data.len() > OUTPUT_IMAGE_BYTES.saturating_sub(self.image_bytes)
        {
            return Err(Error::Usage(
                "JavaScript image output budget exceeded".into(),
            ));
        }
        if let Some(uri) = image.uri.as_deref() {
            self.text(djs_embed::Data::String(format!("![image]({uri})")))?;
        }
        self.image_bytes += image.data.len();
        image.at = Some(self.result.text.len());
        self.result.images.push(image);
        Ok(())
    }

    pub fn finish(
        mut self,
        result: Result<djs_embed::Data, Error>,
    ) -> cairn_common::js_call::CellEnvelope {
        let result = result.and_then(|value| {
            if value.is_undefined() {
                Ok(())
            } else {
                self.text(value)
            }
        });
        if let Err(error) = result {
            let detail = match error {
                Error::Panicked(_) | Error::Poisoned => "the JavaScript engine failed".into(),
                error => error.to_string(),
            };
            let detail = cairn_common::read::elide_tail_biased(&detail, 1024);
            self.result.text.push_str("\nJavaScript cell failed: ");
            self.result.text.push_str(&detail);
            self.result.js_failed = true;
        }
        self.result
    }
}

pub fn from_json(value: serde_json::Value) -> Result<djs_embed::Data, String> {
    use djs_embed::Data;
    use serde_json::Value;
    match value {
        Value::Null => Ok(Data::Null),
        Value::Bool(value) => Ok(Data::Bool(value)),
        Value::Number(value) => value
            .as_f64()
            .map(Data::Number)
            .ok_or_else(|| "JSON number is outside the JavaScript number range.".into()),
        Value::String(value) => Ok(Data::String(value)),
        Value::Array(values) => values
            .into_iter()
            .map(from_json)
            .collect::<Result<_, _>>()
            .map(Data::Array),
        Value::Object(entries) => entries
            .into_iter()
            .map(|(key, value)| Ok((key, from_json(value)?)))
            .collect::<Result<_, _>>()
            .map(Data::Object),
    }
}

pub fn to_json(value: djs_embed::Data) -> Result<serde_json::Value, Error> {
    use djs_embed::Data;
    use serde_json::Value;
    match value {
        Data::Undefined | Data::Null | Data::Hole => Ok(Value::Null),
        Data::Bool(value) => Ok(Value::Bool(value)),
        Data::Number(value) if value.fract() == 0.0 && value.abs() <= 9_007_199_254_740_991.0 => {
            Ok(Value::from(value as i64))
        }
        Data::Number(value) => {
            Ok(serde_json::Number::from_f64(value).map_or(Value::Null, Value::Number))
        }
        Data::String(value) => Ok(Value::String(value)),
        Data::Array(values) => values
            .into_iter()
            .map(to_json)
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        Data::Object(entries) => entries
            .into_iter()
            .filter(|(_, value)| !value.is_undefined())
            .map(|(key, value)| Ok((key, to_json(value)?)))
            .collect::<Result<serde_json::Map<_, _>, Error>>()
            .map(Value::Object),
        Data::Bytes(_) => Err(Error::Data("byte arrays are not JSON values".into())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use djs_embed::{Data, Limits};

    const CELL_TIME: Duration = Duration::from_secs(5);

    fn evaluate(image: &Image, limits: Limits) -> Result<Data, Error> {
        image
            .instantiate(limits)?
            .call_export(ENTRY_MODULE, ENTRY_FUNCTION, &[], |_| {
                panic!("unexpected host call")
            })
    }

    #[tokio::test]
    async fn source_budget_and_typed_async_return() {
        let pool = CellPool::new(1, 1, 1);
        let deadline = Instant::now() + CELL_TIME;
        let too_large = " ".repeat(SOURCE_LIMIT + 1);
        assert!(matches!(
            prepare(&too_large, deadline, &pool, vec![]).await,
            Err(Error::Usage(_))
        ));
        let (image, permit) = prepare(
            "const n: number = await Promise.resolve(42); return n;",
            deadline,
            &pool,
            vec![],
        )
        .await
        .unwrap();
        assert!(matches!(
            evaluate(&image, Limits::default()),
            Ok(Data::Number(42.0))
        ));
        assert_eq!(pool.live.available_permits(), 0);
        drop(image);
        drop(permit);
        assert_eq!(pool.live.available_permits(), 1);
    }

    #[tokio::test]
    async fn separately_parsed_bootstrap_owns_the_bindings() {
        let source = r#"
            return 42;
        }
        let replaced = false;
        try {
            Object.defineProperty(globalThis, 'text', {value: () => {}});
            replaced = true;
        } catch {}
        if (replaced) throw new Error('trusted text binding changed');
        function tail() {
        "#;
        let result = execute(
            source,
            Profile::ReadOnly,
            |_, _, _| async {
                panic!("unexpected tool call");
            },
            || {},
        )
        .await;
        assert!(!result.js_failed, "{}", result.text);
        assert_eq!(result.text, "42");
    }

    #[test]
    fn imports_and_dynamic_compilation_are_denied() {
        for name in ["other.ts", ENTRY_MODULE] {
            let static_import = format!("}}\nimport '{name}';\nfunction tail() {{");
            assert!(matches!(
                build(&static_import, vec![]),
                Err(Error::Load { .. })
            ));
            let dynamic_import = format!(
                "try {{ await import('{name}'); }} catch (e) {{ return String(e).includes('no module loader'); }}"
            );
            assert!(matches!(
                evaluate(&build(&dynamic_import, vec![]).unwrap(), Limits::default()),
                Ok(Data::Bool(true))
            ));
        }
        let image = build(
            r#"
            for (const check of [
                () => eval('1'),
                () => (0, eval)('1'),
                () => Function('return 1'),
                () => (function() {}).constructor('return 1'),
                () => (function*() {}).constructor('return 1'),
                () => (async function() {}).constructor('return 1'),
                () => (async function*() {}).constructor('return 1'),
            ]) {
                try { check(); }
                catch (e) {
                    if (String(e).includes('Dynamic compilation is disabled')) continue;
                    throw e;
                }
                throw new Error('missing code generation guard');
            }
            return true;
            "#,
            vec![],
        )
        .unwrap();
        assert!(matches!(
            evaluate(&image, Limits::default()),
            Ok(Data::Bool(true))
        ));
    }

    #[tokio::test]
    async fn read_profile_mutation_stubs_and_ordered_image_binding() {
        let read = execute(
            r#"
            for (const name of ["write", "run", "waitFor"]) {
                if (globalThis["__cairn_" + name] !== undefined) throw new Error("unexpected host alias");
                try { (globalThis.cairn as any)[name]([]); }
                catch (e) {
                    if (String(e).includes("run({js})")) continue;
                    throw e;
                }
                throw new Error("missing read-only refusal");
            }
            if (globalThis.__cairn_ask !== undefined) throw new Error("unexpected host alias");
            return [await cairn.ask("q"), "use run({js})"];
            "#,
            Profile::ReadOnly,
            |binding, _, _| async move {
                assert_eq!(binding, Binding::Ask, "read-only mutation reached dispatch");
                Ok(BindingResult::Data(Data::from("asked")))
            },
            || {},
        )
        .await;
        assert!(!read.js_failed, "{}", read.text);
        assert!(read.text.contains("asked"));
        assert!(read.text.contains("run({js})"));

        let full = execute(
            "text('before'); image('stored'); return await cairn.run([]);",
            Profile::Full,
            |binding, _, _| async move {
                match binding {
                    Binding::Image => Ok(BindingResult::Image(
                        cairn_common::read::ImageBlock::inline("image/png", "data"),
                    )),
                    Binding::Run => Ok(BindingResult::Data(Data::from("after"))),
                    _ => panic!("unexpected binding"),
                }
            },
            || {},
        )
        .await;
        assert!(!full.js_failed, "{}", full.text);
        assert_eq!(full.text, "before\nafter");
        assert_eq!(full.images[0].at, Some("before".len()));
    }

    #[tokio::test]
    async fn output_budget_stops_the_cell_but_keeps_earlier_emissions() {
        let result = execute(
            "text('prior'); try { text('x'.repeat(65536)); } catch {} return 'unreachable';",
            Profile::ReadOnly,
            |_, _, _| async { panic!("unexpected tool call") },
            || {},
        )
        .await;
        assert!(result.js_failed);
        assert!(result.text.starts_with("prior\n"));
        assert!(!result.text.contains("unreachable"));
    }

    #[test]
    fn emissions_keep_image_positions_and_use_one_formatter() {
        let mut output = Output::default();
        output.text(Data::String("before".into())).unwrap();
        output
            .image(cairn_common::read::ImageBlock::inline("image/png", "data"))
            .unwrap();
        let result = output.finish(Ok(Data::object([("count", Data::from(2))])));
        assert_eq!(result.text, "before\n{\"count\":2}");
        assert_eq!(result.images[0].at, Some("before".len()));
        assert!(!result.js_failed);

        let mut output = Output::default();
        output.text(Data::String("prior".into())).unwrap();
        let result = output.finish(Err(Error::Deadline));
        assert!(result.js_failed);
        assert!(result.text.starts_with("prior\n"));
    }

    #[test]
    fn no_ambient_io_globals() {
        let image = build(
            "return ['process', 'require', 'fetch', 'Bun', 'Deno', 'WebSocket'].every(k => globalThis[k] === undefined);",
            vec![],
        )
        .unwrap();
        assert!(matches!(
            evaluate(&image, Limits::default()),
            Ok(Data::Bool(true))
        ));
    }

    #[test]
    fn local_emissions_do_not_spend_dispatch_capacity() {
        let image = build(
            "for (let i = 0; i < 65; i++) text(i);",
            vec![HostFn::sync(Binding::Text as u32, "text")],
        )
        .unwrap();
        let mut vm = image.instantiate(Limits::default()).unwrap();
        vm.start_export(ENTRY_MODULE, ENTRY_FUNCTION, &[]).unwrap();
        let mut driver = Driver {
            vm,
            crossings: 0,
            calls: HOST_CALL_LIMIT,
        };
        let mut reply = None;
        for i in 0..65 {
            let Event::Sync(call) = driver.step(HOST_IN_FLIGHT_LIMIT, reply).unwrap() else {
                panic!("expected a synchronous text call");
            };
            assert_eq!(call.request.args[0].as_f64(), Some(f64::from(i)));
            reply = Some((
                call.id,
                call.request.function,
                HostReply::Value(Data::Undefined),
            ));
        }
        assert!(matches!(
            driver.step(HOST_IN_FLIGHT_LIMIT, reply).unwrap(),
            Event::Done(Data::Undefined)
        ));
        assert_eq!(driver.calls, HOST_CALL_LIMIT);
    }

    #[tokio::test]
    async fn parallel_host_limit_precedes_admission() {
        let pool = CellPool::new(1, 1, 1);
        let deadline = Instant::now() + CELL_TIME;
        let (image, permit) = prepare(
            "await Promise.all(Array.from({length: 9}, () => child()));",
            deadline,
            &pool,
            vec![HostFn::asynchronous(3, "child")],
        )
        .await
        .unwrap();
        let result = drive(
            image,
            permit,
            &pool,
            deadline,
            |_| -> std::future::Ready<HostReply> {
                panic!("host call was admitted after exceeding the in-flight limit");
            },
            || {},
        )
        .await;
        assert!(matches!(result, Err(Error::Usage(_))));
    }

    #[tokio::test]
    async fn promises_overlap_and_resolve_by_call_id() {
        let pool = CellPool::new(1, 1, 1);
        let deadline = Instant::now() + CELL_TIME;
        let (image, permit) = prepare(
            "const [a, b] = await Promise.all([child(2), child(5)]); return 10 * a + b;",
            deadline,
            &pool,
            vec![HostFn::asynchronous(3, "child")],
        )
        .await
        .unwrap();
        let (release, wait) = tokio::sync::oneshot::channel();
        let mut release = Some(release);
        let mut wait = Some(wait);
        let result = drive(
            image,
            permit,
            &pool,
            deadline,
            |call| {
                assert_eq!(call.function, 3);
                let n = call.args[0].as_f64().unwrap();
                let (release, wait) = if n == 2.0 {
                    (None, wait.take())
                } else {
                    (release.take(), None)
                };
                async move {
                    if let Some(wait) = wait {
                        wait.await.unwrap();
                    }
                    if let Some(release) = release {
                        release.send(()).unwrap();
                    }
                    HostReply::Value(Data::Number(n))
                }
            },
            || {},
        )
        .await;
        assert!(matches!(result, Ok(Data::Number(25.0))));
    }

    #[tokio::test]
    async fn data_reply_allowance_is_directional_and_shared() {
        let pool = CellPool::new(1, 1, 1);
        for source in [
            "await other();",
            "await oversizedRun();",
            "await readMany(['x'.repeat(1048577)]);",
            "await Promise.all([readMany(['a']), readMany(['b']), readMany(['pending'])]);",
        ] {
            let concurrent = source.contains("Promise.all");
            let oversized = source.contains("oversized");
            let deadline = Instant::now() + CELL_TIME;
            let (image, permit) = prepare(
                source,
                deadline,
                &pool,
                vec![
                    HostFn::asynchronous(Binding::ReadMany as u32, "readMany"),
                    HostFn::asynchronous(Binding::Load as u32, "other"),
                    HostFn::asynchronous(Binding::Run as u32, "oversizedRun"),
                ],
            )
            .await
            .unwrap();
            let barrier = Arc::new(tokio::sync::Barrier::new(3));
            let (interrupt, interrupted) = tokio::sync::watch::channel(false);
            let mut admitted = 0;
            let settled = std::sync::atomic::AtomicBool::new(false);
            let result = drive(
                image,
                permit,
                &pool,
                deadline,
                |call| {
                    admitted += 1;
                    let barrier = Arc::clone(&barrier);
                    let mut interrupted = interrupted.clone();
                    let settled = &settled;
                    async move {
                        let size = if oversized { 13 } else { 9 };
                        let value = Data::String("x".repeat(size * VALUE_BYTES));
                        if concurrent {
                            barrier.wait().await;
                            if call.args[0].as_array().unwrap()[0].as_str() == Some("pending") {
                                interrupted.changed().await.unwrap();
                                settled.store(true, std::sync::atomic::Ordering::Relaxed);
                            }
                        }
                        if oversized {
                            HostReply::Value(Data::Object(vec![
                                ("text".into(), value),
                                ("handle".into(), Data::String("cairn:~/batches/7".into())),
                            ]))
                        } else {
                            HostReply::Value(value)
                        }
                    }
                },
                || interrupt.send(true).unwrap(),
            )
            .await;
            let expected = if oversized {
                "cairn.run exceeded the 12582912-byte encoded reply ceiling; recover the batch at cairn:~/batches/7"
            } else if concurrent {
                "cairn.readMany exceeded the 16777216-byte aggregate host crossing ceiling"
            } else {
                "JavaScript host value budget exceeded"
            };
            assert!(
                matches!(result, Err(Error::Data(ref message)) if message == expected),
                "{source}: {result:?}"
            );
            assert_eq!(
                admitted,
                if concurrent {
                    3
                } else {
                    usize::from(oversized || source.contains("other"))
                }
            );
            assert_eq!(
                settled.load(std::sync::atomic::Ordering::Relaxed),
                concurrent
            );
        }
    }

    #[tokio::test]
    async fn exit_stops_the_entry_and_throw_rejects() {
        let pool = CellPool::new(1, 1, 1);
        let deadline = Instant::now() + CELL_TIME;
        let (image, permit) = prepare(
            "try { await child(); } catch (e) { if (String(e).includes('denied')) stop(); } return 1;",
            deadline,
            &pool,
            vec![HostFn::asynchronous(1, "child"), HostFn::sync(2, "stop")],
        )
        .await
        .unwrap();
        let result = drive(
            image,
            permit,
            &pool,
            deadline,
            |call| async move {
                match call.function {
                    1 => HostReply::Throw(djs_embed::Throw::error("denied")),
                    2 => HostReply::Exit,
                    _ => panic!("unexpected binding"),
                }
            },
            || panic!("nothing was in flight"),
        )
        .await;
        assert!(matches!(result, Ok(Data::Undefined)));
    }

    #[tokio::test]
    async fn exit_interrupts_and_drains_in_flight_calls() {
        let pool = CellPool::new(1, 1, 1);
        let deadline = Instant::now() + CELL_TIME;
        let (image, permit) = prepare(
            "slow(); await fast(); stop();",
            deadline,
            &pool,
            vec![
                HostFn::asynchronous(1, "slow"),
                HostFn::asynchronous(2, "fast"),
                HostFn::sync(3, "stop"),
            ],
        )
        .await
        .unwrap();
        let (interrupt, interrupted) = tokio::sync::watch::channel(false);
        let settled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let result = drive(
            image,
            permit,
            &pool,
            deadline,
            |call| {
                let mut interrupted = interrupted.clone();
                let settled = Arc::clone(&settled);
                async move {
                    match call.function {
                        1 => {
                            interrupted.wait_for(|fired| *fired).await.unwrap();
                            settled.store(true, std::sync::atomic::Ordering::SeqCst);
                            HostReply::Throw(djs_embed::Throw::error("interrupted"))
                        }
                        2 => HostReply::Value(Data::Undefined),
                        _ => HostReply::Exit,
                    }
                }
            },
            move || {
                interrupt.send(true).unwrap();
            },
        )
        .await;
        assert!(matches!(result, Ok(Data::Undefined)));
        assert!(settled.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[test]
    fn compiler_depth_and_large_literal() {
        let nested = format!("return {}1{};", "(".repeat(800), ")".repeat(800));
        assert!(matches!(build(&nested, vec![]), Err(Error::Syntax { .. })));
        let body = format!("return '{}'.length;", "x".repeat(130_000));
        assert!(body.len() < SOURCE_LIMIT);
        assert!(matches!(
            evaluate(&build(&body, vec![]).unwrap(), Limits::default()),
            Ok(Data::Number(130_000.0))
        ));
    }

    #[test]
    fn arena_exhaustion_does_not_affect_another_cell() {
        let alloc = build("return new Uint8Array(8 * 1024 * 1024);", vec![]).unwrap();
        let limits = Limits {
            memory: 4 * 1024 * 1024,
            ..Limits::default()
        };
        assert!(matches!(evaluate(&alloc, limits), Err(Error::OutOfMemory)));
        assert!(matches!(
            evaluate(&build("return 1;", vec![]).unwrap(), limits),
            Ok(Data::Number(1.0))
        ));
    }

    #[tokio::test]
    async fn host_waits_leave_workers_free_for_other_cells() {
        const WAITING: usize = 5;
        let pool = Arc::new(CellPool::new(LIVE_CELLS, LIVE_WAITERS, CPU_WORKERS));
        let release = Arc::new(tokio::sync::Barrier::new(WAITING + 1));
        let (entered, mut ready) = tokio::sync::mpsc::channel(WAITING);
        let mut cells = Vec::new();
        for _ in 0..WAITING {
            let (pool, release, entered) =
                (Arc::clone(&pool), Arc::clone(&release), entered.clone());
            cells.push(cairn_common::task::spawn(async move {
                execute_in(
                    &pool,
                    "return await cairn.ask();",
                    Profile::ReadOnly,
                    |binding, _, _| {
                        assert_eq!(binding, Binding::Ask);
                        let (release, entered) = (Arc::clone(&release), entered.clone());
                        async move {
                            entered.send(()).await.unwrap();
                            release.wait().await;
                            Ok(BindingResult::Data(Data::Number(7.0)))
                        }
                    },
                    || {},
                )
                .await
            }));
        }
        drop(entered);
        let deadline = Instant::now() + CELL_TIME;
        for _ in 0..WAITING {
            assert_eq!(timeout_at(deadline, ready.recv()).await.unwrap(), Some(()));
        }
        assert_eq!(pool.live.available_permits(), LIVE_CELLS - WAITING);
        assert_eq!(pool.cpu.available_permits(), CPU_WORKERS);
        let light = timeout_at(
            deadline,
            execute_in(
                &pool,
                "return [1, 2, 3].filter(n => n > 1).length;",
                Profile::ReadOnly,
                |_, _, _| std::future::ready(Err("unexpected host call".into())),
                || {},
            ),
        )
        .await
        .unwrap();
        assert!(!light.js_failed, "{}", light.text);
        assert_eq!(light.text, "2");
        release.wait().await;
        for cell in cells {
            let result = cell.await.unwrap();
            assert!(!result.js_failed, "{}", result.text);
            assert_eq!(result.text, "7");
        }
        assert_eq!(pool.live.available_permits(), LIVE_CELLS);
    }

    #[tokio::test]
    async fn live_admission_queues_with_a_waiter_ceiling() {
        let pool = CellPool::new(1, 1, 1);
        let deadline = Instant::now() + CELL_TIME;
        let live = pool.admit(deadline, ADMISSION_WAIT).await.unwrap();
        let mut queued = Box::pin(pool.admit(deadline, ADMISSION_WAIT));
        assert!(futures_util::poll!(&mut queued).is_pending());
        assert_eq!(pool.waiters.available_permits(), 0);
        assert!(matches!(
            pool.admit(deadline, ADMISSION_WAIT).await,
            Err(Error::Usage(ref message)) if message.contains("busy")
        ));
        drop(queued);
        assert_eq!(pool.waiters.available_permits(), 1);

        let mut next = Box::pin(pool.admit(deadline, ADMISSION_WAIT));
        assert!(futures_util::poll!(&mut next).is_pending());
        drop(live);
        let live = next.await.unwrap();
        assert_eq!(pool.waiters.available_permits(), 1);
        assert_eq!(pool.live.available_permits(), 0);
        drop(live);
        assert_eq!(pool.live.available_permits(), 1);
    }

    #[tokio::test]
    async fn live_admission_distinguishes_wait_budget_from_cell_deadline() {
        let pool = CellPool::new(1, 1, 1);
        let deadline = Instant::now() + CELL_TIME;
        let _live = pool.admit(deadline, ADMISSION_WAIT).await.unwrap();
        let short_wait = Duration::from_millis(10);
        assert!(matches!(
            pool.admit(deadline, short_wait).await,
            Err(Error::Usage(ref message)) if message.contains("busy")
        ));
        assert_eq!(pool.waiters.available_permits(), 1);
        assert!(matches!(
            pool.admit(Instant::now() + short_wait, ADMISSION_WAIT)
                .await,
            Err(Error::Deadline)
        ));
        assert_eq!(pool.waiters.available_permits(), 1);
    }

    #[tokio::test]
    async fn worker_capacity_stays_held_until_cancelled_work_finishes() {
        let pool = CellPool::new(2, 1, 1);
        let deadline = Instant::now() + CELL_TIME;
        let permit = Arc::new(pool.admit(deadline, ADMISSION_WAIT).await.unwrap());
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, finish) = std::sync::mpsc::channel();
        let cpu = Arc::clone(&pool.cpu);
        let caller = cairn_common::task::spawn(async move {
            on_worker(&cpu, deadline, permit, move || {
                started.send(()).unwrap();
                finish.recv().unwrap();
                Ok(())
            })
            .await
        });
        timeout_at(deadline, ready).await.unwrap().unwrap();
        let next_permit = Arc::new(pool.admit(deadline, ADMISSION_WAIT).await.unwrap());
        let mut queued = Box::pin(on_worker::<()>(&pool.cpu, deadline, next_permit, || {
            panic!("worker ran before a CPU permit was available")
        }));
        assert!(futures_util::poll!(&mut queued).is_pending());
        drop(queued);
        assert_eq!(pool.live.available_permits(), 1);
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        assert_eq!(pool.live.available_permits(), 1);
        assert_eq!(pool.cpu.available_permits(), 0);
        let next_permit = Arc::new(pool.admit(deadline, ADMISSION_WAIT).await.unwrap());
        let mut next = Box::pin(on_worker(&pool.cpu, deadline, next_permit, || Ok(42)));
        assert!(futures_util::poll!(&mut next).is_pending());
        release.send(()).unwrap();
        assert_eq!(next.await.unwrap(), 42);
        let all = timeout_at(deadline, pool.live.acquire_many(2)).await;
        assert!(matches!(all, Ok(Ok(_))));
        assert_eq!(pool.cpu.available_permits(), 1);
    }

    #[tokio::test]
    async fn worker_unwind_releases_admission_slot() {
        let pool = CellPool::new(1, 1, 1);
        let deadline = Instant::now() + CELL_TIME;
        let permit = Arc::new(pool.admit(deadline, ADMISSION_WAIT).await.unwrap());
        let result = on_worker::<()>(&pool.cpu, deadline, permit, || {
            panic!("JavaScript worker unwind fixture")
        })
        .await;
        assert!(matches!(result, Err(Error::Panicked(_))));
        assert_eq!(pool.live.available_permits(), 1);
        assert_eq!(pool.cpu.available_permits(), 1);
    }

    #[test]
    fn runtime_fuel_and_never_settles() {
        let spin = build("while (true) {}", vec![]).unwrap();
        let limits = Limits {
            fuel: 1_000_000,
            ..Limits::default()
        };
        assert!(matches!(
            evaluate(&spin, limits),
            Err(Error::OutOfFuel { .. })
        ));
        let pending = build("await new Promise(() => {});", vec![]).unwrap();
        assert!(matches!(
            evaluate(&pending, limits),
            Err(Error::NeverSettles)
        ));
    }
}
