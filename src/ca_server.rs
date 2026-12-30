//! Channel Access server: `CaSharedPV`, `CaProvider`, `CaServer`, and the
//! `CaWorkQueue` that hands client PUTs to Python.
//!
//! CA has no application channel-source trait; a served PV is a bare
//! `epics_base_rs` `ProcessVariable` value cell inside one `PvDatabase`. A
//! client PUT reaches Python through the PV's `WriteHook`: the hook turns the
//! write into a `CaServerOperation` on a `CaWorkQueue`, a Python-owned drain
//! loop runs the handler and finishes it, and the handler's verdict answers
//! the client's put callback. A monitor is served by the `ProcessVariable`'s
//! own subscriber fan-out — a `post()` is one `pv.set()`, and every
//! subscriber sees it, exactly as pvxs `SharedPV::post` does for PVA.
//!
//! No Python code runs on a runtime worker: the hook only enqueues, and the
//! handler runs on a Python thread (or asyncio task) that pulls the operation
//! with `recv`/`recv_async`.
//!
//! CA has no RPC and no per-PV connect edge, so the queue carries only PUTs;
//! p4p's `onFirstConnect`/`onLastDisconnect`/`rpc` have no CA counterpart.

use std::borrow::Cow;
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, OnceLock};

use epics_base_rs::error::DbStatus;
use epics_base_rs::server::database::PvDatabase;
use epics_base_rs::server::pv::{
    ProcessVariable, PvWrite, WriteContext, WriteDone, WriteHook, forward_at_once,
};
use epics_base_rs::types::{EpicsValue, PvString};
use epics_ca_rs::CaError as RsCaError;
use epics_ca_rs::server::CaServer as RsServer;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use tokio::runtime::Runtime;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::error::{CaError, map_ca, map_ca_write};
use crate::runtime::{Held, block_on, close_on, into_py_future, runtime};
use crate::value::{self, PutRequest};

/// Convert a Python value into the `EpicsValue` a served PV stores. A `str`
/// is a scalar string; a list of `str` a string array; everything else the
/// scalar/array a client PUT converts to (`crate::value::from_py`).
fn py_to_value(obj: &Bound<'_, PyAny>) -> PyResult<EpicsValue> {
    Ok(match value::from_py(obj)? {
        PutRequest::Str(s) => EpicsValue::String(PvString::from(s.as_str())),
        PutRequest::StrArray(v) => {
            EpicsValue::StringArray(v.iter().map(|s| PvString::from(s.as_str())).collect())
        }
        PutRequest::Value(ev) => ev,
    })
}

// ---------------------------------------------------------------------------
// CaServerOperation
// ---------------------------------------------------------------------------

/// Where the handler's verdict goes.
enum Reply {
    /// A put callback (`WRITE_NOTIFY`), which the verdict answers.
    Notify(WriteDone),
    /// A plain write, whose completion nothing reports.
    Plain,
    /// `done()` was called.
    Done,
}

/// A client PUT waiting for the Python handler (p4p `ServerOperation`).
#[pyclass(name = "CaServerOperation", module = "repics._repics", frozen)]
pub struct CaServerOperation {
    name: String,
    value: EpicsValue,
    ctx: WriteContext,
    reply: Held<Mutex<Reply>>,
}

#[pymethods]
impl CaServerOperation {
    /// Always `"put"` — CA has no RPC.
    fn kind(&self) -> &'static str {
        "put"
    }

    /// The PV name the client addressed.
    fn name(&self) -> &str {
        &self.name
    }

    /// `"host:port"` of the client.
    fn peer(&self) -> &str {
        &self.ctx.peer
    }

    /// The client's CA `CLIENT_NAME` username, or empty.
    fn account(&self) -> Cow<'_, str> {
        String::from_utf8_lossy(&self.ctx.user)
    }

    /// The client's CA `HOST_NAME`, or the peer IP.
    fn host(&self) -> Cow<'_, str> {
        String::from_utf8_lossy(&self.ctx.host)
    }

    /// The value the client wrote, as a Python scalar/array/str.
    fn value(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        value::to_py(py, self.value.clone())
    }

    /// Complete the operation. `error` rejects the write (the client sees the
    /// failure); the default accepts it, and the handler is expected to have
    /// `post()`ed the new value. Calling it twice is an error.
    #[pyo3(signature = (error=None))]
    fn done(&self, error: Option<String>) -> PyResult<()> {
        let reply = std::mem::replace(
            &mut *self.reply.get()?.lock().unwrap_or_else(|e| e.into_inner()),
            Reply::Done,
        );
        match reply {
            Reply::Done => return Err(PyValueError::new_err("done() already called")),
            Reply::Plain => {}
            // CA answers a put callback with a status only; the text is lost.
            Reply::Notify(done) => match error {
                Some(_) => done.fail(DbStatus::FAILED),
                None => done.succeed(),
            },
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// CaWorkQueue
// ---------------------------------------------------------------------------

enum EventKind {
    Put(CaServerOperation),
}

/// One item for Python: which PV (an opaque token Python registered, normally
/// a weakref to its `SharedPV`) and what happened.
struct Event {
    token: Arc<Py<PyAny>>,
    kind: EventKind,
}

/// The channel a Python drain loop pulls server PUTs from.
#[pyclass(name = "CaWorkQueue", module = "repics._repics", frozen)]
pub struct CaWorkQueue {
    tx: Held<mpsc::UnboundedSender<Event>>,
    /// Behind an `Arc` so `recv_async` can move it into a `'static` future.
    rx: Held<Receiver>,
    stopped: Held<CancellationToken>,
}

type Receiver = Arc<tokio::sync::Mutex<mpsc::UnboundedReceiver<Event>>>;

impl CaWorkQueue {
    async fn do_recv(rx: Receiver, stopped: CancellationToken) -> Option<Event> {
        if stopped.is_cancelled() {
            return None;
        }
        let mut rx = rx.lock().await;
        tokio::select! {
            biased;
            _ = stopped.cancelled() => None,
            ev = rx.recv() => ev,
        }
    }
}

type PyEvent = (Py<PyAny>, &'static str, Option<Py<CaServerOperation>>);

fn event_to_py(py: Python<'_>, ev: Event) -> PyResult<PyEvent> {
    let token = ev.token.clone_ref(py);
    Ok(match ev.kind {
        EventKind::Put(op) => (token, "put", Some(Py::new(py, op)?)),
    })
}

#[pymethods]
impl CaWorkQueue {
    #[new]
    fn new(py: Python<'_>) -> PyResult<Self> {
        runtime(py)?;
        let (tx, rx) = mpsc::unbounded_channel();
        Ok(CaWorkQueue {
            tx: Held::new(tx),
            rx: Held::new(Arc::new(tokio::sync::Mutex::new(rx))),
            stopped: Held::new(CancellationToken::new()),
        })
    }

    /// Block (GIL released) for the next event: `(token, "put", op)`. `None`
    /// once `stop()` was called.
    fn recv(&self, py: Python<'_>) -> PyResult<Option<PyEvent>> {
        let rx = self.rx.get()?.clone();
        let stopped = self.stopped.get()?.clone();
        let ev = block_on(py, async { Ok(Self::do_recv(rx, stopped).await) })?;
        ev.map(|ev| event_to_py(py, ev)).transpose()
    }

    /// `recv` as an awaitable.
    fn recv_async<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let rx = self.rx.get()?.clone();
        let stopped = self.stopped.get()?.clone();
        into_py_future(py, async move {
            let ev = Self::do_recv(rx, stopped).await;
            Python::attach(|py| ev.map(|ev| event_to_py(py, ev)).transpose())
        })
    }

    /// Wake the drain loop with `None`; later events are dropped, which fails
    /// their operations at the client.
    fn stop(&self) {
        if let Some(stopped) = self.stopped.here() {
            stopped.cancel();
        }
    }
}

// ---------------------------------------------------------------------------
// CaPvEntry
// ---------------------------------------------------------------------------

/// Where a served PV lives once a `CaServer` has adopted it: the database and
/// the name it was registered under, so `close`/`open` can remove and re-add
/// it while the server runs.
#[derive(Clone)]
struct Registration {
    rt: &'static Runtime,
    db: Arc<PvDatabase>,
    name: String,
}

/// The value state of one `CaSharedPV`, single-owner per phase.
///
/// The value lives in exactly one place: `Detached` holds it before the PV is
/// served, `Serving` delegates to the live `ProcessVariable` cell, and
/// `Closed` has none. There is no value+flag pair whose meaning depends on
/// context.
enum ValueState {
    /// Never opened, or closed: not served, no live value.
    Closed,
    /// Opened but not yet adopted by a running server; the value is held here.
    Detached(EpicsValue),
    /// Adopted: the `ProcessVariable` cell in the database is the value.
    Serving(Arc<ProcessVariable>),
}

/// The Rust side of one Python `SharedPV`, shared (`Arc`) between the
/// `CaSharedPV` handle and the `CaProvider` that lists it.
struct CaPvEntry {
    state: Mutex<ValueState>,
    reg: Mutex<Option<Registration>>,
    /// Set once, at adoption, so the write hook can name the PV in its
    /// `CaServerOperation`.
    name: Arc<OnceLock<String>>,
    hook: WriteHook,
}

impl CaPvEntry {
    /// The only way to the state. It is taken with the GIL released: a caller
    /// that waited for it with the GIL would stop the one that holds it and
    /// needs the GIL to return, and with it the whole interpreter.
    fn with_state<R: Send>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(&mut ValueState) -> R + Send,
    ) -> R {
        py.detach(|| f(&mut self.state.lock().unwrap_or_else(|e| e.into_inner())))
    }

    fn registration(&self) -> Option<Registration> {
        self.reg.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Create the PV under `reg` with its write hook and return the live cell.
    fn install(&self, reg: &Registration, value: EpicsValue) -> PyResult<Arc<ProcessVariable>> {
        reg.rt.block_on(async {
            reg.db
                .add_pv_with_hook(&reg.name, value, self.hook.clone())
                .await
                .map_err(map_ca_write)?;
            reg.db
                .find_pv(&reg.name)
                .ok_or_else(|| CaError::new_err(("registered PV not found", 0u32)))
        })
    }

    /// p4p `open`: declare the value; a running server serves it at once.
    fn open(&self, py: Python<'_>, value: EpicsValue) -> PyResult<()> {
        self.with_state(py, |st| {
            *st = match (&*st, self.registration()) {
                (ValueState::Serving(pv), _) => {
                    pv.set(value);
                    return Ok(());
                }
                // Adopted but currently closed: re-create the cell in the database.
                (_, Some(reg)) => ValueState::Serving(self.install(&reg, value)?),
                // Not yet adopted: retain the value until the server picks it up.
                (_, None) => ValueState::Detached(value),
            };
            Ok(())
        })
    }

    /// pvxs `SharedPV::post`: update the value and fan it out to subscribers.
    fn post(&self, py: Python<'_>, value: EpicsValue) -> PyResult<()> {
        self.with_state(py, |st| {
            match st {
                ValueState::Serving(pv) => pv.set(value),
                ValueState::Detached(held) => *held = value,
                ValueState::Closed => return Err(CaError::new_err(("SharedPV not open", 0u32))),
            }
            Ok(())
        })
    }

    /// p4p `close`: stop serving. If adopted, remove the PV from the database,
    /// which destroys it and disconnects its clients; the registration is kept
    /// so a later `open` re-adds it.
    fn close(&self, py: Python<'_>) {
        self.with_state(py, |st| {
            if matches!(st, ValueState::Serving(_))
                && let Some(reg) = self.registration()
            {
                reg.rt.block_on(reg.db.remove_simple_pv(&reg.name));
            }
            *st = ValueState::Closed;
        });
    }

    fn current(&self, py: Python<'_>) -> Option<EpicsValue> {
        self.with_state(py, |st| match st {
            ValueState::Serving(pv) => Some(pv.get()),
            ValueState::Detached(v) => Some(v.clone()),
            ValueState::Closed => None,
        })
    }

    fn is_open(&self, py: Python<'_>) -> bool {
        self.with_state(py, |st| !matches!(st, ValueState::Closed))
    }

    /// Adopt this PV into a starting server's database under `name`. The PV
    /// must have been opened (it carries a value); a never-opened PV is an
    /// error, as a CA channel cannot be served without one.
    fn adopt(&self, py: Python<'_>, reg: Registration) -> PyResult<()> {
        self.with_state(py, |st| {
            let value = match st {
                ValueState::Detached(v) => v.clone(),
                ValueState::Serving(_) => {
                    return Err(PyValueError::new_err(format!(
                        "PV {:?} is already served",
                        reg.name
                    )));
                }
                ValueState::Closed => {
                    return Err(PyValueError::new_err(format!(
                        "PV {:?} was never opened",
                        reg.name
                    )));
                }
            };
            let pv = self.install(&reg, value)?;
            let _ = self.name.set(reg.name.clone());
            *self.reg.lock().unwrap_or_else(|e| e.into_inner()) = Some(reg);
            *st = ValueState::Serving(pv);
            Ok(())
        })
    }
}

/// Build the write hook that routes a client PUT to Python. It captures the
/// queue and the PV token and enqueues a `CaServerOperation` when the write is
/// sent; the hook must not wait for the handler, since the CA server awaits it
/// in the circuit's dispatch. The handler is expected to `post()` the value.
fn make_hook(
    events: mpsc::UnboundedSender<Event>,
    token: Arc<Py<PyAny>>,
    name: Arc<OnceLock<String>>,
) -> WriteHook {
    Arc::new(move |write: PvWrite, ctx: WriteContext| {
        let events = events.clone();
        let token = token.clone();
        let name = name.clone();
        Box::pin(async move {
            let value = match write {
                PvWrite::Value(value) => value,
                // pcas's own `casPV::write` (casPV.cc:107-110).
                PvWrite::AlarmAck(..) => return Err(DbStatus::CAS_APP_NO_SUPPORT),
            };
            Ok(forward_at_once(move |done| {
                let op = CaServerOperation {
                    name: name.get().cloned().unwrap_or_default(),
                    value,
                    ctx,
                    reply: Held::new(Mutex::new(done.map_or(Reply::Plain, Reply::Notify))),
                };
                events
                    .send(Event {
                        token,
                        kind: EventKind::Put(op),
                    })
                    .map_err(|_| {
                        RsCaError::InvalidValue("SharedPV handler queue is stopped".into())
                    })
            }))
        })
    })
}

// ---------------------------------------------------------------------------
// CaSharedPV
// ---------------------------------------------------------------------------

/// The Rust half of `repics.ca.server.SharedPV`.
#[pyclass(name = "CaSharedPV", module = "repics._repics", frozen)]
pub struct CaSharedPV {
    entry: Held<Arc<CaPvEntry>>,
}

#[pymethods]
impl CaSharedPV {
    /// `queue` receives this PV's PUTs, each tagged with `token` (Python
    /// passes a weakref to its `SharedPV`).
    #[new]
    fn new(queue: &CaWorkQueue, token: Py<PyAny>) -> PyResult<Self> {
        let name = Arc::new(OnceLock::new());
        let hook = make_hook(queue.tx.get()?.clone(), Arc::new(token), name.clone());
        Ok(CaSharedPV {
            entry: Held::new(Arc::new(CaPvEntry {
                state: Mutex::new(ValueState::Closed),
                reg: Mutex::new(None),
                name,
                hook,
            })),
        })
    }

    /// Declare the value; a running server serves it at once.
    fn open(&self, py: Python<'_>, value: &Bound<'_, PyAny>) -> PyResult<()> {
        let v = py_to_value(value)?;
        self.entry.get()?.open(py, v)
    }

    /// Update the value and deliver it to every monitor.
    fn post(&self, py: Python<'_>, value: &Bound<'_, PyAny>) -> PyResult<()> {
        let v = py_to_value(value)?;
        self.entry.get()?.post(py, v)
    }

    /// Stop serving and disconnect every client.
    fn close(&self, py: Python<'_>) {
        if let Some(entry) = self.entry.here() {
            entry.close(py);
        }
    }

    #[pyo3(name = "isOpen")]
    fn is_open(&self, py: Python<'_>) -> bool {
        self.entry.here().is_some_and(|entry| entry.is_open(py))
    }

    /// The current value, or `None` while closed.
    fn current(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        match self.entry.get()?.current(py) {
            Some(v) => Ok(Some(value::to_py(py, v)?)),
            None => Ok(None),
        }
    }
}

// ---------------------------------------------------------------------------
// CaProvider
// ---------------------------------------------------------------------------

type Entries = Vec<(String, Arc<CaPvEntry>)>;

/// A named, ordered table of PVs (p4p `StaticProvider`). CA serves one flat
/// database, so the name is informational; the PVs of every provider are
/// merged into the server's database at start.
#[pyclass(name = "CaProvider", module = "repics._repics", frozen)]
pub struct CaProvider {
    name: String,
    pvs: Held<Mutex<Entries>>,
}

impl CaProvider {
    fn entries(&self) -> PyResult<Entries> {
        let pvs = self.pvs.get()?.lock().unwrap_or_else(|e| e.into_inner());
        Ok(pvs.clone())
    }
}

#[pymethods]
impl CaProvider {
    #[new]
    fn new(name: String) -> Self {
        CaProvider {
            name,
            pvs: Held::new(Mutex::new(Vec::new())),
        }
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn add(&self, name: String, pv: &CaSharedPV) -> PyResult<()> {
        let mut pvs = self.pvs.get()?.lock().unwrap_or_else(|e| e.into_inner());
        if pvs.iter().any(|(n, _)| n == &name) {
            return Err(PyValueError::new_err(format!("PV {name:?} already added")));
        }
        pvs.push((name, pv.entry.get()?.clone()));
        Ok(())
    }

    /// Remove a PV. If the server is running it is also removed from the
    /// database (its clients disconnect).
    fn remove(&self, py: Python<'_>, name: &str) -> bool {
        let Some(pvs) = self.pvs.here() else {
            return false;
        };
        let entry = {
            let mut pvs = pvs.lock().unwrap_or_else(|e| e.into_inner());
            pvs.iter()
                .position(|(n, _)| n == name)
                .map(|i| pvs.remove(i).1)
        };
        match entry {
            Some(e) => {
                e.close(py);
                true
            }
            None => false,
        }
    }

    fn keys(&self) -> Vec<String> {
        let Some(pvs) = self.pvs.here() else {
            return Vec::new();
        };
        let mut names: Vec<String> = pvs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|(n, _)| n.clone())
            .collect();
        names.sort();
        names
    }
}

// ---------------------------------------------------------------------------
// CaServer
// ---------------------------------------------------------------------------

/// The default CA server port when neither `conf` nor the environment names
/// one (libca `EPICS_CA_SERVER_PORT`).
const DEFAULT_CA_PORT: u16 = 5064;

fn resolve_port(conf: &Option<HashMap<String, String>>, useenv: bool, isolate: bool) -> u16 {
    if isolate {
        return 0;
    }
    const KEYS: [&str; 2] = ["EPICS_CAS_SERVER_PORT", "EPICS_CA_SERVER_PORT"];
    if let Some(c) = conf {
        for k in KEYS {
            if let Some(v) = c.get(k)
                && let Ok(p) = v.trim().parse::<u16>()
            {
                return p;
            }
        }
    }
    if useenv {
        for k in KEYS {
            if let Ok(v) = std::env::var(k)
                && let Ok(p) = v.trim().parse::<u16>()
            {
                return p;
            }
        }
    }
    DEFAULT_CA_PORT
}

struct ServerState {
    server: Arc<RsServer>,
    handle: JoinHandle<()>,
    /// Kept alive so the served `ProcessVariable`s outlive the accept loop.
    _db: Arc<PvDatabase>,
}

/// A running Channel Access server over one or more providers.
#[pyclass(name = "CaServer", module = "repics._repics", frozen)]
pub struct CaServer {
    inner: Held<Mutex<Option<ServerState>>>,
    tcp_port: u16,
    udp_port: u16,
    addr: IpAddr,
}

#[pymethods]
impl CaServer {
    /// `isolate` binds ephemeral ports so a test never touches 5064;
    /// `conf`/`useenv` supply `EPICS_CA[S]_SERVER_PORT` otherwise.
    #[new]
    #[pyo3(signature = (providers, conf=None, useenv=true, isolate=false))]
    fn new(
        py: Python<'_>,
        providers: Vec<PyRef<'_, CaProvider>>,
        conf: Option<HashMap<String, String>>,
        useenv: bool,
        isolate: bool,
    ) -> PyResult<Self> {
        let rt = runtime(py)?;
        let db = Arc::new(PvDatabase::new());
        for p in &providers {
            for (name, entry) in p.entries()? {
                let db = db.clone();
                entry.adopt(py, Registration { rt, db, name })?;
            }
        }
        let port = resolve_port(&conf, useenv, isolate);
        let server = block_on(py, async {
            RsServer::from_parts(db.clone(), port, None, None, None)
                .await
                .map_err(map_ca)
        })?;
        let tcp_port = server.tcp_port();
        let udp_port = server.udp_port();
        let server = Arc::new(server);
        let run = server.clone();
        let handle = rt.spawn(async move {
            let _ = run.run().await;
        });
        Ok(CaServer {
            inner: Held::new(Mutex::new(Some(ServerState {
                server,
                handle,
                _db: db,
            }))),
            tcp_port,
            udp_port,
            addr: IpAddr::from([127, 0, 0, 1]),
        })
    }

    /// Stop serving and disconnect every client. Idempotent.
    fn stop(&self, py: Python<'_>) {
        let Some(inner) = self.inner.here() else {
            return;
        };
        let state = inner.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(s) = state {
            close_on(py, async move {
                s.handle.abort();
                let _ = s.handle.await;
                drop(s.server);
                drop(s._db);
            });
        }
    }

    fn running(&self) -> bool {
        self.inner
            .here()
            .is_some_and(|s| s.lock().unwrap_or_else(|e| e.into_inner()).is_some())
    }

    fn tcp_port(&self) -> u16 {
        self.tcp_port
    }

    fn udp_port(&self) -> u16 {
        self.udp_port
    }

    /// A libca-style `conf()` dict that points a client at exactly this
    /// server: the search list carries the server's UDP port explicitly, so
    /// no beacon or broadcast is needed.
    fn conf<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let d = PyDict::new(py);
        let addr = self.addr.to_string();
        d.set_item("EPICS_CA_ADDR_LIST", format!("{addr}:{}", self.udp_port))?;
        d.set_item("EPICS_CA_AUTO_ADDR_LIST", "NO")?;
        d.set_item("EPICS_CA_SERVER_PORT", self.udp_port.to_string())?;
        Ok(d)
    }
}
