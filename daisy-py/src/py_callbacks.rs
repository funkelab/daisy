use daisy_core::block::Block;
use daisy_core::error::DaisyError;
use daisy_core::server::ProgressObserver;
use daisy_core::task::{CheckBlock, ProcessBlock, SpawnWorker};
use daisy_core::task_state::TaskCounters;
use pyo3::prelude::*;

/// Cap a (possibly multi-line) traceback string: keep the tail — the
/// raise site — and mark the cut. Mirrors the python-side cap in
/// `daisy._task._capped_traceback`.
pub(crate) fn cap_traceback(s: &str) -> String {
    const MAX_LINES: usize = 50;
    const MAX_BYTES: usize = 8192;
    let lines: Vec<&str> = s.lines().collect();
    let mut out = if lines.len() > MAX_LINES {
        let mut v = vec!["... (traceback truncated) ..."];
        v.extend(&lines[lines.len() - MAX_LINES..]);
        v.join("\n")
    } else {
        s.to_string()
    };
    if out.len() > MAX_BYTES {
        let cut = out.len() - MAX_BYTES;
        // find a char boundary at or after the cut point
        let mut idx = cut;
        while !out.is_char_boundary(idx) {
            idx += 1;
        }
        out = format!("... (traceback truncated) ...\n{}", &out[idx..]);
    }
    out
}
use pyo3::types::PyDict;
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use crate::py_block::PyBlock;
use crate::py_task_state::PyTaskState;

// Per-thread stash for the most recent Python exception raised by a
// `process_function`. Serial mode (`_run_serial`) clears this before
// the run starts and consults it on `Err` return so the original
// `PyErr` (with its full traceback chain) propagates back to the user
// instead of a string-formatted `RuntimeError` wrapper. Multiprocessing
// workers run on tokio threads, each with its own thread-local — they
// don't interfere with the main thread's stash.
thread_local! {
    static LAST_PROCESS_PYERR: RefCell<Option<PyErr>> = const { RefCell::new(None) };
}

pub fn clear_last_process_pyerr() {
    LAST_PROCESS_PYERR.with(|c| *c.borrow_mut() = None);
}

pub fn take_last_process_pyerr() -> Option<PyErr> {
    LAST_PROCESS_PYERR.with(|c| c.borrow_mut().take())
}

/// Wraps a Python callable as a `CheckBlock` implementation.
/// Acquires the GIL on each call to invoke the Python function.
pub struct PyCheckBlock {
    py_fn: Py<PyAny>,
    /// One warning per task: a broken check raises the same way for
    /// every block, and one traceback says everything N copies would.
    /// (`PyCheckBlock` is constructed once per task in `py_task.rs`.)
    warned: AtomicBool,
}

impl PyCheckBlock {
    pub fn new(py_fn: Py<PyAny>) -> Self {
        Self {
            py_fn,
            warned: AtomicBool::new(false),
        }
    }

    /// Route a `check_function` exception to the `daisy` Python logger.
    /// The scheduler treats a raising check as "not done", so the block
    /// (re)runs — safe, but it must not be silent: before this warning, a
    /// check that raised on every block quietly re-ran entire resumed
    /// runs. Logging goes through Python's `logging` (the extension has
    /// no tracing subscriber; logging integration is the Python-side
    /// carve-out) and is best-effort like `PyProgressObserver`: a busted
    /// logger must not break the run loop.
    fn warn_check_failed(&self, py: Python<'_>, block: &Block, e: &PyErr) {
        if self.warned.swap(true, Ordering::Relaxed) {
            return;
        }
        // include the formatted python traceback (capped), as for block
        // functions — see PyProcessBlock::process
        let tb = e
            .traceback(py)
            .and_then(|t| t.format().ok())
            .unwrap_or_default();
        let msg = format!(
            "check_function for task {:?} raised; treating block {} as not \
             done, so it will be (re)processed. Further check failures for \
             this task will not be logged:\n{}",
            block.task_id(),
            block.block_id,
            cap_traceback(&format!("{tb}{e}")),
        );
        (|| -> PyResult<()> {
            let logging = py.import("logging")?;
            let logger = logging.call_method1("getLogger", ("daisy",))?;
            logger.call_method1("warning", (msg,))?;
            Ok(())
        })()
        .ok();
    }
}

/// The `daisy.block.Block` view of a native block: what process and check
/// functions receive. Status and stats written through it land on the
/// native object, so the caller reads them back from `native` afterwards.
fn wrap_block(py: Python<'_>, native: &Py<PyBlock>) -> PyResult<Py<PyAny>> {
    static BLOCK_CLS: std::sync::OnceLock<Py<PyAny>> = std::sync::OnceLock::new();
    let cls = match BLOCK_CLS.get() {
        Some(c) => c,
        None => {
            let c = py.import("daisy.block")?.getattr("Block")?.unbind();
            let _ = BLOCK_CLS.set(c);
            BLOCK_CLS.get().expect("just set")
        }
    };
    Ok(cls
        .bind(py)
        .call_method1("_from_native", (native.clone_ref(py),))?
        .unbind())
}

impl CheckBlock for PyCheckBlock {
    fn check(&self, block: &Block) -> bool {
        Python::attach(|py| {
            match Py::new(py, PyBlock::from_core(block.clone()))
                .and_then(|native| wrap_block(py, &native))
                .and_then(|py_block| self.py_fn.call1(py, (py_block,)))
                // Python truthiness, as 1.x did (`if check_function(block)`):
                // ints, numpy bools and other truthy objects all count.
                .and_then(|r: Py<PyAny>| r.bind(py).is_truthy())
            {
                Ok(done) => done,
                Err(e) => {
                    self.warn_check_failed(py, block, &e);
                    false
                }
            }
        })
    }
}

/// Wraps a Python callable as a `ProcessBlock` implementation.
/// Acquires the GIL on each call to invoke the Python function.
///
/// **Serial mode only.** The distributed runner executes every block in a
/// worker subprocess, where measurement happens python-side in
/// `Client.acquire_block`; this callback is what
/// `run_blockwise(multiprocessing=False)` calls in-process.
pub struct PyProcessBlock {
    py_fn: Py<PyAny>,
    /// Whether to measure each block. Mirrors the task's
    /// `resource_tracking`, so an unmeasured run costs nothing.
    resource_tracking: bool,
    /// Whether the measurement includes the GPU. Mirrors the task's
    /// `uses_gpu`.
    uses_gpu: bool,
}

impl PyProcessBlock {
    pub fn new(py_fn: Py<PyAny>, resource_tracking: bool, uses_gpu: bool) -> Self {
        Self {
            py_fn,
            resource_tracking,
            uses_gpu,
        }
    }
}

// SAFETY: PyProcessBlock holds a Py<PyAny> which is Send. The GIL ensures
// only one thread calls into Python at a time.
unsafe impl Sync for PyProcessBlock {}

impl ProcessBlock for PyProcessBlock {
    fn process(&self, block: &mut Block) -> Result<(), DaisyError> {
        Python::attach(|py| {
            // Serial mode measures here rather than through the Python
            // context manager: same measurement code, no GIL round trip,
            // and it covers the whole call including anything the user
            // does before their own `profile_block` (if they add one).
            let profiler = self
                .resource_tracking
                .then(|| daisy_core::block_profile::BlockProfiler::start_with(self.uses_gpu));
            let native = Py::new(py, PyBlock::from_core(block.clone()));
            let result: PyResult<Py<PyAny>> = native
                .as_ref()
                .map_err(|e| e.clone_ref(py))
                .and_then(|native| wrap_block(py, native))
                .and_then(|py_block| self.py_fn.call1(py, (py_block,)));
            // Carry back whatever the function attached (status, stats);
            // fall back to our own measurement. Done for failures too, so a
            // failing block's cost is still recorded.
            let (status, stats) = match native.as_ref() {
                Ok(native) => {
                    let b = native.borrow(py);
                    (b.inner.status, b.inner.stats)
                }
                Err(_) => (block.status, None),
            };
            block.stats = stats.or_else(|| profiler.map(|p| p.finish()));
            match result {
                Ok(_) => {
                    block.status = status;
                    Ok(())
                }
                Err(e) => {
                    // Include the formatted python traceback (capped)
                    // so the failure cause survives to the run summary
                    // and abandonment error, not just the worker log.
                    let tb = e
                        .traceback(py)
                        .and_then(|t| t.format().ok())
                        .unwrap_or_default();
                    let formatted = cap_traceback(&format!("{tb}{e}"));
                    // Stash the original PyErr so serial mode can
                    // re-raise it with its full traceback intact.
                    LAST_PROCESS_PYERR.with(|c| *c.borrow_mut() = Some(e));
                    Err(DaisyError::ProcessFailed(formatted))
                }
            }
        })
    }
}

/// Wraps a Python 0-arg callable as a `SpawnWorker` implementation.
/// Acquires the GIL, sets the DAISY_CONTEXT env var, and calls the function.
pub struct PySpawnWorker {
    py_fn: Py<PyAny>,
}

impl PySpawnWorker {
    pub fn new(py_fn: Py<PyAny>) -> Self {
        Self { py_fn }
    }
}

unsafe impl Sync for PySpawnWorker {}

/// Bridge between Rust's `ProgressObserver` and a Python observer that
/// implements `on_start(states_dict)`, `on_progress(states_dict)`, and
/// `on_finish(states_dict)`. Each callback acquires the GIL.
pub struct PyProgressObserver {
    py_obj: Py<PyAny>,
}

impl PyProgressObserver {
    pub fn new(py_obj: Py<PyAny>) -> Self {
        Self { py_obj }
    }

    fn call(&self, method: &str, states: &HashMap<String, TaskCounters>) {
        // Best-effort: a busted observer must not break the run loop.
        Python::attach(|py| -> PyResult<()> {
            let d = PyDict::new(py);
            for (k, v) in states {
                d.set_item(
                    k,
                    Py::new(py, PyTaskState { inner: v.clone() })?,
                )?;
            }
            self.py_obj.call_method1(py, method, (d,))?;
            Ok(())
        })
        .ok();
    }
}

unsafe impl Sync for PyProgressObserver {}

impl ProgressObserver for PyProgressObserver {
    fn on_progress(&self, states: &HashMap<String, TaskCounters>) {
        self.call("on_progress", states);
    }
    fn on_start(&self, states: &HashMap<String, TaskCounters>) {
        self.call("on_start", states);
    }
    fn on_finish(&self, states: &HashMap<String, TaskCounters>) {
        self.call("on_finish", states);
    }
}

impl PySpawnWorker {
    /// True when the spawn function declares a keyword-only `context`
    /// parameter (`def start_worker(*, context): ...`). Keyword-only
    /// params don't count toward positional arity, so this composes
    /// with the 0-positional-args == spawn-function classification.
    fn wants_context(&self, py: Python<'_>) -> bool {
        (|| -> PyResult<bool> {
            let inspect = py.import("inspect")?;
            let argspec = inspect.call_method1(
                "getfullargspec",
                (self.py_fn.clone_ref(py),),
            )?;
            let kwonly: Vec<String> = argspec.getattr("kwonlyargs")?.extract()?;
            Ok(kwonly.iter().any(|a| a == "context"))
        })()
        .unwrap_or(false)
    }
}

/// Return `env_context` with the master's log directory added, unless the
/// encoded context already carries one.
///
/// The core server builds the context, but the log directory is a
/// *Python*-side setting (`daisy.logging`'s process-global), so the core
/// cannot know it. This is the last point every spawn channel shares, which
/// makes it the one place the directory can be injected such that BOTH
/// consumer-visible channels — the process-global DAISY_CONTEXT env var and
/// the keyword-only `context` argument — carry it, as every context did in
/// daisy 1.x. An empty value deliberately encodes "file logging is off"
/// (the master called `set_log_basedir(None)`); `Client` maps it back.
fn context_with_logdir(py: Python<'_>, env_context: &str) -> Result<String, DaisyError> {
    let err = |e: pyo3::PyErr| DaisyError::ProcessFailed(format!("{e}"));
    let mut ctx = crate::py_context::PyContext::from_encoded(env_context).map_err(err)?;
    if ctx.contains_key("logdir") {
        return Ok(env_context.to_string());
    }
    let logging = py.import("daisy.logging").map_err(err)?;
    let basedir = logging.call_method0("get_log_basedir").map_err(err)?;
    let val: String = if basedir.is_none() {
        String::new()
    } else {
        basedir.str().map_err(err)?.extract().map_err(err)?
    };
    ctx.insert_str("logdir", &val);
    Ok(ctx.encode())
}

impl SpawnWorker for PySpawnWorker {
    fn spawn(&self, env_context: &str) -> Result<(), DaisyError> {
        Python::attach(|py| {
            // The master's log directory travels in the context (see
            // `context_with_logdir` above): complete it BEFORE either
            // channel below is written, so a consumer of either sees the
            // same, full context.
            let env_context = context_with_logdir(py, env_context)?;
            let env_context = env_context.as_str();
            // Set the env var so child processes that read DAISY_CONTEXT
            // (the canonical cluster-worker pattern) keep working. It is
            // process-global and therefore racy under concurrent spawns,
            // which is why daisy's own wrapper takes the keyword-only
            // `context` argument below and hands each child its own copy
            // in an explicit environment.
            let os = py.import("os").map_err(|e| DaisyError::ProcessFailed(format!("{e}")))?;
            let environ = os.getattr("environ").map_err(|e| DaisyError::ProcessFailed(format!("{e}")))?;
            environ
                .set_item("DAISY_CONTEXT", env_context)
                .map_err(|e| DaisyError::ProcessFailed(format!("{e}")))?;

let wrap_err = |e: pyo3::PyErr| {
                // include the formatted python traceback (capped), as
                // for block functions — see PyProcessBlock::process
                Python::attach(|py| {
                    let tb = e
                        .traceback(py)
                        .and_then(|t| t.format().ok())
                        .unwrap_or_default();
                    DaisyError::ProcessFailed(cap_traceback(&format!("{tb}{e}")))
                })
            };
            if self.wants_context(py) {
                // Race-free path: this worker's context, passed by value.
                let ctx = crate::py_context::PyContext::from_encoded(env_context)
                    .map_err(|e| DaisyError::ProcessFailed(format!("{e}")))?;
                let kwargs = PyDict::new(py);
                kwargs
                    .set_item("context", ctx.into_pyobject(py).map_err(|e| {
                        DaisyError::ProcessFailed(format!("{e}"))
                    })?)
                    .map_err(|e| DaisyError::ProcessFailed(format!("{e}")))?;
                self.py_fn.call(py, (), Some(&kwargs)).map_err(wrap_err)?;
            } else {
                self.py_fn.call0(py).map_err(wrap_err)?;
            }
            Ok(())
        })
    }
}
