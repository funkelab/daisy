use pyo3::prelude::*;

mod py_block;
mod py_callbacks;
pub(crate) mod py_context;
mod py_dep_graph;
mod py_pipeline;
mod py_profile;
mod py_roi;
mod py_scheduler;
mod py_server;
mod py_sync_client;
mod py_task;
mod py_task_state;

use py_block::{PyBlock, PyBlockStatus};
use py_context::PyContext;
use py_dep_graph::{PyBlockwiseDepGraph, PyDependencyGraph};
use py_pipeline::PyPipeline;
use py_roi::{PyCoordinate, PyRoi};
use py_scheduler::PyScheduler;
use py_sync_client::PySyncClient;
use py_task::PyTask;
use py_task_state::PyTaskState;

// (Legacy `_daisy.run_blockwise` removed — Python uses
// `_run_blockwise_orchestrator`, which takes a Pipeline.)

#[pymodule]
fn _daisy(m: &Bound<'_, PyModule>) -> PyResult<()> {
    // The Rust core reports lost blocks, retired worker slots, fire-and-forget
    // spawns and abandonment through `tracing`. Without a subscriber those
    // events go nowhere, so install a minimal one that writes WARN and above
    // to stderr (the same visibility 1.x had through Python's last-resort
    // logging handler). `try_init` is a no-op if the host already installed
    // a global subscriber.
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_max_level(tracing::Level::WARN)
        .with_target(false)
        .without_time()
        .try_init();
    m.add("DEFAULT_BLOCK_TIMEOUT_SECS", crate::py_task::DEFAULT_BLOCK_TIMEOUT_SECS)?;
    m.add("EXIT_BLOCK_TIMEOUT", daisy_core::client::EXIT_BLOCK_TIMEOUT)?;
    m.add_class::<PyCoordinate>()?;
    m.add_class::<PyRoi>()?;
    m.add_class::<PyBlock>()?;
    m.add_class::<PyBlockStatus>()?;
    m.add_class::<crate::py_block::PyBlockStats>()?;
    m.add_class::<crate::py_profile::PyBlockProfile>()?;
    m.add_class::<PyTask>()?;
    m.add_class::<PyTaskState>()?;
    m.add_class::<PyScheduler>()?;
    m.add_class::<PyBlockwiseDepGraph>()?;
    m.add_class::<PyDependencyGraph>()?;
    m.add_class::<PySyncClient>()?;
    m.add_class::<PyPipeline>()?;
    m.add_class::<PyContext>()?;
    m.add_function(wrap_pyfunction!(py_profile::profile_block, m)?)?;
    m.add_function(wrap_pyfunction!(py_profile::measure_block_stats, m)?)?;
    m.add_function(wrap_pyfunction!(py_profile::_measure_now, m)?)?;
    m.add_function(wrap_pyfunction!(py_profile::_set_gpu_reading, m)?)?;
    m.add_function(wrap_pyfunction!(py_task::set_done_marker_basedir, m)?)?;
    m.add_function(wrap_pyfunction!(py_task::get_done_marker_basedir, m)?)?;
    m.add_function(wrap_pyfunction!(py_server::_run_serial, m)?)?;
    m.add_function(wrap_pyfunction!(py_server::_run_distributed_server, m)?)?;
    m.add_function(wrap_pyfunction!(py_server::_run_blockwise_orchestrator, m)?)?;
    m.add_function(wrap_pyfunction!(py_server::_topo_order, m)?)?;
    Ok(())
}
