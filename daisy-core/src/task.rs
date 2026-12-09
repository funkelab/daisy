use crate::roi::Roi;
use crate::skip_mask::{block_grid_shape, SkipMask};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use crate::block::Block;
use crate::error::DaisyError;

/// Called server-side during `acquire_block` to skip already-completed blocks.
/// Runs in the coordinator process and must be fast.
pub trait CheckBlock: Send + Sync {
    fn check(&self, block: &Block) -> bool;
}

/// Called worker-side (or in serial mode, in-process) to do the actual work on
/// a block. This is for 1-arg process functions.
pub trait ProcessBlock: Send {
    fn process(&self, block: &mut Block) -> Result<(), DaisyError>;
}

/// Called to spawn a worker. This is for 0-arg spawn functions (e.g.,
/// functions that call subprocess.run). The function blocks until the
/// worker is done.
pub trait SpawnWorker: Send + Sync {
    fn spawn(&self, env_context: &str) -> Result<(), DaisyError>;
}

/// No-op checker for tasks without a check function.
pub struct NoCheck;

impl CheckBlock for NoCheck {
    fn check(&self, _block: &Block) -> bool {
        false
    }
}

/// Fit mode controlling how blocks on the boundary of the total ROI are
/// handled.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fit {
    /// Skip blocks whose write ROI extends beyond the total ROI.
    Valid,
    /// Include boundary blocks even if they extend beyond.
    Overhang,
    /// Include boundary blocks but shrink their ROIs to stay within bounds,
    /// preserving read-write context.
    Shrink,
}

impl Fit {
    pub fn from_str(s: &str) -> Self {
        match s {
            "valid" => Fit::Valid,
            "overhang" => Fit::Overhang,
            "shrink" => Fit::Shrink,
            other => panic!("unknown fit mode: {other}"),
        }
    }
}

/// Definition of a task to be run block-wise.
pub struct Task {
    pub task_id: String,
    pub total_roi: Roi,
    pub read_roi: Roi,
    pub write_roi: Roi,
    pub total_write_roi: Roi,
    pub read_write_conflict: bool,
    pub fit: Fit,
    pub max_workers: usize,
    pub max_retries: u32,
    pub timeout: Option<std::time::Duration>,
    pub check_function: Option<Arc<dyn CheckBlock>>,
    /// Cap on the number of times a worker for this task may exit with
    /// an error before the runner stops respawning replacements. Once
    /// reached, no new workers will be spawned for this task even if
    /// the resource budget would allow it; if there are still
    /// unprocessed blocks at that point, they are accounted as failed
    /// so the run loop can exit. Default: 10.
    pub max_worker_restarts: u32,
    /// 1-arg block processor. Server spawns worker threads that acquire
    /// blocks, call this function via GIL, and release blocks.
    pub process_function: Option<Arc<dyn ProcessBlock + Sync>>,
    /// 0-arg spawn function. Server spawns worker threads that call this
    /// function directly. The function typically launches a subprocess
    /// that connects back via TCP.
    pub spawn_function: Option<Arc<dyn SpawnWorker>>,
    /// If `Some`, the scheduler / runner persists per-block tracking
    /// under this directory as a Zarr v3 group: which blocks are done
    /// (so the next run skips them before the process function is
    /// called), how many times each failed, and — when
    /// `resource_tracking` is set — what each block cost. See
    /// `crate::block_tracking`.
    pub tracking_path: Option<PathBuf>,
    /// Measure each block's resources (wall, CPU, peak RSS, IO) and
    /// persist them alongside the done array. Requires
    /// `tracking_path`; the measurement itself happens inside whoever
    /// runs the block and rides home on `Block::stats`.
    pub resource_tracking: bool,
    /// The task's blocks use a GPU: with `resource_tracking`, also sample
    /// the worker's GPU memory and utilisation from NVML while each block
    /// runs. Off by default, so a CPU-only task never touches NVML.
    pub uses_gpu: bool,
    /// Per-worker resource cost. Empty map means this task does not
    /// participate in global resource accounting. When non-empty, the
    /// runner verifies at startup that one worker fits in the budget,
    /// and bounds concurrent workers so cumulative consumption never
    /// exceeds the budget across all tasks competing for the same
    /// resources.
    pub requires: HashMap<String, i64>,
    /// Caller-provided blocks to skip this run: one byte per block in
    /// C order at `block_grid_shape()`, nonzero = skip. Checked by the
    /// scheduler next to the done array; never written to the tracking
    /// store, so it is an input to this run rather than persisted state.
    /// See `crate::skip_mask`.
    pub skip_mask: Option<SkipMask>,
}

impl Task {
    pub fn builder(task_id: &str) -> TaskBuilder {
        TaskBuilder::new(task_id)
    }

    /// Number of blocks per axis: the shape a `skip_mask` must have.
    pub fn block_grid_shape(&self) -> Vec<usize> {
        block_grid_shape(&self.total_write_roi, &self.write_roi, &self.fit)
    }

    /// Whether `block` is masked out by `skip_mask`.
    pub fn is_masked(&self, block: &Block) -> bool {
        self.skip_mask
            .as_ref()
            .is_some_and(|m| m.contains(block, &self.total_write_roi, &self.write_roi))
    }
}

pub struct TaskBuilder {
    task_id: String,
    total_roi: Option<Roi>,
    read_roi: Option<Roi>,
    write_roi: Option<Roi>,
    read_write_conflict: bool,
    fit: Fit,
    max_workers: usize,
    max_retries: u32,
    timeout: Option<std::time::Duration>,
    check_function: Option<Arc<dyn CheckBlock>>,
    process_function: Option<Arc<dyn ProcessBlock + Sync>>,
    spawn_function: Option<Arc<dyn SpawnWorker>>,
    tracking_path: Option<PathBuf>,
    resource_tracking: bool,
    uses_gpu: bool,
    requires: HashMap<String, i64>,
    max_worker_restarts: u32,
    skip_mask: Option<SkipMask>,
}

impl TaskBuilder {
    fn new(task_id: &str) -> Self {
        Self {
            task_id: task_id.to_string(),
            total_roi: None,
            read_roi: None,
            write_roi: None,
            read_write_conflict: true,
            fit: Fit::Valid,
            max_workers: 1,
            max_retries: 2,
            timeout: None,
            check_function: None,
            process_function: None,
            spawn_function: None,
            tracking_path: None,
            resource_tracking: false,
            uses_gpu: false,
            requires: HashMap::new(),
            max_worker_restarts: 10,
            skip_mask: None,
        }
    }

    pub fn total_roi(mut self, roi: Roi) -> Self {
        self.total_roi = Some(roi);
        self
    }

    pub fn read_roi(mut self, roi: Roi) -> Self {
        self.read_roi = Some(roi);
        self
    }

    pub fn write_roi(mut self, roi: Roi) -> Self {
        self.write_roi = Some(roi);
        self
    }

    pub fn read_write_conflict(mut self, conflict: bool) -> Self {
        self.read_write_conflict = conflict;
        self
    }

    pub fn fit(mut self, fit: Fit) -> Self {
        self.fit = fit;
        self
    }

    pub fn max_workers(mut self, n: usize) -> Self {
        self.max_workers = n;
        self
    }

    pub fn max_retries(mut self, n: u32) -> Self {
        self.max_retries = n;
        self
    }

    pub fn timeout(mut self, t: std::time::Duration) -> Self {
        self.timeout = Some(t);
        self
    }

    pub fn check_function(mut self, f: impl CheckBlock + 'static) -> Self {
        self.check_function = Some(Arc::new(f));
        self
    }

    pub fn process_function(mut self, f: impl ProcessBlock + Sync + 'static) -> Self {
        self.process_function = Some(Arc::new(f));
        self
    }

    pub fn spawn_function(mut self, f: impl SpawnWorker + 'static) -> Self {
        self.spawn_function = Some(Arc::new(f));
        self
    }

    pub fn tracking_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.tracking_path = Some(path.into());
        self
    }

    /// Measure and persist per-block resource usage. Needs
    /// `tracking_path` (or a basedir on the Python side) to write to.
    pub fn resource_tracking(mut self, enabled: bool) -> Self {
        self.resource_tracking = enabled;
        self
    }

    /// Include GPU memory and utilisation in the per-block measurement.
    /// Has an effect only together with `resource_tracking`.
    pub fn uses_gpu(mut self, enabled: bool) -> Self {
        self.uses_gpu = enabled;
        self
    }

    /// Set per-worker resource costs. Each entry is `(resource_name, amount)`
    /// — one worker for this task consumes `amount` from the named resource
    /// in the global budget. Empty map means "no resource accounting".
    pub fn requires(mut self, requires: HashMap<String, i64>) -> Self {
        self.requires = requires;
        self
    }

    /// Cap on worker restarts for this task. See `Task::max_worker_restarts`.
    pub fn max_worker_restarts(mut self, n: u32) -> Self {
        self.max_worker_restarts = n;
        self
    }

    /// Blocks to skip this run. See `Task::skip_mask`; the shape is
    /// validated against the layout when the scheduler opens the task.
    pub fn skip_mask(mut self, mask: SkipMask) -> Self {
        self.skip_mask = Some(mask);
        self
    }

    pub fn build(self) -> Task {
        let total_roi = self.total_roi.expect("total_roi is required");
        let read_roi = self.read_roi.expect("read_roi is required");
        let write_roi = self.write_roi.expect("write_roi is required");

        // Compute total_write_roi by shrinking total_roi by the read-write context.
        let context_begin = write_roi.begin() - read_roi.begin();
        let context_end = read_roi.end() - write_roi.end();
        let total_write_roi = total_roi.grow(&-&context_begin, &-&context_end);

        Task {
            task_id: self.task_id,
            total_roi,
            read_roi,
            write_roi,
            total_write_roi,
            read_write_conflict: self.read_write_conflict,
            fit: self.fit,
            max_workers: self.max_workers,
            max_retries: self.max_retries,
            timeout: self.timeout,
            check_function: self.check_function,
            process_function: self.process_function,
            spawn_function: self.spawn_function,
            tracking_path: self.tracking_path,
            resource_tracking: self.resource_tracking,
            uses_gpu: self.uses_gpu,
            requires: self.requires,
            max_worker_restarts: self.max_worker_restarts,
            skip_mask: self.skip_mask,
        }
    }
}
