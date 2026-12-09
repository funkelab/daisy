//! GPU memory and utilisation of this process while a block runs.
//!
//! Opt-in per task (`Task::uses_gpu`): nothing here runs, and NVML is never
//! opened, for a block measured without it.
//!
//! The CPU-side figures of a block are deltas or high-water marks the
//! kernel keeps for us. The GPU has neither: NVML reports what a process
//! holds *now*, so a peak needs a sampling loop. This module is that loop.
//!
//! ## How a block is measured
//!
//! One background thread per process reads NVML every
//! [`SAMPLE_INTERVAL`] while at least one block is being measured, and
//! parks otherwise. Each reading is folded into every block in flight.
//! When a block finishes, the finishing thread takes one more reading
//! itself, so every measured block has at least one sample however short
//! it was, including the block in which the process first touches the
//! GPU. That last reading is the one that matters for a framework with
//! a caching allocator (PyTorch, CuPy): memory the block allocated is
//! still held when it returns.
//!
//! ## What the numbers mean
//!
//! - `gpu_mem_bytes` — the largest reading of the memory this process
//!   holds on the GPU, summed over the devices it has a compute context
//!   on. Like `peak_rss_bytes` it is the *process's* peak while the block
//!   ran, not what the block allocated: the context and whatever a caching
//!   allocator kept from earlier blocks are included. A spike shorter than
//!   the sampling interval that is freed before the block ends can be
//!   missed.
//! - `gpu_util_pct` — the mean of NVML's utilisation of those devices over
//!   the readings. NVML reports utilisation per device, not per process:
//!   another process on the same device raises the figure.
//!
//! A reading only exists when NVML lists this process on a device. A
//! task without `uses_gpu`, no NVIDIA driver, no GPU, a process that never
//! touched the GPU, and a process NVML cannot match all leave the reserved
//! values: 0 bytes and NaN. NaN utilisation is therefore the test for
//! "not measured".
//!
//! NVML reports pids as the host sees them. A worker in its own pid
//! namespace (Docker's default) has a different pid inside, matches
//! nothing, and is not measured. Containers that share the host's pid
//! namespace (Apptainer's default, `docker run --pid=host`) are.
//!
//! NVML is loaded at run time (`libnvidia-ml.so.1`), on Linux only. A
//! machine without it pays one failed `dlopen` per process that samples.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// Time between two readings of the background thread, and between two
/// scans of all devices for a process that is on one of them.
pub const SAMPLE_INTERVAL: Duration = Duration::from_millis(100);

/// One reading of what a process holds on the GPU.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct GpuSample {
    /// Memory of the process, summed over the devices it is on.
    pub mem_bytes: u64,
    /// Utilisation of those devices, averaged, in percent.
    pub util_pct: f32,
}

/// Where readings come from. NVML in production; tests substitute their
/// own.
pub trait GpuReader: Send {
    /// What `pid` holds on the GPU right now, or `None` when it is on no
    /// device (or cannot be read).
    fn sample(&mut self, pid: u32) -> Option<GpuSample>;
}

/// The readings of one block, folded.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct GpuUsage {
    peak_mem_bytes: u64,
    util_sum: f64,
    samples: u32,
}

impl GpuUsage {
    pub fn push(&mut self, s: GpuSample) {
        self.peak_mem_bytes = self.peak_mem_bytes.max(s.mem_bytes);
        if !s.util_pct.is_nan() {
            self.util_sum += f64::from(s.util_pct);
            self.samples += 1;
        }
    }

    /// Largest memory reading; 0 without a reading.
    pub fn mem_bytes(&self) -> u64 {
        self.peak_mem_bytes
    }

    /// Mean utilisation over the readings; NaN without a reading.
    pub fn util_pct(&self) -> f32 {
        if self.samples == 0 {
            f32::NAN
        } else {
            (self.util_sum / f64::from(self.samples)) as f32
        }
    }
}

/// A poisoned lock only means another thread panicked mid-update; the
/// data is plain counters, so carry on with it.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// The sampling loop of one process: a reader, the blocks in flight, and
/// the thread that feeds one into the other.
pub struct GpuSampler {
    pid: u32,
    interval: Duration,
    reader: Mutex<Box<dyn GpuReader>>,
    active: Mutex<Vec<Arc<Mutex<GpuUsage>>>>,
    wake: Condvar,
    closed: AtomicBool,
}

impl GpuSampler {
    /// Start a sampler over `reader`. The background thread is spawned
    /// here and parks until the first block; if it cannot be spawned,
    /// blocks still get their final reading.
    pub fn new(reader: Box<dyn GpuReader>, interval: Duration) -> Arc<Self> {
        let sampler = Arc::new(Self {
            pid: std::process::id(),
            interval,
            reader: Mutex::new(reader),
            active: Mutex::new(Vec::new()),
            wake: Condvar::new(),
            closed: AtomicBool::new(false),
        });
        let for_thread = Arc::clone(&sampler);
        let _ = std::thread::Builder::new()
            .name("daisy-gpu-sampler".into())
            .spawn(move || for_thread.run());
        sampler
    }

    /// Begin measuring a block.
    pub fn begin(self: &Arc<Self>) -> GpuScope {
        let usage = Arc::new(Mutex::new(GpuUsage::default()));
        lock(&self.active).push(Arc::clone(&usage));
        self.wake.notify_all();
        GpuScope {
            sampler: Arc::clone(self),
            usage,
        }
    }

    /// Stop the background thread. Blocks in flight keep what they have.
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        // Take the lock so the thread is either before its check of
        // `closed` or already waiting, never in between.
        let _guard = lock(&self.active);
        self.wake.notify_all();
    }

    fn read(&self) -> Option<GpuSample> {
        lock(&self.reader).sample(self.pid)
    }

    fn run(&self) {
        let mut next_due = Instant::now();
        loop {
            {
                let mut active = lock(&self.active);
                loop {
                    if self.closed.load(Ordering::Acquire) {
                        return;
                    }
                    let now = Instant::now();
                    if active.is_empty() {
                        active = self.wake.wait(active).unwrap_or_else(|e| e.into_inner());
                    } else if now < next_due {
                        // Readings are spaced by the interval however
                        // often blocks begin: a stream of short blocks
                        // must not turn into a stream of NVML calls.
                        active = self
                            .wake
                            .wait_timeout(active, next_due - now)
                            .unwrap_or_else(|e| e.into_inner())
                            .0;
                    } else {
                        break;
                    }
                }
            }
            // Read without holding `active`, so a block can begin or end
            // while NVML answers.
            let sample = self.read();
            next_due = Instant::now() + self.interval;
            if let Some(sample) = sample {
                for usage in lock(&self.active).iter() {
                    lock(usage).push(sample);
                }
            }
        }
    }
}

/// One block being measured. Dropping it stops the measurement.
pub struct GpuScope {
    sampler: Arc<GpuSampler>,
    usage: Arc<Mutex<GpuUsage>>,
}

impl GpuScope {
    /// Take a last reading and return the block's figures.
    pub fn finish(&self) -> GpuUsage {
        if let Some(sample) = self.sampler.read() {
            lock(&self.usage).push(sample);
        }
        *lock(&self.usage)
    }
}

impl Drop for GpuScope {
    fn drop(&mut self) {
        lock(&self.sampler.active).retain(|u| !Arc::ptr_eq(u, &self.usage));
    }
}

impl std::fmt::Debug for GpuScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GpuScope")
            .field("usage", &*lock(&self.usage))
            .finish()
    }
}

// -- the process-wide sampler -------------------------------------------------

enum Slot {
    /// Nothing tried yet in this process.
    Untried,
    /// No usable reader in the process with this pid.
    Unavailable(u32),
    Ready(Arc<GpuSampler>),
}

static PROCESS_SAMPLER: Mutex<Slot> = Mutex::new(Slot::Untried);

/// Begin measuring a block with the process-wide sampler, opening NVML on
/// first use. `None` when there is nothing to read from.
pub fn begin() -> Option<GpuScope> {
    let pid = std::process::id();
    let mut slot = lock(&PROCESS_SAMPLER);
    // A forked child inherits the slot but not the thread, and NVML
    // handles do not survive a fork: start over under the new pid.
    let stale = match &*slot {
        Slot::Untried => true,
        Slot::Unavailable(owner) => *owner != pid,
        Slot::Ready(sampler) => sampler.pid != pid,
    };
    if stale {
        *slot = match nvml::open() {
            Some(reader) => Slot::Ready(GpuSampler::new(reader, SAMPLE_INTERVAL)),
            None => Slot::Unavailable(pid),
        };
    }
    match &*slot {
        Slot::Ready(sampler) => Some(sampler.begin()),
        _ => None,
    }
}

/// Replace the process-wide reader (`None` goes back to NVML, opened on
/// next use). For tests: it lets a machine without a GPU exercise the
/// path from a reading to the tracking store.
pub fn set_reader(reader: Option<Box<dyn GpuReader>>) {
    let mut slot = lock(&PROCESS_SAMPLER);
    if let Slot::Ready(old) = &*slot {
        old.close();
    }
    *slot = match reader {
        Some(reader) => Slot::Ready(GpuSampler::new(reader, SAMPLE_INTERVAL)),
        None => Slot::Untried,
    };
}

/// The devices of a machine, as far as one process is concerned. NVML in
/// production; tests substitute their own.
#[cfg(any(target_os = "linux", test))]
trait Devices: Send {
    fn count(&self) -> usize;

    /// What `pid` holds on device `index`, or `None` when the device does
    /// not list it (or cannot be read).
    fn read(&mut self, index: usize, pid: u32) -> Option<DeviceReading>;
}

#[cfg(any(target_os = "linux", test))]
struct DeviceReading {
    /// Memory of the process on the device.
    mem_bytes: u64,
    /// Utilisation of the device in percent, when it could be read.
    util_pct: Option<f32>,
}

/// Reads a process's devices, remembering between scans which ones it was
/// found on.
///
/// Listing the processes of a device costs on the order of 100 µs, and
/// every block asks once as it finishes. So once the process has been
/// found, all devices are scanned at most once per `scan_interval`; in
/// between only the devices it was found on are asked, and a context
/// created on a further device is picked up within one interval.
///
/// A process found on no device has nothing to ask in between, so every
/// reading scans until it is found: a block that creates the process's
/// first GPU context and finishes before the next scan is due still gets
/// its reading. Such a process pays one scan per block.
#[cfg(any(target_os = "linux", test))]
struct DeviceReader<D> {
    devices: D,
    /// Indices of the devices the process was on at the last scan.
    on: Vec<usize>,
    last_scan: Option<Instant>,
    scan_interval: Duration,
}

#[cfg(any(target_os = "linux", test))]
impl<D: Devices> DeviceReader<D> {
    fn new(devices: D, scan_interval: Duration) -> Self {
        Self {
            devices,
            on: Vec::new(),
            last_scan: None,
            scan_interval,
        }
    }
}

#[cfg(any(target_os = "linux", test))]
impl<D: Devices> GpuReader for DeviceReader<D> {
    fn sample(&mut self, pid: u32) -> Option<GpuSample> {
        let scan = self.on.is_empty()
            || self
                .last_scan
                .is_none_or(|at| at.elapsed() >= self.scan_interval);
        let candidates: Vec<usize> = if scan {
            self.last_scan = Some(Instant::now());
            self.on.clear();
            (0..self.devices.count()).collect()
        } else {
            self.on.clone()
        };

        let mut mem_bytes = 0u64;
        let mut util_sum = 0.0f32;
        let mut util_n = 0u32;
        let mut found = false;
        for i in candidates {
            let Some(reading) = self.devices.read(i, pid) else {
                continue;
            };
            found = true;
            if scan {
                self.on.push(i);
            }
            mem_bytes = mem_bytes.saturating_add(reading.mem_bytes);
            if let Some(util) = reading.util_pct {
                util_sum += util;
                util_n += 1;
            }
        }
        found.then(|| GpuSample {
            mem_bytes,
            util_pct: if util_n == 0 {
                f32::NAN
            } else {
                util_sum / util_n as f32
            },
        })
    }
}

#[cfg(target_os = "linux")]
mod nvml {
    use nvml_wrapper::Nvml;
    use nvml_wrapper::enums::device::UsedGpuMemory;

    use super::{DeviceReader, DeviceReading, Devices, GpuReader, SAMPLE_INTERVAL};

    struct NvmlDevices(Vec<nvml_wrapper::Device<'static>>);

    /// Open NVML and its devices, or `None` without a driver or a GPU.
    pub(super) fn open() -> Option<Box<dyn GpuReader>> {
        let nvml = Nvml::init().ok()?;
        let count = nvml.device_count().ok().filter(|n| *n > 0)?;
        // Device handles borrow the library. It lives as long as the
        // process (one per process, re-opened only after a fork), so
        // leak it rather than carry a self-referential pair around.
        let nvml: &'static Nvml = Box::leak(Box::new(nvml));
        let devices: Vec<_> = (0..count)
            .filter_map(|i| nvml.device_by_index(i).ok())
            .collect();
        if devices.is_empty() {
            return None;
        }
        Some(Box::new(DeviceReader::new(
            NvmlDevices(devices),
            SAMPLE_INTERVAL,
        )))
    }

    impl Devices for NvmlDevices {
        fn count(&self) -> usize {
            self.0.len()
        }

        fn read(&mut self, index: usize, pid: u32) -> Option<DeviceReading> {
            let device = &self.0[index];
            let processes = device.running_compute_processes().ok()?;
            // One entry per process normally; several under MIG.
            let mut on_device = false;
            let mut mem_bytes = 0u64;
            for p in processes.iter().filter(|p| p.pid == pid) {
                on_device = true;
                if let UsedGpuMemory::Used(bytes) = p.used_gpu_memory {
                    mem_bytes = mem_bytes.saturating_add(bytes);
                }
            }
            on_device.then(|| DeviceReading {
                mem_bytes,
                util_pct: device.utilization_rates().ok().map(|u| u.gpu as f32),
            })
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod nvml {
    pub(super) fn open() -> Option<Box<dyn super::GpuReader>> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Replays a script of readings, then repeats the last one.
    struct Script {
        readings: Vec<Option<GpuSample>>,
        next: usize,
        calls: Arc<Mutex<u32>>,
    }

    impl Script {
        fn new(readings: Vec<Option<GpuSample>>) -> (Box<Self>, Arc<Mutex<u32>>) {
            let calls = Arc::new(Mutex::new(0));
            let script = Self {
                readings,
                next: 0,
                calls: Arc::clone(&calls),
            };
            (Box::new(script), calls)
        }
    }

    impl GpuReader for Script {
        fn sample(&mut self, _pid: u32) -> Option<GpuSample> {
            *lock(&self.calls) += 1;
            let i = self.next.min(self.readings.len() - 1);
            self.next += 1;
            self.readings[i]
        }
    }

    fn reading(mem_bytes: u64, util_pct: f32) -> Option<GpuSample> {
        Some(GpuSample {
            mem_bytes,
            util_pct,
        })
    }

    /// Long enough that the background thread reads once (when a block
    /// begins) and never again within a test.
    const NEVER: Duration = Duration::from_secs(3600);

    fn wait_for_calls(calls: &Mutex<u32>, n: u32) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while *lock(calls) < n {
            assert!(Instant::now() < deadline, "sampler thread never read");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn usage_keeps_the_peak_memory_and_the_mean_utilisation() {
        let mut u = GpuUsage::default();
        for (mem, util) in [(100, 20.0), (900, 60.0), (300, 40.0)] {
            u.push(reading(mem, util).unwrap());
        }
        assert_eq!(u.mem_bytes(), 900);
        assert_eq!(u.util_pct(), 40.0);
    }

    #[test]
    fn usage_without_a_reading_is_the_reserved_values() {
        let u = GpuUsage::default();
        assert_eq!(u.mem_bytes(), 0);
        assert!(u.util_pct().is_nan());
    }

    #[test]
    fn a_reading_without_utilisation_still_counts_its_memory() {
        let mut u = GpuUsage::default();
        u.push(reading(512, f32::NAN).unwrap());
        assert_eq!(u.mem_bytes(), 512);
        assert!(u.util_pct().is_nan());
    }

    #[test]
    fn a_block_shorter_than_the_interval_still_gets_a_reading() {
        let (script, _) = Script::new(vec![reading(4096, 50.0)]);
        let sampler = GpuSampler::new(script, NEVER);
        let usage = sampler.begin().finish();
        assert_eq!(usage.mem_bytes(), 4096);
        assert_eq!(usage.util_pct(), 50.0);
        sampler.close();
    }

    #[test]
    fn a_spike_seen_mid_block_survives_a_lower_final_reading() {
        // Thread reads the spike when the block begins; the block's own
        // final reading is lower.
        let (script, calls) = Script::new(vec![reading(8000, 90.0), reading(1000, 10.0)]);
        let sampler = GpuSampler::new(script, NEVER);
        let scope = sampler.begin();
        wait_for_calls(&calls, 1);
        // The reading is folded in just after it is counted.
        let deadline = Instant::now() + Duration::from_secs(10);
        while lock(&scope.usage).mem_bytes() == 0 {
            assert!(Instant::now() < deadline, "reading never folded in");
            std::thread::sleep(Duration::from_millis(1));
        }
        let usage = scope.finish();
        assert_eq!(usage.mem_bytes(), 8000);
        assert_eq!(usage.util_pct(), 50.0);
        sampler.close();
    }

    #[test]
    fn the_thread_keeps_reading_while_a_block_runs() {
        let (script, calls) = Script::new(vec![reading(1, 0.0)]);
        let sampler = GpuSampler::new(script, Duration::from_millis(2));
        let scope = sampler.begin();
        wait_for_calls(&calls, 5);
        drop(scope);
        sampler.close();
    }

    #[test]
    fn the_thread_does_not_read_between_blocks() {
        let (script, calls) = Script::new(vec![reading(1, 0.0)]);
        let sampler = GpuSampler::new(script, Duration::from_millis(1));
        let scope = sampler.begin();
        wait_for_calls(&calls, 2);
        drop(scope);
        // A read already under way may still land; after that, nothing.
        std::thread::sleep(Duration::from_millis(50));
        let settled = *lock(&calls);
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(*lock(&calls), settled);
        sampler.close();
    }

    #[test]
    fn a_process_on_no_device_records_the_reserved_values() {
        let (script, _) = Script::new(vec![None]);
        let sampler = GpuSampler::new(script, NEVER);
        let usage = sampler.begin().finish();
        assert_eq!(usage.mem_bytes(), 0);
        assert!(usage.util_pct().is_nan());
        sampler.close();
    }

    /// Devices that list the process on `on`, and count what is asked.
    #[derive(Default)]
    struct Machine {
        on: Vec<usize>,
        asked: Vec<usize>,
    }

    struct FakeDevices {
        count: usize,
        machine: Arc<Mutex<Machine>>,
    }

    impl Devices for FakeDevices {
        fn count(&self) -> usize {
            self.count
        }

        fn read(&mut self, index: usize, _pid: u32) -> Option<DeviceReading> {
            let mut machine = lock(&self.machine);
            machine.asked.push(index);
            machine.on.contains(&index).then_some(DeviceReading {
                mem_bytes: 1000 * (index as u64 + 1),
                util_pct: Some(50.0),
            })
        }
    }

    fn device_reader(count: usize) -> (DeviceReader<FakeDevices>, Arc<Mutex<Machine>>) {
        let machine = Arc::new(Mutex::new(Machine::default()));
        let devices = FakeDevices {
            count,
            machine: Arc::clone(&machine),
        };
        // No second scan falls due within a test.
        (DeviceReader::new(devices, NEVER), machine)
    }

    #[test]
    fn a_context_created_after_an_empty_scan_is_read_before_the_next_scan_is_due() {
        // The background thread scans when the block begins and finds the
        // process on no device. The block then creates its GPU context
        // and finishes before another scan is due.
        let (reader, machine) = device_reader(2);
        let sampler = GpuSampler::new(Box::new(reader), NEVER);
        let scope = sampler.begin();
        let deadline = Instant::now() + Duration::from_secs(10);
        while lock(&machine).asked.len() < 2 {
            assert!(Instant::now() < deadline, "sampler thread never scanned");
            std::thread::sleep(Duration::from_millis(1));
        }
        lock(&machine).on = vec![1];
        let usage = scope.finish();
        assert_eq!(usage.mem_bytes(), 2000);
        assert_eq!(usage.util_pct(), 50.0);
        sampler.close();
    }

    #[test]
    fn between_scans_only_the_devices_the_process_is_on_are_asked() {
        let (mut reader, machine) = device_reader(3);
        lock(&machine).on = vec![1];
        assert_eq!(reader.sample(7).map(|s| s.mem_bytes), Some(2000));
        assert_eq!(lock(&machine).asked, [0, 1, 2]);

        lock(&machine).asked.clear();
        assert_eq!(reader.sample(7).map(|s| s.mem_bytes), Some(2000));
        assert_eq!(lock(&machine).asked, [1]);
    }

    #[test]
    fn a_process_on_no_device_is_looked_for_at_every_reading() {
        let (mut reader, machine) = device_reader(2);
        assert_eq!(reader.sample(7), None);
        assert_eq!(reader.sample(7), None);
        assert_eq!(lock(&machine).asked, [0, 1, 0, 1]);
    }

    #[test]
    fn memory_is_summed_and_utilisation_averaged_over_the_devices() {
        let (mut reader, machine) = device_reader(2);
        lock(&machine).on = vec![0, 1];
        let sample = reader.sample(7).unwrap();
        assert_eq!(sample.mem_bytes, 3000);
        assert_eq!(sample.util_pct, 50.0);
    }

    #[test]
    fn concurrent_blocks_each_get_the_readings_of_their_own_span() {
        let (script, calls) = Script::new(vec![reading(100, 10.0), reading(700, 30.0)]);
        let sampler = GpuSampler::new(script, NEVER);
        let first = sampler.begin();
        wait_for_calls(&calls, 1);
        let deadline = Instant::now() + Duration::from_secs(10);
        while lock(&first.usage).mem_bytes() == 0 {
            assert!(Instant::now() < deadline, "reading never folded in");
            std::thread::sleep(Duration::from_millis(1));
        }
        // `second` begins after the thread's only reading (100).
        let second = sampler.begin();
        let second_usage = second.finish(); // reads 700 for itself only
        assert_eq!(second_usage.mem_bytes(), 700);
        assert_eq!(second_usage.util_pct(), 30.0);
        drop(second);
        let first_usage = first.finish(); // 100 from the thread, then 700
        assert_eq!(first_usage.mem_bytes(), 700);
        assert_eq!(first_usage.util_pct(), 20.0);
        sampler.close();
    }
}
