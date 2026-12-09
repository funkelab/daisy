"""Per-block resource measurement.

The point of the design is that measurement happens *inside* whoever runs
the block, so daisy's own worker subprocesses and hand-written external
cluster workers report the same thing at the same seam
(`Client.acquire_block`). These tests pin that equivalence — the bug being
fixed was subprocess blocks reporting nothing at all, because the only
counter lived in an in-process worker loop that no longer exists.
"""

import subprocess
import sys
import textwrap

import daisy
import pytest
from conftest import linear_task


def _require_zarr_v3():
    """The tracking group is Zarr v3; zarr-python 2 cannot open it."""
    zarr = pytest.importorskip("zarr")
    major = int(zarr.__version__.split(".")[0])
    if major < 3:
        pytest.skip(f"needs zarr>=3 to read a v3 group (have {zarr.__version__})")
    return zarr


def _busy(_block):
    acc = 0
    for i in range(200_000):
        acc += i * i
    return acc


def _task(task_id, tmp_path, **kw):
    return linear_task(
        task_id,
        kw.pop("process_function", _busy),
        4,
        max_workers=kw.pop("max_workers", 2),
        max_retries=0,
        done_marker_path=str(tmp_path / f"tracking_{task_id}"),
        resource_tracking=True,
        **kw,
    )


def _summary(server, task_id):
    return server.last_report[task_id].blocks


def test_profile_block_attaches_measurements():
    block = daisy.Block(
        daisy.Roi([0], [40]), daisy.Roi([0], [10]), daisy.Roi([0], [10])
    )
    assert block.stats is None
    with daisy.profile_block(block):
        _busy(block)
    stats = block.stats
    assert stats is not None
    assert stats.wall_seconds > 0
    assert stats.cpu_seconds >= 0
    # GPU sampling is off unless asked for, and must not read as 0.0.
    assert stats.gpu_util_pct != stats.gpu_util_pct  # NaN
    assert stats.gpu_mem_bytes == 0


@pytest.fixture
def gpu_reading():
    """Substitute the NVML reader of this process with fixed figures."""
    from daisy import _daisy

    def set_reading(mem_bytes, util_pct):
        _daisy._set_gpu_reading(mem_bytes, util_pct)

    yield set_reading
    _daisy._set_gpu_reading(None)


def test_profile_block_records_the_gpu_reading(gpu_reading):
    gpu_reading(3 << 30, 40.0)
    block = daisy.Block(
        daisy.Roi([0], [40]), daisy.Roi([0], [10]), daisy.Roi([0], [10])
    )
    with daisy.profile_block(block, gpu=True):
        _busy(block)
    assert block.stats.gpu_mem_bytes == 3 << 30
    assert block.stats.gpu_util_pct == 40.0


def test_profile_block_leaves_the_gpu_alone_unless_asked(gpu_reading):
    """GPU sampling is opt-in: a block measured without it records the
    reserved values even when there is a reading to be had."""
    gpu_reading(3 << 30, 40.0)
    block = daisy.Block(
        daisy.Roi([0], [40]), daisy.Roi([0], [10]), daisy.Roi([0], [10])
    )
    with daisy.profile_block(block):
        _busy(block)
    assert block.stats.gpu_mem_bytes == 0
    assert block.stats.gpu_util_pct != block.stats.gpu_util_pct  # NaN


def test_gpu_reading_reaches_the_store_and_the_report(tmp_path, gpu_reading):
    """Serial mode runs the blocks in this process, where the substituted
    reader lives; the path from there on is the one every worker uses."""
    gpu_reading(5 << 30, 80.0)
    task = _task("gpu", tmp_path, uses_gpu=True)
    assert task.uses_gpu
    assert daisy.run_blockwise([task], multiprocessing=False, progress=False)

    report = task.report()
    assert report.blocks.gpu_mem.n == 4
    assert report.blocks.gpu_mem.max == 5 << 30
    assert report.blocks.gpu_util.mean == 80.0
    assert "gpu mem" in report.render()
    assert all(r.gpu_mem_bytes == 5 << 30 for r in report.block_records())


def test_a_task_that_does_not_use_the_gpu_is_not_sampled(tmp_path, gpu_reading):
    """Without `uses_gpu` a task's blocks are measured as before: no GPU
    figures, whatever the GPU holds."""
    gpu_reading(5 << 30, 80.0)
    task = _task("cpu", tmp_path)
    assert not task.uses_gpu
    assert daisy.run_blockwise([task], multiprocessing=False, progress=False)

    report = task.report()
    assert report.blocks.has_stats
    assert not report.blocks.gpu_mem and not report.blocks.gpu_util
    assert "gpu mem" not in report.render()
    assert all(r.gpu_mem_bytes == 0 for r in report.block_records())


def test_task_arguments_after_resource_tracking_keep_their_positions(tmp_path):
    """`uses_gpu` was added at the end of the signature: a call that passes
    `requires`, `max_worker_restarts` and `skip_mask` by position, as it
    could before the parameter existed, means what it did. `daisy.v2.Task`
    is the class that takes them by position; the top-level `daisy.Task`
    passes `max_workers` on by keyword, so it never accepted this call."""
    import daisy.v2

    numpy = pytest.importorskip("numpy")
    roi = daisy.Roi([0], [10])
    task = daisy.v2.Task(
        "positional",
        daisy.Roi([0], [40]),
        roi,
        roi,
        _busy,
        None,  # check_function
        False,  # read_write_conflict
        "valid",  # fit
        2,  # max_workers
        0,  # max_retries
        None,  # timeout
        str(tmp_path / "tracking_positional"),  # done_marker_path
        True,  # resource_tracking
        {"cpu": 1},  # requires
        3,  # max_worker_restarts
        numpy.array([0, 1, 0, 0], dtype=numpy.uint8),  # skip_mask
    )
    assert task.requires == {"cpu": 1}
    assert task.max_worker_restarts == 3
    assert numpy.asarray(task.skip_mask).tolist() == [0, 1, 0, 0]
    assert not task.uses_gpu


def test_gpu_task_whose_workers_have_no_gpu_reading_runs_unchanged(tmp_path):
    """`uses_gpu` workers that never touch a GPU (or have no NVML) run as
    usual and leave the GPU statistics empty rather than zero."""
    task = _task("nogpu", tmp_path, uses_gpu=True)
    server = daisy.Server()
    states = server.run_blockwise([task], progress=False)

    assert states["nogpu"].completed_count == 4
    s = _summary(server, "nogpu")
    assert s.has_stats
    assert not s.gpu_mem and not s.gpu_util
    report = task.report()
    assert "gpu mem" not in report.render()
    assert all(r.gpu_mem_bytes == 0 for r in report.block_records())


def test_worker_processes_sample_the_gpu_only_for_a_uses_gpu_task(tmp_path):
    """The seam every subprocess and cluster worker goes through,
    `Client.acquire_block`, passes the task's `uses_gpu` on to the profiler.
    The worker function runs in its own process and substitutes that
    process's reader before its loop, so there is a reading to be had
    whether or not the task asks for it."""

    def worker():
        from daisy import _daisy

        _daisy._set_gpu_reading(5 << 30, 80.0)
        client = daisy.Client()
        while True:
            with client.acquire_block() as block:
                if block is None:
                    break
                _busy(block)

    task = _task("gpu_workers", tmp_path, process_function=worker, uses_gpu=True)
    server = daisy.Server()
    states = server.run_blockwise([task], progress=False)

    assert states["gpu_workers"].completed_count == 4
    s = _summary(server, "gpu_workers")
    assert s.gpu_mem.n == 4
    assert s.gpu_mem.max == 5 << 30
    assert s.gpu_util.mean == 80.0
    assert all(r.gpu_mem_bytes == 5 << 30 for r in task.report().block_records())

    task = _task("cpu_workers", tmp_path, process_function=worker)
    server = daisy.Server()
    states = server.run_blockwise([task], progress=False)

    assert states["cpu_workers"].completed_count == 4
    s = _summary(server, "cpu_workers")
    assert s.has_stats
    assert not s.gpu_mem and not s.gpu_util


def test_profile_block_keeps_the_innermost_measurement():
    """Nesting must be harmless: an explicit inner scope wins over an
    automatic outer one rather than being overwritten."""
    block = daisy.Block(
        daisy.Roi([0], [40]), daisy.Roi([0], [10]), daisy.Roi([0], [10])
    )
    with daisy.profile_block(block):
        with daisy.profile_block(block):
            _busy(block)
        inner = block.stats.wall_seconds
        _busy(block)
    assert block.stats.wall_seconds == inner


def test_profile_block_records_a_failing_block():
    """A block that raises still gets measured — what it cost before
    giving up is worth recording — and the exception still propagates."""
    block = daisy.Block(
        daisy.Roi([0], [40]), daisy.Roi([0], [10]), daisy.Roi([0], [10])
    )
    with pytest.raises(ValueError):
        with daisy.profile_block(block):
            raise ValueError("boom")
    assert block.stats is not None


def test_blocks_are_counted_and_measured(tmp_path):
    """The regression this overhaul fixes: subprocess workers used to report
    zero blocks because only the in-process worker loop counted. Measurement
    now happens in the worker and rides home on the block, so it does not
    matter where the block ran."""
    task = _task("counted", tmp_path)
    server = daisy.Server()
    states = server.run_blockwise([task], progress=False)
    s = _summary(server, task.task_id)

    assert states[task.task_id].completed_count == 4
    assert s.count == 4, "block count must match what the scheduler completed"
    assert s.has_stats
    assert s.cpu.total > 0
    assert s.wall.mean > 0


def test_external_worker_is_measured_without_extra_code(tmp_path):
    """A hand-written cluster worker using the documented
    `daisy.Client()` loop gets measured at the Client seam — no
    `profile_block` call of its own."""
    worker = tmp_path / "worker.py"
    worker.write_text(
        textwrap.dedent("""
        import daisy
        client = daisy.Client()
        while True:
            with client.acquire_block() as block:
                if block is None:
                    break
                acc = 0
                for i in range(200_000):
                    acc += i * i
        """)
    )

    def spawn():
        subprocess.run([sys.executable, str(worker)], check=True)

    task = _task("external", tmp_path, process_function=spawn)
    server = daisy.Server()
    states = server.run_blockwise([task], progress=False)
    s = _summary(server, "external")

    assert states["external"].completed_count == 4
    assert s.count == 4
    assert s.has_stats, "external workers must be measured too"


def test_stats_are_readable_from_the_tracking_group(tmp_path):
    """Measurements land in the zarr group, indexed by block grid
    position, readable by anything that speaks zarr v3."""
    zarr = _require_zarr_v3()
    numpy = pytest.importorskip("numpy")

    task = _task("persisted", tmp_path)
    server = daisy.Server()
    server.run_blockwise([task], progress=False)

    group = zarr.open_group(str(tmp_path / "tracking_persisted"), mode="r")
    names = sorted(name for name, _ in group.arrays())
    assert {"done", "failures", "cpu_seconds", "wall_seconds"} <= set(names)

    done = group["done"][:]
    assert done.shape == (4,)
    assert int(done.sum()) == 4, "every block marked done"
    wall = group["wall_seconds"][:]
    assert numpy.all(wall > 0), f"per-block wall times should be populated: {wall}"


def test_failures_are_counted_per_block(tmp_path):
    """Failure counts are kept whenever tracking is on, next to done."""
    zarr = _require_zarr_v3()

    def fail_one(block):
        if block.block_id[1] == 0:
            raise RuntimeError("this block always fails")

    task = linear_task(
        "failing",
        fail_one,
        4,
        max_workers=1,
        max_retries=1,
        max_worker_restarts=6,
        done_marker_path=str(tmp_path / "tracking_failing"),
    )
    server = daisy.Server()
    states = server.run_blockwise([task], progress=False)
    assert states["failing"].failed_count >= 1

    group = zarr.open_group(str(tmp_path / "tracking_failing"), mode="r")
    failures = group["failures"][:]
    # max_retries=1 → the bad block is attempted twice, both counted.
    assert int(failures[0]) >= 2, f"expected repeated failures at block 0: {failures}"
    assert int(failures[1:].sum()) == 0, "healthy blocks must not accrue failures"


def test_resource_tracking_without_a_directory_is_a_config_error(tmp_path):
    """resource_tracking has nowhere to write without tracking enabled;
    say so instead of silently measuring nothing."""
    task = linear_task(
        "nowhere",
        _busy,
        2,
        max_workers=1,
        done_marker_path=False,
        resource_tracking=True,
    )
    # with a log basedir set, measurements fall back to a run-scoped store
    # under it; only with no basedir at all is there nowhere to write
    import daisy.logging as dl

    dl.set_log_basedir(None)
    with pytest.raises(RuntimeError, match="resource_tracking"):
        daisy.Server().run_blockwise([task], progress=False)


def test_tracking_without_resource_tracking_omits_stat_arrays(tmp_path):
    """Done/failure tracking alone must not create the stat arrays, and
    the summary must report no resource figures."""
    task = linear_task(
        "plain",
        _busy,
        4,
        max_workers=1,
        done_marker_path=str(tmp_path / "tracking_plain"),
    )
    server = daisy.Server()
    server.run_blockwise([task], progress=False)

    root = tmp_path / "tracking_plain"
    assert (root / "done").is_dir()
    assert (root / "failures").is_dir()
    assert not (root / "cpu_seconds").exists()

    s = _summary(server, "plain")
    assert s.count == 4, "blocks are counted even without resource stats"
    assert not s.has_stats


def test_worker_context_advertises_resource_tracking(tmp_path):
    """The server tells workers whether to measure, so a worker never pays
    for stats the server would discard. Absent key means off — a hand-built
    Context or an older server must not switch measurement on."""
    for raw, want in (
        ("hostname=h:port=1:task_id=t:worker_id=0:resource_tracking=1", True),
        ("hostname=h:port=1:task_id=t:worker_id=0:resource_tracking=0", False),
        ("hostname=h:port=1:task_id=t:worker_id=0", False),
    ):
        ctx = daisy.Context.from_env_string(raw)
        got = str(ctx.get("resource_tracking", "0")) in ("1", "true", "True")
        assert got is want, raw


def test_worker_context_advertises_uses_gpu(tmp_path):
    """Workers learn from the server whether to sample the GPU; the context
    a worker receives carries the task's `uses_gpu`."""
    seen = tmp_path / "seen"

    def record(block):
        import os

        seen.write_text(os.environ["DAISY_CONTEXT"])

    for flag in (True, False):
        task = _task(f"ctx_{flag}", tmp_path, process_function=record, uses_gpu=flag)
        daisy.Server().run_blockwise([task], progress=False)
        ctx = daisy.Context.from_env_string(seen.read_text())
        assert ctx["uses_gpu"] == ("1" if flag else "0")


def test_no_stat_arrays_and_no_measurement_when_tracking_off(tmp_path):
    """`resource_tracking=False` must leave the stats layer entirely idle:
    only done/failures on disk, and no measured totals in the summary."""
    daisy.set_tracking_basedir(tmp_path / "tr")

    def run(flag, task_id):
        task = linear_task(
            task_id,
            lambda b: None,
            4,
            max_workers=2,
            resource_tracking=flag,
        )
        server = daisy.Server()
        server.run_blockwise([task], progress=False)
        assert server.last_report is not None
        per = server.last_report[task_id].blocks
        arrays = sorted(
            p.name for p in (tmp_path / "tr" / task_id).iterdir() if p.is_dir()
        )
        return per, arrays

    on, on_arrays = run(True, "measured")
    off, off_arrays = run(False, "unmeasured")

    # both ran the same work
    assert on.count == off.count == 4
    # ...but only the opted-in task measured anything
    assert on.has_stats and set(on_arrays) > {"done", "failures"}
    assert not off.has_stats
    assert off_arrays == ["done", "failures"]
    assert off.cpu.total == 0
    assert off.io_read.total == 0


def test_resource_tracking_without_a_path_falls_back_to_the_log_dir(tmp_path):
    daisy.logging.set_log_basedir(tmp_path / "logs")
    task = linear_task(
        "t",
        lambda b: None,
        4,
        max_workers=1,
        resource_tracking=True,
    )
    with pytest.warns(UserWarning, match="run-scoped"):
        assert daisy.run_blockwise([task], progress=False)
    stores = list((tmp_path / "logs" / "t").glob("tracking-*"))
    assert len(stores) == 1
    assert (stores[0] / "wall_seconds").exists()
