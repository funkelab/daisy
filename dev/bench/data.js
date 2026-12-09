window.BENCHMARK_DATA = {
  "lastUpdate": 1796842503974,
  "repoUrl": "https://github.com/funkelab/daisy",
  "entries": {
    "daisy": [
      {
        "commit": {
          "author": {
            "name": "William Patton",
            "username": "pattonw",
            "email": "pattonw@hhmi.org"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "4e1ba81d07c07c62144d507443d7b4a8570c1f34",
          "message": "Run coverage from pytest addopts; make the ty job check the tests (#98)\n\n* Run coverage from pytest addopts so a bare `uv run pytest` is the CI command\n\n`[tool.pytest.ini_options] addopts` now carries `--cov --cov-report=term-missing`,\nso the README's `uv run pytest` prints the coverage table and enforces\n`[tool.coverage.report] fail_under` the same way CI does. The CI step drops the\nflags it no longer needs. A single-file run can skip the floor with `--no-cov`.\n\nCo-Authored-By: Claude Mythos 5.1 <noreply@anthropic.com>\n\n* Type-check the tests for real: build the package for ty, fill the stub gaps\n\nThe ty job ran with only the lint group installed, so neither `daisy` nor\npytest nor funlib.geometry resolved and, with unresolved-import ignored, every\nname in tests/ was Unknown and no diagnostic could fire. The job now builds\nthe extension and installs the dev group (`uv run --group lint ty check`),\nthe unresolved-import override is gone, and rich sits in the lint group so\nthe optional import in daisy/logging.py resolves too. `--error-on-warning`\nin CI and the README, since nothing is excluded, overridden or ignored.\n\nIn a synced environment that command reported 34 diagnostics, all in tests/.\nFive were stub gaps: `_daisy.pyi` now declares `Context.from_env_string` and\nthe `return_states`, `host` and `summary` keywords `Pipeline.run_blockwise`\nforwards, with overloads for the bool / states-dict return. The rest were\ntest code: submodules accessed as attributes after a bare `import daisy`\n(now imported explicitly), `Optional` results indexed without a guard (now\nasserted), the dynamic `daisy_states` attribute on KeyboardInterrupt (read\nwith getattr), and deliberately wrong argument types (passed through `Any`).\n\nCo-Authored-By: Claude Mythos 5.1 <noreply@anthropic.com>\n\n* Track import time and test duration across commits\n\nThe tests job times its own `uv run pytest`, measures the cold import of\nthe package's headline modules (benchmarks/run.py), and uploads the two\nnumbers as an artifact from one matrix cell. The benchmark workflow runs\nwhen a tests run on main completes, downloads that artifact, creates the\ngh-pages branch if it is missing, and publishes with github-action-benchmark\nto gh-pages:dev/bench, with a comparison table in the job summary and a\ncommit comment when a metric gets 1.5x worse. The docs gain a Benchmarks\npage that charts every metric from that data, one line per metric with the\ncommit on hover and click; the docs workflow now runs after each benchmark\nrun and copies dev/bench from gh-pages into the deployed site, so the\ncharts carry the newest point and the action's own dashboard keeps its URL.\nNothing runs the test suite twice.\n\nCo-Authored-By: Claude Mythos 5.1 <noreply@anthropic.com>\n\n* benchmarks: format run.py\n\n---------\n\nCo-authored-by: Claude Mythos 5.1 <noreply@anthropic.com>",
          "timestamp": "2026-11-05T03:34:59Z",
          "url": "https://github.com/funkelab/daisy/commit/4e1ba81d07c07c62144d507443d7b4a8570c1f34"
        },
        "date": 1793850037923,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "import daisy (cold)",
            "value": 58.632,
            "range": "± 4.303",
            "unit": "ms",
            "extra": "interpreter startup 10.9 ms subtracted; n=10"
          },
          {
            "name": "pytest wall time",
            "value": 59.938,
            "unit": "s",
            "extra": "`uv run pytest` in the tests job"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "William Patton",
            "username": "pattonw",
            "email": "pattonw@hhmi.org"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "b8b405455ad51c6e90ae56c28c81426c26bb6376",
          "message": "Deploy docs on version tags and by hand only (#100)\n\n* Deploy docs on version tags and by hand only\n\nThe docs workflow now runs on a v* tag push and on workflow_dispatch, and\nnot on every push or pull request commit. A tag or a manual run on main\ndeploys; a manual run on any other branch builds without deploying, which\nis how a pull request's docs are checked once it is ready to merge.\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n* Run the lowest-direct test leg against the declared floors\n\nThe resolution mode was passed to `uv sync` only. The next step, a plain\n`uv run pytest`, saw a lockfile written in another mode, re-resolved to the\nnewest versions and replaced the environment, so the leg named\nlowest-direct tested unlocked newest versions instead. The mode is now set\nonce as UV_RESOLUTION for the whole job.\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n* Raise the pytest-cov floor to 7\n\nWith branch coverage on, pytest-cov 6.x fails when it combines the data\nfiles written by daisy's worker processes: 'Can't combine statement\ncoverage data with branch data'. The lowest-direct test legs install\npytest-cov 6.0.0 and failed after all tests passed. 6.0 to 6.3 all fail;\n7.0.0 passes.\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n* Build the macOS arm64 wheel on macos-15\n\nGitHub now rejects the macos-14 runner ('The configuration\nmacos-14-arm64-us-default is not supported'), so the aarch64 wheel job\nwas cancelled before it started.\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n* Raise the cloudpickle floor to 3.1.1\n\ncloudpickle 3.0.0 and 3.1.0 raise RecursionError when pickling a worker\nfunction on Python 3.14, so daisy cannot start a worker subprocess. The\npy3.14 lowest-direct test leg installs 3.0.0 and failed 25 tests. 3.1.1\npasses. The floor moves in both the runtime dependency and the dev group.\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Fable 5.2 <noreply@anthropic.com>",
          "timestamp": "2026-11-11T23:37:56Z",
          "url": "https://github.com/funkelab/daisy/commit/b8b405455ad51c6e90ae56c28c81426c26bb6376"
        },
        "date": 1794440624402,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "import daisy (cold)",
            "value": 38.052,
            "range": "± 1.765",
            "unit": "ms",
            "extra": "interpreter startup 7.6 ms subtracted; n=10"
          },
          {
            "name": "pytest wall time",
            "value": 50.219,
            "unit": "s",
            "extra": "`uv run pytest` in the tests job"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Will",
            "username": "pattonw",
            "email": "wllmpttn24@gmail.com"
          },
          "committer": {
            "name": "Will",
            "username": "pattonw",
            "email": "wllmpttn24@gmail.com"
          },
          "id": "d54de4612dd17f41ce59263874f626a5ba7848a3",
          "message": "Bump version to 2.0.2\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>",
          "timestamp": "2026-11-12T16:30:07Z",
          "url": "https://github.com/funkelab/daisy/commit/d54de4612dd17f41ce59263874f626a5ba7848a3"
        },
        "date": 1794501291809,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "import daisy (cold)",
            "value": 53.785,
            "range": "± 0.931",
            "unit": "ms",
            "extra": "interpreter startup 9.6 ms subtracted; n=10"
          },
          {
            "name": "pytest wall time",
            "value": 58.236,
            "unit": "s",
            "extra": "`uv run pytest` in the tests job"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "William Patton",
            "username": "pattonw",
            "email": "pattonw@hhmi.org"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "7a67fff6395b1719aaf61412187abfdc23648d2b",
          "message": "Make Sphinx warnings fatal in the docs build (#101)\n\nAdd -W to sphinx-build in docs.yml and to the two build commands in the\nREADME, so a broken cross-reference or autodoc import fails the docs job\ninstead of publishing silently. The build is already warning-free.\n\nCo-authored-by: Claude Fable 5.2 <noreply@anthropic.com>",
          "timestamp": "2026-11-13T18:12:02Z",
          "url": "https://github.com/funkelab/daisy/commit/7a67fff6395b1719aaf61412187abfdc23648d2b"
        },
        "date": 1794593822675,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "import daisy (cold)",
            "value": 43.636,
            "range": "± 0.596",
            "unit": "ms",
            "extra": "interpreter startup 8.5 ms subtracted; n=10"
          },
          {
            "name": "pytest wall time",
            "value": 54.158,
            "unit": "s",
            "extra": "`uv run pytest` in the tests job"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "9c589ea9b4de499b4433a411b77ec02deac3ee60",
          "message": "Bump soupsieve from 2.10 to 4.0 (#102)\n\nBumps [soupsieve](https://github.com/facelessuser/soupsieve) from 2.10 to 4.0.\n- [Release notes](https://github.com/facelessuser/soupsieve/releases)\n- [Commits](https://github.com/facelessuser/soupsieve/compare/2.10...4.0)\n\n---\nupdated-dependencies:\n- dependency-name: soupsieve\n  dependency-version: '4.0'\n  dependency-type: indirect\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-13T18:12:30Z",
          "url": "https://github.com/funkelab/daisy/commit/9c589ea9b4de499b4433a411b77ec02deac3ee60"
        },
        "date": 1794594020828,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "import daisy (cold)",
            "value": 56.398,
            "range": "± 1.275",
            "unit": "ms",
            "extra": "interpreter startup 11.1 ms subtracted; n=10"
          },
          {
            "name": "pytest wall time",
            "value": 58.722,
            "unit": "s",
            "extra": "`uv run pytest` in the tests job"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "William Patton",
            "username": "pattonw",
            "email": "pattonw@hhmi.org"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "91781ba1dde096fbcf466d257df8d1a300b6da23",
          "message": "Add the block-daisy logo to the README and docs (#103)\n\nCo-authored-by: Claude Fable 5.2 <noreply@anthropic.com>",
          "timestamp": "2026-11-13T18:13:01Z",
          "url": "https://github.com/funkelab/daisy/commit/91781ba1dde096fbcf466d257df8d1a300b6da23"
        },
        "date": 1794594073219,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "import daisy (cold)",
            "value": 42.83,
            "range": "± 0.685",
            "unit": "ms",
            "extra": "interpreter startup 8.3 ms subtracted; n=10"
          },
          {
            "name": "pytest wall time",
            "value": 54.505,
            "unit": "s",
            "extra": "`uv run pytest` in the tests job"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "cb26a361c74c28363d553cf22b1d6281e230bd91",
          "message": "Bump tornado from 6.6 to 6.6.1 (#104)\n\nBumps [tornado](https://github.com/tornadoweb/tornado) from 6.6 to 6.6.1.\n- [Changelog](https://github.com/tornadoweb/tornado/blob/master/docs/releases.rst)\n- [Commits](https://github.com/tornadoweb/tornado/compare/v6.6.0...v6.6.1)\n\n---\nupdated-dependencies:\n- dependency-name: tornado\n  dependency-version: 6.6.1\n  dependency-type: indirect\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-16T19:32:21Z",
          "url": "https://github.com/funkelab/daisy/commit/cb26a361c74c28363d553cf22b1d6281e230bd91"
        },
        "date": 1794857809972,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "import daisy (cold)",
            "value": 42.968,
            "range": "± 0.575",
            "unit": "ms",
            "extra": "interpreter startup 8.2 ms subtracted; n=10"
          },
          {
            "name": "pytest wall time",
            "value": 53.411,
            "unit": "s",
            "extra": "`uv run pytest` in the tests job"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "William Patton",
            "username": "pattonw",
            "email": "pattonw@hhmi.org"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "b1a918ce9674c63ca032841f4adf75f265de27fe",
          "message": "Run the wheel smoke test through uv; bump actions to Node 24 majors (#105)\n\n* Run the wheel smoke test through uv instead of pip\n\nThe test-wheel job was the only Python step in the workflows that used\nactions/setup-python and pip. It now installs uv and runs the same script\nwith uv run --with <built wheel>, so the wheel under test is the file from\nthe build job and its dependencies come from PyPI.\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n* Bump workflow actions to their Node 24 majors\n\nEvery job was annotated 'Node.js 20 is deprecated'. Each action moves to\nits newest major tag, and astral-sh/setup-uv is on one major (v7) in every\nworkflow instead of v5 in lint and v6 elsewhere.\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Fable 5.2 <noreply@anthropic.com>",
          "timestamp": "2026-11-16T19:31:34Z",
          "url": "https://github.com/funkelab/daisy/commit/b1a918ce9674c63ca032841f4adf75f265de27fe"
        },
        "date": 1794857858841,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "import daisy (cold)",
            "value": 55.455,
            "range": "± 1.243",
            "unit": "ms",
            "extra": "interpreter startup 10.2 ms subtracted; n=10"
          },
          {
            "name": "pytest wall time",
            "value": 59.857,
            "unit": "s",
            "extra": "`uv run pytest` in the tests job"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "William Patton",
            "username": "pattonw",
            "email": "pattonw@hhmi.org"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "cdf7e891774ed354483c55f6c0d73a77d9bff89d",
          "message": "Tests: specification-style rewrite, faster shared setup, subprocess coverage (#106)\n\n* Organise tests by public surface; drop timing gates and negative assertions\n\n- Dissolve test_review_fixes.py, test_server_loop_fixes.py and\n  test_tracking_fixes.py into the files for the surfaces they test.\n- Delete the two wall-clock speed-up gates (skipped in CI) and their helpers.\n- Replace negative assertions with exact ones; delete the two tests that only\n  asserted the absence of a warning.\n- Merge the two test_workers_close variants into one parametrized test that\n  asserts the lock state; delete the strict xfail for the removed daisy.tcp\n  API and the import-only dependency test; rename the test_basic tests.\n- Clear the tracking basedir after every test in conftest so one test's\n  setting cannot reach the next.\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n* Measure coverage in worker subprocesses\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n* Test traceback capping, summaries, serial runs, serialization and display order through the public API\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n* Add specification tests for log modes, log helpers, summaries, observers and compat shims\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n* Speed up the suite: shorter timeouts and sleeps, fewer worker starts, shared task helper, merged duplicates\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Fable 5.2 <noreply@anthropic.com>",
          "timestamp": "2026-11-25T16:12:45Z",
          "url": "https://github.com/funkelab/daisy/commit/cdf7e891774ed354483c55f6c0d73a77d9bff89d"
        },
        "date": 1795623438125,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "import daisy (cold)",
            "value": 60.25,
            "range": "± 3.872",
            "unit": "ms",
            "extra": "interpreter startup 11.5 ms subtracted; n=10"
          },
          {
            "name": "pytest wall time",
            "value": 60.548,
            "unit": "s",
            "extra": "`uv run pytest` in the tests job"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "github-actions[bot]",
            "username": "github-actions[bot]",
            "email": "41898282+github-actions[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "86c76b1435fef54c01751067b93501ce56930e0a",
          "message": "Upgrade uv.lock (#107)\n\nCo-authored-by: pattonw <14844826+pattonw@users.noreply.github.com>",
          "timestamp": "2026-12-09T18:37:24Z",
          "url": "https://github.com/funkelab/daisy/commit/86c76b1435fef54c01751067b93501ce56930e0a"
        },
        "date": 1796841723358,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "import daisy (cold)",
            "value": 43.266,
            "range": "± 0.452",
            "unit": "ms",
            "extra": "interpreter startup 8.9 ms subtracted; n=10"
          },
          {
            "name": "pytest wall time",
            "value": 48.427,
            "unit": "s",
            "extra": "`uv run pytest` in the tests job"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "William Patton",
            "username": "pattonw",
            "email": "pattonw@hhmi.org"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "b40cbec5548381ebe3d128234a64a8dc504aaf65",
          "message": "Measure GPU memory and utilisation per block from NVML (#109)\n\n* Measure GPU memory and utilisation per block from NVML\n\nWith resource tracking on, the block profiler samples NVML in the process\nthat runs the block: a background thread reads every 100 ms while a block\nis in flight, and the finishing thread takes one more reading. The peak\nmemory of the process goes to gpu_mem_bytes and the mean utilisation of\nthe devices it is on to gpu_util_pct. Both slots existed in the tracking\nstore and were always 0 and NaN; they keep those values when nothing is\nmeasured.\n\nThe task report gains blocks.gpu_mem and blocks.gpu_util over the blocks\nthat had a reading, and the panel prints them when there are any.\n\nNVML is loaded at run time on Linux through nvml-wrapper.\n\nCloses #108\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n* Sample the GPU only for tasks that set uses_gpu\n\nGPU sampling is opt-in per task. Task(uses_gpu=True) rides to the workers\nin the worker context, as resource_tracking does, and\ndaisy.profile_block(block, gpu=True) asks for a hand-scoped measurement.\nA task without the flag never opens NVML and is measured as before.\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n* Remove a committed coverage data file; ignore .coverage.*\n\nA data file from a local parallel coverage run was added by mistake in\n0c820ea. Coverage's subprocess patch writes one `.coverage.<host>.<pid>.<random>`\nfile per worker process, and .gitignore covered only the combined\n`.coverage`.\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n* Put Task's uses_gpu parameter last, after skip_mask\n\nIt had been inserted after resource_tracking, which shifted requires,\nmax_worker_restarts and skip_mask by one for a caller of daisy.v2.Task\n(or daisy._daisy.Task) passing them by position: such a call raised\nTypeError. The top-level daisy.Task forwards max_workers by keyword and\nso never took these by position. Adds a test of the positional call.\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n* RUN_STATS: drop the superseded GPU section; say what the NVML dependency is\n\nThe section \"GPU is reserved, not faked\" described the slots as always\nNaN / 0 and contradicted the section above it. The NVIDIA library is\nopened with dlopen at run time and is not needed to build or install;\nthe nvml-wrapper crate is a build dependency on Linux, which the text\nand the changelog entry denied.\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n* Read the GPU for a block that creates the process's first context\n\nBetween two scans of all devices, a reading asked only the devices the\nprocess was found on at the last scan. When that scan found it on none,\nthe list was empty: a block that created the GPU context after the scan\nand finished before the next one was due recorded 0 and NaN while the\nprocess held GPU memory. A process on no device is now looked for on all\ndevices at every reading, which costs one scan per block until it is\nfound. The scan bookkeeping moves out of the NVML module, behind a\nDevices trait, so tests can drive it without a GPU.\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n* Test that worker processes pass the task's uses_gpu to the profiler\n\nThe tests with a substituted reading ran in serial mode only, so the\ncall in Client.acquire_block, which every subprocess and cluster worker\ngoes through, could drop uses_gpu and nothing failed. A 0-argument\nworker function runs in its own process: it substitutes that process's\nreader and then runs the documented Client loop, once for a task with\nuses_gpu and once for one without. No hook in the package is needed.\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n* Type-check the positional Task test: skip_mask may be None to the checker\n\nCo-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Fable 5.2 <noreply@anthropic.com>",
          "timestamp": "2026-12-09T18:37:38Z",
          "url": "https://github.com/funkelab/daisy/commit/b40cbec5548381ebe3d128234a64a8dc504aaf65"
        },
        "date": 1796841827836,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "import daisy (cold)",
            "value": 42.883,
            "range": "± 0.227",
            "unit": "ms",
            "extra": "interpreter startup 8.3 ms subtracted; n=10"
          },
          {
            "name": "pytest wall time",
            "value": 48.717,
            "unit": "s",
            "extra": "`uv run pytest` in the tests job"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "William Patton",
            "username": "pattonw",
            "email": "pattonw@hhmi.org"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "54b3ac022ee5c03c544e5c216a440a32244d65d3",
          "message": "Bump version to 2.0.3 (#111)\n\nMove the changelog entry added since v2.0.2 (GPU memory and utilisation\nper block) into a 2.0.3 section and add its comparison link.\n\nCo-authored-by: Claude Fable 5.2 <noreply@anthropic.com>",
          "timestamp": "2026-12-09T18:49:21Z",
          "url": "https://github.com/funkelab/daisy/commit/54b3ac022ee5c03c544e5c216a440a32244d65d3"
        },
        "date": 1796842501859,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "import daisy (cold)",
            "value": 56.361,
            "range": "± 0.547",
            "unit": "ms",
            "extra": "interpreter startup 10.6 ms subtracted; n=10"
          },
          {
            "name": "pytest wall time",
            "value": 56.625,
            "unit": "s",
            "extra": "`uv run pytest` in the tests job"
          }
        ]
      }
    ]
  }
}