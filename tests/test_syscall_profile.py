"""Check stage attribution independently of platform permissions and real tracing."""
import csv
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from src.syscall_profile import overlay_intervals, stage_intervals, summarize_trace, trace_calls
from src.run_common import create_profiles, parse_args


def marker(pid, time, action, stage):
    text = f"YELP_STAGE|test|{pid}|{action}|{stage}"
    return f'{pid} {time:.6f} write(9, "{text}", {len(text)}) = {len(text)} <0.000001>\n'


def test_nested_stage_intervals():
    assert stage_intervals([(1, "enter", "compute"), (2, "enter", "score"),
                            (3, "exit", "score"), (4, "exit", "compute")]) == [
        (1, 2, "compute"), (2, 3, "score"), (3, 4, "compute")]
    assert overlay_intervals([(1, 4, "compute")], [(2, 3, "read")]) == [
        (1, 2, "compute"), (2, 3, "read"), (3, 4, "compute")]


def test_trace_summary_workers_threads_and_blocking_calls(tmp_path):
    trace = tmp_path / "trace.log"
    trace.write_text(
        marker(1, 1, "root", "root") + marker(1, 2, "enter", "compute")
        + '1 2.010000 clone(flags=CLONE_THREAD) = 3 <0.000010>\n'
        + '1 2.100000 futex(0, FUTEX_WAIT, 0 <unfinished ...>\n'
        + marker(2, 2.2, "enter", "read")
        + '2 2.210000 read(4, "review", 6) = 6 <0.010000>\n'
        + marker(1, 2.3, "enter", "merge")
        + '3 2.310000 openat(AT_FDCWD, "missing", O_RDONLY) = -1 ENOENT (No such file) <0.010000>\n'
        + marker(2, 2.4, "exit", "read") + marker(1, 2.5, "exit", "merge")
        + marker(1, 2.6, "exit", "compute")
        + '1 2.900000 <... futex resumed>) = 0 <0.800000>\n'
        + '1 3.000000 read(4, "unmarked warmup", 15) = 15 <0.020000>\n'
    )
    calls = list(trace_calls(trace))
    assert any(call[3] == "futex" and call[1] == 2.1 for call in calls)
    summarize_trace(trace, tmp_path / "profiles", "test")

    def summary(stage):
        with (tmp_path / "profiles" / f"{stage}.csv").open() as stream:
            return {row["syscall"]: row for row in csv.DictReader(stream)}

    compute, read, merge = summary("compute"), summary("read"), summary("merge")
    assert "write" not in compute  # instrumentation markers are excluded
    assert "read" not in compute  # excludes worker-local reads and unmarked warm-up
    assert int(read["read"]["calls"]) == 1
    assert int(merge["openat"]["errors"]) == 1  # native thread inherits driver stage
    assert float(compute["futex"]["traced_s"]) == pytest.approx(0.3)
    assert float(merge["futex"]["traced_s"]) == pytest.approx(0.2)


def test_bad_markers_fail_instead_of_producing_misleading_profiles():
    with pytest.raises(ValueError, match="Unclosed"):
        stage_intervals([(1, "enter", "compute")])
    with pytest.raises(ValueError, match="Unbalanced"):
        stage_intervals([(1, "exit", "compute")])


@pytest.mark.parametrize("options,expected", [([], None), (["--profile"], "python"),
                                            (["--profile", "python"], "python"),
                                            (["--profile", "syscalls"], "syscalls")])
def test_common_mode_selection(options, expected, monkeypatch, tmp_path):
    import src.syscall_profile as backend
    launches = []
    monkeypatch.setattr(backend, "launch_if_needed", lambda args: launches.append(args.profile))
    monkeypatch.setattr(sys, "argv", ["runner", "--input", "reviews.json", "--output", str(tmp_path / "out.csv"), *options])
    args = parse_args()
    assert args.profile == expected
    assert launches == (["syscalls"] if expected == "syscalls" else [])
    if expected:
        monkeypatch.setenv(backend.TOKEN_ENV, "test")
        profile = create_profiles(args)
        assert profile.directory == tmp_path / f"out.csv.profiles/{expected}"
        profile.finish()


def test_missing_strace_has_clear_error(monkeypatch, tmp_path):
    import argparse
    import src.syscall_profile as backend
    monkeypatch.delenv(backend.TOKEN_ENV, raising=False)
    monkeypatch.setattr(backend.shutil, "which", lambda name: None)
    with pytest.raises(RuntimeError, match="requires Linux/WSL and strace"):
        backend.launch_if_needed(argparse.Namespace(profile_dir=None, output=str(tmp_path / "out.csv")))


@pytest.mark.skipif(sys.platform != "linux" or not os.path.exists("/usr/bin/time"),
                    reason="shared Slurm job uses Linux utilities (GNU time in /usr/bin/time)")
@pytest.mark.parametrize("extra,mode", [("", None), ("--profile", "python"),
                                      ("--profile python", "python"),
                                      ("--profile syscalls", "syscalls"),
                                      ("--profile=syscalls", "syscalls")])
def test_shared_job_routes_modes_to_separate_folders(tmp_path, extra, mode):
    runner = tmp_path / ".venv/bin/python"
    runner.parent.mkdir(parents=True)
    runner.write_text(
        "#!/usr/bin/env python3\nimport json, os, sys\nfrom pathlib import Path\n"
        "Path(os.environ['CAPTURE']).write_text(json.dumps(sys.argv[1:]))\n")
    runner.chmod(0o755)
    source = tmp_path / "reviews.json"
    source.write_text("{}\n")
    env = dict(os.environ, SLURM_SUBMIT_DIR=str(tmp_path), SLURM_JOB_ID="123",
               SLURM_CPUS_PER_TASK="4", VERSION="dask", WORKERS="2", EXTRA=extra,
               OUT=str(tmp_path / "results"), TABLE_ROOT=str(tmp_path / "tables"),
               INPUT_PARQUET=str(source), REFERENCE_TABLE=str(source), CAPTURE=str(tmp_path / "args.json"))
    env.pop("SLURM_ARRAY_JOB_ID", None)
    env.pop("SLURM_ARRAY_TASK_ID", None)
    job = Path(__file__).resolve().parents[1] / "jobs/run.sbatch"
    subprocess.run(["bash", str(job)], env=env, check=True, capture_output=True, text=True)
    args = json.loads((tmp_path / "args.json").read_text())
    if mode:
        expected = tmp_path / f"results/profiles/{mode}/job123/dask_w2_rep1"
        assert args[args.index("--profile-dir") + 1] == str(expected)
        assert expected.with_name(expected.name + "_time_v.txt").exists()
    else:
        assert "--profile-dir" not in args
        assert args[args.index("--results") + 1] == str(tmp_path / "results/timings/job123/dask_w2_rep1.csv")
