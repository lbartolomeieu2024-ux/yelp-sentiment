"""Trace once with strace, then assign syscalls to marked stage intervals.

Driver stages are the fallback for scheduler/background activity. Worker-local
read/score stages override them. Nested stages are exclusive, as in cProfile.
Only time overlapping a marked stage is retained, including for blocking calls.
"""
from bisect import bisect_right
from collections import defaultdict
from contextlib import contextmanager
import csv
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import uuid

TOKEN_ENV = "YELP_SYSCALL_TOKEN"
DIRECTORY_ENV = "YELP_SYSCALL_DIRECTORY"
LINE = re.compile(r"^\s*(\d+)\s+(\d+\.\d+)\s+(.*)$")
CALL = re.compile(r"^(\w+)\(")
DURATION = re.compile(r"<([\d.]+)>\s*$")
STAGE = re.compile(r"^[a-z_]+$")


class SyscallProfiles:
    def __init__(self, directory, worker=False):
        self.directory = Path(directory)
        if not worker:
            self.directory.mkdir(parents=True, exist_ok=False)
        self.token = os.environ[TOKEN_ENV]
        self.pid = os.getpid()
        self.fd = os.open(os.devnull, os.O_WRONLY)
        if not worker:
            self._mark("root", "root")

    def _mark(self, action, name):
        message = f"YELP_STAGE|{self.token}|{self.pid}|{action}|{name}"
        os.write(self.fd, message.encode("ascii"))

    @contextmanager
    def stage(self, name):
        if not STAGE.fullmatch(name):
            raise ValueError(f"Invalid syscall stage name: {name}")
        self._mark("enter", name)
        try:
            yield
        finally:
            self._mark("exit", name)

    def save_worker(self):
        pass  # the external tracer already records every worker

    def finish(self, keep_worker_profiles=False):
        from src.timing import collect_worker_tasks, write_worker_tables
        tasks = collect_worker_tasks(self.directory)
        if tasks:
            write_worker_tables(self.directory, tasks)
        os.close(self.fd)
        print("Syscall stage markers recorded; summaries are built after the tracer exits.")


def worker_profiles(directory):
    if os.environ.get(TOKEN_ENV) and str(Path(directory).resolve()) == os.environ.get(DIRECTORY_ENV):
        return SyscallProfiles(directory, worker=True)
    from src.timing import Profiles
    return Profiles(directory, worker=True)


def launch_if_needed(args):
    """Re-execute under strace once, following subprocesses and native threads."""
    directory = Path(args.profile_dir or Path(args.output + ".profiles") / "syscalls").resolve()
    if os.environ.get(TOKEN_ENV) and os.environ.get(DIRECTORY_ENV) == str(directory):
        return
    executable = shutil.which("strace")
    if executable is None:
        raise RuntimeError("--profile syscalls requires Linux/WSL and strace (install with: sudo apt install strace)")
    if directory.exists():
        raise FileExistsError(f"Profile directory already exists: {directory}")
    token = uuid.uuid4().hex
    env = dict(os.environ, **{TOKEN_ENV: token, DIRECTORY_ENV: str(directory), "LC_ALL": "C"})
    with TemporaryDirectory(prefix="yelp-strace-") as temporary:
        trace = Path(temporary) / "trace.log"
        command = [executable, "-f", "-qq", "-ttt", "-T", "-s", "256", "-o", str(trace),
                   sys.executable, *sys.argv]
        result = subprocess.run(command, env=env)
        if result.returncode == 0:
            summarize_trace(trace, directory, token)
            print("Syscall-profiled run: no benchmark timing row was recorded.")
        else:
            print("Syscall profiling failed; inspect stderr for strace permissions or runner errors.", file=sys.stderr)
    raise SystemExit(result.returncode)


def trace_calls(path):
    """Stream complete strace records, joining unfinished/resumed calls."""
    pending = {}
    with Path(path).open(encoding="utf-8", errors="replace") as stream:
        for line in stream:
            match = LINE.match(line)
            if not match:
                continue
            pid, stamp, body = int(match[1]), float(match[2]), match[3]
            if "<unfinished ...>" in body:
                pending[pid] = (stamp, body.split("<unfinished ...>")[0])
                continue
            if body.startswith("<... "):
                if pid not in pending:
                    continue
                stamp, prefix = pending.pop(pid)
                body = prefix + body.split("resumed>", 1)[-1]
            call, duration = CALL.match(body), DURATION.search(body)
            if call and duration:
                yield pid, stamp, float(duration[1]), call[1], body


def stage_intervals(events):
    """Build disjoint intervals; an inner stage pauses its enclosing stage."""
    stack, intervals, previous = [], [], None
    for stamp, action, name in sorted(events, key=lambda event: event[0]):
        if previous is not None and stack and stamp > previous:
            intervals.append((previous, stamp, stack[-1]))
        if action == "enter":
            stack.append(name)
        elif not stack or stack.pop() != name:
            raise ValueError("Unbalanced syscall stage markers")
        previous = stamp
    if stack:
        raise ValueError("Unclosed syscall stage markers")
    return intervals


def overlay_intervals(driver, local):
    """Worker stages override the driver; unmarked periods remain excluded."""
    if not local:
        return driver
    boundaries = sorted({point for start, end, _ in driver + local for point in (start, end)})
    starts = [[item[0] for item in intervals] for intervals in (driver, local)]
    combined = []
    for start, end in zip(boundaries, boundaries[1:]):
        label = None
        for intervals, begin in zip((driver, local), starts):
            index = bisect_right(begin, start) - 1
            if index >= 0 and intervals[index][1] > start:
                label = intervals[index][2]
        if label:
            if combined and combined[-1][1] == start and combined[-1][2] == label:
                combined[-1] = (combined[-1][0], end, label)
            else:
                combined.append((start, end, label))
    return combined


def summarize_trace(trace, directory, token):
    """Write syscall counts/errors and summed overlapping duration per stage."""
    marker = re.compile(rf'write\(\d+, "YELP_STAGE\|{re.escape(token)}\|(\d+)\|(root|enter|exit)\|([a-z_]+)"')
    events, owners, root = defaultdict(list), {}, None
    # First pass collects boundaries and thread ownership; only markers are retained.
    for pid, stamp, duration, name, body in trace_calls(trace):
        match = marker.match(body)
        if match:
            owner, action, stage = int(match[1]), match[2], match[3]
            if action == "root":
                root = owner
            else:
                events[owner].append((stamp, action, stage))
        elif name in ("clone", "clone3") and "CLONE_THREAD" in body:
            child = re.search(r"= (\d+)\s+<", body)
            if child:
                owners[int(child[1])] = pid
    if root is None:
        raise ValueError("No syscall stage markers found: strace did not capture the runner")
    intervals = {pid: stage_intervals(items) for pid, items in events.items()}
    driver = intervals.get(root, [])
    timelines, totals = {}, defaultdict(lambda: defaultdict(lambda: [0, 0, 0.0]))
    for pid, stamp, duration, name, body in trace_calls(trace):
        if marker.match(body):
            continue
        owner = pid
        while owner in owners:
            owner = owners[owner]
        if owner not in timelines:
            timeline = driver if owner == root else overlay_intervals(driver, intervals.get(owner, []))
            timelines[owner] = (timeline, [item[0] for item in timeline])
        timeline, starts = timelines[owner]
        index = max(0, bisect_right(starts, stamp) - 1)
        contributions = defaultdict(float)
        while index < len(timeline) and timeline[index][0] <= stamp + duration:
            start, end, stage = timeline[index]
            overlap = min(end, stamp + duration) - max(start, stamp)
            if overlap > 0 or (duration == 0 and start <= stamp < end):
                contributions[stage] += max(overlap, 0)
            index += 1
        error = int(bool(re.search(r"= -1 [A-Z]", body)))
        for stage, seconds in contributions.items():
            values = totals[stage][name]
            values[0] += 1
            values[1] += error
            values[2] += seconds
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    for stage in sorted({name for items in events.values() for _, _, name in items}):
        path = directory / f"{stage}.csv"
        with path.open("w", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(["syscall", "calls", "errors", "traced_s"])
            for name, (calls, errors, seconds) in sorted(totals[stage].items(), key=lambda item: -item[1][2]):
                writer.writerow([name, calls, errors, f"{seconds:.9f}"])
        print(f"SYSCALL PROFILE {stage}: {path}")
    (directory / "README.txt").write_text(
        "Counts are calls overlapping each stage; a blocking call can touch multiple stages.\n"
        "traced_s sums overlapping syscall duration across traced threads/processes; it is not wall time.\n"
        "Nested and worker-local stages override enclosing driver stages. Background activity uses the driver stage.\n"
        "Unmarked warm-up, validation, imports and shutdown are excluded. Marker writes are excluded.\n"
        "Tracing adds overhead. Raw trace is temporary and deleted after summaries are generated.\n")
