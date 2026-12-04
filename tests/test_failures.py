"""Failure injection on a real HQ server: a worker killed under a running
task, a task that cannot start, a cancel, a lost or unreadable event
stream, a failing close, a server without its access file, HQ started
with a blocked signal."""

import contextlib
import signal
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import helpers
import pytest
from conftest import wait_for

from gutsrun import TaskExecutor, TaskFailed
from gutsrun.executor import Resources
from gutsrun.hq import CLEAN_SIGNALS, HQBackend, HQError, running_server_and_worker


def test_hq_reruns_task_after_worker_crash(hq_cluster, tmp_path):
    ex = TaskExecutor(HQBackend(hq_cluster.hq, hq_cluster.dir), tmp_path / "spool")
    try:
        started = tmp_path / "started"
        fut = ex.submit(helpers.slow, str(started), 2.0)
        wait_for(lambda: Path(f"{started}.0").exists(), what="first instance started")
        hq_cluster.workers[0].send_signal(signal.SIGKILL)
        hq_cluster.workers[0].wait()
        hq_cluster.add_worker()
        # HQ reruns it as instance 1; the instance-0 process died with its worker.
        assert fut.result(timeout=60) == "1"
    finally:
        ex.shutdown()


def test_hq_task_that_cannot_start_reports_why(hq_cluster, tmp_path):
    ex = TaskExecutor(HQBackend(hq_cluster.hq, hq_cluster.dir), tmp_path / "spool")
    try:
        # The interpreter cannot start: the task fails without a result.
        ex.python = "/nonexistent/python"
        with pytest.raises(TaskFailed, match="task 00000000: Cannot execute"):
            ex.submit(helpers.square, 2).result(timeout=60)
    finally:
        ex.shutdown()


def test_hq_shutdown_cancels_running_tasks_with_sigint(hq_cluster, tmp_path):
    """HQ cancels with SIGINT to the task's process group; the call unwinds
    (an MD engine would stop its program there) and the task's log stays."""
    ex = TaskExecutor(HQBackend(hq_cluster.hq, hq_cluster.dir), tmp_path / "spool")
    started = tmp_path / "started"
    fut = ex.submit(helpers.slow, str(started), 60.0)
    wait_for(lambda: Path(f"{started}.0").exists(), what="task started")
    ex.shutdown(wait=False, cancel_futures=True)
    with pytest.raises(TaskFailed, match="cancelled"):
        fut.result(timeout=1)
    stderr = ex.dir / "log" / "00000000.0.err"
    wait_for(lambda: "KeyboardInterrupt" in stderr.read_text(), what="KeyboardInterrupt")


@pytest.mark.hq
def test_hq_time_request_holds_a_move_that_would_not_fit(tmp_path):
    """A worker with less time left than a task requests does not start it."""
    import shutil

    from conftest import HQCluster

    if shutil.which("hq") is None:
        pytest.skip("no hq binary (run inside `nix develop`)")
    cluster = HQCluster(tmp_path, "--time-limit", "10m")
    try:
        fits = TaskExecutor(HQBackend(cluster.hq, cluster.dir, time_request="1m"),
                            tmp_path / "a")
        too_long = TaskExecutor(HQBackend(cluster.hq, cluster.dir, time_request="1h"),
                                tmp_path / "b")
        held = too_long.submit(helpers.square, 3)
        assert fits.submit(helpers.square, 2).result(timeout=60) == 4
        time.sleep(1)
        assert not held.done()
        fits.shutdown()
        too_long.shutdown(wait=False, cancel_futures=True)
    finally:
        cluster.stop()


def test_hq_lost_event_stream_fails_the_tasks_in_flight(hq_cluster, tmp_path):
    """The run then stops, and its next start redoes the moves."""
    backend = HQBackend(hq_cluster.hq, hq_cluster.dir)
    ex = TaskExecutor(backend, tmp_path / "spool")
    started = tmp_path / "started"
    try:
        fut = ex.submit(helpers.slow, str(started), 60.0)
        wait_for(lambda: Path(f"{started}.0").exists(), what="task started")
        backend._stream.kill()
        with pytest.raises(TaskFailed, match="hq journal stream ended \\(exit -9\\)\n"):
            fut.result(timeout=10)
    finally:
        ex.shutdown(wait=False, cancel_futures=True)


def test_hq_close_logs_what_failed_and_still_closes(hq_cluster, tmp_path, caplog):
    """With the server gone, both the cancel and the close fail; each is
    logged, and close() still ends. No executor polls here, so the task is
    still in flight when close() runs."""
    backend = HQBackend(hq_cluster.hq, hq_cluster.dir)
    log = str(tmp_path / "task.{instance}")
    backend.submit("1", ["sleep", "60"], Resources(), log, log)
    hq_cluster.stop()
    backend.close()
    assert "could not cancel HQ job" in caplog.text
    assert "could not close HQ job" in caplog.text


# Answers `job open` with job 1 and most other calls with success. `journal
# stream` prints $FAKE_HQ_LINE (default: a line that is not JSON), with
# printf's escapes; `server generate-access` fails.
FAKE_HQ = """\
#!/usr/bin/env bash
while [[ $1 == --* ]]; do shift 2; done
case "$1 $2" in
  "job open") echo 1 ;;
  "journal stream") sleep 0.5; printf '%b\n' "${FAKE_HQ_LINE:-not json}"; sleep 30 ;;
  "server generate-access") echo "cannot bind" >&2; exit 1 ;;
esac
"""


@pytest.fixture
def fake_hq(tmp_path):
    path = tmp_path / "hq"
    path.write_text(FAKE_HQ)
    path.chmod(0o755)
    return str(path)


def test_hq_unreadable_event_stream_fails_the_tasks_in_flight(fake_hq, tmp_path):
    ex = TaskExecutor(HQBackend(fake_hq), tmp_path / "spool")
    try:
        fut = ex.submit(helpers.square, 2)
        with pytest.raises(TaskFailed, match="hq journal stream unreadable: a bad line"):
            fut.result(timeout=10)
    finally:
        ex.shutdown(wait=False, cancel_futures=True)


def test_hq_event_stream_that_cannot_be_decoded_fails_the_tasks_in_flight(
        fake_hq, tmp_path, monkeypatch, caplog):
    """A read error is not blamed on a line: there is none."""
    monkeypatch.setenv("FAKE_HQ_LINE", "\\xff")
    ex = TaskExecutor(HQBackend(fake_hq), tmp_path / "spool")
    try:
        fut = ex.submit(helpers.square, 2)
        with pytest.raises(TaskFailed, match="hq journal stream unreadable \\(UnicodeDecodeError"):
            fut.result(timeout=10)
    finally:
        ex.shutdown(wait=False, cancel_futures=True)
    assert "cannot read the hq journal stream" in caplog.text
    assert "this hq journal stream line" not in caplog.text


def test_hq_server_that_cannot_get_its_access_file_is_an_hq_error(fake_hq, tmp_path):
    with pytest.raises(HQError, match="generate-access: cannot bind"):
        with running_server_and_worker(fake_hq, tmp_path / "server", str(tmp_path / "x"), 1):
            pass


def signal_set(status: str, field: str) -> int:
    """A `Sig...` field of a /proc/<pid>/status text, as a number."""
    return int(next(line for line in status.splitlines() if line.startswith(f"{field}:"))
               .split()[1], 16)


def bit(signum: int) -> int:
    return 1 << (signum - 1)


@contextlib.contextmanager
def sigchld_blocked() -> Iterator[None]:
    """SIGCHLD blocked in this thread for the block, as Slurm passes it on."""
    old = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGCHLD})
    try:
        yield
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, old)


@pytest.mark.skipif(not Path("/proc/self/status").exists(), reason="needs /proc")
def test_clean_signals_starts_a_command_with_no_signal_blocked_or_ignored():
    with sigchld_blocked():
        status = subprocess.run([*CLEAN_SIGNALS, "cat", "/proc/self/status"],
                                capture_output=True, text=True, check=True).stdout
    assert signal_set(status, "SigBlk") == 0
    assert signal_set(status, "SigIgn") & (bit(signal.SIGPIPE) | bit(signal.SIGXFSZ)) == 0


def test_clean_signals_reports_a_command_that_does_not_start():
    done = subprocess.run([*CLEAN_SIGNALS, "/nonexistent/hq"], capture_output=True, text=True)
    assert done.returncode == 127
    assert "cannot run /nonexistent/hq" in done.stderr


# `server generate-access` and `server stop` succeed; `server start` marks
# itself started; `worker start` copies its own /proc status into the server
# directory. Both then exit. Python, not bash: bash resets the signal mask of
# some of the commands it runs, which would hide what the worker inherits.
RECORDING_HQ = """\
import shutil, sys
from pathlib import Path
command, server = sys.argv[1:3], Path(sys.argv[4]) if len(sys.argv) > 4 else None
if command == ["server", "start"]:
    (server / "hq-current").touch()
elif command == ["worker", "start"]:
    shutil.copy("/proc/self/status", server / "worker-status.tmp")
    (server / "worker-status.tmp").rename(server / "worker-status")
"""


@pytest.mark.skipif(not Path("/proc/self/status").exists(), reason="needs /proc")
def test_hq_worker_starts_with_no_signal_blocked(tmp_path):
    fake = tmp_path / "hq"
    fake.write_text(f"#!{sys.executable}\n{RECORDING_HQ}")
    fake.chmod(0o755)
    server = tmp_path / "server"
    with sigchld_blocked():
        with running_server_and_worker(str(fake), server, str(tmp_path / "x"), 1):
            wait_for(lambda: (server / "worker-status").exists(), what="worker started")
            status = (server / "worker-status").read_text()
    assert signal_set(status, "SigBlk") == 0


def test_hq_server_directory_left_over_is_removed_with_a_warning(hq_cluster, tmp_path, caplog):
    server = tmp_path / "server"
    (server / "001").mkdir(parents=True)
    with running_server_and_worker(hq_cluster.hq, server, str(tmp_path / "x"), 1):
        assert (server / "hq-current").exists()
    assert f"removing the existing HQ server directory {server}" in caplog.text
