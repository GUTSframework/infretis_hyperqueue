"""Everything HyperQueue, through its `hq` CLI: a server and worker on the
link's node, workers on the job's other nodes, and `HQBackend`, which runs
tasks on a server.
"""

import contextlib
import json
import logging
import queue
import shlex
import shutil
import socket
import subprocess
import sys
import threading
import time
import tomllib
from collections.abc import Generator
from pathlib import Path
from typing import Any, Literal, NotRequired, TypedDict, cast

from gutsrun.executor import Resources

# The pinned HyperQueue release; flake.nix and scripts/get-hq.sh read the same file.
VERSION: str = tomllib.loads(Path(__file__).with_name("hq-release.toml").read_text())["version"]

log = logging.getLogger("gutsrun.hq")

# How long the HQ server may take to start. It has started when it has
# written hq-current, a symlink in its server directory to the running
# server's files; clients and workers find the server through it.
SERVER_START_TIMEOUT_SECONDS = 60
# How often to look for hq-current while the server starts.
SERVER_START_POLL_SECONDS = 0.1
# How long a stopped server or worker may take to exit before it is killed.
PROCESS_STOP_TIMEOUT_SECONDS = 10
# How long close() waits for the thread that reads the event stream to end.
EVENT_READER_STOP_TIMEOUT_SECONDS = 5
# How long `hq worker list` may take to answer. It answers in well under a
# second when the server is reachable.
WORKER_LIST_TIMEOUT_SECONDS = 30


# Starts a command through gutsrun.clean_signals, with an empty signal mask:
# the HQ server and workers, which otherwise inherit what Slurm blocks.
CLEAN_SIGNALS = [sys.executable, "-m", "gutsrun.clean_signals"]


class HQError(Exception):
    """No suitable hq binary, the server did not start, or hq refused a call."""


# --- The JSON that `hq` prints ------------------------------------------------------
# The types below describe the output of `hq worker list` and `hq journal stream`,
# as HQ 0.26.2 prints it. Each lists only the keys this module reads; HQ prints more.


class WorkerResource(TypedDict):
    """One resource of a worker, as `hq worker list` prints it."""

    name: str  # e.g. "cpus", "gpus/nvidia", "mem"
    kind: str  # "range", "list", "groups" or "sum"
    # A "range" resource's items are the indices start to end, both included.
    start: NotRequired[int]
    end: NotRequired[int]
    values: NotRequired[list[str]]  # a "list" resource's items, e.g. GPU indices
    groups: NotRequired[list[list[str]]]  # a "groups" resource's items, e.g. CPUs by socket


class TaskFinishedEvent(TypedDict):
    type: Literal["task-finished"]
    job: int
    task: int


class TaskFailedEvent(TypedDict):
    type: Literal["task-failed"]
    job: int
    task: int
    error: NotRequired[str]  # what the task wrote to $HQ_ERROR_FILENAME, or HQ's reason


class CanceledTask(TypedDict):
    job_id: int
    job_task_id: int


class TaskCanceledEvent(TypedDict):
    """One event for all tasks a `hq job cancel` cancelled."""

    type: Literal["task-canceled"]
    tasks: list[CanceledTask]


# The events that end a task. `hq journal stream` prints one JSON object
# per line, {"time": ..., "event": {...}}; most events are of other types,
# and one (after a job cancel) has no type at all.
TaskEndEvent = TaskFinishedEvent | TaskFailedEvent | TaskCanceledEvent
TASK_END_TYPES = ("task-finished", "task-failed", "task-canceled")


def find_hq_binary(root: str | Path) -> str:
    """Returns the hq binary: bin/hq in the checkout, else the one on PATH.
    Raises HQError if there is none, or if it is not VERSION. The other
    functions here take the binary this returns."""
    bundled = Path(root) / "bin" / "hq"
    hq = str(bundled) if bundled.exists() else shutil.which("hq")
    if hq is None:
        raise HQError("no hq in bin/ or on PATH; run scripts/get-hq.sh")
    version = subprocess.run([hq, "--version"], capture_output=True, text=True).stdout.strip()
    if not version.endswith(f"v{VERSION}"):
        raise HQError(f"need hq {VERSION}, have: {version}")
    return hq


def free_port() -> int:
    """Returns a TCP port nothing on this node listens on now. The server binds it
    a moment later; another process taking it in between makes the server
    fail to start, and the link with it."""
    with socket.socket() as s:
        s.bind(("", 0))
        return s.getsockname()[1]


def count_cpus_and_gpus_per_worker(hq: str, server_dir: str | Path,
                                   gpu_resource: str = "gpus/nvidia") -> list[tuple[int, int]]:
    """Returns how many CPUs and GPUs (`gpu_resource`) each connected worker
    of the server has, as (CPUs, GPUs). HQ detects a node's NVIDIA GPUs when
    the worker starts. Raises HQError if hq fails, or does not answer within
    WORKER_LIST_TIMEOUT_SECONDS."""
    try:
        done = subprocess.run([hq, "--server-dir", str(server_dir), "--output-mode", "json",
                               "worker", "list"], capture_output=True, text=True,
                              timeout=WORKER_LIST_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired as e:
        raise HQError(f"hq worker list: no answer within {WORKER_LIST_TIMEOUT_SECONDS} s") from e
    if done.returncode != 0:
        raise HQError(f"hq worker list: {done.stderr.strip()}")
    workers: list[dict[str, Any]] = json.loads(done.stdout)
    return [(count_resource(worker, "cpus"), count_resource(worker, gpu_resource))
            for worker in workers]


def count_resource(worker: dict[str, Any], name: str) -> int:
    """Returns how many items of the resource `name` (e.g. CPUs or GPUs) one
    worker of `hq worker list` has, or 0 if it has none. HQ lists the items
    in one of three ways (`WorkerResource`), depending on how the worker
    got them: as a range of indices, a list of them, or groups of them."""
    # In a worker's JSON, the resource list is at configuration → resources → resources:
    # the first "resources" is an object that holds the list (and other settings).
    resources: list[WorkerResource] = worker["configuration"]["resources"]["resources"]
    count = 0
    for resource in resources:
        if resource["name"] != name:
            continue
        if "start" in resource and "end" in resource:  # a "range"
            count += resource["end"] - resource["start"] + 1
        elif "values" in resource:  # a "list"
            count += len(resource["values"])
        elif "groups" in resource:  # "groups"
            count += sum(len(group) for group in resource["groups"])
        else:
            raise HQError(f"hq worker list: cannot count the {resource['kind']!r} "
                          f"resource {name!r}")
    return count


@contextlib.contextmanager
def running_server_and_worker(hq: str, server: Path, log_prefix: str, cores: int,
                              env: dict[str, str] | None = None) -> Generator[None]:
    """Runs an HQ server and one worker on this node for the `with` block.
    The worker, and so its tasks, runs in `env`. Stops both and removes the
    server directory when the block ends, also on errors.

    The access file (`<server>/access.json`: host, ports, keys) is written
    before the server starts, so workers on other nodes can start at any
    time: they find it, and retry every 2 s until the server listens.

    Both run in a session of their own: a Ctrl-C in the terminal goes to
    the caller, which stops its tasks before the `with` block stops HQ.
    Both start with an empty signal mask (`gutsrun.clean_signals`).

    An existing `server` directory is removed first, with a warning: it is
    left over from a server that was not stopped (a link killed hard, a
    launcher that crashed), or another server is using it right now."""
    if server.exists():
        log.warning(f"warning: removing the existing HQ server directory {server}")
        shutil.rmtree(server, ignore_errors=True)
    server.mkdir(parents=True)
    access = server / "access.json"
    done = subprocess.run([hq, "server", "generate-access", str(access),
                           "--host", socket.gethostname(),
                           "--client-port", str(free_port()), "--worker-port", str(free_port())],
                          capture_output=True, text=True)
    if done.returncode != 0:
        raise HQError(f"hq server generate-access: {done.stderr.strip()}")
    processes: list[subprocess.Popen[bytes]] = []
    try:
        with open(f"{log_prefix}-hq-server.log", "wb") as out:
            processes.append(subprocess.Popen(
                [*CLEAN_SIGNALS, hq, "server", "start", "--server-dir", str(server),
                 "--access-file", str(access)],
                stdout=out, stderr=subprocess.STDOUT, start_new_session=True))
        # The server writes hq-current on this node, so no NFS cache hides it.
        deadline = time.monotonic() + SERVER_START_TIMEOUT_SECONDS
        while not (server / "hq-current").exists():
            if processes[0].poll() is not None or time.monotonic() > deadline:
                raise HQError(f"hq server did not start; see {log_prefix}-hq-server.log")
            time.sleep(SERVER_START_POLL_SECONDS)
        with open(f"{log_prefix}-hq-worker.log", "wb") as out:
            processes.append(subprocess.Popen(
                [*CLEAN_SIGNALS, hq, "worker", "start", "--server-dir", str(server),
                 "--cpus", str(cores)],
                stdout=out, stderr=subprocess.STDOUT, env=env, start_new_session=True))
        log.info(f"hq server and worker started in {server}")
        yield
    finally:
        subprocess.run([hq, "server", "stop", "--server-dir", str(server)],
                       capture_output=True)
        for process in processes:
            try:
                process.wait(timeout=PROCESS_STOP_TIMEOUT_SECONDS)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        shutil.rmtree(server, ignore_errors=True)


@contextlib.contextmanager
def running_workers_on_other_nodes(hq: str, server: Path, log_prefix: str, other_nodes: int,
                                   cores: int, env: dict[str, str] | None = None
                                   ) -> Generator[None]:
    """Runs an HQ worker on each of the job's nodes other than this one, of
    which there are `other_nodes`, for the `with` block. (This node runs the
    server and its own worker: `running_server_and_worker`.) The workers
    run in one srun step, in `env` (srun passes the environment on to the
    step); each logs to `<log_prefix>-hq-worker-<node>.log`. Each starts
    with an empty signal mask (`gutsrun.clean_signals`), which Slurm does
    not give an srun step on every site.

    A worker that dies during the block ends neither the block nor the
    other workers (`--kill-on-bad-exit=0`): HQ reruns its tasks elsewhere.

    When the block ends, this stops the HQ server, which tells every worker
    to stop, and then terminates the step: srun answers SIGTERM by killing
    whatever of it is left. The caller enters this block inside
    `running_server_and_worker`'s, so this one ends first, while the server
    still runs; that server's own stop then finds nothing left to do."""
    # --relative=1: the nodes after the first, which runs this link.
    # --cpus-per-task: a step gets one CPU per task unless told otherwise,
    # and the worker and its tasks would be confined to it.
    argv = ["srun", f"--nodes={other_nodes}", f"--ntasks={other_nodes}", "--ntasks-per-node=1",
            "--relative=1", f"--cpus-per-task={cores}", "--kill-on-bad-exit=0",
            f"--output={log_prefix}-hq-worker-%N.log",
            *CLEAN_SIGNALS, hq, "worker", "start", "--server-dir", str(server),
            "--cpus", str(cores)]
    log.info(f"hq workers on {other_nodes} more node(s): {shlex.join(argv)}")
    step = subprocess.Popen(argv, env=env)
    try:
        yield
    finally:
        subprocess.run([hq, "server", "stop", "--server-dir", str(server)],
                       capture_output=True)
        step.terminate()
        step.wait()
        log.info(f"hq workers on the other nodes: srun exit {step.returncode}")


class HQBackend:
    """Runs the tasks of a `gutsrun.executor.TaskExecutor` on an HQ server,
    through the `hq` CLI: the executor's backend (`gutsrun.executor.Backend`).

    - One open HQ job per backend; each executor task is the task of that
      job whose id is the executor's task id as a number (`--array <task_id>`),
      so task ids must be numbers. HQ refuses a second task with the same id.
    - Completion comes from one `hq journal stream`, which prints an event
      per line, starting with every event since the server started. If it
      ends while the backend is open, the tasks in flight fail.
    - A task reports its error by writing it to $HQ_ERROR_FILENAME (set with
      `--task-dir`) and exiting non-zero; the text arrives in the
      `task-failed` event. HQ cuts it to about the first 2 KiB, so a long
      traceback loses its end, where the exception is; the task's stderr
      log, kept for failed tasks, has all of it.
    - Logs of finished tasks are deleted by HQ (`:rm-if-finished`); those of
      failed and cancelled tasks are kept.
    - HQ reruns a task whose worker was lost while it ran. After 5 lost
      workers (HQ's default `--crash-limit`), the task fails instead.
    - HQ 0.26.2 cancels whole jobs only, so `close()` cancels every task in
      flight at once, with SIGINT to each task's process group."""

    def __init__(self, hq: str, server_dir: str | Path | None = None, *,
                 gpu_resource: str = "gpus/nvidia", time_request: str | None = None) -> None:
        """Opens the backend's HQ job and starts reading HQ's events.

        `hq`: the hq binary (`find_hq_binary`). `server_dir`: the HQ
        server's directory; when None, hq looks in $HQ_SERVER_DIR, then in
        its own default. `gpu_resource`: the HQ resource name that
        `Resources.gpus` asks for. `time_request`: HQ's `--time-request`
        for every task, e.g. "30m": a worker with less time left does not
        start the task (off when None)."""
        # The start of every hq command line.
        self.hq_argv = [hq, "--output-mode", "quiet"]
        if server_dir is not None:
            self.hq_argv += ["--server-dir", str(server_dir)]
        self.gpu_resource = gpu_resource
        self.time_request = time_request
        self.job = int(self._run(["job", "open"]))
        # HQ's task id -> the executor's task id, until the task is reported ended.
        self._live: dict[int, str] = {}
        self._ended: queue.SimpleQueue[tuple[int, str | None]] = queue.SimpleQueue()
        self._closing = False
        self._stream = subprocess.Popen([*self.hq_argv, "journal", "stream"],
                                        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self._reader = threading.Thread(target=self._read_events, name="gutsrun-hq-events",
                                        daemon=True)
        self._reader.start()

    def _run(self, command: list[str], *args: str) -> str:
        """Runs `hq <command> <args>` and returns its output. Raises HQError
        if hq fails, naming only the `command` (e.g. ["job", "cancel"]), not
        the `args`: those can be long, such as a task's whole command line."""
        done = subprocess.run([*self.hq_argv, *command, *args], capture_output=True, text=True)
        if done.returncode != 0:
            raise HQError(f"hq {' '.join(command)}: {done.stderr.strip()}")
        return done.stdout.strip()

    def submit(self, task_id: str, argv: list[str], res: Resources, stdout: str,
               stderr: str) -> None:
        args = ["--job", str(self.job), "--array", str(int(task_id)), "--task-dir",
                "--stdout", stdout.format(instance="%{INSTANCE_ID}") + ":rm-if-finished",
                "--stderr", stderr.format(instance="%{INSTANCE_ID}") + ":rm-if-finished"]
        if res.nodes:
            # A multi-node task asks for nothing else: HQ refuses --nodes
            # with --cpus or --resource. It gets whole workers.
            args += ["--nodes", str(res.nodes)]
        else:
            args += ["--cpus", str(res.cores)]
            if res.gpus:
                args += ["--resource", f"{self.gpu_resource}={res.gpus}"]
        if res.cwd:
            args += ["--cwd", res.cwd]
        for name, value in res.env.items():
            args += ["--env", f"{name}={value}"]
        if self.time_request:
            args += ["--time-request", self.time_request]
        self._live[int(task_id)] = task_id
        try:
            self._run(["submit"], *args, "--", *argv)
        except BaseException:
            del self._live[int(task_id)]
            raise

    def poll(self) -> list[tuple[str, str | None]]:
        """Returns the tasks that ended since the last call, as (task_id, None)
        or (task_id, error); see `gutsrun.executor.Backend.poll`.

        The reader thread puts every end it sees on `_ended`; this takes
        them off and turns HQ's task id back into the executor's task id. A
        task's end is reported once: a second one (e.g. a lost event stream
        after a task already failed) finds the task gone from `_live` and is
        dropped."""
        ended: list[tuple[str, str | None]] = []
        while not self._ended.empty():
            hq_task_id, error = self._ended.get()
            task_id = self._live.pop(hq_task_id, None)
            if task_id is not None:
                ended.append((task_id, error))
        return ended

    def close(self, reason: str = "executor shut down") -> None:
        """Cancels the tasks in flight, closes the job, stops reading events.
        A failed hq call is logged, not raised: at shutdown the server may
        be gone already, and the rest of the shutdown still has to run."""
        self._closing = True
        if self._live:
            try:
                self._run(["job", "cancel"], str(self.job), "--reason", reason)
            except HQError as e:
                log.warning(f"could not cancel HQ job {self.job}: {e}")
        try:
            self._run(["job", "close"], str(self.job))
        except HQError as e:
            log.warning(f"could not close HQ job {self.job}: {e}")
        if self._stream.poll() is None:
            self._stream.terminate()
        self._reader.join(timeout=EVENT_READER_STOP_TIMEOUT_SECONDS)

    def _read_events(self) -> None:
        """Turns the job's task events into (hq_task_id, None | error) on `_ended`.
        If the stream ends while the backend is open, or has a line this
        cannot read, every task in flight fails: an end it missed would
        leave its task waiting forever. The run stops, and its next start
        redoes them."""
        assert self._stream.stdout is not None
        failure: str | None = None
        # Any exception is caught: this thread must not end silently.
        try:
            for line in self._stream.stdout:
                try:
                    self._put_task_ends(line)
                except Exception as e:  # a line that is not the JSON expected
                    log.exception(f"cannot read this hq journal stream line: {line!r}")
                    failure = f"hq journal stream unreadable: a bad line ({type(e).__name__}: {e})"
                    break
        except Exception as e:  # reading itself failed, e.g. on bytes that are not UTF-8
            log.exception("cannot read the hq journal stream")
            failure = f"hq journal stream unreadable ({type(e).__name__}: {e})"
        if failure is None:
            self._stream.wait()
            stderr = self._stream.stderr.read().strip() if self._stream.stderr else ""
            failure = f"hq journal stream ended (exit {self._stream.returncode})"
            if stderr:
                failure += f": {stderr}"
        else:
            self._stream.terminate()
            self._stream.wait()
        if not self._closing:
            for hq_task_id in list(self._live):
                self._ended.put((hq_task_id, failure))

    def _put_task_ends(self, line: str) -> None:
        """Puts the ends of this job's tasks that one line of the event
        stream reports on `_ended`. Raises if the line is not the JSON
        expected."""
        event: dict[str, Any] = json.loads(line)["event"]
        if event.get("type") in TASK_END_TYPES:
            for hq_task_id, error in self._task_ends(cast(TaskEndEvent, event)):
                self._ended.put((hq_task_id, error))

    def _task_ends(self, event: TaskEndEvent) -> list[tuple[int, str | None]]:
        """Returns the tasks of this job that `event` ends: (hq_task_id, None)
        for a finished one, (hq_task_id, error) for a failed or cancelled one; [] if
        it ends none of them."""
        if event["type"] == "task-canceled":
            return [(task["job_task_id"], "cancelled") for task in event["tasks"]
                    if task["job_id"] == self.job]
        if event["job"] != self.job:
            return []
        if event["type"] == "task-failed":
            return [(event["task"], event.get("error", "failed"))]
        return [(event["task"], None)]

