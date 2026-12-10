"""A `concurrent.futures.Executor` that runs each call as a task of a
backend (HyperQueue: `gutsrun.hq.HQBackend`).

Drop-in for `ProcessPoolExecutor` where the caller only uses `submit`,
`map` and `shutdown` (infretis does, through `loop.run_in_executor`).
Differences:

- Every call runs in a fresh process, so `initializer(*initargs)` runs
  before every call, not once per worker.
- Calls, arguments and results must pickle by reference, as with the
  spawn start method; functions defined in `__main__` do not.
- `submit(..., resource_dict={...})` sets one call's resources
  (cores, gpus, cwd, env, nodes), as in executorlib.
- A call that raises fails its future with TaskFailed, whose message ends
  with the task's traceback (about 2 KiB of it; all of it is in the task's
  stderr log, which is kept), not with the call's own exception.

Completion: a watcher thread asks the backend every
`poll_interval_seconds` which tasks ended (under HQ, from its event
stream), and reads the result file of each one that finished. Inputs and
results of ended tasks are deleted (inode budget); the backend deletes the
logs of tasks that finished.

Each executor has its own directory in the spool directory; those of
earlier executors stay until someone deletes them:

    <spool>/<executor>/in/<task_id>.pkl    the call: sys.path, then (fn,
                                           args, kwargs, initializer, initargs)
    <spool>/<executor>/out/<task_id>.pkl   the value of a call that returned
    <spool>/<executor>/log/<task_id>.<instance>.{out,err}
                                           kept for failed and cancelled
                                           tasks (the instance goes up when
                                           HQ reruns a task after its worker
                                           crashed)

Files are written plainly. A task reads its input after the executor has
closed it, and the executor reads a result only once the backend reports
the task finished, so a reader on another node sees the whole file (NFS
gives that guarantee from close to open).
"""

import logging
import os
import pickle
import secrets
import sys
import threading
import time
from collections.abc import Callable, Iterable
from concurrent.futures import Executor, Future
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

log = logging.getLogger(__name__)

_SRC = str(Path(__file__).resolve().parent.parent)  # makes `gutsrun` importable in tasks

# How long the watcher thread waits between two questions to the backend
# about which tasks ended. It is also how long a finished call can wait
# before its future is settled.
POLL_INTERVAL_SECONDS = 0.02
# How long to wait for the result file of a task that the backend reports
# finished. On a shared file system the file can show up late on this node.
RESULT_TIMEOUT_SECONDS = 60

class TaskFailed(Exception):
    """The call raised, or the task process broke, or it was cancelled."""


@dataclass
class Resources:
    """What one task needs. Modelled on executorlib's `resource_dict`."""

    cores: int = 1
    gpus: int = 0
    cwd: str | None = None
    env: dict[str, str] = field(default_factory=dict)
    # Whole nodes, for a task that starts its own processes on each (e.g.
    # with srun); `cores` and `gpus` are then not used: the task has all
    # of each node. HQ gives the task's process, on the first of its nodes,
    # their list in $HQ_NODE_FILE. 0: a task on `cores` cores of one node.
    nodes: int = 0

    @classmethod
    def from_dict(cls, resource_dict: dict[str, Any] | None,
                  default: "Resources") -> "Resources":
        """Returns a copy of `default`, with the keys in `resource_dict`
        replaced (`env` is merged). Never `default` itself: callers change
        what they get."""
        resource_dict = resource_dict or {}
        unknown = set(resource_dict) - {"cores", "gpus", "cwd", "env", "nodes"}
        if unknown:
            raise ValueError(f"unknown resource keys: {sorted(unknown)}")
        return cls(
            cores=resource_dict.get("cores", default.cores),
            gpus=resource_dict.get("gpus", default.gpus),
            cwd=resource_dict.get("cwd", default.cwd),
            env={**default.env, **resource_dict.get("env", {})},
            nodes=resource_dict.get("nodes", default.nodes),
        )


class Backend(Protocol):
    """Starts task processes and reports the ones that ended; it never
    sees the call or the result, which travel through the spool directory.
    `gutsrun.hq.HQBackend` is the one in use; tests use fakes."""

    def submit(self, task_id: str, argv: list[str], res: Resources, stdout: str,
               stderr: str) -> None:
        """Start (or queue) a task. `stdout`/`stderr` contain `{instance}`.
        The task process finds a file to write its error to in
        $HQ_ERROR_FILENAME. Logs of tasks that finish are deleted."""

    def poll(self) -> list[tuple[str, str | None]]:
        """Tasks that ended since the last call: (task_id, None) for a clean
        exit, (task_id, message) for a failure, with the error the task wrote
        if it wrote one."""
        ...

    def close(self) -> None:
        """Cancel what is left and free the backend's resources."""


class TaskExecutor(Executor):
    """Runs each submitted call as one task of `backend`, a fresh
    `python -m gutsrun.task` process; see the module docstring.

    - `spool_dir`: where calls, results and task logs go; on a file system
      the tasks can reach.
    - `max_workers`: informational, for code that reads it; the backend
      limits how many tasks run at once.
    - `initializer(*initargs)`: runs in the task process before every call.
    - `resource_dict`: default resources per call (cores, gpus, cwd, env, nodes);
      `submit(..., resource_dict=...)` overrides them for one call.
    - `python`: the interpreter tasks run with.
    - `poll_interval_seconds`: time between asking the backend which tasks
      ended.
    - `result_timeout_seconds`: how long to wait for the result file of a
      task that finished, in case the shared file system shows it late.
    """

    def __init__(self, backend: Backend, spool_dir: str | Path, *,
                 max_workers: int | None = None,
                 initializer: Callable[..., object] | None = None,
                 initargs: Iterable[Any] = (), resource_dict: dict[str, Any] | None = None,
                 python: str = sys.executable,
                 poll_interval_seconds: float = POLL_INTERVAL_SECONDS,
                 result_timeout_seconds: float = RESULT_TIMEOUT_SECONDS) -> None:
        self.backend = backend
        self.max_workers = max_workers  # informational; the backend limits concurrency
        self.initializer, self.initargs = initializer, tuple(initargs)
        self.default_resources = Resources.from_dict(resource_dict, Resources())
        self.python = python
        self.poll_interval_seconds = poll_interval_seconds
        self.result_timeout_seconds = result_timeout_seconds

        self.spool = Path(spool_dir).resolve()
        # The executor's directory: its start time, so the directories sort
        # by it, then 8 random hex digits. Without them, two executors started
        # in the same second (as in the tests) would get the same directory,
        # and the second one's mkdir would fail.
        self.dir = self.spool / f"{time.strftime('%Y%m%dT%H%M%S')}-{secrets.token_hex(4)}"
        for subdir in ("in", "out", "log"):
            (self.dir / subdir).mkdir(parents=True)

        self._lock = threading.Lock()  # guards _pending, _seq and backend calls
        self._pending: dict[str, Future[Any]] = {}
        self._finished: dict[str, float] = {}  # task_id -> when; its result is not readable yet
        self._seq = 0
        self._shutdown = False
        self._stop = threading.Event()
        self._watcher = threading.Thread(target=self._watch, name="gutsrun-watcher", daemon=True)
        self._watcher.start()

    # --- Executor API -------------------------------------------------------

    def submit[Result](self, fn: Callable[..., Result], /, *args: Any,
                       resource_dict: dict[str, Any] | None = None,
                       **kwargs: Any) -> Future[Result]:
        """Run `fn(*args, **kwargs)` as a task; `resource_dict` overrides
        the executor's default resources for this call. Returns a Future of
        what `fn` returns (`Result`)."""
        res = Resources.from_dict(resource_dict, self.default_resources)
        res.env = {**res.env, "PYTHONPATH": _pythonpath(res.env.get("PYTHONPATH"))}
        with self._lock:
            if self._shutdown:
                raise RuntimeError("cannot schedule new futures after shutdown")
            # The call's task id: this executor's count of calls so far. HQBackend
            # submits each call as the HQ array task with this id, so it must be
            # a number. The 8 digits make the files in in/, out/ and log/ sort
            # in submit order. It is taken under the lock, so two threads never
            # get the same one.
            task_id = f"{self._seq:08d}"
            self._seq += 1
            (self.dir / "in" / f"{task_id}.pkl").write_bytes(
                pickle.dumps(sys.path)
                + pickle.dumps((fn, args, kwargs, self.initializer, self.initargs)))
            future: Future[Result] = Future()
            future.set_running_or_notify_cancel()  # it runs as soon as the backend starts it
            self._pending[task_id] = future
            argv = [self.python, "-m", "gutsrun.task", str(self.dir), task_id]
            log_base = str(self.dir / "log" / f"{task_id}.{{instance}}")
            try:
                self.backend.submit(task_id, argv, res, log_base + ".out", log_base + ".err")
            except BaseException:
                del self._pending[task_id]
                raise
        return future

    def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
        """Accept no more calls; with `wait`, wait for the pending ones.
        `cancel_futures` cancels the pending tasks instead. Calls still
        pending after that fail with TaskFailed."""
        with self._lock:
            self._shutdown = True
            if cancel_futures:
                for fut in self._pending.values():
                    fut.set_exception(TaskFailed("cancelled at shutdown"))
                self._pending.clear()
        if wait:
            while True:
                with self._lock:
                    if not self._pending:
                        break
                time.sleep(self.poll_interval_seconds)
        self._stop.set()
        self._watcher.join()
        with self._lock:
            self.backend.close()
            for fut in self._pending.values():
                fut.set_exception(TaskFailed("executor shut down"))
            self._pending.clear()

    # --- internals ------------------------------------------------------------

    def _watch(self) -> None:
        while not self._stop.is_set():
            try:
                self._collect()
            except Exception:
                log.exception("gutsrun watcher")
            self._stop.wait(self.poll_interval_seconds)

    def _collect(self) -> None:
        with self._lock:
            ended = self.backend.poll()
        now = time.monotonic()
        for task_id, error in ended:
            if error is None:
                self._finished[task_id] = now
            else:
                stderr = self.dir / "log" / f"{task_id}.*.err"
                failed = TaskFailed(f"task {task_id}: {error}\n(stderr: {stderr})")
                self._deliver(task_id, failed, None)
        for task_id, since in list(self._finished.items()):
            failed, value = None, None
            try:
                with open(self.dir / "out" / f"{task_id}.pkl", "rb") as f:
                    value = pickle.load(f)
            except FileNotFoundError:
                if now - since < self.result_timeout_seconds:
                    continue  # not visible here yet; try again
                failed = TaskFailed(f"task {task_id}: finished without writing a result")
            except Exception as e:
                failed = TaskFailed(f"task {task_id}: unreadable result: {e!r}")
            del self._finished[task_id]
            if failed is None and now > since:  # not visible at the first read
                log.info(f"task {task_id}: result visible {now - since:.2f} s after it finished")
            self._deliver(task_id, failed, value)

    def _deliver(self, task_id: str, failed: TaskFailed | None, value: Any) -> None:
        """Delete the task's files and settle its future, with `failed` if
        set, else with `value`."""
        (self.dir / "in" / f"{task_id}.pkl").unlink(missing_ok=True)
        (self.dir / "out" / f"{task_id}.pkl").unlink(missing_ok=True)
        with self._lock:
            fut = self._pending.pop(task_id, None)
        if fut is not None:
            if failed is not None:
                fut.set_exception(failed)
            else:
                fut.set_result(value)


def _pythonpath(existing: str | None) -> str:
    """Returns the PYTHONPATH for a task. A task's environment is its HQ
    worker's, plus the task's `Resources.env`; it is not this process's.

    The parts, in order:
    - gutsrun's source directory (`_SRC`). A task runs `python -m
      gutsrun.task`, which has to import gutsrun before it can read the
      caller's sys.path from its input file.
    - `existing`: the PYTHONPATH in the task's `Resources.env`, if any.
    - this process's PYTHONPATH, so the task sees what the caller sees."""
    parts = [_SRC] + ([existing] if existing else []) + [os.environ.get("PYTHONPATH", "")]
    return os.pathsep.join(part for part in parts if part)
