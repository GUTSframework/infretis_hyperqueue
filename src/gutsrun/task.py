"""Run one task: `python -m gutsrun.task <executor-dir> <task_id>`.

Loads `in/<task_id>.pkl`, runs the initializer and then the call, and
writes its value to `out/<task_id>.pkl`, exit 0. If any of that fails (the
input does not load, e.g. a module of the call is missing on this node;
the call raises; its value does not pickle; the result cannot be written),
the task writes the traceback to stderr and its end to the file named in
HQ_ERROR_FILENAME (HQ reports that as the task's error), and exits 1.

HQ cancels a task with SIGINT to its process group; Python raises
KeyboardInterrupt for it, so the call unwinds as for any other exception.
"""

import os
import pickle
import signal
import sys
from pathlib import Path

ERROR_LIMIT = 1900  # characters; HQ keeps about 2 KiB of a task's error


def _fail(text: str) -> int:
    """Writes `text`, a traceback, to stderr, and its end to the file named
    in HQ_ERROR_FILENAME. Returns 1, the task's exit code."""
    sys.stderr.write(text)
    if path := os.environ.get("HQ_ERROR_FILENAME"):
        # The end of a traceback says what went wrong; keep that part.
        if len(text) > ERROR_LIMIT:
            text = "...\n" + text[-ERROR_LIMIT:]
        Path(path).write_text(text)
    return 1


def main(argv: list[str]) -> int:
    """Runs the task `argv` names: [executor directory, task id]. Returns
    the exit code: 0 if the call's value was written, else 1 (from `_fail`)."""
    # HQ cancels a task with SIGINT. A process started with SIGINT ignored
    # (e.g. in the background from a non-interactive shell) passes that on
    # to every process it starts, and Python then keeps ignoring SIGINT. An
    # HQ worker started that way would pass it on to its tasks, which would
    # ignore the cancel. Python's default handler makes SIGINT raise
    # KeyboardInterrupt here in every case.
    signal.signal(signal.SIGINT, signal.default_int_handler)
    task_dir, task_id = Path(argv[0]), argv[1]
    try:
        with open(task_dir / "in" / f"{task_id}.pkl", "rb") as f:
            # Like multiprocessing's spawn: the caller's sys.path first, so the
            # call's modules unpickle the same way they would in the caller.
            for path_entry in reversed(pickle.load(f)):
                if path_entry not in sys.path:
                    sys.path.insert(0, path_entry)
            fn, args, kwargs, initializer, initargs = pickle.load(f)
        if initializer is not None:
            initializer(*initargs)
        data = pickle.dumps(fn(*args, **kwargs))
        (task_dir / "out" / f"{task_id}.pkl").write_bytes(data)
    except BaseException:  # noqa: BLE001 - the caller decides
        import traceback  # only on errors: ~15 ms of every task's start-up

        return _fail(traceback.format_exc())
    return 0

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
