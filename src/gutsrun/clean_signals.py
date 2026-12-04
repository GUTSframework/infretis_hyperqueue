"""Run a command with the signal state of a fresh process:

    python -m gutsrun.clean_signals <command> [<argument> ...]

Clears the signal mask, gives the signals that Python ignores (SIGPIPE,
SIGXFSZ) back their default action, then replaces itself with the command.

A process inherits its parent's signal mask, and keeps it across exec.
On DAS-6, a command that a job's batch script runs with `exec` (as a
link's does), and every srun step, starts with SIGCHLD blocked, so
everything a link starts would inherit that block. An HQ
worker with SIGCHLD blocked on DAS-6 (Linux 4.18) never reaps its tasks:
they exit, but HQ keeps them RUNNING, and their results are never
collected. `gutsrun.hq` therefore starts the HQ server and workers through
this module.
"""

import os
import signal
import sys


def main(argv: list[str]) -> int:
    """Replaces this process with `argv`, with a clean signal state. Returns
    only if it cannot: 2 without a command, 127 if it does not start."""
    if not argv:
        print("usage: python -m gutsrun.clean_signals <command> [<argument> ...]",
              file=sys.stderr)
        return 2
    signal.pthread_sigmask(signal.SIG_SETMASK, [])
    # The two that subprocess's restore_signals resets, for the same reason:
    # an ignored signal stays ignored across exec.
    for signum in (signal.SIGPIPE, signal.SIGXFSZ):
        signal.signal(signum, signal.SIG_DFL)
    try:
        os.execvp(argv[0], argv)
    except OSError as e:
        print(f"gutsrun.clean_signals: cannot run {argv[0]}: {e}", file=sys.stderr)
        return 127


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
