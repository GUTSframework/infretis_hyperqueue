"""Run infretis with gutsrun instead of ProcessPoolExecutor.

    python -m gutsrun_infretis.launcher -i infretis.toml
    python -m gutsrun_infretis.launcher -i restart.toml --cores-per-task 2
    python -m gutsrun_infretis.launcher -i restart.toml --time-request 30m
    python -m gutsrun_infretis.launcher -i restart.toml --nodes-per-task 2 \
        --ntomp 16 --mdrun-mpi gmx_mpi

Run it in the infretis run directory, like `infretisrun`. Each move runs as
an HQ task: on the server in $HQ_SERVER_DIR (or --hq-server-dir), as in a
chain's link; without one, the launcher runs its own HQ server and a
worker on all the cores it may use, for this run (server directory
`gutsrun-hq/`, logs `gutsrun-hq-server.log` and `gutsrun-hq-worker.log`).

It needs the infretis pinned in requirements.txt (the GUTS fork, branch
`guts`), and refuses another commit: its `scheduler` takes an
`executor_factory`, through which the launcher passes a factory that
returns a gutsrun TaskExecutor; its worker initializer needs no shared
state, its moves log to `worker{pin}.log`, its workers leave the shared
GROMACS inputs alone and stop their MD program on SIGTERM, it writes
restart.toml atomically, it stops gracefully on SIGTERM and SIGINT, and it
says why when it refuses to start. What the launcher adds, for this run
only:

- Without `[runner] wmdrun`, each GROMACS move runs `<gmx> mdrun -ntmpi
  <ranks> -ntomp <threads> <--mdrun-flags>` on --cores-per-task cores:
  one rank, or ranks of --ntomp threads if the move has more cores than
  that. With --nodes-per-task, each move is an HQ task on that many whole
  nodes, and runs --mdrun-mpi under srun, with ranks of --ntomp threads
  (`gutsrun_infretis.engines`). The command is passed in the task's
  environment, with OMP_NUM_THREADS set to the threads per rank.
- A `wmdrun` with `-pin on|auto`/`-pinoffset`/`-pinstride` is refused
  (HQ places tasks, so fixed offsets would put moves on the same cores).
  So is a GROMACS command without both `-ntmpi` and `-ntomp` (GROMACS
  would size the missing one from all of the node's cores), or whose
  `-ntmpi` × `-ntomp` differs from --cores-per-task. Each move's OMP_NUM_THREADS is set to
  `-ntomp`: HQ would set it to the task's cores, and GROMACS aborts when it
  differs from `-ntomp`. So `-ntmpi 2 -ntomp 4` runs a move as two
  thread-MPI ranks of four threads each, on 8 cores.
- The version of each GROMACS or LAMMPS program the run calls, and of
  --mdrun-mpi, goes to the log; the launcher exits if one does not start.
- `--time-request` (e.g. 30m) keeps a worker from starting a
  move unless it has that much time left. Off by default; set it to about
  the longest move plus the chain's SIGTERM margin.
- `--gpus-per-task` gives each move that many of a worker's NVIDIA GPUs
  (HQ sets CUDA_VISIBLE_DEVICES).
- The launcher exits if no HQ worker with --cores-per-task CPUs and
  --gpus-per-task GPUs connects within a minute, or, with
  --nodes-per-task, fewer workers than that: no move would ever start.
- Once infretis's scheduler has returned, stop signals are ignored, so a
  second one cannot cut the shutdown short (exit -15, which a chain reads
  as a failure). A signal before the scheduler runs ends the launcher the
  default way: no move has run yet.

Exit codes: 0 = all steps done, 3 = stopped by a signal (restart from
restart.toml), 4 = infretis refused to start, also when the run is already
done (infretis's reason on stderr), other = error.
"""

import argparse
import contextlib
import json
import logging
import os
import re
import signal
import subprocess
import sys
import time
from collections.abc import Callable
from importlib.metadata import PackageNotFoundError, distribution
from pathlib import Path
from typing import Any

from infretis.scheduler import scheduler
from infretis.setup import setup_config

from gutsrun import TaskExecutor, hq
from gutsrun.chain import ROOT
from gutsrun.executor import Backend
from gutsrun_infretis.engines import (
    MDRUN_VARIABLE,
    check_multinode,
    gromacs_binary,
    mdrun_command,
    used_engines,
    uses_wmdrun,
    with_rank0_here,
)
from gutsrun_infretis.workload import InfretisRun

TESTED_COMMIT = "d8c5580"  # the fork's commit in requirements.txt
EXIT_DONE, EXIT_STOPPED, EXIT_REFUSED = 0, 3, 4
# How long to wait for an HQ worker with enough CPUs and GPUs to connect.
WORKER_CHECK_TIMEOUT_SECONDS = 60
# How long to wait between two looks at the HQ workers.
WORKER_CHECK_POLL_SECONDS = 1

log = logging.getLogger("gutsrun_infretis")


# --- the executor ---------------------------------------------------------------


def make_executor_factory(make_backend: Callable[[], Backend], spool_dir: str,
                          resource_dict: dict[str, Any],
                          executors: list[TaskExecutor]) -> Callable[..., TaskExecutor]:
    """Returns infretis's `executor_factory`. It takes ProcessPoolExecutor's
    arguments and returns a TaskExecutor, which runs infretis's initializer
    before every call (each in a fresh task process). It appends each
    executor it makes to `executors`, for the caller to shut down.

    `mp_context` is accepted because infretis passes it, and ignored: a
    TaskExecutor starts no local processes, and each call runs as an HQ
    task in a process of its own."""

    def factory(max_workers: int | None = None, initializer: Callable[..., object] | None = None,
                initargs: tuple[Any, ...] = (), mp_context: object = None) -> TaskExecutor:
        ex = TaskExecutor(
            make_backend(), spool_dir, max_workers=max_workers,
            initializer=initializer, initargs=initargs, resource_dict=resource_dict)
        executors.append(ex)
        log.info("gutsrun executor: %s", ex.dir)
        return ex
    return factory


# --- checks -----------------------------------------------------------------------


def infretis_commit() -> str | None:
    """Returns the installed infretis's git commit, or None if pip recorded
    none: infretis was installed from a local directory, or is imported from
    a path without package metadata."""
    try:
        info = json.loads(distribution("infretis").read_text("direct_url.json") or "{}")
    except PackageNotFoundError:
        return None
    return info.get("vcs_info", {}).get("commit_id")


def check_infretis() -> None:
    """Exit if pip installed infretis from another commit than the pinned
    one. An infretis installed from a local directory records no commit:
    that only gets a warning."""
    commit = infretis_commit()
    if commit is None:
        log.warning("cannot tell which infretis commit is installed (tested: %s)",
                    TESTED_COMMIT)
    elif not commit.startswith(TESTED_COMMIT):
        sys.exit(f"infretis {commit[:7]} is installed, not the pinned {TESTED_COMMIT} "
                 "(requirements.txt). In an existing .venv, pip keeps the old one "
                 "because the version number is the same: add --force-reinstall.")


def check_workers(hq_bin: str, server_dir: str, cores: int, gpus: int, nodes: int = 0,
                  wait: float = WORKER_CHECK_TIMEOUT_SECONDS) -> list[tuple[int, int]]:
    """Exit unless an HQ worker with at least `cores` CPUs and `gpus` GPUs
    connects within `wait` seconds, or with `nodes`, at least that many
    workers: HQ would hold every move, and the link would idle until its
    walltime. The workers start in the background, so this looks every
    WORKER_CHECK_POLL_SECONDS until there are enough. Returns each
    worker's (CPUs, GPUs)."""
    deadline = time.monotonic() + wait
    while True:
        try:
            found = hq.count_cpus_and_gpus_per_worker(hq_bin, server_dir)
        except hq.HQError as e:
            sys.exit(f"cannot list the HQ workers: {e}")
        if (len(found) >= nodes if nodes else
                any(cpus >= cores and n_gpus >= gpus for cpus, n_gpus in found)):
            log.info("hq workers' (CPUs, GPUs): %s", found)
            return found
        if time.monotonic() > deadline:
            if not found:
                sys.exit(f"no HQ worker connected within {wait:g} s; see the HQ worker logs")
            if nodes:
                sys.exit(f"--nodes-per-task is {nodes}, but only {len(found)} HQ workers "
                         f"connected within {wait:g} s, one per node; no move would ever "
                         "start")
            sys.exit(f"--cores-per-task is {cores} and --gpus-per-task is {gpus}, but no "
                     f"HQ worker has that many (CPUs, GPUs per worker: {found}); no move "
                     "would ever start")
        time.sleep(WORKER_CHECK_POLL_SECONDS)


def check_wmdrun(wmdrun: list[object], cores: int) -> int | None:
    """Exit if a GROMACS command in `wmdrun` cannot run as an HQ task as it
    is: with pinning flags, without both -ntmpi and -ntomp, or with
    -ntmpi × -ntomp other than the task's cores. Returns the commands'
    -ntomp, which each move's OMP_NUM_THREADS must equal, or None if
    `wmdrun` has no GROMACS command."""
    # GROMACS's pinning flags: "-pin on" or "-pin auto" (with any spaces
    # between), "-pinoffset" or "-pinstride". "-pin off" is allowed.
    # (?<!\S) and (?!\S) match only before and after a whole word: the flag
    # starts the command or follows a space, and ends it or is followed by
    # one. So "gmx_pin" and "-deffnm x-pin" do not match.
    pinning = r"(?<!\S)(-pin\s+(on|auto)|-pinoffset|-pinstride)(?!\S)"
    # The flag "-ntomp" or "-ntmpi" as a whole word, then its number, which
    # is captured.
    ntomp = r"(?<!\S)-ntomp\s+(\d+)(?!\S)"
    ntmpi = r"(?<!\S)-ntmpi\s+(\d+)(?!\S)"
    threads: set[int] = set()
    for cmd in wmdrun:
        # Only infretis's GROMACS engine reads wmdrun. The configs of other
        # engines fill it with placeholders, one per worker, such as 0.
        if not isinstance(cmd, str):
            continue
        if m := re.search(pinning, cmd):
            sys.exit(f"wmdrun has {m.group()} in {cmd!r}: under HQ, use -pin off "
                     "and no -pinoffset or -pinstride; HQ places the tasks, and "
                     "fixed offsets would put moves on the same cores")
        ranks = re.search(ntmpi, cmd)
        per_rank = re.search(ntomp, cmd)
        # Without one of the flags, GROMACS chooses that number itself, from
        # all of the node's cores rather than the task's, and starts more
        # threads than the task has cores.
        if ranks is None or per_rank is None:
            missing = " and ".join(flag for flag, found in
                                   [("-ntmpi", ranks), ("-ntomp", per_rank)] if found is None)
            sys.exit(f"wmdrun has no {missing} in {cmd!r}: GROMACS would choose the "
                     "number of thread-MPI ranks or threads per rank itself, from all of "
                     f"the node's cores; give both, e.g. -ntmpi 1 -ntomp {cores}")
        threads.add(int(per_rank.group(1)))
        if int(ranks.group(1)) * int(per_rank.group(1)) != cores:
            sys.exit(f"wmdrun has {ranks.group()} × {per_rank.group()} in {cmd!r}, "
                     f"but --cores-per-task is {cores}: they must be equal")
    if len(threads) > 1:
        sys.exit(f"wmdrun's commands have different -ntomp ({sorted(threads)}): every "
                 "move gets the same OMP_NUM_THREADS, and GROMACS aborts when it "
                 "differs from -ntomp")
    return threads.pop() if threads else None


def engine_programs(config: dict[str, Any]) -> dict[str, str]:
    """The GROMACS and LAMMPS programs the run calls, by engine class."""
    tables = used_engines(config).values()
    keys = {"gromacs": "gmx", "lammps": "lmp"}  # infretis's key for each class's program
    return {t["class"]: t[keys[t["class"]]] for t in tables
            if t["class"] in keys and isinstance(t.get(keys[t["class"]]), str)}


def log_engine_versions(programs: dict[str, str]) -> None:
    """Log the version of each of `programs` (class: program), as they
    report it: the build and version are what vary unnoticed between
    sites. Exit if one does not start: every move would fail."""
    for engine, program in programs.items():
        argv = [program, "--version"] if engine == "gromacs" else [program, "-h"]
        try:
            done = subprocess.run(argv, capture_output=True, text=True, timeout=60)
        except (OSError, subprocess.TimeoutExpired) as e:
            sys.exit(f"the {engine} program {program!r} does not start ({e}); check "
                     "[engine] in the infretis config and the site's setup")
        lines = [line.strip() for line in done.stdout.splitlines() if line.strip()]
        if engine == "gromacs":
            # "GROMACS version:    2026.3", among other build details.
            lines = [line for line in lines if line.startswith("GROMACS version")]
        log.info("%s: %s", program, lines[0] if lines else f"no version (exit {done.returncode})")


# --- main -------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    p.add_argument("-i", "--input", required=True)
    p.add_argument("--hq-server-dir", default=os.environ.get("HQ_SERVER_DIR"),
                   help="the HQ server to run moves on (default: $HQ_SERVER_DIR, else "
                        "a server of the launcher's own)")
    p.add_argument("--spool", default="gutsrun-spool")
    defaults = InfretisRun()  # the same defaults as gutsrun.toml's settings
    p.add_argument("--cores-per-task", type=int,
                   help=f"cores per move (default: {defaults.cores_per_task})")
    p.add_argument("--nodes-per-task", type=int,
                   help="whole nodes per GROMACS move, without [runner] wmdrun, instead "
                        "of --cores-per-task; needs --ntomp and --mdrun-mpi")
    p.add_argument("--ntomp", type=int,
                   help="GROMACS threads per rank, for moves on more cores than that")
    p.add_argument("--mdrun-mpi",
                   help="the MPI build of GROMACS that runs moves on several nodes, "
                        "e.g. gmx_mpi")
    p.add_argument("--gpus-per-task", type=int, default=defaults.gpus_per_task,
                   help="GPUs per move (default: %(default)s)")
    p.add_argument("--time-request", default=defaults.time_request,
                   help="start a move only on a worker with this much time left, "
                        "e.g. 30m (default: any worker)")
    p.add_argument("--mdrun-flags", default=defaults.mdrun_flags,
                   help="flags added to each GROMACS move's mdrun command, without "
                        "[runner] wmdrun; as one argument: --mdrun-flags='-nb gpu'")
    args = p.parse_args(argv)
    if args.nodes_per_task is not None:
        if args.cores_per_task is not None or args.gpus_per_task:
            p.error("--nodes-per-task does not go with --cores-per-task or "
                    "--gpus-per-task: a move on several nodes has all of each node")
        if args.nodes_per_task < 1:
            p.error("--nodes-per-task must be at least 1")
    elif args.cores_per_task is None:
        args.cores_per_task = defaults.cores_per_task

    # Our own file; infretis logs to the root logger (sim.log, worker logs).
    handler = logging.FileHandler("gutsrun.log")
    handler.setFormatter(logging.Formatter("%(asctime)s %(name)s %(levelname)s %(message)s"))
    for name in ("gutsrun", "gutsrun_infretis"):
        logging.getLogger(name).addHandler(handler)
        logging.getLogger(name).setLevel(logging.INFO)
        logging.getLogger(name).propagate = False
    check_infretis()
    try:
        hq_bin = hq.find_hq_binary(ROOT)
    except hq.HQError as e:
        sys.exit(str(e))

    server_dir = args.hq_server_dir

    def make_backend() -> Backend:
        return hq.HQBackend(hq_bin, server_dir, time_request=args.time_request)

    executors: list[TaskExecutor] = []

    # The HQ server and worker the launcher starts for itself when it was
    # given no server. Stays empty otherwise. It is closed in `finally`,
    # after the executors have cancelled their HQ jobs on it.
    own_hq_server = contextlib.ExitStack()
    try:
        if server_dir is None:
            cores = len(os.sched_getaffinity(0))
            if args.nodes_per_task is not None and args.nodes_per_task > 1:
                sys.exit(f"--nodes-per-task is {args.nodes_per_task}, but without an HQ "
                         "server the launcher runs one worker, on this machine; run it in "
                         "a chain link with that many nodes, or give --hq-server-dir")
            if args.cores_per_task is not None and args.cores_per_task > cores:
                sys.exit(f"--cores-per-task is {args.cores_per_task}, but this machine "
                         f"lets the launcher use only {cores} cores")
            server_dir = str(Path("gutsrun-hq").resolve())
            own_hq_server.enter_context(hq.running_server_and_worker(
                hq_bin, Path(server_dir), "gutsrun", cores))
            log.info("own hq server in %s, worker with %d cores", server_dir, cores)
        workers = check_workers(hq_bin, server_dir, args.cores_per_task or 0,
                                args.gpus_per_task, args.nodes_per_task or 0)
        # infretis says why it refuses on its "main" logger, which only has
        # a NullHandler until the run starts; show the reason on stderr.
        to_stderr = logging.StreamHandler()
        to_stderr.setLevel(logging.WARNING)
        logging.getLogger("main").addHandler(to_stderr)
        try:
            config = setup_config(args.input)
        finally:
            logging.getLogger("main").removeHandler(to_stderr)
        if config is None:
            log.warning("infretis refused to start; its reason is on stderr")
            return EXIT_REFUSED
        resources: dict[str, Any] = {"cwd": os.getcwd()}
        if args.nodes_per_task is None:
            resources |= {"cores": args.cores_per_task, "gpus": args.gpus_per_task}
        else:
            resources["nodes"] = args.nodes_per_task
        try:
            tables = used_engines(config)
            gmx = gromacs_binary(tables)
            if args.nodes_per_task is not None:
                check_multinode(tables, config)
            log_engine_versions(engine_programs(config))
        except ValueError as e:
            sys.exit(f"{args.input}: {e}")
        if args.mdrun_mpi:
            log_engine_versions({"gromacs": args.mdrun_mpi})
        # HQ sets OMP_NUM_THREADS to the task's cores unless the task sets
        # it, and GROMACS aborts when it differs from -ntomp.
        if uses_wmdrun(config):
            if args.mdrun_flags:
                sys.exit("--mdrun-flags is set, but the run has [runner] wmdrun")
            threads = check_wmdrun(config["runner"]["wmdrun"], args.cores_per_task or 0)
            if threads is not None:
                resources["env"] = {"OMP_NUM_THREADS": str(threads)}
        elif gmx is not None:
            # Each HQ worker has all of its node's cores.
            cores_per_node = min(cpus for cpus, _ in workers)
            try:
                command, threads = mdrun_command(
                    gmx, args.cores_per_task or 0, args.mdrun_flags, args.ntomp,
                    args.nodes_per_task, args.mdrun_mpi, cores_per_node)
            except ValueError as e:
                sys.exit(str(e))
            log.info("mdrun per move: %s", command)
            if args.nodes_per_task is not None:
                command = with_rank0_here(command, cores_per_node // threads)
            resources["env"] = {MDRUN_VARIABLE: command, "OMP_NUM_THREADS": str(threads)}
        factory = make_executor_factory(make_backend, args.spool, resources, executors)
        stopped = scheduler(config, executor_factory=factory)
        # infretis gave the stop signals back to Python's default handlers,
        # and a second signal now would end the launcher mid-shutdown.
        for sig in (signal.SIGTERM, signal.SIGINT):
            signal.signal(sig, signal.SIG_IGN)
        if stopped is None:
            return EXIT_DONE
        text = (f"stopped by {signal.Signals(stopped).name}; moves not yet saved "
                "are redone after the restart")
        log.warning("%s", text)
        print(text, file=sys.stderr)
        return EXIT_STOPPED
    except Exception:
        log.exception("run failed")
        raise
    finally:
        for ex in executors:
            ex.shutdown(wait=False, cancel_futures=True)
        own_hq_server.close()


if __name__ == "__main__":
    sys.exit(main())
