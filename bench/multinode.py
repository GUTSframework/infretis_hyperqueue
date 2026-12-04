"""Probe: one HQ task across several nodes, inside a gutsrun link. Run it on
the login node, from the project root:

    .venv/bin/python bench/multinode.py start --site das6 --nodes 2 --time 00:05:00

This starts a one-link chain with `nodes` nodes. Its link starts the HQ
server and worker on the first node and a worker on each other node (srun),
as for any workload. The workload, `MultiNode`, waits until all workers have
joined, then submits one task with `hq submit --nodes <nodes>` and waits for
it. The task records what HQ gives it (HQ_NUM_NODES, HQ_NODE_FILE,
HQ_HOST_FILE) and starts a process on each of its nodes with srun, once
without and once with `--overlap`; with `--command`, it also runs that
command (e.g. an MPI program) through the same srun line, with `--overlap`.

Results: <rundir>/result.json (the workers, the task's exit and its time)
and <rundir>/task.out (what the task printed). The run directory is
runs/<site>/<name>.
"""

import argparse
import json
import os
import shlex
import subprocess
import sys
import time
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

from gutsrun.chain import (
    ROOT,
    ChainError,
    ChainSpec,
    RunProgress,
    check_walltime_exceeds_margin,
    setup_logging,
    start_chain,
)
from gutsrun.site import SiteError

BENCH = Path(__file__).resolve().parent
# How long the workload waits for all workers to join, and each srun line
# in the task may take: a step that Slurm keeps waiting ends at this limit.
WORKERS_TIMEOUT_SECONDS = 120
SRUN_TIMEOUT_SECONDS = 60

# The task. srun inherits the job's allocation from the worker's environment
# (SLURM_JOB_ID and the rest). --ntasks: one process per node. The extra
# command comes in $PROBE_COMMAND, split into words by the shell.
TASK_SCRIPT = """\
#!/usr/bin/env bash
echo "root node: $(hostname)"
echo "HQ_NUM_NODES=$HQ_NUM_NODES"
echo "== HQ_NODE_FILE ($HQ_NODE_FILE)"; cat "$HQ_NODE_FILE"
echo "== HQ_HOST_FILE ($HQ_HOST_FILE)"; cat "$HQ_HOST_FILE"
srun_line=(srun --nodefile="$HQ_NODE_FILE" --nodes="$HQ_NUM_NODES" --ntasks="$HQ_NUM_NODES")
for extra in "" "--overlap"; do
    echo "== srun $extra hostname"
    SECONDS=0
    timeout @TIMEOUT@ "${srun_line[@]}" $extra hostname
    echo "exit $? after $SECONDS s"
done
if [ -n "$PROBE_COMMAND" ]; then
    echo "== srun --overlap $PROBE_COMMAND"
    SECONDS=0
    timeout @TIMEOUT@ "${srun_line[@]}" --overlap $PROBE_COMMAND
    echo "exit $? after $SECONDS s"
fi
"""


@dataclass
class MultiNode:
    """The probe as a gutsrun workload: done once result.json exists."""

    nodes: int = 2
    command: list[str] = field(default_factory=list)

    @property
    def needs_hq(self) -> bool:
        return True

    def progress(self, rundir: Path) -> RunProgress:
        done = (rundir / "result.json").exists()
        return RunProgress(done, "probed" if done else "not probed")

    def before_link(self, rundir: Path, link: int) -> None:
        pass

    def argv(self, python: str, rundir: Path) -> list[str]:
        return [python, __file__, "run", str(rundir), "--nodes", str(self.nodes),
                "--command", shlex.join(self.command)]


def workers_once_joined(expected: int) -> list[dict]:
    """`hq worker list` once `expected` workers have joined (or at the timeout)."""
    deadline = time.monotonic() + WORKERS_TIMEOUT_SECONDS
    while True:
        out = subprocess.run(["hq", "worker", "list", "--output-mode", "json"],
                             capture_output=True, text=True).stdout
        workers = json.loads(out or "[]")
        if len(workers) >= expected or time.monotonic() > deadline:
            return workers
        time.sleep(1)


def run(rundir: Path, nodes: int, command: str) -> int:
    """The link's command: wait for the workers, run the task, record it."""
    workers = workers_once_joined(nodes)
    script = rundir / "task.sh"
    script.write_text(TASK_SCRIPT.replace("@TIMEOUT@", str(SRUN_TIMEOUT_SECONDS)))
    script.chmod(0o755)
    started = time.monotonic()
    done = subprocess.run(["hq", "submit", "--nodes", str(nodes), "--wait",
                           "--env", f"PROBE_COMMAND={command}",
                           "--stdout", str(rundir / "task.out"),
                           "--stderr", str(rundir / "task.err"), "--", str(script)],
                          capture_output=True, text=True)
    result = {
        "workers": [{"id": w.get("id"), "host": w.get("configuration", {}).get("hostname"),
                     "group": w.get("configuration", {}).get("group")} for w in workers],
        "submit_exit": done.returncode,
        "submit_output": (done.stdout + done.stderr).strip(),
        "seconds": round(time.monotonic() - started, 1),
    }
    (rundir / "result.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))
    return done.returncode


def start(args: argparse.Namespace) -> None:
    setup_logging()
    name = args.name or f"{date.today()}-multinode-{args.nodes}"
    rundir = ROOT / "runs" / args.site / name
    spec = ChainSpec(rundir=str(rundir), site=args.site, name=name,
                     workload="multinode:MultiNode", pythonpath=[str(BENCH)],
                     args={"nodes": args.nodes, "command": shlex.split(args.command)},
                     time=args.time, margin=args.margin, links=1, nodes=args.nodes)
    try:
        check_walltime_exceeds_margin(spec)
        rundir.mkdir(parents=True, exist_ok=False)
        print(start_chain(spec))
    except FileExistsError:
        sys.exit(f"{rundir} exists; pick a new --name")
    except (ChainError, SiteError) as e:
        sys.exit(str(e))


def main() -> None:
    p = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    sub = p.add_subparsers(dest="mode", required=True)
    s = sub.add_parser("start", help="start the one-link chain (on the login node)")
    s.add_argument("--site", default="das6")
    s.add_argument("--nodes", type=int, default=2)
    s.add_argument("--time", default="00:05:00", help="walltime of the link")
    s.add_argument("--margin", type=int, default=60,
                   help="seconds before the walltime that SIGTERM is asked for")
    s.add_argument("--name", help="run name (default: <date>-multinode-<nodes>)")
    s.add_argument("--command", default="",
                   help="also run this on every node, e.g. 'gmx_mpi mdrun -s x.tpr'")
    r = sub.add_parser("run", help="the link's command (inside the job)")
    r.add_argument("rundir", type=Path)
    r.add_argument("--nodes", type=int, required=True)
    r.add_argument("--command", default="")
    args = p.parse_args()
    if args.mode == "start":
        start(args)
    else:
        os.chdir(args.rundir)
        sys.exit(run(args.rundir, args.nodes, args.command))


if __name__ == "__main__":
    main()
