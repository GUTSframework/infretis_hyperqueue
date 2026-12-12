"""The infretis adapter and launcher, on real infretis runs.

Needs infretis importable (inside `nix develop`: numpy/scipy need its
libraries) and hq: without --hq-server-dir, the launcher starts its own
HQ server. The `slow` exact check runs LAMMPS (~3 min); run it with
`pytest -m slow`.
"""

import json
import os
import shlex
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

pytest.importorskip("infretis.setup", exc_type=ImportError)
pytestmark = pytest.mark.hq

import helpers  # noqa: E402
from conftest import HQ_CPUS, wait_for  # noqa: E402

from gutsrun import TaskExecutor, hq  # noqa: E402
from gutsrun_infretis.engines import mdrun_command, with_rank0_here  # noqa: E402
from gutsrun_infretis.launcher import (  # noqa: E402
    EXIT_DONE,
    EXIT_REFUSED,
    EXIT_STOPPED,
    check_wmdrun,
    check_workers,
)

ROOT = Path(__file__).resolve().parent.parent
BARE_RUN = ROOT / "bench" / "bare_run.py"


def run(example, rundir, *args, check=True):
    proc = subprocess.run(
        [sys.executable, str(BARE_RUN), str(ROOT / "examples" / example), str(rundir), *args],
        capture_output=True, text=True)
    if check:
        assert proc.returncode == 0, proc.stderr[-2000:]
    return json.loads((rundir / "run.json").read_text())[-1]


def prepare(example, rundir, workers, steps):
    """Copy an example into a run dir, as bench/bare_run.py does."""
    import tomli
    import tomli_w

    shutil.copytree(ROOT / "examples" / example, rundir)
    (rundir / "load_copy").rename(rundir / "load")
    cfg = tomli.loads((rundir / "infretis.toml").read_text())
    cfg["runner"]["workers"] = workers
    cfg["runner"]["wmdrun"] = [cfg["runner"]["wmdrun"][0]] * workers
    cfg["simulation"]["steps"] = steps
    (rundir / "infretis.toml").write_text(tomli_w.dumps(cfg))


def launch(rundir, *args, env=None):
    return subprocess.Popen(
        [sys.executable, "-m", "gutsrun_infretis.launcher", *args], cwd=rundir,
        env={**os.environ, "PYTHONPATH": str(ROOT / "src"), **(env or {})},
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)


def path_numbers(rundir):
    rows = [line.split() for line in (rundir / "infretis_data.txt").read_text().splitlines()
            if line.strip() and not line.lstrip().startswith("#")]
    return [int(r[0]) for r in rows]


def test_check_wmdrun():
    assert check_wmdrun(["gmx mdrun -ntomp 2 -ntmpi 1", 1], 2) == 2
    assert check_wmdrun([0, 0], 2) is None  # placeholders of other engines
    with pytest.raises(SystemExit, match="no -ntmpi and -ntomp in .* -ntmpi 1 -ntomp 2"):
        check_wmdrun(["gmx mdrun"], 2)  # GROMACS would pick ranks and threads
    for flag, shown in [("-pin on", "-pin on"), ("-pin auto", "-pin auto"),
                        ("-pinoffset 4", "-pinoffset"), ("-pinstride 1", "-pinstride")]:
        with pytest.raises(SystemExit, match=f"wmdrun has {shown} in"):
            check_wmdrun([f"gmx mdrun -ntomp 2 -ntmpi 1 {flag}"], 2)
    check_wmdrun(["gmx mdrun -ntomp 2 -ntmpi 1 -pin off"], 2)  # does not pin
    with pytest.raises(SystemExit, match="-ntmpi 1 × -ntomp 2 in .* --cores-per-task is 4"):
        check_wmdrun(["gmx mdrun -ntomp 2 -ntmpi 1"], 4)
    with pytest.raises(SystemExit, match="no -ntmpi in"):
        check_wmdrun(["gmx mdrun -ntomp 2"], 2)  # GROMACS would pick the ranks
    check_wmdrun(["gmx_pin mdrun -ntomp 2 -ntmpi 1 -deffnm x-pin"], 2)  # not flags
    check_wmdrun(["gmx mdrun -deffnm x-ntomp 4 -ntomp 2 -ntmpi 1"], 2)  # the first is no flag


def test_check_wmdrun_thread_mpi():
    """Several thread-MPI ranks per move: -ntmpi × -ntomp is the task's
    cores, and each move's OMP_NUM_THREADS is -ntomp."""
    assert check_wmdrun(["gmx mdrun -ntmpi 2 -ntomp 4"] * 2, 8) == 4
    with pytest.raises(SystemExit, match="-ntmpi 2 × -ntomp 4 in .* --cores-per-task is 4"):
        check_wmdrun(["gmx mdrun -ntmpi 2 -ntomp 4"], 4)
    with pytest.raises(SystemExit, match="no -ntomp in"):
        check_wmdrun(["gmx mdrun -ntmpi 2"], 4)
    with pytest.raises(SystemExit, match=r"different -ntomp \(\[2, 4\]\)"):
        check_wmdrun(["gmx mdrun -ntmpi 2 -ntomp 4", "gmx mdrun -ntmpi 4 -ntomp 2"], 8)


def test_check_workers(hq_cluster):
    """Moves need a worker with enough CPUs and GPUs. The fixture's worker
    has HQ_CPUS CPUs and the GPUs that HQ detects on this machine, often
    none."""
    [(cpus, detected)] = hq.count_cpus_and_gpus_per_worker(hq_cluster.hq, hq_cluster.dir)
    assert cpus == HQ_CPUS
    check_workers(hq_cluster.hq, str(hq_cluster.dir), HQ_CPUS, detected, wait=0)
    with pytest.raises(SystemExit, match=f"--cores-per-task is {HQ_CPUS + 1} .* no HQ worker"):
        check_workers(hq_cluster.hq, str(hq_cluster.dir), HQ_CPUS + 1, 0, wait=0)
    with pytest.raises(SystemExit, match=rf"\[\({HQ_CPUS}, {detected}\)\]"):
        check_workers(hq_cluster.hq, str(hq_cluster.dir), 1, detected + 1, wait=0)
    hq_cluster.add_worker("--resource", "gpus/nvidia=[0,1]")
    check_workers(hq_cluster.hq, str(hq_cluster.dir), 1, 2, wait=0)
    with pytest.raises(SystemExit, match=rf"\({HQ_CPUS}, {detected}\), \({HQ_CPUS}, 2\)"):
        check_workers(hq_cluster.hq, str(hq_cluster.dir), 1, max(detected, 2) + 1, wait=0)


def test_check_workers_for_moves_on_several_nodes(hq_cluster):
    """A move on several nodes needs that many workers, one per node."""
    with pytest.raises(SystemExit, match="--nodes-per-task is 2, but only 1 HQ workers"):
        check_workers(hq_cluster.hq, str(hq_cluster.dir), 0, 0, nodes=2, wait=0)
    hq_cluster.add_worker()
    found = check_workers(hq_cluster.hq, str(hq_cluster.dir), 0, 0, nodes=2, wait=0)
    assert [cpus for cpus, _ in found] == [HQ_CPUS, HQ_CPUS]


def test_a_task_on_two_workers_gets_both(hq_cluster, tmp_path):
    """`nodes` asks HQ for whole workers: the task, on the first, finds
    them all in HQ_NODE_FILE."""
    hq_cluster.add_worker()
    ex = TaskExecutor(hq.HQBackend(hq_cluster.hq, hq_cluster.dir), tmp_path / "spool",
                      resource_dict={"nodes": 2})
    try:
        assert ex.submit(helpers.env, "HQ_NUM_NODES").result(timeout=60) == "2"
        node_file = ex.submit(helpers.env, "HQ_NODE_FILE").result(timeout=60)
        assert node_file is not None
    finally:
        ex.shutdown()


def test_rank0_runs_on_the_node_of_the_task(tmp_path):
    """A move's srun gets the move's nodes in HQ's order, each once per
    rank, and none of the layout or CPU mask of the job and the HQ
    worker's step, which srun would take as options. It runs in the place of
    the wrapper (exec), so that infretis's signals reach it."""
    nodes = tmp_path / "hq-nodefile"
    nodes.write_text("node013\nnode011\n")  # the task's node is not the first by name
    (tmp_path / "srun").write_text('#!/bin/sh\necho "$$ $*"\nenv | grep ^SLURM_ | sort\n')
    (tmp_path / "srun").chmod(0o755)
    command, _ = mdrun_command("gmx", 0, None, ntomp=12, nodes=2, mpi="gmx_mpi", cores_per_node=24)
    env = {"PATH": f"{tmp_path}:{os.environ['PATH']}", "HQ_NODE_FILE": str(nodes),
           "SLURM_NNODES": "3", "SLURM_JOB_NUM_NODES": "4", "SLURM_NTASKS_PER_NODE": "1",
           "SLURM_DISTRIBUTION": "cyclic", "SLURM_CPU_BIND": "quiet,mask_cpu:0x000000FFFFFF",
           "SLURM_CPU_BIND_LIST": "0x000000FFFFFF", "SLURM_CPU_BIND_TYPE": "mask_cpu:",
           "SLURM_CPU_BIND_VERBOSE": "quiet", "SLURM_THREADS_PER_CORE": "1",
           "SLURM_MPI_TYPE": "pmix"}
    # As infretis starts it: the variables expanded, split into words, no shell.
    argv = shlex.split(with_rank0_here(command, 2).replace("$HQ_NODE_FILE", str(nodes)))
    with subprocess.Popen(argv, env=env, stdout=subprocess.PIPE, text=True) as process:
        out, _ = process.communicate(timeout=30)
    assert process.returncode == 0
    assert out.splitlines() == [
        f"{process.pid} --distribution=arbitrary --nodefile={nodes}.ranks --ntasks=4 "
        "--cpus-per-task=12 --overlap --mem=0 gmx_mpi mdrun -ntomp 12", "SLURM_MPI_TYPE=pmix"]
    assert Path(f"{nodes}.ranks").read_text().split() == ["node013"] * 2 + ["node011"] * 2


def fake_hq(tmp_path, body: str) -> str:
    """Returns the path of a shell script that stands in for `hq`."""
    script = tmp_path / "hq"
    script.write_text(f"#!/bin/sh\n{body}\n")
    script.chmod(0o755)
    return str(script)


def test_count_resource():
    """HQ 0.26.2 lists a resource's items as a range, a list or groups. A
    GPU it detects itself is a range: `{"kind": "range", "start": 0, "end": 0}`."""
    def worker(*resources):
        return {"configuration": {"resources": {"resources": list(resources)}}}

    detected = worker({"kind": "range", "name": "cpus", "start": 0, "end": 3},
                      {"kind": "range", "name": "gpus/nvidia", "start": 0, "end": 0},
                      {"kind": "sum", "name": "mem", "size": 634346679})
    assert hq.count_resource(detected, "cpus") == 4
    assert hq.count_resource(detected, "gpus/nvidia") == 1
    given = worker({"kind": "list", "name": "cpus", "values": ["0", "2", "5"]},
                   {"kind": "list", "name": "gpus/nvidia", "values": ["0", "1"]})
    assert hq.count_resource(given, "cpus") == 3
    assert hq.count_resource(given, "gpus/nvidia") == 2
    by_socket = worker({"kind": "groups", "name": "cpus",
                        "groups": [["0", "1", "2"], ["3", "4", "5"]]})
    assert hq.count_resource(by_socket, "cpus") == 6
    assert hq.count_resource(by_socket, "gpus/nvidia") == 0


def test_check_workers_no_worker(tmp_path):
    """No worker connected is not the same as too few CPUs or GPUs."""
    with pytest.raises(SystemExit, match="no HQ worker connected within 0 s"):
        check_workers(fake_hq(tmp_path, "echo '[]'"), str(tmp_path), 1, 0, wait=0)


def test_worker_list_that_hangs(tmp_path, monkeypatch):
    """A `hq worker list` that never answers raises, instead of hanging."""
    monkeypatch.setattr(hq, "WORKER_LIST_TIMEOUT_SECONDS", 0.2)
    with pytest.raises(hq.HQError, match="no answer within 0.2 s"):
        hq.count_cpus_and_gpus_per_worker(fake_hq(tmp_path, "exec sleep 10"), tmp_path)


def test_infretis_from_another_commit_refused(monkeypatch):
    """pip keeps an old infretis with the same version number, so the
    launcher compares the installed commit with the pin."""
    from gutsrun_infretis import launcher

    launcher.check_infretis()  # the pinned one passes
    monkeypatch.setattr(launcher, "infretis_commit", lambda: "a42e039" + "0" * 33)
    with pytest.raises(SystemExit, match="infretis a42e039 is installed, not the pinned"):
        launcher.check_infretis()
    monkeypatch.setattr(launcher, "infretis_commit", lambda: None)
    launcher.check_infretis()  # a local install: only a warning


def test_2d_potential_run(tmp_path):
    rd = tmp_path / "run"
    rec = run("2d_potential", rd, "--workers", "2", "--steps", "12", "--runner", "gutsrun")
    assert rec["returncode"] == EXIT_DONE
    nums = path_numbers(rd)
    assert len(nums) == len(set(nums)) > 0
    (executor_dir,) = [d for d in (rd / "gutsrun-spool").iterdir() if d.is_dir()]
    for sub in ("in", "out", "log"):
        assert os.listdir(executor_dir / sub) == [], sub
    assert {"worker0.log", "worker1.log"} <= {p.name for p in rd.iterdir()}
    assert "infinity" not in (rd / "gutsrun.log").read_text()  # no infretis log echoed


def test_sigterm_then_restart(tmp_path):
    rd = tmp_path / "run"
    rec = run("2d_potential", rd, "--workers", "2", "--steps", "400", "--runner", "gutsrun",
              "--kill-after", "8")
    assert rec["returncode"] == EXIT_STOPPED
    leftover = subprocess.run(["pgrep", "-f", f"gutsrun.task {rd}"], capture_output=True)
    assert leftover.returncode == 1, "task processes survived the stop"

    rec = run("2d_potential", rd, "--restart", "--runner", "gutsrun", "--kill-after", "6")
    assert rec["returncode"] in (EXIT_STOPPED, EXIT_DONE)
    nums = path_numbers(rd)
    assert len(nums) == len(set(nums)), "duplicate path numbers after restart"


def test_bare_run_stopped_by_sigterm(tmp_path):
    """bench/bare_run.py stopped by SIGTERM exits EXIT_STOPPED also for bare
    infretis, which exits with 128 + the signal."""
    rd = tmp_path / "run"
    proc = subprocess.Popen(
        [sys.executable, str(BARE_RUN), str(ROOT / "examples" / "2d_potential"), str(rd),
         "--workers", "2", "--steps", "100000"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    wait_for(lambda: (rd / "restart.toml").exists(), timeout=120, what="restart.toml")
    proc.send_signal(signal.SIGTERM)
    out, _ = proc.communicate(timeout=120)
    assert proc.returncode == EXIT_STOPPED, out
    assert json.loads((rd / "run.json").read_text())[-1]["returncode"] == 128 + signal.SIGTERM


@pytest.mark.parametrize("gap", [0.001, 0.03])
def test_second_sigterm_while_stopping(tmp_path, gap):
    """`scancel` signals every process of the job: the launcher gets SIGTERM
    from Slurm and again from the link. It stops once, with EXIT_STOPPED,
    whether the second arrives while it stops (`gap` 0.001) or while
    Python shuts down (0.03)."""
    rd = tmp_path / "run"
    prepare("2d_potential", rd, workers=2, steps=400)
    proc = launch(rd, "-i", "infretis.toml")
    wait_for(lambda: (rd / "restart.toml").exists(), timeout=120, what="restart.toml")
    proc.send_signal(signal.SIGTERM)
    time.sleep(gap)
    proc.send_signal(signal.SIGTERM)
    out, _ = proc.communicate(timeout=120)
    assert proc.returncode == EXIT_STOPPED, out
    assert "stopped by SIGTERM; moves not yet saved are redone" in out


def test_stop_prints_no_traceback_for_the_moves_in_flight(tmp_path):
    """The moves cancelled at a stop are redone; their failures reach no
    future, so asyncio logs no "Future exception was never retrieved"."""
    rd = tmp_path / "run"
    prepare("2d_potential", rd, workers=2, steps=100000)
    proc = launch(rd, "-i", "infretis.toml")
    wait_for(lambda: (rd / "restart.toml").exists(), timeout=120, what="restart.toml")
    proc.send_signal(signal.SIGTERM)
    out, _ = proc.communicate(timeout=120)
    assert proc.returncode == EXIT_STOPPED, out
    assert "never retrieved" not in out and "Traceback" not in out, out


def test_stop_before_the_first_move_leaves_restart_toml_alone(tmp_path):
    """A resumed link stopped while it starts up (`stop` right after a link
    starts): infretis writes restart.toml only at the end of treat_output,
    so the file stays as the last link left it, and the next link continues
    from it. Not refused: infretis refuses only when cstep equals
    restarted_from, and a written file always has cstep > restarted_from."""
    import tomli

    rd = tmp_path / "run"
    prepare("2d_potential", rd, workers=2, steps=20)
    proc = launch(rd, "-i", "infretis.toml")
    wait_for(lambda: (rd / "restart.toml").exists(), timeout=120, what="restart.toml")
    proc.send_signal(signal.SIGTERM)
    out, _ = proc.communicate(timeout=120)
    assert proc.returncode == EXIT_STOPPED, out
    left = (rd / "restart.toml").read_bytes()

    proc = launch(rd, "-i", "restart.toml")
    time.sleep(0.2)  # importing: with or without its handler, no move has run
    proc.send_signal(signal.SIGTERM)
    out, _ = proc.communicate(timeout=120)
    assert proc.returncode in (EXIT_STOPPED, -signal.SIGTERM), out
    assert (rd / "restart.toml").read_bytes() == left

    proc = launch(rd, "-i", "restart.toml")
    out, _ = proc.communicate(timeout=600)
    assert proc.returncode == EXIT_DONE, out
    current = tomli.loads((rd / "restart.toml").read_text())["current"]
    assert current["restarted_from"] == tomli.loads(left.decode())["current"]["cstep"]
    nums = path_numbers(rd)
    assert len(nums) == len(set(nums)), "duplicate path numbers after restart"


@pytest.mark.hq
def test_launcher_through_hq(hq_cluster, tmp_path):
    rd = tmp_path / "run"
    prepare("2d_potential", rd, workers=2, steps=10)
    proc = launch(rd, "-i", "infretis.toml", "--hq-server-dir", str(hq_cluster.dir))
    out, _ = proc.communicate(timeout=600)
    assert proc.returncode == EXIT_DONE, out
    nums = path_numbers(rd)
    assert len(nums) == len(set(nums)) > 0


@pytest.mark.slow
def test_exact_lammps_workers_1(tmp_path):
    """With one worker the run is sequential and every random number comes
    from the seeded state in md_items, so bare infretis and gutsrun must
    give byte-identical output. Not 2d_potential: its ASE
    engine draws velocities from NumPy's unseeded global RNG."""
    common = ["--workers", "1", "--steps", "8"]
    run("water_dissociation_lammps", tmp_path / "bare", *common)
    run("water_dissociation_lammps", tmp_path / "guts", *common, "--runner", "gutsrun")
    for name in ("infretis_data.txt", "restart.toml"):
        bare, guts = (tmp_path / "bare" / name), (tmp_path / "guts" / name)
        assert bare.read_bytes() == guts.read_bytes(), name


def test_finished_run_launched_again_then_continued(tmp_path):
    """Launching a finished run is refused (infretis says why) and changes
    nothing, so raising its steps continues it."""
    import tomli
    import tomli_w

    rd = tmp_path / "run"
    prepare("2d_potential", rd, workers=2, steps=6)
    out, _ = launch(rd, "-i", "infretis.toml").communicate(timeout=600)
    left = (rd / "restart.toml").read_bytes()
    proc = launch(rd, "-i", "restart.toml")
    out, _ = proc.communicate(timeout=600)
    assert proc.returncode == EXIT_REFUSED, out
    assert "restart.toml: the run is done" in out
    assert (rd / "restart.toml").read_bytes() == left

    config = tomli.loads(left.decode())
    config["simulation"]["steps"] = config["current"]["cstep"] + 4
    (rd / "restart.toml").write_text(tomli_w.dumps(config))
    proc = launch(rd, "-i", "restart.toml")
    out, _ = proc.communicate(timeout=600)
    assert proc.returncode == EXIT_DONE, out
    after = tomli.loads((rd / "restart.toml").read_text())["current"]["cstep"]
    assert after == config["simulation"]["steps"]
    nums = path_numbers(rd)
    assert len(nums) == len(set(nums)), "duplicate path numbers after restart"
