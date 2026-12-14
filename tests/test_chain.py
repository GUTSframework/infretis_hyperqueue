"""gutsrun.chain (chained Slurm jobs) without Slurm: fake sbatch, scancel and
squeue record their calls, and a counting workload (chain_workload.py)
stands in for infretis. Links run as real processes, as in a job."""

import dataclasses
import functools
import json
import os
import shutil
import signal
import subprocess
import sys
import tomllib
from datetime import datetime
from pathlib import Path

import pytest
from conftest import wait_for

import gutsrun.chain as chain
import gutsrun.hq as hq
import gutsrun_infretis.cli as cli
from gutsrun.chain import (
    STOPPED_BY_SIGNAL,
    ChainError,
    ChainEvent,
    ChainSpec,
    EndedEvent,
    NotSubmittedEvent,
    StartedEvent,
    StateError,
    StatusReport,
    SubmittedEvent,
    chain_status,
    checkout_revision,
    current_chain_events,
    follow_chain_status,
    link_sbatch_argv,
    load_spec,
    now,
    record_event,
    seconds_to_slurm_walltime,
    slurm_walltime_to_seconds,
    start_chain,
    stop_chain,
    why_chain_is_over,
)
from gutsrun.site import (
    CORES_OVERRIDE_VARIABLE,
    ENGINE_KEYS,
    SITE_KEYS,
    Site,
    SiteError,
    env_after_site_setup,
)
from gutsrun_infretis.workload import InfretisRun

REPO = Path(__file__).resolve().parent.parent

SITE = """\
[slurm]
partition = "testq"
cores_per_node = 2
max_walltime = "00:15:00"
"""
# Exports a variable and writes to stdout, as `module load` may.
SETUP = """
[environment]
setup = '''
export GUTSRUN_TEST_SETUP="loaded $SLURM_JOB_ID"
echo "setup output"
'''
"""

FAKE_SBATCH = """\
#!/usr/bin/env bash
echo "sbatch $*" >> "$FAKE_LOG"
n=$(( $(grep -c '^sbatch' "$FAKE_LOG") + 1000 ))
echo "$n"
"""
FAKE_SCANCEL = '#!/usr/bin/env bash\necho "scancel $*" >> "$FAKE_LOG"\n'
# Prints $FAKE_SQUEUE (lines of "<id> <state> <time> <reason>"); fails like an
# unreachable slurmctld when it is unset.
FAKE_SQUEUE = """\
#!/usr/bin/env bash
[ -n "${FAKE_SQUEUE+x}" ] || exit 1
printf '%s\\n' "$FAKE_SQUEUE"
"""
# Runs the step's command here, once, as if on one other node. Like srun, it
# does not pass SIGTERM on: it kills the step.
FAKE_SRUN = """\
#!/usr/bin/env bash
echo "srun $*" >> "$FAKE_LOG"
while [ "${1#-}" != "$1" ]; do shift; done
trap 'echo "srun: forcing job termination"; kill -KILL "$child"' TERM
"$@" &
child=$!
while kill -0 "$child" 2>/dev/null; do wait "$child"; rc=$?; done
exit "$rc"
"""
FAKE_HQ = f'#!/usr/bin/env bash\necho "hyperqueue v{hq.VERSION}"\n'


class Project:
    """A gutsrun checkout (sites/, .venv, fake Slurm commands) and a run directory."""

    def __init__(self, root: Path):
        self.root = root
        (root / "sites").mkdir()
        (root / "sites" / "test.toml").write_text(SITE)
        (root / ".venv" / "bin").mkdir(parents=True)
        (root / ".venv" / "bin" / "python").symlink_to(sys.executable)
        self.fakebin = root / "fakebin"
        self.fakebin.mkdir()
        for name, text in [("sbatch", FAKE_SBATCH), ("scancel", FAKE_SCANCEL),
                           ("squeue", FAKE_SQUEUE), ("srun", FAKE_SRUN)]:
            (self.fakebin / name).write_text(text)
            (self.fakebin / name).chmod(0o755)
        self.log = root / "fake.log"
        self.log.touch()
        self.rundir = root / "run"
        self.rundir.mkdir()
        self.env = {**os.environ, "FAKE_LOG": str(self.log),
                    "PATH": os.pathsep.join([str(self.fakebin), os.environ["PATH"]]),
                    "PYTHONPATH": str(REPO / "src")}
        self.env.pop("FAKE_SQUEUE", None)

    def use_fakes(self, monkeypatch: pytest.MonkeyPatch, squeue: str | None = None) -> None:
        """Make the fake Slurm commands the ones this process calls."""
        monkeypatch.setenv("PATH", self.env["PATH"])
        monkeypatch.setenv("FAKE_LOG", str(self.log))
        if squeue is None:
            monkeypatch.delenv("FAKE_SQUEUE", raising=False)
        else:
            monkeypatch.setenv("FAKE_SQUEUE", squeue)

    def make_spec(self, links: int = 2, nodes: int = 1, **counter) -> ChainSpec:
        return ChainSpec(rundir=str(self.rundir), site="test", name="r",
                         workload="chain_workload:Counter", pythonpath=[str(REPO / "tests")],
                         args=counter, time="00:05:00", links=links, nodes=nodes,
                         root=str(self.root))

    def spec(self, links: int = 2, nodes: int = 1, **counter) -> ChainSpec:
        spec = self.make_spec(links, nodes, **counter)
        start_chain(spec, submit_first=False)
        return spec

    def start_link(self, spec: ChainSpec, n: int, **env: str) -> subprocess.Popen[str]:
        """Start link `n` as a process, as Slurm would."""
        argv = [sys.executable, "-m", "gutsrun.link", str(spec.spec_path), str(n)]
        return subprocess.Popen(argv, cwd=self.root, env={**self.env, **env},
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

    def link(self, spec: ChainSpec, n: int, **env: str) -> tuple[int, str]:
        """Run link `n` to its end; its exit code and output."""
        proc = self.start_link(spec, n, **env)
        out, _ = proc.communicate(timeout=120)
        return proc.returncode, out

    def calls(self, cmd: str) -> list[str]:
        return [line for line in self.log.read_text().splitlines() if line.startswith(cmd)]


def step(spec: ChainSpec) -> int:
    return json.loads((Path(spec.rundir) / "state.json").read_text())["step"]


@pytest.fixture
def project(tmp_path):
    return Project(tmp_path)


@pytest.mark.parametrize("text, expected", [
    ("15", 900), ("15:30", 930), ("00:14:00", 840), ("48:00:00", 172800),
    ("2-0", 172800), ("1-2:30", 95400), ("1-02:03:04", 93784)])
def test_seconds_reads_slurm_walltimes(text, expected):
    assert slurm_walltime_to_seconds(text) == expected
    assert slurm_walltime_to_seconds(seconds_to_slurm_walltime(expected)) == expected


# --- sites --------------------------------------------------------------------------


def test_template_lists_every_site_key():
    text = (REPO / "sites" / "template.toml").read_text()
    # Optional keys are commented out with their example value.
    data = tomllib.loads("\n".join(line.removeprefix("# ") if " = " in line else line
                                   for line in text.splitlines()))
    engines = data.pop("engines")
    assert data == {table: {key: data[table][key] for key in keys}
                    for table, keys in SITE_KEYS.items()}
    assert [set(keys) for keys in engines.values()] == [set(ENGINE_KEYS)]
    for name in ["template", "das6", "snellius", "snellius-h100"]:
        Site(REPO, name)


def test_the_snellius_engines_are_set_up_alone():
    snellius = Site(REPO, "snellius")
    assert sorted(snellius.engines) == ["ase", "gromacs", "lammps"]
    assert "GROMACS" in snellius.setup_lines(["gromacs"])
    assert "GROMACS" in snellius.setup_lines(["ase", "gromacs"])
    with pytest.raises(SiteError, match="engines gromacs and lammps both have setup lines"):
        snellius.setup_lines(["gromacs", "lammps"])
    assert "LAMMPS" not in snellius.setup_lines(["gromacs"])


@pytest.mark.parametrize("text, error", [
    (SITE + "typo = 1\n", "unknown in \\[slurm\\]: typo"),
    ("slurm = 1\n", "slurm is not a table"),
    (SITE.replace('partition = "testq"', ""), "missing in \\[slurm\\]: partition"),
    (SITE.replace("cores_per_node = 2", 'cores_per_node = "2"'),
     "cores_per_node = '2' is not an integer"),
    (SITE.replace("cores_per_node = 2", "cores_per_node = true"),
     "cores_per_node = True is not an integer"),
    (SITE.replace("cores_per_node = 2", "cores_per_node = 0"), "at least 1"),
    (SITE.replace('"00:15:00"', "15"), "max_walltime = 15 is not a string"),
    (SITE + "[environment\n", "not valid TOML"),
    (SITE + "[engines.gromacs]\nmodule = 'x'\n", "unknown in \\[engines.gromacs\\]: module"),
    (SITE + "[engines.gromacs]\nsetup = 1\n", "\\[engines.gromacs\\] setup = 1 is not a string"),
    (SITE + "[engines]\ngromacs = 'module load x'\n", "engines.gromacs is not a table"),
    (SITE + "[engines.gromacs]\nntomp = 0\n", "\\[engines.gromacs\\] ntomp must be at least 1"),
    (SITE + "[engines.gromacs]\nmpi = 1\n", "\\[engines.gromacs\\] mpi = 1 is not a string"),
    ("engines = 1\n" + SITE, "engines is not a table"),
])
def test_site_refusals(project, text, error):
    (project.root / "sites" / "test.toml").write_text(text)
    with pytest.raises(SiteError, match=error):
        Site(project.root, "test")


def test_an_unknown_site_lists_the_known_ones(project):
    with pytest.raises(SiteError, match="known: test"):
        Site(project.root, "nosuch")


def test_the_cores_override_variable(project, monkeypatch):
    monkeypatch.setenv(CORES_OVERRIDE_VARIABLE, "4")
    assert Site(project.root, "test").cores == 4
    monkeypatch.setenv(CORES_OVERRIDE_VARIABLE, "four")
    with pytest.raises(SiteError, match="'four' is not a whole number"):
        Site(project.root, "test")


# A run directory's infretis.toml, for the checks `submit` makes: the
# workers and an engine.
ASE_RUN = "[runner]\nworkers = 1\n[engine]\nclass = 'ase'\n"


def with_workers(config: str, workers: int = 1) -> str:
    """An infretis config with `[runner] workers` added, which `submit` needs."""
    if "[runner]\n" in config:
        return config.replace("[runner]\n", f"[runner]\nworkers = {workers}\n", 1)
    return f"[runner]\nworkers = {workers}\n{config}"

ENGINES = """
[environment]
setup = "a"
[engines.gromacs]
setup = '''
b
c
'''
[engines.lammps]
"""


def test_setup_lines_are_the_environments_then_the_engines(project):
    path = project.root / "sites" / "test.toml"
    path.write_text(path.read_text() + ENGINES)
    site = Site(project.root, "test")
    assert site.setup_lines(["gromacs"]) == site.setup_lines(["gromacs", "lammps"]) == "a\nb\nc"
    assert site.setup_lines(["lammps"]) == site.setup_lines([]) == "a"
    with pytest.raises(SiteError, match=r"has no engine 'cp2k'; add \[engines.cp2k\] to "
                                        r"sites/test.toml.*it has: gromacs, lammps"):
        site.setup_lines(["gromacs", "cp2k"])


def test_env_after_site_setup_keeps_values_with_newlines_and_equals_signs():
    env = env_after_site_setup('export A="x=1\ny"; unset B', {"PATH": os.environ["PATH"], "B": "1"})
    assert env["A"] == "x=1\ny" and "B" not in env


def test_any_failing_site_setup_line_fails_with_its_exit_code(capfd):
    with pytest.raises(SiteError, match="exit 3"):
        env_after_site_setup("(exit 3)\nexport A=1", {"PATH": os.environ["PATH"]})
    assert "site setup failed at: ( exit 3 )" in capfd.readouterr().err


def test_site_setup_output_keeps_its_stream(capfd):
    env_after_site_setup("echo to-stdout\necho to-stderr >&2", {"PATH": os.environ["PATH"]})
    out, err = capfd.readouterr()
    assert out == "to-stdout\n" and err == "to-stderr\n"


def test_site_setup_sets_the_workloads_environment(project):
    path = project.root / "sites" / "test.toml"
    path.write_text(path.read_text() + SETUP)
    spec = project.spec()
    rc, out = project.link(spec, 1, SLURM_JOB_ID="77")
    assert rc == 0, out
    assert "setup output" in out  # in the link's log
    assert (project.rundir / "setup.txt").read_text() == "loaded 77"


ENGINE_SETUP = """
[engines.gromacs]
setup = 'export GUTSRUN_TEST_SETUP="$GUTSRUN_TEST_SETUP+gromacs"'
[engines.lammps]
setup = "export GUTSRUN_TEST_SETUP=lammps"
"""


def test_the_engines_setup_runs_after_the_environments(project):
    path = project.root / "sites" / "test.toml"
    path.write_text(path.read_text() + SETUP + ENGINE_SETUP)
    spec = dataclasses.replace(project.make_spec(), engines=["gromacs"])
    start_chain(spec, submit_first=False)
    rc, out = project.link(spec, 1, SLURM_JOB_ID="77")
    assert rc == 0, out
    assert (project.rundir / "setup.txt").read_text() == "loaded 77+gromacs"


def test_a_spec_saved_with_one_engine_loads(project):
    spec = project.make_spec()
    spec.gutsrun_dir.mkdir(parents=True)
    for engine, engines in [("gromacs", ["gromacs"]), (None, [])]:
        values = {k: v for k, v in dataclasses.asdict(spec).items() if k != "engines"}
        spec.spec_path.write_text(json.dumps(values | {"engine": engine}))
        assert ChainSpec.load(spec.spec_path).engines == engines


def test_a_chain_with_an_engine_the_site_lacks_is_refused(project):
    spec = dataclasses.replace(project.make_spec(), engines=["gromacs"])
    with pytest.raises(SiteError, match="site 'test' has no engine 'gromacs'"):
        start_chain(spec, submit_first=False)
    assert not spec.gutsrun_dir.exists()


def test_a_failing_site_setup_fails_the_link(project):
    path = project.root / "sites" / "test.toml"
    path.write_text(path.read_text() + '[environment]\nsetup = "false"\n')
    spec = project.spec()
    rc, out = project.link(spec, 1)
    assert rc == 1
    assert "the site's setup failed (exit 1)" in out
    assert project.calls("scancel") == ["scancel 1001"]


# --- starting -----------------------------------------------------------------------


def test_start_submits_link_1_with_site_options(project, monkeypatch):
    project.use_fakes(monkeypatch)
    spec = project.make_spec()
    assert start_chain(spec) == "1001"
    [call] = project.calls("sbatch")
    for part in ["--partition=testq", "--exclusive", "--nodes=1", "--time=00:05:00",
                 "--signal=B:TERM@90", f"--chdir={project.rundir}",
                 f"--output={project.rundir}/.gutsrun/link1-%j.out",
                 f"exec {project.root}/.venv/bin/python -m gutsrun.link",
                 f"{spec.spec_path} 1"]:
        assert part in call
    assert "--dependency" not in call
    assert load_spec(project.rundir) == spec
    site = Site(project.root, "test")
    assert "--nodes=2" in link_sbatch_argv(project.make_spec(nodes=2), site, 1)
    gpu = project.make_spec()
    gpu.constraint = "A4000"
    assert "--constraint=A4000" in link_sbatch_argv(gpu, Site(project.root, "test"), 1)
    assert [e["event"] for e in current_chain_events(spec)] == ["chain", "submitted"]
    first = current_chain_events(spec)[0]
    assert first["event"] == "chain" and first["walltime"] == "00:05:00"
    datetime.fromisoformat(first["time"])  # when the chain started, not its walltime


def test_start_refusals(project):
    def spec(**changes) -> ChainSpec:
        return dataclasses.replace(project.make_spec(), **changes)

    with pytest.raises(ChainError, match="no time to run"):
        start_chain(spec(time="00:02:00"), submit_first=False)
    with pytest.raises(ChainError, match="no run directory"):
        start_chain(spec(rundir="/nonexistent"), submit_first=False)
    (project.rundir / "state.json").write_text('{"step": 5}')
    with pytest.raises(ChainError, match="is done: step 5 of 5"):
        start_chain(project.make_spec(), submit_first=False)
    (project.rundir / "state.json").write_text("{")
    with pytest.raises(StateError, match="does not parse"):
        start_chain(project.make_spec(), submit_first=False)
    with pytest.raises(ChainError, match="nodes = 0; need at least 1"):
        start_chain(spec(nodes=0), submit_first=False)
    with pytest.raises(ChainError, match="does not run its tasks through HQ"):
        start_chain(spec(nodes=2), submit_first=False)
    (project.rundir / "state.json").unlink()
    start_chain(spec(time="00:15:00"), submit_first=False)  # the daytime limit is not enforced


def test_sbatch_missing_or_refusing(project, monkeypatch):
    spec = project.make_spec()
    monkeypatch.setenv("PATH", "/nonexistent")
    with pytest.raises(ChainError, match="no sbatch on PATH"):
        start_chain(spec)
    assert not spec.gutsrun_dir.exists()  # nothing written
    project.use_fakes(monkeypatch, squeue="")
    (project.fakebin / "sbatch").write_text(
        "#!/usr/bin/env bash\necho 'sbatch: error: invalid partition specified' >&2\nexit 1\n")
    with pytest.raises(ChainError, match="sbatch refused link 1, nothing submitted: .*partition"):
        start_chain(spec)
    assert [e["event"] for e in current_chain_events(spec)] == ["chain", "not submitted"]
    assert chain_status(spec).reason == "no link was submitted"


def test_a_new_chain_waits_for_the_last_to_leave_the_queue(project, monkeypatch):
    project.use_fakes(monkeypatch, squeue="1001 PENDING 0:00 (None)")
    spec = project.make_spec()
    start_chain(spec)
    with pytest.raises(ChainError, match="still queued or running .*1001"):
        start_chain(spec)
    project.use_fakes(monkeypatch)  # squeue does not answer
    with pytest.raises(ChainError, match="squeue does not answer"):
        start_chain(spec)
    project.use_fakes(monkeypatch, squeue="")
    assert start_chain(spec) == "1002"
    # the new chain's:
    assert [e["event"] for e in current_chain_events(spec)] == ["chain", "submitted"]


# --- links --------------------------------------------------------------------------


def test_done_cancels_the_pre_submitted_link(project, monkeypatch):
    spec = project.spec(links=3)
    rc, out = project.link(spec, 1)
    assert rc == 0, out
    assert step(spec) == 5
    assert (project.rundir / "cwd.txt").read_text() == str(project.rundir)
    [sbatch] = project.calls("sbatch")
    assert "--dependency=afterany:nojob-" in sbatch and f"{spec.spec_path} 2" in sbatch
    assert project.calls("scancel") == ["scancel 1001"]
    ended = [e for e in current_chain_events(spec) if e["event"] == "ended"]
    assert [(e["link"], e["result"], e["progress"]) for e in ended] == [
        (1, "done", "step 5 of 5")]
    project.use_fakes(monkeypatch, squeue="")
    report = chain_status(spec)
    assert report.links[1].endswith("job 1001       cancelled: the run was done")
    assert (report.state, report.reason) == ("over", "the run is done")


def test_sigterm_stops_and_the_next_link_continues(project):
    spec = project.spec(steps=200, delay=0.02)
    proc = project.start_link(spec, 1)
    wait_for(lambda: (project.rundir / "state.json").exists() and step(spec) >= 3,
             what="workload progress")
    proc.send_signal(signal.SIGTERM)
    out, _ = proc.communicate(timeout=60)
    assert proc.returncode == 0, out
    assert "link 2 continues" in out
    assert f"{STOPPED_BY_SIGNAL} after 0:00:" in out  # when the stop came
    assert project.calls("scancel") == []
    stopped = step(spec)
    assert 3 <= stopped < 200

    rc, out = project.link(spec, 2)
    assert rc == 0, out
    assert f"continuing at step {stopped} of 200" in out
    assert (project.rundir / "before2").exists()
    assert step(spec) == 200
    assert len(project.calls("sbatch")) == 1  # link 2 is the last


def test_a_refused_next_link_is_a_warning_and_status_says_why(project, monkeypatch):
    spec = project.spec(steps=200, delay=0.02)
    (project.fakebin / "sbatch").write_text(
        "#!/usr/bin/env bash\necho 'sbatch: error: job quota reached' >&2\nexit 1\n")
    proc = project.start_link(spec, 1)
    wait_for(lambda: (project.rundir / "state.json").exists() and step(spec) >= 3,
             what="workload progress")
    proc.send_signal(signal.SIGTERM)
    out, _ = proc.communicate(timeout=60)
    assert proc.returncode == 0, out
    assert "warning: could not submit link 2 (sbatch: error: job quota reached)" in out
    assert "no further link: link 2 was not submitted" in out
    refused = [e for e in current_chain_events(spec) if e["event"] == "not submitted"]
    assert [(e["link"], e["error"]) for e in refused] == [(2, "sbatch: error: job quota reached")]
    project.use_fakes(monkeypatch, squeue="")
    assert chain_status(spec).reason == (
        "link 1 stopped at the walltime; link 2 could not be submitted "
        "(sbatch: error: job quota reached); `submit` again to continue")


def test_failure_cancels_the_next_link(project):
    spec = project.spec(fail_at=3)
    rc, out = project.link(spec, 1)
    assert rc == 1
    assert "workload failed (exit 1); run: step 2 of 5" in out
    assert project.calls("scancel") == ["scancel 1001"]


def test_a_crashing_link_ends_in_the_record_and_cancels_the_next(project):
    spec = project.spec(crash=True)
    rc, out = project.link(spec, 1)
    assert rc == 1
    assert "RuntimeError: boom" in out  # the traceback is in the link's log
    assert project.calls("scancel") == ["scancel 1001"]
    [ended] = [e for e in current_chain_events(spec) if e["event"] == "ended"]
    assert ended["result"] == "crashed: RuntimeError: boom"


def test_revision_without_git(tmp_path, monkeypatch):
    monkeypatch.setenv("PATH", str(tmp_path))
    assert checkout_revision(tmp_path) == "unknown"


@pytest.mark.parametrize("n", [1, 2])
def test_unreadable_state_stops_the_chain_before_submitting(project, n):
    spec = project.spec()
    (project.rundir / "state.json").write_text("{")
    rc, out = project.link(spec, n)
    assert rc == 1
    assert "chain stops" in out
    assert project.calls("sbatch") == []


def test_finished_run_makes_later_links_exit_at_once(project):
    spec = project.spec(links=3)
    assert project.link(spec, 1)[0] == 0
    for n in (2, 1):  # link 1 too, e.g. if the run finished while it was queued
        rc, out = project.link(spec, n)
        assert rc == 0 and "done: step 5 of 5" in out
    assert len(project.calls("sbatch")) == 1
    ends = [e["result"] for e in current_chain_events(spec) if e["event"] == "ended"]
    assert ends == ["done", "done before it ran", "done before it ran"]


# --- status and stop ----------------------------------------------------------------


def test_status_reports_progress_and_each_link(project, monkeypatch, capsys):
    spec = project.spec(links=3, steps=200, delay=0.02)
    proc = project.start_link(spec, 1)
    wait_for(lambda: (project.rundir / "state.json").exists(), what="workload progress")
    proc.send_signal(signal.SIGTERM)
    proc.communicate(timeout=60)

    project.use_fakes(monkeypatch, squeue="1001 PENDING 0:00 (Dependency)")
    report = chain_status(spec)
    assert (report.state, report.reason) == ("active", None)
    assert report.progress.startswith("r (test): step ")
    assert "ended" in report.links[0] and STOPPED_BY_SIGNAL in report.links[0]
    assert report.links[1].endswith("PENDING 0:00 (Dependency)")
    assert "job 1001" in report.links[1]

    project.use_fakes(monkeypatch, squeue="")
    report = chain_status(spec)
    assert report.state == "over"
    assert report.links[1].endswith("not in the queue, no end recorded")
    assert report.reason == (
        f"link 2 recorded no end (cancelled or killed); see {spec.gutsrun_dir}/link2-1001.out")
    follow_chain_status(spec, interval=0)  # returns: nothing left in the queue
    assert "chain over: link 2" in capsys.readouterr().out

    project.use_fakes(monkeypatch)
    report = chain_status(spec)
    assert (report.state, report.reason) == ("unknown", None)
    assert "(squeue does not answer)" not in report.links  # a warning, not a link
    assert report.lines()[1] == "(squeue does not answer)"


def test_why_a_chain_is_over(project):
    spec = project.make_spec(links=2)
    project.rundir.joinpath(".gutsrun").mkdir()

    def submitted(link: int) -> SubmittedEvent:
        return SubmittedEvent(time=now(), event="submitted", link=link, job=str(link))

    def started(link: int) -> StartedEvent:
        return StartedEvent(time=now(), event="started", link=link, job=str(link), host="node1")

    def ended(link: int, result: str) -> EndedEvent:
        return EndedEvent(time=now(), event="ended", link=link, job=str(link), exit=0,
                          result=result, progress="")

    walltime = [submitted(1), started(1), submitted(2), ended(1, STOPPED_BY_SIGNAL)]
    chain_only = [ChainEvent(time=now(), event="chain", name="r", site="test",
                             walltime="00:05:00", links=2, revision="x", progress="")]
    assert why_chain_is_over(spec, chain_only) == "no link was submitted"
    done = [submitted(1), started(1), ended(1, "done")]
    assert why_chain_is_over(spec, done) == "the run is done"
    assert why_chain_is_over(spec, [*walltime, started(2), ended(2, STOPPED_BY_SIGNAL)]) == (
        "link 2 stopped at the walltime; the last link (links = 2); `submit` again to continue")
    refused = [submitted(1), started(1),
               NotSubmittedEvent(time=now(), event="not submitted", link=2,
                                 error="sbatch: error: quota"),
               ended(1, STOPPED_BY_SIGNAL)]
    assert why_chain_is_over(spec, refused) == (
        "link 1 stopped at the walltime; link 2 could not be submitted "
        "(sbatch: error: quota); `submit` again to continue")
    assert why_chain_is_over(spec, [*walltime, started(2), ended(2, "failed (exit 1)")]) == (
        f"link 2: failed (exit 1); see {spec.gutsrun_dir}/link2-2.out")
    # The last link, not the last "ended" event, says why.
    for record in ([*walltime, started(2)], walltime):
        assert why_chain_is_over(spec, record) == (
            f"link 2 recorded no end (cancelled or killed); see {spec.gutsrun_dir}/link2-2.out")
    spec.stop_file.touch()
    assert why_chain_is_over(spec, walltime).startswith("stopped by request")
    # Done wins over a stop that came after the end.
    assert why_chain_is_over(spec, [*walltime, started(2), ended(2, "done")]) == "the run is done"


def test_follow_prints_each_change_until_the_chain_is_over(project, monkeypatch):
    spec = project.make_spec()
    reports = iter([StatusReport("step 1", [], "active", None),
                    StatusReport("step 1", [], "active", None),
                    StatusReport("step 2", [], "unknown", None),  # keeps following
                    StatusReport("step 2", [], "over", "done")])
    printed = []
    monkeypatch.setattr(chain, "chain_status", lambda _spec: next(reports))
    monkeypatch.setattr(chain.time, "sleep", lambda _s: None)
    monkeypatch.setattr("builtins.print", lambda *a, **_: printed.append(a[1]))
    follow_chain_status(spec)
    assert printed == ["step 1", "step 2", "step 2"]  # the repeat is not printed


def test_stop_cancels_queued_links_and_signals_the_running_one(project, monkeypatch):
    spec = project.make_spec()
    project.use_fakes(monkeypatch, squeue="1001 RUNNING 0:10 node1")
    start_chain(spec)
    record_event(spec, SubmittedEvent(time=now(), event="submitted", link=2, job="1002"))
    monkeypatch.setenv("FAKE_SQUEUE", "1001 RUNNING 0:10 node1\n1002 PENDING 0:00 (Dependency)")
    assert stop_chain(spec) == ["link 1 (job 1001): sent SIGTERM", "link 2 (job 1002): cancelled"]
    assert project.calls("scancel") == ["scancel --batch --signal=TERM 1001", "scancel 1002"]
    assert spec.stop_file.exists()


def test_a_stopped_chain_cancels_its_next_link_and_runs_no_more(project):
    spec = project.spec(links=3, steps=200, delay=0.02)
    proc = project.start_link(spec, 1)
    wait_for(lambda: (project.rundir / "state.json").exists(), what="workload progress")
    spec.stop_file.touch()
    proc.send_signal(signal.SIGTERM)
    out, _ = proc.communicate(timeout=60)
    assert proc.returncode == 0, out
    assert "stopped by request; run: step" in out
    assert project.calls("scancel") == ["scancel 1001"]
    rc, out = project.link(spec, 2)
    assert rc == 0 and "not running" in out


# --- HQ inside the job --------------------------------------------------------------


@pytest.mark.hq
def test_hq_server_and_worker_in_the_link(project):
    if shutil.which("hq") is None:
        pytest.skip("no hq binary (run inside `nix develop`)")
    spec = project.spec(needs_hq=True)
    rc, out = project.link(spec, 1)
    assert rc == 0, out
    seen = json.loads((project.rundir / "hq.json").read_text())
    assert "hq-current" in seen["listed"] and seen["hq"]
    assert not list(spec.gutsrun_dir.glob("hq-*"))  # server dir removed
    assert list(spec.gutsrun_dir.glob("link1-*-hq-worker.log"))


@pytest.mark.hq
def test_hq_workers_on_the_other_nodes(tmp_path):
    if shutil.which("hq") is None:
        pytest.skip("no hq binary (run inside `nix develop`)")
    project = Project(tmp_path)
    spec = project.spec(nodes=2, needs_hq=True, workers=2)
    rc, out = project.link(spec, 1, SLURM_JOB_ID="4242")
    assert rc == 0, out
    assert json.loads((project.rundir / "hq.json").read_text())["workers"] == 2
    [srun] = project.calls("srun")
    for part in ["--nodes=1", "--ntasks=1", "--ntasks-per-node=1", "--relative=1",
                 "--cpus-per-task=2", f"--output={spec.gutsrun_dir}/link1-4242-hq-worker-%N.log",
                 "worker start --server-dir", "--cpus 2"]:
        assert part in srun
    assert "hq workers on the other nodes: srun exit" in out  # the step ended


def test_a_wrong_hq_version_is_refused_at_submit(project):
    fake = project.root / "bin" / "hq"
    fake.parent.mkdir()
    fake.write_text("#!/bin/sh\necho hq v0.1.0\n")
    fake.chmod(0o755)
    with pytest.raises(ChainError, match=f"need hq {hq.VERSION}, have: hq v0.1.0"):
        start_chain(project.make_spec(needs_hq=True), submit_first=False)


# --- the infretis workload and gutsrun-infretis --------------------------------------


def test_infretis_progress_and_argv(tmp_path):
    run = InfretisRun(cores_per_task=2)
    assert run.needs_hq
    assert not run.progress(tmp_path).done  # not started
    assert run.argv("py", tmp_path) == [
        "py", "-m", "gutsrun_infretis.launcher", "-i", "infretis.toml",
        "--cores-per-task", "2"]
    (tmp_path / "restart.toml").write_text(
        "[current]\ncstep = 40\n[simulation]\nsteps = 100\n")
    progress = run.progress(tmp_path)
    assert not progress.done and progress.text == "step 40 of 100"
    assert run.argv("py", tmp_path)[4] == "restart.toml"
    assert InfretisRun(time_request="30m").argv("py", tmp_path)[-2:] == [
        "--time-request", "30m"]
    assert InfretisRun(gpus_per_task=1).argv("py", tmp_path)[-2:] == [
        "--gpus-per-task", "1"]
    # A move on several nodes: no cores per move.
    multinode = InfretisRun(nodes_per_task=2, ntomp=16, mdrun_mpi="gmx_mpi")
    assert multinode.argv("py", tmp_path)[5:] == [
        "--nodes-per-task", "2", "--ntomp", "16", "--mdrun-mpi", "gmx_mpi"]
    (tmp_path / "restart.toml").write_text("[current]\ncstep = ")
    with pytest.raises(StateError, match="does not parse"):
        run.progress(tmp_path)


def test_submit_reads_gutsrun_toml_and_the_command_line(project, monkeypatch, capsys):
    (project.fakebin / "hq").write_text(FAKE_HQ)
    (project.fakebin / "hq").chmod(0o755)
    project.use_fakes(monkeypatch)
    rundir = project.rundir
    with pytest.raises(ChainError, match="no infretis.toml"):
        cli.make_spec(rundir, cli.Config(), root=project.root)
    (rundir / "infretis.toml").write_text(ASE_RUN)
    site_file = project.root / "sites" / "test.toml"
    site_file.write_text(site_file.read_text() + "[engines.ase]\n")
    with pytest.raises(ChainError, match="no site"):
        cli.make_spec(rundir, cli.Config(), root=project.root)
    (rundir / "gutsrun.toml").write_text('site = "test"\nlinks = 7\nwalltime = "1"\n')
    with pytest.raises(ChainError, match="unknown key 'walltime'"):
        cli.make_spec(rundir, cli.Config(), root=project.root)
    (rundir / "gutsrun.toml").write_text(
        'site = "test"\nlinks = 7\ncores_per_task = 2\nnodes = 3\ntime_request = "30m"\n'
        'gpus_per_task = 1\nconstraint = "A4000"\n')
    with pytest.raises(ChainError, match="cores_per_task is 3, but a node of test has 2 cores"):
        cli.make_spec(rundir, cli.Config(cores_per_task=3), root=project.root)
    spec, summary = cli.make_spec(rundir, cli.Config(links=5), root=project.root)
    assert (spec.links, spec.name, spec.time) == (5, "run", "00:15:00")  # the site's limit
    assert (spec.nodes, spec.constraint) == (3, "A4000")
    assert spec.args == {"cores_per_task": 2, "gpus_per_task": 1, "time_request": "30m",
                         "mdrun_flags": None, "nodes_per_task": None, "ntomp": None,
                         "mdrun_mpi": None}
    assert spec.workload == "gutsrun_infretis.workload:InfretisRun"
    assert spec.engines == ["ase"]
    assert summary == ["walltime per link: 00:15:00 (max_walltime 00:15:00 in sites/test.toml)",
                       "engines: ase (from infretis.toml)",
                       "workers: 1 (from infretis.toml)",
                       "cores per move: 2 (from gutsrun.toml)",
                       "nodes per link: 3 (from gutsrun.toml)",
                       "warning: the moves fill 1 of the 3 nodes (1 workers, 1 moves of 2 "
                       "cores per node of 2); the others idle, unless the moves need their "
                       "GPUs",
                       "site setup: none"]

    lines = cli.describe_submit(spec)
    assert lines[0] == "checks passed: run on test, not started (no restart.toml)"
    assert lines[-1].startswith("would submit link 1 of 5: sbatch --parsable")
    assert not spec.gutsrun_dir.exists() and project.calls("sbatch") == []  # nothing written

    (rundir / "gutsrun.toml").write_text('site = "test"\ntime = "00:20:00"\n')
    assert cli.make_spec(rundir, cli.Config(), root=project.root)[1][0].endswith(
        "(from gutsrun.toml)")
    spec, summary = cli.make_spec(rundir, cli.Config(time="00:30:00"), root=project.root)
    assert (spec.time, summary[0]) == ("00:30:00", "walltime per link: 00:30:00 (from --time)")
    monkeypatch.setattr(cli, "make_spec", functools.partial(cli.make_spec, root=project.root))
    cli.main(["submit", "--check", str(rundir)])
    assert capsys.readouterr().out.startswith(
        "walltime per link: 00:20:00 (from gutsrun.toml)\n"
        "engines: ase (from infretis.toml)\n"
        "workers: 1 (from infretis.toml)\n"
        "cores per move: 1 (default)\n"
        "nodes per link: 1 (derived: 1 workers, 2 moves of 1 cores per node of 2)\n"
        "site setup: none\n")


def test_submit_takes_the_engines_from_the_runs_config(project):
    rundir = project.rundir
    path = project.root / "sites" / "test.toml"
    path.write_text(path.read_text() + "[engines.gromacs]\nsetup = 'x'\n[engines.ase]\n")
    (rundir / "gutsrun.toml").write_text('site = "test"\n')

    def engines(config: str) -> tuple[list[str], str]:
        (rundir / "infretis.toml").write_text(with_workers(config))
        spec, summary = cli.make_spec(rundir, cli.Config(), root=project.root)
        return spec.engines, summary[1].partition("(from ")[2].rstrip(")")

    assert engines("[engine]\nclass = 'gromacs'\ngmx = 'gmx'\n") == (["gromacs"], "infretis.toml")
    # Every engine ensemble_engines names, and only those.
    mixed = ("[simulation]\nensemble_engines = [['e1'], ['e1', 'e2']]\n"
             "[e1]\nclass = 'gromacs'\ngmx = 'gmx'\n[e2]\nclass = 'ase'\n"
             "[engine]\nclass = 'cp2k'\n")
    assert engines(mixed) == (["ase", "gromacs"], "infretis.toml")
    # quantis without ensemble_engines adds engine0, as infretis does.
    quantis = ("[simulation.tis_set]\nquantis = true\n[engine]\nclass = 'gromacs'\ngmx = 'gmx'\n"
               "[engine0]\nclass = 'ase'\n")
    assert engines(quantis) == (["ase", "gromacs"], "infretis.toml")
    # Once there is a restart.toml, the next link runs from it.
    (rundir / "restart.toml").write_text(ASE_RUN)
    assert engines("[engine]\nclass = 'gromacs'\ngmx = 'gmx'\n") == (["ase"], "restart.toml")
    (rundir / "restart.toml").unlink()

    with pytest.raises(SiteError, match="has no engine 'cp2k'; add \\[engines.cp2k\\]"):
        engines("[engine]\nclass = 'cp2k'\n")
    with pytest.raises(ChainError, match=r"uses the engine \[engine\], which has no class"):
        engines("")
    with pytest.raises(ChainError, match="infretis.toml: not valid TOML"):
        engines("[engine\n")
    (rundir / "gutsrun.toml").write_text('site = "test"\nengine = "gromacs"\n')
    with pytest.raises(ChainError, match="unknown key 'engine'"):
        engines("[engine]\nclass = 'gromacs'\ngmx = 'gmx'\n")


def test_submit_builds_and_checks_the_mdrun_command(project):
    rundir = project.rundir
    path = project.root / "sites" / "test.toml"
    path.write_text(path.read_text() + "[engines.gromacs]\n[engines.ase]\n")
    (rundir / "gutsrun.toml").write_text('site = "test"\ncores_per_task = 2\n')
    gromacs = "[engine]\nclass = 'gromacs'\ngmx = 'gmx_d'\n"

    def mdrun(config: str, **options) -> str | None:
        (rundir / "infretis.toml").write_text(with_workers(config))
        _, summary = cli.make_spec(rundir, cli.Config(**options), root=project.root)
        return next((line for line in summary if line.startswith("mdrun")), None)

    assert mdrun(gromacs) == (
        "mdrun per move: gmx_d mdrun -ntmpi 1 -ntomp 2 (gmx from infretis.toml)")
    assert mdrun(gromacs, mdrun_flags="-nb gpu -notunepme") == (
        "mdrun per move: gmx_d mdrun -ntmpi 1 -ntomp 2 -nb gpu -notunepme "
        "(gmx from infretis.toml, mdrun_flags from --mdrun-flags)")
    assert mdrun("[runner]\nwmdrun = ['gmx mdrun -ntmpi 1 -ntomp 2']\n" + gromacs) == (
        "mdrun per move: infretis.toml's wmdrun (checked when the link starts)")
    # Other engines' wmdrun placeholders are not GROMACS commands.
    assert mdrun("[runner]\nwmdrun = [0, 0]\n" + gromacs) == mdrun(gromacs)
    assert mdrun("[engine]\nclass = 'ase'\n") is None

    for flags in ["-ntomp 4", "-nt 2", "-pin on", "-nb gpu -pinoffset 3"]:
        with pytest.raises(ChainError, match=f"mdrun_flags has {flags.split()[-2]}"):
            mdrun(gromacs, mdrun_flags=flags)
    mdrun(gromacs, mdrun_flags="-notunepme -pinstrideX")  # not those flags
    with pytest.raises(ChainError, match="has \\[runner\\] wmdrun"):
        mdrun("[runner]\nwmdrun = ['gmx mdrun -ntmpi 1 -ntomp 2']\n" + gromacs,
              mdrun_flags="-nb gpu")
    with pytest.raises(ChainError, match="no GROMACS engine"):
        mdrun("[engine]\nclass = 'ase'\n", mdrun_flags="-nb gpu")
    with pytest.raises(ChainError, match="GROMACS engine without gmx"):
        mdrun("[engine]\nclass = 'gromacs'\n")
    with pytest.raises(ChainError, match="name different programs"):
        mdrun("[simulation]\nensemble_engines = [['engine'], ['e1']]\n" + gromacs
              + "[e1]\nclass = 'gromacs'\ngmx = 'gmx'\n")


GROMACS_RUN = "[engine]\nclass = 'gromacs'\ngmx = 'gmx'\n"


def test_submit_derives_the_nodes_from_the_workers(project):
    rundir = project.rundir
    path = project.root / "sites" / "test.toml"  # 2 cores per node
    path.write_text(path.read_text() + "[engines.gromacs]\n[engines.ase]\n")
    (rundir / "gutsrun.toml").write_text('site = "test"\n')

    def nodes(workers: int, **options) -> tuple[int, list[str]]:
        (rundir / "infretis.toml").write_text(with_workers(GROMACS_RUN, workers))
        spec, summary = cli.make_spec(rundir, cli.Config(**options), root=project.root)
        return spec.nodes, [line for line in summary if "node" in line]

    assert nodes(4) == (2, ["nodes per link: 2 (derived: 4 workers, 2 moves of 1 cores "
                            "per node of 2)"])
    assert nodes(3)[0] == 2  # two moves of 1 core per node
    assert nodes(3, cores_per_task=2)[0] == 3  # one move of 2 cores per node
    assert nodes(1, cores_per_task=2, nodes=1) == (1, ["nodes per link: 1 (from --nodes)"])
    assert nodes(1, nodes=2)[1][1].startswith("warning: the moves fill 1 of the 2 nodes")
    with pytest.raises(ChainError, match=r"nodes is 2, but the moves need 3 \(3 workers"):
        nodes(3, cores_per_task=2, nodes=2)
    for workers in ["", "[runner]\nworkers = 0\n", "[runner]\nworkers = true\n"]:
        (rundir / "infretis.toml").write_text(workers + GROMACS_RUN)
        with pytest.raises(ChainError, match="workers must be a positive integer"):
            cli.make_spec(rundir, cli.Config(), root=project.root)


def test_submit_uses_the_sites_ntomp_and_the_runs(project):
    rundir = project.rundir
    path = project.root / "sites" / "test.toml"
    path.write_text(path.read_text().replace("cores_per_node = 2", "cores_per_node = 32")
                    + "[engines.gromacs]\nntomp = 8\n[engines.ase]\n")
    (rundir / "gutsrun.toml").write_text('site = "test"\n')

    def mdrun(config: str = GROMACS_RUN, **options) -> tuple[str, int | None]:
        (rundir / "infretis.toml").write_text(with_workers(config))
        spec, summary = cli.make_spec(rundir, cli.Config(**options), root=project.root)
        return next(line for line in summary if line.startswith("mdrun")), spec.args["ntomp"]

    assert mdrun(cores_per_task=4) == (
        "mdrun per move: gmx mdrun -ntmpi 1 -ntomp 4 (gmx from infretis.toml, ntomp from "
        "sites/test.toml)", 8)
    assert mdrun(cores_per_task=16)[0].startswith("mdrun per move: gmx mdrun -ntmpi 2 -ntomp 8")
    assert mdrun(cores_per_task=16, ntomp=16) == (
        "mdrun per move: gmx mdrun -ntmpi 1 -ntomp 16 (gmx from infretis.toml, ntomp from "
        "--ntomp)", 16)
    with pytest.raises(ChainError, match="cores_per_task is 12, which does not split into "
                                         "ranks of ntomp = 8"):
        mdrun(cores_per_task=12)
    # The site's ntomp is for the command gutsrun builds; the user's is refused without one.
    wmdrun = "[runner]\nwmdrun = ['gmx mdrun -ntmpi 1 -ntomp 1']\n" + GROMACS_RUN
    assert mdrun(wmdrun) == ("mdrun per move: infretis.toml's wmdrun (checked when the link "
                             "starts)", None)
    with pytest.raises(ChainError, match="ntomp is set, and infretis.toml has"):
        mdrun(wmdrun, ntomp=4)
    with pytest.raises(ChainError, match="ntomp is set, but the run has no GROMACS"):
        mdrun("[engine]\nclass = 'ase'\n", ntomp=4)
    with pytest.raises(ChainError, match="ntomp is 0; it must be at least 1"):
        mdrun(ntomp=0)


def test_submit_runs_moves_on_several_nodes(project):
    rundir = project.rundir
    path = project.root / "sites" / "test.toml"
    site = path.read_text().replace("cores_per_node = 2", "cores_per_node = 128")
    path.write_text(site + "[engines.gromacs]\nmpi = 'gmx_mpi'\nntomp = 16\n"
                    "[engines.lammps]\n")
    (rundir / "gutsrun.toml").write_text('site = "test"\nnodes_per_task = 2\n')
    (rundir / "infretis.toml").write_text(with_workers(GROMACS_RUN, 3))

    spec, summary = cli.make_spec(rundir, cli.Config(mdrun_flags="-nb gpu"), root=project.root)
    assert spec.nodes == 6
    assert spec.args | {"time_request": None} == {
        "cores_per_task": 1, "gpus_per_task": 0, "time_request": None, "mdrun_flags": "-nb gpu",
        "nodes_per_task": 2, "ntomp": 16, "mdrun_mpi": "gmx_mpi"}
    assert summary[2:6] == [
        "workers: 3 (from infretis.toml)",
        "nodes per move: 2 (from gutsrun.toml)",
        "nodes per link: 6 (derived: 3 workers × 2 nodes per move)",
        "mdrun per move: srun --distribution=arbitrary --nodefile=$HQ_NODE_FILE.ranks --ntasks=16 "
        "--cpus-per-task=16 --overlap --mem=0 gmx_mpi mdrun -ntomp 16 -nb gpu "
        "(mpi from sites/test.toml, ntomp from sites/test.toml, mdrun_flags from "
        "--mdrun-flags)"]
    assert spec.args["ntomp"] == 16
    _, summary = cli.make_spec(rundir, cli.Config(ntomp=64), root=project.root)
    assert "--ntasks=4 --cpus-per-task=64" in summary[5]

    def refused(error: str, config: str = GROMACS_RUN, site_tables: str | None = None,
                **options) -> None:
        if site_tables is not None:
            path.write_text(site + site_tables)
        (rundir / "infretis.toml").write_text(with_workers(config))
        with pytest.raises(ChainError, match=error):
            cli.make_spec(rundir, cli.Config(**options), root=project.root)

    refused("cores_per_task and nodes_per_task are both set", cores_per_task=4)
    refused("gpus_per_task and nodes_per_task are both set", gpus_per_task=1)
    refused("nodes_per_task is 0", nodes_per_task=0)
    refused("the run uses lammps: gutsrun runs only GROMACS moves on several nodes",
            "[engine]\nclass = 'lammps'\nlmp = 'lmp'\n")
    refused("has \\[runner\\] wmdrun; drop wmdrun to have gutsrun build the srun command",
            "[runner]\nwmdrun = ['gmx mdrun']\n" + GROMACS_RUN)
    refused("which do not split into ranks of ntomp = 48", ntomp=48)
    refused("the site names no MPI build of GROMACS", site_tables="[engines.gromacs]\nntomp = 16\n")
    refused("neither the site's \\[engines.gromacs\\] nor the run sets ntomp",
            site_tables="[engines.gromacs]\nmpi = 'gmx_mpi'\n")


def test_unset_settings_take_the_defaults_of_spec_and_infretisrun(project):
    rundir = project.rundir
    (rundir / "infretis.toml").write_text(ASE_RUN)
    site_file = project.root / "sites" / "test.toml"
    site_file.write_text(site_file.read_text() + "[engines.ase]\n")
    (rundir / "gutsrun.toml").write_text('site = "test"\ntime = "00:10:00"\n')
    spec, _ = cli.make_spec(rundir, cli.Config(), root=project.root)
    defaults = {f.name: f.default for f in dataclasses.fields(ChainSpec)}
    assert (spec.links, spec.margin, spec.constraint) == (
        defaults["links"], defaults["margin"], defaults["constraint"])
    assert spec.nodes == 1  # derived: one worker
    assert spec.args == dataclasses.asdict(InfretisRun())
    assert f"(default: {defaults['margin']})" in cli.setting_help("margin")
    assert cli.setting_help("cores_per_task").endswith("(default: 1)")
    assert "default" not in cli.setting_help("constraint")  # None: nothing to show

    (rundir / "gutsrun.toml").write_text('site = "test"\nlinks = true\n')
    with pytest.raises(ChainError, match="links must be an integer"):
        cli.make_spec(rundir, cli.Config(), root=project.root)


def test_every_setting_is_in_exactly_one_group():
    # A setting in no group would be accepted and then ignored by make_spec.
    groups = cli.CHAIN_SETTINGS + cli.WORKLOAD_SETTINGS + cli.SPECIAL_SETTINGS
    assert sorted(groups) == sorted(cli.SETTINGS)
    # The one field of InfretisRun that is no setting: submit takes it from the site.
    assert {f.name for f in dataclasses.fields(InfretisRun)} - set(cli.SETTINGS) == {"mdrun_mpi"}
    assert set(cli.CONFIG_TYPES.values()) == {int, str}


def test_status_exit_code_says_whether_the_chain_is_active(project, monkeypatch, capsys):
    spec = project.make_spec()
    project.use_fakes(monkeypatch, squeue="1001 PENDING 0:00 (None)")
    start_chain(spec)
    with pytest.raises(SystemExit) as stopped:
        cli.main(["status", str(project.rundir)])
    assert stopped.value.code == cli.EXIT_ACTIVE
    capsys.readouterr()
    project.use_fakes(monkeypatch, squeue="")
    with pytest.raises(SystemExit) as stopped:
        cli.main(["status", str(project.rundir)])
    assert stopped.value.code == 0
    text = capsys.readouterr().out
    assert "not in the queue, no end recorded" in text
    with pytest.raises(SystemExit) as stopped:
        cli.main(["status", "--json", str(project.rundir)])
    assert stopped.value.code == 0
    report = json.loads(capsys.readouterr().out)
    assert report["lines"] == text.splitlines()
    assert report["state"] == "over" and report["reason"].startswith("link 1 recorded no end")


def test_bench_workload_imports_from_bench(project):
    spec = ChainSpec(rundir=str(project.rundir), site="test", name="b", workload="chain:BenchRun",
                     time="00:05:00", pythonpath=[str(REPO / "bench")],
                     args={"example": "ex", "runner": "bare"}, root=str(project.root))
    run = spec.make_workload()
    assert not run.needs_hq
    run.before_link(project.rundir, 2)  # no restart.toml yet: nothing to back up
    assert not list(project.rundir.glob("restart.toml*"))
    assert run.argv("py", project.rundir) == [
        "py", str(REPO / "bench" / "bare_run.py"), "ex", str(project.rundir), "--in-place",
        "--runner", "bare"]
