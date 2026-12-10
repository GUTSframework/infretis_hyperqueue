"""The `gutsrun-infretis` command: run infretis as a chain of Slurm jobs, in
your own run directory.

From a cluster's login node:

    cd <run directory>          # infretis.toml, load/, the engine's inputs
    gutsrun-infretis submit --site das6 --time 00:14:00 --links 20
    gutsrun-infretis submit --site snellius
    gutsrun-infretis submit --check     # the checks and the sbatch command only
    gutsrun-infretis status [--follow | --json]
    gutsrun-infretis stop

Each link runs the gutsrun launcher (`gutsrun_infretis.launcher`) with HQ,
from restart.toml if there is one, else infretis.toml, and stops at the
walltime with a valid restart.toml; the next link continues from it. The
run is done when restart.toml's `cstep` reaches `simulation.steps`; raise
`steps` there and `submit` again to run longer.

The MD engines whose setup each link runs are the classes of the engines
the run uses (`[engine] class`, and those `ensemble_engines` names). The
site file must have an `[engines.<class>]` table for each.

A GROMACS run needs no `[runner] wmdrun`: without one, each move runs
`<gmx> mdrun -ntmpi <ranks> -ntomp <threads> <mdrun_flags>` on
`cores_per_task` cores, with `gmx` from infretis.toml's `[engine]`; or,
with `nodes_per_task`, the site's MPI build of GROMACS under srun, on
that many whole nodes (`gutsrun_infretis.engines`). `submit` shows the
command.

Unless `nodes` is set, each link gets as many nodes as infretis.toml's
`[runner] workers` fill with moves: workers × nodes_per_task, or enough
nodes for every worker's move of cores_per_task cores. A `nodes` that is
fewer is refused.

Settings come from gutsrun.toml in the run directory if there is one
(keys below), and the command line overrides them. The chain's own files,
including each link's log, go to .gutsrun/ there.
"""

import argparse
import dataclasses
import json
import shlex
import sys
import tomllib
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, get_args, get_type_hints

from gutsrun.chain import (
    FOLLOW_INTERVAL_SECONDS,
    ROOT,
    ChainError,
    ChainSpec,
    StateError,
    chain_status,
    check_before_start,
    follow_chain_status,
    link_sbatch_argv,
    load_spec,
    setup_logging,
    start_chain,
    stop_chain,
)
from gutsrun.site import Site, SiteError
from gutsrun_infretis.engines import (
    check_multinode,
    gromacs_binary,
    mdrun_command,
    used_engines,
    uses_wmdrun,
)
from gutsrun_infretis.workload import InfretisRun

EXIT_ACTIVE = 10  # `status`: some job of the chain is still queued or running


def setting(text: str) -> Any:
    """A `Config` field: not set (None) unless gutsrun.toml or the command
    line sets it. `text` is for --help."""
    return field(default=None, metadata={"help": text})


@dataclass
class Config:
    """The user's settings for a chain, as written: gutsrun.toml's keys, which
    are also `submit`'s options. Any of them may be missing (None).
    `make_spec` turns them into a `ChainSpec`, the complete chain the links
    read; a setting that is not set takes its default from there
    (`ChainSpec` for the chain's settings, `InfretisRun` for the moves')."""

    site: str | None = setting("sites/<site>.toml in the gutsrun checkout (required)")
    name: str | None = setting("label for the Slurm job names (default: the directory's name)")
    time: str | None = setting("walltime per link, e.g. 00:14:00 (default: the site's "
                               "max_walltime)")
    links: int | None = setting("most links, a cap on the whole chain")
    margin: int | None = setting("seconds before the walltime that SIGTERM is asked for")
    nodes: int | None = setting("nodes per link, each with an HQ worker on all its cores "
                                "(default: as many as the run's workers fill with moves)")
    constraint: str | None = setting("Slurm node features the link's nodes must have, e.g. "
                                     "a GPU type such as A4000 (sbatch --constraint; not "
                                     "set: any node)")
    cores_per_task: int | None = setting("cores per infretis move, i.e. per MD engine call")
    nodes_per_task: int | None = setting("whole nodes per infretis move, for GROMACS without "
                                         "wmdrun, instead of cores_per_task (not set: a move "
                                         "runs on one node)")
    ntomp: int | None = setting("GROMACS threads per rank, for moves on more cores than "
                                "that (default: the site's [engines.gromacs] ntomp)")
    gpus_per_task: int | None = setting("GPUs per infretis move")
    time_request: str | None = setting("start a move only on a worker with this much time "
                                       "left in its link, e.g. 30m: about the longest move "
                                       "plus `margin` (not set: any worker)")
    mdrun_flags: str | None = setting("GROMACS mdrun flags added to each move's command, e.g. "
                                      "\"-nb gpu\" (only without infretis.toml's wmdrun; on "
                                      "the command line, --mdrun-flags=\"...\")")


SETTINGS = [f.name for f in dataclasses.fields(Config)]  # gutsrun.toml's keys
# How make_spec uses each setting: every one is in exactly one group
# (tests/test_chain.py checks this).
CHAIN_SETTINGS = ["links", "margin", "constraint"]  # passed on to ChainSpec
WORKLOAD_SETTINGS = [f.name for f in dataclasses.fields(InfretisRun)  # to InfretisRun
                     if f.name in SETTINGS]
SPECIAL_SETTINGS = ["site", "name", "time", "nodes"]  # each with its own rule in make_spec

CONFIG_HELP = {f.name: f.metadata["help"] for f in dataclasses.fields(Config)}
# `int | None` -> int: what a setting's value must be when it is set.
CONFIG_TYPES = {key: next(t for t in get_args(hint) if t is not type(None))
                for key, hint in get_type_hints(Config).items()}
# What a setting that is not set becomes: the default of its field in its owner.
DEFAULTS = ({f.name: f.default for f in dataclasses.fields(ChainSpec) if f.name in CHAIN_SETTINGS}
            | {f.name: f.default for f in dataclasses.fields(InfretisRun)})


def setting_help(key: str) -> str:
    """--help's text for a setting, with the default it takes when it is not
    set (from `ChainSpec` or `InfretisRun`; a default of None says nothing)."""
    default = DEFAULTS.get(key)
    return CONFIG_HELP[key] if default is None else f"{CONFIG_HELP[key]} (default: {default})"


def read_gutsrun_toml(rundir: Path) -> Config:
    """gutsrun.toml in `rundir`, checked against `Config`; nothing set
    without one."""
    path = rundir / "gutsrun.toml"
    if not path.exists():
        return Config()
    values = tomllib.loads(path.read_text())
    for key, value in values.items():
        if key not in SETTINGS:
            raise ChainError(f"{path}: unknown key {key!r}; known: {', '.join(SETTINGS)}")
        kind = CONFIG_TYPES[key]
        # bool is a subclass of int: `links = true` must not pass as 1.
        if isinstance(value, bool) or not isinstance(value, kind):
            wanted = "an integer" if kind is int else "a string"
            raise ChainError(f"{path}: {key} must be {wanted}")
    return Config(**values)


def read_run_config(rundir: Path) -> tuple[dict[str, Any], str]:
    """The infretis config the next link runs from, and its file's name:
    restart.toml if there is one, else infretis.toml. Raises ChainError if
    it does not parse."""
    name = "restart.toml" if (rundir / "restart.toml").exists() else "infretis.toml"
    path = rundir / name
    try:
        return tomllib.loads(path.read_text()), name
    except tomllib.TOMLDecodeError as e:
        raise ChainError(f"{path}: not valid TOML: {e}") from None


def mdrun_summary(gmx: str | None, config: dict[str, Any], config_name: str,
                  run: InfretisRun, site: Site, sources: dict[str, str]) -> str | None:
    """`submit`'s line on each move's GROMACS command, or None for a run
    without GROMACS (`gmx` None). `run` has the run's ntomp and the site's
    mpi filled in, and `sources` says where each setting came from. Raises
    ChainError if gutsrun cannot run it as set."""
    if gmx is None:
        for key in ["mdrun_flags", "ntomp"]:
            if getattr(run, key):
                raise ChainError(f"{key} is set, but the run has no GROMACS engine")
        return None
    if uses_wmdrun(config):
        for key in ["mdrun_flags", "ntomp"]:
            if getattr(run, key):  # set by the user: the site's ntomp is not used here
                raise ChainError(f"{key} is set, and {config_name} has [runner] wmdrun; "
                                 "drop wmdrun to have gutsrun build the command, or put "
                                 "the flags in wmdrun")
        return f"mdrun per move: {config_name}'s wmdrun (checked when the link starts)"
    try:
        command, _ = mdrun_command(gmx, run.cores_per_task, run.mdrun_flags, run.ntomp,
                                   run.nodes_per_task, run.mdrun_mpi, site.cores)
    except ValueError as e:
        raise ChainError(str(e)) from None
    used = [f"gmx from {config_name}"] if run.nodes_per_task is None else []
    if run.mdrun_mpi:
        used.append(f"mpi from sites/{site.name}.toml")
    used += [f"{key} {sources[key]}" for key in ["ntomp", "mdrun_flags"] if getattr(run, key)]
    return f"mdrun per move: {command} ({', '.join(used)})"


def run_workers(config: dict[str, Any], config_name: str) -> int:
    """infretis's `[runner] workers`: how many moves run at once. Raises
    ChainError if it is missing (infretis needs it) or not a positive
    integer."""
    workers = config.get("runner", {}).get("workers")
    if isinstance(workers, bool) or not isinstance(workers, int) or workers < 1:
        raise ChainError(f"{config_name}: [runner] workers must be a positive integer, "
                         "the number of moves that run at once")
    return workers


def nodes_needed(run: InfretisRun, workers: int, cores_per_node: int) -> tuple[int, str]:
    """The nodes per link that `workers` moves fill, and how that number
    came about."""
    if run.nodes_per_task:
        return workers * run.nodes_per_task, (f"{workers} workers × {run.nodes_per_task} "
                                              "nodes per move")
    per_node = cores_per_node // run.cores_per_task
    return -(-workers // per_node), (f"{workers} workers, {per_node} moves of "
                                     f"{run.cores_per_task} cores per node of {cores_per_node}")


def make_spec(rundir: Path, options: Config,
              root: str | Path = ROOT) -> tuple[ChainSpec, list[str]]:
    """Build the chain for the run in `rundir`.

    The settings come from `rundir`'s gutsrun.toml; those set in `options`
    (the command line) override them, and those set in neither take their
    defaults. `root` is the gutsrun checkout, whose sites/ holds the site
    files.

    Returns the chain, and a summary of it for `submit` to print: each
    value that shapes the run, with where it came from.
    Raises ChainError if the run directory or the settings will not do."""
    rundir = rundir.resolve()
    if not (rundir / "infretis.toml").exists():
        raise ChainError(f"no infretis.toml in {rundir}")
    from_file = read_gutsrun_toml(rundir)
    config = dataclasses.replace(
        from_file, **{k: v for k, v in asdict(options).items() if v is not None})
    if config.site is None:
        raise ChainError("no site: set `site` in gutsrun.toml or pass --site")
    site = Site(root, config.site)

    def chosen(keys: list[str]) -> dict[str, Any]:
        """The settings among `keys` that are set: the rest keep their defaults."""
        return {k: getattr(config, k) for k in keys if getattr(config, k) is not None}

    run = InfretisRun(**chosen(WORKLOAD_SETTINGS))
    for key in ["nodes", "nodes_per_task", "ntomp"]:
        if (value := getattr(config, key)) is not None and value < 1:
            raise ChainError(f"{key} is {value}; it must be at least 1")
    if run.nodes_per_task is not None:
        # A multi-node HQ task asks for whole workers and nothing else.
        for key in ["cores_per_task", "gpus_per_task"]:
            if getattr(config, key) is not None:
                raise ChainError(f"{key} and nodes_per_task are both set; a move on "
                                 "several nodes has all of each node's cores and GPUs")
    elif run.cores_per_task > site.cores:
        # HQ would hold every move: no worker has that many cores.
        raise ChainError(f"cores_per_task is {run.cores_per_task}, but a node of "
                         f"{config.site} has {site.cores} cores (cores_per_node); no move "
                         "would ever start")

    if options.time is not None:
        time, source = options.time, "from --time"
    elif from_file.time is not None:
        time, source = from_file.time, "from gutsrun.toml"
    else:
        limit = site.max_walltime
        if limit is None:
            raise ChainError("no time: set `time` in gutsrun.toml or pass --time")
        time, source = limit, f"max_walltime {limit} in sites/{config.site}.toml"

    def origin(key: str) -> str:
        """Where the setting `key` came from."""
        if getattr(options, key) is not None:
            return f"from --{key.replace('_', '-')}"
        return "from gutsrun.toml" if getattr(from_file, key) is not None else "default"

    run_config, config_name = read_run_config(rundir)
    try:
        tables = used_engines(run_config)
        gmx = gromacs_binary(tables)
        if run.nodes_per_task is not None:
            check_multinode(tables, run_config)
    except ValueError as e:
        raise ChainError(f"{rundir / config_name}: {e}") from None
    engines = sorted({table["class"] for table in tables.values()})
    setup = site.setup_lines(engines)  # the site has each engine, and they load together
    workers = run_workers(run_config, config_name)

    # The site's GROMACS settings, for the command gutsrun builds.
    sources = {key: origin(key) for key in ["ntomp", "mdrun_flags"]}
    if gmx is not None and not uses_wmdrun(run_config):
        gromacs = site.engine_settings.get("gromacs", {})
        if run.ntomp is None and "ntomp" in gromacs:
            run.ntomp, sources["ntomp"] = gromacs["ntomp"], f"from sites/{site.name}.toml"
        if run.nodes_per_task is not None:
            run.mdrun_mpi = gromacs.get("mpi")
    mdrun = mdrun_summary(gmx, run_config, config_name, run, site, sources)

    needed, why = nodes_needed(run, workers, site.cores)
    if config.nodes is None:
        nodes, nodes_source = needed, f"derived: {why}"
    elif config.nodes < needed:
        raise ChainError(f"nodes is {config.nodes}, but the moves need {needed} ({why}); "
                         "leave nodes out to get that, or lower [runner] workers")
    else:
        nodes, nodes_source = config.nodes, origin("nodes")

    summary = [f"walltime per link: {time} ({source})",
               f"engines: {', '.join(engines)} (from {config_name})",
               f"workers: {workers} (from {config_name})"]
    if run.nodes_per_task is None:
        summary.append(f"cores per move: {run.cores_per_task} ({origin('cores_per_task')})")
    else:
        summary.append(f"nodes per move: {run.nodes_per_task} ({origin('nodes_per_task')})")
    summary.append(f"nodes per link: {nodes} ({nodes_source})")
    if nodes > needed:
        summary.append(f"warning: the moves fill {needed} of the {nodes} nodes ({why}); "
                       "the others idle, unless the moves need their GPUs")
    if mdrun:
        summary.append(mdrun)
    summary.append(f"site setup (sites/{config.site}.toml):" if setup else "site setup: none")
    summary += [f"  {line}" for line in setup.splitlines()]
    spec = ChainSpec(rundir=str(rundir), site=config.site, name=config.name or rundir.name,
                     workload="gutsrun_infretis.workload:InfretisRun", time=time, args=asdict(run),
                     engines=engines, root=str(root), nodes=nodes, **chosen(CHAIN_SETTINGS))
    return spec, summary


def describe_submit(spec: ChainSpec) -> list[str]:
    """What `submit` would do, after the checks; writes nothing."""
    plan = check_before_start(spec)
    lines = [f"checks passed: {spec.name} on {spec.site}, {plan.progress.text}"]
    lines.append(f"would submit link 1 of {spec.links}: "
                 f"{shlex.join(link_sbatch_argv(spec, plan.site, 1))}")
    return lines


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="gutsrun-infretis",
                                description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter,
                                epilog="gutsrun.toml keys: " + ", ".join(SETTINGS))
    commands = p.add_subparsers(dest="command", required=True)

    sub = commands.add_parser("submit", help="start a chain in the run directory")
    sub.add_argument("rundir", nargs="?", type=Path, default=Path.cwd())
    for key in SETTINGS:
        sub.add_argument(f"--{key.replace('_', '-')}", dest=key, type=CONFIG_TYPES[key],
                         help=setting_help(key))
    sub.add_argument("--check", action="store_true",
                     help="run the checks and show the sbatch command; submit nothing")

    stat = commands.add_parser("status", help="report on the chain in the run directory")
    stat.add_argument("rundir", nargs="?", type=Path, default=Path.cwd())
    stat.epilog = ("exit status: 0 once no job of the chain is queued or running, "
                   f"{EXIT_ACTIVE} while some are (or squeue does not answer)")
    how = stat.add_mutually_exclusive_group()
    how.add_argument("--follow", action="store_true",
                     help="print it again whenever it changes, until the chain ends")
    how.add_argument("--json", action="store_true",
                     help="print one JSON object, for scripts: progress, links (one line "
                          "each), state (active, over, or unknown if squeue does not "
                          "answer), reason (why it is over; null otherwise), and lines "
                          "(the report as text)")
    stat.add_argument("--interval", type=float, default=FOLLOW_INTERVAL_SECONDS,
                      help="seconds between checks (default: %(default)s)")

    halt = commands.add_parser("stop", help="stop the chain in the run directory")
    halt.add_argument("rundir", nargs="?", type=Path, default=Path.cwd())

    args = p.parse_args(argv)
    setup_logging()
    try:
        if args.command == "submit":
            spec, summary = make_spec(
                args.rundir, Config(**{key: getattr(args, key) for key in SETTINGS}))
            print(*summary, sep="\n")
            if args.check:
                print(*describe_submit(spec), sep="\n")
            else:
                job = start_chain(spec)
                print(f"link 1: job {job}; follow it with `gutsrun-infretis status --follow`")
        elif args.command == "status":
            spec = load_spec(args.rundir)
            if args.follow:
                follow_chain_status(spec, args.interval)
            else:
                report = chain_status(spec)
                if args.json:
                    print(json.dumps({**asdict(report), "lines": report.lines()}))
                else:
                    print(*report.lines(), sep="\n")
                sys.exit(0 if report.state == "over" else EXIT_ACTIVE)
        else:
            print(*stop_chain(load_spec(args.rundir)), sep="\n")
    except (ChainError, SiteError, StateError) as e:
        sys.exit(f"gutsrun-infretis: {e}")


if __name__ == "__main__":
    main()
