"""What gutsrun reads from an infretis config about its MD engines, and the
GROMACS mdrun command it builds for each move. Used by `submit` (to check
and show it) and by the launcher (to run it); imports no infretis.

Without `[runner] wmdrun`, the launcher passes each move its mdrun command
in MDRUN_VARIABLE, which the GUTS fork of infretis reads (`set_mdrun` in
its GROMACS engine), and expands environment variables in. A move on
`cores_per_task` cores of one node runs

    <gmx> mdrun -ntmpi <ranks> -ntomp <threads> <mdrun_flags>

as thread-MPI ranks: one rank with a thread per core, or, with `ntomp`
and more cores than that, cores / ntomp ranks of ntomp threads each.
`<gmx>` is the run's `[engine] gmx`. A move on `nodes_per_task` whole
nodes runs the site's MPI build of GROMACS (`mpi`) under srun, with
cores_per_node / ntomp ranks per node:

    srun --distribution=arbitrary --nodefile=$HQ_NODE_FILE.ranks --ntasks=<ranks>
         --cpus-per-task=<ntomp> --overlap --mem=0 <mpi> mdrun -ntomp <ntomp> <mdrun_flags>

HQ_NODE_FILE lists the nodes HQ gave the move, the one that runs the task
first. The launcher starts srun through rank0_here.sh (`with_rank0_here`),
which writes the .ranks file from it, so that rank 0 runs on the task's
node; the script says why. --overlap: the HQ workers'
own srun step holds the CPUs of the job's other nodes. --mem=0: without
it, srun asks for the job's SLURM_MEM_PER_CPU (set on Snellius), which a
step that overlaps is not granted.
"""

import re
import shlex
from pathlib import Path
from typing import Any

# Read by the GUTS fork's GROMACS engine when there is no wmdrun.
MDRUN_VARIABLE = "GUTSRUN_MDRUN"
# The flags gutsrun sets itself, or HQ decides (placement), so mdrun_flags
# may not: thread counts and pinning.
DERIVED_FLAGS = ["-nt", "-ntmpi", "-ntomp", "-pin", "-pinoffset", "-pinstride"]


def used_engines(config: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """The engine tables an infretis config uses, by name. As infretis
    resolves them: those `[simulation] ensemble_engines` names, by default
    `engine`, and with `quantis` and no `ensemble_engines` also `engine0`.
    Raises ValueError for an engine without a table or a class."""
    simulation = config.get("simulation", {})
    names = {n for ensemble in simulation.get("ensemble_engines", [["engine"]]) for n in ensemble}
    if simulation.get("tis_set", {}).get("quantis") and "ensemble_engines" not in simulation:
        names.add("engine0")
    tables = {}
    for name in sorted(names):
        table = config.get(name)
        if not isinstance(table, dict) or not isinstance(table.get("class"), str):
            raise ValueError(f"the run uses the engine [{name}], which has no class")
        tables[name] = table
    return tables


def gromacs_binary(tables: dict[str, dict[str, Any]]) -> str | None:
    """The `gmx` of the run's GROMACS engines, or None if it has none.
    Raises ValueError if one has no `gmx` (infretis needs it), or if they
    name different ones: every move gets the same mdrun command."""
    binaries = {}
    for name, table in tables.items():
        if table["class"] == "gromacs":
            if not isinstance(table.get("gmx"), str):
                raise ValueError(f"[{name}] is a GROMACS engine without gmx, the GROMACS "
                                 "program, e.g. gmx = \"gmx\"")
            binaries[name] = table["gmx"]
    if len(set(binaries.values())) > 1:
        raise ValueError(f"the run's GROMACS engines name different programs ({binaries}); "
                         "every move gets the same mdrun command")
    return next(iter(binaries.values()), None)


def uses_wmdrun(config: dict[str, Any]) -> bool:
    """Whether the user wrote GROMACS commands in `[runner] wmdrun`. Other
    engines' configs fill it with placeholders, such as 0."""
    return any(isinstance(cmd, str) for cmd in config.get("runner", {}).get("wmdrun", []))


def check_mdrun_flags(flags: str) -> None:
    """Raise ValueError if `flags` has a flag that gutsrun sets itself."""
    for flag in DERIVED_FLAGS:
        # The flag as a whole word: "-ntomp" does not count as "-nt".
        if re.search(rf"(?<!\S){flag}(?!\S)", flags):
            raise ValueError(f"mdrun_flags has {flag}: gutsrun sets the ranks and threads "
                             "from cores_per_task, and HQ places the moves")


def check_multinode(tables: dict[str, dict[str, Any]], config: dict[str, Any]) -> None:
    """Raise ValueError unless gutsrun can run the moves of this config on
    several nodes each: it builds that command for GROMACS only, and not
    when the user wrote their own in wmdrun."""
    if others := sorted({t["class"] for t in tables.values()} - {"gromacs"}):
        raise ValueError(f"nodes_per_task is set, but the run uses {', '.join(others)}: "
                         "gutsrun runs only GROMACS moves on several nodes")
    if uses_wmdrun(config):
        raise ValueError("nodes_per_task is set, and the run has [runner] wmdrun; drop "
                         "wmdrun to have gutsrun build the srun command")


def mdrun_command(gmx: str, cores: int, flags: str | None, ntomp: int | None = None,
                  nodes: int | None = None, mpi: str | None = None,
                  cores_per_node: int | None = None) -> tuple[str, int]:
    """The mdrun command of a move, then the user's `flags`, and the
    threads per rank, which OMP_NUM_THREADS must equal (GROMACS aborts
    otherwise). Without `nodes`: on `cores` cores of one node, as
    thread-MPI ranks of `gmx`. With `nodes`: on that many whole nodes of
    `cores_per_node` cores, as MPI ranks of `mpi` under srun; `cores` is
    then not used. Raises ValueError if `flags` has a flag gutsrun sets
    itself, or if the cores do not split into ranks of `ntomp` threads."""
    if flags:
        check_mdrun_flags(flags)
    if nodes is None:
        if ntomp is None or cores <= ntomp:
            ranks, threads = 1, cores
        elif cores % ntomp:
            raise ValueError(f"cores_per_task is {cores}, which does not split into "
                             f"ranks of ntomp = {ntomp} threads")
        else:
            ranks, threads = cores // ntomp, ntomp
        command = f"{gmx} mdrun -ntmpi {ranks} -ntomp {threads}"
    else:
        if mpi is None:
            raise ValueError("nodes_per_task is set, but the site names no MPI build of "
                             "GROMACS: add mpi (e.g. mpi = \"gmx_mpi\") to its "
                             "[engines.gromacs]")
        if ntomp is None:
            raise ValueError("nodes_per_task is set, but neither the site's "
                             "[engines.gromacs] nor the run sets ntomp, the threads "
                             "per MPI rank")
        if cores_per_node is None or cores_per_node % ntomp:
            raise ValueError(f"a node has {cores_per_node} cores, which do not split "
                             f"into ranks of ntomp = {ntomp} threads")
        threads = ntomp
        ranks = nodes * cores_per_node // ntomp
        command = (f"srun --distribution=arbitrary --nodefile=$HQ_NODE_FILE.ranks --ntasks={ranks} "
                   f"--cpus-per-task={ntomp} --overlap --mem=0 {mpi} mdrun -ntomp {ntomp}")
    if flags:
        command += f" {flags}"
    return command, threads


def with_rank0_here(command: str, ranks_per_node: int) -> str:
    """The srun `command` of a move on several nodes, started through
    rank0_here.sh."""
    script = Path(__file__).resolve().parent / "rank0_here.sh"
    return f"bash {shlex.quote(str(script))} {ranks_per_node} {command}"
