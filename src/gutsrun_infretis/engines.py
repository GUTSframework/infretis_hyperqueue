"""What gutsrun reads from an infretis config about its MD engines, and the
GROMACS mdrun command it builds for each move. Used by `submit` (to check
and show it) and by the launcher (to run it); imports no infretis.

Without `[runner] wmdrun`, the launcher passes each move the command

    <gmx> mdrun -ntmpi 1 -ntomp <cores_per_task> <mdrun_flags>

in MDRUN_VARIABLE, which the GUTS fork of infretis reads (`set_mdrun` in
its GROMACS engine). `<gmx>` is the run's `[engine] gmx`.
"""

import re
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


def mdrun_command(gmx: str, cores: int, flags: str | None) -> str:
    """The mdrun command of a move on `cores` cores: one thread-MPI rank
    with a thread per core, then the user's `flags`. Raises ValueError if
    `flags` has a flag gutsrun sets itself."""
    command = f"{gmx} mdrun -ntmpi 1 -ntomp {cores}"
    if flags:
        check_mdrun_flags(flags)
        command += f" {flags}"
    return command
