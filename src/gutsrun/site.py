"""A cluster's settings: sites/<name>.toml (sites/template.toml documents
every key), and the environment its setup lines leave: `[environment]
setup` for every link, then `[engines.<engine>] setup` for each MD engine
a run uses.
"""

import os
import subprocess
import tempfile
import tomllib
from pathlib import Path
from typing import Any


class SiteError(Exception):
    """A site file is missing or wrong, or its setup failed."""


# Every table a site file may have, its keys, and the type of each value.
SITE_KEYS: dict[str, dict[str, type]] = {
    "slurm": {"partition": str, "cores_per_node": int, "max_walltime": str},
    "environment": {"setup": str},
}
# The keys of each `[engines.<name>]` table: one per MD engine the site
# provides, named as the run's own config names the engine (for infretis,
# its [engine] class, e.g. "gromacs"). `mpi` and `ntomp` are read by the
# workload (gutsrun_infretis, for GROMACS); sites/template.toml says how.
ENGINE_KEYS: dict[str, type] = {"setup": str, "mpi": str, "ntomp": int}
# The keys every site file sets; the others are optional.
REQUIRED_SITE_KEYS = {"slurm": {"partition", "cores_per_node"}}
# How an error message names a value's type: TOML's names.
TOML_TYPE_NAMES = {str: "a string", int: "an integer"}
# An environment variable that, when set, overrides `cores_per_node`: for
# running a link on a machine without Slurm (DEVELOPMENT.md).
CORES_OVERRIDE_VARIABLE = "GUTSRUN_CORES"


def check_table(path: Path, table: str, values: Any, keys: dict[str, type]) -> None:
    """Raise SiteError unless `values`, the site file's [`table`], is a table
    whose keys and value types are those in `keys`."""
    if not isinstance(values, dict):
        raise SiteError(f"{path}: {table} is not a table; write [{table}] above its keys")
    if unknown := set(values) - set(keys):
        raise SiteError(f"{path}: unknown in [{table}]: {', '.join(sorted(unknown))}")
    for key, value in values.items():
        # `type() is`, not isinstance(): TOML's true is a bool, and a bool is an int.
        if type(value) is not keys[key]:
            raise SiteError(f"{path}: [{table}] {key} = {value!r} is not "
                            f"{TOML_TYPE_NAMES[keys[key]]}")


def checked_site_file(path: Path) -> dict[str, dict[str, Any]]:
    """The tables of the site file at `path`. Raises SiteError if it is not
    valid TOML, if a table, a key or a value's type is not in SITE_KEYS (or
    ENGINE_KEYS, for each [engines.<name>]), if a required key is missing,
    or if `cores_per_node` is below 1."""
    try:
        data = tomllib.loads(path.read_text())
    except tomllib.TOMLDecodeError as e:
        raise SiteError(f"{path}: not valid TOML: {e}") from None
    for table, values in data.items():
        if table == "engines":
            if not isinstance(values, dict):
                raise SiteError(f"{path}: engines is not a table; write [engines.<name>] "
                                "above each engine's keys")
            for engine, keys in values.items():
                check_table(path, f"engines.{engine}", keys, ENGINE_KEYS)
        elif table in SITE_KEYS:
            check_table(path, table, values, SITE_KEYS[table])
        else:
            raise SiteError(f"{path}: unknown table [{table}]")
    for table, keys in REQUIRED_SITE_KEYS.items():
        if missing := keys - set(data.get(table, {})):
            raise SiteError(f"{path}: missing in [{table}]: {', '.join(sorted(missing))}")
    if data["slurm"]["cores_per_node"] < 1:
        raise SiteError(f"{path}: [slurm] cores_per_node must be at least 1")
    for engine, keys in data.get("engines", {}).items():
        if keys.get("ntomp", 1) < 1:
            raise SiteError(f"{path}: [engines.{engine}] ntomp must be at least 1")
    return data


class Site:
    """The settings of the site `name`, read from <root>/sites/<name>.toml.
    `cores` is `cores_per_node`, or the value of CORES_OVERRIDE_VARIABLE if
    that is set. `engines` maps each engine the site provides to its setup
    lines ("" if it needs none), and `engine_settings` to its whole table."""

    def __init__(self, root: str | Path, name: str) -> None:
        path = Path(root) / "sites" / f"{name}.toml"
        if not path.exists():
            known = sorted(p.stem for p in path.parent.glob("*.toml") if p.stem != "template")
            raise SiteError(f"no site {name!r}; known: {', '.join(known)} "
                            "(a new one starts as a copy of sites/template.toml)")
        data = checked_site_file(path)
        self.name = name
        slurm = data["slurm"]
        self.partition: str = slurm["partition"]
        self.cores: int = slurm["cores_per_node"]
        if override := os.environ.get(CORES_OVERRIDE_VARIABLE):
            if not override.isdigit() or int(override) < 1:
                raise SiteError(f"{CORES_OVERRIDE_VARIABLE}={override!r} is not a whole "
                                "number of cores, at least 1")
            self.cores = int(override)
        self.max_walltime: str | None = slurm.get("max_walltime")
        self.setup: str | None = data.get("environment", {}).get("setup")
        self.engine_settings: dict[str, dict[str, Any]] = data.get("engines", {})
        self.engines: dict[str, str] = {engine: values.get("setup", "")
                                        for engine, values in self.engine_settings.items()}

    def setup_lines(self, engines: list[str]) -> str:
        """What a link runs before anything else: `[environment] setup`, then
        the setup of each of `engines`. Raises SiteError if the site does not
        provide one of them, or if more than one has setup lines: their
        modules may not load together (GROMACS and LAMMPS on Snellius), and a
        clash would only show when a move fails."""
        path = f"sites/{self.name}.toml"
        for engine in engines:
            if engine not in self.engines:
                known = ", ".join(sorted(self.engines)) or "none"
                raise SiteError(f"site {self.name!r} has no engine {engine!r}; add "
                                f"[engines.{engine}] to {path}, empty if the engine needs "
                                f"no setup (it has: {known})")
        if len(with_setup := [e for e in engines if self.engines[e].strip()]) > 1:
            raise SiteError(f"engines {' and '.join(with_setup)} both have setup lines in "
                            f"{path}; a run sets up at most one, as their modules may "
                            "not load together")
        parts = [self.setup or "", *(self.engines[engine] for engine in engines)]
        return "\n".join(part.strip("\n") for part in parts if part.strip())


def env_after_site_setup(setup: str, env: dict[str, str]) -> dict[str, str]:
    """The environment after running the site's `setup` lines (e.g. `module
    load`) in bash, starting from `env`. Their output goes to this process's
    stdout and stderr, which in a link are the link's log. The first command
    that fails ends the setup, as with bash's `set -e`; the log names that
    command. Bash writes the resulting environment to a temporary file,
    given to the script as $1."""
    script = "\n".join([
        "set -e",
        "trap 'echo \"site setup failed at: $BASH_COMMAND\" >&2' ERR",
        setup,
        'env -0 > "$1"',
    ])
    with tempfile.NamedTemporaryFile(prefix="gutsrun-site-env-") as env_file:
        # The script's $0 is the name bash puts in front of its own error messages.
        done = subprocess.run(["bash", "-c", script, "site-setup", env_file.name], env=env)
        if done.returncode != 0:
            raise SiteError(f"the site's setup failed (exit {done.returncode}): {setup!r}")
        entries = Path(env_file.name).read_bytes().decode().split("\0")
    pairs = (entry.partition("=") for entry in entries if entry)
    return {name: value for name, _, value in pairs}
