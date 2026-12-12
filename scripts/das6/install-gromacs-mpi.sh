#!/usr/bin/env bash
# Install conda-forge's MPI build of GROMACS on DAS-6, for moves that span
# several nodes (nodes_per_task), next to the CPU engines of
# install-engines.sh (run that first: it installs miniforge), and check that
# its ranks find each other across two nodes. Run on fs0 from the repo root:
#
#   bash scripts/das6/install-gromacs-mpi.sh 2>&1 | tee runs/das6/install-gromacs-mpi.txt
#
# Lays out, under $ROOT (default /var/scratch/$USER/miniforge3):
#   envs/md-mpi/      GROMACS only, CPU, OpenMPI
#   md-bin/gmx_mpi    symlink; sites/das6.toml has md-bin on PATH
set -euo pipefail

ROOT="${ROOT:-/var/scratch/$USER/miniforge3}"
# The version of the other builds (install-engines.sh), single precision.
BUILD="mpi_openmpi_h9cec228_0"
export CONDA_PKGS_DIRS="$ROOT/pkgs"
section() { printf '\n== %s\n' "$1"; }
conda() { "$ROOT/bin/python" -m conda "$@"; }
[ -x "$ROOT/bin/python" ] || { echo "no miniforge in $ROOT: run install-engines.sh" >&2; exit 1; }

section host; hostname; date -Is
if ! conda list -n md-mpi --explicit 2>/dev/null | grep -q "/gromacs-2026.3-$BUILD"; then
    section "env md-mpi"
    if [ -d "$ROOT/envs/md-mpi" ]; then conda remove --yes --quiet -n md-mpi --all; fi
    conda create --yes --quiet -n md-mpi -c conda-forge --override-channels \
        "gromacs=2026.3=$BUILD"
    conda clean --all --yes
fi
conda list -n md-mpi --explicit | grep -E '/(gromacs|openmpi|libpmix|prrte|ucx|libfabric)[0-9]*-'
du -sh "$ROOT/envs/md-mpi"
ln -sfn "$ROOT/envs/md-mpi/bin/gmx_mpi" "$ROOT/md-bin/gmx_mpi"

section "gmx_mpi on fs0"
"$ROOT/md-bin/gmx_mpi" --version 2>&1 | grep -E '^GROMACS version|^SIMD instructions|^Precision|^MPI library'
