#!/usr/bin/env bash
# Starts a move's srun so that MPI rank 0 runs on this node:
#
#   bash rank0_here.sh <ranks per node> srun --distribution=arbitrary \
#       --nodefile=$HQ_NODE_FILE.ranks ...
#
# Writes $HQ_NODE_FILE.ranks, each of the move's nodes once per rank, in HQ's
# order: the node that runs the task first. Only with the arbitrary
# distribution does srun keep that order; otherwise it sorts the nodes.
# Rank 0 writes GROMACS's output, and infretis, in this task, watches for
# it: on another node, NFS can hide a new file for 30 s or more, and
# infretis then takes the move's output for missing.
#
# exec: srun keeps this process's id, so infretis's signals reach it.
set -eu
per_node=$1
shift
while read -r node; do
    for ((i = 0; i < per_node; i++)); do echo "$node"; done
done < "$HQ_NODE_FILE" > "$HQ_NODE_FILE.ranks"
# srun reads these as options, but they describe the whole job or the HQ
# workers' step. --nodes cannot go with the arbitrary distribution, and the
# worker's CPU mask would give every rank all of the node's cores instead of
# its own. SLURM_THREADS_PER_CORE would override a site's SLURM_HINT.
unset SLURM_NNODES SLURM_JOB_NUM_NODES SLURM_NTASKS_PER_NODE SLURM_DISTRIBUTION \
    SLURM_CPU_BIND SLURM_CPU_BIND_LIST SLURM_CPU_BIND_TYPE SLURM_CPU_BIND_VERBOSE \
    SLURM_THREADS_PER_CORE
exec "$@"
