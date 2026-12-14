# Demo: from an empty Snellius account to multi-node moves

A self-paced tour of `gutsrun-infretis` for researchers who run
[infretis](https://github.com/infretis/infretis). You install it, start a
simulation that outlives its Slurm jobs, check on it from your laptop, stop
and resume it, and run single GROMACS moves on two nodes and on a GPU.

**You need** a Snellius account with some budget, a terminal, and basic
Slurm knowledge. No other set-up is assumed.

| Part | Time | Budget (estimates) |
|---|---|---|
| [1. Install](#1-install) | 10 min | none |
| [2. Start a preparation job](#2-start-a-preparation-job) | 5 min, then about 45 min in the background | 12 to 24 SBU |
| [3. Dry run](#3-dry-run) and [4. Mistakes](#4-make-some-mistakes) | 10 min | none |
| [5. Submit](#5-submit-and-watch), [6. Laptop](#6-check-from-your-laptop), [7. Stop and resume](#7-stop-resume-extend) | 30 min plus queue time | about 30 SBU |
| [8. Multi-node GROMACS](#8-one-move-on-two-nodes) | 15 min plus queue time | at most 85 SBU |
| [9. GPU moves](#9-gpu-moves) | 10 min plus queue time | at most 128 SBU |

Links use whole nodes. A `rome` node costs 128 SBU per hour, and an H100 node
(part 9) 768.

**What has been tested.** The install (part 1) and the main steps of parts 3
to 7 have run on Snellius: dry run, submit, a run that continues in a second
link and finishes, status and `wait-jobs.sh` from a laptop, stop and resume.
The rest of parts 3 to 7, such as "More steps", was rehearsed on a laptop with
real infretis, HyperQueue and LAMMPS, and stand-ins for Slurm and ssh. The
sample output comes from that rehearsal, so your job numbers, node names and
step counts will differ. The two-node run of part 8 and the GPU run of part 9
have each finished their 20 steps on Snellius, in about 6 minutes, from initial
paths prepared elsewhere; the preparation job (part 2) has not run there yet.

**For trying things out, not for results.** With more than one infretis
worker, restarts are not exact yet. The box at the top of
[QUICKSTART.md](QUICKSTART.md) says what that means.

## The ideas behind it

| Idea | What it means for you | Part |
|---|---|---|
| Your run directory stays yours | Same `infretis.toml`, same `load/`. You add one small file, `gutsrun.toml`. | 3 |
| Look before you submit | `--check` shows every derived value and the exact `sbatch` command, and submits nothing. | 3 |
| Fail early, and say why | A setting that cannot work is refused on the login node, not after hours in the queue. | 4 |
| Walltime is not your problem | A run continues from job to job by itself. | 5 |
| Nothing depends on your terminal | Log out, close the laptop, ask for the status from anywhere. | 6 |
| Stopping is safe | `stop` leaves a state that the next `submit` continues from. | 7 |
| The cluster's details live in one file | Modules, partition and cores are in `sites/snellius.toml`, not in your run. | 8 |

Three terms: a **move** is one infretis Monte Carlo move, a **link** is one
Slurm job, and a **chain** is the series of links that makes up a run. More
in [GLOSSARY.md](GLOSSARY.md).

## 1. Install

Log in. [SURF's documentation](https://servicedesk.surf.nl/wiki/spaces/WIKI/pages/30660184/Snellius)
explains how to get access:

```bash
ssh <user>@snellius.surf.nl
```

Then, on the login node:

```bash
git clone https://github.com/GUTSframework/infretis_hyperqueue.git ~/infretis_hyperqueue
cd ~/infretis_hyperqueue
module load 2024 Python/3.12.3-GCCcore-13.3.0
scripts/setup-venv.sh
scripts/get-hq.sh
echo 'export PATH=~/infretis_hyperqueue/bin:$PATH' >> ~/.bashrc
```

`setup-venv.sh` ends with a line starting with `ok:`, and `get-hq.sh` prints
the HyperQueue version. The Python module is needed only for this step.
GROMACS and LAMMPS are already on Snellius as modules; `gutsrun-infretis`
loads the right one for each run.

**Log out and in again**, so that the new `PATH` applies and the Python module
is gone. Then check:

```bash
gutsrun-infretis --help
```

## 2. Start a preparation job

Part 8 uses a GROMACS example (`puckering`: a small ring molecule in water)
that does not ship with initial paths. Generating them takes a while, so
start that now and carry on with part 3.

```bash
mkdir -p ~/guts-demo
cd ~/guts-demo
cat > prepare.sbatch <<'EOF'
#!/bin/bash
#SBATCH --job-name=puckering-prep
#SBATCH --partition=rome
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=16
#SBATCH --time=01:30:00
#SBATCH --output=prepare-%j.out
module load 2024
module load GROMACS/2024.3-foss-2024a
bash ~/infretis_hyperqueue/examples/puckering/prepare.sh ~/guts-demo/puckering-prep
EOF
sbatch prepare.sbatch
```

This is an ordinary Slurm job, without `gutsrun-infretis`. When it worked, its
output ends with `== done: …/puckering-prep/ready`.

## 3. Dry run

Make a run directory from the LAMMPS example, a small box of water with a
reactive force field:

```bash
cp -r ~/infretis_hyperqueue/examples/water_dissociation_lammps ~/guts-demo/water
cd ~/guts-demo/water
mv load_copy load
sed -i 's/^steps = 1000/steps = 200/' infretis.toml
```

The examples store their initial paths as `load_copy/`; infretis reads
`load/`. With 200 steps the demo stays short.

Now add the only new file, `gutsrun.toml`:

```bash
cat > gutsrun.toml <<'EOF'
site = "snellius"
time = "00:05:00"     # walltime per link; short on purpose, to see links change over
links = 5             # at most this many links
name = "water-demo"
EOF
```

`infretis.toml` says what to simulate, `gutsrun.toml` says how to run it on
the cluster. Ask what would happen:

```bash
gutsrun-infretis submit --check
```

```
walltime per link: 00:05:00 (from gutsrun.toml)
engines: lammps (from infretis.toml)
workers: 4 (from infretis.toml)
cores per move: 1 (default)
nodes per link: 1 (derived: 4 workers, 128 moves of 1 cores per node of 128)
site setup (sites/snellius.toml):
  module load 2025
  module load LAMMPS/22Jul2025-foss-2024a-kokkos
  export OMPI_MCA_pml=ob1 OMPI_MCA_btl=self,sm OMPI_MCA_osc=^ucx
checks passed: water-demo on snellius, not started (no restart.toml)
would submit link 1 of 5: sbatch --parsable --job-name=gutsrun-water-demo-1 --partition=rome --nodes=1 --time=00:05:00 …
```

Nothing was submitted or written. Each value comes with its source, so you
can see what you set, what is a default and what was worked out for you. It
also shows what you pay for: here 4 workers on a node with room for 128
moves, which is fine for a demo but wasteful for real work.

## 4. Make some mistakes

Try settings that cannot work. Options on the command line override
`gutsrun.toml`, so there is nothing to undo, and `--check` makes sure that
nothing is submitted.

**More cores than a node has.** Slurm would accept the job, and it would then
sit idle:

```bash
gutsrun-infretis submit --check --cores-per-task 200
```

```
gutsrun-infretis: cores_per_task is 200, but a node of snellius has 128 cores (cores_per_node); no move would ever start
```

**Too few nodes for your workers:**

```bash
gutsrun-infretis submit --check --cores-per-task 128 --nodes 2
```

```
gutsrun-infretis: nodes is 2, but the moves need 4 (4 workers, 1 moves of 128 cores per node of 128); leave nodes out to get that, or lower [runner] workers
```

**A walltime too short to do anything:**

```bash
gutsrun-infretis submit --check --time 00:01:00
```

```
gutsrun-infretis: time 00:01:00 leaves no time to run before SIGTERM (margin 90 s, which Slurm may bring forward by 60 s)
```

**A cluster it does not know:**

```bash
gutsrun-infretis submit --check --site snelius
```

```
gutsrun-infretis: no site 'snelius'; known: das6, snellius, snellius-h100 (a new one starts as a copy of sites/template.toml)
```

A misspelt key in `gutsrun.toml` is refused as well, with the list of known
keys.

**What it does not check** is the simulation itself: whether `load/` is there
and complete, or whether the order parameter and the engine's inputs are
right. Such a mistake ends the first link, and the chain stops there instead
of using up its other links. `status` then marks that link `failed`; its log,
`.gutsrun/link1-<job>.out`, has infretis's error message.

## 5. Submit and watch

```bash
gutsrun-infretis submit
gutsrun-infretis status
```

```
water-demo (snellius): step 4 of 200
link  1  job 1001       RUNNING 0:05 node
link  2  job 1002       PENDING 0:00 (Dependency)
```

Link 1 has already queued link 2, which waits for link 1 to end. Shortly
before its walltime a link stops infretis cleanly, and the next one continues
from `restart.toml`. To see that happen:

```bash
gutsrun-infretis status --follow
```

It prints again whenever something changes. Ctrl-C ends only the watching,
not the run. Once link 1 is over:

```
water-demo (snellius): step 96 of 200
link  1  job 1001       ended 2026-12-12T18:15:28: stopped by a signal (walltime or scancel), step 95 of 200
link  2  job 1002       RUNNING 0:03 node
link  3  job 1003       PENDING 0:00 (Dependency)
```

Submitting the same directory twice by accident does no harm:

```bash
gutsrun-infretis submit
```

```
gutsrun-infretis: a chain is still queued or running in …/water (jobs 1001, 1002); stop it first
```

You can do parts 6 and 7 while it runs. If it finishes before you get to the
stop in part 7, start there with "More steps".

## 6. Check from your laptop

Nothing above needs your login session. Log out, and from a terminal **on your
laptop** ask:

```bash
ssh <user>@snellius.surf.nl infretis_hyperqueue/bin/gutsrun-infretis status guts-demo/water
```

This is the same report. `status` takes the run directory as an argument, so
you do not have to be in it.

To be told when the run is over, use `wait-jobs.sh`. It needs a copy of this
repository and `jq` on the laptop, and an ssh login without a password prompt
(a key in an ssh agent):

```bash
git clone https://github.com/GUTSframework/infretis_hyperqueue.git
cd infretis_hyperqueue
scripts/wait-jobs.sh <user>@snellius.surf.nl --run ../guts-demo/water
```

It asks every 30 seconds, prints when a link is added or the chain ends, and
then exits (on Linux also with a desktop notification). The path is relative
to `~/infretis_hyperqueue` on Snellius. Closing the laptop stops only the
waiting, not the run.

Fetch the results so far at any time:

```bash
rsync -a <user>@snellius.surf.nl:guts-demo/water/infretis_data.txt .
```

For your own scripts, `status --json` prints the same report as JSON, and
`status` exits with 0 when the chain is over and 10 while it is active.

## 7. Stop, resume, extend

Back on Snellius, in `~/guts-demo/water`, while the chain runs:

**Stop.**

```bash
gutsrun-infretis stop
gutsrun-infretis status
```

```
link 2 (job 1002): sent SIGTERM
link 3 (job 1003): cancelled

water-demo (snellius): step 110 of 200
link  1  job 1001       ended 2026-12-12T18:15:28: stopped by a signal (walltime or scancel), step 95 of 200
link  2  job 1002       ended 2026-12-12T18:15:52: stopped by request, step 110 of 200
link  3  job 1003       not in the queue, no end recorded
chain over: stopped by request; `submit` again to continue
```

The running link stops infretis the same way as at the walltime, which can
take a few seconds, and the queued link is cancelled before it starts, so it
has no end to record. Unfinished moves are redone after the next `submit`.

**Resume.** There is no separate command and nothing to edit:

```bash
gutsrun-infretis submit
gutsrun-infretis status --follow
```

The new chain counts its links from 1 again, and the simulation continues at
the step where it stopped. At the end:

```
water-demo (snellius): step 200 of 200
link  1  job 1004       ended 2026-12-12T18:17:26: stopped by a signal (walltime or scancel), step 199 of 200
link  2  job 1005       ended 2026-12-12T18:17:38: done, step 200 of 200
link  3  job 1006       cancelled: the run was done
chain over: the run is done
```

The link that finishes the run cancels the one it had queued, so no budget is
spent on an empty job. Submitting a finished run is refused:

```
gutsrun-infretis: the run in …/water is done: step 200 of 200
```

**More steps.** Raise `steps` in `restart.toml` (not in `infretis.toml`, which
is read only for a fresh start), and submit again:

```bash
sed -i 's/^steps = 200/steps = 230/' restart.toml
gutsrun-infretis submit
gutsrun-infretis status --follow
```

**Where things are**, all in the run directory:

- `infretis_data.txt`: infretis's results, one row per new path.
- `restart.toml`: the state the next link continues from.
- `.gutsrun/link<n>-<job>.out`: each link's log. Look here first if a link
  failed.

## 8. One move on two nodes

So far each move ran on one core. A large system may need several nodes for a
single move. The preparation job from part 2 must be finished:

```bash
tail -n 1 ~/guts-demo/prepare-*.out      # == done: …/puckering-prep/ready
cp -r ~/guts-demo/puckering-prep/ready ~/guts-demo/puckering
cd ~/guts-demo/puckering
mv load_copy load
sed -i 's/^steps = .*/steps = 20/' infretis.toml
cat > gutsrun.toml <<'EOF'
site = "snellius"
time = "00:20:00"
links = 1
nodes_per_task = 2    # two whole nodes for each move
ntomp = 64            # 64 threads per MPI process, so 2 processes per node
EOF
gutsrun-infretis submit --check
```

```
gutsrun-infretis: …/puckering/infretis.toml: nodes_per_task is set, and the run has [runner] wmdrun; drop wmdrun to have gutsrun build the srun command
```

`wmdrun` holds hand-written GROMACS commands, one per worker. You do not need
them: `gutsrun-infretis` builds the command from the settings. Remove them and
check again:

```bash
sed -i '/^wmdrun = \[/,/^\]/d' infretis.toml
gutsrun-infretis submit --check
```

```
workers: 4 (from infretis.toml)
nodes per move: 2 (from gutsrun.toml)
nodes per link: 8 (derived: 4 workers × 2 nodes per move)
```

The dry run just saved you some budget: 4 workers with 2 nodes each make 8
nodes. One worker is enough here:

```bash
sed -i 's/^workers = .*/workers = 1/' infretis.toml
gutsrun-infretis submit --check
```

```
workers: 1 (from infretis.toml)
nodes per move: 2 (from gutsrun.toml)
nodes per link: 2 (derived: 1 workers × 2 nodes per move)
mdrun per move: srun --distribution=arbitrary --nodefile=$HQ_NODE_FILE.ranks --ntasks=4 --cpus-per-task=64 --overlap --mem=0 gmx_mpi mdrun -ntomp 64 (mpi from sites/snellius.toml, ntomp from gutsrun.toml)
site setup (sites/snellius.toml):
  module load 2024
  module load GROMACS/2024.3-foss-2024a
```

This time it loads GROMACS instead of LAMMPS, because `infretis.toml` names
that engine. The long `srun` line is what you would otherwise have to work out
and test yourself. Submit it and follow it:

```bash
gutsrun-infretis submit
gutsrun-infretis status --follow
```

While a move runs, see for yourself that GROMACS uses both nodes, from a second
terminal:

```bash
cd ~/guts-demo/puckering
grep -hE "Running on|MPI process" worker0/*.log worker0/stderr.txt
```

Look for `Running on 2 nodes` and `Using 4 MPI processes`. The files are
replaced for every GROMACS start and removed after it, so try again if there
is nothing.

This shows that multi-node moves work, not that they are fast: with under a
thousand atoms, this system is far too small to gain from 256 cores.

## 9. GPU moves

Snellius's H100 nodes have a site file of their own, `sites/snellius-h100.toml`,
with their partition, cores and the CUDA build of GROMACS. Part 8 used its run
directory, so start from the prepared one again, with the same edits:

```bash
cp -r ~/guts-demo/puckering-prep/ready ~/guts-demo/puckering-gpu
cd ~/guts-demo/puckering-gpu
mv load_copy load
sed -i 's/^steps = .*/steps = 20/; s/^workers = .*/workers = 1/' infretis.toml
sed -i '/^wmdrun = \[/,/^\]/d' infretis.toml
cat > gutsrun.toml <<'EOF'
site = "snellius-h100"
time = "00:10:00"
links = 1
cores_per_task = 16
gpus_per_task = 1          # one GPU for each move
mdrun_flags = "-nb gpu"    # mdrun stops if it cannot use a GPU
EOF
gutsrun-infretis submit --check
```

```
nodes per link: 1 (derived: 1 workers, 4 moves of 16 cores per node of 64)
mdrun per move: gmx mdrun -ntmpi 1 -ntomp 16 -nb gpu (gmx from infretis.toml, mdrun_flags from gutsrun.toml)
```

Then `gutsrun-infretis submit`, as before. Because of `-nb gpu`, a run that
finishes has used the GPU. GPU nodes can have a longer queue:
`squeue --me --start` shows Slurm's estimate, if it has one.

Links use whole nodes, so a single worker pays for all four GPUs; four workers
would use them all. As in part 8, this system is too small to gain.

## Your own simulation

1. Take an infretis run directory that works, with `infretis.toml`, `load/`
   and the engine's inputs.
2. Add a `gutsrun.toml` like the one in part 3, with a longer `time`, e.g.
   `"1-00:00:00"` for links of a day. Longer links mean fewer restarts.
3. Run `gutsrun-infretis submit --check` and read what it says, above all the
   nodes per link.
4. Run `gutsrun-infretis submit`.

All settings are in the [README](README.md#settings), and so is how to
[add another cluster](README.md#adding-a-cluster). If something fails, keep
the run directory as it is: the failed link's `.gutsrun/link<n>-<job>.out` and
`gutsrun.log` are what we need to see.

To clean up after the demo: `rm -r ~/guts-demo`.
