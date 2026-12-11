"""steamrates: HLT and L1 rate measurements for CMS STEAM.

Usage: ``./steamrates <command> [options]`` from the repository root (``./steamrates --help`` lists
the commands; see the top-level README.md and docs/WORKFLOW.md).

Main idea: a counting job does not compute rates directly. It reads the trigger bits of every event
and stores each *distinct combination* of fired triggers once, together with how often it occurred
(see ``steamrates.counting.combinations``). Rates, dataset/stream rates, pure rates and overlaps are
all derived from these "combination tables" at merge time.

The package has one folder per step of the workflow (each folder's __init__.py lists its modules):

    setup/       measurement config + sample catalog -> work dir with one file per job
    production/  optional: RAW -> re-run HLT menu -> EDM ntuples (input.produce)
    counting/    ntuple files -> one partial result per job
    jobs/        running the jobs locally or on HTCondor, job states
    merging/     partial results -> normalized rates (JSON + CSV)
    plots.py     tables and figures of the merged results
    run.py       prepare + jobs + merge in one command
    __main__.py  the command dispatcher
"""

import os

__version__ = "0.1.0"

# Where the code lives: PACKAGE_DIR = .../code/steamrates. In a checkout of the repository, REPO_DIR is
# the repository root (it holds sample_catalog/ and configs/). Inside a work dir's code snapshot or a
# batch job, REPO_DIR has no meaning and is not used.
PACKAGE_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_DIR = os.path.dirname(os.path.dirname(PACKAGE_DIR))
