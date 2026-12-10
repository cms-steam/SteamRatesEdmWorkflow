"""steamrates: HLT/L1 rate estimation for CMS STEAM.

The package replaces the counting step (step 2) of the legacy SteamRatesEdmWorkflow scripts.

Main idea: a counting job does not compute rates directly. It reads the trigger bits of every event
and stores each *distinct combination* of fired triggers once, together with how often it occurred
(see ``steamrates.counting.combinations``). Rates, dataset/stream/group rates, pure rates and overlaps are all
derived from these "combination tables" at merge time.

Entry points (run from the repository root):
    python3 -m steamrates.counting.count    ...   # ntuple files -> one partial result (ROOT file)
    python3 -m steamrates.counting.partial  ...   # inspect / sum partial results
"""

import os

__version__ = "0.1.0"

# Where the code lives: PACKAGE_DIR = .../code/steamrates. In a checkout of the repository, REPO_DIR is
# the repository root (it holds sample_catalog/ and configs/). Inside a work dir's code snapshot or a
# batch job, REPO_DIR has no meaning and is not used.
PACKAGE_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_DIR = os.path.dirname(os.path.dirname(PACKAGE_DIR))
