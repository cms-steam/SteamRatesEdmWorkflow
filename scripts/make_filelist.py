#!/usr/bin/env python3
"""File list of CMS datasets with the lumi sections of every file, from DAS (standalone).

    scripts/make_filelist.py -d /EphemeralHLTPhysics0/Run2026D-v1/RAW [-d ...] \\
        (--lumi-json json_403663.txt | --run 403663 [--run ...]) -o files.json [--txt files.txt]

The same as './steamrates filelist', but it needs neither cmsenv nor anything else from steamrates:
only Python 3 (standard library), dasgoclient (in every CMSSW environment, or
/cvmfs/cms.cern.ch/common/dasgoclient) and a valid grid proxy (voms-proxy-init --voms cms).
'--txt' also writes the plain list of file names (LFNs), e.g. for other production scripts.
Details: --help, or code/steamrates/production/filelist.py.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.realpath(__file__)), os.pardir, "code"))

from steamrates.production.filelist import main  # noqa: E402  (standard library only)

sys.exit(main(prog="scripts/make_filelist.py"))
