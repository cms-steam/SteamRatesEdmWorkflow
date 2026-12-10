"""Command-line entry point: ``python3 -m steamrates <command> [options]``.

Commands:
    run       prepare + submit (--local or --condor) + merge, in one command
    prepare   measurement config -> work dir with job files
    submit    run the jobs that are not done yet (--local, or --condor on lxplus)
    testjob   run one ntuple production job on a few events (input.produce)
    status    done / failed / invalid / missing jobs of a work dir
    merge     partial results -> normalized rates (JSON + CSV in WORKDIR/results)
    plots     tables and figures of the merged results (PNG + PDF in WORKDIR/plots)
    catalog   browse the sample catalog (list, show ID)
    filelist  RAW files of datasets with their lumi sections, from DAS (standalone)
    count     count trigger bits of ntuple files -> one partial result (what a job runs)
    inspect   look at / add up partial results (raw counts)
"""

from __future__ import annotations

import importlib
import sys

COMMANDS = {
    "run": "steamrates.run",
    "prepare": "steamrates.setup.prepare",
    "submit": "steamrates.jobs.submit",
    "testjob": "steamrates.production.produce:main_testjob",
    "status": "steamrates.jobs.status",
    "merge": "steamrates.merging.merge",
    "plots": "steamrates.plots",
    "catalog": "steamrates.setup.catalog",
    "filelist": "steamrates.production.filelist",
    "count": "steamrates.counting.count",
    "inspect": "steamrates.counting.partial:main_inspect",
}


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if not argv or argv[0] in ("-h", "--help"):
        print(__doc__)
        return 0
    command, rest = argv[0], argv[1:]
    if command not in COMMANDS:
        print(f"unknown command {command!r}\n{__doc__}", file=sys.stderr)
        return 2
    module, _, function = COMMANDS[command].partition(":")
    return getattr(importlib.import_module(module), function or "main")(rest)


if __name__ == "__main__":
    sys.exit(main())
