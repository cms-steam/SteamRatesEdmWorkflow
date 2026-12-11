"""Build the cmsRun config of the ntuple production jobs from the user's ``hlt.py``.

    python3 -m steamrates.production.hltconfig HLT_PY -o RUN_CFG_PY --info INFO_JSON [--threads 1] [--l1-prescale-column N]

``prepare`` runs this in a separate process (it imports CMSSW's python configuration, executes the
user's ``hlt.py`` and may import the user's customisation modules). It

1. loads ``hlt.py`` (the output of ``hltGetConfiguration``, made by the user; the directory of
   ``hlt.py`` is put on the python path, so a customisation module next to it is found, as when
   running ``cmsRun hlt.py`` there);
2. records facts about the menu in INFO_JSON (process name, global tag, HLT prescale column, output
   modules, whether the L1 emulator is re-run, number of paths, ...);
3. applies the STEAM settings of the legacy ``Prod/run_steamflow_cfg.py`` (:func:`customise_for_steam`);
4. writes the fully expanded configuration (``process.dumpPython()``, like ``edmConfigDump``) plus a
   short footer that takes the input files, number of events and output file name of one job from
   the environment (set by ``steamrates.jobs.jobrun``)::

       STEAMRATES_JOB=job_0003.json STEAMRATES_OUTPUT=hlt.root [STEAMRATES_MAX_EVENTS=100] cmsRun run_cfg.py

The expanded config is self-contained: the jobs need neither ``hlt.py`` nor the customisation
modules, and it documents exactly what ran.
"""

from __future__ import annotations

import argparse
import itertools
import json
import os
import runpy
import sys

FOOTER = '''

# ---- steamrates: settings of one production job -------------------------------------------------
# Set by 'python3 -m steamrates.jobs.jobrun' through the environment:
#   STEAMRATES_JOB         job file (JSON) with the input files ("files")
#   STEAMRATES_OUTPUT      output file name (default: hlt.root)
#   STEAMRATES_MAX_EVENTS  events to process (default: the job's "max_events", -1 = all)
import json as _json
import os as _os
if "STEAMRATES_JOB" in _os.environ:
    with open(_os.environ["STEAMRATES_JOB"]) as _f:
        _job = _json.load(_f)
    process.source.fileNames = cms.untracked.vstring(*_job["files"])
    _max = int(_os.environ.get("STEAMRATES_MAX_EVENTS", _job.get("max_events", -1)))
    process.maxEvents = cms.untracked.PSet(input=cms.untracked.int32(_max))
process.hltOutput.fileName = cms.untracked.string(_os.environ.get("STEAMRATES_OUTPUT", "hlt.root"))
'''

# Output modules a menu made with "hltGetConfiguration --no-output" still has; they are removed.
ALLOWED_OUTPUT_MODULES = ("dqmOutput",)


def menu_info(process):
    """Facts about the loaded menu, before the STEAM settings are applied."""
    import FWCore.ParameterSet.Config as cms  # noqa: F401  (only available in CMSSW)

    info = {"process": process.name_(),
            "n_paths": len(process.paths_()),
            "output_modules": sorted(process.outputModules_()),
            "l1_emulator": hasattr(process, "SimL1Emulator")}
    if hasattr(process, "HLTConfigVersion"):
        info["table_name"] = process.HLTConfigVersion.tableName.value()
    if hasattr(process, "GlobalTag"):
        info["global_tag"] = process.GlobalTag.globaltag.value()
    if hasattr(process, "PrescaleService"):
        ps = process.PrescaleService
        info["prescale_column"] = ps.lvl1DefaultLabel.value()
        info["prescale_force_default"] = bool(ps.forceDefault.value())
        info["prescale_columns"] = list(ps.lvl1Labels.value())
    return info


def _insert_modules_after(process, target, *modules):
    """Add ``modules`` after ``target`` in every Sequence, Path or EndPath that contains it."""
    for sequence in itertools.chain(process._Process__sequences.values(), process._Process__paths.values(),
                                    process._Process__endpaths.values()):
        try:
            position = sequence.index(target)
        except ValueError:
            continue
        for module in reversed(modules):
            sequence.insert(position + 1, module)


def customise_for_steam(process, threads=1, l1_prescale_column=None):
    """The settings of the legacy ``Prod/run_steamflow_cfg.py`` (same order, same values).

    * input: a PoolSource (the files are set per job by the footer), all events;
    * GlobalTag: no reconnect/refresh per run (offline processing);
    * optional ``l1_prescale_column``: emulate a tighter L1 prescale column. An ``L1TGlobalPrescaler``
      (mode ``applyColumnRatios``) after the L1 unpacker prescales every L1 seed further by
      PS(target column) / PS(column used online), and all HLT L1-seed modules and HLT prescalers read
      its output. It can only tighten (a seed with a smaller target prescale stays as recorded) and
      keeps seeds that were disabled online disabled;
    * no DQM output, ``threads`` threads (default 1: the HLT prescalers count events per stream, so
      with one stream the results do not depend on the event scheduling);
    * output: only the TriggerResults of this process (``hlt.root``).
    """
    import FWCore.ParameterSet.Config as cms

    process.source = cms.Source("PoolSource", fileNames=cms.untracked.vstring(),
                                inputCommands=cms.untracked.vstring("keep *"))
    process.maxEvents = cms.untracked.PSet(input=cms.untracked.int32(-1))
    process.options.wantSummary = False

    # offline processing: do not reconnect to / refresh the conditions for every run
    process.GlobalTag.ReconnectEachRun = cms.untracked.bool(False)
    process.GlobalTag.RefreshEachRun = cms.untracked.bool(False)
    for pset in process.GlobalTag.toGet:
        if hasattr(pset, "refreshTime"):
            delattr(pset, "refreshTime")

    if l1_prescale_column is not None:
        from HLTrigger.Configuration.common import filters_by_type
        process.l1tGlobalPrescaler = cms.EDFilter("L1TGlobalPrescaler",
                                                  l1tResults=cms.InputTag("hltGtStage2Digis"),
                                                  mode=cms.string("applyColumnRatios"),
                                                  l1tPrescaleColumn=cms.uint32(l1_prescale_column))
        _insert_modules_after(process, process.hltGtStage2Digis, process.l1tGlobalPrescaler)
        for module in filters_by_type(process, "HLTL1TSeed"):
            module.L1GlobalInputTag = "l1tGlobalPrescaler"
        for module in filters_by_type(process, "HLTPrescaler"):
            module.L1GtReadoutRecordTag = "l1tGlobalPrescaler"

    if hasattr(process, "DQMOutput") and hasattr(process, "dqmOutput"):
        process.DQMOutput.remove(process.dqmOutput)
    process.options.numberOfThreads = threads

    process.hltOutput = cms.OutputModule(
        "PoolOutputModule",
        fileName=cms.untracked.string("hlt.root"),
        fastCloning=cms.untracked.bool(False),
        dataset=cms.untracked.PSet(filterName=cms.untracked.string(""), dataTier=cms.untracked.string("RAW")),
        outputCommands=cms.untracked.vstring("drop *", f"keep edmTriggerResults_*_*_{process.name_()}"))
    process.HLTOutput = cms.EndPath(process.hltOutput)
    if process.schedule_() is not None:
        process.schedule_().append(process.HLTOutput)
    return process


def build(hlt_py, threads=1, l1_prescale_column=None):
    """Load ``hlt_py``, apply the STEAM settings. Returns ``(config text, info)``."""
    hlt_py = os.path.abspath(hlt_py)
    sys.path.insert(0, os.path.dirname(hlt_py))
    # The menu parses the command line (customizeHLTforAll -> VarParsing): show it the command line
    # cmsRun would give it, not ours.
    argv, sys.argv = sys.argv, [hlt_py]
    try:
        namespace = runpy.run_path(hlt_py, run_name="hlt")
    finally:
        sys.argv = argv
    process = namespace.get("process")
    if process is None:
        raise SystemExit(f"error: {hlt_py} does not define 'process'")
    info = menu_info(process)
    extra = [m for m in info["output_modules"] if m not in ALLOWED_OUTPUT_MODULES]
    if extra:
        raise SystemExit(f"error: {hlt_py} has output modules {extra}; make it with 'hltGetConfiguration ... "
                         "--no-output' (the production writes its own output with the TriggerResults only)")
    customise_for_steam(process, threads=threads, l1_prescale_column=l1_prescale_column)
    header = (f"# cmsRun config of the steamrates ntuple production (python3 -m steamrates.production.hltconfig)\n"
              f"# made from {hlt_py}\n"
              f"# with threads={threads}, l1_prescale_column={l1_prescale_column}\n")
    return header + process.dumpPython() + FOOTER, info


def main(argv=None):
    p = argparse.ArgumentParser(prog="python3 -m steamrates.production.hltconfig", description=__doc__.split("\n\n")[0])
    p.add_argument("hlt_py", help="output of hltGetConfiguration (made by the user)")
    p.add_argument("-o", "--output", required=True, help="cmsRun config to write")
    p.add_argument("--info", required=True, help="JSON file for the facts about the menu")
    p.add_argument("--threads", type=int, default=1)
    p.add_argument("--l1-prescale-column", type=int)
    args = p.parse_args(argv)
    text, info = build(args.hlt_py, args.threads, args.l1_prescale_column)
    with open(args.output, "w") as f:
        f.write(text)
    with open(args.info, "w") as f:
        json.dump(info, f, indent=1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
