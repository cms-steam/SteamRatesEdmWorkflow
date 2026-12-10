"""Ntuple production: RAW -> re-run HLT menu -> EDM files with the TriggerResults (first stage of a
measurement with ``input.produce``).

This is the legacy ``Prod/`` workflow (``hltGetConfiguration`` -> ``run_steamflow_cfg.py`` ->
``cmsCondorData.py``) steered by steamrates. The measurement config names the RAW input and the menu::

    input:
      produce:
        raw: Run2026D_403663_EphemeralHLTPhysics   # catalog RAW entry: datasets, lumi JSON, normalization
        hlt_config: hlt.py                         # made by YOU with hltGetConfiguration (see the README)
        output: /eos/user/x/xyz/ntuples/rates_403663_V63   # directory for the ntuples (hlt_<job>.root)
        file_list: null      # file list from 'steamrates filelist' (default: the RAW entry's, else DAS)
        files_per_job: 1
        threads: 1           # 1 = reproducible HLT prescales (one event stream)
        l1_prescale_column: null    # emulate a tighter L1 prescale column (steamrates.production.hltconfig)
        flavour: longlunch   # HTCondor job flavour of the production jobs
        request_memory_mb: 3000

``prepare`` sets up the production stage in ``WORKDIR/prod/`` (a work dir of its own)::

    prod/hlt.py               copy of the user's hlt.py
    prod/run_cfg.py           the jobs' cmsRun config: hlt.py expanded + STEAM settings (steamrates.production.hltconfig)
    prod/menu_info.json       process name, global tag, HLT prescale column, ... of the menu
    prod/inputs/raw_files.json  RAW files with their lumi sections (steamrates.production.filelist; DAS)
    prod/jobs/job_<id>.json   one job per ``files_per_job`` RAW files (+ the lumi sections they hold)
    prod/logs/, prod/condor/  as for the counting jobs
    prod/complete_ls.json     lumi sections whose RAW files were all processed (written when the
    prod/ntuples.txt          counting stage is prepared), and the ntuples of the done jobs
    prod/catalog_entry.yaml   ready-to-use sample catalog entry of the ntuples

``submit`` runs the production jobs first (``steamrates.jobs.jobrun``: cmsRun in a scratch directory);
``status`` shows both stages. When every production job is done, ``prepare`` (or ``run``) prepares the
counting stage on the ntuples, with the lumi mask = RAW lumi JSON minus the lumi sections that are
not complete. ``--allow-incomplete`` prepares it with the done jobs only: the lumi sections of the
RAW files of the other jobs are then left out (in every dataset), so the rates stay unbiased.

Why completeness matters: the data normalization divides by the number of lumi sections; a lumi
section of which one RAW file (of one dataset) was not processed would still be counted, and the
rates would come out too low.
"""

from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import logging
import os
import shlex
import subprocess
import sys
import time

import yaml

from steamrates import PACKAGE_DIR, __version__
from steamrates.production import filelist
from steamrates.setup.catalog import NtupleEntry, RawEntry
from steamrates.jobs.status import job_states
from steamrates.setup.schema import ConfigError
from steamrates.setup.workdir import JOB_SCHEMA, WORKDIR_SCHEMA, WorkDir, git_state, read_json, snapshot_code, write_json

log = logging.getLogger("steamrates.production.produce")


def production_wd(wd):
    """The work dir of the production stage of a measurement work dir."""
    return WorkDir(wd.p("prod"))


def sha1_file(path):
    h = hashlib.sha1()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


# --------------------------------------------------------------------------------------------------
# The user's hlt.py
# --------------------------------------------------------------------------------------------------

def read_hlt_header(path):
    """The ``hltGetConfiguration`` command and the menu written in the first comment lines of
    ``hlt.py``: ``# hltGetConfiguration <arguments>`` and ``# /dev/.../V63 (CMSSW_16_0_6)``."""
    out = {"command": None, "menu": None, "menu_release": None}
    with open(path, errors="replace") as f:
        for _, line in zip(range(10), f):
            line = line.strip()
            if line.startswith("# hltGetConfiguration"):
                out["command"] = line[2:]
            elif line.startswith("# /") and out["menu"] is None:
                parts = line[2:].split()
                out["menu"] = parts[0]
                if len(parts) > 1:
                    out["menu_release"] = parts[1].strip("()")
    return out


def command_checks(command, raw):
    """Warnings (and errors) about the hltGetConfiguration options, for the RAW input used."""
    warnings = []
    if not command:
        return ["hlt.py does not start with '# hltGetConfiguration ...': cannot check how it was made"]
    args = shlex.split(command)[1:]
    if raw.type == "data" and "--mc" in args:
        raise ConfigError("hlt.py was made with --mc, but the RAW input is data (use --data)")
    if raw.type == "data" and "--data" not in args:
        warnings.append("hlt.py was not made with --data")
    l1_menu = any(a in ("--l1", "--l1Xml") or a.startswith(("--l1=", "--l1Xml=")) for a in args)
    emulator = any(a == "--l1-emulator" or a.startswith("--l1-emulator=") for a in args)
    if emulator and raw.type == "data" and not any("ZeroBias" in d for d in raw.datasets):
        warnings.append("hlt.py re-runs the L1 emulator (--l1-emulator) on data that were selected by the online "
                        "L1 menu: events that only the new L1 menu accepts are missing, so the L1 (and HLT) rates "
                        "are biased. Re-emulating the L1 is meant for ZeroBias data and MC.")
    if l1_menu and not emulator:
        warnings.append("hlt.py replaces the L1 menu (--l1/--l1Xml) without re-running the L1 emulator: the HLT "
                        "L1-seed modules then look up the seeds by their bit numbers in the new menu, but read the "
                        "decisions recorded online. That is only right if both menus have the same seeds on the "
                        "same bits.")
    return warnings


def build_run_config(hlt_config, pwd, produce):
    """Run steamrates.production.hltconfig (separate process): writes prod/run_cfg.py and prod/menu_info.json."""
    cmd = [sys.executable, "-m", "steamrates.production.hltconfig", hlt_config, "-o", pwd.p("run_cfg.py"),
           "--info", pwd.p("menu_info.json"), "--threads", str(produce["threads"])]
    if produce["l1_prescale_column"] is not None:
        cmd += ["--l1-prescale-column", str(produce["l1_prescale_column"])]
    env = dict(os.environ)
    env["PYTHONPATH"] = os.path.dirname(PACKAGE_DIR) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    t0 = time.time()
    proc = subprocess.run(cmd, capture_output=True, text=True, env=env)
    if proc.returncode != 0:
        tail = "\n".join((proc.stdout + proc.stderr).strip().splitlines()[-15:])
        raise ConfigError(f"cannot build the cmsRun config from {hlt_config}:\n{tail}")
    log.info("built prod/run_cfg.py from %s in %.0f s", hlt_config, time.time() - t0)
    return read_json(pwd.p("menu_info.json"))


# --------------------------------------------------------------------------------------------------
# RAW files
# --------------------------------------------------------------------------------------------------

def get_file_list(raw, produce, pwd):
    """The RAW file list: ``produce.file_list``, else the RAW entry's ``file_list``, else the one made
    for this work dir before, else a new one from DAS (saved in prod/inputs/raw_files.json).
    Returns ``(document, source)``."""
    for source in (produce.get("file_list"), raw.file_list):
        if source:
            doc = filelist.load(source)
            missing = sorted(set(raw.datasets) - set(doc["datasets"]))
            if missing:
                raise ConfigError(f"file list {source} does not cover the datasets {missing} of {raw.id}")
            return doc, source
    cached = pwd.p("inputs", "raw_files.json")
    json_sha1 = filelist.read_lumi_json(raw.lumi_json)[1]
    if os.path.exists(cached):
        doc = filelist.load(cached)
        if sorted(doc["datasets"]) == sorted(raw.datasets) and (doc.get("lumi_json") or {}).get("sha1") == json_sha1:
            return doc, cached
    log.info("asking DAS for the files of %d dataset(s)", len(raw.datasets))
    try:
        doc = filelist.build(raw.datasets, lumi_json=raw.lumi_json, log=log.info)
    except filelist.DasError as e:
        raise ConfigError(str(e)) from None
    os.makedirs(pwd.p("inputs"), exist_ok=True)
    filelist.write(doc, cached)
    return doc, cached


def _selected_lumis(raw):
    return filelist.read_lumi_json(raw.lumi_json)[0]


# --------------------------------------------------------------------------------------------------
# prepare: production stage
# --------------------------------------------------------------------------------------------------

def production_settings(meas):
    """What defines the production (a change needs ``prepare --force``)."""
    return {"name": meas.name, "raw": meas.raw.to_dict(), "produce": meas.produce, "batch": production_batch(meas)}


def production_batch(meas):
    """Batch settings of the production jobs (flavour and memory from the produce section)."""
    p = meas.produce
    return {**meas.batch, "flavour": p["flavour"], "request_memory_mb": p["request_memory_mb"],
            "threads": p["threads"]}


def prepare_production(meas, wd, force=False):
    """Prepare (or update) the production stage in ``wd/prod``. Returns ``(production WorkDir, changed)``."""
    pwd = production_wd(wd)
    raw, produce = meas.raw, meas.produce
    settings = production_settings(meas)
    selected = _selected_lumis(raw)

    doc, list_source = get_file_list(raw, produce, pwd)
    lumis_of = filelist.file_lumis(doc)
    sel_pairs = {(run, ls) for run, lss in selected.items() for ls in lss}
    files = [f for f in doc["files"] if f["dataset"] in raw.datasets and lumis_of[f["lfn"]] & sel_pairs]
    files_sha1 = hashlib.sha1(json.dumps([f["lfn"] for f in files]).encode()).hexdigest()

    if pwd.is_prepared():
        old = pwd.resolved()
        changed = sorted(k for k in set(old["settings"]) | set(settings)
                         if old["settings"].get(k) != json.loads(json.dumps(settings)).get(k))
        if not changed and old.get("files_sha1") == files_sha1 and os.path.exists(pwd.p("run_cfg.py")):
            log.info("production stage %s is up to date", pwd)
            return pwd, False
        what = (["settings changed: " + ", ".join(changed)] if changed else []) + \
            (["RAW file list changed"] if old.get("files_sha1") != files_sha1 else [])
        if not force:
            raise ConfigError(f"{pwd} was prepared before and the production changed ({'; '.join(what)}). Use "
                              "--force to update it (jobs whose files and config did not change stay done), or use "
                              "a new work dir.")
        log.warning("updating the production stage: %s", "; ".join(what))

    # ---- menu and cmsRun config -------------------------------------------------------------------
    header = read_hlt_header(produce["hlt_config"])
    warnings = command_checks(header["command"], raw)
    for d in ("inputs", "jobs", "logs", "condor"):
        os.makedirs(pwd.p(d), exist_ok=True)
    os.makedirs(pwd.p("logs", "condor"), exist_ok=True)
    info = build_run_config(produce["hlt_config"], pwd, produce)
    with open(produce["hlt_config"], "rb") as src, open(pwd.p("hlt.py"), "wb") as dst:
        dst.write(src.read())
    if header["menu"] and info.get("table_name") and header["menu"] != info["table_name"]:
        warnings.append(f"hlt.py header names the menu {header['menu']}, the config says {info['table_name']}")
    release = os.environ.get("CMSSW_VERSION")
    if header["menu_release"] and release and not release.startswith(header["menu_release"]):
        warnings.append(f"the menu was dumped for {header['menu_release']}, but this is {release}")
    if not info.get("prescale_force_default"):
        warnings.append("hlt.py was made without --prescale: the HLT prescale column follows the L1 prescale "
                        "column recorded in each lumi section")

    # ---- coverage of the selected lumi sections ---------------------------------------------------
    n_datasets = len(raw.datasets)
    cov = filelist.coverage({"files": files}, selected)
    gaps = sorted(k for k, ds in cov.items() if len(ds) < n_datasets)
    if gaps:
        warnings.append(f"{len(gaps)} of {len(cov)} selected lumi sections are not in all {n_datasets} datasets "
                        f"of the file list (e.g. {gaps[:5]}); they will be left out of the counting")
    if raw.normalization.get("n_datasets") not in (None, n_datasets):
        warnings.append(f"the RAW entry has {n_datasets} datasets but normalization.n_datasets "
                        f"{raw.normalization['n_datasets']}")

    # ---- jobs -------------------------------------------------------------------------------------
    run_cfg_sha1 = sha1_file(pwd.p("run_cfg.py"))
    output_dir = produce["output"]
    os.makedirs(output_dir, exist_ok=True)
    n = produce["files_per_job"]
    jobs = []
    for job_id, start in enumerate(range(0, len(files), n)):
        group = files[start:start + n]
        lfns = [f["lfn"] for f in group]
        lumis = {}
        for f in group:
            for run, ls in lumis_of[f["lfn"]]:
                lumis.setdefault(run, set()).add(ls)
        jobs.append({"id": job_id, "kind": "produce", "files": lfns, "datasets": sorted({f["dataset"] for f in group}),
                     "lumis": filelist.to_ranges(lumis), "output": os.path.join(output_dir, f"hlt_{job_id}.root"),
                     "key": hashlib.sha1(json.dumps([lfns, run_cfg_sha1]).encode()).hexdigest()})
    for path in os.listdir(pwd.p("jobs")):
        if path.startswith("job_") and path.endswith(".json"):
            os.remove(pwd.p("jobs", path))
    snapshot_code(pwd)
    for job in jobs:
        write_json(pwd.job_json(job["id"]), {"schema": JOB_SCHEMA, "measurement": meas.name, **job})
    write_json(pwd.jobs_json, {"schema": JOB_SCHEMA, "jobs": jobs})
    resolved = {
        "schema": WORKDIR_SCHEMA, "stage": "production",
        "created": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "steamrates_version": __version__,
        "code_git": git_state(PACKAGE_DIR),
        "cmssw_version": release, "cmssw_base": os.environ.get("CMSSW_BASE"),
        "settings": settings, "settings_sha1": hashlib.sha1(json.dumps(settings, sort_keys=True).encode()).hexdigest(),
        "hlt_config": {"path": produce["hlt_config"], "sha1": sha1_file(produce["hlt_config"]), **header},
        "menu": info, "run_cfg_sha1": run_cfg_sha1,
        "file_list": {"source": list_source, "created": doc.get("created"), "n_files": len(files)},
        "files_sha1": files_sha1,
        "lumis": {"selected": len(cov), "in_all_datasets": len(cov) - len(gaps), "not_in_all_datasets": gaps},
        "warnings": warnings, "n_jobs": len(jobs),
    }
    write_json(pwd.resolved_json, resolved)
    for w in warnings:
        log.warning(w)
    print("\n".join([
        f"Prepared the ntuple production in {pwd}",
        f"  RAW input:   {raw.id} ({n_datasets} datasets, {len(files)} files with selected lumi sections; "
        f"list: {list_source})",
        f"  lumi:        {len(cov)} selected lumi sections, {len(cov) - len(gaps)} in all datasets",
        f"  menu:        {info.get('table_name') or header['menu']} (process {info['process']}, "
        f"{info['n_paths']} paths, global tag {info.get('global_tag')}, HLT prescale column "
        f"{info.get('prescale_column')}{'' if info.get('prescale_force_default') else ' (not forced)'})",
        f"  job config:  {pwd.p('run_cfg.py')} ({produce['threads']} thread(s)"
        + (f", L1 prescale column {produce['l1_prescale_column']}" if produce['l1_prescale_column'] is not None else "")
        + ")",
        f"  jobs:        {len(jobs)} ({produce['files_per_job']} RAW file(s) each) -> {output_dir}/hlt_<job>.root",
    ]))
    return pwd, True


# --------------------------------------------------------------------------------------------------
# From the production to the counting
# --------------------------------------------------------------------------------------------------

def counting_ntuples(meas, wd, allow_incomplete=False):
    """The ntuples entry of the produced ntuples, for the counting stage, or None if the production
    is not finished (and ``allow_incomplete`` is not set).

    Writes ``prod/complete_ls.json`` (selected lumi sections whose RAW files were all processed and
    that are in every dataset), ``prod/ntuples.txt`` (outputs of the done jobs) and
    ``prod/catalog_entry.yaml``."""
    pwd = production_wd(wd)
    states = job_states(pwd)
    done = [job for job, state, _ in states if state == "done"]
    not_done = [job for job, state, _ in states if state != "done"]
    if not_done and not allow_incomplete:
        return None, states
    if not done:
        raise ConfigError("no production job is done yet")
    resolved = pwd.resolved()
    raw = meas.raw
    selected = _selected_lumis(raw)
    n_datasets = len(raw.datasets)

    # lumi sections of each dataset that were processed, and of RAW files that were not
    processed, missing = {}, set()
    for job in done:
        for run, ranges in job["lumis"].items():
            for a, b in ranges:
                for ls in range(a, b + 1):
                    processed.setdefault((int(run), ls), set()).update(job["datasets"])
    for job in not_done:
        for run, ranges in job["lumis"].items():
            missing.update((int(run), ls) for a, b in ranges for ls in range(a, b + 1))
    complete = {}
    n_selected = n_complete = 0
    for run, lss in selected.items():
        for ls in lss:
            n_selected += 1
            if (run, ls) not in missing and len(processed.get((run, ls), ())) == n_datasets:
                complete.setdefault(run, set()).add(ls)
                n_complete += 1
    if not n_complete:
        raise ConfigError("no selected lumi section is complete (all its RAW files processed in all datasets)")
    write_json(pwd.p("complete_ls.json"), filelist.to_ranges(complete))
    with open(pwd.p("ntuples.txt"), "w") as f:
        f.write(f"# ntuples of the {len(done)} done production jobs (of {len(states)})\n")
        f.write("".join(job["output"] + "\n" for job in done))
    info = resolved["menu"]
    hlt_menu = info.get("table_name") or resolved["hlt_config"]["menu"]
    entry = NtupleEntry(
        id=produced_id(meas.name, hlt_menu), raw=meas.raw if meas.raw.source is None else meas.raw.id,
        format="edm", inputs=[pwd.p("ntuples.txt")], process=info["process"], cmssw=resolved.get("cmssw_version"),
        hlt_menu=hlt_menu, global_tag=info.get("global_tag"),
        produced_by="steamrates (input.produce)", date=resolved["created"][:10],
        complete=(not not_done and n_complete == n_selected) or None, lumi_json=pwd.p("complete_ls.json"),
        description=f"re-HLT of {raw.id} with {resolved['hlt_config']['path']}",
        notes=f"{len(done)} of {len(states)} production jobs done; {n_complete} of {n_selected} selected lumi "
              "sections complete", base_dir=pwd.path)
    write_catalog_entry(pwd, meas, entry, resolved)
    print(f"Production: {len(done)} of {len(states)} jobs done; {n_complete} of {n_selected} selected lumi sections "
          "complete" + (f" ({n_selected - n_complete} left out of the counting)" if n_complete < n_selected else ""))
    return entry, states


def produced_id(name, hlt_menu):
    """Catalog ID of the produced ntuples: ``<measurement name>_<menu>``, e.g.
    ``prod_test_403663_V63_dev_CMSSW_16_0_0_GRun_V63`` (used by the counting stage and in
    ``prod/catalog_entry.yaml``)."""
    return name + "_" + (hlt_menu or "menu").strip("/").replace("/", "_")


def write_catalog_entry(pwd, meas, entry, resolved):
    """prod/catalog_entry.yaml: the produced ntuples as a sample catalog entry (to reuse them in other
    measurements: copy it into a catalog YAML file under ``ntuples:``)."""
    d = {k: v for k, v in entry.to_dict().items() if k not in ("id", "source")}
    d["inputs"] = [pwd.p("ntuples.txt")]
    if entry.complete:
        d.pop("lumi_json", None)
    hlt = resolved["hlt_config"]
    d["notes"] = (f"{entry.notes}. Made with: {hlt.get('command') or '(hltGetConfiguration command unknown)'}; "
                  f"threads {meas.produce['threads']}, L1 prescale column {meas.produce['l1_prescale_column']}.")
    text = ("# Sample catalog entry of the ntuples produced in this work dir (written by steamrates).\n"
            "# To reuse them in other measurements, copy it into a catalog file below 'ntuples:'.\n"
            + yaml.safe_dump({entry.id: d}, sort_keys=False, width=120))
    with open(pwd.p("catalog_entry.yaml"), "w") as f:
        f.write(text)


# --------------------------------------------------------------------------------------------------
# testjob: run one production job on a few events
# --------------------------------------------------------------------------------------------------

def main_testjob(argv=None):
    """``./steamrates testjob WORKDIR [--job 0] [--events 100]``: run one production job
    locally on a few events, to check the config and estimate the time and memory per job. The output
    goes to ``prod/test/``; the job's state is not changed."""
    p = argparse.ArgumentParser(prog="steamrates testjob", description=main_testjob.__doc__.split(":", 1)[1])
    p.add_argument("workdir")
    p.add_argument("--job", type=int, default=0, help="job ID (default: %(default)s)")
    p.add_argument("--events", type=int, default=100, help="events to process (default: %(default)s)")
    args = p.parse_args(argv)
    pwd = production_wd(WorkDir(args.workdir))
    if not pwd.is_prepared():
        raise SystemExit(f"error: {args.workdir} has no prepared production stage (run 'prepare' first)")
    os.makedirs(pwd.p("test"), exist_ok=True)
    out = pwd.p("test", f"hlt_test_{args.job}.root")
    log_file = pwd.p("test", f"test_{args.job}.log")
    attempt = pwd.p("test", f"test_{args.job}.attempt.json")
    env = dict(os.environ)
    env["PYTHONPATH"] = pwd.code_dir + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    print(f"running production job {args.job} on {args.events} events (log: {log_file})", flush=True)
    t0 = time.time()
    with open(log_file, "w") as logf:
        proc = subprocess.Popen([sys.executable, "-m", "steamrates.jobs.jobrun", pwd.job_json(args.job),
                                 "--config", pwd.p("run_cfg.py"), "-o", out, "--max-events", str(args.events),
                                 "--attempt", attempt], stdout=logf, stderr=subprocess.STDOUT, env=env)
        _, status, usage = os.wait4(proc.pid, 0)
    rc = os.waitstatus_to_exitcode(status)
    dt = time.time() - t0
    if rc != 0:
        print(f"FAILED (exit code {rc}) after {dt:.0f} s; end of the log:")
        with open(log_file, errors="replace") as f:
            for line in f.read().splitlines()[-15:]:
                print("  | " + line)
        return 1
    n = read_json(attempt).get("n_events_out")
    print(f"ok: {n} events written to {out} in {dt:.0f} s (including the start-up of cmsRun), "
          f"CPU {usage.ru_utime + usage.ru_stime:.0f} s, max RSS {usage.ru_maxrss / 1024:.0f} MB")
    return 0
